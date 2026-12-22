package avro_test

import (
	"bytes"
	"encoding"
	"encoding/binary"
	"fmt"
	"io"
	"math/big"
	"strings"
	"sync"
	"testing"
	"testing/iotest"

	"github.com/iskorotkov/avro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// wrapSchema nests schema in levels types that open leads into, and closes them.
func wrapSchema(levels int, open, schema string) string {
	return strings.Repeat(open, levels) + schema + strings.Repeat("}", levels)
}

func TestEncoderDecoder_MaxDepthCountsContainersBetweenRecords(t *testing.T) {
	defer ConfigTeardown()

	// A record that holds itself below 25 arrays or maps counts as three levels.
	const containers = 25
	tests := []struct {
		name  string
		field string
		// open leads to the one node below, which is empty, and end closes what surrounds it.
		open, end []byte
	}{
		{
			name:  "arrays",
			field: wrapSchema(containers, `{"type":"array","items":`, `"N"`),
			open:  bytes.Repeat([]byte{0x02}, containers),
			end:   bytes.Repeat([]byte{0x00}, containers),
		},
		{
			name:  "maps",
			field: wrapSchema(containers, `{"type":"map","values":`, `"N"`),
			open:  bytes.Repeat([]byte{0x02, 0x02, 'k'}, containers),
			end:   bytes.Repeat([]byte{0x00}, containers),
		},
	}
	limits := []struct {
		depth   int
		wantErr error
	}{
		{depth: 6},
		{depth: 5, wantErr: avro.ErrMaxDepth},
	}

	for _, test := range tests {
		for _, limit := range limits {
			t.Run(fmt.Sprintf("%s within %d levels", test.name, limit.depth), func(t *testing.T) {
				schema := avro.MustParse(`{"type":"record","name":"N","fields":[{"name":"f","type":` + test.field + `}]}`)
				data := bytes.Join([][]byte{test.open, {0x00}, test.end}, nil)
				api := avro.Config{MaxDepth: limit.depth}.Freeze()

				var value any
				require.NoError(t, avro.Unmarshal(schema, data, &value))
				_, encodeErr := api.Marshal(schema, value)

				outcomes := append(decodeAllWays(api, schema, newAny, data), decodeOutcome{way: "encode", err: encodeErr})
				for _, o := range outcomes {
					assert.ErrorIs(t, o.err, limit.wantErr, o.way)
				}
			})
		}
	}
}

func TestDecoder_BuildsEachDecoderOnce(t *testing.T) {
	defer ConfigTeardown()

	type node struct {
		Kids   []node `avro:"k"`
		Parent *node  `avro:"p"`
	}
	fields := func(n int, typ string) string { return numbered(n, `{"name":"f%d","type":`+typ+`}`) }
	wide := `{"type":"record","name":"Wide","fields":[` + fields(200, `"int"`) + `]}`
	nested := `"int"`
	for i := range 300 {
		nested = fmt.Sprintf(`{"type":"record","name":"R%d","fields":[{"name":"a","type":%s}]}`, i, nested)
	}

	kids := `{"type":"record","name":"K0","fields":[]}`
	for i := 1; i <= 300; i++ {
		kids = fmt.Sprintf(`{"type":"record","name":"K%d","fields":[{"name":"k","type":{"type":"array","items":%s}},{"name":"p","type":"K%d"}]}`, i, kids, i-1)
	}

	tests := []struct {
		name   string
		schema string
		data   []byte
		v      any
		max    uint64
	}{
		{
			name:   "records nested in one another held by value and by pointer",
			schema: kids,
			data:   make([]byte, 300),
			v:      new(node),
			max:    3 << 20,
		},
		{
			name:   "union branch chosen by many items",
			schema: `{"type":"array","items":["null",{"type":"record","name":"R","fields":[{"name":"n","type":{"type":"array","items":` + wide + `}}]}]}`,
			data:   append(append(avro.EncodeIntToBytes(500), bytes.Repeat([]byte{0x02, 0x00}, 500)...), 0x00),
			v:      new(any),
			max:    2 << 20,
		},
		{
			name:   "record skipped by many fields",
			schema: `{"type":"record","name":"S","fields":[{"name":"first","type":` + wide + `},` + fields(200, `"Wide"`) + `]}`,
			data:   make([]byte, 201*200),
			v:      &struct{}{},
			max:    300 << 10,
		},
		{
			name:   "records nested in one another",
			schema: nested,
			data:   []byte{0x02},
			v:      new(any),
			max:    2 << 20,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema := avro.MustParse(test.schema)

			allocated := allocatedBytes(func() {
				require.NoError(t, avro.Unmarshal(schema, test.data, test.v))
			})

			assert.Less(t, allocated, test.max)
		})
	}
}

func TestDecoder_EmptyItemsCountTheirMemory(t *testing.T) {
	defer ConfigTeardown()

	// Each empty record counts as 16 values, or as one for each 16 bytes of the type that holds it if those are more.
	schema := avro.MustParse(`{"type":"array","items":{"type":"record","name":"E","fields":[]}}`)
	data := append(avro.EncodeIntToBytes(50), 0x00)
	api := avro.Config{MaxValuesWithoutInput: 1000}.Freeze()

	tests := []struct {
		name    string
		v       any
		wantErr error
	}{
		{name: "small items", v: new([]struct{ A int64 })},
		{name: "large items", v: new([]struct{ A [1000]byte }), wantErr: avro.ErrMaxValuesWithoutInput},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.ErrorIs(t, api.Unmarshal(schema, data, test.v), test.wantErr)
		})
	}
}

func TestDecoder_ValuesOfNoBytesEnd(t *testing.T) {
	defer ConfigTeardown()

	schema := avro.MustParse(`"null"`)
	api := avro.Config{MaxValuesWithoutInput: 100}.Freeze()
	dec := api.NewDecoder(schema, bytes.NewReader([]byte{0x00}))
	r := avro.NewReader(nil, 0, avro.WithReaderConfig(api)).Reset([]byte{0x00})

	tests := []struct {
		name   string
		decode func() error
	}{
		{name: "Decoder", decode: func() error { return dec.Decode(new(any)) }},
		{name: "ReadNext", decode: func() error { r.ReadNext(schema); return r.Error }},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			for range 100 {
				require.NoError(t, test.decode())
			}
			assert.ErrorIs(t, test.decode(), avro.ErrMaxValuesWithoutInput)
		})
	}
}

func TestDecoder_WideRecordsAllocateAsTheyAreRead(t *testing.T) {
	defer ConfigTeardown()

	// Each record holds the next in the first of its many fields, so all are open before any other field is read.
	schema := avro.MustParse(`{"type":"record","name":"N","fields":[{"name":"next","type":["null","N"]},` + numbered(1000, `{"name":"f%d","type":"int"}`) + `]}`)
	data := bytes.Repeat([]byte{0x02}, 2000)

	for _, o := range []struct {
		way    string
		decode func() error
	}{
		{way: "generic", decode: func() error { return avro.Unmarshal(schema, data, new(any)) }},
		{way: "ReadNext", decode: func() error {
			r := avro.NewReader(nil, 0).Reset(data)
			r.ReadNext(schema)
			return r.Error
		}},
	} {
		t.Run(o.way, func(t *testing.T) {
			allocated := allocatedBytes(func() { require.Error(t, o.decode()) })
			assert.Less(t, allocated, uint64(10<<20))
		})
	}
}

func TestDecoder_RepeatedEmptyItemsAddUpOverValues(t *testing.T) {
	defer ConfigTeardown()

	// Each value holds 40 nulls, which count 640 times, in 3 bytes, which allow 12 of them.
	schema := avro.MustParse(`{"type":"array","items":"null"}`)
	api := avro.Config{MaxValuesWithoutInput: 1000}.Freeze()
	dec := api.NewDecoder(schema, bytes.NewReader(bytes.Repeat([]byte{0x50, 0x00}, 10)))

	require.NoError(t, dec.Decode(new(any)))
	assert.ErrorIs(t, dec.Decode(new(any)), avro.ErrMaxValuesWithoutInput)
}

func TestDecoder_BytesPayForRepeatedEmptyItems(t *testing.T) {
	defer ConfigTeardown()

	// Each value holds 40 nulls, which count 640 times, and 200 bytes, which allow 800 of them.
	schema := avro.MustParse(`{"type":"record","name":"R","fields":[{"name":"n","type":{"type":"array","items":"null"}},{"name":"b","type":{"type":"fixed","name":"F","size":200}}]}`)
	value := append([]byte{0x50, 0x00}, make([]byte, 200)...)
	dec := avro.Config{MaxValuesWithoutInput: 1000}.Freeze().NewDecoder(schema, bytes.NewReader(bytes.Repeat(value, 100)))

	for range 100 {
		require.NoError(t, dec.Decode(new(any)))
	}
}

func TestDecoder_NullColumnsDoNotAddUpOverValues(t *testing.T) {
	defer ConfigTeardown()

	schema := avro.MustParse(recordOfFields(numbered(50, `{"name":"n%d","type":"null"}`)))
	dec := avro.Config{MaxValuesWithoutInput: 100}.Freeze().NewDecoder(schema, bytes.NewReader(make([]byte, 100)))

	for range 100 {
		require.NoError(t, dec.Decode(new(any)))
	}
}

func TestReader_ResetStartsFreshBudget(t *testing.T) {
	defer ConfigTeardown()

	schema := avro.MustParse(`"null"`)
	r := avro.NewReader(nil, 0, avro.WithReaderConfig(avro.Config{MaxValuesWithoutInput: 2}.Freeze()))
	for range 10 {
		r.Reset([]byte{0x00}).ReadNext(schema)
		require.NoError(t, r.Error)
	}
}

func TestDecoder_ErrorNamesOnlyInnermostContainers(t *testing.T) {
	defer ConfigTeardown()

	const levels = 500
	tests := []struct {
		name    string
		schema  string
		open    []byte
		context string
	}{
		{name: "arrays", schema: `{"type":"array","items":`, open: []byte{0x02}, context: "reading []interface {}: "},
		{name: "maps", schema: `{"type":"map","values":`, open: []byte{0x02, 0x00}, context: "reading map[string]interface {}: "},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema := avro.MustParse(wrapSchema(levels, test.schema, `{"type":"record","name":"Leaf","fields":[{"name":"b","type":"boolean"}]}`))

			err := avro.Unmarshal(schema, append(bytes.Repeat(test.open, levels), 0x05), new(any))

			require.Error(t, err)
			assert.Equal(t, 31, strings.Count(err.Error(), test.context))
			assert.ErrorContains(t, err, test.context+"map[string]interface {}: avro: ")
		})
	}
}

func TestDecoder_NullLeavesReusedSliceEmpty(t *testing.T) {
	defer ConfigTeardown()

	schema := avro.MustParse(`["null","bytes"]`)
	got := []byte{1, 2, 3}

	require.NoError(t, avro.Unmarshal(schema, []byte{0x00}, &got))

	assert.Nil(t, got)
	assert.Zero(t, len(got))
}

func TestDecoder_EmptyValueReplacesReusedValue(t *testing.T) {
	defer ConfigTeardown()

	tests := []struct {
		name   string
		schema string
		data   []byte
		reused any
		want   any
	}{
		{
			name:   "array of scalars",
			schema: `{"type":"array","items":"int"}`,
			data:   []byte{0x00},
			reused: &[]int{1, 2},
			want:   &[]int{},
		},
		{
			name:   "array of maps",
			schema: `{"type":"array","items":{"type":"map","values":"int"}}`,
			data:   []byte{0x00},
			reused: &[]map[string]int{{"a": 1}},
			want:   &[]map[string]int{},
		},
		{
			name:   "null in a union held as a converter",
			schema: `["null","int"]`,
			data:   []byte{0x00},
			reused: new(&UnionRecord{Int: new(1)}),
			want:   new(*UnionRecord),
		},
		{
			name:   "null in a union held as a converter by value",
			schema: `["null","int"]`,
			data:   []byte{0x00},
			reused: &UnionRecord{Int: new(1)},
			want:   &UnionRecord{},
		},
		{
			name:   "another branch of a union held as a map",
			schema: `["null","int","string"]`,
			data:   []byte{0x02, 0x04},
			reused: &map[string]any{"string": "a"},
			want:   &map[string]any{"int": 2},
		},
		{
			name:   "null in a union held as a map",
			schema: `["null","int","string"]`,
			data:   []byte{0x00},
			reused: &map[string]any{"int": 1},
			want:   new(map[string]any),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.NoError(t, avro.Unmarshal(avro.MustParse(test.schema), test.data, test.reused))
			assert.Equal(t, test.want, test.reused)
		})
	}
}

func TestReader_ReadBytesHasNoSpareCapacity(t *testing.T) {
	defer ConfigTeardown()

	r := avro.NewReader(nil, 0).Reset([]byte{0x04, 'a', 'b', 0x04, 'c', 'd'})
	first := r.ReadBytes()
	second := r.ReadBytes()

	_ = append(first, 'x', 'y')

	require.NoError(t, r.Error)
	assert.Equal(t, "cd", string(second))
}

func TestDecoder_UnionOfRegisteredPointers(t *testing.T) {
	defer ConfigTeardown()

	type small struct {
		A int32 `avro:"a"`
	}
	avro.Register("small", &small{})
	schema := avro.MustParse(`{"type":"array","items":["null",{"type":"record","name":"small","fields":[{"name":"a","type":"int"}]}]}`)
	const items = 1000
	data := append(append(avro.EncodeIntToBytes(items), bytes.Repeat([]byte{0x02, 0x0E}, items)...), 0x00)

	var got []any
	require.NoError(t, avro.Unmarshal(schema, data, &got))

	require.Len(t, got, items)
	for _, item := range got {
		require.Equal(t, &small{A: 7}, item)
	}
}

func TestDecoder_ConvertersSeeOnlyWholeValues(t *testing.T) {
	defer ConfigTeardown()

	api := avro.Config{}.Freeze()
	api.RegisterTypeConverters(
		avro.TypeConversionFuncs{AvroType: avro.String, DecoderTypeConversion: func(in any, _ avro.Schema) (any, error) { return in.(string), nil }},
		avro.TypeConversionFuncs{AvroType: avro.Union, DecoderTypeConversion: func(in any, _ avro.Schema) (any, error) { return in.(map[string]any)["string"].(string), nil }},
	)

	for _, test := range []struct {
		schema string
		data   []byte
		v      any
	}{
		{schema: `"string"`, data: []byte{0x04, 'a'}, v: new(any)},
		{schema: `["int","string"]`, data: []byte{0x02, 0x04, 'a'}, v: new(any)},
		{schema: `["int","string"]`, data: []byte{0x02, 0x04, 'a'}, v: new(*UnionRecord)},
	} {
		require.NotPanics(t, func() {
			assert.ErrorIs(t, api.Unmarshal(avro.MustParse(test.schema), test.data, test.v), io.ErrUnexpectedEOF)
		})
	}
}

func TestDecoder_UnionConvertedToTheTypeOfItsField(t *testing.T) {
	defer ConfigTeardown()

	i := 14
	tests := []struct {
		name      string
		converted any
		got       any
		want      any
		wantErr   string
	}{
		{name: "value", converted: 14, got: new(*int), want: new(new(14))},
		{name: "pointer", converted: &i, got: new(*int), want: new(&i)},
		{name: "nothing", converted: nil, got: new(new(1)), want: new(*int)},
		{name: "other number type", converted: int64(14), got: new(*int32), want: new(new(int32(14)))},
		{name: "any", converted: "a", got: new(*any), want: new(new(any("a")))},
		{name: "text as bytes", converted: "a", got: new([]byte), want: new([]byte("a"))},
		{name: "number that does not fit", converted: int64(1) << 40, got: new(*int32), wantErr: "type converter returned int64 for int32"},
		{name: "number for text", converted: 65, got: new(*string), wantErr: "type converter returned int for string"},
		{name: "text for a number", converted: "a", got: new(*int), wantErr: "type converter returned string for int"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			api := avro.Config{}.Freeze()
			api.RegisterTypeConverters(avro.TypeConversionFuncs{
				AvroType:              avro.Union,
				DecoderTypeConversion: func(any, avro.Schema) (any, error) { return test.converted, nil },
			})
			schema, data := `["null","int"]`, []byte{0x02, 0x0E}
			switch test.got.(type) {
			case **string:
				schema, data = `["null","string"]`, []byte{0x02, 0x00}
			case *[]byte:
				schema, data = `["null","bytes"]`, []byte{0x02, 0x00}
			}

			err := api.Unmarshal(avro.MustParse(schema), data, test.got)

			if test.wantErr != "" {
				assert.ErrorContains(t, err, test.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, test.want, test.got)
		})
	}
}

func TestDecoder_UnionIntoPlainStructIsUnsupported(t *testing.T) {
	defer ConfigTeardown()

	type inner struct{ A, B int64 }
	type outer struct {
		Before int64
		Inner  inner
	}
	const record = `{"type":"record","name":"I","fields":[{"name":"A","type":"long"},{"name":"B","type":"long"}]}`
	tests := []struct {
		name  string
		union string
		data  []byte
	}{
		{name: "nullable", union: `["null",` + record + `]`, data: []byte{0x02, 0x02, 0x04}},
		{name: "null", union: `["null",` + record + `]`, data: []byte{0x00}},
		{name: "several types", union: `["null","int",` + record + `]`, data: []byte{0x04, 0x02, 0x04}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := outer{Before: 7, Inner: inner{A: 8, B: 9}}
			want := got
			schema := avro.MustParse(recordOfFields(`{"name":"Inner","type":` + test.union + `}`))

			err := avro.Unmarshal(schema, append([]byte{0x02}, test.data...), &got)

			assert.ErrorContains(t, err, "unsupported for Avro union")
			assert.Equal(t, want, got)
		})
	}
}

func TestDecoder_UnionIntoMapOfOtherInterfaceIsUnsupported(t *testing.T) {
	defer ConfigTeardown()

	var got map[string]fmt.Stringer
	err := avro.Unmarshal(avro.MustParse(`["null","int","string"]`), []byte{0x02, 0x02}, &got)

	assert.ErrorContains(t, err, "unsupported for Avro union")
	assert.Empty(t, got)
}

func TestDecoder_UnionOfRegisteredStructOfOnePointer(t *testing.T) {
	defer ConfigTeardown()

	type pointer struct {
		A *int `avro:"a"`
		_ struct{}
	}
	type single struct{ pointer }
	avro.Register("single", single{})
	schema := avro.MustParse(`["null","int",{"type":"record","name":"single","fields":[{"name":"a","type":["null","int"]}]}]`)

	var got any
	require.NoError(t, avro.Unmarshal(schema, []byte{0x04, 0x02, 0x0E}, &got))

	require.IsType(t, single{}, got)
	assert.Equal(t, 7, *got.(single).A)
}

type (
	largeRecord struct {
		OK   bool `avro:"ok"`
		Rest [1 << 15]byte
	}
	largeEmbedding struct {
		*largeRecord
	}
	largeText struct {
		Rest [1 << 15]byte
	}
	largeUnion struct {
		Rest [1 << 15]byte
	}
)

func (*largeText) UnmarshalText([]byte) error { return nil }
func (*largeUnion) FromAny(any) error         { return nil }
func (*largeUnion) ToAny() (any, error)       { return true, nil }

func TestDecoder_LargeValuesCountTheirMemory(t *testing.T) {
	defer ConfigTeardown()

	const record = `{"type":"record","name":"R","fields":[{"name":"ok","type":"boolean"}]}`
	tests := []struct {
		name   string
		schema string
		item   []byte
		v      func() any
	}{
		{name: "items", schema: record, item: []byte{0x00}, v: func() any { return new([]largeRecord) }},
		{name: "pointers", schema: record, item: []byte{0x00}, v: func() any { return new([]*largeRecord) }},
		{name: "embedded pointers", schema: record, item: []byte{0x00}, v: func() any { return new([]largeEmbedding) }},
		{name: "nullable pointers", schema: `["null",` + record + `]`, item: []byte{0x02, 0x00}, v: func() any { return new([]*largeRecord) }},
		{name: "registered values", schema: `["null",{"type":"record","name":"Registered","fields":[{"name":"ok","type":"boolean"}]}]`, item: []byte{0x02, 0x00}, v: func() any { return new([]any) }},
		{name: "union converters", schema: `["null","boolean"]`, item: []byte{0x02, 0x00}, v: func() any { return new([]*largeUnion) }},
		{name: "text unmarshalers", schema: `"string"`, item: []byte{0x00}, v: func() any { return new([]*largeText) }},
		{name: "enum text unmarshalers", schema: `{"type":"enum","name":"E","symbols":["a"]}`, item: []byte{0x00}, v: func() any { return new([]*largeText) }},
	}

	check := func(t *testing.T, schema string, item []byte, v func() any) {
		t.Helper()

		parsed := avro.MustParse(schema)
		data := func(items int) []byte {
			return append(append(avro.EncodeIntToBytes(items), bytes.Repeat(item, items)...), 0x00)
		}
		api := avro.Config{MaxValuesWithoutInput: 10_000}.Freeze()
		api.Register("Registered", largeRecord{})

		require.NoError(t, api.Unmarshal(parsed, data(100), v()))
		allocated := allocatedBytes(func() {
			assert.ErrorIs(t, api.Unmarshal(parsed, data(10_000), v()), avro.ErrMaxValuesWithoutInput)
		})
		assert.Less(t, allocated, uint64(100<<20))
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			check(t, `{"type":"array","items":`+test.schema+`}`, test.item, test.v)
		})
	}
	t.Run("map values", func(t *testing.T) {
		check(t, `{"type":"map","values":`+record+`}`, []byte{0x02, 'k', 0x00}, func() any { return new(map[string]largeRecord) })
	})
	t.Run("map keys", func(t *testing.T) {
		check(t, `{"type":"map","values":"null"}`, []byte{0x00}, func() any { return new(map[*largeText]any) })
	})
}

func TestDecoder_NullUnionConvertersCountTheirMemory(t *testing.T) {
	defer ConfigTeardown()

	// Each entry sets the ten items of the same slice to null again.
	const entries = 2000
	entry := append([]byte{0x02, 'k', 0x14}, make([]byte, 11)...)
	data := append(append(avro.EncodeIntToBytes(entries), bytes.Repeat(entry, entries)...), 0x00)
	api := avro.Config{MaxValuesWithoutInput: 10_000}.Freeze()

	allocated := allocatedBytes(func() {
		var got map[string][]largeUnion
		err := api.Unmarshal(avro.MustParse(`{"type":"map","values":{"type":"array","items":["null","boolean"]}}`), data, &got)
		assert.ErrorIs(t, err, avro.ErrMaxValuesWithoutInput)
	})
	assert.Less(t, allocated, uint64(200<<20))
}

func TestDecoder_LargeItemsGetLittleToSpare(t *testing.T) {
	defer ConfigTeardown()

	schema := avro.MustParse(`{"type":"array","items":{"type":"record","name":"R","fields":[{"name":"ok","type":"boolean"}]}}`)
	const items = 1100

	var got []largeRecord
	require.NoError(t, avro.Unmarshal(schema, append(append(avro.EncodeIntToBytes(items), bytes.Repeat([]byte{0x01}, items)...), 0x00), &got))

	require.Len(t, got, items)
	assert.Less(t, cap(got), items*4/3)
	for _, item := range got {
		require.True(t, item.OK)
	}
}

func TestDecoder_LimitsExponentOfTextIntoRat(t *testing.T) {
	defer ConfigTeardown()

	type money struct{ big.Rat }
	schema := avro.MustParse(`"string"`)
	tests := []struct {
		text    string
		want    *big.Rat
		wantErr bool
	}{
		{text: "12.50", want: big.NewRat(25, 2)},
		{text: "-5e-1", want: big.NewRat(-1, 2)},
		{text: "0x1e9999", want: big.NewRat(0x1e9999, 1)},
		{text: "1e1001", wantErr: true},
		{text: "1E-1001", wantErr: true},
		{text: "1p9999999", wantErr: true},
		{text: "0x1p9_999_999", wantErr: true},
		{text: "1e99999999999999999999", wantErr: true},
		{text: "0." + strings.Repeat("1", 10_000), wantErr: true},
	}

	for _, test := range tests {
		t.Run(test.text, func(t *testing.T) {
			data, err := avro.Marshal(schema, test.text)
			require.NoError(t, err)

			held, pointed, embedded, keys := big.Rat{}, new(big.Rat), money{}, map[*big.Rat]any{}
			key := append(append([]byte{0x02}, data...), 0x00)
			errs := []error{
				avro.Unmarshal(schema, data, &held),
				avro.Unmarshal(schema, data, &pointed),
				avro.Unmarshal(schema, data, &embedded),
				avro.Unmarshal(avro.MustParse(`{"type":"map","values":"null"}`), key, &keys),
			}

			for _, err := range errs {
				if test.wantErr {
					assert.ErrorContains(t, err, "too long or its exponent too large")
					continue
				}
				require.NoError(t, err)
			}
			if test.wantErr {
				return
			}
			assert.Zero(t, test.want.Cmp(&held))
			assert.Zero(t, test.want.Cmp(pointed))
			assert.Zero(t, test.want.Cmp(&embedded.Rat))
			for got := range keys {
				assert.Zero(t, test.want.Cmp(got))
			}
		})
	}
}

func TestDecoder_LargeItemsAreNotCopiedForEveryBlock(t *testing.T) {
	defer ConfigTeardown()

	schema := avro.MustParse(`{"type":"array","items":{"type":"record","name":"R","fields":[{"name":"ok","type":"boolean"},{"name":"pad","type":"string"}]}}`)
	api := avro.Config{MaxValuesWithoutInput: 10_000}.Freeze()

	// The first block uses up the limit and the bytes of every block after it make up for just its one item.
	data := append(avro.EncodeIntToBytes(155), bytes.Repeat([]byte{0x01, 0x00}, 155)...)
	data = append(data, bytes.Repeat(append([]byte{0x02, 0x01, 0x1a}, make([]byte, 13)...), 300)...)
	data = append(data, 0x00)

	allocated := allocatedBytes(func() {
		var got []largeRecord
		if err := api.Unmarshal(schema, data, &got); err != nil {
			assert.ErrorIs(t, err, avro.ErrMaxValuesWithoutInput)
		}
	})
	assert.Less(t, allocated, uint64(100<<20))
}

func TestDecoder_LongClaimWithoutByteSliceLimit(t *testing.T) {
	defer ConfigTeardown()

	api := avro.Config{MaxByteSliceSize: -1}.Freeze()
	data := binary.AppendVarint(nil, 1<<61)

	var got string
	require.Error(t, api.NewDecoder(avro.MustParse(`"string"`), iotest.OneByteReader(bytes.NewReader(data))).Decode(&got))
}

func TestDecoder_LargeItemsUseTheWholeLimit(t *testing.T) {
	defer ConfigTeardown()

	// Items of 32 KiB count 65 times each, and the limit allows for about 154 of them, whatever the size of blocks.
	schema := avro.MustParse(`{"type":"array","items":{"type":"record","name":"R","fields":[{"name":"ok","type":"boolean"}]}}`)
	api := avro.Config{MaxValuesWithoutInput: 10_000}.Freeze()
	for _, block := range []int{1, 7, 145} {
		var data []byte
		for range 145 / block {
			data = append(append(data, avro.EncodeIntToBytes(block)...), make([]byte, block)...)
		}

		var got []largeRecord
		require.NoError(t, api.Unmarshal(schema, append(data, 0x00), &got))
		assert.Len(t, got, 145/block*block)
	}
}

func TestDecoder_TextIntoNilInterfaceIsUnsupported(t *testing.T) {
	defer ConfigTeardown()

	for _, test := range []struct {
		schema string
		data   []byte
		v      any
	}{
		{schema: `{"type":"array","items":"string"}`, data: []byte{0x02, 0x00, 0x00}, v: new([]encoding.TextUnmarshaler)},
		{schema: `{"type":"array","items":{"type":"enum","name":"E","symbols":["a"]}}`, data: []byte{0x02, 0x00, 0x00}, v: new([]encoding.TextUnmarshaler)},
		{schema: `{"type":"map","values":"null"}`, data: []byte{0x02, 0x00, 0x00}, v: new(map[encoding.TextUnmarshaler]any)},
	} {
		require.NotPanics(t, func() {
			assert.ErrorContains(t, avro.Unmarshal(avro.MustParse(test.schema), test.data, test.v), "cannot decode into nil")
		})
	}
}

func TestDecoder_BytesAllowForValuesOnce(t *testing.T) {
	defer ConfigTeardown()

	// The first record holds 2^20 empty ones and needs more bytes than there are, the second holds itself and as many
	// bytes as each of its levels needs.
	empties := func(levels int) string {
		schema := `{"type":"record","name":"E0","fields":[]}`
		for i := 1; i <= levels; i++ {
			schema = fmt.Sprintf(`{"type":"record","name":"E%d","fields":[{"name":"a","type":%s},{"name":"b","type":"E%d"}]}`, i, schema, i-1)
		}
		return schema
	}
	tail := func(size int) string {
		return fmt.Sprintf(`{"name":"tail","type":{"type":"fixed","name":"F","size":%d}}`, size)
	}
	nested := func(next string) string {
		return `{"type":"record","name":"R","fields":[{"name":"e","type":` + empties(10) + `},{"name":"next","type":` + next + `},` + tail(1000) + `]}`
	}
	tests := []struct {
		name   string
		schema string
		data   []byte
	}{
		{
			name:   "bytes that never come",
			schema: recordOfFields(`{"name":"u","type":["null",{"type":"record","name":"B","fields":[{"name":"e","type":` + empties(20) + `},` + tail(1<<30) + `]}]}`),
			data:   []byte{0x02, 0x02},
		},
		{name: "bytes of nested unions", schema: nested(`["null","R"]`), data: append(bytes.Repeat([]byte{0x02}, 100), make([]byte, 1000)...)},
		{name: "bytes of nested arrays", schema: nested(`{"type":"array","items":"R"}`), data: append(bytes.Repeat([]byte{0x02}, 100), make([]byte, 1000)...)},
		{name: "bytes of nested maps", schema: nested(`{"type":"map","values":"R"}`), data: append(bytes.Repeat([]byte{0x02, 0x00}, 100), make([]byte, 1000)...)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema := avro.MustParse(test.schema)
			for _, o := range decodeAllWays(avro.Config{MaxValuesWithoutInput: 10_000}.Freeze(), schema, newAny, test.data) {
				assert.ErrorIs(t, o.err, avro.ErrMaxValuesWithoutInput, o.way)
			}
		})
	}
}

func TestDecoder_DecimalHeldByValue(t *testing.T) {
	defer ConfigTeardown()

	type held struct {
		D     big.Rat `avro:"d"`
		After int64
	}
	schema := avro.MustParse(recordOfFields(`{"name":"d","type":{"type":"bytes","logicalType":"decimal","precision":4,"scale":2}}`))
	got := held{After: 7}

	require.NoError(t, avro.Unmarshal(schema, []byte{0x02, 0x04, 0x87, 0x78}, &got))
	assert.Zero(t, got.D.Cmp(big.NewRat(-7714, 25)))
	assert.Equal(t, int64(7), got.After)

	require.Error(t, avro.Unmarshal(schema, []byte{0x02, 0x04, 0x01}, &got))
	assert.Zero(t, got.D.Cmp(big.NewRat(-7714, 25)))

	kept := got
	require.NoError(t, avro.Unmarshal(schema, []byte{0x02, 0x02, 0x64}, &got))
	assert.Equal(t, "1", got.D.RatString())
	assert.Zero(t, kept.D.Cmp(big.NewRat(-7714, 25)))
}

func TestEncoderDecoder_FixedUint64IsConcurrent(t *testing.T) {
	defer ConfigTeardown()

	schema := avro.MustParse(`{"type":"fixed","name":"F","size":8}`)

	var wg sync.WaitGroup
	for i := range uint64(4) {
		wg.Go(func() {
			want := i * 0x0101010101010101
			for range 2000 {
				data, err := avro.Marshal(schema, want)
				var got uint64
				if !assert.NoError(t, err) || !assert.Equal(t, binary.BigEndian.AppendUint64(nil, want), data) ||
					!assert.NoError(t, avro.Unmarshal(schema, data, &got)) || !assert.Equal(t, want, got) {
					return
				}
			}
		})
	}
	wg.Wait()
}

func TestDecoder_StreamedSliceKeepsItemsAsItGrows(t *testing.T) {
	defer ConfigTeardown()

	const items = 40_000
	type padded struct {
		N   int64 `avro:"n"`
		Pad [10]*int64
	}
	data := avro.EncodeIntToBytes(items)
	for i := range items {
		data = binary.AppendVarint(data, int64(i))
	}
	data = append(data, 0x00)
	schema := avro.MustParse(`{"type":"array","items":{"type":"record","name":"R","fields":[{"name":"n","type":"long"}]}}`)

	var got []padded
	require.NoError(t, avro.NewDecoderForSchema(schema, iotest.HalfReader(bytes.NewReader(data))).Decode(&got))

	require.Len(t, got, items)
	for i, item := range got {
		require.Equal(t, int64(i), item.N)
	}
}
