package avro_test

import (
	"bytes"
	"encoding"
	"encoding/binary"
	"fmt"
	"math/big"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/iotest"

	"github.com/iskorotkov/avro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDecoder_ValuesWithoutInputAreCapped(t *testing.T) {
	defer ConfigTeardown()

	// An empty item counts as 16 values.
	const atDefault = 1 << 16
	hundredNulls := numbered(100, `{"name":"n%d","type":"null"}`)
	nullRecord := `{"type":"record","name":"Z","fields":[` + hundredNulls + `]}`
	intAndNulls := `{"type":"record","name":"Z","fields":[{"name":"i","type":"int"},` + hundredNulls + `]}`
	nullsAndString := `{"type":"record","name":"S","fields":[` + numbered(4, `{"name":"n%d","type":"null"}`) + `,{"name":"s","type":"string"}]}`
	pair := `{"type":"record","name":"Pair","fields":[{"name":"a","type":` + nullRecord + `},{"name":"b","type":"Z"}]}`
	holdingItself := `{"type":"record","name":"S","fields":[{"name":"d","type":` + avro.DAGSchema(6, `"null"`) + `},{"name":"s","type":"S"}]}`

	tests := []struct {
		name      string
		limit     int
		fieldType string
		newTyped  func() any
		data      []byte
		wantErr   error
	}{
		{name: "null items at the default limit", fieldType: arrayOf(`"null"`), newTyped: newOf[outer[[]struct{}]], data: block(atDefault)},
		{name: "null items over the default limit", fieldType: arrayOf(`"null"`), newTyped: newOf[outer[[]struct{}]], data: block(atDefault + 100), wantErr: avro.ErrMaxValuesWithoutInput},
		{name: "null items with the limit turned off", limit: -1, fieldType: arrayOf(`"null"`), newTyped: newOf[outer[[]struct{}]], data: block(atDefault + 100)},
		{name: "nested arrays within the shared limit", limit: 2000, fieldType: arrayOf(arrayOf(`"null"`)), newTyped: newOf[outer[[][]struct{}]], data: block(4, block(30)...)},
		{name: "nested arrays over the shared limit", limit: 2000, fieldType: arrayOf(arrayOf(`"null"`)), newTyped: newOf[outer[[][]struct{}]], data: block(5, block(30)...), wantErr: avro.ErrMaxValuesWithoutInput},
		{name: "records doubled for 8 levels", limit: 1000, fieldType: avro.DAGSchema(8, `"null"`), newTyped: newOf[any], data: []byte{0x00}},
		{name: "records doubled for 10 levels", limit: 1000, fieldType: avro.DAGSchema(10, `"null"`), newTyped: newOf[any], data: []byte{0x00}, wantErr: avro.ErrMaxValuesWithoutInput},
		{name: "records doubled for 64 levels", limit: 1000, fieldType: avro.DAGSchema(64, `"null"`), newTyped: newOf[any], data: []byte{0x00}, wantErr: avro.ErrMaxValuesWithoutInput},
		{name: "record holding itself directly", fieldType: holdingItself, newTyped: newOf[any], data: []byte{0x00}, wantErr: avro.ErrMaxValuesWithoutInput},
		{name: "records of nulls", limit: 1000, fieldType: arrayOf(nullRecord), newTyped: newOf[any], data: block(10), wantErr: avro.ErrMaxValuesWithoutInput},
		{name: "records of nulls reached by name", limit: 1500, fieldType: arrayOf(pair), newTyped: newOf[any], data: block(10), wantErr: avro.ErrMaxValuesWithoutInput},
		{name: "records of more nulls than their bytes allow", limit: 1000, fieldType: arrayOf(intAndNulls), newTyped: newOf[any], data: block(12, 0x02), wantErr: avro.ErrMaxValuesWithoutInput},
		{name: "records of as many nulls as their bytes allow", limit: 10, fieldType: arrayOf(nullsAndString), newTyped: newOf[any], data: block(1000, 0x02, 'x')},
		{name: "fixed values of size zero", limit: 10, fieldType: arrayOf(`{"type":"fixed","name":"E","size":0}`), newTyped: newOf[any], data: block(100), wantErr: avro.ErrMaxValuesWithoutInput},
		{name: "map values of nulls", limit: 900, fieldType: mapOf(nullRecord), newTyped: newOf[outer[map[string]struct{}]], data: block(10, 0x02, 'k'), wantErr: avro.ErrMaxValuesWithoutInput},
		{name: "map of nulls behind their keys", limit: 10, fieldType: mapOf(`"null"`), newTyped: newOf[outer[map[string]struct{}]], data: block(20, 0x02, 'k')},
		{name: "union branches of nulls within the limit", limit: 1000, fieldType: arrayOf(`["null",` + nullRecord + `]`), newTyped: newOf[any], data: block(10, 0x02)},
		{name: "union branches of nulls over the limit", limit: 900, fieldType: arrayOf(`["null",` + nullRecord + `]`), newTyped: newOf[any], data: block(10, 0x02), wantErr: avro.ErrMaxValuesWithoutInput},
		{name: "union items left null", limit: 10, fieldType: arrayOf(`["null","int"]`), newTyped: newOf[any], data: block(20, 0x00)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			api := avro.Config{MaxValuesWithoutInput: test.limit}.Freeze()
			for _, o := range decodeAllWays(api, recordOf(test.fieldType), test.newTyped, test.data) {
				assert.ErrorIs(t, o.err, test.wantErr, o.way)
			}
		})
	}
}

func TestDecoder_ValuesWithoutInputOverManyValues(t *testing.T) {
	defer ConfigTeardown()

	nullsAndFixed := `{"type":"record","name":"R","fields":[{"name":"n","type":` + arrayOf(`"null"`) + `},{"name":"b","type":{"type":"fixed","name":"F","size":200}}]}`
	nullColumns := `{"type":"record","name":"R","fields":[{"name":"id","type":"int"},` + numbered(50, `{"name":"n%d","type":"null"}`) + `]}`

	tests := []struct {
		name    string
		schema  string
		limit   int
		data    []byte
		values  int
		wantErr error
	}{
		{name: "values of no bytes add up", schema: `"null"`, limit: 100, data: []byte{0x00}, values: 100, wantErr: avro.ErrMaxValuesWithoutInput},
		{name: "repeated empty items add up", schema: arrayOf(`"null"`), limit: 1000, data: bytes.Repeat(block(40), 10), values: 1, wantErr: avro.ErrMaxValuesWithoutInput},
		{name: "bytes pay for repeated empty items", schema: nullsAndFixed, limit: 1000, data: bytes.Repeat(append(block(40), make([]byte, 200)...), 100), values: 99},
		{name: "null columns do not add up", schema: nullColumns, limit: 100, data: make([]byte, 100), values: 99},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			api := avro.Config{MaxValuesWithoutInput: test.limit}.Freeze()
			schema := avro.MustParse(test.schema)
			dec := api.NewDecoder(schema, bytes.NewReader(test.data))
			r := avro.NewReader(nil, 0, avro.WithReaderConfig(api)).Reset(test.data)

			for range test.values {
				require.NoError(t, dec.Decode(new(any)))
				r.ReadNext(schema)
				require.NoError(t, r.Error)
			}
			r.ReadNext(schema)
			assert.ErrorIs(t, dec.Decode(new(any)), test.wantErr)
			assert.ErrorIs(t, r.Error, test.wantErr)
		})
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

func TestDecoder_ValueInsideAnotherIsChargedOnce(t *testing.T) {
	defer ConfigTeardown()

	schema := avro.MustParse(`{"type":"record","name":"K","fields":[` + numbered(3, `{"name":"n%d","type":"null"}`) + `]}`)
	var v any = &struct{}{}

	require.NoError(t, avro.Config{MaxValuesWithoutInput: 4}.Freeze().Unmarshal(schema, []byte{0x00}, &v))
}

func TestDecoder_BytesAllowForValuesOnce(t *testing.T) {
	defer ConfigTeardown()

	nested := func(next string) string {
		return `{"type":"record","name":"R","fields":[{"name":"e","type":` + avro.DAGSchema(10, `"null"`) + `},{"name":"next","type":` + next + `},{"name":"tail","type":{"type":"fixed","name":"F","size":1000}}]}`
	}
	neverComing := `["null",{"type":"record","name":"R","fields":[{"name":"e","type":` + avro.DAGSchema(20, `"null"`) + `},{"name":"tail","type":{"type":"fixed","name":"F","size":1073741824}}]}]`
	tests := []struct {
		name   string
		schema string
		data   []byte
	}{
		{name: "bytes that never come", schema: neverComing, data: []byte{0x02}},
		{name: "bytes of nested unions", schema: nested(`["null","R"]`), data: append(bytes.Repeat([]byte{0x02}, 100), make([]byte, 1000)...)},
		{name: "bytes of nested arrays", schema: nested(arrayOf(`"R"`)), data: append(bytes.Repeat([]byte{0x02}, 100), make([]byte, 1000)...)},
		{name: "bytes of nested maps", schema: nested(mapOf(`"R"`)), data: append(bytes.Repeat([]byte{0x02, 0x00}, 100), make([]byte, 1000)...)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			api := avro.Config{MaxValuesWithoutInput: 10_000}.Freeze()
			for _, o := range decodeAllWays(api, avro.MustParse(test.schema), newOf[any], test.data) {
				assert.ErrorIs(t, o.err, avro.ErrMaxValuesWithoutInput, o.way)
			}
		})
	}
}

func TestDecoder_LargeValuesCountTheirMemory(t *testing.T) {
	defer ConfigTeardown()

	const (
		record     = `{"type":"record","name":"R","fields":[{"name":"ok","type":"boolean"}]}`
		registered = `{"type":"record","name":"Registered","fields":[{"name":"ok","type":"boolean"}]}`
		enum       = `{"type":"enum","name":"E","symbols":["a"]}`
	)
	type embedding struct{ *largeRecord }

	tests := []struct {
		name   string
		schema string
		item   []byte
		newV   func() any
	}{
		{name: "items", schema: arrayOf(record), item: []byte{0x00}, newV: newOf[[]largeRecord]},
		{name: "pointers", schema: arrayOf(record), item: []byte{0x00}, newV: newOf[[]*largeRecord]},
		{name: "embedded pointers", schema: arrayOf(record), item: []byte{0x00}, newV: newOf[[]embedding]},
		{name: "nullable pointers", schema: arrayOf(`["null",` + record + `]`), item: []byte{0x02, 0x00}, newV: newOf[[]*largeRecord]},
		{name: "registered values", schema: arrayOf(`["null",` + registered + `]`), item: []byte{0x02, 0x00}, newV: newOf[[]any]},
		{name: "union converters", schema: arrayOf(`["null","boolean"]`), item: []byte{0x02, 0x00}, newV: newOf[[]*largeUnion]},
		{name: "text unmarshalers", schema: arrayOf(`"string"`), item: []byte{0x00}, newV: newOf[[]*largeText]},
		{name: "enum text unmarshalers", schema: arrayOf(enum), item: []byte{0x00}, newV: newOf[[]*largeText]},
		{name: "map values", schema: mapOf(record), item: []byte{0x02, 'k', 0x00}, newV: newOf[map[string]largeRecord]},
		{name: "map keys", schema: mapOf(`"null"`), item: []byte{0x00}, newV: newOf[map[*largeText]any]},
		{name: "union converters set to null again", schema: mapOf(arrayOf(`["null","boolean"]`)), item: append([]byte{0x02, 'k'}, block(1, 0x00)...), newV: newOf[map[string][]largeUnion]},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema := avro.MustParse(test.schema)
			api := avro.Config{MaxValuesWithoutInput: 10_000}.Freeze()
			api.Register("Registered", largeRecord{})

			require.NoError(t, api.Unmarshal(schema, block(50, test.item...), test.newV()))
			allocated := allocatedBytes(func() {
				assert.ErrorIs(t, api.Unmarshal(schema, block(10_000, test.item...), test.newV()), avro.ErrMaxValuesWithoutInput)
			})
			assert.Less(t, allocated, uint64(100<<20))
		})
	}
}

func TestDecoder_EmptyItemsCountTheirMemory(t *testing.T) {
	defer ConfigTeardown()

	schema := avro.MustParse(arrayOf(`{"type":"record","name":"E","fields":[]}`))
	api := avro.Config{MaxValuesWithoutInput: 1000}.Freeze()

	require.NoError(t, api.Unmarshal(schema, block(50), new([]struct{ A int64 })))
	assert.ErrorIs(t, api.Unmarshal(schema, block(50), new([]struct{ A [1000]byte })), avro.ErrMaxValuesWithoutInput)
}

func TestDecoder_LargeItemsUseTheWholeLimit(t *testing.T) {
	defer ConfigTeardown()

	// Items of 32 KiB count 65 times each, so the limit allows for about 154 of them.
	schema := avro.MustParse(arrayOf(`{"type":"record","name":"R","fields":[{"name":"ok","type":"boolean"}]}`))
	api := avro.Config{MaxValuesWithoutInput: 10_000}.Freeze()
	for _, size := range []int{1, 7, 145} {
		items := append(avro.EncodeIntToBytes(size), make([]byte, size)...)

		var got []largeRecord
		require.NoError(t, api.Unmarshal(schema, append(bytes.Repeat(items, 145/size), 0x00), &got))
		assert.Len(t, got, 145/size*size)
	}
}

func TestDecoder_LargeItemsGetLittleToSpare(t *testing.T) {
	defer ConfigTeardown()

	schema := avro.MustParse(arrayOf(`{"type":"record","name":"R","fields":[{"name":"ok","type":"boolean"}]}`))
	const items = 1100

	var got []largeRecord
	require.NoError(t, avro.Unmarshal(schema, block(items, 0x01), &got))

	require.Len(t, got, items)
	assert.Less(t, cap(got), items*4/3)
	assert.False(t, slices.ContainsFunc(got, func(item largeRecord) bool { return !item.OK }))
}

func TestDecoder_LargeItemsAreNotCopiedForEveryBlock(t *testing.T) {
	defer ConfigTeardown()

	schema := avro.MustParse(arrayOf(`{"type":"record","name":"R","fields":[{"name":"ok","type":"boolean"},{"name":"pad","type":"string"}]}`))

	// The first block uses up the limit and the bytes of every block after it make up for just its one item.
	data := append(avro.EncodeIntToBytes(155), bytes.Repeat([]byte{0x01, 0x00}, 155)...)
	data = append(data, bytes.Repeat(append([]byte{0x02, 0x01, 0x1a}, make([]byte, 13)...), 300)...)

	allocated := allocatedBytes(func() {
		var got []largeRecord
		if err := (avro.Config{MaxValuesWithoutInput: 10_000}).Freeze().Unmarshal(schema, append(data, 0x00), &got); err != nil {
			assert.ErrorIs(t, err, avro.ErrMaxValuesWithoutInput)
		}
	})
	assert.Less(t, allocated, uint64(100<<20))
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
	schema := avro.MustParse(arrayOf(`{"type":"record","name":"R","fields":[{"name":"n","type":"long"}]}`))

	var got []padded
	require.NoError(t, avro.NewDecoderForSchema(schema, iotest.HalfReader(bytes.NewReader(append(data, 0x00)))).Decode(&got))

	require.Len(t, got, items)
	for i, item := range got {
		require.Equal(t, int64(i), item.N)
	}
}

func TestDecoder_BuildsEachDecoderOnce(t *testing.T) {
	defer ConfigTeardown()

	type node struct {
		Kids   []node `avro:"k"`
		Parent *node  `avro:"p"`
	}
	wide := `{"type":"record","name":"Wide","fields":[` + numbered(200, `{"name":"f%d","type":"int"}`) + `]}`
	nested := `"int"`
	kids := `{"type":"record","name":"K0","fields":[]}`
	for i := range 300 {
		nested = fmt.Sprintf(`{"type":"record","name":"R%d","fields":[{"name":"a","type":%s}]}`, i, nested)
		kids = fmt.Sprintf(`{"type":"record","name":"K%d","fields":[{"name":"k","type":{"type":"array","items":%s}},{"name":"p","type":"K%d"}]}`, i+1, kids, i)
	}

	tests := []struct {
		name   string
		schema string
		data   []byte
		v      any
		max    uint64
	}{
		{name: "records held by value and by pointer", schema: kids, data: make([]byte, 300), v: new(node), max: 3 << 20},
		{name: "records nested in one another", schema: nested, data: []byte{0x02}, v: new(any), max: 2 << 20},
		{
			name:   "union branch chosen by many items",
			schema: arrayOf(`["null",{"type":"record","name":"R","fields":[{"name":"n","type":` + arrayOf(wide) + `}]}]`),
			data:   block(500, 0x02, 0x00),
			v:      new(any),
			max:    2 << 20,
		},
		{
			name:   "record skipped by many fields",
			schema: `{"type":"record","name":"S","fields":[{"name":"first","type":` + wide + `},` + numbered(200, `{"name":"f%d","type":"Wide"}`) + `]}`,
			data:   make([]byte, 201*200),
			v:      &struct{}{},
			max:    300 << 10,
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

func TestDecoder_EmptyValueReplacesReusedValue(t *testing.T) {
	defer ConfigTeardown()

	const intOrString = `["null","int","string"]`
	tests := []struct {
		name   string
		schema string
		data   []byte
		reused any
		want   any
	}{
		{name: "array of scalars", schema: arrayOf(`"int"`), data: []byte{0x00}, reused: &[]int{1, 2}, want: &[]int{}},
		{name: "array of maps", schema: arrayOf(mapOf(`"int"`)), data: []byte{0x00}, reused: &[]map[string]int{{"a": 1}}, want: &[]map[string]int{}},
		{name: "null in a union held as bytes", schema: `["null","bytes"]`, data: []byte{0x00}, reused: &[]byte{1, 2, 3}, want: new([]byte)},
		{name: "null in a union held as a converter", schema: `["null","int"]`, data: []byte{0x00}, reused: new(&UnionRecord{Int: new(1)}), want: new(*UnionRecord)},
		{name: "null in a union held as a converter by value", schema: `["null","int"]`, data: []byte{0x00}, reused: &UnionRecord{Int: new(1)}, want: &UnionRecord{}},
		{name: "null in a union held as a map", schema: intOrString, data: []byte{0x00}, reused: &map[string]any{"int": 1}, want: new(map[string]any)},
		{name: "another branch of a union held as a map", schema: intOrString, data: []byte{0x02, 0x04}, reused: &map[string]any{"string": "a"}, want: &map[string]any{"int": 2}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.NoError(t, avro.Unmarshal(avro.MustParse(test.schema), test.data, test.reused))
			assert.Equal(t, test.want, test.reused)
		})
	}
}

func TestDecoder_LimitsExponentOfTextIntoRat(t *testing.T) {
	defer ConfigTeardown()

	type money struct{ big.Rat }
	schema := avro.MustParse(`"string"`)
	tests := []struct {
		text string
		want *big.Rat
	}{
		{text: "12.50", want: big.NewRat(25, 2)},
		{text: "-5e-1", want: big.NewRat(-1, 2)},
		{text: "0x1e9999", want: big.NewRat(0x1e9999, 1)},
		{text: "1e1001"},
		{text: "1E-1001"},
		{text: "0x1p9_999_999"},
		{text: "1e99999999999999999999"},
		{text: "0." + strings.Repeat("1", 10_000)},
	}

	for _, test := range tests {
		t.Run(test.text[:min(len(test.text), 30)], func(t *testing.T) {
			data, err := avro.Marshal(schema, test.text)
			require.NoError(t, err)

			var held big.Rat
			var pointed *big.Rat
			var embedded money
			var keys map[*big.Rat]any
			errs := []error{
				avro.Unmarshal(schema, data, &held),
				avro.Unmarshal(schema, data, &pointed),
				avro.Unmarshal(schema, data, &embedded),
				avro.Unmarshal(avro.MustParse(mapOf(`"null"`)), block(1, data...), &keys),
			}

			if test.want == nil {
				for _, err := range errs {
					assert.ErrorContains(t, err, "too long or its exponent too large")
				}
				return
			}
			assert.Equal(t, make([]error, 4), errs)
			got := []*big.Rat{&held, pointed, &embedded.Rat}
			for key := range keys {
				got = append(got, key)
			}
			require.Len(t, got, 4)
			for _, rat := range got {
				assert.Zero(t, test.want.Cmp(rat))
			}
		})
	}
}

func TestDecoder_DecimalHeldByValue(t *testing.T) {
	defer ConfigTeardown()

	schema := avro.MustParse(`{"type":"record","name":"R","fields":[{"name":"d","type":{"type":"bytes","logicalType":"decimal","precision":4,"scale":2}}]}`)
	type held struct {
		D     big.Rat `avro:"d"`
		After int64
	}
	got := held{After: 7}

	require.NoError(t, avro.Unmarshal(schema, []byte{0x04, 0x87, 0x78}, &got))
	assert.Equal(t, "-7714/25", got.D.RatString())
	assert.Equal(t, int64(7), got.After)

	require.Error(t, avro.Unmarshal(schema, []byte{0x04, 0x01}, &got))
	assert.Equal(t, "-7714/25", got.D.RatString())

	kept := got
	require.NoError(t, avro.Unmarshal(schema, []byte{0x02, 0x64}, &got))
	assert.Equal(t, "1", got.D.RatString())
	assert.Equal(t, "-7714/25", kept.D.RatString())
}

func TestDecoder_TextIntoNilInterfaceIsUnsupported(t *testing.T) {
	defer ConfigTeardown()

	tests := []struct {
		name   string
		schema string
		v      any
	}{
		{name: "string", schema: arrayOf(`"string"`), v: new([]encoding.TextUnmarshaler)},
		{name: "enum", schema: arrayOf(`{"type":"enum","name":"E","symbols":["a"]}`), v: new([]encoding.TextUnmarshaler)},
		{name: "map key", schema: mapOf(`"null"`), v: new(map[encoding.TextUnmarshaler]any)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.ErrorContains(t, avro.Unmarshal(avro.MustParse(test.schema), block(1, 0x00), test.v), "cannot decode into nil")
		})
	}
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

type largeRecord struct {
	OK   bool `avro:"ok"`
	Rest [1 << 15]byte
}

type largeText struct{ Rest [1 << 15]byte }

func (*largeText) UnmarshalText([]byte) error { return nil }

type largeUnion struct{ Rest [1 << 15]byte }

func (*largeUnion) FromAny(any) error   { return nil }
func (*largeUnion) ToAny() (any, error) { return true, nil }
