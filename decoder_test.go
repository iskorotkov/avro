package avro_test

import (
	"bytes"
	"fmt"
	"io"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/iskorotkov/avro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewDecoder_SchemaError(t *testing.T) {
	defer ConfigTeardown()

	schema := "{}"
	_, err := avro.NewDecoder(schema, nil)

	assert.Error(t, err)
}

func TestDecoder_DecodeUnsupportedTypeError(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x01}
	schema := avro.NewPrimitiveSchema(avro.Type("test"), nil)
	dec := avro.NewDecoderForSchema(schema, bytes.NewReader(data))

	var b bool
	err := dec.Decode(&b)

	assert.Error(t, err)
}

func TestDecoder_DecodeEmptyReader(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{}
	schema := "boolean"
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var b bool
	err := dec.Decode(b)

	assert.Error(t, err)
}

func TestDecoder_DecodeNonPtr(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x01}
	schema := "boolean"
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var b bool
	err := dec.Decode(b)

	assert.Error(t, err)
}

func TestDecoder_DecodeNilPtr(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x01}
	schema := "boolean"
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	err := dec.Decode((*bool)(nil))

	assert.Error(t, err)
}

func TestUnmarshal(t *testing.T) {
	defer ConfigTeardown()

	schema := avro.MustParse("int")

	var i int
	err := avro.Unmarshal(schema, []byte{0xE2, 0x03}, &i)

	require.NoError(t, err)
	assert.Equal(t, 241, i)
}

func TestUnmarshal_Ptr(t *testing.T) {
	defer ConfigTeardown()

	schema := avro.MustParse("boolean")

	var b bool
	err := avro.Unmarshal(schema, []byte{0x01}, b)

	assert.Error(t, err)
}

func TestUnmarshal_NilPtr(t *testing.T) {
	defer ConfigTeardown()

	schema := avro.MustParse("boolean")

	err := avro.Unmarshal(schema, []byte{0x01}, (*bool)(nil))

	assert.Error(t, err)
}

// recordOf wraps a field type in a record, so that skipping reads it too.
func recordOf(fieldType string) avro.Schema {
	return avro.MustParse(`{"type":"record","name":"Outer","fields":[{"name":"F","type":` + fieldType + `}]}`)
}

func TestDecoder_BlockCountExceedsRemainingInput(t *testing.T) {
	defer ConfigTeardown()

	tests := []struct {
		name      string
		fieldType string
		newTyped  func() any
		data      []byte
	}{
		{
			name:      "long array",
			fieldType: `{"type":"array","items":"long"}`,
			newTyped:  func() any { return &struct{ F []int64 }{} },
			data:      append(avro.EncodeIntToBytes(3), 0x02, 0x04),
		},
		{
			name:      "float array at four bytes per item",
			fieldType: `{"type":"array","items":"float"}`,
			newTyped:  func() any { return &struct{ F []float32 }{} },
			data:      append(avro.EncodeIntToBytes(4), make([]byte, 15)...),
		},
		{
			name:      "double array at eight bytes per item",
			fieldType: `{"type":"array","items":"double"}`,
			newTyped:  func() any { return &struct{ F []float64 }{} },
			data:      append(avro.EncodeIntToBytes(4), make([]byte, 31)...),
		},
		{
			name:      "record array",
			fieldType: `{"type":"array","items":{"type":"record","name":"Item","fields":[{"name":"a","type":"long"},{"name":"b","type":"string"}]}}`,
			newTyped: func() any {
				return &struct {
					F []struct {
						A int64  `avro:"a"`
						B string `avro:"b"`
					}
				}{}
			},
			data: append(avro.EncodeIntToBytes(3), 0x02, 0x00, 0x04, 0x00, 0x06),
		},
		{
			// The count times the item size is 2^IntSize, which wraps to zero in int arithmetic.
			name:      "fixed array whose size in bytes overflows",
			fieldType: `{"type":"array","items":{"type":"fixed","name":"Item","size":65536}}`,
			newTyped:  func() any { return &struct{ F []any }{} },
			data:      avro.EncodeIntToBytes(1 << (strconv.IntSize - 16)),
		},
		{
			name:      "map",
			fieldType: `{"type":"map","values":"int"}`,
			newTyped:  func() any { return &struct{ F map[string]int }{} },
			data:      append(avro.EncodeIntToBytes(3), 0x02, 'a', 0x02, 0x02, 'b'),
		},
		{
			name:      "map with text unmarshaler keys",
			fieldType: `{"type":"map","values":"int"}`,
			newTyped:  func() any { return &struct{ F map[*textUnmarshallerInt]int }{} },
			data:      append(avro.EncodeIntToBytes(3), 0x02, '1', 0x02, 0x02, '2'),
		},
		{
			name:      "map of null",
			fieldType: `{"type":"map","values":"null"}`,
			newTyped:  func() any { return &struct{ F map[string]any }{} },
			data:      append(avro.EncodeIntToBytes(3), 0x02, 'a'),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			for _, o := range decodeAllWays(avro.DefaultConfig, recordOf(test.fieldType), test.newTyped, test.data) {
				assert.ErrorIs(t, o.err, io.ErrUnexpectedEOF, o.way)
				// A stream of unknown length finds the count too large only where its input ends.
				if !o.unknownLength {
					assert.ErrorContains(t, o.err, "block count exceeds remaining input", o.way)
				}
			}
		})
	}
}

func TestUnmarshal_LimitsItemsOfOneCollectionAndOfAll(t *testing.T) {
	defer ConfigTeardown()

	const (
		intArray = `{"type":"array","items":"int"}`
		intMap   = `{"type":"map","values":"int"}`
	)
	threeItems := []byte{0x06, 0x02, 0x04, 0x06, 0x00}
	twoItems := []byte{0x04, 0x02, 0x04, 0x00}
	threeEntries := []byte{0x06, 0x02, 'a', 0x02, 0x02, 'b', 0x04, 0x02, 'c', 0x06, 0x00}

	each := avro.Config{MaxSliceAllocSize: 3, MaxMapAllocSize: 3}
	all := avro.Config{MaxTotalItems: 5}
	tests := []struct {
		name    string
		cfg     avro.Config
		a, b    string
		data    []byte
		got     any
		wantErr error
	}{
		{name: "arrays within the limit of each", cfg: each, a: intArray, b: intArray, data: slices.Concat(threeItems, threeItems), got: &struct{ A, B []int }{}},
		{name: "maps within the limit of each", cfg: each, a: intMap, b: intMap, data: slices.Concat(threeEntries, threeEntries), got: &struct{ A, B map[string]int }{}},
		{name: "array over its limit", cfg: avro.Config{MaxSliceAllocSize: 2}, a: intMap, b: intArray, data: slices.Concat(threeEntries, threeItems), got: &struct {
			A map[string]int
			B []int
		}{}, wantErr: avro.ErrMaxSliceAllocSize},
		{name: "map over its limit", cfg: avro.Config{MaxMapAllocSize: 2}, a: intArray, b: intMap, data: slices.Concat(threeItems, threeEntries), got: &struct {
			A []int
			B map[string]int
		}{}, wantErr: avro.ErrMaxMapAllocSize},
		{name: "map of text keys over its limit", cfg: avro.Config{MaxMapAllocSize: 2}, a: intArray, b: intMap, data: slices.Concat(threeItems, threeEntries), got: &struct {
			A []int
			B map[*textUnmarshallerInt]int
		}{}, wantErr: avro.ErrMaxMapAllocSize},
		{name: "skipped array over the limit of each", cfg: avro.Config{MaxSliceAllocSize: 2}, a: intArray, b: intArray, data: slices.Concat(threeItems, twoItems), got: &struct{ B []int }{}},
		{name: "arrays within the total limit", cfg: all, a: intArray, b: intArray, data: slices.Concat(threeItems, twoItems), got: &struct{ A, B []int }{}},
		{name: "arrays over the total limit", cfg: all, a: intArray, b: intArray, data: slices.Concat(threeItems, threeItems), got: &struct{ A, B []int }{}, wantErr: avro.ErrMaxTotalItems},
		{name: "array and map over the total limit", cfg: all, a: intArray, b: intMap, data: slices.Concat(threeItems, threeEntries), got: &struct {
			A []int
			B map[string]int
		}{}, wantErr: avro.ErrMaxTotalItems},
		{name: "skipped map and array over the total limit", cfg: all, a: intMap, b: intArray, data: slices.Concat(threeEntries, threeItems), got: &struct{ B []int }{}, wantErr: avro.ErrMaxTotalItems},
		{
			// The interface decodes into its pointer with a nested ReadVal, which shares the outer limit.
			name: "array inside an interface holding a pointer", cfg: all, a: intArray, b: intArray, data: slices.Concat(threeItems, threeItems), got: &struct {
				A []int
				B any
			}{B: &[]int{}}, wantErr: avro.ErrMaxTotalItems,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema := avro.MustParse(`{"type":"record","name":"R","fields":[
				{"name":"A","type":` + test.a + `},
				{"name":"B","type":` + test.b + `}
			]}`)

			err := test.cfg.Freeze().Unmarshal(schema, test.data, test.got)

			require.ErrorIs(t, err, test.wantErr)
		})
	}
}

func TestDecoder_ValuesWithoutInputAreCapped(t *testing.T) {
	defer ConfigTeardown()

	// Each record of nulls builds 101 values that take no bytes: its 100 fields and itself.
	// Each byte a value reads allows four more such values beyond the limit.
	nulls := make([]string, 100)
	for i := range nulls {
		nulls[i] = fmt.Sprintf(`{"name":"n%d","type":"null"}`, i)
	}
	nullRecord := `{"type":"record","name":"Z","fields":[` + strings.Join(nulls, ",") + `]}`
	intAndNulls := `{"type":"record","name":"Z","fields":[{"name":"i","type":"int"},` + strings.Join(nulls, ",") + `]}`
	// An item that takes no bytes counts as 16 values.
	const atDefault = 1 << 16
	block := func(n int, item []byte) []byte {
		return append(append(avro.EncodeIntToBytes(n), bytes.Repeat(item, n)...), 0x00)
	}

	// Each record of four nulls and a one-letter string takes two bytes.
	nullsAndString := `{"type":"record","name":"S","fields":[` + strings.Join(nulls[:4], ",") + `,{"name":"s","type":"string"}]}`

	tests := []struct {
		name      string
		cfg       avro.Config
		fieldType string
		newTyped  func() any
		data      []byte
		wantErr   error
	}{
		{
			name:      "null items at the default limit",
			fieldType: `{"type":"array","items":"null"}`,
			newTyped:  func() any { return &struct{ F []struct{} }{} },
			data:      block(atDefault, nil),
		},
		{
			name:      "null items over the default limit",
			fieldType: `{"type":"array","items":"null"}`,
			newTyped:  func() any { return &struct{ F []struct{} }{} },
			data:      block(atDefault+100, nil),
			wantErr:   avro.ErrMaxValuesWithoutInput,
		},
		{
			// Each inner array alone fits the limit; the fifth goes over it only because they share it.
			name:      "nested arrays within the shared limit",
			cfg:       avro.Config{MaxValuesWithoutInput: 2000},
			fieldType: `{"type":"array","items":{"type":"array","items":"null"}}`,
			newTyped:  func() any { return &struct{ F [][]struct{} }{} },
			data:      block(4, block(30, nil)),
		},
		{
			name:      "nested arrays over the shared limit",
			cfg:       avro.Config{MaxValuesWithoutInput: 2000},
			fieldType: `{"type":"array","items":{"type":"array","items":"null"}}`,
			newTyped:  func() any { return &struct{ F [][]struct{} }{} },
			data:      block(5, block(30, nil)),
			wantErr:   avro.ErrMaxValuesWithoutInput,
		},
		{
			// Each level holds the one below twice, so ten levels build 3071 nulls and records from no input.
			name:      "records doubled by name in the value itself",
			cfg:       avro.Config{MaxValuesWithoutInput: 1000},
			fieldType: avro.DAGSchema(10, `"null"`),
			newTyped:  newAny,
			data:      []byte{0x00},
			wantErr:   avro.ErrMaxValuesWithoutInput,
		},
		{
			// Decoding a record that holds itself without a union fails only at the nesting limit, after building every level.
			name:      "record holding itself directly",
			fieldType: `{"type":"record","name":"S","fields":[{"name":"d","type":` + avro.DAGSchema(6, `"null"`) + `},{"name":"s","type":"S"}]}`,
			newTyped:  newAny,
			data:      []byte{0x00},
			wantErr:   avro.ErrMaxValuesWithoutInput,
		},
		{
			name:      "records doubled by name in the value itself within the limit",
			cfg:       avro.Config{MaxValuesWithoutInput: 1000},
			fieldType: avro.DAGSchema(8, `"null"`),
			newTyped:  newAny,
			data:      []byte{0x00},
		},
		{
			name:      "records of nulls counted by their fields",
			cfg:       avro.Config{MaxValuesWithoutInput: 1000},
			fieldType: `{"type":"array","items":` + nullRecord + `}`,
			newTyped:  newAny,
			data:      block(10, nil),
			wantErr:   avro.ErrMaxValuesWithoutInput,
		},
		{
			// Each int allows four of its record's 100 nulls.
			name:      "records of an int and nulls beyond what their bytes allow",
			cfg:       avro.Config{MaxValuesWithoutInput: 1000},
			fieldType: `{"type":"array","items":` + intAndNulls + `}`,
			newTyped:  newAny,
			data:      block(12, []byte{0x02}),
			wantErr:   avro.ErrMaxValuesWithoutInput,
		},
		{
			name:      "records of nulls and a string within what their bytes allow",
			cfg:       avro.Config{MaxValuesWithoutInput: 10},
			fieldType: `{"type":"array","items":` + nullsAndString + `}`,
			newTyped:  newAny,
			data:      block(1000, []byte{0x02, 'x'}),
		},
		{
			name:      "fixed values of size zero",
			cfg:       avro.Config{MaxValuesWithoutInput: 10},
			fieldType: `{"type":"array","items":{"type":"fixed","name":"E","size":0}}`,
			newTyped:  newAny,
			data:      block(100, nil),
			wantErr:   avro.ErrMaxValuesWithoutInput,
		},
		{
			// Each item holds the record of nulls twice, once by name: 2 × 101 values and the item itself.
			name:      "records reached by name",
			cfg:       avro.Config{MaxValuesWithoutInput: 1500},
			fieldType: `{"type":"array","items":{"type":"record","name":"Pair","fields":[{"name":"a","type":` + nullRecord + `},{"name":"b","type":"Z"}]}}`,
			newTyped:  newAny,
			data:      block(10, nil),
			wantErr:   avro.ErrMaxValuesWithoutInput,
		},
		{
			name:      "map values of nulls",
			cfg:       avro.Config{MaxValuesWithoutInput: 900},
			fieldType: `{"type":"map","values":` + nullRecord + `}`,
			newTyped:  func() any { return &struct{ F map[string]struct{} }{} },
			data:      append(append(avro.EncodeIntToBytes(10), bytes.Repeat([]byte{0x02, 'k'}, 10)...), 0x00),
			wantErr:   avro.ErrMaxValuesWithoutInput,
		},
		{
			name:      "union branches of nulls",
			cfg:       avro.Config{MaxValuesWithoutInput: 900},
			fieldType: `{"type":"array","items":["null",` + nullRecord + `]}`,
			newTyped:  newAny,
			data:      block(10, []byte{0x02}),
			wantErr:   avro.ErrMaxValuesWithoutInput,
		},
		{
			name:      "union branches of nulls within the limit",
			cfg:       avro.Config{MaxValuesWithoutInput: 1000},
			fieldType: `{"type":"array","items":["null",` + nullRecord + `]}`,
			newTyped:  newAny,
			data:      block(10, []byte{0x02}),
		},
		{
			name:      "nullable items left null",
			cfg:       avro.Config{MaxValuesWithoutInput: 10},
			fieldType: `{"type":"array","items":["null","int"]}`,
			newTyped:  newAny,
			data:      block(20, []byte{0x00}),
		},
		{
			name:      "map of nulls, each behind its key",
			cfg:       avro.Config{MaxValuesWithoutInput: 10},
			fieldType: `{"type":"map","values":"null"}`,
			newTyped:  func() any { return &struct{ F map[string]struct{} }{} },
			data:      append(append(avro.EncodeIntToBytes(20), bytes.Repeat([]byte{0x02, 'k'}, 20)...), 0x00),
		},
		{
			name:      "limit disabled",
			cfg:       avro.Config{MaxValuesWithoutInput: -1},
			fieldType: `{"type":"array","items":"null"}`,
			newTyped:  func() any { return &struct{ F []struct{} }{} },
			data:      block(atDefault+100, nil),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			for _, o := range decodeAllWays(test.cfg.Freeze(), recordOf(test.fieldType), test.newTyped, test.data) {
				assert.ErrorIs(t, o.err, test.wantErr, o.way)
			}
		})
	}
}

func TestDecoder_ValueInsideAnotherIsChargedOnce(t *testing.T) {
	defer ConfigTeardown()

	// The record builds four values without input: itself and its three nulls. Decoding into an interface that already
	// holds a pointer decodes it again inside the value, which must not charge them twice.
	schema := avro.MustParse(`{"type":"record","name":"K","fields":[{"name":"a","type":"null"},{"name":"b","type":"null"},{"name":"c","type":"null"}]}`)
	api := avro.Config{MaxValuesWithoutInput: 4}.Freeze()

	var v any = &struct{}{}
	err := api.Unmarshal(schema, []byte{0x00}, &v)

	require.NoError(t, err)
}

func TestDecoder_StreamingForgedCountAllocatesInChunks(t *testing.T) {
	defer ConfigTeardown()

	// Allocating the whole count up front would take more than the 16 MiB allowed below.
	tests := []struct {
		name   string
		schema string
		count  int
		v      any
	}{
		{
			name:   "record array",
			schema: `{"type":"array","items":{"type":"record","name":"R","fields":[{"name":"a","type":"long"},{"name":"b","type":"string"}]}}`,
			count:  4_000_000,
			v: new([]struct {
				A int64  `avro:"a"`
				B string `avro:"b"`
			}),
		},
		{name: "long array", schema: `{"type":"array","items":"long"}`, count: 4_000_000, v: new([]int64)},
		{name: "large fixed array", schema: `{"type":"array","items":{"type":"fixed","name":"F","size":65536}}`, count: 4000, v: new([][65536]byte)},
		{name: "double array", schema: `{"type":"array","items":"double"}`, count: 4_000_000, v: new([]float64)},
		{name: "map", schema: `{"type":"map","values":"int"}`, count: 4_000_000, v: new(map[string]int)},
		{name: "map with unmarshaler keys", schema: `{"type":"map","values":"int"}`, count: 4_000_000, v: new(map[*textUnmarshallerInt]int)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			// OneByteReader hides the input length, as a network stream would.
			data := iotest.OneByteReader(bytes.NewReader(avro.EncodeIntToBytes(test.count)))
			dec := avro.NewDecoderForSchema(avro.MustParse(test.schema), data)

			allocated := allocatedBytes(func() {
				err := dec.Decode(test.v)
				require.ErrorIs(t, err, io.ErrUnexpectedEOF)
			})

			assert.Less(t, allocated, uint64(16<<20))
		})
	}
}

// largeBlock is a config whose encoder writes arrays and maps of up to 2^21 items as one block, as other Avro writers do.
func largeBlock() avro.API {
	return avro.Config{BlockLength: 1 << 21}.Freeze()
}

func TestDecoder_BlockBackedByInputAllocatesInOneStep(t *testing.T) {
	defer ConfigTeardown()

	const items = 100_000
	type item struct {
		A int64  `avro:"a"`
		B string `avro:"b"`
	}
	entries := make(map[string]int64, items)
	for i := range items {
		entries[strconv.Itoa(i)] = int64(i)
	}

	tests := []struct {
		name     string
		schema   string
		value    any
		newTyped func() any
	}{
		{name: "long array", schema: `{"type":"array","items":"long"}`, value: make([]int64, items), newTyped: func() any { return new([]int64) }},
		{
			name:     "record array",
			schema:   `{"type":"array","items":{"type":"record","name":"Item","fields":[{"name":"a","type":"long"},{"name":"b","type":"string"}]}}`,
			value:    make([]item, items),
			newTyped: func() any { return new([]item) },
		},
		{name: "generic array", schema: `{"type":"array","items":"long"}`, value: make([]int64, items), newTyped: newAny},
		{name: "map", schema: `{"type":"map","values":"long"}`, value: entries, newTyped: func() any { return new(map[string]int64) }},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema := avro.MustParse(test.schema)
			data, err := largeBlock().Marshal(schema, test.value)
			require.NoError(t, err)

			// A stream of unknown length cannot trust the count, so it grows step by step and allocates more.
			stepByStep := allocatedBytes(func() {
				require.NoError(t, avro.NewDecoderForSchema(schema, iotest.OneByteReader(bytes.NewReader(data))).Decode(test.newTyped()))
			})
			allocated := allocatedBytes(func() {
				require.NoError(t, avro.Unmarshal(schema, data, test.newTyped()))
			})

			assert.Less(t, allocated, stepByStep*3/4)
		})
	}
}

func TestDecoder_LargeFixedIsCheckedBeforeAllocating(t *testing.T) {
	defer ConfigTeardown()

	// Allocating the 64 MiB fixed before reading would take more than the 16 MiB allowed below.
	const fixed = `{"type":"fixed","name":"F","size":67108864}`
	short := []byte{0x01, 0x02, 0x03}

	tests := []struct {
		name   string
		decode func(api avro.API) error
	}{
		{
			name:   "generic",
			decode: func(api avro.API) error { var v any; return api.Unmarshal(avro.MustParse(fixed), short, &v) },
		},
		{
			name: "union branch, generic",
			decode: func(api avro.API) error {
				var v any
				return api.Unmarshal(avro.MustParse(`["null",`+fixed+`]`), append([]byte{0x02}, short...), &v)
			},
		},
		{
			name: "ReadNext",
			decode: func(api avro.API) error {
				r := avro.NewReader(nil, 0, avro.WithReaderConfig(api)).Reset(short)
				r.ReadNext(avro.MustParse(fixed))
				return r.Error
			},
		},
		{
			name: "stream, generic",
			decode: func(api avro.API) error {
				var v any
				return api.NewDecoder(avro.MustParse(fixed), iotest.OneByteReader(bytes.NewReader(short))).Decode(&v)
			},
		},
		{
			name: "stream, ReadNext",
			decode: func(api avro.API) error {
				r := avro.NewReader(iotest.OneByteReader(bytes.NewReader(short)), 16, avro.WithReaderConfig(api))
				r.ReadNext(avro.MustParse(fixed))
				return r.Error
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			api := avro.Config{DisableCaching: true}.Freeze()

			allocated := allocatedBytes(func() {
				err := test.decode(api)
				require.ErrorIs(t, err, io.ErrUnexpectedEOF)
			})

			assert.Less(t, allocated, uint64(16<<20))
		})
	}
}

func allocatedBytes(fn func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

func TestUnmarshal_ResolvedSchemasPassRemainingInputCheck(t *testing.T) {
	defer ConfigTeardown()

	type narrow struct {
		A int `avro:"a"`
	}
	type wide struct {
		A int     `avro:"a"`
		B string  `avro:"b"`
		C float64 `avro:"c"`
	}

	tests := []struct {
		name   string
		writer string
		reader string
		value  any
		got    any
		want   any
	}{
		{
			name:   "int array read as double",
			writer: `{"type":"array","items":"int"}`,
			reader: `{"type":"array","items":"double"}`,
			value:  []int32{1, 2, 3, 4, 5, 6, 7, 8, 9, 10},
			got:    new([]float64),
			want:   &[]float64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10},
		},
		{
			name:   "float array read as double",
			writer: `{"type":"array","items":"float"}`,
			reader: `{"type":"array","items":"double"}`,
			value:  []float32{1, 2, 3, 4},
			got:    new([]float64),
			want:   &[]float64{1, 2, 3, 4},
		},
		{
			name:   "int map read as double",
			writer: `{"type":"map","values":"int"}`,
			reader: `{"type":"map","values":"double"}`,
			value:  map[string]int32{"a": 1, "b": 2, "c": 3},
			got:    new(map[string]float64),
			want:   &map[string]float64{"a": 1, "b": 2, "c": 3},
		},
		{
			name:   "records with added default fields",
			writer: `{"type":"array","items":{"type":"record","name":"R","fields":[{"name":"a","type":"int"}]}}`,
			reader: `{"type":"array","items":{"type":"record","name":"R","fields":[
				{"name":"a","type":"int"},
				{"name":"b","type":"string","default":"x"},
				{"name":"c","type":"double","default":1.5}
			]}}`,
			value: []narrow{{A: 1}, {A: 2}, {A: 3}},
			got:   new([]wide),
			want:  &[]wide{{A: 1, B: "x", C: 1.5}, {A: 2, B: "x", C: 1.5}, {A: 3, B: "x", C: 1.5}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			writer := avro.MustParse(test.writer)
			data, err := avro.Marshal(writer, test.value)
			require.NoError(t, err)
			resolved, err := avro.NewSchemaCompatibility().Resolve(avro.MustParse(test.reader), writer)
			require.NoError(t, err)

			require.NoError(t, avro.Unmarshal(resolved, data, test.got))
			assert.Equal(t, test.want, test.got)
		})
	}
}
