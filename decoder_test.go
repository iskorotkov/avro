package avro_test

import (
	"bytes"
	"errors"
	"io"
	"slices"
	"strconv"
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

func TestDecoder_BlockCountExceedsRemainingInput(t *testing.T) {
	defer ConfigTeardown()

	type item struct {
		A int64  `avro:"a"`
		B string `avro:"b"`
	}
	const itemSchema = `{"type":"record","name":"Item","fields":[{"name":"a","type":"long"},{"name":"b","type":"string"}]}`
	three := func(rest ...byte) []byte { return append(avro.EncodeIntToBytes(3), rest...) }

	tests := []struct {
		name      string
		fieldType string
		newTyped  func() any
		data      []byte
	}{
		{name: "longs", fieldType: arrayOf(`"long"`), newTyped: newOf[outer[[]int64]], data: three(0x02, 0x04)},
		{name: "floats at four bytes per item", fieldType: arrayOf(`"float"`), newTyped: newOf[outer[[]float32]], data: three(make([]byte, 11)...)},
		{name: "doubles at eight bytes per item", fieldType: arrayOf(`"double"`), newTyped: newOf[outer[[]float64]], data: three(make([]byte, 23)...)},
		{name: "records", fieldType: arrayOf(itemSchema), newTyped: newOf[outer[[]item]], data: three(0x02, 0x00, 0x04, 0x00, 0x06)},
		{
			// The count times the item size is 2^IntSize, which wraps to zero in int arithmetic.
			name:      "fixed items whose size in bytes overflows",
			fieldType: arrayOf(`{"type":"fixed","name":"Item","size":65536}`),
			newTyped:  newOf[outer[[]any]],
			data:      avro.EncodeIntToBytes(1 << (strconv.IntSize - 16)),
		},
		{name: "map", fieldType: mapOf(`"int"`), newTyped: newOf[outer[map[string]int]], data: three(0x02, 'a', 0x02, 0x02, 'b')},
		{name: "map with text keys", fieldType: mapOf(`"int"`), newTyped: newOf[outer[map[*textUnmarshallerInt]int]], data: three(0x02, '1', 0x02, 0x02, '2')},
		{name: "map of nulls", fieldType: mapOf(`"null"`), newTyped: newOf[outer[map[string]any]], data: three(0x02, 'a')},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			for _, o := range decodeAllWays(avro.DefaultConfig, recordOf(test.fieldType), test.newTyped, test.data) {
				assert.ErrorIs(t, o.err, io.ErrUnexpectedEOF, o.way)
				if !o.unknownLength {
					assert.ErrorContains(t, o.err, "block count exceeds remaining input", o.way)
				}
			}
		})
	}
}

func TestDecoder_LimitsItemsOfEachCollectionAndOfAll(t *testing.T) {
	defer ConfigTeardown()

	arrayOfMaps := arrayOf(mapOf(`"int"`))
	mapOfArrays := mapOf(arrayOf(`"int"`))
	twoEntries := []byte{0x02, 0x02, '1', 0x02, 0x02, 0x02, '2', 0x02, 0x00}
	twoMaps := slices.Concat([]byte{0x02}, twoEntries, []byte{0x02}, twoEntries, []byte{0x00})
	twoArrays := []byte{0x02, 0x02, '1', 0x02, 0x02, 0x02, 0x02, 0x00, 0x02, 0x02, '2', 0x02, 0x02, 0x02, 0x02, 0x00, 0x00}

	tests := []struct {
		name     string
		cfg      avro.Config
		schema   string
		newTyped func() any
		data     []byte
		wantErr  error
	}{
		{name: "array of maps at the limits", cfg: avro.Config{MaxSliceAllocSize: 2, MaxMapAllocSize: 2, MaxTotalItems: 6}, schema: arrayOfMaps, newTyped: newOf[[]map[string]int], data: twoMaps},
		{name: "map of arrays at the limits", cfg: avro.Config{MaxSliceAllocSize: 2, MaxMapAllocSize: 2, MaxTotalItems: 6}, schema: mapOfArrays, newTyped: newOf[map[string][]int], data: twoArrays},
		{name: "array too long", cfg: avro.Config{MaxSliceAllocSize: 1}, schema: arrayOfMaps, newTyped: newOf[[]map[string]int], data: twoMaps, wantErr: avro.ErrMaxSliceAllocSize},
		{name: "array of numbers too long", cfg: avro.Config{MaxSliceAllocSize: 1}, schema: mapOfArrays, newTyped: newOf[map[string][]int], data: twoArrays, wantErr: avro.ErrMaxSliceAllocSize},
		{name: "map too long", cfg: avro.Config{MaxMapAllocSize: 1}, schema: arrayOfMaps, newTyped: newOf[[]map[string]int], data: twoMaps, wantErr: avro.ErrMaxMapAllocSize},
		{name: "map with text keys too long", cfg: avro.Config{MaxMapAllocSize: 1}, schema: arrayOfMaps, newTyped: newOf[[]map[*textUnmarshallerInt]int], data: twoMaps, wantErr: avro.ErrMaxMapAllocSize},
		{name: "too many in an array of maps", cfg: avro.Config{MaxTotalItems: 5}, schema: arrayOfMaps, newTyped: newOf[[]map[string]int], data: twoMaps, wantErr: avro.ErrMaxTotalItems},
		{name: "too many in a map of arrays", cfg: avro.Config{MaxTotalItems: 5}, schema: mapOfArrays, newTyped: newOf[map[string][]int], data: twoArrays, wantErr: avro.ErrMaxTotalItems},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			for _, o := range decodeAllWays(test.cfg.Freeze(), avro.MustParse(test.schema), test.newTyped, test.data) {
				assert.ErrorIs(t, o.err, test.wantErr, o.way)
			}
		})
	}
}

func TestUnmarshal_SkippedAndNestedItemsCountTowardTheTotal(t *testing.T) {
	defer ConfigTeardown()

	threeItems := block(3, 0x02)
	threeEntries := block(3, 0x02, 'a', 0x02)
	total := avro.Config{MaxTotalItems: 5}

	tests := []struct {
		name    string
		cfg     avro.Config
		a, b    string
		data    []byte
		got     any
		wantErr error
	}{
		{name: "skipped array over the limit of each", cfg: avro.Config{MaxSliceAllocSize: 2}, a: arrayOf(`"int"`), b: arrayOf(`"int"`), data: slices.Concat(threeItems, block(2, 0x02)), got: &struct{ B []int }{}},
		{name: "skipped array", cfg: total, a: arrayOf(`"int"`), b: arrayOf(`"int"`), data: slices.Concat(threeItems, threeItems), got: &struct{ B []int }{}, wantErr: avro.ErrMaxTotalItems},
		{name: "skipped map", cfg: total, a: mapOf(`"int"`), b: arrayOf(`"int"`), data: slices.Concat(threeEntries, threeItems), got: &struct{ B []int }{}, wantErr: avro.ErrMaxTotalItems},
		{name: "array inside an interface holding a pointer", cfg: total, a: arrayOf(`"int"`), b: arrayOf(`"int"`), data: slices.Concat(threeItems, threeItems), got: &struct {
			A []int
			B any
		}{B: &[]int{}}, wantErr: avro.ErrMaxTotalItems},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema := avro.MustParse(`{"type":"record","name":"R","fields":[{"name":"A","type":` + test.a + `},{"name":"B","type":` + test.b + `}]}`)

			err := test.cfg.Freeze().Unmarshal(schema, test.data, test.got)

			assert.ErrorIs(t, err, test.wantErr)
		})
	}
}

func TestDecoder_ForgedSizesAllocateLittle(t *testing.T) {
	defer ConfigTeardown()

	type item struct {
		A int64  `avro:"a"`
		B string `avro:"b"`
	}
	const (
		largeFixed = `{"type":"fixed","name":"F","size":67108864}`
		itemSchema = `{"type":"record","name":"R","fields":[{"name":"a","type":"long"},{"name":"b","type":"string"}]}`
	)
	fourMillion := avro.EncodeIntToBytes(4_000_000)

	tests := []struct {
		name     string
		schema   string
		newTyped func() any
		data     []byte
	}{
		{name: "records", schema: arrayOf(itemSchema), newTyped: newOf[[]item], data: fourMillion},
		{name: "longs", schema: arrayOf(`"long"`), newTyped: newOf[[]int64], data: fourMillion},
		{name: "doubles", schema: arrayOf(`"double"`), newTyped: newOf[[]float64], data: fourMillion},
		{name: "large fixed items", schema: arrayOf(`{"type":"fixed","name":"F","size":65536}`), newTyped: newOf[[][65536]byte], data: avro.EncodeIntToBytes(4000)},
		{name: "map", schema: mapOf(`"int"`), newTyped: newOf[map[string]int], data: fourMillion},
		{name: "map with text keys", schema: mapOf(`"int"`), newTyped: newOf[map[*textUnmarshallerInt]int], data: fourMillion},
		{name: "fixed", schema: largeFixed, newTyped: newOf[any], data: []byte{0x01}},
		{name: "fixed in a union", schema: `["null",` + largeFixed + `]`, newTyped: newOf[any], data: []byte{0x02, 0x01}},
		{
			// Each record holds the next in the first of its many fields, so all are open before any other field is read.
			name:     "wide records",
			schema:   `{"type":"record","name":"N","fields":[{"name":"next","type":["null","N"]},` + numbered(1000, `{"name":"f%d","type":"int"}`) + `]}`,
			newTyped: newOf[any],
			data:     bytes.Repeat([]byte{0x02}, 2000),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema := avro.MustParse(test.schema)

			allocated := allocatedBytes(func() {
				for _, o := range decodeAllWays(avro.DefaultConfig, schema, test.newTyped, test.data) {
					assert.ErrorIs(t, o.err, io.ErrUnexpectedEOF, o.way)
				}
			})

			assert.Less(t, allocated, uint64(16<<20))
		})
	}
}

func TestDecoder_BlockBackedByInputAllocatesInOneStep(t *testing.T) {
	defer ConfigTeardown()

	for _, test := range largeBlockCases() {
		t.Run(test.name, func(t *testing.T) {
			schema := avro.MustParse(test.schema)
			data, err := largeBlock().Marshal(schema, test.value)
			require.NoError(t, err)

			// A stream of unknown length cannot trust the count, so it grows step by step.
			stepByStep := allocatedBytes(func() {
				require.NoError(t, avro.NewDecoderForSchema(schema, hideLength(data)).Decode(test.newTyped()))
			})
			allocated := allocatedBytes(func() {
				require.NoError(t, avro.Unmarshal(schema, data, test.newTyped()))
			})

			assert.Less(t, allocated, stepByStep*3/4)
		})
	}
}

func TestUnmarshal_ResolvedSchemasPassRemainingInputCheck(t *testing.T) {
	defer ConfigTeardown()

	type item struct {
		A int     `avro:"a"`
		B string  `avro:"b"`
		C []int64 `avro:"c"`
	}
	withFields := func(fields string) string {
		return arrayOf(`{"type":"record","name":"R","fields":[{"name":"a","type":"int"}` + fields + `]}`)
	}

	tests := []struct {
		name           string
		writer, reader string
		data           []byte
		got, want      any
	}{
		{name: "int array read as double", writer: arrayOf(`"int"`), reader: arrayOf(`"double"`), data: block(3, 0x02), got: new([]float64), want: &[]float64{1, 1, 1}},
		{name: "int map read as double", writer: mapOf(`"int"`), reader: mapOf(`"double"`), data: block(1, 0x02, 'a', 0x02), got: new(map[string]float64), want: &map[string]float64{"a": 1}},
		{
			name:   "records with added default fields",
			writer: withFields(""),
			reader: withFields(`,{"name":"b","type":"string","default":"x"},{"name":"c","type":` + arrayOf(`"long"`) + `,"default":[1,2]}`),
			data:   block(100, 0x02),
			got:    new([]item),
			want:   new(slices.Repeat([]item{{A: 1, B: "x", C: []int64{1, 2}}}, 100)),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.NoError(t, avro.Unmarshal(resolve(t, test.reader, test.writer), test.data, test.got))
			assert.Equal(t, test.want, test.got)
		})
	}
}

type largeBlockCase struct {
	name     string
	schema   string
	value    any
	newTyped func() any
}

// largeBlockCases returns arrays and maps of 100,000 items.
func largeBlockCases() []largeBlockCase {
	const items = 100_000
	type item struct {
		A int64  `avro:"a"`
		B string `avro:"b"`
	}
	const itemSchema = `{"type":"record","name":"Item","fields":[{"name":"a","type":"long"},{"name":"b","type":"string"}]}`
	return []largeBlockCase{
		{name: "long array", schema: arrayOf(`"long"`), value: make([]int64, items), newTyped: newOf[[]int64]},
		{name: "record array", schema: arrayOf(itemSchema), value: make([]item, items), newTyped: newOf[[]item]},
		{name: "generic array", schema: arrayOf(`"long"`), value: make([]int64, items), newTyped: newOf[any]},
		{name: "map", schema: mapOf(`"long"`), value: numberedEntries(items), newTyped: newOf[map[string]int64]},
	}
}

func TestDecoder_DecodeReturnsReaderErrorBetweenValues(t *testing.T) {
	errReset := errors.New("connection reset")
	dec, err := avro.NewDecoder("int", io.MultiReader(bytes.NewReader([]byte{0x36}), iotest.ErrReader(errReset)))
	require.NoError(t, err)

	var got int
	require.NoError(t, dec.Decode(&got))
	assert.Equal(t, 27, got)
	require.ErrorIs(t, dec.Decode(&got), errReset)
}
