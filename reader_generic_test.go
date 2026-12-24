package avro_test

import (
	"bytes"
	"errors"
	"io"
	"math/big"
	"testing"
	"testing/iotest"
	"time"

	"github.com/iskorotkov/avro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReader_ReadNext(t *testing.T) {
	tests := []struct {
		name    string
		data    []byte
		schema  string
		want    any
		wantErr require.ErrorAssertionFunc
	}{
		{
			name:    "Null",
			data:    []byte{0x02},
			schema:  "null",
			want:    nil,
			wantErr: require.NoError,
		},
		{
			name:    "Bool",
			data:    []byte{0x01},
			schema:  "boolean",
			want:    true,
			wantErr: require.NoError,
		},
		{
			name:    "Int",
			data:    []byte{0x36},
			schema:  "int",
			want:    27,
			wantErr: require.NoError,
		},
		{
			name:    "Int Date",
			data:    []byte{0xAE, 0x9D, 0x02},
			schema:  `{"type":"int","logicalType":"date"}`,
			want:    time.Date(2020, 1, 2, 0, 0, 0, 0, time.UTC),
			wantErr: require.NoError,
		},
		{
			name:    "Int Time-Millis",
			data:    []byte{0xAA, 0xB4, 0xDE, 0x75},
			schema:  `{"type":"int","logicalType":"time-millis"}`,
			want:    123456789 * time.Millisecond,
			wantErr: require.NoError,
		},
		{
			name:    "Long",
			data:    []byte{0x36},
			schema:  "long",
			want:    int64(27),
			wantErr: require.NoError,
		},
		{
			name:    "Long Time-Micros",
			data:    []byte{0x86, 0xEA, 0xC8, 0xE9, 0x97, 0x07},
			schema:  `{"type":"long","logicalType":"time-micros"}`,
			want:    123456789123 * time.Microsecond,
			wantErr: require.NoError,
		},
		{
			name:    "Long Timestamp-Millis",
			data:    []byte{0x90, 0xB2, 0xAE, 0xC3, 0xEC, 0x5B},
			schema:  `{"type":"long","logicalType":"timestamp-millis"}`,
			want:    time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC),
			wantErr: require.NoError,
		},
		{
			name:    "Long Timestamp-Micros",
			data:    []byte{0x80, 0xCD, 0xB7, 0xA2, 0xEE, 0xC7, 0xCD, 0x05},
			schema:  `{"type":"long","logicalType":"timestamp-micros"}`,
			want:    time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC),
			wantErr: require.NoError,
		},
		{
			name:    "Long Timestamp-Nanos",
			data:    []byte{0x80, 0xc8, 0xb1, 0x82, 0xbd, 0xb5, 0xf9, 0xe5, 0x2b},
			schema:  `{"type":"long","logicalType":"timestamp-nanos"}`,
			want:    time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC),
			wantErr: require.NoError,
		},
		{
			name:    "Long Local-Timestamp-Millis",
			data:    []byte{0x90, 0xB2, 0xAE, 0xC3, 0xEC, 0x5B},
			schema:  `{"type":"long","logicalType":"local-timestamp-millis"}`,
			want:    time.Date(2020, 1, 2, 3, 4, 5, 0, time.Local),
			wantErr: require.NoError,
		},
		{
			name:    "Long Local-Timestamp-Micros",
			data:    []byte{0x80, 0xCD, 0xB7, 0xA2, 0xEE, 0xC7, 0xCD, 0x05},
			schema:  `{"type":"long","logicalType":"local-timestamp-micros"}`,
			want:    time.Date(2020, 1, 2, 3, 4, 5, 0, time.Local),
			wantErr: require.NoError,
		},
		{
			name:    "Long Local-Timestamp-Nanos",
			data:    []byte{0x80, 0xc8, 0xb1, 0x82, 0xbd, 0xb5, 0xf9, 0xe5, 0x2b},
			schema:  `{"type":"long","logicalType":"local-timestamp-nanos"}`,
			want:    time.Date(2020, 1, 2, 3, 4, 5, 0, time.Local),
			wantErr: require.NoError,
		},
		{
			name:    "Float",
			data:    []byte{0x33, 0x33, 0x93, 0x3F},
			schema:  "float",
			want:    float32(1.15),
			wantErr: require.NoError,
		},
		{
			name:    "Double",
			data:    []byte{0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0xF2, 0x3F},
			schema:  "double",
			want:    float64(1.15),
			wantErr: require.NoError,
		},
		{
			name:    "String",
			data:    []byte{0x06, 0x66, 0x6F, 0x6F},
			schema:  "string",
			want:    "foo",
			wantErr: require.NoError,
		},
		{
			name:    "Bytes",
			data:    []byte{0x08, 0xEC, 0xAB, 0x44, 0x00},
			schema:  "bytes",
			want:    []byte{0xEC, 0xAB, 0x44, 0x00},
			wantErr: require.NoError,
		},
		{
			name:    "Bytes Decimal",
			data:    []byte{0x6, 0x00, 0x87, 0x78},
			schema:  `{"type":"bytes","logicalType":"decimal","precision":4,"scale":2}`,
			want:    big.NewRat(1734, 5),
			wantErr: require.NoError,
		},
		{
			name:    "Record",
			data:    []byte{0x36, 0x06, 0x66, 0x6f, 0x6f},
			schema:  `{"type": "record", "name": "test", "fields" : [{"name": "a", "type": "long"}, {"name": "b", "type": "string"}]}`,
			want:    map[string]any{"a": int64(27), "b": "foo"},
			wantErr: require.NoError,
		},
		{
			name:    "Ref",
			data:    []byte{0x36, 0x06, 0x66, 0x6f, 0x6f, 0x36, 0x06, 0x66, 0x6f, 0x6f},
			schema:  `{"type":"record","name":"parent","fields":[{"name":"a","type":{"type":"record","name":"test","fields":[{"name":"a","type":"long"},{"name":"b","type":"string"}]}},{"name":"b","type":"test"}]}`,
			want:    map[string]any{"a": map[string]any{"a": int64(27), "b": "foo"}, "b": map[string]any{"a": int64(27), "b": "foo"}},
			wantErr: require.NoError,
		},
		{
			name:    "Array",
			data:    []byte{0x04, 0x36, 0x38, 0x0},
			schema:  `{"type":"array", "items": "int"}`,
			want:    []any{27, 28},
			wantErr: require.NoError,
		},
		{
			name:    "Map",
			data:    []byte{0x02, 0x06, 0x66, 0x6F, 0x6F, 0x06, 0x66, 0x6F, 0x6F, 0x00},
			schema:  `{"type":"map", "values": "string"}`,
			want:    map[string]any{"foo": "foo"},
			wantErr: require.NoError,
		},
		{
			name:    "Enum",
			data:    []byte{0x02},
			schema:  `{"type":"enum", "name": "test", "symbols": ["foo", "bar"]}`,
			want:    "bar",
			wantErr: require.NoError,
		},
		{
			name:    "Enum Invalid Symbol",
			data:    []byte{0x04},
			schema:  `{"type":"enum", "name": "test", "symbols": ["foo", "bar"]}`,
			want:    nil,
			wantErr: require.Error,
		},
		{
			name:    "Union",
			data:    []byte{0x02, 0x06, 0x66, 0x6F, 0x6F},
			schema:  `["null", "string"]`,
			want:    map[string]any{"string": "foo"},
			wantErr: require.NoError,
		},
		{
			name:    "Union Nil",
			data:    []byte{0x00},
			schema:  `["null", "string"]`,
			want:    nil,
			wantErr: require.NoError,
		},
		{
			name:    "Union Named",
			data:    []byte{0x02, 0x02},
			schema:  `["null", {"type":"enum", "name": "test", "symbols": ["foo", "bar"]}]`,
			want:    map[string]any{"test": "bar"},
			wantErr: require.NoError,
		},
		{
			name:    "Union Invalid Schema",
			data:    []byte{0x04},
			schema:  `["null", "string"]`,
			want:    nil,
			wantErr: require.Error,
		},
		{
			name:    "Fixed",
			data:    []byte{0x66, 0x6F, 0x6F, 0x66, 0x6F, 0x6F},
			schema:  `{"type":"fixed", "name": "test", "size": 6}`,
			want:    [6]byte{'f', 'o', 'o', 'f', 'o', 'o'},
			wantErr: require.NoError,
		},
		{
			name:    "Fixed Decimal",
			data:    []byte{0x00, 0x00, 0x00, 0x00, 0x87, 0x78},
			schema:  `{"type":"fixed", "name": "test", "size": 6,"logicalType":"decimal","precision":4,"scale":2}`,
			want:    big.NewRat(1734, 5),
			wantErr: require.NoError,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema := avro.MustParse(test.schema)
			r := avro.NewReader(bytes.NewReader(test.data), 10)

			got := r.ReadNext(schema)

			test.wantErr(t, r.Error)
			assert.Equal(t, test.want, got)
		})
	}
}

func TestReader_ReadNextUnsupportedType(t *testing.T) {
	schema := avro.NewPrimitiveSchema(avro.Type("test"), nil)
	r := avro.NewReader(bytes.NewReader([]byte{0x01}), 10)

	_ = r.ReadNext(schema)

	assert.Error(t, r.Error)
}

func TestReader_ReadMapCB_StopsOnError(t *testing.T) {
	// OneByteReader hides the input length so the remaining-input guard does not fire first.
	r := avro.NewReader(iotest.OneByteReader(bytes.NewReader([]byte{0x72})), 10) // Block count = 57

	callbackCalls := 0

	r.ReadMapCB(func(r *avro.Reader, field string) bool {
		callbackCalls++
		r.Error = errors.New("stop")
		return true
	})

	assert.Equal(t, 1, callbackCalls)
	require.ErrorContains(t, r.Error, "stop")
}

func TestReader_ReadArrayCB_StopsOnError(t *testing.T) {
	r := avro.NewReader(bytes.NewReader([]byte{0x72}), 10) // Block count = 57

	callbackCalls := 0

	r.ReadArrayCB(func(r *avro.Reader) bool {
		callbackCalls++
		r.Error = errors.New("stop")
		return true
	})

	assert.Equal(t, 1, callbackCalls)
	require.ErrorContains(t, r.Error, "stop")
}

func TestReader_CallbackCutOffReturnsUnexpectedEOF(t *testing.T) {
	defer ConfigTeardown()

	schema := avro.MustParse(`"int"`)
	array := func(r *avro.Reader, read func() bool) { r.ReadArrayCB(func(*avro.Reader) bool { return read() }) }
	entries := func(r *avro.Reader, read func() bool) {
		r.ReadMapCB(func(*avro.Reader, string) bool { return read() })
	}

	tests := []struct {
		name      string
		data      []byte
		read      func(r *avro.Reader, read func() bool)
		wantCalls int
		wantErr   string
	}{
		{name: "array cut inside a block", data: []byte{0x04, 0x02}, read: array, wantCalls: 2},
		{name: "array without its last block", data: []byte{0x02, 0x02}, read: array, wantCalls: 1},
		{name: "map cut inside a block", data: []byte{0x04, 0x02, 'k', 0x02, 0x02, 'l'}, read: entries, wantCalls: 2},
		{name: "map without its last block", data: []byte{0x02, 0x02, 'k', 0x02}, read: entries, wantCalls: 1},
		{name: "map of more entries than bytes", data: append(avro.EncodeIntToBytes(1000), 0x02, 'k', 0x02), read: entries, wantErr: "block count exceeds remaining input"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			calls := 0
			r := avro.NewReader(nil, 0).Reset(test.data)

			test.read(r, func() bool {
				calls++
				r.ReadNext(schema)
				return true
			})

			require.ErrorIs(t, r.Error, io.ErrUnexpectedEOF)
			assert.ErrorContains(t, r.Error, test.wantErr)
			assert.Equal(t, test.wantCalls, calls)
		})
	}
}

// On 32-bit, int(1<<32) truncates to 0 and would silently select types[0]
// without an int64 range check. On 64-bit, the upper-bound check catches
// it directly. The test asserts rejection on either platform.
func TestReader_ReadNextUnionIndexOutOfRange(t *testing.T) {
	schema := avro.MustParse(`["null","long"]`)

	buf := &bytes.Buffer{}
	w := avro.NewWriter(buf, 0)
	w.WriteLong(int64(1) << 32)
	require.NoError(t, w.Flush())

	r := avro.NewReader(bytes.NewReader(buf.Bytes()), 10)
	got := r.ReadNext(schema)

	assert.Nil(t, got)
	require.ErrorContains(t, r.Error, "unknown union type")
}

func TestReader_ReadNextAtCleanEndReturnsEOF(t *testing.T) {
	tests := []struct {
		name   string
		schema string
		data   []byte
		values int
	}{
		{name: "long", schema: `"long"`, data: []byte{0x02}, values: 1},
		{name: "null", schema: `"null"`, data: []byte{}},
		{name: "empty record", schema: `{"type":"record","name":"E","fields":[]}`, data: []byte{}},
		{name: "record of nulls", schema: `{"type":"record","name":"N","fields":[{"name":"a","type":"null"}]}`, data: []byte{}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			r := avro.NewReader(bytes.NewReader(test.data), 16)
			schema := avro.MustParse(test.schema)

			for range test.values {
				r.ReadNext(schema)
				require.NoError(t, r.Error)
			}

			for range 2 {
				assert.Nil(t, r.ReadNext(schema))
				assert.Equal(t, io.EOF, r.Error)
			}
		})
	}
}

func TestReader_CallbacksChargeOnlyTheValuesTheyRead(t *testing.T) {
	defer ConfigTeardown()

	// Each stream holds three values, and two items in each value are all that the limits allow.
	api := avro.Config{MaxSliceAllocSize: 2, MaxMapAllocSize: 2, MaxTotalItems: 2}.Freeze()
	schema := avro.MustParse(arrayOf(`"int"`))
	item := block(2, 0x02)
	reads := map[string]func(r *avro.Reader){
		"ReadVal":  func(r *avro.Reader) { r.ReadVal(schema, new([]int)) },
		"ReadNext": func(r *avro.Reader) { r.ReadNext(schema) },
	}

	for name, read := range reads {
		t.Run(name, func(t *testing.T) {
			calls := 0
			r := avro.NewReader(nil, 0, avro.WithReaderConfig(api))

			r.Reset(block(3, item...)).ReadArrayCB(func(r *avro.Reader) bool { calls++; read(r); return true })
			require.NoError(t, r.Error)
			assert.Equal(t, 3, calls)

			r.Reset(block(3, append([]byte{0x02, 'k'}, item...)...)).ReadMapCB(func(r *avro.Reader, _ string) bool { calls++; read(r); return true })
			require.NoError(t, r.Error)
			assert.Equal(t, 6, calls)
		})
	}
}
