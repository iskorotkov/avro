package avro_test

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"math/big"
	"reflect"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/iskorotkov/avro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDecoder_FixedInvalidType(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x66, 0x6F, 0x6F, 0x66, 0x6F, 0x6F}
	schema := `{"type":"fixed", "name": "test", "size": 6}`
	dec, err := avro.NewDecoder(schema, bytes.NewReader(data))
	require.NoError(t, err)

	var i [6]int
	err = dec.Decode(&i)

	assert.Error(t, err)
}

func TestDecoder_Fixed(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x66, 0x6F, 0x6F, 0x66, 0x6F, 0x6F}
	schema := `{"type":"fixed", "name": "test", "size": 6}`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got [6]byte
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, [6]byte{'f', 'o', 'o', 'f', 'o', 'o'}, got)
}

func TestDecoder_FixedRat_Positive(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x00, 0x00, 0x00, 0x00, 0x87, 0x78}
	schema := `{"type":"fixed", "name": "test", "size": 6,"logicalType":"decimal","precision":4,"scale":2}`
	dec, err := avro.NewDecoder(schema, bytes.NewReader(data))
	require.NoError(t, err)

	got := &big.Rat{}
	err = dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, big.NewRat(1734, 5), got)
}

func TestDecoder_FixedRat_Negative(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0xFF, 0xFF, 0xFF, 0xFF, 0x78, 0x88}
	schema := `{"type":"fixed", "name": "test", "size": 6, "logicalType":"decimal","precision":4,"scale":2}`
	dec, err := avro.NewDecoder(schema, bytes.NewReader(data))
	require.NoError(t, err)

	got := &big.Rat{}
	err = dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, big.NewRat(-1734, 5), got)
}

func TestDecoder_FixedRat_Zero(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x00, 0x00, 0x00, 0x00, 0x00, 0x00}
	schema := `{"type":"fixed", "name": "test", "size": 6,"logicalType":"decimal","precision":4,"scale":2}`
	dec, err := avro.NewDecoder(schema, bytes.NewReader(data))
	require.NoError(t, err)

	got := &big.Rat{}
	err = dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, big.NewRat(0, 1), got)
}

func TestDecoder_FixedRatInvalidLogicalSchema(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x00, 0x00, 0x00, 0x00, 0x00, 0x00}
	schema := `{"type":"fixed", "name": "test", "size": 6}`
	dec, err := avro.NewDecoder(schema, bytes.NewReader(data))
	require.NoError(t, err)

	got := &big.Rat{}
	err = dec.Decode(&got)

	assert.Error(t, err)
}

func TestDecoder_FixedLogicalDuration(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0xc, 0x0, 0x0, 0x0, 0x22, 0x0, 0x0, 0x0, 0x52, 0xaa, 0x8, 0x0}
	schema := `{"name":"foo","type":"fixed","logicalType":"duration","size":12}`
	dec, err := avro.NewDecoder(schema, bytes.NewReader(data))
	require.NoError(t, err)

	got := avro.LogicalDuration{}
	err = dec.Decode(&got)
	require.NoError(t, err)

	assert.Equal(t, uint32(12), got.Months)
	assert.Equal(t, uint32(34), got.Days)
	assert.Equal(t, uint32(567890), got.Milliseconds)
}

func TestDecoder_FixedLogicalDurationSizeNot12(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0xc, 0x0, 0x0, 0x0, 0x22, 0x0, 0x0, 0x0, 0x52, 0xaa, 0x8}
	schema := `{"name":"foo","type":"fixed","logicalType":"duration","size":11}`
	dec, err := avro.NewDecoder(schema, bytes.NewReader(data))
	require.NoError(t, err)

	got := avro.LogicalDuration{}
	err = dec.Decode(&got)
	assert.Error(t, err)
	assert.Equal(t, fmt.Errorf("avro: avro.LogicalDuration is unsupported for Avro fixed, size=11"), err)
}

func TestDecoder_FixedUint64_Full(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF}
	schema := `{"type":"fixed", "name": "test", "size": 8}`
	dec, err := avro.NewDecoder(schema, bytes.NewReader(data))
	require.NoError(t, err)

	var got uint64
	err = dec.Decode(&got)
	require.NoError(t, err)
	assert.Equal(t, uint64(math.MaxUint64), got)
}

func TestDecoder_FixedUint64_Simple(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00}
	schema := `{"type":"fixed", "name": "test", "size": 8}`
	dec, err := avro.NewDecoder(schema, bytes.NewReader(data))
	require.NoError(t, err)

	var got uint64
	err = dec.Decode(&got)
	require.NoError(t, err)
	assert.Equal(t, uint64(256), got)
}

func TestEncoderDecoder_FixedWithoutTarget(t *testing.T) {
	defer ConfigTeardown()

	const longestArray = 64 << 10
	array := reflect.New(reflect.ArrayOf(longestArray, reflect.TypeFor[byte]())).Elem()
	array.Index(0).SetUint(7)
	slice := make([]byte, longestArray+1)
	slice[0] = 7

	for _, value := range []any{array.Interface(), slice} {
		size := reflect.ValueOf(value).Len()
		fixed := fmt.Sprintf(`{"type":"fixed","name":"F","size":%d}`, size)
		def := `"\u0007` + strings.Repeat(`\u0000`, size-1) + `"`

		tests := []struct {
			name   string
			schema string
			want   any
		}{
			{name: "alone", schema: fixed, want: value},
			{name: "array", schema: arrayOf(fixed), want: []any{value, value}},
			{name: "map", schema: mapOf(fixed), want: map[string]any{"k": value}},
			{name: "union", schema: `["null",` + fixed + `]`, want: map[string]any{"F": value}},
			{name: "record", schema: `{"type":"record","name":"R","fields":[{"name":"f","type":` + fixed + `}]}`, want: map[string]any{"f": value}},
		}
		for _, test := range tests {
			t.Run(fmt.Sprintf("%s of %d bytes", test.name, size), func(t *testing.T) {
				schema := avro.MustParse(test.schema)
				data, err := avro.Marshal(schema, test.want)
				require.NoError(t, err)

				var got any
				require.NoError(t, avro.Unmarshal(schema, data, &got))
				var streamed any
				dec := avro.NewDecoderForSchema(schema, iotest.HalfReader(bytes.NewReader(data)))
				require.NoError(t, dec.Decode(&streamed))
				r := avro.NewReader(bytes.NewReader(data), 512)
				next := r.ReadNext(schema)
				require.NoError(t, r.Error)

				assert.True(t, reflect.DeepEqual(test.want, got), "Unmarshal")
				assert.True(t, reflect.DeepEqual(test.want, streamed), "Decoder")
				assert.True(t, reflect.DeepEqual(test.want, next), "ReadNext")
			})
		}

		t.Run(fmt.Sprintf("default of %d bytes", size), func(t *testing.T) {
			reader := `{"type":"record","name":"R","fields":[{"name":"f","type":` + fixed + `,"default":` + def + `}]}`

			var got any
			require.NoError(t, avro.Unmarshal(resolve(t, reader, `{"type":"record","name":"R","fields":[]}`), nil, &got))

			assert.True(t, reflect.DeepEqual(map[string]any{"f": value}, got))
		})
	}
}

func TestEncoderDecoder_FixedBytes(t *testing.T) {
	defer ConfigTeardown()

	const fixed = `{"type":"fixed","name":"F","size":3}`
	abc := []byte("abc")
	tests := []struct {
		name    string
		schema  string
		v       any
		data    []byte
		wantErr string
	}{
		{name: "bytes", schema: fixed, v: abc, data: abc},
		{name: "nullable bytes", schema: `["null",` + fixed + `]`, v: abc, data: []byte("\x02abc")},
		{name: "null", schema: `["null",` + fixed + `]`, v: []byte(nil), data: []byte{0x00}},
		{name: "array of bytes", schema: arrayOf(fixed), v: [][]byte{abc}, data: []byte("\x01\x06abc\x00")},
		{name: "too short", schema: fixed, v: []byte{1, 2}, wantErr: "cannot encode 2 bytes as Avro fixed, size=3"},
		{name: "too long", schema: fixed, v: []byte{1, 2, 3, 4}, wantErr: "cannot encode 4 bytes as Avro fixed, size=3"},
		{name: "nil", schema: fixed, v: []byte(nil), wantErr: "cannot encode 0 bytes as Avro fixed, size=3"},
		{name: "slice of ints", schema: fixed, v: []int{1, 2, 3}, wantErr: "is unsupported for Avro fixed"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema := avro.MustParse(test.schema)

			data, err := avro.Marshal(schema, test.v)

			if test.wantErr != "" {
				require.ErrorContains(t, err, test.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, test.data, data)
			got := reflect.New(reflect.TypeOf(test.v))
			require.NoError(t, avro.Unmarshal(schema, data, got.Interface()))
			assert.Equal(t, test.v, got.Elem().Interface())
			assert.ErrorIs(t, avro.Unmarshal(schema, data[:len(data)-1], got.Interface()), io.ErrUnexpectedEOF)
		})
	}
}
