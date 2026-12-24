package avro_test

import (
	"bytes"
	"fmt"
	"io"
	"math/big"
	"slices"
	"testing"
	"time"

	"github.com/iskorotkov/avro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDecoder_UnionInvalidType(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x06, 0x66, 0x6F, 0x6F}
	schema := `["null", "string"]`
	dec, err := avro.NewDecoder(schema, bytes.NewReader(data))
	require.NoError(t, err)

	var str string
	err = dec.Decode(&str)

	assert.Error(t, err)
}

func TestDecoder_UnionMap(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x06, 0x66, 0x6F, 0x6F}
	schema := `["null", "string"]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got map[string]any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, map[string]any{"string": "foo"}, got)
}

func TestDecoder_UnionMapNamed(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x02}
	schema := `["null", {"type":"enum", "name": "test", "symbols": ["foo", "bar"]}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got map[string]any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, map[string]any{"test": "bar"}, got)
}

func TestDecoder_UnionMapNull(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x00}
	schema := `["null", "string"]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got map[string]any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, map[string]any(nil), got)
}

func TestDecoder_UnionMapWithTime(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x80, 0xCD, 0xB7, 0xA2, 0xEE, 0xC7, 0xCD, 0x05}
	schema := `["null", {"type": "long", "logicalType": "timestamp-micros"}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got map[string]any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC), got["long.timestamp-micros"])
}

func TestDecoder_UnionMapWithDuration(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0xAA, 0xB4, 0xDE, 0x75}
	schema := `["null", {"type": "int", "logicalType": "time-millis"}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got map[string]any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, 123456789*time.Millisecond, got["int.time-millis"])
}

func TestDecoder_UnionMapWithDate(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0xCA, 0xAD, 0x2A}
	schema := `["null", {"type": "int", "logicalType": "date"}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got map[string]any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, time.Date(2920, 1, 2, 0, 0, 0, 0, time.UTC), got["int.date"])
}

func TestDecoder_UnionMapWithTimeMicros(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x86, 0xEA, 0xC8, 0xE9, 0x97, 0x07}
	schema := `["null", {"type": "long", "logicalType": "time-micros"}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got map[string]any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, 123456789123*time.Microsecond, got["long.time-micros"])
}

func TestDecoder_UnionMapWithTimestampMillis(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x90, 0xB2, 0xAE, 0xC3, 0xEC, 0x5B}
	schema := `["null", {"type": "long", "logicalType": "timestamp-millis"}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got map[string]any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC), got["long.timestamp-millis"])
}

func TestDecoder_UnionMapWithLocalTimestampMillis(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x90, 0xB2, 0xAE, 0xC3, 0xEC, 0x5B}
	schema := `["null", {"type": "long", "logicalType": "local-timestamp-millis"}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got map[string]any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, time.Date(2020, 1, 2, 3, 4, 5, 0, time.Local), got["long.local-timestamp-millis"])
}

func TestDecoder_UnionMapWithLocalTimestampMicros(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x80, 0xCD, 0xB7, 0xA2, 0xEE, 0xC7, 0xCD, 0x05}
	schema := `["null", {"type": "long", "logicalType": "local-timestamp-micros"}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got map[string]any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, time.Date(2020, 1, 2, 3, 4, 5, 0, time.Local), got["long.local-timestamp-micros"])
}

func TestDecoder_UnionMapWithTimestampNanos(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x80, 0xc8, 0xb1, 0x82, 0xbd, 0xb5, 0xf9, 0xe5, 0x2b}
	schema := `["null", {"type": "long", "logicalType": "timestamp-nanos"}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got map[string]any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC), got["long.timestamp-nanos"])
}

func TestDecoder_UnionMapWithLocalTimestampNanos(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x80, 0xc8, 0xb1, 0x82, 0xbd, 0xb5, 0xf9, 0xe5, 0x2b}
	schema := `["null", {"type": "long", "logicalType": "local-timestamp-nanos"}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got map[string]any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, time.Date(2020, 1, 2, 3, 4, 5, 0, time.Local), got["long.local-timestamp-nanos"])
}

func TestDecoder_UnionMapWithDecimal(t *testing.T) {
	defer ConfigTeardown()

	t.Run("low scale", func(t *testing.T) {
		data := []byte{0x02, 0x6, 0x00, 0x87, 0x78}
		schema := `["null", {"type": "bytes", "logicalType": "decimal", "precision": 4, "scale": 2}]`
		dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

		var got map[string]any
		err := dec.Decode(&got)

		require.NoError(t, err)
		assert.Equal(t, big.NewRat(1734, 5), got["bytes.decimal"])
	})

	t.Run("high scale", func(t *testing.T) {
		data := []byte{0x2, 0x22, 0x65, 0xea, 0x55, 0xc, 0x11, 0x8, 0xf7, 0xc3, 0xb8, 0xec, 0x53, 0xff, 0x80, 0x0, 0x0, 0x0, 0x0}
		schema := `["null", {"type": "bytes", "logicalType": "decimal", "precision": 77, "scale": 38}]`
		dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

		var got map[string]any
		err := dec.Decode(&got)

		require.NoError(t, err)
		assert.Equal(t, big.NewRat(1734, 5), got["bytes.decimal"])
	})
}

func TestDecoder_UnionMapInvalidSchema(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x04}
	schema := `["null", "string"]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got map[string]any
	err := dec.Decode(&got)

	assert.Error(t, err)
}

func TestDecoder_UnionMapInvalidMap(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x06, 0x66, 0x6F, 0x6F}
	schema := `["null", "string"]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got map[string]string
	err := dec.Decode(&got)

	assert.Error(t, err)
}

func TestDecoder_UnionPtr(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x06, 0x66, 0x6F, 0x6F}
	schema := `["null", "string"]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got *string
	err := dec.Decode(&got)

	want := "foo"
	require.NoError(t, err)
	assert.Equal(t, &want, got)
}

func TestDecoder_UnionPtrReversed(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x00, 0x06, 0x66, 0x6F, 0x6F}
	schema := `["string", "null"]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got *string
	err := dec.Decode(&got)

	want := "foo"
	require.NoError(t, err)
	assert.Equal(t, &want, got)
}

func TestDecoder_UnionPtrReuseInstance(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x36, 0x06, 0x66, 0x6F, 0x6F}
	schema := `["null", {"type": "record", "name": "test", "fields" : [{"name": "a", "type": "long"}, {"name": "b", "type": "string"}]}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var original TestRecord
	got := &original
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.IsType(t, &TestRecord{}, got)
	assert.Same(t, &original, got)
	assert.Equal(t, int64(27), got.A)
	assert.Equal(t, "foo", got.B)
}

func TestDecoder_UnionPtrNull(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x00}
	schema := `["null", "string"]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got *string
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Nil(t, got)
}

func TestDecoder_UnionPtrReversedNull(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02}
	schema := `["string", "null"]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got *string
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Nil(t, got)
}

func TestDecoder_UnionNullableSlice(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x06, 0x66, 0x6F, 0x6F}
	schema := `["null", "bytes"]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got []byte
	err := dec.Decode(&got)

	want := []byte("foo")
	require.NoError(t, err)
	assert.Equal(t, want, got)
}

func TestDecoder_UnionNullableSliceNull(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x00}
	schema := `["null", "bytes"]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got []byte
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Nil(t, got)
}

func TestDecoder_UnionNullableSliceNotNullButEmpty(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x00}
	schema := `["null", "bytes"]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got []byte
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.NotNil(t, got)
	assert.Empty(t, got)
}

func TestDecoder_UnionPtrInvalidSchema(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x04}
	schema := `["null", "string"]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got *string
	err := dec.Decode(&got)

	assert.Error(t, err)
}

func TestDecoder_UnionPtrNotNullable(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x06, 0x66, 0x6F, 0x6F}
	schema := `["null", "string", "int"]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got *string
	err := dec.Decode(&got)

	assert.Error(t, err)
}

func TestDecoder_UnionPtrRecursiveType(t *testing.T) {
	defer ConfigTeardown()

	type record struct {
		A int     `avro:"a"`
		B *record `avro:"b"`
	}

	data := []byte{0x02, 0x02, 0x04, 0x0}
	schema := `{
		"type": "record",
		"name": "test",
		"fields" : [
			{"name": "a", "type": "int"},
			{"name": "b", "type": [null, "test"]}
		]
	}`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got record
	err := dec.Decode(&got)

	require.NoError(t, err)
	want := record{
		A: 1,
		B: &record{
			A: 2,
		},
	}
	assert.Equal(t, want, got)
}

func TestDecoder_UnionInterface(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x36}
	schema := `["null", "int"]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, 27, got)
}

func TestDecoder_UnionInterfaceInRecord(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x36}
	schema := `{
	"type": "record",
	"name": "test",
	"fields" : [
		{"name": "a", "type": ["null", "int"]}
	]
}`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	got := &TestUnion{}
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, 27, got.A)
}

func TestDecoder_UnionInterfaceInMap(t *testing.T) {
	defer ConfigTeardown()

	avro.Register("map:int", map[string]int{})

	data := []byte{0x01, 0x0c, 0x06, 0x66, 0x6f, 0x6f, 0x00, 0x36, 0x00}
	schema := `{"type": "map", "values": ["int", "string"]}`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got map[string]any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, map[string]any{"foo": 27}, got)
}

func TestDecoder_UnionInterfaceInMapWithBool(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x01, 0x0c, 0x06, 0x66, 0x6F, 0x6F, 0x02, 0x01, 0x00}
	schema := `{"type":"map", "values": ["null", "boolean"]}`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got map[string]any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, map[string]any{"foo": true}, got)
}

func TestDecoder_UnionInterfaceMap(t *testing.T) {
	defer ConfigTeardown()

	avro.Register("map:int", map[string]int{})

	data := []byte{0x02, 0x01, 0x0a, 0x06, 0x66, 0x6f, 0x6f, 0x36, 0x00}
	schema := `["int", {"type": "map", "values": "int"}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, map[string]int{"foo": 27}, got)
}

func TestDecoder_UnionInterfaceMapNamed(t *testing.T) {
	defer ConfigTeardown()

	avro.Register("map:test", map[string]string{})

	data := []byte{0x02, 0x01, 0x0a, 0x06, 0x66, 0x6f, 0x6f, 0x02, 0x00}
	schema := `["int", {"type": "map", "values": {"type":"enum", "name": "test", "symbols": ["A", "B"]}}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, map[string]string{"foo": "B"}, got)
}

func TestDecoder_UnionInterfaceArray(t *testing.T) {
	defer ConfigTeardown()

	avro.Register("array:int", []int{})

	data := []byte{0x02, 0x01, 0x02, 0x36, 0x00}
	schema := `["int", {"type": "array", "items": "int"}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, []int{27}, got)
}

func TestDecoder_UnionInterfaceArrayEmpty(t *testing.T) {
	defer ConfigTeardown()

	avro.Register("array:int", []int{})

	data := []byte{0x02, 0x00}
	schema := `["int", {"type": "array", "items": "int"}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, []int{}, got)
}

func TestDecoder_UnionInterfaceArrayNamed(t *testing.T) {
	defer ConfigTeardown()

	avro.Register("array:test", []string{})

	data := []byte{0x02, 0x01, 0x02, 0x02, 0x00}
	schema := `["int", {"type": "array", "items": {"type":"enum", "name": "test", "symbols": ["A", "B"]}}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, []string{"B"}, got)
}

func TestDecoder_UnionInterfaceNull(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x00}
	schema := `["null", "string"]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, nil, got)
}

func TestDecoder_UnionInterfaceNamed(t *testing.T) {
	defer ConfigTeardown()

	avro.Register("test", "")

	data := []byte{0x02, 0x02}
	schema := `["null", {"type":"enum", "name": "test", "symbols": ["A", "B"]}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, "B", got)
}

func TestDecoder_UnionInterfaceRecord(t *testing.T) {
	defer ConfigTeardown()

	avro.Register("test", &TestRecord{})

	data := []byte{0x02, 0x36, 0x06, 0x66, 0x6F, 0x6F}
	schema := `["int", {"type": "record", "name": "test", "fields" : [{"name": "a", "type": "long"}, {"name": "b", "type": "string"}]}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.IsType(t, &TestRecord{}, got)
	rec := got.(*TestRecord)
	assert.Equal(t, int64(27), rec.A)
	assert.Equal(t, "foo", rec.B)
}

func TestDecoder_UnionConverterFromAnyInterface(t *testing.T) {
	defer ConfigTeardown()

	avro.Register("test", TestRecord{})

	data := []byte{0x02, 0x36, 0x06, 0x66, 0x6F, 0x6F}
	schema := `["int", {"type": "record", "name": "test", "fields" : [{"name": "a", "type": "long"}, {"name": "b", "type": "string"}]}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got *UnionRecord
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.IsType(t, &UnionRecord{}, got)
	rec := got.Test
	assert.Equal(t, int64(27), rec.A)
	assert.Equal(t, "foo", rec.B)
}

func TestDecoder_NullableUnionConverterFromAnyInterface(t *testing.T) {
	defer ConfigTeardown()

	avro.Register("test", &TestRecord{})

	data := []byte{0}
	schema := `["null", "int", {"type": "record", "name": "test", "fields" : [{"name": "a", "type": "long"}, {"name": "b", "type": "string"}]}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got *UnionRecord
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.IsType(t, &UnionRecord{}, got)
	assert.Nil(t, got)
}

func TestDecoder_UnionInterfaceRecordNotReused(t *testing.T) {
	defer ConfigTeardown()

	avro.Register("test", &TestRecord{})

	data := []byte{0x02, 0x36, 0x06, 0x66, 0x6F, 0x6F}
	schema := `["int", {"type": "record", "name": "test", "fields" : [{"name": "a", "type": "long"}, {"name": "b", "type": "string"}]}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got any = ""
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.IsType(t, &TestRecord{}, got)
	rec := got.(*TestRecord)
	assert.Equal(t, int64(27), rec.A)
	assert.Equal(t, "foo", rec.B)
}

func TestDecoder_UnionArrayRecord(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x02, 0x36, 0x06, 0x66, 0x6F, 0x6F, 0x00}
	schema := `["null", {"type": "array", "items": {"type": "record", "name": "test", "fields": [{"name": "a", "type": "long"}, {"name": "b", "type": "string"}]}}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var record []TestRecord
	got := &record
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, int64(27), (*got)[0].A)
	assert.Equal(t, "foo", (*got)[0].B)
}

func TestDecoder_UnionArrayRecordEmpty(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x00}
	schema := `["null", {"type": "array", "items": {"type": "record", "name": "test", "fields": [{"name": "a", "type": "long"}, {"name": "b", "type": "string"}]}}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	// decode to non-nil pointer to nil slice
	var record []TestRecord
	got := &record
	assert.NotNil(t, got)
	assert.Nil(t, *got)

	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.NotNil(t, *got)
	assert.Equal(t, &[]TestRecord{}, got)
}

func TestDecoder_UnionInterfaceArrayRecord(t *testing.T) {
	defer ConfigTeardown()

	avro.Register("array:test", []TestRecord{})

	data := []byte{0x02, 0x02, 0x36, 0x06, 0x66, 0x6F, 0x6F, 0x00}
	schema := `["null", {"type": "array", "items": {"type": "record", "name": "test", "fields": [{"name": "a", "type": "long"}, {"name": "b", "type": "string"}]}}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.IsType(t, []TestRecord{}, got)
	assert.Len(t, got, 1)
	assert.Equal(t, int64(27), got.([]TestRecord)[0].A)
	assert.Equal(t, "foo", got.([]TestRecord)[0].B)
}

func TestDecoder_UnionInterfaceArrayRecordEmpty(t *testing.T) {
	defer ConfigTeardown()

	avro.Register("array:test", []TestRecord{})

	data := []byte{0x02, 0x00}
	schema := `["null", {"type": "array", "items": {"type": "record", "name": "test", "fields": [{"name": "a", "type": "long"}, {"name": "b", "type": "string"}]}}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.IsType(t, []TestRecord{}, got)
	assert.Equal(t, []TestRecord{}, got)
}

func TestDecoder_UnionInterfaceUnresolvableType(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x36, 0x06, 0x66, 0x6F, 0x6F}
	schema := `["int", {"type": "record", "name": "test", "fields" : [{"name": "a", "type": "long"}, {"name": "b", "type": "string"}]}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.IsType(t, map[string]any{}, got)
	m := got.(map[string]any)
	assert.IsType(t, map[string]any{}, m["test"])
	assert.Equal(t, int64(27), m["test"].(map[string]any)["a"])
	assert.Equal(t, "foo", m["test"].(map[string]any)["b"])
}

func TestDecoder_UnionInterfaceDualRecords(t *testing.T) {
	defer ConfigTeardown()

	avro.Register("test", &TestRecord{})
	avro.Register("otherTest", &TestRecord{})

	data := []byte{0x02, 0x36, 0x06, 0x66, 0x6F, 0x6F}
	schema := `[
		"int",
		{"type": "record", "name": "test", "fields" : [{"name": "a", "type": "long"}, {"name": "b", "type": "string"}]},
		{"type": "record", "name": "otherTest", "fields" : [{"name": "a", "type": "long"}, {"name": "b", "type": "string"}]}
	]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.IsType(t, &TestRecord{}, got)
	rec := got.(*TestRecord)
	assert.Equal(t, int64(27), rec.A)
	assert.Equal(t, "foo", rec.B)
}

func TestDecoder_UnionInterfaceDualRecordsUnresolvableType(t *testing.T) {
	defer ConfigTeardown()

	avro.Register("test", &TestRecord{})

	data := []byte{0x02, 0x36, 0x06, 0x66, 0x6F, 0x6F}
	schema := `[
		"int",
		{"type": "record", "name": "test", "fields" : [{"name": "a", "type": "long"}, {"name": "b", "type": "string"}]},
		{"type": "record", "name": "otherTest", "fields" : [{"name": "a", "type": "long"}, {"name": "b", "type": "string"}]}
	]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.IsType(t, map[string]any{}, got)
	m := got.(map[string]any)
	assert.IsType(t, map[string]any{}, m["test"])
	assert.Equal(t, int64(27), m["test"].(map[string]any)["a"])
	assert.Equal(t, "foo", m["test"].(map[string]any)["b"])
}

func TestDecoder_UnionInterfaceDualRecordsPartialResolution(t *testing.T) {
	defer ConfigTeardown()

	avro.DefaultConfig = avro.Config{PartialUnionTypeResolution: true}.Freeze()

	avro.Register("test", &TestRecord{})

	data := []byte{0x02, 0x36, 0x06, 0x66, 0x6F, 0x6F}
	schema := `[
		"int",
		{"type": "record", "name": "test", "fields" : [{"name": "a", "type": "long"}, {"name": "b", "type": "string"}]},
		{"type": "record", "name": "otherTest", "fields" : [{"name": "a", "type": "long"}, {"name": "b", "type": "string"}]}
	]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.IsType(t, &TestRecord{}, got)
	rec := got.(*TestRecord)
	assert.Equal(t, int64(27), rec.A)
	assert.Equal(t, "foo", rec.B)
}

func TestDecoder_UnionInterfaceWithTime(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x80, 0xCD, 0xB7, 0xA2, 0xEE, 0xC7, 0xCD, 0x05}
	schema := `["null", {"type": "long", "logicalType": "timestamp-micros"}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC), got)
}

func TestDecoder_UnionInterfaceWithTimestampNanos(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x80, 0xc8, 0xb1, 0x82, 0xbd, 0xb5, 0xf9, 0xe5, 0x2b}
	schema := `["null", {"type": "long", "logicalType": "timestamp-nanos"}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC), got)
}

func TestDecoder_UnionInterfaceWithLocalTimestampNanos(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x80, 0xc8, 0xb1, 0x82, 0xbd, 0xb5, 0xf9, 0xe5, 0x2b}
	schema := `["null", {"type": "long", "logicalType": "local-timestamp-nanos"}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, time.Date(2020, 1, 2, 3, 4, 5, 0, time.Local), got)
}

func TestDecoder_UnionInterfaceWithDate(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0xCA, 0xAD, 0x2A}
	schema := `["null", {"type": "int", "logicalType": "date"}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, time.Date(2920, 1, 2, 0, 0, 0, 0, time.UTC), got)
}

func TestDecoder_UnionInterfaceWithTimeMicros(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x86, 0xEA, 0xC8, 0xE9, 0x97, 0x07}
	schema := `["null", {"type": "long", "logicalType": "time-micros"}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, 123456789123*time.Microsecond, got)
}

func TestDecoder_UnionInterfaceWithTimestampMillis(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x90, 0xB2, 0xAE, 0xC3, 0xEC, 0x5B}
	schema := `["null", {"type": "long", "logicalType": "timestamp-millis"}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC), got)
}

func TestDecoder_UnionInterfaceWithLocalTimestampMillis(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x90, 0xB2, 0xAE, 0xC3, 0xEC, 0x5B}
	schema := `["null", {"type": "long", "logicalType": "local-timestamp-millis"}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, time.Date(2020, 1, 2, 3, 4, 5, 0, time.Local), got)
}

func TestDecoder_UnionInterfaceWithLocalTimestampMicros(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x80, 0xCD, 0xB7, 0xA2, 0xEE, 0xC7, 0xCD, 0x05}
	schema := `["null", {"type": "long", "logicalType": "local-timestamp-micros"}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, time.Date(2020, 1, 2, 3, 4, 5, 0, time.Local), got)
}

func TestDecoder_UnionInterfaceWithDuration(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0xAA, 0xB4, 0xDE, 0x75}
	schema := `["null", {"type": "int", "logicalType": "time-millis"}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, 123456789*time.Millisecond, got)
}

func TestDecoder_UnionInterfaceWithDecimal(t *testing.T) {
	defer ConfigTeardown()

	t.Run("low scale", func(t *testing.T) {
		data := []byte{0x02, 0x6, 0x00, 0x87, 0x78}
		schema := `["null", {"type": "bytes", "logicalType": "decimal", "precision": 4, "scale": 2}]`
		dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

		var got any
		err := dec.Decode(&got)

		require.NoError(t, err)
		assert.Equal(t, big.NewRat(1734, 5), got)
	})

	t.Run("high scale", func(t *testing.T) {
		data := []byte{0x2, 0x22, 0x65, 0xea, 0x55, 0xc, 0x11, 0x8, 0xf7, 0xc3, 0xb8, 0xec, 0x53, 0xff, 0x80, 0x0, 0x0, 0x0, 0x0}
		schema := `["null", {"type": "bytes", "logicalType": "decimal", "precision": 77, "scale": 38}]`
		dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

		var got any
		err := dec.Decode(&got)

		require.NoError(t, err)
		assert.Equal(t, big.NewRat(1734, 5), got)
	})
}

func TestDecoder_UnionInterfaceWithDecimal_Negative(t *testing.T) {
	defer ConfigTeardown()

	t.Run("low scale", func(t *testing.T) {
		data := []byte{0x02, 0x6, 0xFF, 0x78, 0x88}
		schema := `["null", {"type": "bytes", "logicalType": "decimal", "precision": 4, "scale": 2}]`
		dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

		var got any
		err := dec.Decode(&got)

		require.NoError(t, err)
		assert.Equal(t, big.NewRat(-1734, 5), got)
	})
	t.Run("high scale", func(t *testing.T) {
		data := []byte{0x2, 0x22, 0x9a, 0x15, 0xaa, 0xf3, 0xee, 0xf7, 0x8, 0x3c, 0x47, 0x13, 0xac, 0x0, 0x80, 0x0, 0x0, 0x0, 0x0}
		schema := `["null", {"type": "bytes", "logicalType": "decimal", "precision": 77, "scale": 38}]`
		dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

		var got any
		err := dec.Decode(&got)

		require.NoError(t, err)
		assert.Equal(t, big.NewRat(-1734, 5), got)
	})
}

func TestDecoder_UnionInterfaceWithUUID(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x2, 0x48, 0x66, 0x33, 0x36, 0x65, 0x35, 0x38, 0x39, 0x61, 0x2d, 0x33, 0x61, 0x35, 0x32, 0x2d, 0x34, 0x39, 0x32, 0x62, 0x2d, 0x62, 0x39, 0x35, 0x63, 0x2d, 0x64, 0x61, 0x64, 0x33, 0x34, 0x35, 0x65, 0x38, 0x64, 0x32, 0x61, 0x63}
	schema := `["null", {"type": "string", "logicalType": "uuid"}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, "f36e589a-3a52-492b-b95c-dad345e8d2ac", got)
}

func TestDecoder_UnionInterfaceUnresolvableTypeWithError(t *testing.T) {
	defer ConfigTeardown()

	avro.DefaultConfig = avro.Config{UnionResolutionError: true}.Freeze()

	data := []byte{0x02, 0x36, 0x06, 0x66, 0x6F, 0x6F}
	schema := `["int", {"type": "record", "name": "test", "fields" : [{"name": "a", "type": "long"}, {"name": "b", "type": "string"}]}]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got any
	err := dec.Decode(&got)

	assert.EqualError(t, err, "avro: problem resolving decoder for Avro union: avro: unable to resolve type with name test")
}

func TestDecoder_UnionInterfaceInvalidSchema(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x04}
	schema := `["null", "int"]`
	dec, _ := avro.NewDecoder(schema, bytes.NewReader(data))

	var got any
	err := dec.Decode(&got)

	assert.Error(t, err)
}

func TestDecoder_IndexIsCheckedTheSameOnEveryPath(t *testing.T) {
	defer ConfigTeardown()

	const (
		enum  = `{"type":"enum","name":"E","symbols":["foo","bar"]}`
		union = `["null","int","string"]`
	)
	tests := []struct {
		name      string
		fieldType string
		data      []byte
		wantErr   string
	}{
		{name: "first symbol", fieldType: enum, data: []byte{0x00}},
		{name: "symbol padded to five bytes", fieldType: enum, data: []byte{0x82, 0x80, 0x80, 0x80, 0x00}},
		{name: "past the last symbol", fieldType: enum, data: []byte{0x04}, wantErr: "unknown enum symbol"},
		{name: "negative symbol", fieldType: enum, data: []byte{0x01}, wantErr: "unknown enum symbol"},
		{name: "symbol with bits above 32", fieldType: enum, data: []byte{0x82, 0x80, 0x80, 0x80, 0x10}, wantErr: "unknown enum symbol"},
		{name: "symbol longer than five bytes", fieldType: enum, data: []byte{0x80, 0x80, 0x80, 0x80, 0x80, 0x00}, wantErr: "unknown enum symbol"},
		{name: "first branch", fieldType: union, data: []byte{0x00}},
		{name: "branch padded to six bytes", fieldType: union, data: []byte{0x80, 0x80, 0x80, 0x80, 0x80, 0x00}},
		{name: "past the last branch", fieldType: union, data: []byte{0x06}, wantErr: "unknown union type"},
		{name: "negative branch", fieldType: union, data: []byte{0x01}, wantErr: "unknown union type"},
		{name: "branch with bits above 32", fieldType: union, data: []byte{0x80, 0x80, 0x80, 0x80, 0x30}, wantErr: "unknown union type"},
		{name: "branch above the int range", fieldType: union, data: []byte{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x40}, wantErr: "unknown union type"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			targets := []func() any{newOf[outer[string]], newOf[outer[testEnumTextUnmarshaler]]}
			if test.fieldType == union {
				targets = []func() any{newOf[outer[any]]}
			}
			for _, newTyped := range targets {
				for _, o := range decodeAllWays(avro.DefaultConfig, recordOf(test.fieldType), newTyped, test.data) {
					if test.wantErr == "" {
						assert.NoError(t, o.err, o.way)
						continue
					}
					assert.ErrorContains(t, o.err, test.wantErr, o.way)
				}
			}
		})
	}
}

func TestDecoder_UnionOfRegisteredPointers(t *testing.T) {
	defer ConfigTeardown()

	type small struct {
		A int32 `avro:"a"`
	}
	avro.Register("small", &small{})
	schema := avro.MustParse(arrayOf(`["null",{"type":"record","name":"small","fields":[{"name":"a","type":"int"}]}]`))

	var got []any
	require.NoError(t, avro.Unmarshal(schema, block(1000, 0x02, 0x0E), &got))

	assert.Equal(t, slices.Repeat([]any{&small{A: 7}}, 1000), got)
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

	assert.Equal(t, single{pointer{A: new(7)}}, got)
}

func TestDecoder_ConvertersSeeOnlyWholeValues(t *testing.T) {
	defer ConfigTeardown()

	api := avro.Config{}.Freeze()
	api.RegisterTypeConverters(
		avro.TypeConversionFuncs{AvroType: avro.String, DecoderTypeConversion: func(in any, _ avro.Schema) (any, error) { return in.(string), nil }},
		avro.TypeConversionFuncs{AvroType: avro.Union, DecoderTypeConversion: func(in any, _ avro.Schema) (any, error) { return in.(map[string]any)["string"].(string), nil }},
	)
	tests := []struct {
		name   string
		schema string
		data   []byte
		v      any
	}{
		{name: "string", schema: `"string"`, data: []byte{0x04, 'a'}, v: new(any)},
		{name: "union", schema: `["int","string"]`, data: []byte{0x02, 0x04, 'a'}, v: new(any)},
		{name: "union held as a converter", schema: `["int","string"]`, data: []byte{0x02, 0x04, 'a'}, v: new(*UnionRecord)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.ErrorIs(t, api.Unmarshal(avro.MustParse(test.schema), test.data, test.v), io.ErrUnexpectedEOF)
		})
	}
}

func TestDecoder_UnionConvertedToTheTypeOfItsField(t *testing.T) {
	defer ConfigTeardown()

	i := 14
	tests := []struct {
		name      string
		branch    string
		converted any
		got       any
		want      any
		wantErr   string
	}{
		{name: "value", branch: "int", converted: 14, got: new(*int), want: new(new(14))},
		{name: "pointer", branch: "int", converted: &i, got: new(*int), want: new(&i)},
		{name: "nothing", branch: "int", converted: nil, got: new(new(1)), want: new(*int)},
		{name: "other number type", branch: "int", converted: int64(14), got: new(*int32), want: new(new(int32(14)))},
		{name: "any", branch: "int", converted: "a", got: new(*any), want: new(new(any("a")))},
		{name: "text as bytes", branch: "bytes", converted: "a", got: new([]byte), want: new([]byte("a"))},
		{name: "number that does not fit", branch: "int", converted: int64(1) << 40, got: new(*int32), wantErr: "type converter returned int64 for int32"},
		{name: "number for text", branch: "string", converted: 65, got: new(*string), wantErr: "type converter returned int for string"},
		{name: "text for a number", branch: "int", converted: "a", got: new(*int), wantErr: "type converter returned string for int"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			api := avro.Config{}.Freeze()
			api.RegisterTypeConverters(avro.TypeConversionFuncs{
				AvroType:              avro.Union,
				DecoderTypeConversion: func(any, avro.Schema) (any, error) { return test.converted, nil },
			})

			err := api.Unmarshal(avro.MustParse(`["null","`+test.branch+`"]`), []byte{0x02, 0x00}, test.got)

			if test.wantErr != "" {
				assert.ErrorContains(t, err, test.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, test.want, test.got)
		})
	}
}

func TestDecoder_UnionIntoUnsupportedType(t *testing.T) {
	defer ConfigTeardown()

	type inner struct{ A, B int64 }
	type pair struct {
		ID    int32 `avro:"id"`
		F     inner `avro:"f"`
		After int64
	}
	const record = `{"type":"record","name":"I","fields":[{"name":"A","type":"long"},{"name":"B","type":"long"}]}`
	held := pair{ID: 1, F: inner{A: 8, B: 9}, After: 7}
	tests := []struct {
		name      string
		union     string
		data      []byte
		got, want any
	}{
		{name: "struct for a nullable record", union: `["null",` + record + `]`, data: []byte{0x02, 0x02, 0x04}, got: new(held), want: &held},
		{name: "struct for null", union: `["null",` + record + `]`, data: []byte{0x00}, got: new(held), want: &held},
		{name: "struct for several types", union: `["null","int",` + record + `]`, data: []byte{0x04, 0x02, 0x04}, got: new(held), want: &held},
		{name: "map of another interface", union: `["null","int","string"]`, data: []byte{0x02, 0x02}, got: new(row[map[string]fmt.Stringer]), want: &row[map[string]fmt.Stringer]{ID: 1}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := avro.Unmarshal(avro.MustParse(rowSchema(test.union)), append([]byte{0x02}, test.data...), test.got)

			assert.ErrorContains(t, err, "unsupported for Avro union")
			assert.Equal(t, test.want, test.got)
		})
	}
}

func TestDecoder_UnionInterfaceBuildsNestedUnionsOnce(t *testing.T) {
	defer ConfigTeardown()

	// Only the first branch of each level has a registered type, so all are decoded as generic values.
	avro.Register("array:union", []any{})
	schema := `["int","string"]`
	for i := range 40 {
		schema = fmt.Sprintf(`[{"type":"array","items":%s},{"type":"fixed","name":"F%d","size":2}]`, schema, i)
	}

	var got any
	err := avro.Unmarshal(avro.MustParse(schema), []byte{0x00, 0x00}, &got)

	require.NoError(t, err)
	assert.Equal(t, map[string]any{"array": []any{}}, got)
}
