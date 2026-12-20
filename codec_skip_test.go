package avro_test

import (
	"bytes"
	"io"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iskorotkov/avro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// countingReader wraps an io.Reader and counts all method calls
type countingReader struct {
	reader io.Reader
	count  atomic.Int64
}

func newCountingReader(data []byte) *countingReader {
	return &countingReader{
		reader: bytes.NewReader(data),
	}
}

func (cr *countingReader) Read(p []byte) (n int, err error) {
	cr.count.Add(1)
	return cr.reader.Read(p)
}

func (cr *countingReader) getCallCount() int64 {
	return cr.count.Load()
}

const decodeTimeout = 100 * time.Millisecond

func decodeWithTimeout(t *testing.T, decoder *avro.Decoder, v any) error {
	t.Helper()

	done := make(chan error, 1)

	go func() {
		done <- decoder.Decode(v)
	}()

	select {
	case err := <-done:
		return err
	case <-time.After(decodeTimeout):
		t.Fatalf("decode did not finish within %s", decodeTimeout)
		return nil
	}
}

func TestDecoder_SkipBool(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x01, 0x06, 0x66, 0x6f, 0x6f}
	schema := `{
	"type": "record",
	"name": "test",
	"fields" : [
		{"name": "a", "type": "boolean"},
	    {"name": "b", "type": "string"}
	]
}`

	dec, err := avro.NewDecoder(schema, bytes.NewReader(data))
	require.NoError(t, err)

	var got TestPartialRecord
	err = dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, TestPartialRecord{B: "foo"}, got)
}

func TestDecoder_SkipInt(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x36, 0x06, 0x66, 0x6f, 0x6f}
	schema := `{
	"type": "record",
	"name": "test",
	"fields" : [
		{"name": "a", "type": "int"},
	    {"name": "b", "type": "string"}
	]
}`

	dec, err := avro.NewDecoder(schema, bytes.NewReader(data))
	require.NoError(t, err)

	var got TestPartialRecord
	err = dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, TestPartialRecord{B: "foo"}, got)
}

func TestDecoder_SkipLong(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x36, 0x06, 0x66, 0x6f, 0x6f}
	schema := `{
	"type": "record",
	"name": "test",
	"fields" : [
		{"name": "a", "type": "long"},
	    {"name": "b", "type": "string"}
	]
}`

	dec, err := avro.NewDecoder(schema, bytes.NewReader(data))
	require.NoError(t, err)

	var got TestPartialRecord
	err = dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, TestPartialRecord{B: "foo"}, got)
}

func TestDecoder_SkipFloat(t *testing.T) {
	data := []byte{0x0, 0x0, 0x0, 0x0, 0x06, 0x66, 0x6f, 0x6f}
	schema := `{
	"type": "record",
	"name": "test",
	"fields" : [
		{"name": "a", "type": "float"},
	    {"name": "b", "type": "string"}
	]
}`

	dec, err := avro.NewDecoder(schema, bytes.NewReader(data))
	require.NoError(t, err)

	var got TestPartialRecord
	err = dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, TestPartialRecord{B: "foo"}, got)
}

func TestDecoder_SkipDouble(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x06, 0x66, 0x6f, 0x6f}
	schema := `{
	"type": "record",
	"name": "test",
	"fields" : [
		{"name": "a", "type": "double"},
	    {"name": "b", "type": "string"}
	]
}`

	dec, err := avro.NewDecoder(schema, bytes.NewReader(data))
	require.NoError(t, err)

	var got TestPartialRecord
	err = dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, TestPartialRecord{B: "foo"}, got)
}

func TestDecoder_SkipBytes(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x36, 0x06, 0x66, 0x6f, 0x6f}
	schema := `{
	"type": "record",
	"name": "test",
	"fields" : [
		{"name": "a", "type": "bytes"},
	    {"name": "b", "type": "string"}
	]
}`

	dec, err := avro.NewDecoder(schema, bytes.NewReader(data))
	require.NoError(t, err)

	var got TestPartialRecord
	err = dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, TestPartialRecord{B: "foo"}, got)
}

func TestDecoder_SkipString(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x66, 0x06, 0x66, 0x6f, 0x6f}
	schema := `{
	"type": "record",
	"name": "test",
	"fields" : [
		{"name": "a", "type": "string"},
	    {"name": "b", "type": "string"}
	]
}`

	dec, err := avro.NewDecoder(schema, bytes.NewReader(data))
	require.NoError(t, err)

	var got TestPartialRecord
	err = dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, TestPartialRecord{B: "foo"}, got)
}

func TestDecoder_SkipRecord(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x66, 0x06, 0x66, 0x6f, 0x6f}
	schema := `{
	"type": "record",
	"name": "test",
	"fields" : [
		{"name": "a", "type": {"type": "record", "name": "test2", "fields": [{"name": "c", "type": "string"}]}},
	    {"name": "b", "type": "string"}
	]
}`

	dec, err := avro.NewDecoder(schema, bytes.NewReader(data))
	require.NoError(t, err)

	var got TestPartialRecord
	err = dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, TestPartialRecord{B: "foo"}, got)
}

func TestDecoder_SkipRef(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x66, 0x06, 0x66, 0x6f, 0x6f, 0x02, 0x66}
	schema := `{
	"type": "record",
	"name": "test",
	"fields" : [
		{"name": "a", "type": {"type": "record", "name": "test2", "fields": [{"name": "c", "type": "string"}]}},
	    {"name": "b", "type": "string"},
		{"name": "c", "type": "test2"}
	]
}`

	dec, err := avro.NewDecoder(schema, bytes.NewReader(data))
	require.NoError(t, err)

	var got TestPartialRecord
	err = dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, TestPartialRecord{B: "foo"}, got)
}

func TestDecoder_SkipRecursiveRecord(t *testing.T) {
	defer ConfigTeardown()

	schema := `{"type":"record","name":"Node","fields":[{"name":"children","type":{"type":"array","items":"Node"}}]}`
	dec, err := avro.NewDecoder(schema, bytes.NewReader([]byte{0x00}))
	require.NoError(t, err)

	var got struct {
		Other string `avro:"other"`
	}
	require.NoError(t, decodeWithTimeout(t, dec, &got))
}

func TestDecoder_SkipRecursiveMap(t *testing.T) {
	defer ConfigTeardown()

	schema := `{"type":"record","name":"SchemaData","fields":[{"name":"object","type":{"type":"map","values":"SchemaData"}}]}`
	dec, err := avro.NewDecoder(schema, bytes.NewReader([]byte{0x00}))
	require.NoError(t, err)

	var got struct {
		Other string `avro:"other"`
	}
	require.NoError(t, decodeWithTimeout(t, dec, &got))
}

func TestDecoder_SkipMutualRecursiveRecord(t *testing.T) {
	defer ConfigTeardown()

	schema := `{"type":"record","name":"A","fields":[{"name":"b","type":{"type":"record","name":"B","fields":[{"name":"a","type":{"type":"map","values":"A"}}]}}]}`
	dec, err := avro.NewDecoder(schema, bytes.NewReader([]byte{0x00}))
	require.NoError(t, err)

	var got struct {
		Other string `avro:"other"`
	}
	require.NoError(t, decodeWithTimeout(t, dec, &got))
}

func TestDecoder_SkipRecursiveRecordNestedData(t *testing.T) {
	defer ConfigTeardown()

	schemaStr := `{"type":"record","name":"Node","fields":[{"name":"value","type":"string"},{"name":"children","type":{"type":"array","items":"Node"}}]}`

	root := map[string]any{
		"value": "root",
		"children": []any{
			map[string]any{"value": "child1", "children": []any{}},
			map[string]any{
				"value":    "child2",
				"children": []any{map[string]any{"value": "grandchild", "children": []any{}}},
			},
		},
	}

	var buf bytes.Buffer
	enc, err := avro.NewEncoder(schemaStr, &buf)
	require.NoError(t, err)
	require.NoError(t, enc.Encode(root))

	dec, err := avro.NewDecoder(schemaStr, &buf)
	require.NoError(t, err)
	var got struct {
		Other string `avro:"other"`
	}
	require.NoError(t, decodeWithTimeout(t, dec, &got))
	assert.Empty(t, got.Other)
}

func TestDecoder_SkipRecursiveUnion(t *testing.T) {
	defer ConfigTeardown()

	schemaStr := `{"type":"record","name":"Node","fields":[{"name":"value","type":"string"},{"name":"next","type":["null","Node"]},{"name":"tail","type":"string"}]}`

	root := map[string]any{
		"value": "a",
		"tail":  "end",
		"next": map[string]any{"Node": map[string]any{
			"value": "b",
			"tail":  "inner",
			"next":  map[string]any{"Node": map[string]any{"value": "c", "tail": "x", "next": nil}},
		}},
	}

	var buf bytes.Buffer
	enc, err := avro.NewEncoder(schemaStr, &buf)
	require.NoError(t, err)
	require.NoError(t, enc.Encode(root))

	dec, err := avro.NewDecoder(schemaStr, &buf)
	require.NoError(t, err)
	var got struct {
		Tail string `avro:"tail"`
	}
	require.NoError(t, decodeWithTimeout(t, dec, &got))
	assert.Equal(t, "end", got.Tail)
}

func TestDecoder_SkipEnum(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x06, 0x66, 0x6f, 0x6f}
	schema := `{
	"type": "record",
	"name": "test",
	"fields" : [
		{"name": "a", "type": {"type": "enum", "name": "test2", "symbols": ["sym1", "sym2"]}},
	    {"name": "b", "type": "string"}
	]
}`

	dec, err := avro.NewDecoder(schema, bytes.NewReader(data))
	require.NoError(t, err)

	var got TestPartialRecord
	err = dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, TestPartialRecord{B: "foo"}, got)
}

func TestDecoder_SkipResolvedEnumUsesWriterSymbols(t *testing.T) {
	defer ConfigTeardown()

	writer := avro.MustParse(`{"type":"record","name":"test","fields":[
		{"name":"a","type":{"type":"enum","name":"test2","symbols":["sym1","sym2","sym3"]}},
		{"name":"b","type":"string"}
	]}`)
	reader := avro.MustParse(`{"type":"record","name":"test","fields":[
		{"name":"a","type":{"type":"enum","name":"test2","symbols":["sym1","sym2"],"default":"sym1"}},
		{"name":"b","type":"string"}
	]}`)
	resolved, err := avro.NewSchemaCompatibility().Resolve(reader, writer)
	require.NoError(t, err)
	// a is sym3, the writer's third symbol, which the reader lacks.
	data := []byte{0x04, 0x06, 0x66, 0x6f, 0x6f}

	var got TestPartialRecord
	err = avro.Unmarshal(resolved, data, &got)

	require.NoError(t, err)
	assert.Equal(t, TestPartialRecord{B: "foo"}, got)
}

func TestDecoder_SkipArray(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x04, 0x36, 0x36, 0x0, 0x06, 0x66, 0x6f, 0x6f}
	schema := `{
	"type": "record",
	"name": "test",
	"fields" : [
		{"name": "a", "type": {"type": "array", "items": "int"}},
	    {"name": "b", "type": "string"}
	]
}`

	dec, err := avro.NewDecoder(schema, bytes.NewReader(data))
	require.NoError(t, err)

	var got TestPartialRecord
	err = dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, TestPartialRecord{B: "foo"}, got)
}

func TestDecoder_SkipArrayEOF(t *testing.T) {
	defer ConfigTeardown()

	data := avro.EncodeIntToBytes(200999000)
	data = append(data, 0x36, 0x36)
	schema := `{
	"type": "record",
	"name": "test_skip",
	"fields" : [
		{"name": "a", "type": {"type": "array", "items": "int"}},
		{"name": "b", "type": "string"}
	]
}`

	reader := newCountingReader(data)
	dec, err := avro.NewDecoder(schema, reader)
	require.NoError(t, err)

	var got TestPartialRecord
	err = decodeWithTimeout(t, dec, &got)

	require.ErrorContains(t, err, "unexpected EOF")
	assert.Less(t, reader.getCallCount(), int64(10), "reader method calls should be much smaller than 200999000")
}

func TestDecoder_SkipArrayBlocks(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x03, 0x04, 0x36, 0x36, 0x0, 0x06, 0x66, 0x6f, 0x6f}
	schema := `{
	"type": "record",
	"name": "test",
	"fields" : [
		{"name": "a", "type": {"type": "array", "items": "int"}},
	    {"name": "b", "type": "string"}
	]
}`

	dec, err := avro.NewDecoder(schema, bytes.NewReader(data))
	require.NoError(t, err)

	var got TestPartialRecord
	err = dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, TestPartialRecord{B: "foo"}, got)
}

func TestDecoder_SkipMap(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x04, 0x02, 0x66, 0x36, 0x02, 0x6f, 0x36, 0x0, 0x06, 0x66, 0x6f, 0x6f}
	schema := `{
	"type": "record",
	"name": "test",
	"fields" : [
		{"name": "a", "type": {"type": "map", "values": "int"}},
	    {"name": "b", "type": "string"}
	]
}`

	dec, err := avro.NewDecoder(schema, bytes.NewReader(data))
	require.NoError(t, err)

	var got TestPartialRecord
	err = dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, TestPartialRecord{B: "foo"}, got)
}

func TestDecoder_SkipMapEOF(t *testing.T) {
	defer ConfigTeardown()

	data := avro.EncodeIntToBytes(200999000)
	data = append(data, 0x02, 0x66)
	schema := `{
	"type": "record",
	"name": "test",
	"fields" : [
		{"name": "a", "type": {"type": "map", "values": "int"}},
		{"name": "b", "type": "string"}
	]
}`

	reader := newCountingReader(data)
	dec, err := avro.NewDecoder(schema, reader)
	require.NoError(t, err)

	var got TestPartialRecord
	err = decodeWithTimeout(t, dec, &got)

	require.ErrorContains(t, err, "unexpected EOF")
	assert.Less(t, reader.getCallCount(), int64(10), "reader method calls should be much smaller than 200999000")
}

func TestDecoder_SkipMapBlocks(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x03, 0x0C, 0x02, 0x66, 0x36, 0x02, 0x6f, 0x36, 0x0, 0x06, 0x66, 0x6f, 0x6f}
	schema := `{
	"type": "record",
	"name": "test",
	"fields" : [
		{"name": "a", "type": {"type": "map", "values": "int"}},
	    {"name": "b", "type": "string"}
	]
}`

	dec, err := avro.NewDecoder(schema, bytes.NewReader(data))
	require.NoError(t, err)

	var got TestPartialRecord
	err = dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, TestPartialRecord{B: "foo"}, got)
}

func TestDecoder_SkipUnion(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x02, 0x02, 0x66, 0x06, 0x66, 0x6f, 0x6f}
	schema := `{
	"type": "record",
	"name": "test",
	"fields" : [
		{"name": "a", "type": ["null", "string"]},
	    {"name": "b", "type": "string"}
	]
}`

	dec, err := avro.NewDecoder(schema, bytes.NewReader(data))
	require.NoError(t, err)

	var got TestPartialRecord
	err = dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, TestPartialRecord{B: "foo"}, got)
}

func TestDecoder_SkipUnionNull(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x00, 0x06, 0x66, 0x6f, 0x6f}
	schema := `{
	"type": "record",
	"name": "test",
	"fields" : [
		{"name": "a", "type": ["null", "string"]},
	    {"name": "b", "type": "string"}
	]
}`

	dec, err := avro.NewDecoder(schema, bytes.NewReader(data))
	require.NoError(t, err)

	var got TestPartialRecord
	err = dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, TestPartialRecord{B: "foo"}, got)
}

func TestDecoder_SkipUnionInvalidSchema(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x03, 0x06, 0x66, 0x6f, 0x6f}
	schema := `{
	"type": "record",
	"name": "test",
	"fields" : [
		{"name": "a", "type": ["null", "string"]},
	    {"name": "b", "type": "string"}
	]
}`

	dec, err := avro.NewDecoder(schema, bytes.NewReader(data))
	require.NoError(t, err)

	var got TestPartialRecord
	err = dec.Decode(&got)

	assert.Error(t, err)
}

func TestDecoder_SkipFixed(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x04, 0x02, 0x66, 0x36, 0x02, 0x6f, 0x36, 0x06, 0x66, 0x6f, 0x6f}
	schema := `{
	"type": "record",
	"name": "test",
	"fields" : [
		{"name": "a", "type": {"type": "fixed", "name": "test2", "size": 7}},
	    {"name": "b", "type": "string"}
	]
}`

	dec, err := avro.NewDecoder(schema, bytes.NewReader(data))
	require.NoError(t, err)

	var got TestPartialRecord
	err = dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, TestPartialRecord{B: "foo"}, got)
}

func TestDecoder_SkipNull(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x06, 0x66, 0x6f, 0x6f}
	schema := `{
	"type": "record",
	"name": "test",
	"fields" : [
		{"name": "a", "type": "null"},
	    {"name": "b", "type": "string"}
	]
}`

	dec, err := avro.NewDecoder(schema, bytes.NewReader(data))
	require.NoError(t, err)

	var got TestPartialRecord
	err = dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, TestPartialRecord{B: "foo"}, got)
}

func TestDecoder_SkipCountsTowardAllocSize(t *testing.T) {
	avro.DefaultConfig = avro.Config{MaxSliceAllocSize: 1000, MaxMapAllocSize: 1000}.Freeze()
	defer ConfigTeardown()

	// Items are empty records, so an array item takes no bytes and a map entry only its empty key.
	const empty = `{"type": "record", "name": "empty", "fields": []}`
	b := []byte{0x06, 0x66, 0x6f, 0x6f} // Field b holds "foo".
	arrayOf := func(n int) []byte { return slices.Concat(avro.EncodeIntToBytes(n), []byte{0x00}, b) }
	mapOf := func(n int) []byte { return slices.Concat(avro.EncodeIntToBytes(n), make([]byte, n), []byte{0x00}, b) }

	tests := []struct {
		name    string
		aType   string
		data    []byte
		wantErr error
	}{
		{name: "array at the limit", aType: `{"type": "array", "items": ` + empty + `}`, data: arrayOf(1000)},
		{name: "array over the limit", aType: `{"type": "array", "items": ` + empty + `}`, data: arrayOf(1001), wantErr: avro.ErrMaxSliceAllocSize},
		{name: "map at the limit", aType: `{"type": "map", "values": ` + empty + `}`, data: mapOf(1000)},
		{name: "map over the limit", aType: `{"type": "map", "values": ` + empty + `}`, data: mapOf(1001), wantErr: avro.ErrMaxMapAllocSize},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema := `{
	"type": "record",
	"name": "test",
	"fields" : [
		{"name": "a", "type": ` + test.aType + `},
		{"name": "b", "type": "string"}
	]
}`
			dec, err := avro.NewDecoder(schema, bytes.NewReader(test.data))
			require.NoError(t, err)

			var got TestPartialRecord
			err = dec.Decode(&got)

			require.ErrorIs(t, err, test.wantErr)
		})
	}
}

// dagSecond skips field a of every avro.DAGSchema level and decodes field b after it.
type dagSecond struct {
	B *dagSecond `avro:"b"`
}

func TestDecoder_SkipTruncatedDAGStopsAtFirstError(t *testing.T) {
	defer ConfigTeardown()

	// Skipping does not allocate, so count reads: each fixed leaf skipped after EOF reads the stream again.
	schema := avro.DAGSchema(16, `{"type":"fixed","name":"F","size":1}`)

	tests := []struct {
		name string
		got  any
	}{
		{name: "every field skipped", got: &struct{}{}},
		{name: "first field of every record skipped", got: &dagSecond{}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			reader := newCountingReader([]byte{0x02})
			dec, err := avro.NewDecoder(schema, reader)
			require.NoError(t, err)

			err = decodeWithTimeout(t, dec, test.got)

			require.ErrorIs(t, err, io.ErrUnexpectedEOF)
			assert.Less(t, reader.getCallCount(), int64(10))
		})
	}
}
