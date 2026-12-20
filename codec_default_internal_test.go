package avro

import (
	"bytes"
	"errors"
	"math"
	"math/big"
	"slices"
	"strings"
	"testing"
	"unsafe"

	"github.com/modern-go/reflect2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type testEnumTextUnmarshaler int

func (m *testEnumTextUnmarshaler) UnmarshalText(data []byte) error {
	switch string(data) {
	case "foo":
		*m = 0
		return nil
	case "bar":
		*m = 1
		return nil
	default:
		return errors.New("unknown symbol")
	}
}

func ConfigTeardown() {
	// Reset the caches
	DefaultConfig = Config{}.Freeze()
}

func TestDecoder_InvalidDefault(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x6, 0x66, 0x6f, 0x6f}

	schema := MustParse(`{
		"type": "record",
		"name": "test",
		"fields" : [
			{"name": "a", "type": "string"},
			{"name": "b", "type": "boolean", "default": true}
		]
	}`)

	schema.(*RecordSchema).Fields()[1].action = FieldSetDefault
	// alter default value to force encoding failure
	schema.(*RecordSchema).fields[1].def = "invalid value"

	dec := NewDecoderForSchema(schema, bytes.NewReader(data))

	var got map[string]any
	err := dec.Decode(&got)

	require.Error(t, err)
}

func TestDecoder_IgnoreField(t *testing.T) {
	defer ConfigTeardown()

	// write schema
	// `{
	// // 	"type": "record",
	// // 	"name": "test",
	// // 	"fields" : [
	// // 		{"name": "a", "type": "string"}
	// // 	]
	// // }`

	// {"a": "foo"}
	data := []byte{0x6, 0x66, 0x6f, 0x6f}

	schema := MustParse(`{
		"type": "record",
		"name": "test",
		"fields" : [
			{"name": "a", "type": "string"},
			{"name": "b", "type": "float", "default": 10.45}
		]
	}`)

	schema.(*RecordSchema).Fields()[0].action = FieldIgnore
	schema.(*RecordSchema).Fields()[1].action = FieldSetDefault

	type TestRecord struct {
		A string  `avro:"a"`
		B float32 `avro:"b"`
	}

	var got TestRecord
	err := NewDecoderForSchema(schema, bytes.NewReader(data)).Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, TestRecord{B: 10.45, A: ""}, got)
}

func TestDecoder_DefaultBool(t *testing.T) {
	defer ConfigTeardown()

	// write schema
	// `{
	// // 	"type": "record",
	// // 	"name": "test",
	// // 	"fields" : [
	// // 		{"name": "a", "type": "string"}
	// // 	]
	// // }`

	// {"a": "foo"}
	data := []byte{0x6, 0x66, 0x6f, 0x6f}

	schema := MustParse(`{
		"type": "record",
		"name": "test",
		"fields" : [
			{"name": "a", "type": "string"},
			{"name": "b", "type": "boolean", "default": true}
		]
	}`)

	// hack: set field action to force decode default behavior
	schema.(*RecordSchema).Fields()[1].action = FieldSetDefault

	dec := NewDecoderForSchema(schema, bytes.NewReader(data))

	type TestRecord struct {
		A string `avro:"a"`
		B bool   `avro:"b"`
	}

	var got TestRecord
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, TestRecord{B: true, A: "foo"}, got)
}

func TestDecoder_DefaultInt(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x6, 0x66, 0x6f, 0x6f}

	schema := MustParse(`{
		"type": "record",
		"name": "test",
		"fields" : [
			{"name": "a", "type": "string"},
			{"name": "b", "type": "int", "default": 1000}
		]
	}`)

	schema.(*RecordSchema).Fields()[1].action = FieldSetDefault

	dec := NewDecoderForSchema(schema, bytes.NewReader(data))

	type TestRecord struct {
		A string `avro:"a"`
		B int32  `avro:"b"`
	}

	var got TestRecord
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, TestRecord{B: 1000, A: "foo"}, got)
}

func TestDecoder_DefaultLong(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x6, 0x66, 0x6f, 0x6f}

	schema := MustParse(`{
		"type": "record",
		"name": "test",
		"fields" : [
			{"name": "a", "type": "string"},
			{"name": "b", "type": "long", "default": 1000}
		]
	}`)

	schema.(*RecordSchema).Fields()[1].action = FieldSetDefault

	type TestRecord struct {
		A string `avro:"a"`
		B int64  `avro:"b"`
	}

	var got TestRecord
	err := NewDecoderForSchema(schema, bytes.NewReader(data)).Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, TestRecord{B: 1000, A: "foo"}, got)
}

func TestDecoder_DefaultFloat(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x6, 0x66, 0x6f, 0x6f}

	schema := MustParse(`{
		"type": "record",
		"name": "test",
		"fields" : [
			{"name": "a", "type": "string"},
			{"name": "b", "type": "float", "default": 10.45}
		]
	}`)

	schema.(*RecordSchema).Fields()[1].action = FieldSetDefault

	type TestRecord struct {
		A string  `avro:"a"`
		B float32 `avro:"b"`
	}

	var got TestRecord
	err := NewDecoderForSchema(schema, bytes.NewReader(data)).Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, TestRecord{B: 10.45, A: "foo"}, got)
}

func TestDecoder_DefaultDouble(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x6, 0x66, 0x6f, 0x6f}

	schema := MustParse(`{
		"type": "record",
		"name": "test",
		"fields" : [
			{"name": "a", "type": "string"},
			{"name": "b", "type": "double", "default": 10.45}
		]
	}`)

	schema.(*RecordSchema).Fields()[1].action = FieldSetDefault

	type TestRecord struct {
		A string  `avro:"a"`
		B float64 `avro:"b"`
	}

	var got TestRecord
	err := NewDecoderForSchema(schema, bytes.NewReader(data)).Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, TestRecord{B: 10.45, A: "foo"}, got)
}

func TestDecoder_DefaultBytes(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x6, 0x66, 0x6f, 0x6f}

	schema := MustParse(`{
		"type": "record",
		"name": "test",
		"fields" : [
			{"name": "a", "type": "string"},
			{"name": "b", "type": "bytes", "default": "value"}
		]
	}`)

	schema.(*RecordSchema).Fields()[1].action = FieldSetDefault

	type TestRecord struct {
		A string `avro:"a"`
		B []byte `avro:"b"`
	}

	var got TestRecord
	err := NewDecoderForSchema(schema, bytes.NewReader(data)).Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, TestRecord{B: []byte("value"), A: "foo"}, got)
}

func TestDecoder_DefaultString(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x6, 0x66, 0x6f, 0x6f}

	schema := MustParse(`{
		"type": "record",
		"name": "test",
		"fields" : [
			{"name": "a", "type": "string"},
			{"name": "b", "type": "string", "default": "value"}
		]
	}`)

	schema.(*RecordSchema).Fields()[1].action = FieldSetDefault

	type TestRecord struct {
		A string `avro:"a"`
		B string `avro:"b"`
	}

	var got TestRecord
	err := NewDecoderForSchema(schema, bytes.NewReader(data)).Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, TestRecord{B: "value", A: "foo"}, got)
}

func TestDecoder_DefaultEnum(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x6, 0x66, 0x6f, 0x6f}

	schema := MustParse(`{
		"type": "record",
		"name": "test",
		"fields" : [
			{"name": "a", "type": "string"},
			{
				"name": "b",
				"type": {
					"type": "enum",
					"name": "test.enum",
					"symbols": ["foo", "bar"]
				},
			  	"default": "bar"
			}
		]
	}`)

	schema.(*RecordSchema).Fields()[1].action = FieldSetDefault

	t.Run("simple", func(t *testing.T) {
		type TestRecord struct {
			A string `avro:"a"`
			B string `avro:"b"`
		}

		var got TestRecord
		err := NewDecoderForSchema(schema, bytes.NewReader(data)).Decode(&got)

		require.NoError(t, err)
		assert.Equal(t, TestRecord{B: "bar", A: "foo"}, got)
	})

	t.Run("TextUnmarshaler", func(t *testing.T) {
		type TestRecord struct {
			A string                  `avro:"a"`
			B testEnumTextUnmarshaler `avro:"b"`
		}

		var got TestRecord
		err := NewDecoderForSchema(schema, bytes.NewReader(data)).Decode(&got)

		require.NoError(t, err)
		assert.Equal(t, TestRecord{B: 1, A: "foo"}, got)
	})

	t.Run("TextUnmarshaler Ptr", func(t *testing.T) {
		type TestRecord struct {
			A string                   `avro:"a"`
			B *testEnumTextUnmarshaler `avro:"b"`
		}

		var got TestRecord
		err := NewDecoderForSchema(schema, bytes.NewReader(data)).Decode(&got)

		require.NoError(t, err)
		var v testEnumTextUnmarshaler = 1
		assert.Equal(t, TestRecord{B: &v, A: "foo"}, got)
	})
}

func TestDecoder_DefaultUnion(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x6, 0x66, 0x6f, 0x6f}

	t.Run("null default", func(t *testing.T) {
		type TestRecord struct {
			A string  `avro:"a"`
			B *string `avro:"b"`
		}

		schema := MustParse(`{
			"type": "record",
			"name": "test",
			"fields" : [
				{"name": "a", "type": "string"},
				{"name": "b", "type": ["null", "long"], "default": null}
			]
		}`)

		schema.(*RecordSchema).Fields()[1].action = FieldSetDefault

		var got TestRecord
		err := NewDecoderForSchema(schema, bytes.NewReader(data)).Decode(&got)

		require.NoError(t, err)
		assert.Equal(t, TestRecord{B: nil, A: "foo"}, got)
	})

	t.Run("not null default", func(t *testing.T) {
		type TestRecord struct {
			A string `avro:"a"`
			B any    `avro:"b"`
		}

		schema := MustParse(`{
			"type": "record",
			"name": "test",
			"fields" : [
				{"name": "a", "type": "string"},
				{"name": "b", "type": ["string", "long"], "default": "bar"}
			]
		}`)

		schema.(*RecordSchema).Fields()[1].action = FieldSetDefault

		var got TestRecord
		err := NewDecoderForSchema(schema, bytes.NewReader(data)).Decode(&got)

		require.NoError(t, err)
		assert.Equal(t, TestRecord{B: "bar", A: "foo"}, got)
	})

	t.Run("map receiver", func(t *testing.T) {
		type TestRecord struct {
			A string         `avro:"a"`
			B map[string]any `avro:"b"`
		}

		schema := MustParse(`{
			"type": "record",
			"name": "test",
			"fields" : [
				{"name": "a", "type": "string"},
				{"name": "b", "type": ["string", "long"], "default": "bar"}
			]
		}`)

		schema.(*RecordSchema).Fields()[1].action = FieldSetDefault

		var got TestRecord
		err := NewDecoderForSchema(schema, bytes.NewReader(data)).Decode(&got)

		require.NoError(t, err)
		assert.Equal(t, TestRecord{B: map[string]any{"string": "bar"}, A: "foo"}, got)
	})
}

func TestDecoder_DefaultArray(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x6, 0x66, 0x6f, 0x6f}

	schema := MustParse(`{
		"type": "record",
		"name": "test",
		"fields" : [
			{"name": "a", "type": "string"},
			{
				"name": "b",
				"type": {
					"type": "array", "items": "int"
				},
				"default":[1, 2, 3, 4]
			}
		]
	}`)

	schema.(*RecordSchema).Fields()[1].action = FieldSetDefault

	dec := NewDecoderForSchema(schema, bytes.NewReader(data))

	type TestRecord struct {
		A string  `avro:"a"`
		B []int16 `avro:"b"`
	}

	var got TestRecord
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, TestRecord{B: []int16{1, 2, 3, 4}, A: "foo"}, got)
}

func TestDecoder_DefaultMap(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x6, 0x66, 0x6f, 0x6f}

	schema := MustParse(`{
		"type": "record",
		"name": "test",
		"fields" : [
			{"name": "a", "type": "string"},
			{
				"name": "b",
				"type": {
					"type": "map", "values": "string"
				},
				"default": {"foo":"bar"}
			}
		]
	}`)

	schema.(*RecordSchema).Fields()[1].action = FieldSetDefault

	dec := NewDecoderForSchema(schema, bytes.NewReader(data))

	type TestRecord struct {
		A string            `avro:"a"`
		B map[string]string `avro:"b"`
	}

	var got TestRecord
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, TestRecord{B: map[string]string{"foo": "bar"}, A: "foo"}, got)
}

func TestDecoder_DefaultRecord(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x6, 0x66, 0x6f, 0x6f}

	schema := MustParse(`{
		"type": "record",
		"name": "test",
		"fields" : [
			{"name": "a", "type": "string"},
			{
				"name": "b",
				"type": {
					"type": "record",
					"name": "test.record",
					"fields" : [
						{"name": "a", "type": "string"},
						{"name": "b", "type": "string"}
					]
				},
				"default": {"a":"foo", "b": "bar"}
			}
		]
	}`)

	schema.(*RecordSchema).Fields()[1].action = FieldSetDefault

	t.Run("struct", func(t *testing.T) {
		dec := NewDecoderForSchema(schema, bytes.NewReader(data))

		type subRecord struct {
			A string `avro:"a"`
			B string `avro:"b"`
		}
		type TestRecord struct {
			A string    `avro:"a"`
			B subRecord `avro:"b"`
		}

		var got TestRecord
		err := dec.Decode(&got)

		require.NoError(t, err)
		assert.Equal(t, TestRecord{B: subRecord{A: "foo", B: "bar"}, A: "foo"}, got)
	})

	t.Run("map", func(t *testing.T) {
		dec := NewDecoderForSchema(schema, bytes.NewReader(data))

		var got map[string]any
		err := dec.Decode(&got)

		require.NoError(t, err)
		assert.Equal(t, map[string]any{"b": map[string]any{"a": "foo", "b": "bar"}, "a": "foo"}, got)
	})
}

func TestDecoder_DefaultRef(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x6, 0x66, 0x6f, 0x6f}

	_ = MustParse(`{
		"type": "record",
		"name": "test.embed",
		"fields" : [
			{"name": "a", "type": "string"}
		]
	}`)

	schema := MustParse(`{
		"type": "record",
		"name": "test",
		"fields" : [
			{"name": "a", "type": "string"},
			{"name": "b", "type": "test.embed", "default": {"a": "foo"}}
		]
	}`)

	schema.(*RecordSchema).Fields()[1].action = FieldSetDefault

	dec := NewDecoderForSchema(schema, bytes.NewReader(data))

	var got map[string]any
	err := dec.Decode(&got)

	require.NoError(t, err)
	assert.Equal(t, map[string]any{"b": map[string]any{"a": "foo"}, "a": "foo"}, got)
}

func TestDecoder_DefaultFixed(t *testing.T) {
	defer ConfigTeardown()

	data := []byte{0x6, 0x66, 0x6f, 0x6f}

	t.Run("array", func(t *testing.T) {
		schema := MustParse(`{
			"type": "record",
			"name": "test",
			"fields" : [
				{"name": "a", "type": "string"},
				{
					"name": "b",
					"type": {
						"type": "fixed",
						"name": "test.fixed",
						"size": 3
					}, 
					"default": "foo"
				}
			]
		}`)

		schema.(*RecordSchema).Fields()[1].action = FieldSetDefault

		type TestRecord struct {
			A string  `avro:"a"`
			B [3]byte `avro:"b"`
		}

		var got TestRecord
		err := NewDecoderForSchema(schema, bytes.NewReader(data)).Decode(&got)

		require.NoError(t, err)
		assert.Equal(t, TestRecord{B: [3]byte{'f', 'o', 'o'}, A: "foo"}, got)
	})

	t.Run("uint64", func(t *testing.T) {
		schema := MustParse(`{
			"type": "record",
			"name": "test",
			"fields" : [
				{"name": "a", "type": "string"},
				{
					"name": "b",
					"type": {
						"type": "fixed",
						"name": "test.fixed",
						"size": 8
					}, 
					"default": "\u00ff\u00ff\u00ff\u00ff\u00ff\u00ff\u00ff\u00ff"
				}
			]
		}`)

		schema.(*RecordSchema).Fields()[1].action = FieldSetDefault

		type TestRecord struct {
			A string `avro:"a"`
			B uint64 `avro:"b"`
		}

		var got TestRecord
		err := NewDecoderForSchema(schema, bytes.NewReader(data)).Decode(&got)

		require.NoError(t, err)
		assert.Equal(t, TestRecord{B: uint64(math.MaxUint64), A: "foo"}, got)
	})

	t.Run("duration", func(t *testing.T) {
		schema := MustParse(`{
			"type": "record",
			"name": "test",
			"fields" : [
				{"name": "a", "type": "string"},
				{
					"name": "b",
					"type": {
						"type": "fixed",
						"name": "test.fixed",
						"logicalType":"duration",
						"size":12
					}, 
					"default": "\u000c\u0000\u0000\u0000\u0022\u0000\u0000\u0000\u0052\u00aa\u0008\u0000"
				}
			]
		}`)

		schema.(*RecordSchema).Fields()[1].action = FieldSetDefault

		type TestRecord struct {
			A string          `avro:"a"`
			B LogicalDuration `avro:"b"`
		}

		var got TestRecord
		err := NewDecoderForSchema(schema, bytes.NewReader(data)).Decode(&got)

		require.NoError(t, err)

		assert.Equal(t, uint32(12), got.B.Months)
		assert.Equal(t, uint32(34), got.B.Days)
		assert.Equal(t, uint32(567890), got.B.Milliseconds)
		assert.Equal(t, "foo", got.A)
	})

	t.Run("rat", func(t *testing.T) {
		schema := MustParse(`{
			"type": "record",
			"name": "test",
			"fields" : [
				{"name": "a", "type": "string"},
				{
					"name": "b",
					"type": {
						"type": "fixed",
						"name": "test.fixed",
						"size": 6,
						"logicalType":"decimal",
						"precision":4,
						"scale":2
					}, 
					"default": "\u0000\u0000\u0000\u0000\u0087\u0078"
				}
			]
		}`)
		schema.(*RecordSchema).Fields()[1].action = FieldSetDefault

		type TestRecord struct {
			A string   `avro:"a"`
			B *big.Rat `avro:"b"`
		}

		var got TestRecord
		err := NewDecoderForSchema(schema, bytes.NewReader(data)).Decode(&got)

		require.NoError(t, err)
		assert.Equal(t, big.NewRat(1734, 5), got.B)
		assert.Equal(t, "foo", got.A)
	})
}

func TestDecoder_DefaultsCountTowardTheValueLimits(t *testing.T) {
	defer ConfigTeardown()

	const (
		writer = `{"type":"record","name":"R","fields":[
			{"name":"a","type":{"type":"array","items":"int"}},
			{"name":"n","type":{"type":"map","values":"int"}}
		]}`
		reader = `{"type":"record","name":"R","fields":[
			{"name":"a","type":{"type":"array","items":"int"}},
			{"name":"n","type":{"type":"map","values":"int"}},
			{"name":"b","type":{"type":"array","items":"int"},"default":[1,2,3]},
			{"name":"m","type":{"type":"map","values":"int"},"default":{"x":1,"y":2}}
		]}`
		emptyWriter = `{"type":"array","items":{"type":"record","name":"W","fields":[]}}`
	)
	ones := strings.TrimSuffix(strings.Repeat("1,", 1000), ",")
	bigDefaultReader := `{"type":"array","items":{"type":"record","name":"W","fields":[
		{"name":"d","type":{"type":"array","items":"long"},"default":[` + ones + `]}
	]}}`
	intFields := func(names ...string) string {
		fields := make([]string, len(names))
		for i, name := range names {
			fields[i] = `{"name":"` + name + `","type":"int"}`
		}
		return strings.Join(fields, ",")
	}
	nullDefaults := func(names ...string) string {
		fields := make([]string, len(names))
		for i, name := range names {
			fields[i] = `{"name":"` + name + `","type":["null","string"],"default":null}`
		}
		return strings.Join(fields, ",")
	}
	// record holds n ints in a and one entry in n.
	record := func(n int) []byte {
		ints := append(append(EncodeIntToBytes(n), bytes.Repeat([]byte{0x02}, n)...), 0x00)
		return append(ints, 0x02, 0x02, 'k', 0x02, 0x00)
	}

	tests := []struct {
		name    string
		cfg     Config
		writer  string
		reader  string
		data    []byte
		want    any
		wantErr error
	}{
		{
			name:   "defaults within the limits",
			cfg:    Config{MaxSliceAllocSize: 11, MaxMapAllocSize: 3},
			writer: writer,
			reader: reader,
			data:   record(8),
			want: map[string]any{
				"a": []any{1, 1, 1, 1, 1, 1, 1, 1},
				"n": map[string]any{"k": 1},
				"b": []any{1, 2, 3},
				"m": map[string]any{"x": 1, "y": 2},
			},
		},
		{name: "default elements over the element limit", cfg: Config{MaxSliceAllocSize: 10}, writer: writer, reader: reader, data: record(8), wantErr: ErrMaxSliceAllocSize},
		{name: "default entries over the entry limit", cfg: Config{MaxMapAllocSize: 2}, writer: writer, reader: reader, data: record(1), wantErr: ErrMaxMapAllocSize},
		{
			// Each item takes five bytes, which back its three small defaults.
			name:   "small defaults behind the item's bytes",
			cfg:    Config{MaxValuesWithoutInput: 10},
			writer: `{"type":"array","items":{"type":"record","name":"E","fields":[` + intFields("a", "b", "c", "d", "e") + `]}}`,
			reader: `{"type":"array","items":{"type":"record","name":"E","fields":[` + intFields("a", "b", "c", "d", "e") + `,` +
				`{"name":"x","type":"int","default":0},{"name":"y","type":"int","default":0},{"name":"z","type":"int","default":0}]}}`,
			data: append(append(EncodeIntToBytes(20), bytes.Repeat([]byte{0x02}, 5*20)...), 0x00),
			want: slices.Repeat([]any{map[string]any{"a": 1, "b": 1, "c": 1, "d": 1, "e": 1, "x": 0, "y": 0, "z": 0}}, 20),
		},
		{
			// Each of the four items fills b from its default, so twelve default elements count against ten.
			name:    "defaults of many items over the element limit",
			cfg:     Config{MaxSliceAllocSize: 10},
			writer:  `{"type":"array","items":{"type":"record","name":"W","fields":[]}}`,
			reader:  `{"type":"array","items":{"type":"record","name":"W","fields":[{"name":"b","type":{"type":"array","items":"int"},"default":[1,2,3]}]}}`,
			data:    append(EncodeIntToBytes(4), 0x00),
			wantErr: ErrMaxSliceAllocSize,
		},
		{
			// The 600 nulls of the default count once for each use, by the default itself, not again by the reader that decodes it.
			name:   "default of nulls counted once",
			cfg:    Config{MaxValuesWithoutInput: 700},
			writer: emptyWriter,
			reader: `{"type":"array","items":{"type":"record","name":"W","fields":[{"name":"d","type":{"type":"array","items":"null"},"default":[` +
				strings.TrimSuffix(strings.Repeat("null,", 600), ",") + `]}]}}`,
			data: append(EncodeIntToBytes(1), 0x00),
			want: []any{map[string]any{"d": slices.Repeat([]any{nil}, 600)}},
		},
		{
			// Writers that only send an id, read by a reader that added five nullable fields, decode far past the limit.
			name:   "evolved records of an id and five null defaults",
			writer: `{"type":"array","items":{"type":"record","name":"E","fields":[{"name":"id","type":"long"}]}}`,
			reader: `{"type":"array","items":{"type":"record","name":"E","fields":[{"name":"id","type":"long"},` + nullDefaults("p", "q", "r", "s", "t") + `]}}`,
			data:   append(append(EncodeIntToBytes(300_000), bytes.Repeat([]byte{0x02}, 300_000)...), 0x00),
			want:   slices.Repeat([]any{map[string]any{"id": int64(1), "p": nil, "q": nil, "r": nil, "s": nil, "t": nil}}, 300_000),
		},
		{
			// Java writes an array as one block, so the items are counted as they are read, not all at its start.
			name:   "evolved records of a name and eight null defaults in one block",
			writer: `{"type":"array","items":{"type":"record","name":"E","fields":[{"name":"name","type":"string"}]}}`,
			reader: `{"type":"array","items":{"type":"record","name":"E","fields":[{"name":"name","type":"string"},` +
				nullDefaults("p", "q", "r", "s", "t", "u", "v", "w") + `]}}`,
			data: append(append(EncodeIntToBytes(300_000), bytes.Repeat(append([]byte{40}, strings.Repeat("n", 20)...), 300_000)...), 0x00),
			want: slices.Repeat([]any{map[string]any{
				"name": strings.Repeat("n", 20), "p": nil, "q": nil, "r": nil, "s": nil, "t": nil, "u": nil, "v": nil, "w": nil,
			}}, 300_000),
		},
		{
			// Each item takes no input, and its default string of 1000 bytes shares the bytes of the encoded default.
			name:   "items that only build a long string default",
			cfg:    Config{MaxValuesWithoutInput: 1000},
			writer: emptyWriter,
			reader: `{"type":"array","items":{"type":"record","name":"W","fields":[{"name":"s","type":"string","default":"` + strings.Repeat("x", 1000) + `"}]}}`,
			data:   append(EncodeIntToBytes(200), 0x00),
			want:   slices.Repeat([]any{map[string]any{"s": strings.Repeat("x", 1000)}}, 200),
		},
		{
			// Each item takes no input and copies a default of 1000 bytes.
			name:    "items that only build a long bytes default",
			cfg:     Config{MaxValuesWithoutInput: 100_000},
			writer:  emptyWriter,
			reader:  `{"type":"array","items":{"type":"record","name":"W","fields":[{"name":"b","type":"bytes","default":"` + strings.Repeat("x", 1000) + `"}]}}`,
			data:    append(EncodeIntToBytes(200), 0x00),
			wantErr: ErrMaxValuesWithoutInput,
		},
		{
			// Each item takes no input and builds a default of 1001 values, so 2000 items build two million.
			name:    "items that only build a large default",
			writer:  emptyWriter,
			reader:  bigDefaultReader,
			data:    append(EncodeIntToBytes(2000), 0x00),
			wantErr: ErrMaxValuesWithoutInput,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			resolved, err := NewSchemaCompatibility().Resolve(MustParse(test.reader), MustParse(test.writer))
			require.NoError(t, err)

			var got any
			err = test.cfg.Freeze().Unmarshal(resolved, test.data, &got)

			if test.wantErr != nil {
				require.ErrorIs(t, err, test.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, test.want, got)
		})
	}
}

func TestDecoder_DefaultLeavesPooledReadersClean(t *testing.T) {
	defer ConfigTeardown()

	api := Config{MaxSliceAllocSize: 10}.Freeze()
	writer := MustParse(`{"type":"record","name":"R","fields":[]}`)
	reader := MustParse(`{"type":"record","name":"R","fields":[{"name":"b","type":{"type":"array","items":"int"},"default":[1,2,3]}]}`)
	resolved, err := NewSchemaCompatibility().Resolve(reader, writer)
	require.NoError(t, err)
	plain := MustParse(`{"type":"array","items":"int"}`)
	eightInts := append(append(EncodeIntToBytes(8), bytes.Repeat([]byte{0x02}, 8)...), 0x00)

	// A default borrows a pooled reader. A reader left with the value's limits would charge later values,
	// and one left sharing its bytes would return strings that change when the caller reuses its buffer.
	for range 3 {
		var withDefault any
		require.NoError(t, api.Unmarshal(resolved, nil, &withDefault))

		var ints []int
		require.NoError(t, api.Unmarshal(plain, eightInts, &ints))

		var s string
		data := []byte{0x02, 'a'}
		require.NoError(t, api.Unmarshal(MustParse(`"string"`), data, &s))
		data[1] = 'b'
		assert.Equal(t, "a", s)
	}
}

func TestDefaultCost(t *testing.T) {
	type name string
	tests := []struct {
		name string
		def  any
		typ  reflect2.Type
		want int
	}{
		{name: "number into a number field", def: 1.5, typ: reflect2.TypeOf(0), want: 0},
		{name: "string into a string field shares its bytes", def: "abc", typ: reflect2.TypeOf(""), want: 0},
		{name: "null into a pointer field", def: nil, typ: reflect2.TypeOf((*int)(nil)), want: 0},
		{name: "null decoded generically", def: nil, typ: reflect2.TypeOf((*any)(nil)).(reflect2.PtrType).Elem(), want: 1},
		{name: "string into a text unmarshaler copies its bytes", def: "abc", typ: reflect2.TypeOf(testEnumTextUnmarshaler(0)), want: 4},
		{name: "string into a named string type", def: "abc", typ: reflect2.TypeOf(name("")), want: 0},
		{name: "string decoded generically shares its bytes", def: "abc", typ: reflect2.TypeOf((*any)(nil)).(reflect2.PtrType).Elem(), want: 1},
		{name: "bytes are copied", def: []byte("abc"), typ: reflect2.TypeOf([]byte(nil)), want: 4},
		{name: "fixed values are copied", def: [3]byte{1, 2, 3}, typ: reflect2.TypeOf((*any)(nil)).(reflect2.PtrType).Elem(), want: 4},
		{name: "array into a slice", def: []any{"a", []byte("bc")}, typ: reflect2.TypeOf([]any(nil)), want: 6},
		{name: "map keys and strings copied into a map", def: map[string]any{"key": "bc"}, typ: reflect2.TypeOf(map[string]string(nil)), want: 7},
		{name: "map decoded generically shares keys and strings", def: map[string]any{"key": "bc", "other": nil}, typ: reflect2.TypeOf((*any)(nil)).(reflect2.PtrType).Elem(), want: 3},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.want, defaultCost(test.def, test.typ))
		})
	}
}

// textName copies the text it is given, as a text unmarshaler that keeps it must.
type textName string

func (n *textName) UnmarshalText(b []byte) error {
	*n = textName(b)
	return nil
}

func TestDecoder_DefaultsCountWhatTheTargetBuilds(t *testing.T) {
	defer ConfigTeardown()

	writer := MustParse(`{"type":"array","items":{"type":"record","name":"R","fields":[{"name":"ok","type":"boolean"}]}}`)
	reader := MustParse(`{"type":"array","items":{"type":"record","name":"R","fields":[{"name":"ok","type":"boolean"},` +
		`{"name":"s","type":"string","default":"` + strings.Repeat("x", 1000) + `"},{"name":"p","type":["null","int"],"default":null}]}}`)
	resolved, err := NewSchemaCompatibility().Resolve(reader, writer)
	require.NoError(t, err)
	api := Config{MaxValuesWithoutInput: 1000}.Freeze()
	data := append(append(EncodeIntToBytes(200), bytes.Repeat([]byte{0x01}, 200)...), 0x00)

	// A string field shares the default's bytes and a null builds nothing; a text unmarshaler copies all 1000 bytes.
	tests := []struct {
		name    string
		target  any
		wantErr error
	}{
		{name: "string field", target: &[]struct {
			OK bool   `avro:"ok"`
			S  string `avro:"s"`
			P  *int   `avro:"p"`
		}{}},
		{name: "text unmarshaler field", target: &[]struct {
			OK bool     `avro:"ok"`
			S  textName `avro:"s"`
		}{}, wantErr: ErrMaxValuesWithoutInput},
		{name: "field left out", target: &[]struct {
			OK bool `avro:"ok"`
		}{}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := api.Unmarshal(resolved, data, test.target)

			if test.wantErr != nil {
				require.ErrorIs(t, err, test.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestDecoder_DefaultStringsShareTheEncodedDefault(t *testing.T) {
	defer ConfigTeardown()

	writer := MustParse(`{"type":"array","items":{"type":"record","name":"R","fields":[]}}`)
	reader := MustParse(`{"type":"array","items":{"type":"record","name":"R","fields":[{"name":"s","type":"string","default":"abc"}]}}`)
	resolved, err := NewSchemaCompatibility().Resolve(reader, writer)
	require.NoError(t, err)
	data := append(EncodeIntToBytes(2), 0x00)

	// A string default counts as one value however long it is, which holds only while every use shares its bytes.
	var typed []struct {
		S string `avro:"s"`
	}
	require.NoError(t, Unmarshal(resolved, data, &typed))
	var generic []map[string]any
	require.NoError(t, Unmarshal(resolved, data, &generic))

	assert.Equal(t, "abc", typed[0].S)
	assert.Same(t, unsafe.StringData(typed[0].S), unsafe.StringData(typed[1].S))
	assert.Same(t, unsafe.StringData(typed[0].S), unsafe.StringData(generic[1]["s"].(string)))
}

func TestDecoder_DefaultBytesAreCopiedEachTime(t *testing.T) {
	defer ConfigTeardown()

	writer := MustParse(`{"type":"array","items":{"type":"record","name":"R","fields":[]}}`)
	reader := MustParse(`{"type":"array","items":{"type":"record","name":"R","fields":[{"name":"b","type":"bytes","default":"abc"}]}}`)
	resolved, err := NewSchemaCompatibility().Resolve(reader, writer)
	require.NoError(t, err)

	// Bytes can be changed by the caller, so each use of the default gets its own copy.
	var got []struct {
		B []byte `avro:"b"`
	}
	require.NoError(t, Unmarshal(resolved, append(EncodeIntToBytes(2), 0x00), &got))
	got[0].B[0] = 'z'

	assert.Equal(t, []byte("abc"), got[1].B)
}
