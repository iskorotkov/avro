package avro_test

import (
	"fmt"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/iskorotkov/avro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewSchemaCompatibility(t *testing.T) {
	sc := avro.NewSchemaCompatibility()

	assert.IsType(t, &avro.SchemaCompatibility{}, sc)
}

func TestSchemaCompatibility_Compatible(t *testing.T) {
	tests := []struct {
		name    string
		reader  string
		writer  string
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name:    "Primitive Matching",
			reader:  `"int"`,
			writer:  `"int"`,
			wantErr: assert.NoError,
		},
		{
			name:    "Int Promote Long",
			reader:  `"long"`,
			writer:  `"int"`,
			wantErr: assert.NoError,
		},
		{
			name:    "Int Promote Float",
			reader:  `"float"`,
			writer:  `"int"`,
			wantErr: assert.NoError,
		},
		{
			name:    "Int Promote Double",
			reader:  `"double"`,
			writer:  `"int"`,
			wantErr: assert.NoError,
		},
		{
			name:    "Long Promote Float",
			reader:  `"float"`,
			writer:  `"long"`,
			wantErr: assert.NoError,
		},
		{
			name:    "Long Promote Double",
			reader:  `"double"`,
			writer:  `"long"`,
			wantErr: assert.NoError,
		},
		{
			name:    "Float Promote Double",
			reader:  `"double"`,
			writer:  `"float"`,
			wantErr: assert.NoError,
		},
		{
			name:    "String Promote Bytes",
			reader:  `"bytes"`,
			writer:  `"string"`,
			wantErr: assert.NoError,
		},
		{
			name:    "Bytes Promote String",
			reader:  `"string"`,
			writer:  `"bytes"`,
			wantErr: assert.NoError,
		},
		{
			name:    "Union Match",
			reader:  `["int", "long", "string"]`,
			writer:  `["string", "int", "long"]`,
			wantErr: assert.NoError,
		},
		{
			name:    "Union Reader Missing Schema",
			reader:  `["int", "string"]`,
			writer:  `["string", "int", "long"]`,
			wantErr: assert.Error,
		},
		{
			name:    "Union Writer Missing Schema",
			reader:  `["int", "long", "string"]`,
			writer:  `["string", "int"]`,
			wantErr: assert.NoError,
		},
		{
			name:    "Union Writer Not Union",
			reader:  `["int", "long", "string"]`,
			writer:  `"int"`,
			wantErr: assert.NoError,
		},
		{
			name:    "Union Writer Not Union With Error",
			reader:  `["string"]`,
			writer:  `"int"`,
			wantErr: assert.Error,
		},
		{
			name:    "Union Reader Not Union",
			reader:  `"int"`,
			writer:  `["int"]`,
			wantErr: assert.NoError,
		},
		{
			name:    "Union Reader Not Union With Error",
			reader:  `"int"`,
			writer:  `["string", "int", "long"]`,
			wantErr: assert.Error,
		},
		{
			name:    "Array Match",
			reader:  `{"type":"array", "items": "int"}`,
			writer:  `{"type":"array", "items": "int"}`,
			wantErr: assert.NoError,
		},
		{
			name:    "Array Items Mismatch",
			reader:  `{"type":"array", "items": "int"}`,
			writer:  `{"type":"array", "items": "string"}`,
			wantErr: assert.Error,
		},
		{
			name:    "Map Match",
			reader:  `{"type":"map", "values": "int"}`,
			writer:  `{"type":"map", "values": "int"}`,
			wantErr: assert.NoError,
		},
		{
			name:    "Map Items Mismatch",
			reader:  `{"type":"map", "values": "int"}`,
			writer:  `{"type":"map", "values": "string"}`,
			wantErr: assert.Error,
		},
		{
			name:    "Fixed Match",
			reader:  `{"type":"fixed", "name":"test", "namespace": "org.hamba.avro", "size": 12}`,
			writer:  `{"type":"fixed", "name":"test", "namespace": "org.hamba.avro", "size": 12}`,
			wantErr: assert.NoError,
		},
		{
			name:    "Fixed Name Mismatch",
			reader:  `{"type":"fixed", "name":"test1", "namespace": "org.hamba.avro", "size": 12}`,
			writer:  `{"type":"fixed", "name":"test", "namespace": "org.hamba.avro", "size": 12}`,
			wantErr: assert.Error,
		},
		{
			name:    "Fixed Size Mismatch",
			reader:  `{"type":"fixed", "name":"test", "namespace": "org.hamba.avro", "size": 13}`,
			writer:  `{"type":"fixed", "name":"test", "namespace": "org.hamba.avro", "size": 12}`,
			wantErr: assert.Error,
		},
		{
			name:    "Enum Match",
			reader:  `{"type":"enum", "name":"test", "namespace": "org.hamba.avro", "symbols":["TEST1", "TEST2"]}`,
			writer:  `{"type":"enum", "name":"test", "namespace": "org.hamba.avro", "symbols":["TEST1", "TEST2"]}`,
			wantErr: assert.NoError,
		},
		{
			name:    "Enum Name Mismatch",
			reader:  `{"type":"enum", "name":"test1", "namespace": "org.hamba.avro", "symbols":["TEST1", "TEST2"]}`,
			writer:  `{"type":"enum", "name":"test", "namespace": "org.hamba.avro", "symbols":["TEST1", "TEST2"]}`,
			wantErr: assert.Error,
		},
		{
			name:    "Enum Reader Missing Symbol",
			reader:  `{"type":"enum", "name":"test", "namespace": "org.hamba.avro", "symbols":["TEST1"]}`,
			writer:  `{"type":"enum", "name":"test", "namespace": "org.hamba.avro", "symbols":["TEST1", "TEST2"]}`,
			wantErr: assert.Error,
		},
		{
			name:    "Enum Reader Missing Symbol With Default",
			reader:  `{"type":"enum", "name":"test", "namespace": "org.hamba.avro", "symbols":["TEST1"], "default": "TEST1"}`,
			writer:  `{"type":"enum", "name":"test", "namespace": "org.hamba.avro", "symbols":["TEST1", "TEST2"]}`,
			wantErr: assert.NoError,
		},
		{
			name:    "Enum Writer Missing Symbol",
			reader:  `{"type":"enum", "name":"test", "namespace": "org.hamba.avro", "symbols":["TEST1", "TEST2"]}`,
			writer:  `{"type":"enum", "name":"test", "namespace": "org.hamba.avro", "symbols":["TEST1"]}`,
			wantErr: assert.NoError,
		},
		{
			name:    "Record Match",
			reader:  `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": "int"}, {"name": "b", "type": "string"}]}`,
			writer:  `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "b", "type": "string"}, {"name": "a", "type": "int"}]}`,
			wantErr: assert.NoError,
		},
		{
			name:    "Record Name Mismatch",
			reader:  `{"type":"record", "name":"test1", "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": "int", "default": 1}, {"name": "b", "type": "string"}]}`,
			writer:  `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "b", "type": "string", "default": "b"}, {"name": "a", "type": "int"}]}`,
			wantErr: assert.Error,
		},
		{
			name:    "Record Schema Mismatch",
			reader:  `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": "string"}, {"name": "b", "type": "string"}]}`,
			writer:  `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "b", "type": "string"}, {"name": "a", "type": "int"}]}`,
			wantErr: assert.Error,
		},
		{
			name:    "Record Reader Field Missing",
			reader:  `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": "int"}]}`,
			writer:  `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "b", "type": "string"}, {"name": "a", "type": "int"}]}`,
			wantErr: assert.NoError,
		},
		{
			name:    "Record Writer Field Missing With Default",
			reader:  `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": "int"}, {"name": "b", "type": "string", "default": "test"}]}`,
			writer:  `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": "int"}]}`,
			wantErr: assert.NoError,
		},
		{
			name:    "Record Writer Field Missing Without Default",
			reader:  `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": "int"}, {"name": "b", "type": "string"}]}`,
			writer:  `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": "int"}]}`,
			wantErr: assert.Error,
		},
		{
			name:    "Ref Dereference",
			reader:  `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": {"type":"record", "name":"test1", "namespace": "org.hamba.avro", "fields":[{"name": "b", "type": "int"}]}}, {"name": "b", "type": "test1"}]}`,
			writer:  `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": {"type":"record", "name":"test1", "namespace": "org.hamba.avro", "fields":[{"name": "b", "type": "int"}]}}, {"name": "b", "type": "test"}]}`,
			wantErr: assert.Error,
		},
		{
			name:    "Breaks Recursion",
			reader:  `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": "test"}]}`,
			writer:  `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": "test"}]}`,
			wantErr: assert.NoError,
		},
		{
			name:    "Comparison with different namespaces",
			writer:  `{"type":"record", "name":"Obj", "namespace": "ns", "fields":[{"name": "a", "type": "int"}]}`,
			reader:  `{"type":"record", "name":"Obj", "fields":[{"name": "a", "type": "int"}]}`,
			wantErr: assert.NoError,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			r, err := avro.ParseWithCache(test.reader, "", &avro.SchemaCache{})
			require.NoError(t, err)
			w, err := avro.ParseWithCache(test.writer, "", &avro.SchemaCache{})
			require.NoError(t, err)
			sc := avro.NewSchemaCompatibility()

			err = sc.Compatible(r, w)

			test.wantErr(t, err)
		})
	}
}

func TestSchemaCompatibility_CompatibleUsesCacheWithNoError(t *testing.T) {
	reader := `"int"`
	writer := `"int"`

	r := avro.MustParse(reader)
	w := avro.MustParse(writer)
	sc := avro.NewSchemaCompatibility()

	_ = sc.Compatible(r, w)

	err := sc.Compatible(r, w)

	assert.NoError(t, err)
}

func TestSchemaCompatibility_CompatibleUsesCacheWithError(t *testing.T) {
	reader := `"int"`
	writer := `"string"`

	r := avro.MustParse(reader)
	w := avro.MustParse(writer)
	sc := avro.NewSchemaCompatibility()

	_ = sc.Compatible(r, w)

	err := sc.Compatible(r, w)

	assert.Error(t, err)
}

func TestSchemaCompatibility_CompatibleKeepsNoVerdictOfAFailedCheck(t *testing.T) {
	const list = `{"type":"record","name":"List","fields":[{"name":"next","type":["null","List"]}%s]}`
	missing := fmt.Sprintf(list, `,{"name":"v","type":"int"}`)
	complete := fmt.Sprintf(list, "")
	branches := `[
		{"type":"record","name":"A","aliases":["W"],"fields":[{"name":"in","type":{"type":"record","name":"In","fields":[{"name":"back","type":{"type":"array","items":"A"}}]}},{"name":"v","type":"int"}]},
		{"type":"record","name":"B","aliases":["W"],"fields":[{"name":"in","type":"In"}]}
	]`
	writer := `{"type":"record","name":"W","fields":[{"name":"in","type":{"type":"record","name":"In","fields":[{"name":"back","type":{"type":"array","items":"W"}}]}}]}`

	tests := []struct {
		name   string
		reader string
		writer string
		// inner returns the schema to check after the whole one.
		inner func(avro.Schema) avro.Schema
	}{
		{
			name:   "in a later check",
			reader: missing,
			writer: complete,
			inner:  func(s avro.Schema) avro.Schema { return s.(*avro.RecordSchema).Fields()[0].Type() },
		},
		{
			name:   "for the next branch of a union",
			reader: branches,
			writer: writer,
			inner:  func(s avro.Schema) avro.Schema { return s },
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			r, err := avro.ParseWithCache(test.reader, "", &avro.SchemaCache{})
			require.NoError(t, err)
			w, err := avro.ParseWithCache(test.writer, "", &avro.SchemaCache{})
			require.NoError(t, err)
			sc := avro.NewSchemaCompatibility()

			require.Error(t, sc.Compatible(r, w))
			assert.Error(t, sc.Compatible(test.inner(r), test.inner(w)))
		})
	}
}

func TestSchemaCompatibility_CompatibleTellsApartDefaultsAndAliases(t *testing.T) {
	const (
		record = `{"type":"record","name":"R","fields":[{"name":"a","type":"int"}%s]}`
		nested = `{"type":"record","name":"R","fields":[{"name":"a","type":%s}]}`
	)

	tests := []struct {
		name       string
		compatible string
		reader     string
		writer     string
	}{
		{
			name:       "field default",
			compatible: fmt.Sprintf(record, `,{"name":"b","type":"int","default":1}`),
			reader:     fmt.Sprintf(record, `,{"name":"b","type":"int"}`),
			writer:     fmt.Sprintf(record, ""),
		},
		{
			name:       "enum default",
			compatible: `{"type":"enum","name":"E","symbols":["A"],"default":"A"}`,
			reader:     `{"type":"enum","name":"E","symbols":["A"]}`,
			writer:     `{"type":"enum","name":"E","symbols":["A","B"]}`,
		},
		{
			name:       "record alias",
			compatible: `{"type":"record","name":"R","aliases":["W"],"fields":[]}`,
			reader:     `{"type":"record","name":"R","fields":[]}`,
			writer:     `{"type":"record","name":"W","fields":[]}`,
		},
		{
			name:       "nested fixed alias",
			compatible: fmt.Sprintf(nested, `{"type":"fixed","name":"F","aliases":["W"],"size":1}`),
			reader:     fmt.Sprintf(nested, `{"type":"fixed","name":"F","size":1}`),
			writer:     fmt.Sprintf(nested, `{"type":"fixed","name":"W","size":1}`),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			parse := func(schema string) avro.Schema {
				s, err := avro.ParseWithCache(schema, "", &avro.SchemaCache{})
				require.NoError(t, err)
				return s
			}
			w := parse(test.writer)
			sc := avro.NewSchemaCompatibility()

			require.NoError(t, sc.Compatible(parse(test.compatible), w))
			assert.Error(t, sc.Compatible(parse(test.reader), w))
		})
	}
}

func TestSchemaCompatibility_CompatibleConcurrently(t *testing.T) {
	const checkers, callers = 50, 8
	schemaOf := func(last string) avro.Schema {
		fields := make([]string, 300)
		for i := range fields {
			fields[i] = fmt.Sprintf(`{"name":"f%d","type":{"type":"fixed","name":"F%d","size":1}}`, i, i)
		}
		return avro.MustParse(`{"type":"record","name":"CompatibleConcurrently","fields":[` + strings.Join(fields, ",") + `,{"name":"last","type":"` + last + `"}]}`)
	}
	r, w := schemaOf("int"), schemaOf("string")

	for range checkers {
		sc := avro.NewSchemaCompatibility()
		start := make(chan struct{})
		var wg sync.WaitGroup
		for range callers {
			wg.Go(func() {
				<-start
				assert.Error(t, sc.Compatible(r, w))
			})
		}
		close(start)
		wg.Wait()
	}
}

func TestSchemaCompatibility_Resolve(t *testing.T) {
	tests := []struct {
		name   string
		reader string
		writer string
		value  any
		want   any
	}{
		{
			name:   "Int Promote Long",
			reader: `"long"`,
			writer: `"int"`,
			value:  10,
			want:   int64(10),
		},
		{
			name:   "Int Promote Long Time millis",
			reader: `{"type":"long","logicalType":"timestamp-millis"}`,
			writer: `"int"`,
			value:  5000,
			want:   time.UnixMilli(5000).UTC(),
		},
		{
			name:   "Int Promote Long Time micros",
			reader: `{"type":"long","logicalType":"timestamp-micros"}`,
			writer: `"int"`,
			value:  5000,
			want:   time.UnixMicro(5000).UTC(),
		},
		{
			name:   "Int Promote Long Time micros",
			reader: `{"type":"long","logicalType":"time-micros"}`,
			writer: `"int"`,
			value:  5000,
			want:   5000 * time.Microsecond,
		},
		{
			name:   "Int Promote Float",
			reader: `"float"`,
			writer: `"int"`,
			value:  10,
			want:   float32(10),
		},
		{
			name:   "Int Promote Double",
			reader: `"double"`,
			writer: `"int"`,
			value:  10,
			want:   float64(10),
		},
		{
			name:   "Long Promote Float",
			reader: `"float"`,
			writer: `"long"`,
			value:  int64(10),
			want:   float32(10),
		},
		{
			name:   "Long Promote Double",
			reader: `"double"`,
			writer: `"long"`,
			value:  int64(10),
			want:   float64(10),
		},
		{
			name:   "Float Promote Double",
			reader: `"double"`,
			writer: `"float"`,
			value:  float32(10.5),
			want:   float64(10.5),
		},
		{
			name:   "String Promote Bytes",
			reader: `"bytes"`,
			writer: `"string"`,
			value:  "foo",
			want:   []byte("foo"),
		},
		{
			// I'm not sure about this edge cases;
			// I took the reverse path and tried to find a Decimal that can be encoded to
			// a binary that is a valid UTF-8 sequence.
			name:   "String Promote Bytes With Logical Decimal",
			reader: `{"type":"bytes","logicalType":"decimal","precision":4,"scale":2}`,
			writer: `"string"`,
			value:  "d",
			want:   big.NewRat(1, 1),
		},
		{
			name:   "Bytes Promote String",
			reader: `"string"`,
			writer: `"bytes"`,
			value:  []byte("foo"),
			want:   "foo",
		},
		{
			name:   "Array With Items Promotion",
			reader: `{"type":"array", "items": "long"}`,
			writer: `{"type":"array", "items": "int"}`,
			value:  []any{int32(10), int32(15)},
			want:   []any{int64(10), int64(15)},
		},
		{
			name:   "Map With Items Promotion",
			reader: `{"type":"map", "values": "bytes"}`,
			writer: `{"type":"map", "values": "string"}`,
			value:  map[string]any{"foo": "bar"},
			want:   map[string]any{"foo": []byte("bar")},
		},
		{
			name: "Enum Reader Missing Symbols With Default",
			reader: `{
				"type": "enum",
				"name": "test.enum",
				"symbols": ["foo"],
				"default": "foo"
			}`,
			writer: `{
				"type": "enum",
				"name": "test.enum",
				"symbols": ["foo", "bar"]
			}`,
			value: "bar",
			want:  "foo",
		},
		{
			name: "Enum Writer Missing Symbols",
			reader: `{
				"type": "enum",
				"name": "test.enum",
				"symbols": ["foo", "bar"]
			}`,
			writer: `{
				"type": "enum",
				"name": "test.enum",
				"symbols": ["foo"]
			}`,
			value: "foo",
			want:  "foo",
		},
		{
			name: "Enum Writer Missing Symbols and Unused Reader Default",
			reader: `{
				"type": "enum",
				"name": "test.enum",
				"symbols": ["foo", "bar"],
				"default": "bar"
			}`,
			writer: `{
				"type": "enum",
				"name": "test.enum",
				"symbols": ["foo"]
			}`,
			value: "foo",
			want:  "foo",
		},
		{
			name: "Enum With Alias",
			reader: `{
				"type": "enum",
				"name": "test.enum2",
				"aliases": ["test.enum"],
				"symbols": ["foo", "bar"]
			}`,
			writer: `{
				"type": "enum",
				"name": "test.enum",
				"symbols": ["foo", "bar"]
			}`,
			value: "foo",
			want:  "foo",
		},
		{
			name: "Fixed With Alias",
			reader: `{
				"type": "fixed",
				"name": "test.fixed2",
				"aliases": ["test.fixed"],
				"size": 3
			}`,
			writer: `{
				"type": "fixed",
				"name": "test.fixed",
				"size": 3
			}`,
			value: [3]byte{'f', 'o', 'o'},
			want:  [3]byte{'f', 'o', 'o'},
		},
		{
			name:   "Union Match",
			reader: `["int", "long", "string"]`,
			writer: `["string", "int", "long"]`,
			value:  "foo",
			want:   "foo",
		},
		{
			name:   "Union Writer Missing Schema",
			reader: `["int", "long", "string"]`,
			writer: `["string", "int"]`,
			value:  "foo",
			want:   "foo",
		},
		{
			name:   "Union Writer Not Union",
			reader: `["int", "long", "string"]`,
			writer: `"int"`,
			value:  10,
			want:   10,
		},
		{
			name:   "Union Reader Not Union",
			reader: `"int"`,
			writer: `["int"]`,
			value:  10,
			want:   10,
		},
		{
			name:   "Record Reader With Alias",
			reader: `{"type":"record", "name":"test2", "aliases": ["test"], "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": "int"}]}`,
			writer: `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": "int"}]}`,
			value:  map[string]any{"a": 10},
			want:   map[string]any{"a": 10},
		},
		{
			name:   "Record Reader Field Missing",
			reader: `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": "int"}]}`,
			writer: `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "b", "type": "string"}, {"name": "a", "type": "int"}]}`,
			value:  map[string]any{"a": 10, "b": "foo"},
			want:   map[string]any{"a": 10},
		},
		{
			name:   "Record Writer Field Missing With Default",
			reader: `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": "int"}, {"name": "b", "type": "string", "default": "test"}]}`,
			writer: `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": "int"}]}`,
			value:  map[string]any{"a": 10},
			want:   map[string]any{"a": 10, "b": "test"},
		},
		{
			name:   "Record Reader Field With Alias",
			reader: `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "aa", "type": "int", "aliases": ["a"]}]}`,
			writer: `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": "int"}]}`,
			value:  map[string]any{"a": 10},
			want:   map[string]any{"aa": 10},
		},
		{
			name:   "Record Reader Field With Alias And Promotion",
			reader: `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "aa", "type": "double", "aliases": ["a"]}]}`,
			writer: `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": "int"}]}`,
			value:  map[string]any{"a": 10},
			want:   map[string]any{"aa": float64(10)},
		},
		{
			name:   "Record Writer Field Missing With Bytes Default",
			reader: `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": "int"}, {"name": "b", "type": "bytes", "default":"\u0066\u006f\u006f"}]}`,
			writer: `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": "int"}]}`,
			value:  map[string]any{"a": 10},
			want:   map[string]any{"a": 10, "b": []byte("foo")},
		},
		{
			name:   "Record Writer Field Missing With Bytes Default",
			reader: `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": "int"}, {"name": "b", "type": "bytes", "default":"\u0066\u006f\u006f"}]}`,
			writer: `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": "int"}]}`,
			value:  map[string]any{"a": 10},
			want:   map[string]any{"a": 10, "b": []byte("foo")},
		},
		{
			name: "Record Writer Field Missing With Record Default",
			reader: `{
						"type":"record", "name":"test", "namespace": "org.hamba.avro",
						"fields":[
							{"name": "a", "type": "int"},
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
								"default":{"a":"foo", "b": "bar"}
							}
						]
					}`,
			writer: `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": "int"}]}`,
			value:  map[string]any{"a": 10},
			want:   map[string]any{"a": 10, "b": map[string]any{"a": "foo", "b": "bar"}},
		},
		{
			// assert that we are not mistakenly using the wrong cached decoder.
			// decoder cache must be aware of fields defaults.
			name: "Record Writer Field Missing With Record Default 2",
			reader: `{
						"type":"record",
						"name":"test",
						"namespace": "org.hamba.avro",
						"fields":[
							{"name": "a", "type": "int"},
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
								"default":{"a":"foo 2", "b": "bar 2"}
							}
						]
					}`,
			writer: `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": "int"}]}`,
			value:  map[string]any{"a": 10},
			want:   map[string]any{"a": 10, "b": map[string]any{"a": "foo 2", "b": "bar 2"}},
		},
		{
			name: "Record Writer Field Missing With Map Default",
			reader: `{
						"type":"record", "name":"test", "namespace": "org.hamba.avro",
						"fields":[
							{"name": "a", "type": "int"},
							{
								"name": "b",
								"type": {
									"type": "map", "values": "string"
								},
								"default":{"foo":"bar"}
							}
						]
					}`,
			writer: `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": "int"}]}`,
			value:  map[string]any{"a": 10},
			want:   map[string]any{"a": 10, "b": map[string]any{"foo": "bar"}},
		},
		{
			name: "Record Writer Field Missing With Array Default",
			reader: `{
						"type":"record", "name":"test", "namespace": "org.hamba.avro",
						"fields":[
							{"name": "a", "type": "int"},
							{
								"name": "b",
								"type": {
									"type": "array", "items": "int"
								},
								"default":[1, 2, 3, 4]
							}
						]
					}`,
			writer: `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": "int"}]}`,
			value:  map[string]any{"a": 10},
			want:   map[string]any{"a": 10, "b": []any{1, 2, 3, 4}},
		},
		{
			name: "Record Writer Field Missing With Union Null Default",
			reader: `{
						"type":"record", "name":"test", "namespace": "org.hamba.avro",
						"fields":[
							{"name": "a", "type": "int"},
							{
								"name": "b",
								"type":["null", "long"],
								"default": null
							}
						]
					}`,
			writer: `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": "int"}]}`,
			value:  map[string]any{"a": 10},
			want:   map[string]any{"a": 10, "b": nil},
		},
		{
			name: "Record Writer Field Missing With Union Non-null Default",
			reader: `{
						"type":"record", "name":"test", "namespace": "org.hamba.avro",
						"fields":[
							{"name": "a", "type": "int"},
							{
								"name": "b",
								"type":["string", "long"],
								"default": "bar"
							}
						]
					}`,
			writer: `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": "int"}]}`,
			value:  map[string]any{"a": 10},
			want:   map[string]any{"a": 10, "b": "bar"},
		},
		{
			name: "Record Writer Field Missing With Fixed Duration Default",
			reader: `{
						"type":"record", "name":"test", "namespace": "org.hamba.avro",
						"fields":[
							{"name": "a", "type": "int"},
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
					}`,
			writer: `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": "int"}]}`,
			value:  map[string]any{"a": 10},
			want: map[string]any{
				"a": 10,
				"b": avro.LogicalDuration{
					Months:       uint32(12),
					Days:         uint32(34),
					Milliseconds: uint32(567890),
				},
			},
		},
		{
			name: "Record Writer Field Missing With Fixed Logical Decimal Default",
			reader: `{
						"type":"record", "name":"test", "namespace": "org.hamba.avro",
						"fields":[
							{"name": "a", "type": "int"},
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
					}`,
			writer: `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": "int"}]}`,
			value:  map[string]any{"a": 10},
			want: map[string]any{
				"a": 10,
				"b": big.NewRat(1734, 5),
			},
		},
		{
			name: "Record Writer Field Missing With Enum Duration Default",
			reader: `{
						"type":"record", "name":"test", "namespace": "org.hamba.avro",
						"fields":[
							{"name": "a", "type": "int"},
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
					}`,
			writer: `{"type":"record", "name":"test", "namespace": "org.hamba.avro", "fields":[{"name": "a", "type": "int"}]}`,
			value:  map[string]any{"a": 10},
			want: map[string]any{
				"a": 10,
				"b": "bar",
			},
		},
		{
			name: "Record Writer Field Missing With Ref Default",
			reader: `{
				"type": "record",
				"name": "parent",
				"namespace": "org.hamba.avro",
				"fields": [
					{
						"name": "a",
						"type": {
							"type": "record",
							"name": "embed",
							"namespace": "org.hamba.avro",
							"fields": [{
								"name": "a",
								"type": "long"
							}]
						}
					},
					{
						"name": "b",
						"type": "embed",
						"default": {"a": 20}
					}
				]
			}`,
			writer: `{
				"type": "record",
				"name": "parent",
				"namespace": "org.hamba.avro",
				"fields": [
					{
						"name": "a",
						"type": {
							"type": "record",
							"name": "embed",
							"namespace": "org.hamba.avro",
							"fields": [{
								"name": "a",
								"type": "long"
							}]
						}
					}
				]
			}`,
			value: map[string]any{"a": map[string]any{"a": int64(10)}},
			want: map[string]any{
				"a": map[string]any{"a": int64(10)},
				"b": map[string]any{"a": int64(20)},
			},
		},
		{
			name: "Record Writer Field Missing With Long timestamp-millis Default",
			reader: `{
						"type":"record", "name":"test", "namespace": "org.hamba.avro",
						"fields":[
							{"name": "a", "type": "string"},
							{
								"name": "b",
								"type": {
									"type": "long",
									"logicalType": "timestamp-millis"
								},
								"default": ` + strconv.FormatInt(1725616800000, 10) + `
							}
						]
					}`,
			writer: `{
						"type":"record", "name":"test", "namespace": "org.hamba.avro",
						"fields":[
							{"name": "a", "type": "string"}
						]
					}`,
			value: map[string]any{"a": "foo"},
			want: map[string]any{
				"a": "foo",
				"b": time.UnixMilli(1725616800000).UTC(), // 2024-09-06 10:00:00
			},
		},
		{
			name: "Record Writer Field Missing With Long timestamp-micros Default",
			reader: `{
						"type":"record", "name":"test", "namespace": "org.hamba.avro",
						"fields":[
							{"name": "a", "type": "string"},
							{
								"name": "b",
								"type": {
									"type": "long",
									"logicalType": "timestamp-micros"
								},
								"default": ` + strconv.FormatInt(1725616800000000, 10) + `
							}
						]
					}`,
			writer: `{
						"type":"record", "name":"test", "namespace": "org.hamba.avro",
						"fields":[
							{"name": "a", "type": "string"}
						]
					}`,
			value: map[string]any{"a": "foo"},
			want: map[string]any{
				"a": "foo",
				"b": time.UnixMicro(1725616800000000).UTC(), // 2024-09-06 10:00:00
			},
		},
		{
			name:   "Recursive Record Same Schema",
			reader: `{"type":"record","name":"n.List","fields":[{"name":"v","type":"int"},{"name":"next","type":["null","List"]}]}`,
			writer: `{"type":"record","name":"n.List","fields":[{"name":"v","type":"int"},{"name":"next","type":["null","List"]}]}`,
			value:  map[string]any{"v": 1, "next": map[string]any{"n.List": map[string]any{"v": 2, "next": nil}}},
			want:   map[string]any{"v": 1, "next": map[string]any{"n.List": map[string]any{"v": 2, "next": nil}}},
		},
		{
			name: "Recursive Record Through Array With Alias, Default And Dropped Field",
			reader: `{"type":"record","name":"n.Node","aliases":["n.Tree"],"fields":[
				{"name":"id","aliases":["v"],"type":"long"},
				{"name":"label","type":"string","default":"none"},
				{"name":"kids","type":{"type":"array","items":"Node"}}
			]}`,
			writer: `{"type":"record","name":"n.Tree","fields":[
				{"name":"v","type":"int"},
				{"name":"kids","type":{"type":"array","items":"Tree"}},
				{"name":"old","type":"string"}
			]}`,
			value: map[string]any{"v": 1, "old": "x", "kids": []any{map[string]any{"v": 2, "old": "y", "kids": []any{}}}},
			want: map[string]any{"id": int64(1), "label": "none", "kids": []any{
				map[string]any{"id": int64(2), "label": "none", "kids": []any{}},
			}},
		},
		{
			name:   "Recursive Record Through Map",
			reader: `{"type":"record","name":"n.Dir","fields":[{"name":"size","type":"long"},{"name":"dirs","type":{"type":"map","values":"Dir"}}]}`,
			writer: `{"type":"record","name":"n.Dir","fields":[{"name":"dirs","type":{"type":"map","values":"Dir"}},{"name":"size","type":"int"}]}`,
			value:  map[string]any{"size": 3, "dirs": map[string]any{"a": map[string]any{"size": 1, "dirs": map[string]any{}}}},
			want:   map[string]any{"size": int64(3), "dirs": map[string]any{"a": map[string]any{"size": int64(1), "dirs": map[string]any{}}}},
		},
		{
			name: "Mutually Recursive Records",
			reader: `{"type":"record","name":"n.A","fields":[{"name":"b","type":["null",
				{"type":"record","name":"B","fields":[{"name":"n","type":"long"},{"name":"a","type":["null","A"]}]}
			]}]}`,
			writer: `{"type":"record","name":"n.A","fields":[{"name":"b","type":["null",
				{"type":"record","name":"B","fields":[{"name":"n","type":"int"},{"name":"a","type":["null","A"]}]}
			]}]}`,
			value: map[string]any{"b": map[string]any{"n.B": map[string]any{"n": 1, "a": map[string]any{"n.A": map[string]any{
				"b": map[string]any{"n.B": map[string]any{"n": 2, "a": nil}},
			}}}}},
			want: map[string]any{"b": map[string]any{"n.B": map[string]any{"n": int64(1), "a": map[string]any{"n.A": map[string]any{
				"b": map[string]any{"n.B": map[string]any{"n": int64(2), "a": nil}},
			}}}}},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			r, err := avro.ParseWithCache(test.reader, "", &avro.SchemaCache{})
			require.NoError(t, err)
			w, err := avro.ParseWithCache(test.writer, "", &avro.SchemaCache{})
			require.NoError(t, err)
			sc := avro.NewSchemaCompatibility()

			b, err := avro.Marshal(w, test.value)
			assert.NoError(t, err)

			sch, err := sc.Resolve(r, w)
			assert.NoError(t, err)

			var result any
			err = avro.Unmarshal(sch, b, &result)
			assert.NoError(t, err)

			assert.Equal(t, test.want, result)
		})
	}
}

func TestSchemaCompatibility_ResolveSharedRecordsOnce(t *testing.T) {
	const levels = 40
	schemaOf := func(leaf string) avro.Schema {
		schema := leaf
		for i := range levels {
			schema = fmt.Sprintf(`{"type":"record","name":"L%d","fields":[{"name":"a","type":%s},{"name":"b","type":["null","L%d"]}]}`, i+1, schema, i)
		}
		parsed, err := avro.ParseWithCache(schema, "", &avro.SchemaCache{})
		require.NoError(t, err)
		return parsed
	}
	reader := schemaOf(`{"type":"record","name":"L0","fields":[{"name":"n","type":"long"}]}`)
	writer := schemaOf(`{"type":"record","name":"L0","fields":[{"name":"n","type":"int"}]}`)

	got, err := avro.NewSchemaCompatibility().Resolve(reader, writer)

	require.NoError(t, err)
	assert.Equal(t, levels, strings.Count(got.String(), `"null"`))
}

func TestSchemaCompatibility_ResolveKeepsIdentityOfUnchangedRecords(t *testing.T) {
	schema := avro.MustParse(`{"type":"record","name":"Unchanged","fields":[{"name":"v","type":"int"}]}`)

	got, err := avro.NewSchemaCompatibility().Resolve(schema, schema)

	require.NoError(t, err)
	assert.Equal(t, schema.CacheFingerprint(), got.CacheFingerprint())
}

func TestSchemaCompatibility_ResolveRecursiveErrors(t *testing.T) {
	tests := []struct {
		name    string
		reader  string
		writer  string
		wantErr string
	}{
		{
			name:    "incompatible field after the recursion",
			reader:  `{"type":"record","name":"List","fields":[{"name":"next","type":["null","List"]},{"name":"in","type":{"type":"record","name":"In","fields":[{"name":"v","type":"int"}]}}]}`,
			writer:  `{"type":"record","name":"List","fields":[{"name":"next","type":["null","List"]},{"name":"in","type":{"type":"record","name":"In","fields":[{"name":"v","type":"string"}]}}]}`,
			wantErr: "reader schema int not compatible with writer schema string",
		},
		{
			name: "record that refers to a union branch that does not resolve",
			reader: `[
				{"type":"record","name":"A","aliases":["W"],"fields":[
					{"name":"s","type":{"type":"record","name":"S","fields":[{"name":"back","type":["null","A"]}]}},
					{"name":"n","type":"long"}
				]},
				{"type":"record","name":"B","aliases":["W"],"fields":[{"name":"s","type":"S"},{"name":"n","type":["int","long"]}]}
			]`,
			writer: `{"type":"record","name":"W","fields":[
				{"name":"s","type":{"type":"record","name":"S","fields":[{"name":"back","type":["null","W"]}]}},
				{"name":"n","type":["int","long"]}
			]}`,
			wantErr: "reader union lacking writer schema record",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			r, err := avro.ParseWithCache(test.reader, "", &avro.SchemaCache{})
			require.NoError(t, err)
			w, err := avro.ParseWithCache(test.writer, "", &avro.SchemaCache{})
			require.NoError(t, err)

			_, err = avro.NewSchemaCompatibility().Resolve(r, w)

			assert.ErrorContains(t, err, test.wantErr)
		})
	}
}

func TestSchemaCompatibility_ResolveRecursiveConcurrently(t *testing.T) {
	type list struct {
		V    int64  `avro:"v"`
		Tag  string `avro:"tag"`
		Next *list  `avro:"next"`
	}
	r := avro.MustParse(`{"type":"record","name":"ConcurrentList","fields":[{"name":"v","type":"long"},{"name":"tag","type":"string","default":"new"},{"name":"next","type":["null","ConcurrentList"]}]}`)
	w := avro.MustParse(`{"type":"record","name":"ConcurrentList","fields":[{"name":"v","type":"int"},{"name":"next","type":["null","ConcurrentList"]}]}`)
	sc := avro.NewSchemaCompatibility()

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			sch, err := sc.Resolve(r, w)
			if !assert.NoError(t, err) {
				return
			}
			var got list
			assert.NoError(t, avro.Unmarshal(sch, []byte{0x02, 0x02, 0x04, 0x00}, &got))
			assert.Equal(t, list{V: 1, Tag: "new", Next: &list{V: 2, Tag: "new"}}, got)
		})
	}
	wg.Wait()
}

func TestSchemaCompatibility_ResolveWithRefs(t *testing.T) {
	sch1 := avro.MustParse(`{
		"type": "record",
		"name": "test",
		"fields" : [
			{"name": "a", "type": "string"}
		]
	}`)
	sch2 := avro.MustParse(`{
		"type": "record",
		"name": "test",
		"fields" : [
			{"name": "a", "type": "bytes"}
		]
	}`)

	r := avro.NewRefSchema(sch1.(*avro.RecordSchema))
	w := avro.NewRefSchema(sch2.(*avro.RecordSchema))

	sc := avro.NewSchemaCompatibility()

	value := map[string]any{"a": []byte("foo")}
	b, err := avro.Marshal(w, value)
	assert.NoError(t, err)

	sch, err := sc.Resolve(r, w)
	assert.NoError(t, err)

	var result any
	err = avro.Unmarshal(sch, b, &result)
	assert.NoError(t, err)

	want := map[string]any{"a": "foo"}
	assert.Equal(t, want, result)
}

func TestSchemaCompatibility_ResolveWithComplexUnion(t *testing.T) {
	r := avro.MustParse(`[
				{
					"type":"record",
					"name":"testA",
					"aliases": ["test1"],
					"namespace": "org.hamba.avro",
					"fields":[{"name": "a", "type": "long"}]
				},
				{
					"type":"record",
					"name":"testB",
					"aliases": ["test2"],
					"namespace": "org.hamba.avro",
					"fields":[{"name": "b", "type": "bytes"}]
				}
			]`)

	w := avro.MustParse(`{
				"type":"record",
				"name":"test2",
				"namespace": "org.hamba.avro",
				"fields":[{"name": "b", "type": "string"}]
			}`)

	value := map[string]any{"b": "foo"}
	b, err := avro.Marshal(w, value)
	assert.NoError(t, err)

	sc := avro.NewSchemaCompatibility()
	sch, err := sc.Resolve(r, w)
	assert.NoError(t, err)

	var result any
	err = avro.Unmarshal(sch, b, &result)
	assert.NoError(t, err)

	want := map[string]any{"b": []byte("foo")}
	assert.Equal(t, want, result)
}

func TestSchemaCompatibility_ResolveWithFieldMissingInWriterAndReaderStruct(t *testing.T) {
	w := avro.MustParse(`{
				"type":"record", "name":"test", "namespace": "org.hamba.avro",
				"fields":[
					{"name": "a", "type": "string"}
				]
			}`)

	r := avro.MustParse(`{
				"type":"record", "name":"test", "namespace": "org.hamba.avro",
				"fields":[
					{"name": "a", "type": "string"},
					{"name": "b", "type": "int", "default": 10},
					{"name": "c", "type": "string", "default": "foo"}
				]
			}`)

	type TestW struct {
		A string `avro:"a"`
	}
	value := TestW{A: "abc"}

	b, err := avro.Marshal(w, value)
	assert.NoError(t, err)

	schema, err := avro.NewSchemaCompatibility().Resolve(r, w)
	assert.NoError(t, err)

	type TestR struct {
		A string `avro:"a"`
		C string `avro:"c"`
	}
	want := TestR{A: "abc", C: "foo"}

	var result TestR
	err = avro.Unmarshal(schema, b, &result)
	assert.NoError(t, err)

	assert.Equal(t, want, result)
}

func TestSchemaCompatibility_ResolveWithEnums(t *testing.T) {
	reader := avro.MustParse(`{"type": "enum", "name": "Enum", "symbols": ["A", "B", "C", "D"]}`)
	writer := avro.MustParse(`{"type": "enum", "name": "Enum", "symbols": ["B", "C", "D"]}`)

	data, err := avro.Marshal(writer, "D")
	assert.NoError(t, err)

	sc := avro.NewSchemaCompatibility()
	rs, err := sc.Resolve(reader, writer)
	assert.NoError(t, err)

	var got string
	err = avro.Unmarshal(rs, data, &got)
	assert.NoError(t, err)

	assert.Equal(t, "D", got)
}

func TestSchemaCompatibility_ResolveFillsDefaultsAsTheFieldAllows(t *testing.T) {
	defer ConfigTeardown()

	const field = `{"name":"a","type":"boolean"}`
	schema := resolve(t,
		arrayOf(`{"type":"record","name":"R","fields":[`+field+`,
			{"name":"null","type":["null","string"],"default":null},
			{"name":"text","type":["string","null"],"default":"unknown"},
			{"name":"time","type":"string","default":""},
			{"name":"address","type":{"type":"record","name":"A","fields":[{"name":"city","type":"string","default":"unknown city"}]},"default":{}}]}`),
		arrayOf(`{"type":"record","name":"R","fields":[`+field+`]}`))
	type address struct {
		City string `avro:"city"`
	}
	type record struct {
		A       bool      `avro:"a"`
		Null    string    `avro:"null"`
		Text    *string   `avro:"text"`
		Time    time.Time `avro:"time"`
		Address address   `avro:"address"`
	}

	var got []record
	require.NoError(t, avro.Config{MaxValuesWithoutInput: 300}.Freeze().Unmarshal(schema, block(200, 0x00), &got))

	require.Len(t, got, 200)
	assert.Equal(t, record{Text: new("unknown"), Address: address{City: "unknown city"}}, got[199])
}

func TestSchemaCompatibility_ResolvedSchemasKeepTheirOwnDecoders(t *testing.T) {
	defer ConfigTeardown()

	type record struct {
		A int `avro:"a"`
		X int `avro:"x"`
	}
	schemaOf := func(fields string) string {
		return arrayOf(`{"type":"record","name":"R","fields":[{"name":"a","type":"int"}` + fields + `]}`)
	}
	tests := []struct {
		name   string
		fields string
		want   record
	}{
		{name: "without x", want: record{A: 1}},
		{name: "with x", fields: `,{"name":"x","type":"int"}`, want: record{A: 1, X: 2}},
		{name: "x under another name", fields: `,{"name":"y","type":"int","aliases":["x"]}`, want: record{A: 1, X: 2}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema := resolve(t, schemaOf(test.fields), schemaOf(`,{"name":"x","type":"int"}`))

			var got []record
			require.NoError(t, avro.Unmarshal(schema, block(1, 0x02, 0x04), &got))

			assert.Equal(t, []record{test.want}, got)
		})
	}
}

func TestSchemaCompatibility_DefaultsCountTowardTheLimits(t *testing.T) {
	defer ConfigTeardown()

	const collections = `{"name":"b","type":{"type":"array","items":"int"},"default":[1,2,3]},{"name":"m","type":{"type":"map","values":"int"},"default":{"x":1,"y":2}}`
	filled := map[string]any{"b": []any{1, 2, 3}, "m": map[string]any{"x": 1, "y": 2}}
	repeated := func(n int, item, typ string) string {
		return `{"name":"d","type":` + arrayOf(typ) + `,"default":[` + strings.TrimSuffix(strings.Repeat(item+",", n), ",") + `]}`
	}
	text := strings.Repeat("x", 1000)

	tests := []struct {
		name     string
		cfg      avro.Config
		fields   string
		defaults string
		data     []byte
		want     any
		wantErr  error
	}{
		{name: "items at the total limit", cfg: avro.Config{MaxTotalItems: 12}, defaults: collections, data: block(2), want: []any{filled, filled}},
		{name: "items over the total limit", cfg: avro.Config{MaxTotalItems: 11}, defaults: collections, data: block(2), wantErr: avro.ErrMaxTotalItems},
		{name: "longer than the limits of an array and a map", cfg: avro.Config{MaxSliceAllocSize: 1, MaxMapAllocSize: 1}, defaults: collections, data: block(1), want: []any{filled}},
		{name: "nulls count once", cfg: avro.Config{MaxValuesWithoutInput: 700}, defaults: repeated(600, "null", `"null"`), data: block(1), want: []any{map[string]any{"d": slices.Repeat([]any{nil}, 600)}}},
		{
			name:     "small defaults behind the bytes of their item",
			cfg:      avro.Config{MaxValuesWithoutInput: 10},
			fields:   `{"name":"a","type":"int"}`,
			defaults: `{"name":"x","type":"int","default":0},{"name":"y","type":"int","default":0},{"name":"z","type":"int","default":0}`,
			data:     block(20, 0x02),
			want:     slices.Repeat([]any{map[string]any{"a": 1, "x": 0, "y": 0, "z": 0}}, 20),
		},
		{
			name:     "null defaults that the bytes of a block pay for",
			cfg:      avro.Config{MaxValuesWithoutInput: 1000},
			fields:   `{"name":"a","type":"string"}`,
			defaults: numbered(8, `{"name":"n%d","type":["null","int"],"default":null}`),
			data:     block(1000, 0x04, 'a', 'b'),
			want:     slices.Repeat([]any{map[string]any{"a": "ab", "n0": nil, "n1": nil, "n2": nil, "n3": nil, "n4": nil, "n5": nil, "n6": nil, "n7": nil}}, 1000),
		},
		{name: "long string shares its bytes", cfg: avro.Config{MaxValuesWithoutInput: 4000}, defaults: `{"name":"s","type":"string","default":"` + text + `"}`, data: block(100), want: slices.Repeat([]any{map[string]any{"s": text}}, 100)},
		{name: "long bytes are copied", cfg: avro.Config{MaxValuesWithoutInput: 50_000}, defaults: `{"name":"s","type":"bytes","default":"` + text + `"}`, data: block(100), wantErr: avro.ErrMaxValuesWithoutInput},
		{name: "many values", cfg: avro.Config{MaxValuesWithoutInput: 50_000}, defaults: repeated(1000, "1", `"long"`), data: block(100), wantErr: avro.ErrMaxValuesWithoutInput},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schemaOf := func(fields string) string {
				return arrayOf(`{"type":"record","name":"R","fields":[` + strings.Trim(fields, ",") + `]}`)
			}
			schema := resolve(t, schemaOf(test.fields+","+test.defaults), schemaOf(test.fields))

			var got any
			err := test.cfg.Freeze().Unmarshal(schema, test.data, &got)

			require.ErrorIs(t, err, test.wantErr)
			assert.Equal(t, test.want, got)
		})
	}
}

func TestSchemaCompatibility_DefaultsCountWhatTheTargetBuilds(t *testing.T) {
	defer ConfigTeardown()

	type name string
	tests := []struct {
		name string
		typ  string
		def  string
		newV func() any
		want int
	}{
		{name: "number", typ: `"int"`, def: `1`, newV: newOf[row[int]], want: 0},
		{name: "null into a pointer", typ: `["null","int"]`, def: `null`, newV: newOf[row[*int]], want: 0},
		{name: "null into an interface", typ: `["null","int"]`, def: `null`, newV: newOf[row[any]], want: 1},
		{name: "string", typ: `"string"`, def: `"abc"`, newV: newOf[row[string]], want: 0},
		{name: "string into a named type", typ: `"string"`, def: `"abc"`, newV: newOf[row[name]], want: 0},
		{name: "string into an interface", typ: `"string"`, def: `"abc"`, newV: newOf[row[any]], want: 1},
		{name: "text unmarshaler", typ: `"string"`, def: `"abc"`, newV: newOf[row[textCopy]], want: 1},
		{name: "bytes", typ: `"bytes"`, def: `"abc"`, newV: newOf[row[[]byte]], want: 4},
		{name: "fixed", typ: `{"type":"fixed","name":"F","size":3}`, def: `"abc"`, newV: newOf[row[any]], want: 4},
		{name: "array", typ: arrayOf(`"bytes"`), def: `["a","bc"]`, newV: newOf[row[[][]byte]], want: 6},
		{name: "map", typ: mapOf(`"string"`), def: `{"a":"b"}`, newV: newOf[row[map[string]string]], want: 2},
		{name: "map into an interface", typ: mapOf(`"string"`), def: `{"a":"b","c":"d"}`, newV: newOf[row[any]], want: 3},
		{name: "field left out", typ: `"bytes"`, def: `"abc"`, newV: newOf[struct{}], want: 0},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema := resolve(t, `{"type":"record","name":"R","fields":[{"name":"f","type":`+test.typ+`,"default":`+test.def+`}]}`, `{"type":"record","name":"R","fields":[]}`)
			withLimit := func(limit int) error {
				return avro.Config{MaxValuesWithoutInput: limit}.Freeze().Unmarshal(schema, nil, test.newV())
			}

			require.NoError(t, withLimit(1+test.want))
			if test.want > 0 {
				assert.ErrorIs(t, withLimit(test.want), avro.ErrMaxValuesWithoutInput)
			}
		})
	}
}

func TestSchemaCompatibility_DefaultsCountTheirMemory(t *testing.T) {
	defer ConfigTeardown()

	tests := []struct {
		name string
		typ  string
		def  string
		v    any
	}{
		{name: "large record", typ: `{"type":"record","name":"L","fields":[{"name":"ok","type":"boolean","default":true}]}`, def: `{}`, v: new([]row[*largeRecord])},
		{name: "copied text", typ: `"string"`, def: `"` + strings.Repeat("x", 10_000) + `"`, v: new([]row[textCopy])},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema := resolve(t,
				arrayOf(`{"type":"record","name":"R","fields":[{"name":"id","type":"int"},{"name":"f","type":`+test.typ+`,"default":`+test.def+`}]}`),
				arrayOf(`{"type":"record","name":"R","fields":[{"name":"id","type":"int"}]}`))

			allocated := allocatedBytes(func() {
				err := avro.Config{MaxValuesWithoutInput: 10_000}.Freeze().Unmarshal(schema, block(10_000, 0x00), test.v)
				assert.ErrorIs(t, err, avro.ErrMaxValuesWithoutInput)
			})

			assert.Less(t, allocated, uint64(100<<20))
		})
	}
}

func TestSchemaCompatibility_DefaultStringsShareTheirBytes(t *testing.T) {
	defer ConfigTeardown()

	schema := resolve(t, arrayOf(`{"type":"record","name":"R","fields":[{"name":"f","type":"string","default":"abc"}]}`), arrayOf(`{"type":"record","name":"R","fields":[]}`))
	var typed []row[string]
	require.NoError(t, avro.Unmarshal(schema, block(2), &typed))
	var generic []map[string]any
	require.NoError(t, avro.Unmarshal(schema, block(2), &generic))

	assert.Equal(t, "abc", typed[0].F)
	assert.Same(t, unsafe.StringData(typed[0].F), unsafe.StringData(typed[1].F))
	assert.Same(t, unsafe.StringData(typed[0].F), unsafe.StringData(generic[1]["f"].(string)))
}

func TestSchemaCompatibility_DefaultsLeavePooledReadersClean(t *testing.T) {
	defer ConfigTeardown()

	api := avro.Config{MaxSliceAllocSize: 10}.Freeze()
	schema := resolve(t, `{"type":"record","name":"R","fields":[{"name":"b","type":{"type":"array","items":"int"},"default":[1,2,3]}]}`, `{"type":"record","name":"R","fields":[]}`)

	for range 3 {
		require.NoError(t, api.Unmarshal(schema, nil, new(any)))
		require.NoError(t, api.Unmarshal(avro.MustParse(arrayOf(`"int"`)), block(8, 0x02), new([]int)))

		var s string
		data := []byte{0x02, 'a'}
		require.NoError(t, api.Unmarshal(avro.MustParse(`"string"`), data, &s))
		data[1] = 'b'
		assert.Equal(t, "a", s)
	}
}

// textCopy copies the text it is given.
type textCopy string

func (c *textCopy) UnmarshalText(b []byte) error {
	*c = textCopy(b)
	return nil
}

func TestSchemaCompatibility_ResolveNestedRecordOfSeveralWriters(t *testing.T) {
	defer ConfigTeardown()

	type nested struct {
		A float64 `avro:"a"`
		B float64 `avro:"b"`
	}
	type inner struct {
		N nested `avro:"n"`
	}
	type record struct {
		First  nested `avro:"first"`
		Second any    `avro:"second"`
	}
	const schema = `{"type":"record","name":"R","fields":[
		{"name":"first","type":{"type":"record","name":"N","fields":[{"name":"a","type":%q},{"name":"b","type":%q}]}},
		{"name":"second","type":{"type":"record","name":"I","fields":[{"name":"n","type":"N"}]}}]}`
	parse := func(a, b string) avro.Schema {
		s, err := avro.ParseWithCache(fmt.Sprintf(schema, a, b), "", &avro.SchemaCache{})
		require.NoError(t, err)
		return s
	}

	for _, writer := range []struct {
		schema avro.Schema
		value  map[string]any
	}{
		{schema: parse("int", "double"), value: map[string]any{"a": 1, "b": 2.0}},
		{schema: parse("double", "int"), value: map[string]any{"a": 1.0, "b": 2}},
	} {
		data, err := avro.Marshal(writer.schema, map[string]any{"first": writer.value, "second": map[string]any{"n": writer.value}})
		require.NoError(t, err)
		resolved, err := avro.NewSchemaCompatibility().Resolve(parse("double", "double"), writer.schema)
		require.NoError(t, err)

		got := record{Second: &inner{}}
		require.NoError(t, avro.Unmarshal(resolved, data, &got))
		want := nested{A: 1, B: 2}
		assert.Equal(t, record{First: want, Second: &inner{N: want}}, got)
	}
}
