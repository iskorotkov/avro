package avro_test

import (
	"bytes"
	"io"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/iskorotkov/avro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDecoder_ValidEdgeCasesDecodeAlikeEveryWay(t *testing.T) {
	defer ConfigTeardown()

	const (
		emptyRecord = `{"type":"record","name":"E","fields":[]}`
		emptyOrNull = `["null",` + emptyRecord + `]`
		onlyNulls   = `{"type":"record","name":"N","fields":[{"name":"a","type":"null"},{"name":"b","type":"null"}]}`
		treeSchema  = `{"type":"record","name":"T","fields":[{"name":"kids","type":{"type":"array","items":"T"}}]}`
	)
	type emptyStruct struct{}
	type twoRecords struct {
		ID int32       `avro:"id"`
		E  emptyStruct `avro:"e"`
		F  emptyStruct `avro:"f"`
	}
	type tree struct {
		Kids []*tree `avro:"kids"`
	}
	inRow := func(f any) any { return map[string]any{"id": 1, "f": f} }
	empty := map[string]any{}
	chosenEmpty := map[string]any{"E": empty}
	nulls := map[string]any{"a": nil, "b": nil}
	leaf := map[string]any{"kids": []any{}}

	tests := []struct {
		name     string
		schema   string
		newTyped func() any
		data     []byte
		want     any
	}{
		{name: "null", schema: rowSchema(`"null"`), newTyped: newOf[row[any]], data: []byte{0x02}, want: inRow(nil)},
		{name: "empty record", schema: rowSchema(emptyRecord), newTyped: newOf[row[emptyStruct]], data: []byte{0x02}, want: inRow(empty)},
		{name: "fixed of size 0", schema: rowSchema(`{"type":"fixed","name":"F","size":0}`), newTyped: newOf[row[[0]byte]], data: []byte{0x02}, want: inRow([0]byte{})},
		{name: "null in a union", schema: rowSchema(emptyOrNull), newTyped: newOf[row[*emptyStruct]], data: []byte{0x02, 0x00}, want: inRow(nil)},
		{name: "empty record in a union", schema: rowSchema(emptyOrNull), newTyped: newOf[row[*emptyStruct]], data: []byte{0x02, 0x02}, want: inRow(chosenEmpty)},
		{name: "null in a union as the whole value", schema: emptyOrNull, newTyped: newOf[*emptyStruct], data: []byte{0x00}, want: nil},
		{name: "empty record in a union as the whole value", schema: emptyOrNull, newTyped: newOf[*emptyStruct], data: []byte{0x02}, want: chosenEmpty},
		{name: "empty array", schema: rowSchema(arrayOf(`"int"`)), newTyped: newOf[row[[]int32]], data: []byte{0x02, 0x00}, want: inRow([]any{})},
		{name: "empty map", schema: rowSchema(mapOf(`"int"`)), newTyped: newOf[row[map[string]int32]], data: []byte{0x02, 0x00}, want: inRow(empty)},
		{name: "array of records of nulls", schema: rowSchema(arrayOf(onlyNulls)), newTyped: newOf[row[[]map[string]any]], data: []byte{0x02, 0x04, 0x00}, want: inRow([]any{nulls, nulls})},
		{name: "array of unions", schema: rowSchema(arrayOf(emptyOrNull)), newTyped: newOf[row[[]*emptyStruct]], data: []byte{0x02, 0x04, 0x02, 0x02, 0x00}, want: inRow([]any{chosenEmpty, chosenEmpty})},
		{
			name:     "named reference to an empty record",
			schema:   `{"type":"record","name":"R","fields":[{"name":"id","type":"int"},{"name":"e","type":` + emptyRecord + `},{"name":"f","type":"E"}]}`,
			newTyped: newOf[twoRecords],
			data:     []byte{0x02},
			want:     map[string]any{"id": 1, "e": empty, "f": empty},
		},
		{name: "tree of records behind pointers", schema: treeSchema, newTyped: newOf[tree], data: []byte{0x04, 0x00, 0x00, 0x00}, want: map[string]any{"kids": []any{leaf, leaf}}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema := avro.MustParse(test.schema)
			outcomes := decodeAllWays(avro.DefaultConfig, schema, test.newTyped, test.data)
			for _, o := range outcomes {
				require.NoError(t, o.err, o.way)
				if o.generic {
					assert.Equal(t, test.want, o.value, o.way)
				}
			}

			target := fuzzTarget{schema: schema, newTyped: test.newTyped}
			checkDecodeAgreement(t, avro.DefaultConfig, target, outcomes)
		})
	}
}

func TestDecoder_LargeValidDataDecodesEveryWay(t *testing.T) {
	defer ConfigTeardown()

	// More items than `Config.MaxValuesWithoutInput` allows unless every byte read counts toward it.
	const items = 1<<20 + 100
	entries := numberedEntries(items / 8)
	arrays := make([][]int64, 100)
	maps := make(map[string]map[string]int64, 100)
	for i := range arrays {
		arrays[i] = []int64{1, 2, 3}
		maps[strconv.Itoa(i)] = map[string]int64{"1": 1}
	}

	tests := []struct {
		name      string
		fieldType string
		value     any
		newTyped  func() any
	}{
		{name: "array of longs", fieldType: arrayOf(`"long"`), value: make([]int64, items), newTyped: newOf[outer[[]int64]]},
		{name: "array of nulls in a union", fieldType: arrayOf(`["null","long"]`), value: make([]*int64, items), newTyped: newOf[outer[[]*int64]]},
		{name: "map of longs", fieldType: mapOf(`"long"`), value: entries, newTyped: newOf[outer[map[string]int64]]},
		{name: "nested arrays", fieldType: arrayOf(arrayOf(`"long"`)), value: arrays, newTyped: newOf[outer[[][]int64]]},
		{name: "nested maps", fieldType: mapOf(mapOf(`"long"`)), value: maps, newTyped: newOf[outer[map[string]map[string]int64]]},
		{name: "nested maps with text keys", fieldType: mapOf(mapOf(`"long"`)), value: maps, newTyped: newOf[outer[map[*textUnmarshallerInt]map[*textUnmarshallerInt]int64]]},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema := recordOf(test.fieldType)
			data, err := largeBlock().Marshal(schema, map[string]any{"F": test.value})
			require.NoError(t, err)

			for _, o := range decodeAllWays(avro.DefaultConfig, schema, test.newTyped, data) {
				assert.NoError(t, o.err, o.way)
			}
		})
	}
}

// decodeOutcome is the value and error one decode path produced.
type decodeOutcome struct {
	way   string
	value any
	// generic marks a value decoded without a Go type.
	generic bool
	// unknownLength marks a path that cannot tell how much input is left.
	unknownLength bool
	err           error
}

func decodeAllWays(api avro.API, schema avro.Schema, newTyped func() any, data []byte) []decodeOutcome {
	typed := newTyped()
	typedErr := api.Unmarshal(schema, data, typed)

	var generic any
	genericErr := api.Unmarshal(schema, data, &generic)

	stream := newTyped()
	streamErr := api.NewDecoder(schema, bytes.NewReader(data)).Decode(stream)

	r := avro.NewReader(nil, 0, avro.WithReaderConfig(api)).Reset(data)
	next := r.ReadNext(schema)

	unsized := newTyped()
	unsizedErr := api.NewDecoder(schema, hideLength(data)).Decode(unsized)

	var unsizedGeneric any
	unsizedGenericErr := api.NewDecoder(schema, hideLength(data)).Decode(&unsizedGeneric)

	outcomes := []decodeOutcome{
		{way: "typed", value: typed, err: typedErr},
		{way: "generic", value: generic, generic: true, err: genericErr},
		{way: "stream", value: stream, err: streamErr},
		{way: "ReadNext", value: next, generic: true, err: r.Error},
		{way: "stream of unknown length", value: unsized, unknownLength: true, err: unsizedErr},
		{way: "generic from a stream of unknown length", value: unsizedGeneric, generic: true, unknownLength: true, err: unsizedGenericErr},
	}
	if schema.Type() == avro.Record {
		outcomes = append(outcomes, decodeOutcome{way: "skip", err: api.Unmarshal(schema, data, &struct{}{})})
	}
	return outcomes
}

// hideLength reads data as a network stream would.
func hideLength(data []byte) io.Reader {
	return iotest.OneByteReader(bytes.NewReader(data))
}

func newOf[T any]() any { return new(T) }

// outer decodes a value of recordOf.
type outer[T any] struct{ F T }

// recordOf wraps a field type in a record, so that skipping reads it too.
func recordOf(fieldType string) avro.Schema {
	return avro.MustParse(`{"type":"record","name":"Outer","fields":[{"name":"F","type":` + fieldType + `}]}`)
}

// row decodes a value of rowSchema.
type row[T any] struct {
	ID int32 `avro:"id"`
	F  T     `avro:"f"`
}

// rowSchema is a record that takes bytes whatever its field f holds.
func rowSchema(fieldType string) string {
	return `{"type":"record","name":"R","fields":[{"name":"id","type":"int"},{"name":"f","type":` + fieldType + `}]}`
}

func arrayOf(items string) string { return `{"type":"array","items":` + items + `}` }

func mapOf(values string) string { return `{"type":"map","values":` + values + `}` }

// block encodes an array or map of n equal items in one block.
func block(n int, item ...byte) []byte {
	return append(append(avro.EncodeIntToBytes(n), bytes.Repeat(item, n)...), 0x00)
}

// largeBlock is a config whose encoder writes arrays and maps as one block, as other Avro writers do.
func largeBlock() avro.API {
	return avro.Config{BlockLength: 1 << 21}.Freeze()
}

func numberedEntries(n int) map[string]int64 {
	entries := make(map[string]int64, n)
	for i := range n {
		entries[strconv.Itoa(i)] = int64(i)
	}
	return entries
}

// numbered repeats a format for the numbers below n, separated by commas.
func numbered(n int, format string) string {
	list := make([]string, n)
	for i := range list {
		list[i] = strings.ReplaceAll(format, "%d", strconv.Itoa(i))
	}
	return strings.Join(list, ",")
}

// parseAlone parses schema apart from the types other tests define.
func parseAlone(schema string) (avro.Schema, error) {
	return avro.ParseWithCache(schema, "", &avro.SchemaCache{})
}

func resolve(t *testing.T, reader, writer string) avro.Schema {
	t.Helper()

	readerSchema, err := parseAlone(reader)
	require.NoError(t, err)
	writerSchema, err := parseAlone(writer)
	require.NoError(t, err)
	schema, err := avro.NewSchemaCompatibility().Resolve(readerSchema, writerSchema)
	require.NoError(t, err)
	return schema
}

func allocatedBytes(fn func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}
