package avro_test

import (
	"bytes"
	"io"
	"strconv"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/iskorotkov/avro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// decodeOutcome is the value and error one decode path produced.
type decodeOutcome struct {
	way   string
	value any
	// generic marks a value decoded without a Go type, which is the same on every such path.
	generic bool
	// unknownLength marks a path that cannot tell how much input is left.
	unknownLength bool
	err           error
}

// decodeAllWays decodes data with api into a typed value from newTyped, a generic value, a stream and
// ReadNext, typed and generic from a stream of unknown length, and skips the fields of a record.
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

// hideLength reads data one byte at a time and hides its length, as a network stream would.
func hideLength(data []byte) io.Reader {
	return iotest.OneByteReader(bytes.NewReader(data))
}

// newAny returns a target that decodes without a Go type.
func newAny() any {
	return new(any)
}

// errorContains returns an assertion that an error mentions text.
func errorContains(text string) assert.ErrorAssertionFunc {
	return func(t assert.TestingT, err error, msgAndArgs ...any) bool {
		return assert.ErrorContains(t, err, text, msgAndArgs...)
	}
}

// edgeEmpty decodes an empty record.
type edgeEmpty struct{}

// TestDecoder_ValidEdgeCasesDecodeAlikeEveryWay decodes valid data whose values take no bytes, often right at the end
// of input, where a path that mistakes them for a clean end of input would fail or drop them.
func TestDecoder_ValidEdgeCasesDecodeAlikeEveryWay(t *testing.T) {
	defer ConfigTeardown()

	const (
		emptyRecord = `{"type":"record","name":"E","fields":[]}`
		emptyOrNull = `["null",` + emptyRecord + `]`
		onlyNulls   = `{"type":"record","name":"Nulls","fields":[{"name":"a","type":"null"},{"name":"b","type":"null"}]}`
	)
	empty := map[string]any{}
	chosenEmpty := map[string]any{"E": empty}

	tests := []struct {
		name     string
		schema   string
		newTyped func() any
		data     []byte
		want     any
	}{
		{
			name:   "null at the end of a record",
			schema: recordOfFields(`{"name":"n","type":"null"}`),
			newTyped: func() any {
				return &struct {
					ID int32 `avro:"id"`
					N  any   `avro:"n"`
				}{}
			},
			data: []byte{0x02},
			want: map[string]any{"id": 1, "n": nil},
		},
		{
			name:   "empty record as the last field",
			schema: recordOfFields(`{"name":"e","type":` + emptyRecord + `}`),
			newTyped: func() any {
				return &struct {
					ID int32     `avro:"id"`
					E  edgeEmpty `avro:"e"`
				}{}
			},
			data: []byte{0x02},
			want: map[string]any{"id": 1, "e": empty},
		},
		{
			name:   "union choosing null as the last field",
			schema: recordOfFields(`{"name":"u","type":` + emptyOrNull + `}`),
			newTyped: func() any {
				return &struct {
					ID int32      `avro:"id"`
					U  *edgeEmpty `avro:"u"`
				}{}
			},
			data: []byte{0x02, 0x00},
			want: map[string]any{"id": 1, "u": nil},
		},
		{
			name:   "union choosing an empty record as the last field",
			schema: recordOfFields(`{"name":"u","type":` + emptyOrNull + `}`),
			newTyped: func() any {
				return &struct {
					ID int32      `avro:"id"`
					U  *edgeEmpty `avro:"u"`
				}{}
			},
			data: []byte{0x02, 0x02},
			want: map[string]any{"id": 1, "u": chosenEmpty},
		},
		{
			name:     "union choosing null as the whole value",
			schema:   emptyOrNull,
			newTyped: func() any { return new(*edgeEmpty) },
			data:     []byte{0x00},
			want:     nil,
		},
		{
			name:     "union choosing an empty record as the whole value",
			schema:   emptyOrNull,
			newTyped: func() any { return new(*edgeEmpty) },
			data:     []byte{0x02},
			want:     chosenEmpty,
		},
		{
			name:   "named reference to an empty record at the end",
			schema: recordOfFields(`{"name":"e","type":`+emptyRecord+`}`, `{"name":"ref","type":"E"}`),
			newTyped: func() any {
				return &struct {
					ID  int32     `avro:"id"`
					E   edgeEmpty `avro:"e"`
					Ref edgeEmpty `avro:"ref"`
				}{}
			},
			data: []byte{0x02},
			want: map[string]any{"id": 1, "e": empty, "ref": empty},
		},
		{
			name:   "empty array at the end",
			schema: recordOfFields(`{"name":"a","type":{"type":"array","items":"int"}}`),
			newTyped: func() any {
				return &struct {
					ID int32   `avro:"id"`
					A  []int32 `avro:"a"`
				}{}
			},
			data: []byte{0x02, 0x00},
			want: map[string]any{"id": 1, "a": []any{}},
		},
		{
			name:   "empty map at the end",
			schema: recordOfFields(`{"name":"m","type":{"type":"map","values":"int"}}`),
			newTyped: func() any {
				return &struct {
					ID int32            `avro:"id"`
					M  map[string]int32 `avro:"m"`
				}{}
			},
			data: []byte{0x02, 0x00},
			want: map[string]any{"id": 1, "m": map[string]any{}},
		},
		{
			name:   "record of only nulls at the end",
			schema: recordOfFields(`{"name":"n","type":` + onlyNulls + `}`),
			newTyped: func() any {
				return &struct {
					ID int32 `avro:"id"`
					N  struct {
						A any `avro:"a"`
						B any `avro:"b"`
					} `avro:"n"`
				}{}
			},
			data: []byte{0x02},
			want: map[string]any{"id": 1, "n": map[string]any{"a": nil, "b": nil}},
		},
		{
			name:   "array of records of only nulls at the end",
			schema: recordOfFields(`{"name":"a","type":{"type":"array","items":` + onlyNulls + `}}`),
			newTyped: func() any {
				return &struct {
					ID int32            `avro:"id"`
					A  []map[string]any `avro:"a"`
				}{}
			},
			data: []byte{0x02, 0x06, 0x00},
			want: map[string]any{"id": 1, "a": []any{
				map[string]any{"a": nil, "b": nil},
				map[string]any{"a": nil, "b": nil},
				map[string]any{"a": nil, "b": nil},
			}},
		},
		{
			name:   "array of empty records at the end",
			schema: recordOfFields(`{"name":"a","type":{"type":"array","items":` + emptyRecord + `}}`),
			newTyped: func() any {
				return &struct {
					ID int32       `avro:"id"`
					A  []edgeEmpty `avro:"a"`
				}{}
			},
			data: []byte{0x02, 0x06, 0x00},
			want: map[string]any{"id": 1, "a": []any{empty, empty, empty}},
		},
		{
			name:   "array of unions choosing empty records at the end",
			schema: recordOfFields(`{"name":"a","type":{"type":"array","items":` + emptyOrNull + `}}`),
			newTyped: func() any {
				return &struct {
					ID int32        `avro:"id"`
					A  []*edgeEmpty `avro:"a"`
				}{}
			},
			data: []byte{0x02, 0x06, 0x02, 0x02, 0x02, 0x00},
			want: map[string]any{"id": 1, "a": []any{chosenEmpty, chosenEmpty, chosenEmpty}},
		},
		{
			name:   "array of arrays of unions choosing empty records at the end",
			schema: recordOfFields(`{"name":"a","type":{"type":"array","items":{"type":"array","items":` + emptyOrNull + `}}}`),
			newTyped: func() any {
				return &struct {
					ID int32          `avro:"id"`
					A  [][]*edgeEmpty `avro:"a"`
				}{}
			},
			data: []byte{0x02, 0x04, 0x06, 0x02, 0x02, 0x02, 0x00, 0x00, 0x00},
			want: map[string]any{"id": 1, "a": []any{[]any{chosenEmpty, chosenEmpty, chosenEmpty}, []any{}}},
		},
		{
			name:     "recursive linked list ending in null",
			schema:   linkedListSchema,
			newTyped: func() any { return &linkedNode{} },
			data:     linkedListPayload(3),
			want: map[string]any{"next": map[string]any{"N": map[string]any{
				"next": map[string]any{"N": map[string]any{"next": nil}},
			}}},
		},
		{
			name:   "enum at the end",
			schema: recordOfFields(`{"name":"e","type":{"type":"enum","name":"Sym","symbols":["A"]}}`),
			newTyped: func() any {
				return &struct {
					ID int32  `avro:"id"`
					E  string `avro:"e"`
				}{}
			},
			data: []byte{0x02, 0x00},
			want: map[string]any{"id": 1, "e": "A"},
		},
		{
			name:   "fixed of size 0 at the end",
			schema: recordOfFields(`{"name":"f","type":{"type":"fixed","name":"Zero","size":0}}`),
			newTyped: func() any {
				return &struct {
					ID int32   `avro:"id"`
					F  [0]byte `avro:"f"`
				}{}
			},
			data: []byte{0x02},
			want: map[string]any{"id": 1, "f": [0]byte{}},
		},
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

// TestDecoder_LargeValidDataDecodesEveryWay decodes valid data larger than every built-in step and budget with the
// default limits, which hostile data must not pass and valid data must.
func TestDecoder_LargeValidDataDecodesEveryWay(t *testing.T) {
	defer ConfigTeardown()

	// More items in one block than `Config.MaxValuesWithoutInput` allows unless every byte read counts toward it,
	// also the bytes a stream read before it last refilled its buffer.
	const items = 1<<20 + 100

	entries := make(map[string]int64, items/8)
	for i := range items / 8 {
		entries[strconv.Itoa(i)] = int64(i)
	}

	tests := []struct {
		name      string
		fieldType string
		value     any
		newTyped  func() any
	}{
		{
			name:      "array of longs",
			fieldType: `{"type":"array","items":"long"}`,
			value:     make([]int64, items),
			newTyped:  func() any { return &struct{ F []int64 }{} },
		},
		{
			name:      "array of nulls chosen in a union",
			fieldType: `{"type":"array","items":["null","long"]}`,
			value:     make([]*int64, items),
			newTyped:  func() any { return &struct{ F []*int64 }{} },
		},
		{
			name:      "map of longs",
			fieldType: `{"type":"map","values":"long"}`,
			value:     entries,
			newTyped:  func() any { return &struct{ F map[string]int64 }{} },
		},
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

// recordOfFields is a record with a leading int field id, so that it takes bytes, followed by fields.
func recordOfFields(fields ...string) string {
	return `{"type":"record","name":"R","fields":[{"name":"id","type":"int"},` + strings.Join(fields, ",") + `]}`
}
