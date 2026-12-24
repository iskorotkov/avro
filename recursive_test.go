package avro_test

import (
	"bytes"
	"encoding/binary"
	"io"
	"reflect"
	"strings"
	"testing"

	"github.com/iskorotkov/avro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEncoderDecoder_MaxDepth(t *testing.T) {
	defer ConfigTeardown()

	const listSchema = `{"type":"record","name":"N","fields":[{"name":"next","type":["null","N"]}]}`
	type list struct {
		Next *list `avro:"next"`
	}
	listOf := func(nodes int) []byte { return append(bytes.Repeat([]byte{0x02}, nodes-1), 0x00) }
	// A record that holds itself below 25 arrays or maps counts as three levels.
	recordBelow := func(open string) string {
		return `{"type":"record","name":"N","fields":[{"name":"f","type":` + strings.Repeat(open, 25) + `"N"` + strings.Repeat("}", 25) + `}]}`
	}
	arraysBelow := append(bytes.Repeat([]byte{0x02}, 25), make([]byte, 26)...)
	mapsBelow := append(bytes.Repeat([]byte{0x02, 0x02, 'k'}, 25), make([]byte, 26)...)

	tests := []struct {
		name     string
		maxDepth int
		schema   string
		newTyped func() any
		data     []byte
		wantErr  error
	}{
		{name: "default at 10000 levels", schema: listSchema, newTyped: newOf[list], data: listOf(10_000)},
		{name: "default at 10001 levels", schema: listSchema, newTyped: newOf[list], data: listOf(10_001), wantErr: avro.ErrMaxDepth},
		{name: "at a configured limit", maxDepth: 5, schema: listSchema, newTyped: newOf[list], data: listOf(5)},
		{name: "over a configured limit", maxDepth: 5, schema: listSchema, newTyped: newOf[list], data: listOf(6), wantErr: avro.ErrMaxDepth},
		{name: "pointer over the limit", maxDepth: 5, schema: listSchema, newTyped: newOf[*list], data: listOf(6), wantErr: avro.ErrMaxDepth},
		{name: "interface holding a pointer over the limit", maxDepth: 5, schema: listSchema, newTyped: func() any { return new(any(&list{})) }, data: listOf(6), wantErr: avro.ErrMaxDepth},
		{name: "check turned off", maxDepth: -1, schema: listSchema, newTyped: newOf[list], data: listOf(20_000)},
		{name: "siblings do not nest", maxDepth: 3, schema: fuzzTreeSchema, newTyped: newOf[fuzzTree], data: append(append([]byte{0x00}, block(10, 0x00, 0x00, 0x00)...), 0x00)},
		{name: "arrays between records", maxDepth: 6, schema: recordBelow(`{"type":"array","items":`), newTyped: newOf[any], data: arraysBelow},
		{name: "arrays between records over the limit", maxDepth: 5, schema: recordBelow(`{"type":"array","items":`), newTyped: newOf[any], data: arraysBelow, wantErr: avro.ErrMaxDepth},
		{name: "maps between records", maxDepth: 6, schema: recordBelow(`{"type":"map","values":`), newTyped: newOf[any], data: mapsBelow},
		{name: "maps between records over the limit", maxDepth: 5, schema: recordBelow(`{"type":"map","values":`), newTyped: newOf[any], data: mapsBelow, wantErr: avro.ErrMaxDepth},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			api := avro.Config{MaxDepth: test.maxDepth}.Freeze()
			schema := avro.MustParse(test.schema)

			outcomes := decodeAllWays(api, schema, test.newTyped, test.data)
			for _, v := range []any{test.newTyped(), new(any)} {
				require.NoError(t, avro.Config{MaxDepth: -1}.Freeze().Unmarshal(schema, test.data, v))
				_, err := api.Marshal(schema, reflect.ValueOf(v).Elem().Interface())
				outcomes = append(outcomes, decodeOutcome{way: "encode", err: err})
			}

			for _, o := range outcomes {
				assert.ErrorIs(t, o.err, test.wantErr, o.way)
			}
		})
	}
}

func TestDecoder_RecordHoldingItselfStopsAtMaxDepth(t *testing.T) {
	defer ConfigTeardown()

	type holder struct {
		S *holder `avro:"s"`
	}
	schema := avro.MustParse(`{"type":"record","name":"S","fields":[{"name":"s","type":"S"}]}`)
	api := avro.Config{MaxDepth: 50, MaxValuesWithoutInput: -1}.Freeze()

	for _, o := range decodeAllWays(api, schema, newOf[holder], []byte{0x00}) {
		assert.ErrorIs(t, o.err, avro.ErrMaxDepth, o.way)
	}
}

func TestEncoderDecoder_DeepErrorIsNotWrappedPerLevel(t *testing.T) {
	defer ConfigTeardown()

	const levels = 2_000
	badLeaf := append(bytes.Repeat([]byte{0x00, 0x02}, levels), 0x00, 0x00, 0x06)
	_, encodeErr := avro.Marshal(avro.MustParse(enumListSchema), enumList(levels, "unknown"))

	outcomes := append(decodeAllWays(avro.DefaultConfig, avro.MustParse(fuzzTreeSchema), newOf[fuzzTree], badLeaf),
		decodeOutcome{way: "encode", err: encodeErr})
	for _, o := range outcomes {
		require.Error(t, o.err, o.way)
		assert.Less(t, len(o.err.Error()), 512, o.way)
	}
}

func TestDecoder_ErrorNamesOnlyInnermostContainers(t *testing.T) {
	defer ConfigTeardown()

	const levels = 500
	tests := []struct {
		name    string
		schema  string
		open    []byte
		context string
	}{
		{name: "arrays", schema: `{"type":"array","items":`, open: []byte{0x02}, context: "reading []interface {}: "},
		{name: "maps", schema: `{"type":"map","values":`, open: []byte{0x02, 0x00}, context: "reading map[string]interface {}: "},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			leaf := `{"type":"record","name":"Leaf","fields":[{"name":"b","type":"boolean"}]}`
			schema := avro.MustParse(strings.Repeat(test.schema, levels) + leaf + strings.Repeat("}", levels))

			err := avro.Unmarshal(schema, append(bytes.Repeat(test.open, levels), 0x05), new(any))

			require.Error(t, err)
			assert.Equal(t, 31, strings.Count(err.Error(), test.context))
			assert.ErrorContains(t, err, test.context+"map[string]interface {}: avro: ")
		})
	}
}

func TestEncoderDecoder_DeepErrorDoesNotCarryOverToNextValue(t *testing.T) {
	defer ConfigTeardown()

	api := avro.Config{MaxDepth: 3}.Freeze()
	schema := avro.MustParse(enumListSchema)
	tooDeep := bytes.Repeat([]byte{0x00, 0x02}, 4)
	badLeaf := []byte{0x00, 0x02, 0x00, 0x02, 0x02, 0x00}
	w := avro.NewWriter(nil, 0, avro.WithWriterConfig(api))
	r := avro.NewReader(nil, 0, avro.WithReaderConfig(api))
	encode := func(list *enumNode) error {
		w.Reset(nil)
		w.Error = nil
		w.WriteVal(schema, list)
		return w.Error
	}
	decode := func(data []byte, read func()) error {
		r.Reset(data).Error = nil
		read()
		return r.Error
	}
	readVal := func() { r.ReadVal(schema, new(enumNode)) }
	readNext := func() { r.ReadNext(schema) }

	tests := []struct {
		name            string
		tooDeep, inside func() error
	}{
		{name: "WriteVal", tooDeep: func() error { return encode(enumList(4, "A")) }, inside: func() error { return encode(enumList(3, "unknown")) }},
		{name: "ReadVal", tooDeep: func() error { return decode(tooDeep, readVal) }, inside: func() error { return decode(badLeaf, readVal) }},
		{name: "ReadNext", tooDeep: func() error { return decode(tooDeep, readNext) }, inside: func() error { return decode(badLeaf, readNext) }},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.ErrorIs(t, test.tooDeep(), avro.ErrMaxDepth)

			err := test.inside()

			require.Error(t, err)
			assert.NotErrorIs(t, err, avro.ErrMaxDepth)
		})
	}
}

func TestWriter_WriteValAfterAnErrorKeepsIt(t *testing.T) {
	defer ConfigTeardown()

	w := avro.NewWriter(nil, 0, avro.WithWriterConfig(avro.Config{MaxDepth: 1}.Freeze()))
	w.Error = io.ErrClosedPipe

	w.WriteVal(avro.MustParse(enumListSchema), enumList(2, "A"))

	assert.Equal(t, io.ErrClosedPipe, w.Error)
	assert.Empty(t, w.Buffer())
}

func TestDecoder_NestedBlocksDoNotEachClaimTheSameInput(t *testing.T) {
	defer ConfigTeardown()

	type arrayNode struct {
		Children []arrayNode `avro:"children"`
	}
	type mapNode struct {
		Children map[string]mapNode `avro:"children"`
	}
	type textMapNode struct {
		Children map[*textUnmarshallerInt]textMapNode `avro:"children"`
	}
	const size, maxCountSize = 60_000, 4
	// Each block claims as many items as the input left could hold, and the innermost ends in an invalid varint.
	nested := func(itemSize int, itemPrefix ...byte) []byte {
		var data []byte
		for range 5_000 {
			data = binary.AppendVarint(data, int64((size-len(data)-maxCountSize)/itemSize))
			data = append(data, itemPrefix...)
		}
		return append(data, bytes.Repeat([]byte{0x80}, size-len(data))...)
	}

	tests := []struct {
		name     string
		children string
		newTyped func() any
		data     []byte
	}{
		{name: "arrays", children: arrayOf(`"N"`), newTyped: newOf[arrayNode], data: nested(1)},
		{name: "maps", children: mapOf(`"N"`), newTyped: newOf[mapNode], data: nested(3, 0x02, '1')},
		{name: "maps with text keys", children: mapOf(`"N"`), newTyped: newOf[textMapNode], data: nested(3, 0x02, '1')},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema := avro.MustParse(`{"type":"record","name":"N","fields":[{"name":"children","type":` + test.children + `}]}`)

			allocated := allocatedBytes(func() {
				for _, o := range decodeAllWays(avro.DefaultConfig, schema, test.newTyped, test.data) {
					assert.Error(t, o.err, o.way)
				}
			})

			assert.Less(t, allocated, uint64(64<<20))
		})
	}
}

const enumListSchema = `{"type":"record","name":"E","fields":[
	{"name":"e","type":{"type":"enum","name":"S","symbols":["A"]}},
	{"name":"next","type":["null","E"]}
]}`

type enumNode struct {
	E    string    `avro:"e"`
	Next *enumNode `avro:"next"`
}

// enumList builds a list of n nodes whose innermost node holds the symbol last.
func enumList(n int, last string) *enumNode {
	node := &enumNode{E: last}
	for range n - 1 {
		node = &enumNode{E: "A", Next: node}
	}
	return node
}
