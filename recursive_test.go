package avro_test

import (
	"bytes"
	"encoding/binary"
	"strconv"
	"testing"
	"time"

	"github.com/iskorotkov/avro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const linkedListSchema = `{"type":"record","name":"N","fields":[{"name":"next","type":["null","N"]}]}`

type linkedNode struct {
	Next *linkedNode `avro:"next"`
}

// linkedListPayload encodes a list of n nodes: each node but the last selects the union branch of its successor.
func linkedListPayload(n int) []byte {
	return append(bytes.Repeat([]byte{0x02}, n-1), 0x00)
}

// linkedList builds a list of n nodes.
func linkedList(n int) *linkedNode {
	node := &linkedNode{}
	for range n - 1 {
		node = &linkedNode{Next: node}
	}
	return node
}

// linkedListOutcomes decodes a list of n nodes in every way and into every Go form of a record, and encodes it.
func linkedListOutcomes(cfg avro.Config, n int) []decodeOutcome {
	api := cfg.Freeze()
	schema := avro.MustParse(linkedListSchema)
	data := linkedListPayload(n)

	var ptr *linkedNode
	var iface any = &linkedNode{}
	_, encodePtrErr := api.Marshal(schema, linkedList(n))
	_, encodeValueErr := api.Marshal(schema, *linkedList(n))

	return append(decodeAllWays(api, schema, func() any { return &linkedNode{} }, data),
		decodeOutcome{way: "typed pointer", err: api.Unmarshal(schema, data, &ptr)},
		decodeOutcome{way: "typed interface holding a pointer", err: api.Unmarshal(schema, data, &iface)},
		decodeOutcome{way: "encode pointer", err: encodePtrErr},
		decodeOutcome{way: "encode value", err: encodeValueErr},
	)
}

func TestEncoderDecoder_MaxDepth(t *testing.T) {
	defer ConfigTeardown()

	tests := []struct {
		name    string
		cfg     avro.Config
		nodes   int
		wantErr error
	}{
		{name: "default allows 10000 levels", cfg: avro.Config{}, nodes: 10_000},
		{name: "default rejects 10001 levels", cfg: avro.Config{}, nodes: 10_001, wantErr: avro.ErrMaxDepth},
		{name: "configured limit allows its depth", cfg: avro.Config{MaxDepth: 5}, nodes: 5},
		{name: "configured limit rejects one more level", cfg: avro.Config{MaxDepth: 5}, nodes: 6, wantErr: avro.ErrMaxDepth},
		{name: "negative limit turns the check off", cfg: avro.Config{MaxDepth: -1}, nodes: 20_000},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			for _, o := range linkedListOutcomes(test.cfg, test.nodes) {
				assert.ErrorIs(t, o.err, test.wantErr, o.way)
			}
		})
	}
}

type selfHolder struct {
	S *selfHolder `avro:"s"`
}

func TestDecoder_RecordHoldingItselfStopsAtMaxDepth(t *testing.T) {
	defer ConfigTeardown()

	// A record that holds itself without a union takes no bytes, so with the limit on values without input
	// turned off only the depth limit ends it.
	schema := avro.MustParse(`{"type":"record","name":"S","fields":[{"name":"s","type":"S"}]}`)
	api := avro.Config{MaxDepth: 50, MaxValuesWithoutInput: -1}.Freeze()

	for _, o := range decodeAllWays(api, schema, func() any { return &selfHolder{} }, []byte{0x00}) {
		assert.ErrorIs(t, o.err, avro.ErrMaxDepth, o.way)
	}
}

func TestDecoder_RecursiveRecordBehindPointersInAnArray(t *testing.T) {
	defer ConfigTeardown()

	type node struct {
		Kids []*node `avro:"kids"`
	}
	schema := avro.MustParse(`{"type":"record","name":"T","fields":[{"name":"kids","type":{"type":"array","items":"T"}}]}`)

	// A node with two leaves.
	var got node
	err := avro.Unmarshal(schema, []byte{0x04, 0x00, 0x00, 0x00}, &got)

	require.NoError(t, err)
	assert.Equal(t, node{Kids: []*node{{Kids: []*node{}}, {Kids: []*node{}}}}, got)
}

func TestEncoder_UnsupportedMapForRecursiveRecordIsNotCountedAsNesting(t *testing.T) {
	defer ConfigTeardown()

	type node struct {
		Kids []map[string]int `avro:"kids"`
	}
	schema := avro.MustParse(`{"type":"record","name":"T","fields":[{"name":"kids","type":{"type":"array","items":"T"}}]}`)

	// The map cannot hold a record, so it fails as unsupported even where one more level would pass the depth limit.
	_, err := avro.Config{MaxDepth: 1}.Freeze().Marshal(schema, node{Kids: []map[string]int{{}}})

	require.ErrorContains(t, err, "map[string]int is unsupported for avro record")
	assert.NotErrorIs(t, err, avro.ErrMaxDepth)
}

type forkNode struct {
	Left  *forkNode            `avro:"left"`
	Right *forkNode            `avro:"right"`
	Kids  []*forkNode          `avro:"kids"`
	Named map[string]*forkNode `avro:"named"`
}

func TestMarshal_SelfLinkedValueFailsQuickly(t *testing.T) {
	// Every node links back to itself twice, so an encoder that went on after the depth error
	// would take time exponential in the default `Config.MaxDepth`.
	const (
		twoFieldsSchema = `{"type":"record","name":"F","fields":[{"name":"left","type":["null","F"]},{"name":"right","type":["null","F"]}]}`
		arraySchema     = `{"type":"record","name":"F","fields":[{"name":"kids","type":{"type":"array","items":["null","F"]}}]}`
		mapSchema       = `{"type":"record","name":"F","fields":[{"name":"named","type":{"type":"map","values":["null","F"]}}]}`
	)
	twoFields := &forkNode{}
	twoFields.Left, twoFields.Right = twoFields, twoFields
	twoItems := &forkNode{}
	twoItems.Kids = []*forkNode{twoItems, twoItems}
	twoEntries := &forkNode{}
	twoEntries.Named = map[string]*forkNode{"a": twoEntries, "b": twoEntries}
	generic := map[string]any{}
	generic["named"] = map[string]any{"a": map[string]any{"F": generic}, "b": map[string]any{"F": generic}}

	tests := []struct {
		name   string
		cfg    avro.Config
		schema string
		value  any
	}{
		{name: "two fields", schema: twoFieldsSchema, value: twoFields},
		{name: "two array items in one block each", cfg: avro.Config{BlockLength: 1}, schema: arraySchema, value: twoItems},
		{name: "two map entries", schema: mapSchema, value: twoEntries},
		{name: "two generic map entries", schema: mapSchema, value: generic},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			done := make(chan error, 1)
			go func() {
				_, err := test.cfg.Freeze().Marshal(avro.MustParse(test.schema), test.value)
				done <- err
			}()

			select {
			case err := <-done:
				require.ErrorIs(t, err, avro.ErrMaxDepth)
			case <-time.After(30 * time.Second):
				t.Fatal("encoding did not stop within 30 seconds")
			}
		})
	}
}

type treeNode struct {
	Children []treeNode `avro:"children"`
	Flag     bool       `avro:"flag"`
}

const enumListSchema = `{"type":"record","name":"E","fields":[
	{"name":"e","type":{"type":"enum","name":"S","symbols":["A"]}},
	{"name":"next","type":["null","E"]}
]}`

type enumNode struct {
	E    string    `avro:"e"`
	Next *enumNode `avro:"next"`
}

// enumList builds a list of n nodes of enumListSchema whose innermost node holds the symbol last.
func enumList(n int, last string) *enumNode {
	node := &enumNode{E: last}
	for range n - 1 {
		node = &enumNode{E: "A", Next: node}
	}
	return node
}

// enumListPayload encodes a list of n nodes of enumListSchema whose innermost node holds the enum index last.
func enumListPayload(n int, last byte) []byte {
	return append(bytes.Repeat([]byte{0x00, 0x02}, n-1), last, 0x00)
}

func TestEncoderDecoder_DeepErrorIsNotWrappedPerLevel(t *testing.T) {
	defer ConfigTeardown()

	const levels = 2_000
	tree := avro.MustParse(`{"type":"record","name":"T","fields":[
		{"name":"children","type":{"type":"array","items":"T"}},
		{"name":"flag","type":"boolean"}
	]}`)
	// Each level holds one child; the innermost has no children and an invalid boolean.
	badLeaf := append(bytes.Repeat([]byte{0x02}, levels), 0x00, 0x05)

	// The innermost node holds a symbol the enum lacks.
	_, encodeErr := avro.Marshal(avro.MustParse(enumListSchema), enumList(levels+1, "Z"))

	outcomes := append(decodeAllWays(avro.DefaultConfig, tree, func() any { return &treeNode{} }, badLeaf),
		decodeOutcome{way: "encode", err: encodeErr},
	)
	for _, o := range outcomes {
		if assert.Error(t, o.err, o.way) {
			assert.Less(t, len(o.err.Error()), 512, o.way)
		}
	}
}

func TestEncoderDecoder_MaxDepthCountsNestingNotSiblings(t *testing.T) {
	defer ConfigTeardown()

	// Ten leaves under one root nest two levels deep, so they fit a limit of three.
	api := avro.Config{MaxDepth: 3}.Freeze()
	schema := avro.MustParse(fuzzTreeSchema)
	tree := fuzzTree{Children: make([]fuzzTree, 10)}
	// The root holds ten empty children in a block without a byte size, which would let skipping jump over them.
	data := append([]byte{0x00}, avro.EncodeIntToBytes(10)...)
	data = append(data, bytes.Repeat([]byte{0x00, 0x00, 0x00}, 10)...)
	data = append(data, 0x00, 0x00)

	_, encodeErr := api.Marshal(schema, tree)
	outcomes := append(decodeAllWays(api, schema, func() any { return &fuzzTree{} }, data),
		decodeOutcome{way: "encode", err: encodeErr},
	)
	for _, o := range outcomes {
		assert.NoError(t, o.err, o.way)
	}
}

func TestEncoderDecoder_DeepErrorDoesNotCarryOverToNextValue(t *testing.T) {
	defer ConfigTeardown()

	// The first value nests too deep and the second fails at its innermost node, within the limit.
	api := avro.Config{MaxDepth: 3}.Freeze()
	schema := avro.MustParse(enumListSchema)
	tooDeep := enumListPayload(4, 0x00)
	// Index 1 is past the only symbol.
	badLeaf := enumListPayload(3, 0x02)

	// One Writer and one Reader are reused, as pooled ones are by Marshal and Unmarshal.
	w := avro.NewWriter(nil, 0, avro.WithWriterConfig(api))
	w.WriteVal(schema, enumList(4, "A"))
	require.ErrorIs(t, w.Error, avro.ErrMaxDepth)
	w.Reset(nil)
	w.Error = nil
	w.WriteVal(schema, enumList(3, "Z"))
	writeValErr := w.Error

	var got enumNode
	r := avro.NewReader(nil, 0, avro.WithReaderConfig(api)).Reset(tooDeep)
	r.ReadVal(schema, &got)
	require.ErrorIs(t, r.Error, avro.ErrMaxDepth)
	r.Reset(badLeaf).Error = nil
	r.ReadVal(schema, &got)
	readValErr := r.Error

	r.Reset(tooDeep).Error = nil
	_ = r.ReadNext(schema)
	require.ErrorIs(t, r.Error, avro.ErrMaxDepth)
	r.Reset(badLeaf).Error = nil
	_ = r.ReadNext(schema)
	readNextErr := r.Error

	outcomes := []decodeOutcome{
		{way: "reused Writer WriteVal", err: writeValErr},
		{way: "reused Reader ReadVal", err: readValErr},
		{way: "reused Reader ReadNext", err: readNextErr},
	}
	for _, o := range outcomes {
		if assert.Error(t, o.err, o.way) {
			assert.NotErrorIs(t, o.err, avro.ErrMaxDepth, o.way)
		}
	}
}

// nestedBlocksPayload is input of size bytes that opens depth blocks inside one another, each claiming as many items
// as the input left could hold, and then ends in an invalid varint.
func nestedBlocksPayload(size, depth, itemSize int, itemPrefix []byte) []byte {
	const maxCountSize = 4
	data := make([]byte, 0, size)
	for range depth {
		data = binary.AppendVarint(data, int64((size-len(data)-maxCountSize)/itemSize))
		data = append(data, itemPrefix...)
	}
	return append(data, bytes.Repeat([]byte{0x80}, size-len(data))...)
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
	const (
		arraySchema = `{"type":"record","name":"N","fields":[{"name":"children","type":{"type":"array","items":"N"}}]}`
		mapSchema   = `{"type":"record","name":"N","fields":[{"name":"children","type":{"type":"map","values":"N"}}]}`
	)
	arrays := nestedBlocksPayload(60_000, 5_000, 1, nil)
	maps := nestedBlocksPayload(60_000, 5_000, 3, []byte{0x02, '1'})

	tests := []struct {
		name     string
		schema   string
		newTyped func() any
		data     []byte
	}{
		{name: "arrays", schema: arraySchema, newTyped: func() any { return &arrayNode{} }, data: arrays},
		{name: "maps", schema: mapSchema, newTyped: func() any { return &mapNode{} }, data: maps},
		{name: "maps with text keys", schema: mapSchema, newTyped: func() any { return &textMapNode{} }, data: maps},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema := avro.MustParse(test.schema)

			var outcomes []decodeOutcome
			allocated := allocatedBytes(func() {
				outcomes = decodeAllWays(avro.DefaultConfig, schema, test.newTyped, test.data)
			})

			for _, o := range outcomes {
				assert.Error(t, o.err, o.way)
			}
			assert.Less(t, allocated, uint64(64<<20))
		})
	}
}

func TestDecoder_DefaultsInsideABlockAreNotCheckedAgainstItsInput(t *testing.T) {
	defer ConfigTeardown()

	writer := avro.MustParse(`{"type":"array","items":{"type":"record","name":"R","fields":[{"name":"a","type":"long"}]}}`)
	reader := avro.MustParse(`{"type":"array","items":{"type":"record","name":"R","fields":[
		{"name":"a","type":"long"},
		{"name":"b","type":{"type":"array","items":"long"},"default":[1,2]}
	]}}`)
	resolved, err := avro.NewSchemaCompatibility().Resolve(reader, writer)
	require.NoError(t, err)

	type item struct {
		A int64   `avro:"a"`
		B []int64 `avro:"b"`
	}
	data, err := avro.Marshal(writer, make([]item, 100))
	require.NoError(t, err)

	var got []item
	err = avro.Unmarshal(resolved, data, &got)

	require.NoError(t, err)
	require.Len(t, got, 100)
	assert.Equal(t, item{B: []int64{1, 2}}, got[0])
}

func TestDecoder_NestedBlocksOfValidDataDecodeEveryWay(t *testing.T) {
	defer ConfigTeardown()

	arrays := make([][]int64, 100)
	maps := make(map[string]map[string]int64, 100)
	for i := range arrays {
		arrays[i] = []int64{1, 2, 3}
		maps[strconv.Itoa(i)] = map[string]int64{"1": 1}
	}

	tests := []struct {
		name     string
		schema   string
		value    any
		newTyped func() any
	}{
		{
			name:   "arrays",
			schema: recordOfFields(`{"name":"v","type":{"type":"array","items":{"type":"array","items":"long"}}}`),
			value:  arrays,
			newTyped: func() any {
				return &struct {
					V [][]int64 `avro:"v"`
				}{}
			},
		},
		{
			name:   "maps",
			schema: recordOfFields(`{"name":"v","type":{"type":"map","values":{"type":"map","values":"long"}}}`),
			value:  maps,
			newTyped: func() any {
				return &struct {
					V map[string]map[string]int64 `avro:"v"`
				}{}
			},
		},
		{
			name:   "maps with text keys",
			schema: recordOfFields(`{"name":"v","type":{"type":"map","values":{"type":"map","values":"long"}}}`),
			value:  maps,
			newTyped: func() any {
				return &struct {
					V map[*textUnmarshallerInt]map[*textUnmarshallerInt]int64 `avro:"v"`
				}{}
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema := avro.MustParse(test.schema)
			data, err := largeBlock().Marshal(schema, map[string]any{"id": 1, "v": test.value})
			require.NoError(t, err)

			for _, o := range decodeAllWays(avro.DefaultConfig, schema, test.newTyped, data) {
				assert.NoError(t, o.err, o.way)
			}
		})
	}
}
