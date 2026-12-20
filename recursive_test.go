package avro_test

import (
	"bytes"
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
		wantErr bool
	}{
		{name: "default allows 10000 levels", cfg: avro.Config{}, nodes: 10_000},
		{name: "default rejects 10001 levels", cfg: avro.Config{}, nodes: 10_001, wantErr: true},
		{name: "configured limit allows its depth", cfg: avro.Config{MaxDepth: 5}, nodes: 5},
		{name: "configured limit rejects one more level", cfg: avro.Config{MaxDepth: 5}, nodes: 6, wantErr: true},
		{name: "negative limit turns the check off", cfg: avro.Config{MaxDepth: -1}, nodes: 20_000},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			for _, o := range linkedListOutcomes(test.cfg, test.nodes) {
				if !test.wantErr {
					assert.NoError(t, o.err, o.way)
					continue
				}
				assert.ErrorIs(t, o.err, avro.ErrMaxDepth, o.way)
			}
		})
	}
}

func TestMarshal_DeepValueReturnsErrMaxDepth(t *testing.T) {
	defer ConfigTeardown()

	api := avro.Config{MaxDepth: 3}.Freeze()
	const genericSchema = `{"type":"record","name":"M","fields":[{"name":"m","type":{"type":"map","values":["null","M"]}}]}`

	node := &linkedNode{}
	node.Next = node
	inner := map[string]any{}
	cyclic := map[string]any{"m": inner}
	inner["self"] = map[string]any{"M": cyclic}
	// Six records nest one inside another without a cycle.
	deep := map[string]any{"m": map[string]any{}}
	for range 5 {
		deep = map[string]any{"m": map[string]any{"next": map[string]any{"M": deep}}}
	}

	tests := []struct {
		name   string
		schema string
		value  any
	}{
		{name: "cyclic struct", schema: linkedListSchema, value: node},
		{name: "cyclic generic map", schema: genericSchema, value: cyclic},
		{name: "deep generic map", schema: genericSchema, value: deep},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := api.Marshal(avro.MustParse(test.schema), test.value)

			require.ErrorIs(t, err, avro.ErrMaxDepth)
		})
	}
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

const metaListSchema = `{"type":"record","name":"MN","fields":[
	{"name":"meta","type":{"type":"record","name":"Meta","fields":[{"name":"x","type":"int"}]}},
	{"name":"next","type":["null","MN"]}
]}`

type metaNode struct {
	Meta struct {
		X int `avro:"x"`
	} `avro:"meta"`
	Next *metaNode `avro:"next"`
}

// metaListPayload encodes a list of n nodes of metaListSchema with zero meta values.
func metaListPayload(n int) []byte {
	return append(bytes.Repeat([]byte{0x00, 0x02}, n-1), 0x00, 0x00)
}

// metaList builds a list of n nodes of metaListSchema.
func metaList(n int) *metaNode {
	node := &metaNode{}
	for range n - 1 {
		node = &metaNode{Next: node}
	}
	return node
}

func TestEncoderDecoder_MaxDepthCountsOnlyRecursiveRecords(t *testing.T) {
	defer ConfigTeardown()

	// Every node also holds a Meta record, which cannot contain itself and so does not count.
	schema := avro.MustParse(metaListSchema)
	api := avro.Config{MaxDepth: 2}.Freeze()

	tests := []struct {
		name    string
		nodes   int
		wantErr bool
	}{
		{name: "at the limit", nodes: 2},
		{name: "over the limit", nodes: 3, wantErr: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, encodeErr := api.Marshal(schema, metaList(test.nodes))
			outcomes := append(
				decodeAllWays(api, schema, func() any { return &metaNode{} }, metaListPayload(test.nodes)),
				decodeOutcome{way: "encode", err: encodeErr},
			)

			for _, o := range outcomes {
				if test.wantErr {
					assert.ErrorIs(t, o.err, avro.ErrMaxDepth, o.way)
					continue
				}
				assert.NoError(t, o.err, o.way)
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
