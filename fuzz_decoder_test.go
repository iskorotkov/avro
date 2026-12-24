package avro_test

import (
	"fmt"
	"io"
	"reflect"
	"slices"
	"testing"

	"github.com/iskorotkov/avro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const fuzzDecoderSchema = `{
	"type": "record",
	"name": "FuzzRecord",
	"namespace": "fuzz",
	"fields": [
		{"name": "i",  "type": "int"},
		{"name": "l",  "type": "long"},
		{"name": "f",  "type": "float"},
		{"name": "d",  "type": "double"},
		{"name": "b",  "type": "boolean"},
		{"name": "s",  "type": "string"},
		{"name": "by", "type": "bytes"},
		{"name": "u",  "type": ["null", "int", "string"]},
		{"name": "a",  "type": {"type": "array", "items": "long"}},
		{"name": "m",  "type": {"type": "map",   "values": "string"}},
		{"name": "e",  "type": {"type": "enum",  "name": "E", "symbols": ["A", "B", "C"]}},
		{"name": "x",  "type": {"type": "fixed", "name": "F", "size": 4}}
	]
}`

type fuzzRecord struct {
	I  int32             `avro:"i"`
	L  int64             `avro:"l"`
	F  float32           `avro:"f"`
	D  float64           `avro:"d"`
	B  bool              `avro:"b"`
	S  string            `avro:"s"`
	By []byte            `avro:"by"`
	U  any               `avro:"u"`
	A  []int64           `avro:"a"`
	M  map[string]string `avro:"m"`
	E  string            `avro:"e"`
	X  [4]byte           `avro:"x"`
}

const fuzzTreeSchema = `{
	"type": "record",
	"name": "Tree",
	"namespace": "fuzz",
	"fields": [
		{"name": "v",        "type": "long"},
		{"name": "children", "type": {"type": "array", "items": "Tree"}},
		{"name": "next",     "type": ["null", "Tree"]}
	]
}`

type fuzzTree struct {
	V        int64      `avro:"v"`
	Children []fuzzTree `avro:"children"`
	Next     *fuzzTree  `avro:"next"`
}

func FuzzDecoder(f *testing.F) {
	fuzzDecoder(f, fuzzLimitedConfig(), fuzzRecordTarget())
}

func FuzzDecoderDefaultConfig(f *testing.F) {
	fuzzDecoder(f, avro.Config{}, fuzzRecordTarget())
}

func FuzzDecoderRecursive(f *testing.F) {
	fuzzDecoder(f, fuzzLimitedConfig(), fuzzTreeTarget())
}

func TestDecoder_EveryTruncationReturnsUnexpectedEOF(t *testing.T) {
	defer ConfigTeardown()

	for name, target := range fuzzTargets() {
		t.Run(name, func(t *testing.T) {
			for _, seed := range target.seeds {
				data, err := avro.Marshal(target.schema, seed)
				require.NoError(t, err)

				for n := 1; n < len(data); n++ {
					for _, o := range decodeAllWays(avro.DefaultConfig, target.schema, target.newTyped, data[:n]) {
						assert.ErrorIsf(t, o.err, io.ErrUnexpectedEOF, "prefix of %d/%d bytes decoded by %s", n, len(data), o.way)
						assert.NotErrorIsf(t, o.err, io.EOF, "prefix of %d/%d bytes decoded by %s", n, len(data), o.way)
					}
				}
			}
		})
	}
}

func TestDecoder_EveryCorruptedByteDecodesAlikeEveryWay(t *testing.T) {
	defer ConfigTeardown()

	for name, target := range fuzzTargets() {
		t.Run(name, func(t *testing.T) {
			for _, seed := range target.seeds {
				data, err := avro.Marshal(target.schema, seed)
				require.NoError(t, err)

				for i, b := range data {
					for _, corrupted := range []byte{0x00, 0x06, 0x7e, 0x7f, 0x80, 0xff, b ^ 0x01} {
						mutated := slices.Clone(data)
						mutated[i] = corrupted
						checkDecodeAgreement(t, avro.DefaultConfig, target, decodeAllWays(avro.DefaultConfig, target.schema, target.newTyped, mutated))
					}
				}
			}
		})
	}
}

// fuzzTarget is a schema with seed values and the typed Go value its data decodes into.
type fuzzTarget struct {
	schema   avro.Schema
	seeds    []any
	newTyped func() any
}

func fuzzTargets() map[string]fuzzTarget {
	return map[string]fuzzTarget{"record": fuzzRecordTarget(), "recursive": fuzzTreeTarget()}
}

func fuzzRecordTarget() fuzzTarget {
	return fuzzTarget{schema: avro.MustParse(fuzzDecoderSchema), newTyped: newOf[fuzzRecord], seeds: []any{
		fuzzRecord{E: "A"},
		fuzzRecord{
			I: 1, L: 2, F: 3, D: 4, B: true, S: "hello",
			By: []byte{0x00, 0x01}, U: map[string]any{"int": int32(7)},
			A: []int64{1, 2, 3}, M: map[string]string{"k": "v"},
			E: "A", X: [4]byte{1, 2, 3, 4},
		},
		fuzzRecord{
			I: -1 << 30, L: -1 << 60, F: -1.5, D: -2.5, B: false,
			S: "", By: nil, U: nil, A: nil, M: nil,
			E: "C", X: [4]byte{},
		},
		// Index varints with bits above 32, which a corrupted length makes the union and the enum read.
		fuzzRecord{By: []byte{0x80, 0x80, 0x80, 0x80, 0x10}, E: "A"},
		fuzzRecord{By: []byte{0x00, 0x00, 0x00, 0x80, 0x80, 0x80, 0x80, 0x10}, E: "A"},
	}}
}

func fuzzTreeTarget() fuzzTarget {
	return fuzzTarget{schema: avro.MustParse(fuzzTreeSchema), newTyped: newOf[fuzzTree], seeds: []any{
		fuzzTree{},
		fuzzTree{V: 1, Children: []fuzzTree{{V: 2}, {V: 3, Next: &fuzzTree{V: 4}}}},
		fuzzTree{V: -1, Next: &fuzzTree{Next: &fuzzTree{Children: []fuzzTree{{}}}}},
	}}
}

func fuzzLimitedConfig() avro.Config {
	return avro.Config{
		MaxByteSliceSize:  1 << 20,
		MaxSliceAllocSize: 1 << 22,
		MaxMapAllocSize:   1 << 20,
		MaxDepth:          64,
	}
}

func fuzzDecoder(f *testing.F, cfg avro.Config, target fuzzTarget) {
	f.Helper()

	api := cfg.Freeze()
	for _, s := range target.seeds {
		data, err := api.Marshal(target.schema, s)
		if err != nil {
			f.Fatalf("marshal seed: %v", err)
		}
		f.Add(data)
	}
	f.Add([]byte{})
	f.Add([]byte{0xff})

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 1<<24 {
			return
		}
		checkDecodeAgreement(t, api, target, decodeAllWays(api, target.schema, target.newTyped, data))
	})
}

// checkDecodeAgreement checks that all decode paths agree on success and that successful values re-encode identically.
func checkDecodeAgreement(t *testing.T, api avro.API, target fuzzTarget, outcomes []decodeOutcome) {
	t.Helper()

	// Skipping trusts block byte sizes that decoders ignore, so it is only checked on canonical bytes below.
	decoded := slices.DeleteFunc(slices.Clone(outcomes), func(o decodeOutcome) bool { return o.way == "skip" })
	for _, o := range decoded[1:] {
		if (o.err == nil) != (decoded[0].err == nil) {
			t.Fatalf("%s error %v disagrees with %s error %v", o.way, o.err, decoded[0].way, decoded[0].err)
		}
	}
	if decoded[0].err != nil {
		return
	}
	want := reencode(t, api, target.schema, decoded[0])
	for _, o := range decoded[1:] {
		if got := reencode(t, api, target.schema, o); got.value != want.value {
			t.Fatalf("%s re-encodes to %s, %s to %s", o.way, got.value, decoded[0].way, want.value)
		}
	}

	// Re-encoding is canonical up to map order, so decoding it again must re-encode to the same value.
	again := target.newTyped()
	if err := api.Unmarshal(target.schema, want.data, again); err != nil {
		t.Fatalf("decode re-encoded %x: %v", want.data, err)
	}
	if got := reencode(t, api, target.schema, decodeOutcome{way: "round trip", value: again}); got.value != want.value {
		t.Fatalf("round trip re-encodes to %s, want %s", got.value, want.value)
	}
	if target.schema.Type() != avro.Record {
		return
	}
	if err := api.Unmarshal(target.schema, want.data, &struct{}{}); err != nil {
		t.Fatalf("skip re-encoded %x: %v", want.data, err)
	}
}

// reencoding is re-encoded data with a printed form that, unlike the bytes, does not depend on map iteration order.
type reencoding struct {
	data  []byte
	value string
}

func reencode(t *testing.T, api avro.API, schema avro.Schema, o decodeOutcome) reencoding {
	t.Helper()

	// Marshal reads a pointer to a nil pointer or interface as a nil pointer, so the pointed-to value is encoded.
	v := o.value
	if rv := reflect.ValueOf(v); rv.Kind() == reflect.Pointer && !rv.IsNil() {
		v = rv.Elem().Interface()
	}
	data, err := api.Marshal(schema, v)
	if err != nil {
		t.Fatalf("re-encode %s value: %v", o.way, err)
	}
	var generic any
	if err = api.Unmarshal(schema, data, &generic); err != nil {
		t.Fatalf("decode %s re-encoding %x: %v", o.way, data, err)
	}
	return reencoding{data: data, value: fmt.Sprintf("%#v", generic)}
}
