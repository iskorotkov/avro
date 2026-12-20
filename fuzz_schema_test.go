package avro_test

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/iskorotkov/avro/v2"
)

func FuzzSchemaParse(f *testing.F) {
	defer ConfigTeardown()

	seeds := []string{
		`"null"`,
		`"int"`,
		`"string"`,
		`{"type":"int"}`,
		`{"type":"bytes","logicalType":"decimal","precision":4,"scale":2}`,
		`{"type":"long","logicalType":"timestamp-micros"}`,
		`{"type":"fixed","name":"F","size":12,"logicalType":"duration"}`,
		`{"type":"enum","name":"E","symbols":["A","B","C"],"default":"A"}`,
		`{"type":"array","items":"long"}`,
		`{"type":"map","values":"string"}`,
		`["null","int","string"]`,
		`{"type":"record","name":"R","fields":[
			{"name":"a","type":"long"},
			{"name":"b","type":["null","string"],"default":null},
			{"name":"c","type":{"type":"array","items":"int"},"default":[]}
		]}`,
		`{"type":"record","name":"Tree","fields":[
			{"name":"v","type":"int"},
			{"name":"next","type":["null","Tree"],"default":null}
		]}`,
	}
	for _, s := range seeds {
		f.Add([]byte(s))
	}
	f.Add([]byte(""))
	f.Add([]byte("{"))

	// Decoding with every parsed schema checks that no schema makes building or running a decoder slow or crash.
	// Caching would keep a decoder for every schema the fuzzer tries.
	api := avro.Config{DisableCaching: true}.Freeze()
	payloads := [][]byte{nil, {0x00}, bytes.Repeat([]byte{0x02}, 8)}

	f.Fuzz(func(_ *testing.T, data []byte) {
		if len(data) > 1<<24 {
			return
		}
		schema, err := avro.ParseBytes(data)
		if err != nil {
			return
		}
		for _, payload := range payloads {
			r := avro.NewReader(nil, 0, avro.WithReaderConfig(api)).Reset(payload)
			r.ReadNext(schema)
			var v any
			_ = api.Unmarshal(schema, payload, &v)
		}
	})
}

func FuzzDecoderMemory(f *testing.F) {
	nulls := make([]string, 100)
	for i := range nulls {
		nulls[i] = fmt.Sprintf(`{"name":"n%d","type":"null"}`, i)
	}
	nullRecord := `{"type":"record","name":"Z","fields":[` + strings.Join(nulls, ",") + `]}`
	million := []byte{0x80, 0x80, 0x80, 0x01}

	f.Add(`{"type":"array","items":`+nullRecord+`}`, append(slices.Clone(million), 0x00))
	f.Add(`{"type":"array","items":["null",`+nullRecord+`]}`, append(append(slices.Clone(million), bytes.Repeat([]byte{0x02}, 64)...), 0x00))
	f.Add(`{"type":"map","values":`+nullRecord+`}`, append(slices.Clone(million), 0x02, 'k'))
	f.Add(`{"type":"fixed","name":"F","size":1073741824}`, []byte{0x01})
	f.Add(avro.DAGSchema(16, `"null"`), []byte{})
	f.Add(`{"type":"record","name":"S","fields":[{"name":"d","type":`+avro.DAGSchema(8, `"null"`)+`},{"name":"s","type":"S"}]}`, []byte{})
	f.Add(`{"type":"record","name":"R","fields":[{"name":"a","type":"long"},{"name":"b","type":{"type":"array","items":"string"}}]}`, []byte{0x02, 0x04, 0x02, 'x', 0x02, 'y', 0x00})

	// Decoding must use memory in step with its input and schema: a few bytes may not build much more.
	api := avro.Config{DisableCaching: true, MaxValuesWithoutInput: 1024}.Freeze()

	f.Fuzz(func(t *testing.T, schemaJSON string, payload []byte) {
		if len(schemaJSON) > 1<<16 || len(payload) > 1<<16 {
			return
		}
		schema, err := avro.Parse(schemaJSON)
		if err != nil {
			return
		}

		allocated := allocatedBytes(func() {
			r := avro.NewReader(nil, 0, avro.WithReaderConfig(api)).Reset(payload)
			r.ReadNext(schema)
			var v any
			_ = api.Unmarshal(schema, payload, &v)
		})

		limit := uint64(4<<20 + 4<<10*(len(schemaJSON)+len(payload)))
		if allocated > limit {
			t.Fatalf("decoding %d bytes with a %d byte schema allocated %d bytes, over %d", len(payload), len(schemaJSON), allocated, limit)
		}
	})
}
