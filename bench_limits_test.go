package avro_test

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/iskorotkov/avro/v2"
)

type benchListNode struct {
	V    int64          `avro:"v"`
	Next *benchListNode `avro:"next"`
}

func BenchmarkRecursiveRecordDecode(b *testing.B) {
	schema := avro.MustParse(`{"type":"record","name":"N","fields":[{"name":"v","type":"long"},{"name":"next","type":["null","N"]}]}`)
	// A 100-node list: each node is a value followed by the union branch of its successor.
	data := append(bytes.Repeat([]byte{0x02, 0x02}, 99), 0x02, 0x00)
	if err := avro.Unmarshal(schema, data, &benchListNode{}); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()

	for b.Loop() {
		var got benchListNode
		_ = avro.Unmarshal(schema, data, &got)
	}
}

// chainedMetaSchema is a recursive list whose nodes carry a chain of 20 nested record types.
func chainedMetaSchema() avro.Schema {
	meta := `{"type":"record","name":"M0","fields":[{"name":"v","type":"long"}]}`
	for i := 1; i < 20; i++ {
		meta = fmt.Sprintf(`{"type":"record","name":"M%d","fields":[{"name":"m","type":%s}]}`, i, meta)
	}
	return avro.MustParse(`{"type":"record","name":"N","fields":[{"name":"meta","type":` + meta + `},{"name":"next","type":["null","N"]}]}`)
}

func BenchmarkRecursiveReadNext(b *testing.B) {
	schema := chainedMetaSchema()
	// A 100-node list: each node is its meta value followed by the union branch of its successor.
	data := append(bytes.Repeat([]byte{0x02, 0x02}, 99), 0x02, 0x00)
	r := avro.NewReader(nil, 0)
	if _ = r.Reset(data).ReadNext(schema); r.Error != nil {
		b.Fatal(r.Error)
	}

	b.ReportAllocs()

	for b.Loop() {
		_ = r.Reset(data).ReadNext(schema)
	}
}
