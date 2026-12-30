package avro_test

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"testing"

	"github.com/iskorotkov/avro/v2"
)

type Superhero struct {
	ID            int           `avro:"id"`
	AffiliationID int           `avro:"affiliation_id"`
	Name          string        `avro:"name"`
	Life          float32       `avro:"life"`
	Energy        float32       `avro:"energy"`
	Powers        []*Superpower `avro:"powers"`
}

type Superpower struct {
	ID      int     `avro:"id"`
	Name    string  `avro:"name"`
	Damage  float32 `avro:"damage"`
	Energy  float32 `avro:"energy"`
	Passive bool    `avro:"passive"`
}

type PartialSuperhero struct {
	ID            int     `avro:"id"`
	AffiliationID int     `avro:"affiliation_id"`
	Name          string  `avro:"name"`
	Life          float32 `avro:"life"`
	Energy        float32 `avro:"energy"`
}

func BenchmarkSuperheroDecode(b *testing.B) {
	data, err := os.ReadFile("testdata/superhero.bin")
	if err != nil {
		panic(err)
	}

	schema, err := avro.ParseFiles("testdata/superhero.avsc")
	if err != nil {
		panic(err)
	}

	super := &Superhero{}

	b.ReportAllocs()

	for b.Loop() {
		_ = avro.Unmarshal(schema, data, super)
	}
}

func BenchmarkSuperheroEncode(b *testing.B) {
	schema, err := avro.ParseFiles("testdata/superhero.avsc")
	if err != nil {
		panic(err)
	}

	super := &Superhero{
		ID:            234765,
		AffiliationID: 9867,
		Name:          "Wolverine",
		Life:          85.25,
		Energy:        32.75,
		Powers: []*Superpower{
			{ID: 2345, Name: "Bone Claws", Damage: 5, Energy: 1.15, Passive: false},
			{ID: 2346, Name: "Regeneration", Damage: -2, Energy: 0.55, Passive: true},
			{ID: 2347, Name: "Adamant skeleton", Damage: -10, Energy: 0, Passive: true},
		},
	}

	b.ReportAllocs()

	for b.Loop() {
		_, _ = avro.Marshal(schema, super)
	}
}

func BenchmarkPartialSuperheroDecode(b *testing.B) {
	data, err := os.ReadFile("testdata/superhero.bin")
	if err != nil {
		panic(err)
	}

	schema, err := avro.ParseFiles("testdata/superhero.avsc")
	if err != nil {
		panic(err)
	}

	super := &PartialSuperhero{}

	b.ReportAllocs()

	for b.Loop() {
		_ = avro.Unmarshal(schema, data, super)
	}
}

func BenchmarkSuperheroGenericDecode(b *testing.B) {
	data, err := os.ReadFile("testdata/superhero.bin")
	if err != nil {
		panic(err)
	}

	schema, err := avro.ParseFiles("testdata/superhero.avsc")
	if err != nil {
		panic(err)
	}

	b.ReportAllocs()

	for b.Loop() {
		var m any
		_ = avro.Unmarshal(schema, data, &m)
	}
}

func BenchmarkSuperheroReadNext(b *testing.B) {
	data, err := os.ReadFile("testdata/superhero.bin")
	if err != nil {
		panic(err)
	}

	schema, err := avro.ParseFiles("testdata/superhero.avsc")
	if err != nil {
		panic(err)
	}

	r := avro.NewReader(nil, 0)

	b.ReportAllocs()

	for b.Loop() {
		_ = r.Reset(data).ReadNext(schema)
	}
}

func BenchmarkSuperheroGenericEncode(b *testing.B) {
	schema, err := avro.ParseFiles("testdata/superhero.avsc")
	if err != nil {
		panic(err)
	}

	super := map[string]any{
		"id":             234765,
		"affiliation_id": 9867,
		"name":           "Wolverine",
		"life":           float32(85.25),
		"energy":         float32(32.75),
		"powers": []map[string]any{
			{"id": 2345, "name": "Bone Claws", "damage": float32(5), "energy": float32(1.15), "passive": false},
			{"id": 2346, "name": "Regeneration", "damage": float32(-2), "energy": float32(0.55), "passive": true},
			{"id": 2347, "name": "Adamant skeleton", "damage": float32(-10), "energy": float32(0), "passive": true},
		},
	}

	if _, err = avro.Marshal(schema, super); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()

	for b.Loop() {
		_, _ = avro.Marshal(schema, super)
	}
}

func BenchmarkSuperheroWriteFlush(b *testing.B) {
	schema, err := avro.ParseFiles("testdata/superhero.avsc")
	if err != nil {
		panic(err)
	}

	super := &Superhero{
		ID:            234765,
		AffiliationID: 9867,
		Name:          "Wolverine",
		Life:          85.25,
		Energy:        32.75,
		Powers: []*Superpower{
			{ID: 2345, Name: "Bone Claws", Damage: 5, Energy: 1.15, Passive: false},
			{ID: 2346, Name: "Regeneration", Damage: -2, Energy: 0.55, Passive: true},
			{ID: 2347, Name: "Adamant skeleton", Damage: -10, Energy: 0, Passive: true},
		},
	}

	b.ReportAllocs()

	w := avro.NewWriter(io.Discard, 128)
	for b.Loop() {
		w.WriteVal(schema, super)
		_ = w.Flush()
	}
}

func largeSuperhero(nPowers int) *Superhero {
	powers := make([]*Superpower, nPowers)
	for i := range nPowers {
		powers[i] = &Superpower{
			ID:      i,
			Name:    fmt.Sprintf("Power-%04d-of-the-universe", i),
			Damage:  float32(i) * 1.5,
			Energy:  float32(i) * 0.3,
			Passive: i%2 == 0,
		}
	}
	return &Superhero{
		ID:            234765,
		AffiliationID: 9867,
		Name:          "Wolverine",
		Life:          85.25,
		Energy:        32.75,
		Powers:        powers,
	}
}

type Entry struct {
	Key   string  `avro:"key"`
	Value int64   `avro:"value"`
	Score float64 `avro:"score"`
}

type MapBench struct {
	Tags    map[string]string  `avro:"tags"`
	Metrics map[string]float64 `avro:"metrics"`
	Nested  map[string]*Entry  `avro:"nested"`
}

func makeMapBench(n int) *MapBench {
	m := &MapBench{
		Tags:    make(map[string]string, n),
		Metrics: make(map[string]float64, n),
		Nested:  make(map[string]*Entry, n),
	}
	for i := range n {
		k := fmt.Sprintf("key-%04d", i)
		m.Tags[k] = fmt.Sprintf("value-%04d", i)
		m.Metrics[k] = float64(i) * 1.5
		m.Nested[k] = &Entry{Key: k, Value: int64(i), Score: float64(i) * 0.3}
	}
	return m
}

func BenchmarkMapDecode(b *testing.B) {
	schema, err := avro.ParseFiles("testdata/mapbench.avsc")
	if err != nil {
		b.Fatal(err)
	}

	for _, n := range []int{10, 50, 200} {
		data, err := avro.Marshal(schema, makeMapBench(n))
		if err != nil {
			b.Fatal(err)
		}

		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				var m MapBench
				_ = avro.Unmarshal(schema, data, &m)
			}
		})
	}
}

func BenchmarkMapGenericDecode(b *testing.B) {
	schema, err := avro.ParseFiles("testdata/mapbench.avsc")
	if err != nil {
		b.Fatal(err)
	}

	for _, n := range []int{10, 50, 200} {
		data, err := avro.Marshal(schema, makeMapBench(n))
		if err != nil {
			b.Fatal(err)
		}

		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				var m any
				_ = avro.Unmarshal(schema, data, &m)
			}
		})
	}
}

func BenchmarkDecodeSlabSize(b *testing.B) {
	schema, err := avro.ParseFiles("testdata/superhero.avsc")
	if err != nil {
		b.Fatal(err)
	}

	data, err := avro.Marshal(schema, largeSuperhero(100))
	if err != nil {
		b.Fatal(err)
	}

	for _, size := range []int{128, 512, 1024, 4096} {
		b.Run(fmt.Sprintf("%d", size), func(b *testing.B) {
			api := avro.Config{SlabSize: size}.Freeze()
			super := &Superhero{}

			b.ReportAllocs()

			for b.Loop() {
				_ = api.Unmarshal(schema, data, super)
			}
		})
	}
}

func BenchmarkEncodeWriteBufSize(b *testing.B) {
	schema, err := avro.ParseFiles("testdata/superhero.avsc")
	if err != nil {
		b.Fatal(err)
	}

	super := largeSuperhero(100)

	for _, size := range []int{128, 512, 1024, 4096} {
		b.Run(fmt.Sprintf("%d", size), func(b *testing.B) {
			api := avro.Config{WriteBufSize: size}.Freeze()

			b.ReportAllocs()

			enc := api.NewEncoder(schema, io.Discard)
			for b.Loop() {
				_ = enc.Encode(super)
			}
		})
	}
}

func BenchmarkDecodeReadBufSize(b *testing.B) {
	schema, err := avro.ParseFiles("testdata/superhero.avsc")
	if err != nil {
		b.Fatal(err)
	}

	data, err := avro.Marshal(schema, largeSuperhero(100))
	if err != nil {
		b.Fatal(err)
	}

	for _, size := range []int{128, 512, 1024, 4096} {
		b.Run(fmt.Sprintf("%d", size), func(b *testing.B) {
			api := avro.Config{ReadBufSize: size}.Freeze()
			super := &Superhero{}

			b.ReportAllocs()

			for b.Loop() {
				r := bytes.NewReader(data)
				dec := api.NewDecoder(schema, r)
				_ = dec.Decode(super)
			}
		})
	}
}

func BenchmarkNullableUnionPtrDecode(b *testing.B) {
	schema := avro.MustParse(`["null","long"]`)
	data, err := avro.Marshal(schema, int64(42))
	if err != nil {
		b.Fatal(err)
	}

	var got *int64

	b.ReportAllocs()
	b.SetBytes(int64(len(data)))

	for b.Loop() {
		_ = avro.Unmarshal(schema, data, &got)
	}
}

func BenchmarkNullableUnionSliceDecode(b *testing.B) {
	schema := avro.MustParse(`["null","bytes"]`)
	data, err := avro.Marshal(schema, []byte("hello"))
	if err != nil {
		b.Fatal(err)
	}

	var got []byte

	b.ReportAllocs()
	b.SetBytes(int64(len(data)))

	for b.Loop() {
		_ = avro.Unmarshal(schema, data, &got)
	}
}

func BenchmarkSkipUnionRecordDecode(b *testing.B) {
	schema := avro.MustParse(`{"type":"record","name":"R","fields":[
		{"name":"u","type":["null",{"type":"record","name":"P","fields":[
			{"name":"a","type":"int"},{"name":"b","type":"string"},{"name":"c","type":{"type":"array","items":"long"}}]}]},
		{"name":"z","type":"string"}]}`)
	value := map[string]any{
		"u": map[string]any{"P": map[string]any{"a": 1, "b": "hello", "c": []int64{1, 2, 3}}},
		"z": "ok",
	}

	benchmarkSkipDecode(b, schema, value)
}

func BenchmarkSkipRecursiveUnionDecode(b *testing.B) {
	schema := avro.MustParse(`{"type":"record","name":"R","fields":[
		{"name":"head","type":["null",{"type":"record","name":"N","fields":[
			{"name":"v","type":"string"},{"name":"next","type":["null","N"]}]}]},
		{"name":"z","type":"string"}]}`)

	var node any
	for range 10 {
		var next any
		if node != nil {
			next = map[string]any{"N": node}
		}
		node = map[string]any{"v": "x", "next": next}
	}

	benchmarkSkipDecode(b, schema, map[string]any{"head": map[string]any{"N": node}, "z": "ok"})
}

func benchmarkSkipDecode(b *testing.B, schema avro.Schema, value any) {
	b.Helper()

	data, err := avro.Marshal(schema, value)
	if err != nil {
		b.Fatal(err)
	}

	var got struct {
		Z string `avro:"z"`
	}

	b.ReportAllocs()
	b.SetBytes(int64(len(data)))

	for b.Loop() {
		_ = avro.Unmarshal(schema, data, &got)
	}
}

func BenchmarkRecursiveRecordDecode(b *testing.B) {
	schema := avro.MustParse(`{"type":"record","name":"N","fields":[{"name":"v","type":"long"},{"name":"next","type":["null","N"]}]}`)
	type node struct {
		V    int64 `avro:"v"`
		Next *node `avro:"next"`
	}
	data := append(bytes.Repeat([]byte{0x02, 0x02}, 99), 0x02, 0x00)
	if err := avro.Unmarshal(schema, data, &node{}); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()

	for b.Loop() {
		var got node
		_ = avro.Unmarshal(schema, data, &got)
	}
}

func BenchmarkRecursiveArrayDecode(b *testing.B) {
	schema := avro.MustParse(`{"type":"record","name":"N","fields":[
		{"name":"v","type":"long"},{"name":"children","type":{"type":"array","items":"N"}}]}`)
	type node struct {
		V        int64  `avro:"v"`
		Children []node `avro:"children"`
	}
	tree := node{V: 1}
	for range 5 {
		tree = node{V: 1, Children: []node{tree, tree, tree}}
	}
	data, err := avro.Marshal(schema, tree)
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.SetBytes(int64(len(data)))

	for b.Loop() {
		var got node
		_ = avro.Unmarshal(schema, data, &got)
	}
}

func BenchmarkResolvedRecordDecode(b *testing.B) {
	writer := avro.MustParse(`{"type":"record","name":"R","fields":[
		{"name":"a","type":"int"},{"name":"dropped","type":"string"},{"name":"b","type":"string"}]}`)
	reader := avro.MustParse(`{"type":"record","name":"R","fields":[
		{"name":"b","type":"string"},{"name":"a","type":"long"},{"name":"added","type":"string","default":"x"}]}`)
	schema, err := avro.NewSchemaCompatibility().Resolve(reader, writer)
	if err != nil {
		b.Fatal(err)
	}
	data, err := avro.Marshal(writer, map[string]any{"a": 1, "dropped": "gone", "b": "kept"})
	if err != nil {
		b.Fatal(err)
	}
	var got struct {
		A     int64  `avro:"a"`
		B     string `avro:"b"`
		Added string `avro:"added"`
	}
	if err := avro.Unmarshal(schema, data, &got); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.SetBytes(int64(len(data)))

	for b.Loop() {
		_ = avro.Unmarshal(schema, data, &got)
	}
}

func BenchmarkRecursiveReadNext(b *testing.B) {
	schema := chainedMetaSchema()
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

func BenchmarkLargeBlockDecode(b *testing.B) {
	for _, bench := range largeBlockCases() {
		b.Run(bench.name, func(b *testing.B) {
			schema := avro.MustParse(bench.schema)
			data, err := largeBlock().Marshal(schema, bench.value)
			if err != nil {
				b.Fatal(err)
			}

			b.ReportAllocs()

			for b.Loop() {
				_ = avro.Unmarshal(schema, data, bench.newTyped())
			}
		})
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
