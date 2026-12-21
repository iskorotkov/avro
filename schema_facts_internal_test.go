package avro

import (
	"fmt"
	"math"
	"math/rand/v2"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSchemaFacts_FinishOnLargeSchemas(t *testing.T) {
	// Each shape made an earlier version of the analysis take time exponential or quadratic in its size.
	tests := []struct {
		name   string
		schema string
	}{
		{name: "DAG of 64 levels", schema: DAGSchema(64, `"long"`)},
		{name: "two linked records per level, 300 levels", schema: layeredCycleSchema(300)},
		{name: "chain of 2000 records", schema: chainSchema(2000)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cache := &SchemaCache{}
			parsed, err := ParseWithCache(test.schema, "", cache)
			require.NoError(t, err)

			finishWithin(t, func() recordFacts { return factsOf(parsed.(*RecordSchema)) })
		})
	}
}

func TestSchemaFacts_MatchTheSchemaOnRandomSchemas(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for range 3000 {
		checkSchemaFacts(t, rng.IntN)
	}
}

func FuzzSchemaFacts(f *testing.F) {
	f.Add([]byte{0})
	f.Add([]byte{5, 3, 2, 7, 1, 4, 6, 0, 2, 3, 9, 1})
	f.Add([]byte{9, 0, 0, 4, 4, 4, 8, 8, 2, 6, 6, 1, 3, 3, 5, 7})

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) == 0 {
			return
		}
		next := 0
		checkSchemaFacts(t, func(n int) int {
			b := int(data[next%len(data)])
			next++
			return b % n
		})
	})
}

func TestIsRecursive_ConcurrentSearchesAgree(t *testing.T) {
	// A cycle of six records: R0 holds R1, ..., R5 holds R0.
	const records = 6
	schema := `["null","R0"]`
	for i := records - 1; i >= 0; i-- {
		schema = `{"type":"record","name":"R` + strconv.Itoa(i) + `","fields":[{"name":"f","type":` + schema + `}]}`
	}

	// A search answers a whole group at once, so a search started on another record of the same cycle
	// must never see that group partly answered. Searches only overlap when they run in parallel.
	defer runtime.GOMAXPROCS(max(runtime.GOMAXPROCS(0), 4))
	for range 2000 {
		cache := &SchemaCache{}
		_, err := ParseWithCache(schema, "", cache)
		require.NoError(t, err)

		var start, done sync.WaitGroup
		start.Add(1)
		got := make([]bool, records)
		for i := range records {
			rec := cache.Get("R" + strconv.Itoa(i)).(*RefSchema).Schema().(*RecordSchema)
			done.Go(func() {
				start.Wait()
				got[i] = (levelsOf(rec) > 0)
			})
		}
		start.Done()
		done.Wait()

		for i, recursive := range got {
			require.True(t, recursive, "R%d", i)
		}
	}
}

// layeredCycleSchema returns records A0..An and B0..Bn, where each level links to the next one and back to the one before.
func layeredCycleSchema(levels int) string {
	var define func(name string, level int) string
	defined := map[string]bool{}
	define = func(name string, level int) string {
		full := name + strconv.Itoa(level)
		switch {
		case level >= levels:
			return `"int"`
		case defined[full]:
			return `"` + full + `"`
		}
		defined[full] = true
		back := `"null"`
		if level > 0 {
			back = `["null","A` + strconv.Itoa(level-1) + `"]`
		}
		return fmt.Sprintf(`{"type":"record","name":%q,"fields":[{"name":"a","type":["null",%s]},{"name":"b","type":["null",%s]},{"name":"back","type":%s},{"name":"v","type":"int"}]}`,
			full, define("A", level+1), define("B", level+1), back)
	}
	return define("A", 0)
}

// chainSchema returns records nested n deep, each holding the next.
func chainSchema(n int) string {
	var b strings.Builder
	for i := range n {
		fmt.Fprintf(&b, `{"type":"record","name":"C%d","fields":[{"name":"v","type":"int"},{"name":"next","type":`, i)
	}
	b.WriteString(`"null"`)
	b.WriteString(strings.Repeat(`}]}`, n))
	return b.String()
}

// checkSchemaFacts builds records that hold each other in ways chosen by pick, and checks their stored facts
// against a direct search and an exact minimum, so the analysis cannot drift from what the schema means.
func checkSchemaFacts(t *testing.T, pick func(n int) int) {
	t.Helper()

	records := randomRecords(pick)
	exact := exactMinWireSizes(records)
	for _, rec := range records {
		facts := factsOf(rec)

		require.Equal(t, reaches(rec, rec), facts.levels > 0, "recursive %s", rec.Name())
		if exact[rec] >= math.MaxInt {
			continue
		}
		require.LessOrEqual(t, facts.minSize, exact[rec], "minimum size of %s is above its smallest value", rec.Name())
		if exact[rec] > 0 {
			require.Positive(t, facts.minSize, "minimum size of %s is zero although every value takes bytes", rec.Name())
		}
	}
}

// randomRecords returns 2 to 9 records whose fields hold primitives and each other, directly, by reference and through unions, arrays and maps.
func randomRecords(pick func(n int) int) []*RecordSchema {
	records := make([]*RecordSchema, 2+pick(8))
	for i := range records {
		records[i], _ = NewRecordSchema("R"+strconv.Itoa(i), "", nil)
	}
	record := func() Schema {
		rec := records[pick(len(records))]
		if pick(2) == 0 {
			return NewRefSchema(rec)
		}
		return rec
	}
	for _, rec := range records {
		for i := range pick(5) {
			var typ Schema
			switch pick(9) {
			case 0:
				typ = NewPrimitiveSchema([]Type{Null, Int, Float, Double, String}[pick(5)], nil)
			case 1:
				typ, _ = NewFixedSchema("F"+rec.Name()+strconv.Itoa(i), "", pick(4), nil)
			case 2:
				typ = record()
			case 3, 4:
				typ, _ = NewUnionSchema([]Schema{NewPrimitiveSchema(Null, nil), record()})
			case 5:
				typ, _ = NewUnionSchema([]Schema{record(), NewPrimitiveSchema(Long, nil)})
			case 6:
				typ = NewArraySchema(record())
			case 7:
				typ = NewMapSchema(record())
			default:
				typ = NewPrimitiveSchema(Int, nil)
			}
			field, _ := NewField("f"+strconv.Itoa(i), typ)
			rec.fields = append(rec.fields, field)
		}
	}
	return records
}

// exactMinWireSizes returns the smallest wire size of a value of each record, or math.MaxInt when it has no finite value.
func exactMinWireSizes(records []*RecordSchema) map[*RecordSchema]int {
	sizes := map[*RecordSchema]int{}
	for _, rec := range records {
		sizes[rec] = math.MaxInt
	}
	sizeOf := func(rec *RecordSchema) int { return sizes[rec] }
	for changed := true; changed; {
		changed = false
		for _, rec := range records {
			if n := wireSizeOfFields(rec, sizeOf); n < sizes[rec] {
				sizes[rec], changed = n, true
			}
		}
	}
	return sizes
}

// reaches reports whether a value of from can contain a value of to, searching every path.
func reaches(from, to *RecordSchema) bool {
	seen := map[*RecordSchema]bool{}
	var search func(*RecordSchema) bool
	search = func(rec *RecordSchema) bool {
		for field := range wireFields(rec) {
			for _, child := range recordsIn(field.Type()) {
				if child == to {
					return true
				}
				if !seen[child] {
					seen[child] = true
					if search(child) {
						return true
					}
				}
			}
		}
		return false
	}
	return search(from)
}

func recordsIn(schema Schema) []*RecordSchema {
	switch s := schema.(type) {
	case *RefSchema:
		return recordsIn(s.Schema())
	case *ArraySchema:
		return recordsIn(s.Items())
	case *MapSchema:
		return recordsIn(s.Values())
	case *UnionSchema:
		var records []*RecordSchema
		for _, t := range s.Types() {
			records = append(records, recordsIn(t)...)
		}
		return records
	case *RecordSchema:
		return []*RecordSchema{s}
	default:
		return nil
	}
}
