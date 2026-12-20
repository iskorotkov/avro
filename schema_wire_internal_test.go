package avro

import (
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMinWireSize(t *testing.T) {
	tests := []struct {
		name   string
		schema string
		want   int
	}{
		{name: "null", schema: `"null"`, want: 0},
		{name: "boolean", schema: `"boolean"`, want: 1},
		{name: "string", schema: `"string"`, want: 1},
		{name: "float", schema: `"float"`, want: 4},
		{name: "double", schema: `"double"`, want: 8},
		{name: "enum", schema: `{"type":"enum","name":"E","symbols":["A"]}`, want: 1},
		{name: "fixed", schema: `{"type":"fixed","name":"F","size":16}`, want: 16},
		{name: "array", schema: `{"type":"array","items":"double"}`, want: 1},
		{name: "map", schema: `{"type":"map","values":"double"}`, want: 1},
		{name: "union", schema: `["double","float"]`, want: 5},
		{name: "nullable union", schema: `["null","double"]`, want: 1},
		{name: "empty record", schema: `{"type":"record","name":"R","fields":[]}`, want: 0},
		{
			name:   "record",
			schema: `{"type":"record","name":"R","fields":[{"name":"a","type":"double"},{"name":"b","type":"null"},{"name":"c","type":"long"}]}`,
			want:   9,
		},
		{
			name:   "recursive record",
			schema: `{"type":"record","name":"N","fields":[{"name":"v","type":"long"},{"name":"next","type":["null","N"]}]}`,
			want:   2,
		},
		{
			name:   "huge fixed",
			schema: `{"type":"fixed","name":"F","size":` + strconv.Itoa(math.MaxInt32) + `}`,
			want:   maxWireSize,
		},
		{
			name: "union of huge fixed",
			schema: `[
				{"type":"fixed","name":"F","size":` + strconv.Itoa(math.MaxInt32) + `},
				{"type":"fixed","name":"G","size":` + strconv.Itoa(math.MaxInt32) + `}
			]`,
			want: maxWireSize,
		},
		{
			name: "record of huge fixed",
			schema: `{"type":"record","name":"R","fields":[
				{"name":"a","type":{"type":"fixed","name":"F","size":1073741824}},
				{"name":"b","type":"F"}
			]}`,
			want: maxWireSize,
		},
		{
			// Without memoizing records, sizing visits 2^64 nodes.
			name:   "DAG of 64 levels",
			schema: DAGSchema(64, `"long"`),
			want:   maxWireSize,
		},
		{
			name: "repeated reference",
			schema: `{"type":"record","name":"R","fields":[
				{"name":"a","type":{"type":"fixed","name":"F","size":3}},
				{"name":"b","type":"F"}
			]}`,
			want: 6,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema := MustParse(test.schema)

			got := finishWithin(t, func() int { return minWireSize(schema) })

			assert.Equal(t, test.want, got)
		})
	}
}

func TestValuesWithoutInputOf(t *testing.T) {
	tests := []struct {
		name   string
		schema string
		want   int
	}{
		{name: "null", schema: `"null"`, want: 1},
		{name: "int", schema: `"int"`, want: 0},
		{name: "fixed of size zero", schema: `{"type":"fixed","name":"F","size":0}`, want: 1},
		{name: "array of nulls counts its items as they are read", schema: `{"type":"array","items":"null"}`, want: 0},
		{name: "union counts its branch as it is read", schema: `["null","int"]`, want: 0},
		{name: "empty record", schema: `{"type":"record","name":"R","fields":[]}`, want: 1},
		{name: "record of an int and nulls", schema: `{"type":"record","name":"R","fields":[{"name":"a","type":"int"},{"name":"b","type":"null"},{"name":"c","type":"null"}]}`, want: 2},
		{
			// A record that holds itself without a union, array or map has no finite value: decoding it builds values
			// until it fails, so it counts as unbounded.
			name:   "record holding itself directly",
			schema: `{"type":"record","name":"R","fields":[{"name":"n","type":"null"},{"name":"r","type":"R"}]}`,
			want:   math.MaxInt,
		},
		{
			// Each level holds the one below twice, by definition and by name: 3 × 2^20 - 1 values.
			name:   "records doubled by name for 20 levels",
			schema: DAGSchema(20, `"null"`),
			want:   3<<20 - 1,
		},
		{
			// The count bounds what is built from above, so it saturates high instead of wrapping or stopping short.
			name:   "records doubled by name for 64 levels",
			schema: DAGSchema(64, `"null"`),
			want:   math.MaxInt,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema := MustParse(test.schema)

			got := finishWithin(t, func() int { return valuesWithoutInputOf(schema) })

			assert.Equal(t, test.want, got)
		})
	}
}

func TestMinWireSize_RecordInCycleIsPositive(t *testing.T) {
	// Each record holds a record of its own cycle directly, so its bound rests on the rule that such a record
	// takes at least one byte. A bound of zero would treat its items as taking no input.
	tests := []struct {
		name   string
		schema string
		record string
		// smallest is the size of the record's smallest value.
		smallest int
	}{
		{
			name: "record holding the record that holds it through a union",
			schema: `{"type":"record","name":"A","fields":[
				{"name":"u","type":["null",{"type":"record","name":"B","fields":[{"name":"a","type":"A"}]}]}
			]}`,
			record:   "B",
			smallest: 1,
		},
		{
			name: "wrapper around a tree",
			schema: `{"type":"record","name":"Wrapper","fields":[{"name":"tree","type":{"type":"record","name":"Tree","fields":[
				{"name":"v","type":"int"},{"name":"kids","type":{"type":"array","items":"Wrapper"}}
			]}}]}`,
			record:   "Wrapper",
			smallest: 2,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cache := &SchemaCache{}
			_, err := ParseWithCache(test.schema, "", cache)
			require.NoError(t, err)

			got := minWireSize(cache.Get(test.record).(*RefSchema).Schema())

			assert.Positive(t, got)
			assert.LessOrEqual(t, got, test.smallest)
		})
	}
}

// finishWithin returns the result of fn, failing t if fn runs for 30 seconds, as an exponential traversal would.
func finishWithin[T any](t *testing.T, fn func() T) T {
	t.Helper()

	done := make(chan T, 1)
	go func() {
		done <- fn()
	}()

	select {
	case v := <-done:
		return v
	case <-time.After(30 * time.Second):
		t.Fatal("did not finish within 30 seconds")
		var zero T
		return zero
	}
}
