package avro

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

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
