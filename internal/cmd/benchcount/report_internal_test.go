package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestSamples_Changed(t *testing.T) {
	tests := []struct {
		name    string
		samples samples
		want    bool
	}{
		{name: "equal", samples: samples{Old: []float64{100}, New: []float64{100}}},
		{name: "below the limit", samples: samples{Old: []float64{100}, New: []float64{102}}},
		{name: "more", samples: samples{Old: []float64{100, 101, 99}, New: []float64{105, 104, 106}}, want: true},
		{name: "less", samples: samples{Old: []float64{100, 101, 99}, New: []float64{95, 94, 96}}, want: true},
		{name: "samples overlap", samples: samples{Old: []float64{100, 107, 99}, New: []float64{105, 104, 106}}},
		{name: "from none", samples: samples{Old: []float64{0, 0}, New: []float64{2, 2}}, want: true},
		{name: "none", samples: samples{Old: []float64{0}, New: []float64{0}}},
		{name: "benchmark in one version only", samples: samples{New: []float64{5}}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.want, test.samples.changed(3))
		})
	}
}

func TestRender(t *testing.T) {
	same := samples{Old: []float64{10}, New: []float64{10}}
	equal := result{Name: "Equal", Instructions: same, Bytes: same, Allocs: same}
	slower := result{Name: "Slower", Instructions: samples{Old: []float64{100}, New: []float64{110}}, Bytes: same, Allocs: same}

	tests := []struct {
		name     string
		results  []result
		complete bool
		want     []string
		wantNot  []string
	}{
		{
			name:     "no change",
			results:  []result{equal},
			complete: true,
			want:     []string{"**No change in the work avro does or the memory it uses**", "| `Equal` | 10 → 10 | 10 → 10 | 10 → 10 |"},
			wantNot:  []string{"Incomplete", "New,", "Removed"},
		},
		{
			name:     "slower",
			results:  []result{slower, equal},
			complete: true,
			want:     []string{"**Of 2 benchmarks, 1 do more work (up to +10.0%)**", "| `Slower` | 100 → 110 **+10.0%** |"},
		},
		{
			name: "missing shard, benchmarks in one version",
			results: []result{
				equal,
				{Name: "Added", Instructions: samples{New: []float64{0}}},
				{Name: "Gone", Instructions: samples{Old: []float64{0}}},
			},
			want: []string{"Incomplete", "New, nothing to compare with: `Added`.", "Removed: `Gone`.", "1 benchmarks compared"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := render("aaa", "bbb", test.results, test.complete)

			for _, want := range test.want {
				assert.Contains(t, got, want)
			}
			for _, wantNot := range test.wantNot {
				assert.NotContains(t, got, wantNot)
			}
		})
	}
}
