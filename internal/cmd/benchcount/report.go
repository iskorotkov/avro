package main

import (
	"fmt"
	"math"
	"slices"
	"strings"
)

const (
	instructionLimit = 3.0 // Percent; equal versions differ by less.
	memoryLimit      = 1.0
)

const footer = "Counts the processor instructions of each benchmark under Valgrind, which doesn't depend on the machine's load. " +
	"It can't see slower use of memory: for real timings, run the `bench` workflow by hand with **timing** on."

func render(oldName, newName string, results []result, complete bool) string {
	slices.SortFunc(results, func(a, b result) int { return strings.Compare(a.Name, b.Name) })

	var changed, compared, added, removed []result
	for _, r := range results {
		switch {
		case len(r.Instructions.Old) == 0:
			added = append(added, r)
		case len(r.Instructions.New) == 0:
			removed = append(removed, r)
		default:
			compared = append(compared, r)
			if r.changed() {
				changed = append(changed, r)
			}
		}
	}

	var b strings.Builder
	fmt.Fprintf(&b, "## Benchmark report\n\n")
	if !complete {
		fmt.Fprintf(&b, "**Incomplete: part of the benchmarks failed, see the workflow run.**\n\n")
	}
	fmt.Fprintf(&b, "**%s**\n\n", summarize(compared))
	fmt.Fprintf(&b, "`%s` (base) vs `%s` (head), %d benchmarks compared.\n\n", oldName, newName, len(compared))
	if len(changed) > 0 {
		writeTable(&b, changed)
	}
	if len(added) > 0 {
		fmt.Fprintf(&b, "New, nothing to compare with: %s.\n\n", joinNames(added))
	}
	if len(removed) > 0 {
		fmt.Fprintf(&b, "Removed: %s.\n\n", joinNames(removed))
	}
	fmt.Fprintf(&b, "<details>\n<summary>All benchmarks</summary>\n\n")
	writeTable(&b, compared)
	fmt.Fprintf(&b, "</details>\n\n> %s\n", footer)
	return b.String()
}

func summarize(results []result) string {
	metrics := []struct {
		verb, noun string
		limit      float64
		samples    func(result) samples
	}{
		{"do", "work", instructionLimit, func(r result) samples { return r.Instructions }},
		{"use", "memory", memoryLimit, func(r result) samples { return r.Bytes }},
		{"make", "allocations", memoryLimit, func(r result) samples { return r.Allocs }},
	}

	var parts []string
	for _, m := range metrics {
		var more, less int
		var highest, lowest float64
		for _, r := range results {
			s := m.samples(r)
			if !s.changed(m.limit) {
				continue
			}
			if d := s.delta(); d > 0 {
				more++
				highest = max(highest, d)
			} else {
				less++
				lowest = min(lowest, d)
			}
		}
		if more > 0 {
			parts = append(parts, fmt.Sprintf("%d %s more %s (up to %s)", more, m.verb, m.noun, formatDelta(highest)))
		}
		if less > 0 {
			parts = append(parts, fmt.Sprintf("%d %s less %s (up to %s)", less, m.verb, m.noun, formatDelta(lowest)))
		}
	}
	if len(parts) == 0 {
		return "No change in the work avro does or the memory it uses"
	}
	return fmt.Sprintf("Of %d benchmarks, %s", len(results), strings.Join(parts, ", "))
}

func writeTable(b *strings.Builder, results []result) {
	fmt.Fprintf(b, "| Benchmark | Instructions | B/op | Allocs/op |\n|---|--:|--:|--:|\n")
	for _, r := range results {
		fmt.Fprintf(b, "| `%s` | %s | %s | %s |\n", r.Name,
			r.Instructions.format(instructionLimit), r.Bytes.format(memoryLimit), r.Allocs.format(memoryLimit))
	}
	b.WriteString("\n")
}

func joinNames(results []result) string {
	names := make([]string, len(results))
	for i, r := range results {
		names[i] = "`" + r.Name + "`"
	}
	return strings.Join(names, ", ")
}

func (r result) changed() bool {
	return r.Instructions.changed(instructionLimit) || r.Bytes.changed(memoryLimit) || r.Allocs.changed(memoryLimit)
}

// changed reports a difference above the limit that no single sample contradicts.
func (s samples) changed(limit float64) bool {
	d := s.delta()
	return d > limit && slices.Min(s.New) > slices.Max(s.Old) || d < -limit && slices.Max(s.New) < slices.Min(s.Old)
}

// delta is the change of the median in percent.
func (s samples) delta() float64 {
	if len(s.Old) == 0 || len(s.New) == 0 {
		return 0
	}
	before, after := median(s.Old), median(s.New)
	if before == after {
		return 0
	}
	return 100 * (after/before - 1)
}

func (s samples) format(limit float64) string {
	if len(s.Old) == 0 || len(s.New) == 0 {
		return ""
	}
	text := fmt.Sprintf("%.0f → %.0f", median(s.Old), median(s.New))
	if s.changed(limit) {
		return fmt.Sprintf("%s **%s**", text, formatDelta(s.delta()))
	}
	return text
}

func formatDelta(d float64) string {
	if math.IsInf(d, 1) {
		return "from none"
	}
	return fmt.Sprintf("%+.1f%%", d)
}

func median(values []float64) float64 {
	sorted := slices.Sorted(slices.Values(values))
	return (sorted[(len(sorted)-1)/2] + sorted[len(sorted)/2]) / 2
}
