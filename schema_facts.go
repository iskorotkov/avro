package avro

import (
	"math"
	"sync"
)

// recordFacts holds what decoding needs to know about a record schema.
type recordFacts struct {
	// recursive reports whether a value of the record can contain another value of it.
	recursive bool
	// minSize is a lower bound on the number of bytes a value of the record occupies on the wire.
	minSize int
	// valuesWithoutInput is how many values a value of the record builds without reading input through the fields it
	// reads; the defaults that schema resolution fills in are counted by their decoders, which know what they build.
	valuesWithoutInput int
}

// factsMu lets one search run at a time, so a search never sees a group that another has only partly stored.
var factsMu sync.Mutex

// factsOf returns the facts of rec. The first call works them out for every record reachable from rec
// in one pass and stores them on the records, so each record of a schema is analyzed once.
func factsOf(rec *RecordSchema) recordFacts {
	if facts, ok := rec.facts.load(); ok {
		return facts
	}

	factsMu.Lock()
	defer factsMu.Unlock()
	if facts, ok := rec.facts.load(); ok {
		return facts
	}
	f := &factsFinder{
		index:   map[*RecordSchema]int{},
		low:     map[*RecordSchema]int{},
		onStack: map[*RecordSchema]bool{},
		self:    map[*RecordSchema]bool{},
	}
	f.visit(rec)
	facts, _ := rec.facts.load()
	return facts
}

// isRecursive reports whether a value of rec can contain another value of rec.
func isRecursive(rec *RecordSchema) bool {
	return factsOf(rec).recursive
}

// factsFinder groups records that can contain one another, using Tarjan's strongly connected components.
// Groups close in an order where every record a group holds outside itself is already closed.
type factsFinder struct {
	index   map[*RecordSchema]int
	low     map[*RecordSchema]int
	onStack map[*RecordSchema]bool
	self    map[*RecordSchema]bool
	stack   []*RecordSchema
}

func (f *factsFinder) visit(rec *RecordSchema) {
	n := len(f.index)
	f.index[rec], f.low[rec] = n, n
	f.stack = append(f.stack, rec)
	f.onStack[rec] = true

	for _, child := range containedRecords(rec) {
		_, visited := f.index[child]
		_, decided := child.facts.load()
		switch {
		case child == rec:
			f.self[rec] = true
		case f.onStack[child]:
			f.low[rec] = min(f.low[rec], f.index[child])
		case !visited && !decided:
			f.visit(child)
			f.low[rec] = min(f.low[rec], f.low[child])
		}
	}

	if f.low[rec] == f.index[rec] {
		f.closeGroup(rec)
	}
}

// closeGroup pops the group whose first visited record is root and stores the facts of each of its records.
func (f *factsFinder) closeGroup(root *RecordSchema) {
	i := len(f.stack) - 1
	for f.stack[i] != root {
		i--
	}
	group := f.stack[i:]
	f.stack = f.stack[:i]

	recursive := len(group) > 1
	for _, rec := range group {
		f.onStack[rec] = false
	}
	sizeOf := groupSizer(group)
	sizes := make(map[*RecordSchema]int, len(group))
	for _, rec := range group {
		sizes[rec] = wireSizeOfFields(rec, sizeOf)
	}
	counter := &valueCounter{sizes: sizes, counted: map[*RecordSchema]int{}, counting: map[*RecordSchema]bool{}}
	for _, rec := range group {
		rec.facts.store(recordFacts{
			recursive:          recursive || f.self[rec],
			minSize:            sizes[rec],
			valuesWithoutInput: counter.count(rec),
		})
	}
}

// valueCounter counts the values records of one group build without reading input. A record of the group holds another
// directly only along fields that take no union, array or map, and a cycle of such fields has no finite value: decoding
// it builds values until it fails, so it counts as unbounded.
type valueCounter struct {
	sizes    map[*RecordSchema]int
	counted  map[*RecordSchema]int
	counting map[*RecordSchema]bool
}

func (c *valueCounter) count(rec *RecordSchema) int {
	size, inGroup := c.sizes[rec]
	if !inGroup {
		facts, _ := rec.facts.load()
		return facts.valuesWithoutInput
	}
	if n, ok := c.counted[rec]; ok {
		return n
	}
	if c.counting[rec] {
		return math.MaxInt
	}
	c.counting[rec] = true

	n := 0
	if size == 0 {
		n = 1
	}
	for field := range wireFields(rec) {
		n = addCount(n, valuesWithoutInput(field.Type(), c.count))
	}
	c.counting[rec] = false
	c.counted[rec] = n
	return n
}

// groupSizer sizes records while their group closes. A record of the group counts as one byte, because its fields
// lead back into the group: a path through a union, array or map takes at least one byte, and a path of plain record
// fields alone would leave the record with no finite value at all. Every other record is already closed.
func groupSizer(group []*RecordSchema) func(*RecordSchema) int {
	members := make(map[*RecordSchema]bool, len(group))
	for _, rec := range group {
		members[rec] = true
	}
	return func(rec *RecordSchema) int {
		if members[rec] {
			return 1
		}
		facts, _ := rec.facts.load()
		return facts.minSize
	}
}

// containedRecords returns the records a value of rec holds on the wire, through references, arrays, maps and unions.
func containedRecords(rec *RecordSchema) []*RecordSchema {
	var records []*RecordSchema
	var walk func(Schema)
	walk = func(schema Schema) {
		switch s := schema.(type) {
		case *RefSchema:
			walk(s.Schema())
		case *ArraySchema:
			walk(s.Items())
		case *MapSchema:
			walk(s.Values())
		case *UnionSchema:
			for _, t := range s.Types() {
				walk(t)
			}
		case *RecordSchema:
			records = append(records, s)
		}
	}
	for field := range wireFields(rec) {
		walk(field.Type())
	}
	return records
}

// addCount adds counts of values, which bound what is built from above, so it saturates at the largest int.
func addCount(a, b int) int {
	if b > math.MaxInt-a {
		return math.MaxInt
	}
	return a + b
}
