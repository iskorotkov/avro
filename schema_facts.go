package avro

import (
	"math"
	"sync"
)

// recordFacts holds what decoding needs to know about a record schema.
type recordFacts struct {
	// levels is how many nesting levels a value counts toward `Config.MaxDepth`: none when it cannot contain another value of
	// the record.
	levels int
	// height is how many containers nest below the record before the data ends or reaches a record that counts levels.
	height  int
	minSize int
	// valuesWithoutInput leaves out the defaults that schema resolution fills in, which their decoders count.
	valuesWithoutInput int
}

// containersPerLevel is how many other containers within a recursive record count as another level, since they take stack too.
const containersPerLevel = 10

// factsMu lets one search run at a time, so a search never sees a group that another has only partly stored.
var factsMu sync.Mutex

// factsOf returns the facts of rec, working them out for every record it reaches the first time.
func factsOf(rec *RecordSchema) recordFacts {
	if facts, ok := rec.facts.load(); ok {
		return facts
	}

	factsMu.Lock()
	defer factsMu.Unlock()
	if facts, ok := rec.facts.load(); ok {
		return facts
	}
	f := &factsFinder{visits: map[*RecordSchema]*recordVisit{}}
	f.visit(rec)
	facts, _ := rec.facts.load()
	return facts
}

func levelsOf(rec *RecordSchema) int {
	return factsOf(rec).levels
}

// factsFinder groups records that can contain one another, using Tarjan's strongly connected components.
// Groups close in an order where every record a group holds outside itself already has its facts.
type factsFinder struct {
	visits map[*RecordSchema]*recordVisit
	stack  []*RecordSchema
}

type recordVisit struct {
	index, low     int
	open           bool
	containsItself bool
}

func (f *factsFinder) visit(rec *RecordSchema) *recordVisit {
	visit := &recordVisit{index: len(f.visits), low: len(f.visits), open: true}
	f.visits[rec] = visit
	start := len(f.stack)
	f.stack = append(f.stack, rec)

	for _, child := range containedRecords(rec) {
		_, known := child.facts.load()
		seen := f.visits[child]
		switch {
		case child == rec:
			visit.containsItself = true
		case seen != nil && seen.open:
			visit.low = min(visit.low, seen.index)
		case seen == nil && !known:
			visit.low = min(visit.low, f.visit(child).low)
		}
	}

	if visit.low == visit.index {
		group := f.stack[start:]
		f.stack = f.stack[:start]
		for _, member := range group {
			f.visits[member].open = false
		}
		storeFacts(group, len(group) > 1 || visit.containsItself)
	}
	return visit
}

func storeFacts(group []*RecordSchema, recursive bool) {
	sizes := make([]int, len(group))
	for i, rec := range group {
		sizes[i] = wireSizeOfFields(rec, sizeInGroup)
	}
	values := valueCounter{}
	for i, rec := range group {
		facts := recordFacts{height: heightOfFields(rec), minSize: sizes[i], valuesWithoutInput: values.count(rec)}
		if recursive {
			facts.levels = 1 + facts.height/containersPerLevel
		}
		rec.facts.store(facts)
	}
}

// sizeInGroup returns the least size of a record. One of the group being closed has no facts yet and counts as one byte: its
// fields lead back into the group through a union, array or map, or it has no finite value.
func sizeInGroup(rec *RecordSchema) int {
	if facts, ok := rec.facts.load(); ok {
		return facts.minSize
	}
	return 1
}

func heightOfFields(rec *RecordSchema) int {
	highest := 0
	for field := range wireFields(rec) {
		highest = max(highest, heightOf(field.Type()))
	}
	return highest
}

func heightOf(schema Schema) int {
	switch s := schema.(type) {
	case *RefSchema:
		return heightOf(s.Schema())
	case *RecordSchema:
		// A record without facts is one of the group being closed.
		facts, ok := s.facts.load()
		if !ok || facts.levels > 0 {
			return 0
		}
		return 1 + facts.height
	case *ArraySchema, *MapSchema, *UnionSchema:
		highest := 0
		for _, child := range schemaChildren(s) {
			highest = max(highest, heightOf(child))
		}
		return 1 + highest
	default:
		return 0
	}
}

// valueCounter counts the values records of one group build without reading input. A record that holds itself through plain
// fields alone has no finite value, so it counts as unbounded.
type valueCounter map[*RecordSchema]int

func (c valueCounter) count(rec *RecordSchema) int {
	if facts, ok := rec.facts.load(); ok {
		return facts.valuesWithoutInput
	}
	if n, ok := c[rec]; ok {
		return n
	}
	c[rec] = math.MaxInt
	n := 1
	for field := range wireFields(rec) {
		n = saturatingAdd(n, valuesWithoutInput(field.Type(), c.count))
	}
	c[rec] = n
	return n
}

func containedRecords(rec *RecordSchema) []*RecordSchema {
	var records []*RecordSchema
	var walk func(Schema)
	walk = func(schema Schema) {
		switch s := schema.(type) {
		case *RefSchema:
			walk(s.Schema())
		case *RecordSchema:
			records = append(records, s)
		default:
			for _, child := range schemaChildren(s) {
				walk(child)
			}
		}
	}
	for field := range wireFields(rec) {
		walk(field.Type())
	}
	return records
}
