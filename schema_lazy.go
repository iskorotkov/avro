package avro

import "sync/atomic"

// lazy holds a value computed from a schema on first use, the way cacheFingerprinter keeps fingerprints.
// Concurrent first uses of get may compute it more than once and keep any one result,
// so every computation must give a value that is correct to keep.
type lazy[T any] struct {
	v atomic.Value
}

func (l *lazy[T]) get(compute func() T) T {
	if v, ok := l.load(); ok {
		return v
	}
	v := compute()
	l.store(v)
	return v
}

func (l *lazy[T]) load() (T, bool) {
	v, ok := l.v.Load().(T)
	return v, ok
}

func (l *lazy[T]) store(v T) {
	l.v.Store(v)
}

// itemShape describes a value an array or map holds, so its block count can be checked before the items
// are decoded and each item charged as it starts.
type itemShape struct {
	// minWireSize is a lower bound on the input bytes one item takes.
	minWireSize int
	// valuesWithoutInput is the number of values one item builds that take no bytes, such as nulls and empty records.
	valuesWithoutInput int
}

// shapeOf returns the shape of a value of schema.
func shapeOf(schema Schema) itemShape {
	return itemShape{minWireSize: minWireSize(schema), valuesWithoutInput: valuesWithoutInputOf(schema)}
}

// item returns the shape of one item of s.
func (s *ArraySchema) item() itemShape {
	return s.itemShape.get(func() itemShape { return shapeOf(s.items) })
}

// value returns the shape of one value of s.
func (s *MapSchema) value() itemShape {
	return s.valueShape.get(func() itemShape { return shapeOf(s.values) })
}

// branchValuesWithoutInput returns, for each branch of s, the number of values it builds that take no bytes.
func (s *UnionSchema) branchValuesWithoutInput() []int {
	return s.branchValues.get(func() []int {
		values := make([]int, len(s.types))
		for i, t := range s.types {
			values[i] = valuesWithoutInputOf(t)
		}
		return values
	})
}
