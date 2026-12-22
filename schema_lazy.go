package avro

import "sync/atomic"

// lazy holds a value computed from a schema on first use, the way cacheFingerprinter keeps fingerprints.
// Concurrent first uses of get may compute it more than once and keep any one result,
// so every computation must give a value that is correct to keep.
type lazy[T any] struct {
	v atomic.Pointer[T]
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
	if v := l.v.Load(); v != nil {
		return *v, true
	}
	var none T
	return none, false
}

func (l *lazy[T]) store(v T) {
	l.v.Store(&v)
}

// itemShape describes a value an array or map holds, so its block count can be checked before the items
// are decoded and each item charged as it starts.
type itemShape struct {
	// minWireSize is a lower bound on the input bytes one item takes, without the key of a map entry.
	minWireSize int
	// valuesWithoutInput is the number of values one item builds that take no bytes, such as nulls and empty records.
	// It is zero when the bytes of the item always allow for them.
	valuesWithoutInput int
	// memory is how many bytes of memory the Go value that holds one item takes, zero when that does not depend on it.
	memory int
}

// shapeOf returns the shape of a value of schema.
func shapeOf(schema Schema) itemShape {
	size := minWireSize(schema)
	return itemShape{minWireSize: size, valuesWithoutInput: chargedValues(schema, 0)}
}

// chargedValues returns what to charge for the values without input that an item of schema builds after a prefix of the
// given size: nothing when its own bytes allow for all of them.
func chargedValues(schema Schema, prefix int) int {
	values := valuesWithoutInputOf(schema)
	own := ownWireSize(schema, func(rec *RecordSchema) int { return factsOf(rec).ownSize })
	if values/valuesPerInputByte < saturatingAdd(prefix, own) {
		return 0
	}
	return values
}

// item returns the shape of one item of s.
func (s *ArraySchema) item() itemShape {
	return s.itemShape.get(func() itemShape {
		shape := shapeOf(s.items)
		if shape.minWireSize == 0 {
			shape.valuesWithoutInput = saturatingMul(shape.valuesWithoutInput, valuesPerEmptyItem)
		}
		return shape
	})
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
			values[i] = chargedValues(t, 1)
		}
		return values
	})
}
