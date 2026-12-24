package avro

import "sync/atomic"

// lazy holds a value computed from a schema on first use. Concurrent first uses may compute it more than once.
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

// itemShape describes an item of an array or an entry of a map: the least input it takes, the values it builds that take no
// input, and the memory its Go value takes, zero when that is not known.
type itemShape struct {
	minWireSize        int
	valuesWithoutInput int
	memory             int
}

func shapeOf(schema Schema) itemShape {
	return itemShape{minWireSize: minWireSize(schema), valuesWithoutInput: valuesWithoutInputOf(schema)}
}

func (s *ArraySchema) item() itemShape {
	return s.itemShape.get(func() itemShape {
		shape := shapeOf(s.items)
		if shape.minWireSize == 0 {
			shape.valuesWithoutInput = saturatingMul(shape.valuesWithoutInput, valuesPerEmptyItem)
		}
		return shape
	})
}

// entry returns the shape of one entry of s, whose key takes at least a byte.
func (s *MapSchema) entry() itemShape {
	return s.entryShape.get(func() itemShape {
		shape := shapeOf(s.values)
		shape.minWireSize = saturatingAdd(1, shape.minWireSize)
		return shape
	})
}

func (s *UnionSchema) branchValuesWithoutInput() []int {
	return s.branchValues.get(func() []int {
		values := make([]int, len(s.types))
		for i, t := range s.types {
			values[i] = valuesWithoutInputOf(t)
		}
		return values
	})
}
