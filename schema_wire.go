package avro

import (
	"cmp"
	"iter"
	"math"
	"math/bits"
)

// minWireSize returns a lower bound on the number of bytes any value of schema occupies on the wire.
func minWireSize(schema Schema) int {
	return wireSize(schema, func(rec *RecordSchema) int { return factsOf(rec).minSize })
}

// wireSize returns a lower bound on the wire size of schema, taking the bound of each record from sizeOf.
func wireSize(schema Schema, sizeOf func(*RecordSchema) int) int {
	switch s := schema.(type) {
	case *PrimitiveSchema:
		return primitiveWireSize(cmp.Or(s.encodedType, s.Type()))
	case *EnumSchema, *ArraySchema, *MapSchema:
		return 1
	case *FixedSchema:
		return s.Size()
	case *RefSchema:
		return wireSize(s.Schema(), sizeOf)
	case *UnionSchema:
		smallest := math.MaxInt
		for _, t := range s.Types() {
			smallest = min(smallest, wireSize(t, sizeOf))
		}
		return saturatingAdd(1, smallest)
	case *RecordSchema:
		return sizeOf(s)
	default:
		return 0
	}
}

// ownWireSize returns the part of the wire size of schema that allows for values without input it builds itself. The
// bytes of a union allow for those of the branch it chooses, which are charged apart, so they cannot allow for these too.
func ownWireSize(schema Schema, sizeOf func(*RecordSchema) int) int {
	switch s := schema.(type) {
	case *RefSchema:
		return ownWireSize(s.Schema(), sizeOf)
	case *UnionSchema:
		return 0
	default:
		return wireSize(schema, sizeOf)
	}
}

// wireSizeOfFields returns a lower bound on the wire size of rec from its fields, taking the bound of each record from sizeOf.
func wireSizeOfFields(rec *RecordSchema, sizeOf func(*RecordSchema) int) int {
	total := 0
	for field := range wireFields(rec) {
		total = saturatingAdd(total, wireSize(field.Type(), sizeOf))
	}
	return total
}

// wireFields yields the fields of rec that are on the wire, leaving out those that schema resolution sets from defaults.
func wireFields(rec *RecordSchema) iter.Seq[*Field] {
	return func(yield func(*Field) bool) {
		for _, f := range rec.Fields() {
			if f.action != FieldSetDefault && !yield(f) {
				return
			}
		}
	}
}

// valuesWithoutInputOf returns how many values a value of schema builds without reading input.
func valuesWithoutInputOf(schema Schema) int {
	return valuesWithoutInput(schema, func(rec *RecordSchema) int { return factsOf(rec).valuesWithoutInput })
}

// valuesWithoutInput returns how many values a value of schema builds without reading input, taking the count of
// each record from valuesOf. Values that take no bytes of their own count: null, a fixed of size zero and a record,
// whose bytes are those of its fields. Unions, arrays and maps take bytes of their own, and what they hold is counted
// when it is decoded.
func valuesWithoutInput(schema Schema, valuesOf func(*RecordSchema) int) int {
	switch s := schema.(type) {
	case *PrimitiveSchema:
		if primitiveWireSize(cmp.Or(s.encodedType, s.Type())) == 0 {
			return 1
		}
		return 0
	case *NullSchema:
		return 1
	case *FixedSchema:
		if s.Size() == 0 {
			return 1
		}
		return 0
	case *RefSchema:
		return valuesWithoutInput(s.Schema(), valuesOf)
	case *RecordSchema:
		return valuesOf(s)
	default:
		return 0
	}
}

// saturatingAdd returns the sum of two sizes or counts, or the largest int when that overflows.
func saturatingAdd(a, b int) int {
	if b > math.MaxInt-a {
		return math.MaxInt
	}
	return a + b
}

// saturatingMul returns the product of two sizes or counts, or the largest int when that overflows.
func saturatingMul(a, b int) int {
	hi, lo := bits.Mul64(uint64(a), uint64(b))
	if hi != 0 || lo > math.MaxInt {
		return math.MaxInt
	}
	return int(lo)
}

func primitiveWireSize(typ Type) int {
	switch typ {
	case Null:
		return 0
	case Float:
		return 4
	case Double:
		return 8
	default:
		return 1
	}
}
