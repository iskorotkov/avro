package avro

import (
	"cmp"
	"iter"
	"math"
	"math/bits"
)

func minWireSize(schema Schema) int {
	return wireSize(schema, func(rec *RecordSchema) int { return factsOf(rec).minSize })
}

// wireSize returns a lower bound on the bytes a value of schema takes, with that of each record from sizeOf.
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

func wireSizeOfFields(rec *RecordSchema, sizeOf func(*RecordSchema) int) int {
	total := 0
	for field := range wireFields(rec) {
		total = saturatingAdd(total, wireSize(field.Type(), sizeOf))
	}
	return total
}

// wireFields yields the fields of rec that its writer encoded.
func wireFields(rec *RecordSchema) iter.Seq[*Field] {
	return func(yield func(*Field) bool) {
		for _, f := range rec.Fields() {
			if f.action != FieldSetDefault && !yield(f) {
				return
			}
		}
	}
}

func valuesWithoutInputOf(schema Schema) int {
	return valuesWithoutInput(schema, func(rec *RecordSchema) int { return factsOf(rec).valuesWithoutInput })
}

// valuesWithoutInput returns how many values that take no bytes of their own a value of schema builds, with those of each
// record from valuesOf. What unions, arrays and maps hold is counted when it is decoded.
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

func saturatingAdd(a, b int) int {
	if b > math.MaxInt-a {
		return math.MaxInt
	}
	return a + b
}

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
