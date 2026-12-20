package avro

import (
	"cmp"
	"iter"
)

// maxWireSize saturates minimum wire sizes so sums over huge schemas cannot overflow.
const maxWireSize = 1 << 30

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
		return min(s.Size(), maxWireSize)
	case *RefSchema:
		return wireSize(s.Schema(), sizeOf)
	case *UnionSchema:
		smallest := maxWireSize
		for _, t := range s.Types() {
			smallest = min(smallest, wireSize(t, sizeOf))
		}
		return min(1+smallest, maxWireSize)
	case *RecordSchema:
		return sizeOf(s)
	default:
		return 0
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
// each record from valuesOf. Values that take no bytes count, such as null, a fixed of size zero and a record whose
// fields take no bytes. Unions, arrays and maps take bytes of their own, and what they hold is counted when it is decoded.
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

// saturatingAdd adds sizes of at most maxWireSize without overflowing a 32-bit int.
func saturatingAdd(a, b int) int {
	if b > maxWireSize-a {
		return maxWireSize
	}
	return a + b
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
