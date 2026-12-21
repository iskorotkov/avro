package avro

import "strings"

// canonicalString returns the canonical form of schema, writing nested schemas into one buffer
// so that the cost grows with the length of the result and not with its nesting.
func canonicalString(schema Schema) string {
	var b strings.Builder
	writeCanonical(&b, schema)
	return b.String()
}

func writeCanonical(b *strings.Builder, schema Schema) {
	switch s := schema.(type) {
	case *RecordSchema:
		typ := "record"
		if s.isError {
			typ = "error"
		}
		b.WriteString(`{"name":"` + s.FullName() + `","type":"` + typ + `","fields":[`)
		for i, f := range s.fields {
			writeSeparator(b, i)
			writeCanonicalField(b, f)
		}
		b.WriteString(`]}`)
	case *EnumSchema:
		b.WriteString(`{"name":"` + s.FullName() + `","type":"enum","symbols":[`)
		for i, symbol := range s.symbols {
			writeSeparator(b, i)
			b.WriteString(`"` + symbol + `"`)
		}
		b.WriteString(`]}`)
	case *ArraySchema:
		b.WriteString(`{"type":"array","items":`)
		writeCanonical(b, s.items)
		b.WriteString(`}`)
	case *MapSchema:
		b.WriteString(`{"type":"map","values":`)
		writeCanonical(b, s.values)
		b.WriteString(`}`)
	case *UnionSchema:
		b.WriteString(`[`)
		for i, t := range s.types {
			writeSeparator(b, i)
			writeCanonical(b, t)
		}
		b.WriteString(`]`)
	default:
		b.WriteString(schema.String())
	}
}

func writeCanonicalField(b *strings.Builder, f *Field) {
	b.WriteString(`{"name":"` + f.name + `","type":`)
	writeCanonical(b, f.typ)
	b.WriteString(`}`)
}

func writeSeparator(b *strings.Builder, i int) {
	if i > 0 {
		b.WriteString(`,`)
	}
}
