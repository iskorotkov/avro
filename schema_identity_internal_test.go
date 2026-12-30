package avro

import (
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestExternalRefsIdentity(t *testing.T) {
	enum, err := NewEnumSchema("E", "", []string{"A"})
	require.NoError(t, err)
	other, err := NewEnumSchema("O", "", []string{"B"})
	require.NoError(t, err)
	inner, err := NewRecordSchema("I", "", []*Field{mustNewField(t, "o", NewRefSchema(other))})
	require.NoError(t, err)
	enumFP, otherFP, innerFP := enum.Fingerprint(), other.Fingerprint(), inner.Fingerprint()

	tests := []struct {
		name   string
		schema Schema
		want   []byte
	}{
		{name: "primitive", schema: NewPrimitiveSchema(Int, nil), want: nil},
		{name: "definition", schema: enum, want: nil},
		{name: "external ref", schema: NewArraySchema(NewRefSchema(enum)), want: append(enumFP[:], "@0:32;"...)},
		{
			name:   "ref after definition",
			schema: mustNewUnion(t, NewArraySchema(enum), NewMapSchema(NewRefSchema(enum))),
			want:   nil,
		},
		{
			name:   "duplicate external ref",
			schema: mustNewUnion(t, NewArraySchema(NewRefSchema(enum)), NewMapSchema(NewRefSchema(enum))),
			want:   append(enumFP[:], "@0:32;@0:38;"...),
		},
		{
			name:   "transitive external ref",
			schema: NewArraySchema(NewRefSchema(inner)),
			want:   slices.Concat(innerFP[:], otherFP[:], []byte("@0:32;@0:70;")),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, identityBeyondFingerprint(tt.schema))
		})
	}
}

func TestExternalRefsIdentity_RecursiveRecord(t *testing.T) {
	schema, err := Parse(`{"type":"record","name":"N","fields":[{"name":"next","type":["null","N"]}]}`)
	require.NoError(t, err)

	assert.Empty(t, identityBeyondFingerprint(schema))
	assert.Equal(t, schema.Fingerprint(), schema.CacheFingerprint())
}

func TestCacheFingerprint_TellsApartWhereSchemasDiffer(t *testing.T) {
	parse := func(a, b string) Schema {
		const nested = `{"type":"record","name":"N","fields":[{"name":"a","type":%q},{"name":"b","type":%q}]}`
		s, err := ParseWithCache(fmt.Sprintf(nested, a, b), "", &SchemaCache{})
		require.NoError(t, err)
		return s
	}
	promoted := func(a, b string) Schema {
		s, err := NewSchemaCompatibility().Resolve(parse("double", "double"), parse(a, b))
		require.NoError(t, err)
		return s
	}
	record := func(name string, types ...Schema) Schema {
		fields := make([]*Field, len(types))
		for i, typ := range types {
			fields[i] = mustNewField(t, fmt.Sprintf("f%d", i), typ)
		}
		r, err := NewRecordSchema(name, "", fields)
		require.NoError(t, err)
		return r
	}
	plain := promoted("double", "double")
	one, other := record("M", NewPrimitiveSchema(Int, nil)), record("M", NewPrimitiveSchema(String, nil))
	ref := func(s Schema) Schema { return NewRefSchema(s.(NamedSchema)) }

	tests := []struct {
		name string
		a, b Schema
	}{
		{
			name: "field with a promotion",
			a:    record("R", promoted("int", "double")),
			b:    record("R", promoted("double", "int")),
		},
		{
			name: "one of two definitions of a name",
			a:    record("R", promoted("int", "double"), plain),
			b:    record("R", plain, promoted("int", "double")),
		},
		{
			name: "reference to another type of the same name",
			a:    record("R", one, other, ref(one)),
			b:    record("R", one, other, ref(other)),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.a.Fingerprint(), tt.b.Fingerprint())
			assert.NotEqual(t, tt.a.CacheFingerprint(), tt.b.CacheFingerprint())
		})
	}
}

func mustNewField(t *testing.T, name string, typ Schema) *Field {
	t.Helper()

	f, err := NewField(name, typ)
	require.NoError(t, err)
	return f
}

func mustNewUnion(t *testing.T, types ...Schema) *UnionSchema {
	t.Helper()

	u, err := NewUnionSchema(types)
	require.NoError(t, err)
	return u
}

func TestCacheFingerprint_TellsApartWhatFingerprintLeavesOut(t *testing.T) {
	const schema = `{"type":"record","name":"R","fields":[
		{"name":"p","type":{"type":"record","name":"P","fields":[{"name":"a","type":"int"%s}]}},
		{"name":"q","type":{"type":"record","name":"Q","fields":[{"name":"a","type":"int"%s}]}},
		{"name":"e","type":{"type":"enum","name":"E","symbols":["A","B"]%s}}]}`
	variants := [][3]string{
		{"", "", ""},
		{`,"default":1`, "", ""},
		{"", `,"default":1`, ""},
		{"", `,"default":2`, ""},
		{`,"aliases":["b"]`, "", ""},
		{"", `,"aliases":["b"]`, ""},
		{"", "", `,"default":"A"`},
		{"", "", `,"default":"B"`},
	}

	seen := map[[32]byte][3]string{}
	for _, v := range variants {
		parsed, err := ParseWithCache(fmt.Sprintf(schema, v[0], v[1], v[2]), "", &SchemaCache{})
		require.NoError(t, err)

		fingerprint := parsed.CacheFingerprint()
		assert.NotContains(t, seen, fingerprint)
		seen[fingerprint] = v
	}
}
