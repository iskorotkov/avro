package avro

import (
	"crypto/sha256"
	"fmt"
)

// identityBeyondFingerprint returns what sets codecs of schemas with one fingerprint apart: the fingerprints of named
// schemas the schema references but does not define, and what a fingerprint leaves out of its fields, enums and numbers:
// their aliases, defaults and what schema resolution made of them.
func identityBeyondFingerprint(schema Schema) []byte {
	return appendIdentity(nil, schema, map[NamedSchema]struct{}{})
}

func appendIdentity(identity []byte, schema Schema, seen map[NamedSchema]struct{}) []byte {
	ref, isRef := schema.(*RefSchema)
	if isRef {
		schema = ref.Schema()
	}
	if named, ok := schema.(NamedSchema); ok {
		if _, ok = seen[named]; ok {
			return identity
		}
		seen[named] = struct{}{}
	}
	if isRef {
		fp := schema.Fingerprint()
		identity = append(identity, fp[:]...)
	}
	switch s := schema.(type) {
	case *RecordSchema:
		identity = append(identity, s.fieldsIdentity.get(func() []byte { return identityOfFields(s) })...)
	case *EnumSchema:
		if s.def != "" || len(s.encodedSymbols) > 0 {
			identity = fmt.Appendf(identity, "%q%q%q;", s.full, s.def, s.encodedSymbols)
		}
	case *PrimitiveSchema:
		if s.encodedType != "" {
			identity = fmt.Appendf(identity, "%q%q;", s.typ, s.encodedType)
		}
	}
	for _, child := range schemaChildren(schema) {
		identity = appendIdentity(identity, child, seen)
	}
	return identity
}

// identityOfFields returns the hash of what a fingerprint leaves out of the fields of s, apart from their types, or nil
// when it leaves out nothing.
func identityOfFields(s *RecordSchema) []byte {
	var identity []byte
	for _, field := range s.Fields() {
		if field.hasDef || field.action != "" || len(field.aliases) > 0 {
			identity = fmt.Appendf(identity, "%q%q%q%q%t%#v;", s.full, field.name, field.action, field.aliases, field.hasDef, field.def)
		}
	}
	if identity == nil {
		return nil
	}
	hash := sha256.Sum256(identity)
	return hash[:]
}
