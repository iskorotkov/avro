package avro

import "fmt"

// identityBeyondFingerprint returns what sets codecs of schemas with one fingerprint apart: the fingerprints of named
// schemas the schema references but does not define, and the defaults of its fields.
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
	if rec, ok := schema.(*RecordSchema); ok {
		for _, field := range rec.Fields() {
			if field.hasDef {
				identity = fmt.Appendf(identity, "%q=%#v;", field.name, field.def)
			}
		}
	}
	for _, child := range schemaChildren(schema) {
		identity = appendIdentity(identity, child, seen)
	}
	return identity
}
