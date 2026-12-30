package avro

import (
	"crypto/sha256"
	"fmt"
	"slices"
)

// identityBeyondFingerprint returns what sets codecs of schemas with one fingerprint apart: references to schemas defined
// elsewhere, defaults, aliases and what schema resolution changed.
func identityBeyondFingerprint(schema Schema) []byte {
	return appendIdentity(nil, schema, map[NamedSchema]struct{}{}, map[string][]NamedSchema{})
}

// appendIdentity adds what the canonical form of schema leaves out, in a form that tells where in the schema it belongs.
// The canonical form gives only the name of a reference, which stands for the first type of that name in defs.
func appendIdentity(identity []byte, schema Schema, seen map[NamedSchema]struct{}, defs map[string][]NamedSchema) []byte {
	ref, isRef := schema.(*RefSchema)
	if isRef {
		schema = ref.Schema()
	}
	if named, ok := schema.(NamedSchema); ok {
		_, known := seen[named]
		if known && isRef {
			if i := slices.Index(defs[named.FullName()], named); i > 0 {
				identity = fmt.Appendf(identity, "#%d;", i)
			}
			return identity
		}
		if !known {
			defs[named.FullName()] = append(defs[named.FullName()], named)
		}
		seen[named] = struct{}{}
		if aliases := named.Aliases(); len(aliases) > 0 {
			identity = fmt.Appendf(identity, "%q%q;", named.FullName(), aliases)
		}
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
	for i, child := range schemaChildren(schema) {
		start := len(identity)
		identity = appendIdentity(identity, child, seen, defs)
		if n := len(identity) - start; n > 0 {
			identity = fmt.Appendf(identity, "@%d:%d;", i, n)
		}
	}
	return identity
}

func identityOfFields(s *RecordSchema) []byte {
	var identity []byte
	for i, field := range s.Fields() {
		if field.hasDef || field.action != "" || len(field.aliases) > 0 {
			identity = fmt.Appendf(identity, "%d%q%q%q%t%#v;", i, field.name, field.action, field.aliases, field.hasDef, field.def)
		}
	}
	if identity == nil {
		return nil
	}
	hash := sha256.Sum256(identity)
	return hash[:]
}
