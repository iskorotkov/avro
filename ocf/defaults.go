package ocf

import (
	"encoding/binary"
	"fmt"
	"reflect"

	"github.com/iskorotkov/avro/v2"
)

// maxAppendedDefaults is how many bytes the field defaults of an existing file may take when the program appends to it
// with a schema that differs. The encoder writes them into every record that lacks the fields, so the file decides how
// much each of them costs.
const maxAppendedDefaults = 4 << 10

// appendedSchema returns the schema to append values to an existing file with. It is that of the program when both write
// the same bytes and it knows every default the file has, since a file often lacks the defaults of its fields, and
// otherwise that of the file.
func appendedSchema(file, own avro.Schema) (avro.Schema, error) {
	defaults := defaultsOf(file)
	if own != nil && file.Fingerprint() == own.Fingerprint() && containsKeys(defaultsOf(own), defaults) {
		return own, nil
	}

	size := 0
	for _, def := range defaults {
		size += valueSize(def)
	}
	if size > maxAppendedDefaults {
		return nil, fmt.Errorf("cannot append: field defaults in the schema of the file take %d bytes, more than %d", size, maxAppendedDefaults)
	}
	return file, nil
}

func containsKeys(m, keys map[fieldKey]any) bool {
	for key := range keys {
		if _, ok := m[key]; !ok {
			return false
		}
	}
	return true
}

type fieldKey struct {
	record, field string
}

// defaultsOf returns the field defaults of all records of a schema.
func defaultsOf(schema avro.Schema) map[fieldKey]any {
	defaults := map[fieldKey]any{}
	collectDefaults(schema, defaults, map[avro.Schema]struct{}{})
	return defaults
}

func collectDefaults(schema avro.Schema, defaults map[fieldKey]any, seen map[avro.Schema]struct{}) {
	if _, ok := seen[schema]; ok {
		return
	}
	seen[schema] = struct{}{}

	switch s := schema.(type) {
	case *avro.RefSchema:
		collectDefaults(s.Schema(), defaults, seen)
	case *avro.RecordSchema:
		for _, field := range s.Fields() {
			if field.HasDefault() {
				defaults[fieldKey{record: s.FullName(), field: field.Name()}] = field.Default()
			}
			collectDefaults(field.Type(), defaults, seen)
		}
	case *avro.ArraySchema:
		collectDefaults(s.Items(), defaults, seen)
	case *avro.MapSchema:
		collectDefaults(s.Values(), defaults, seen)
	case *avro.UnionSchema:
		for _, branch := range s.Types() {
			collectDefaults(branch, defaults, seen)
		}
	}
}

// valueSize returns how many bytes a default takes at most, with the index of a union branch and the length of a text or
// list counted for each.
func valueSize(v any) int {
	const lengthSize = 5

	switch v := v.(type) {
	case nil:
		return 1
	case bool:
		return 2
	case string:
		return lengthSize + len(v)
	case int:
		return longSize(int64(v))
	case int64:
		return longSize(v)
	case float32, float64:
		return 9
	case []any:
		size := lengthSize
		for _, item := range v {
			size += valueSize(item)
		}
		return size
	case map[string]any:
		size := lengthSize
		for key, item := range v {
			size += lengthSize + len(key) + valueSize(item)
		}
		return size
	default:
		if rv := reflect.ValueOf(v); rv.Kind() == reflect.Slice || rv.Kind() == reflect.Array {
			return lengthSize + rv.Len()
		}
		return binary.MaxVarintLen64
	}
}

func longSize(v int64) int {
	return 1 + len(binary.AppendVarint(make([]byte, 0, binary.MaxVarintLen64), v))
}
