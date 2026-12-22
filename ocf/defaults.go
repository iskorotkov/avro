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
// the same bytes, since a file may lack the defaults of its fields, and otherwise that of the file.
func appendedSchema(file, own avro.Schema) (avro.Schema, error) {
	if file.Fingerprint() == own.Fingerprint() {
		return own, nil
	}
	if size := defaultsSize(file, map[avro.Schema]struct{}{}); size > maxAppendedDefaults {
		return nil, fmt.Errorf("cannot append: field defaults in the schema of the file take %d bytes, more than %d", size, maxAppendedDefaults)
	}
	return file, nil
}

// defaultsSize returns how many bytes the field defaults of a schema take at most when each is written once.
func defaultsSize(schema avro.Schema, seen map[avro.Schema]struct{}) int {
	if _, ok := seen[schema]; ok {
		return 0
	}
	seen[schema] = struct{}{}

	size := 0
	switch s := schema.(type) {
	case *avro.RefSchema:
		return defaultsSize(s.Schema(), seen)
	case *avro.RecordSchema:
		for _, field := range s.Fields() {
			if field.HasDefault() {
				size += valueSize(field.Default())
			}
			size += defaultsSize(field.Type(), seen)
		}
	case *avro.ArraySchema:
		return defaultsSize(s.Items(), seen)
	case *avro.MapSchema:
		return defaultsSize(s.Values(), seen)
	case *avro.UnionSchema:
		for _, branch := range s.Types() {
			size += defaultsSize(branch, seen)
		}
	}
	return size
}

// valueSize returns how many bytes a default takes at most, with the index of a union branch and the length of a text or
// list counted for each.
func valueSize(v any) int {
	const lengthSize = 5

	switch v := v.(type) {
	case nil, bool:
		return 1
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
