package ocf

import (
	"fmt"
	"reflect"

	"github.com/iskorotkov/avro/v2"
)

// maxAppendedDefaults is how many bytes the defaults of an existing file may take when the program appends to it with a
// schema whose own defaults take fewer. The encoder writes the default of every field a value lacks, so the file decides
// how much each appended value costs.
const maxAppendedDefaults = 16 << 10

// checkAppendedDefaults returns an error when the defaults of the schema a file brings are too large to append with.
func checkAppendedDefaults(file, own avro.Schema) error {
	size := defaultsSize(file, map[avro.Schema]struct{}{})
	if size <= maxAppendedDefaults || size <= defaultsSize(own, map[avro.Schema]struct{}{}) {
		return nil
	}
	return fmt.Errorf("cannot append: defaults in the schema of the file take %d bytes, more than %d", size, maxAppendedDefaults)
}

// defaultsSize returns about how many bytes the field defaults of a schema take when each is written once.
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

func valueSize(v any) int {
	size := 1
	switch v := v.(type) {
	case nil:
	case string:
		size += len(v)
	case []any:
		for _, item := range v {
			size += valueSize(item)
		}
	case map[string]any:
		for key, item := range v {
			size += len(key) + valueSize(item)
		}
	default:
		if rv := reflect.ValueOf(v); rv.Kind() == reflect.Slice || rv.Kind() == reflect.Array {
			size += rv.Len()
		}
	}
	return size
}
