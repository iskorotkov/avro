package avro

import (
	"fmt"
	"reflect"
	"unsafe"

	"github.com/modern-go/reflect2"
)

func createDefaultDecoder(d *decoderContext, field *Field, typ reflect2.Type) ValDecoder {
	cfg := d.cfg
	fn := func(def any) ([]byte, error) {
		defaultType := reflect2.TypeOf(def)
		if defaultType == nil {
			defaultType = nullType
		}
		defaultEncoder := encoderOfValue(d.defaults, field.Type(), defaultType)
		w := cfg.borrowWriter()
		defer cfg.returnWriter(w)

		defaultEncoder.Encode(reflect2.PtrOf(def), w)
		if w.Error != nil {
			return nil, w.Error
		}
		b := w.Buffer()
		data := make([]byte, len(b))
		copy(data, b)

		return data, nil
	}

	b, err := field.encodeDefault(fn)
	if err != nil {
		return &errorDecoder{err: fmt.Errorf("decode default: %w", err)}
	}
	decoder := decoderOfType(d, field.Type(), typ)
	if _, unsupported := decoder.(*errorDecoder); unsupported {
		// A field whose type cannot hold its default keeps the value it has.
		return &nullCodec{}
	}
	return &defaultDecoder{
		data:    b,
		values:  defaultCost(field.Default(), typ),
		decoder: decoder,
	}
}

type defaultDecoder struct {
	data    []byte
	values  int
	decoder ValDecoder
}

// Decode implements ValDecoder.
// The default counts toward the limits of the value being decoded, and one that its field rejects leaves the field as it is.
// Its strings share the encoded default, which is never written.
func (d *defaultDecoder) Decode(ptr unsafe.Pointer, r *Reader) {
	if !r.startItem("decode default", d.values) {
		return
	}
	rr := r.cfg.borrowReader(d.data)
	defer r.cfg.returnReader(rr)
	rr.immutable = true

	r.shareLimits(rr, func() { d.decoder.Decode(ptr, rr) })
	if rr.Error != nil && isLimitError(rr.Error) {
		r.reportErr("decode default", rr.Error)
	}
}

// defaultCost returns how many values each use of def builds in typ: none for a null or plain scalar filled in place.
func defaultCost(def any, typ reflect2.Type) int {
	if typ.Kind() != reflect.Interface && (def == nil || isPlainScalar(typ)) {
		return 0
	}
	return defaultValues(def)
}

// defaultValues counts the values of a default and the bytes it copies. Strings and map keys share theirs.
func defaultValues(v any) int {
	n := 1
	switch v := v.(type) {
	case nil, string:
	case []any:
		for _, item := range v {
			n = saturatingAdd(n, defaultValues(item))
		}
	case map[string]any:
		for _, item := range v {
			n = saturatingAdd(n, defaultValues(item))
		}
	default:
		if rv := reflect.ValueOf(v); rv.Kind() == reflect.Slice || rv.Kind() == reflect.Array {
			n = saturatingAdd(n, rv.Len())
		}
	}
	return n
}

func isPlainScalar(typ reflect2.Type) bool {
	switch typ.Kind() {
	case reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Float32, reflect.Float64, reflect.String:
		return !typ.Implements(textUnmarshalerType) && !reflect2.PtrTo(typ).Implements(textUnmarshalerType)
	default:
		return false
	}
}
