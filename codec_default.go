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
			defaultType = reflect2.TypeOf((*null)(nil))
		}
		defaultEncoder := encoderOfType(newEncoderContext(cfg), field.Type(), defaultType)
		if defaultType.LikePtr() {
			defaultEncoder = &onePtrEncoder{defaultEncoder}
		}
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
	data []byte
	// values is how many values each use of the default builds without input.
	values  int
	decoder ValDecoder
}

// Decode implements ValDecoder.
// The default is decoded from its own bytes as part of the value being decoded, so it counts toward its limits;
// a limit it exceeds is reported on r, and one that its field rejects leaves the field as it is. What it builds without input is charged once, here, so the helper reader charges none.
// Its strings share the encoded default, which is never written, so a long string default costs nothing to repeat.
func (d *defaultDecoder) Decode(ptr unsafe.Pointer, r *Reader) {
	if !r.startItem("decode default", d.values) {
		return
	}
	rr := r.cfg.borrowReader(d.data)
	defer r.cfg.returnReader(rr)
	rr.immutable = true

	r.shareLimits(rr, func() { d.decoder.Decode(ptr, rr) })
	if isLimitError(rr.Error) {
		r.reportErr("decode default", rr.Error)
	}
}

// defaultCost returns how many values decoding def into typ builds each time. A null, or a plain scalar or string
// field, is filled in place, sharing the bytes of a string, so it builds nothing, and a pointer to one only the value
// it points to. The strings of any other target share their bytes too, except those a text unmarshaler may copy, so
// there each byte counts.
func defaultCost(def any, typ reflect2.Type) int {
	switch {
	case typ.Kind() == reflect.Interface:
		return defaultValues(def, true)
	case def == nil, isPlainScalar(typ):
		return 0
	case typ.Kind() == reflect.Pointer && isPlainScalar(typ.(*reflect2.UnsafePtrType).Elem()):
		return 1
	case typ.Implements(textUnmarshalerType) || reflect2.PtrTo(typ).Implements(textUnmarshalerType):
		return defaultValues(def, false)
	default:
		return defaultValues(def, true)
	}
}

// defaultValues returns how many values a default builds: each of its values, and each byte of its bytes and fixed
// values, and of its strings and map keys unless they are shared.
func defaultValues(v any, sharedStrings bool) int {
	n := 1
	switch v := v.(type) {
	case nil:
	case string:
		if !sharedStrings {
			n = saturatingAdd(n, len(v))
		}
	case []any:
		for _, item := range v {
			n = saturatingAdd(n, defaultValues(item, sharedStrings))
		}
	case map[string]any:
		for key, item := range v {
			if !sharedStrings {
				n = saturatingAdd(n, len(key))
			}
			n = saturatingAdd(n, defaultValues(item, sharedStrings))
		}
	default:
		if rv := reflect.ValueOf(v); rv.Kind() == reflect.Slice || rv.Kind() == reflect.Array {
			n = saturatingAdd(n, rv.Len())
		}
	}
	return n
}

// isPlainScalar reports whether typ is a boolean, number or string type that decodes without a text unmarshaler.
func isPlainScalar(typ reflect2.Type) bool {
	switch typ.Kind() {
	case reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Float32, reflect.Float64, reflect.String:
		return !typ.Implements(textUnmarshalerType) && !reflect2.PtrTo(typ).Implements(textUnmarshalerType)
	default:
		return false
	}
}
