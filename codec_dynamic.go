package avro

import (
	"errors"
	"reflect"
	"sync"
	"unsafe"

	"github.com/modern-go/reflect2"
)

type efaceDecoder struct {
	schema Schema
	typ    reflect2.Type
	dec    ValDecoder
}

func newEfaceDecoder(d *decoderContext, schema Schema) ValDecoder {
	typ, err := genericReceiver(schema)
	if err != nil {
		return &errorDecoder{err: err}
	}
	dec := decoderOfType(d, schema, typ)

	return &efaceDecoder{
		schema: schema,
		typ:    typ,
		dec:    dec,
	}
}

func (d *efaceDecoder) Decode(ptr unsafe.Pointer, r *Reader) {
	pObj := (*any)(ptr)

	defer func() {
		if r.Error != nil {
			return
		}
		obj, err := r.cfg.typeConverters.DecodeTypeConvert(*pObj, d.schema)
		if err != nil && !errors.Is(err, errNoTypeConverter) {
			r.Error = err
		}
		*pObj = obj
	}()

	if *pObj == nil {
		*pObj = genericDecode(d.typ, d.dec, r)
		return
	}

	typ := reflect2.TypeOf(*pObj)
	if typ.Kind() != reflect.Pointer {
		*pObj = genericDecode(d.typ, d.dec, r)
		return
	}

	ptrType := typ.(*reflect2.UnsafePtrType)
	ptrElemType := ptrType.Elem()
	if reflect2.IsNil(*pObj) {
		obj := ptrElemType.New()
		r.ReadVal(d.schema, obj)
		*pObj = obj
		return
	}
	r.ReadVal(d.schema, *pObj)
}

type interfaceEncoder struct {
	schema  Schema
	typ     reflect2.Type
	dynamic *dynamicEncoders
}

func (e *interfaceEncoder) Encode(ptr unsafe.Pointer, w *Writer) {
	obj := e.typ.UnsafeIndirect(ptr)

	obj, err := w.cfg.typeConverters.EncodeTypeConvert(obj, e.schema)
	if err != nil && !errors.Is(err, errNoTypeConverter) {
		w.Error = err
		return
	}

	e.dynamic.encode(w, e.schema, obj)
}

// dynamicEncoders holds the encoders of values whose type is only known as they are encoded. Schemas are told apart by
// identity, as in a contextKey: a fingerprint walks all that a schema reaches, for each of the schemas that reach it.
type dynamicEncoders struct {
	encoders sync.Map // map[contextKey]ValEncoder
}

func (d *dynamicEncoders) encode(w *Writer, schema Schema, val any) {
	if ref, ok := schema.(*RefSchema); ok {
		schema = ref.Schema()
	}
	key := contextKey{schema: schema, rtype: reflect2.RTypeOf(val)}
	encoder, ok := d.encoders.Load(key)
	if !ok {
		typ := reflect2.TypeOf(val)
		if typ == nil {
			typ = nullType
		}
		encoder = encoderOfValue(newEncoderContext(w.cfg, d), schema, typ)
		d.encoders.Store(key, encoder)
	}
	encoder.(ValEncoder).Encode(reflect2.PtrOf(val), w)
}
