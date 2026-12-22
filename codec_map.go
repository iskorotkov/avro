package avro

import (
	"encoding"
	"errors"
	"fmt"
	"io"
	"reflect"
	"unsafe"

	"github.com/modern-go/reflect2"
)

func createDecoderOfMap(d *decoderContext, schema *MapSchema, typ reflect2.Type) ValDecoder {
	if typ.Kind() == reflect.Map {
		keyType := typ.(reflect2.MapType).Key()
		switch {
		case keyType.Kind() == reflect.String:
			return decoderOfMap(d, schema, typ)
		case keyType.Implements(textUnmarshalerType):
			return decoderOfMapUnmarshaler(d, schema, typ)
		}
	}

	return &errorDecoder{err: fmt.Errorf("avro: %s is unsupported for Avro %s", typ.String(), schema.Type())}
}

func createEncoderOfMap(e *encoderContext, schema *MapSchema, typ reflect2.Type) ValEncoder {
	if typ.Kind() == reflect.Map {
		keyType := typ.(reflect2.MapType).Key()
		switch {
		case keyType.Kind() == reflect.String:
			return encoderOfMap(e, schema, typ)
		case keyType.Implements(textAppenderType):
			return encoderOfMapAppender(e, schema, typ)
		case keyType.Implements(textMarshalerType):
			return encoderOfMapMarshaler(e, schema, typ)
		}
	}

	return &errorEncoder{err: fmt.Errorf("avro: %s is unsupported for Avro %s", typ.String(), schema.Type())}
}

func decoderOfMap(d *decoderContext, m *MapSchema, typ reflect2.Type) ValDecoder {
	mapType := typ.(*reflect2.UnsafeMapType)
	value := m.value()
	value.memory = int(mapType.Elem().Type1().Size())
	decoder := chargeOnStart("decode map", value, decoderOfType(d, m.Values(), mapType.Elem()))

	return &mapDecoder{
		mapType:  mapType,
		elemType: mapType.Elem(),
		decoder:  decoder,
		value:    m.value(),
	}
}

type mapDecoder struct {
	mapType  *reflect2.UnsafeMapType
	elemType reflect2.Type
	decoder  ValDecoder
	value    itemShape
}

func (d *mapDecoder) Decode(ptr unsafe.Pointer, r *Reader) {
	isNil := d.mapType.UnsafeIsNil(ptr)

	for {
		l, _ := r.ReadBlockHeader()
		if l == 0 {
			break
		}

		if !r.allowMapBlock(l, d.value) {
			return
		}

		if isNil {
			d.mapType.UnsafeSet(ptr, d.mapType.UnsafeMakeMap(r.allocItems(l, maxBlockPrealloc, true)))
			isNil = false
		}

		owed := r.owe(l, mapEntryWireSize(d.value))
		for range l {
			r.limits.owed -= owed
			keyPtr := reflect2.PtrOf(r.ReadString())

			elemPtr := d.mapType.UnsafeGetIndex(ptr, keyPtr)
			if elemPtr == nil {
				elemPtr = d.elemType.UnsafeNew()
			}

			d.decoder.Decode(elemPtr, r)
			if r.Error != nil {
				r.addErrorContext("reading map[string]" + d.elemType.String())
				return
			}

			d.mapType.UnsafeSetIndex(ptr, keyPtr, elemPtr)
		}
	}

	if isNil {
		d.mapType.UnsafeSet(ptr, d.mapType.UnsafeMakeMap(0))
	}

	if r.Error != nil && !errors.Is(r.Error, io.EOF) {
		r.addErrorContext(d.mapType.String())
	}
}

func decoderOfMapUnmarshaler(d *decoderContext, m *MapSchema, typ reflect2.Type) ValDecoder {
	mapType := typ.(*reflect2.UnsafeMapType)
	value := m.value()
	value.memory = int(mapType.Elem().Type1().Size())
	decoder := chargeOnStart("decode map", value, decoderOfType(d, m.Values(), mapType.Elem()))

	return &mapDecoderUnmarshaler{
		mapType:  mapType,
		keyType:  mapType.Key(),
		elemType: mapType.Elem(),
		decoder:  decoder,
		value:    m.value(),
	}
}

type mapDecoderUnmarshaler struct {
	mapType  *reflect2.UnsafeMapType
	keyType  reflect2.Type
	elemType reflect2.Type
	decoder  ValDecoder
	value    itemShape
}

func (d *mapDecoderUnmarshaler) Decode(ptr unsafe.Pointer, r *Reader) {
	isNil := d.mapType.UnsafeIsNil(ptr)

	for {
		l, _ := r.ReadBlockHeader()
		if l == 0 {
			break
		}

		if !r.allowMapBlock(l, d.value) {
			return
		}

		if isNil {
			d.mapType.UnsafeSet(ptr, d.mapType.UnsafeMakeMap(r.allocItems(l, maxBlockPrealloc, true)))
			isNil = false
		}

		owed := r.owe(l, mapEntryWireSize(d.value))
		for range l {
			r.limits.owed -= owed
			keyPtr := r.newValue(d.keyType)
			if keyPtr == nil {
				return
			}
			keyObj := valueAt(d.keyType, keyPtr)
			if reflect2.IsNil(keyObj) {
				ptrType, ok := d.keyType.(*reflect2.UnsafePtrType)
				if !ok {
					r.ReportError("decode map key", "cannot decode into nil "+d.keyType.String())
					return
				}
				newPtr := r.newValue(ptrType.Elem())
				if newPtr == nil {
					return
				}
				*(*unsafe.Pointer)(keyPtr) = newPtr
				keyObj = valueAt(d.keyType, keyPtr)
			}
			unmarshaler := keyObj.(encoding.TextUnmarshaler)
			key := r.ReadBytes()
			if r.Error != nil || !r.chargeMemory(len(key)) {
				return
			}
			if err := unmarshaler.UnmarshalText(key); err != nil {
				r.ReportError("mapDecoderUnmarshaler", err.Error())
				return
			}

			elemPtr := d.elemType.UnsafeNew()
			d.decoder.Decode(elemPtr, r)
			if r.Error != nil {
				r.addErrorContext("reading " + d.mapType.String())
				return
			}

			d.mapType.UnsafeSetIndex(ptr, keyPtr, elemPtr)
		}
	}

	if isNil {
		d.mapType.UnsafeSet(ptr, d.mapType.UnsafeMakeMap(0))
	}

	if r.Error != nil && !errors.Is(r.Error, io.EOF) {
		r.addErrorContext(d.mapType.String())
	}
}

func encoderOfMap(e *encoderContext, m *MapSchema, typ reflect2.Type) ValEncoder {
	mapType := typ.(*reflect2.UnsafeMapType)
	encoder := encoderOfType(e, m.Values(), mapType.Elem())

	return &mapEncoder{
		blockLength: e.cfg.getBlockLength(),
		mapType:     mapType,
		encoder:     encoder,
	}
}

type mapEncoder struct {
	blockLength int
	mapType     *reflect2.UnsafeMapType
	encoder     ValEncoder
}

func (e *mapEncoder) Encode(ptr unsafe.Pointer, w *Writer) {
	blockLength := e.blockLength

	iter := e.mapType.UnsafeIterate(ptr)

	for {
		wrote := w.WriteBlockCB(func(w *Writer) int64 {
			var i int
			for i = 0; w.Error == nil && iter.HasNext() && i < blockLength; i++ {
				keyPtr, elemPtr := iter.UnsafeNext()
				w.WriteString(*(*string)(keyPtr))
				e.encoder.Encode(elemPtr, w)
			}

			return int64(i)
		})

		if wrote == 0 || w.Error != nil {
			break
		}
	}

	if w.Error != nil && !errors.Is(w.Error, io.EOF) {
		w.Error = fmt.Errorf("%v: %w", e.mapType, w.Error)
	}
}

func encoderOfMapMarshaler(e *encoderContext, m *MapSchema, typ reflect2.Type) ValEncoder {
	mapType := typ.(*reflect2.UnsafeMapType)
	encoder := encoderOfType(e, m.Values(), mapType.Elem())

	return &mapEncoderMarshaller{
		blockLength: e.cfg.getBlockLength(),
		mapType:     mapType,
		keyType:     mapType.Key(),
		encoder:     encoder,
	}
}

type mapEncoderMarshaller struct {
	blockLength int
	mapType     *reflect2.UnsafeMapType
	keyType     reflect2.Type
	encoder     ValEncoder
}

func (e *mapEncoderMarshaller) Encode(ptr unsafe.Pointer, w *Writer) {
	blockLength := e.blockLength

	iter := e.mapType.UnsafeIterate(ptr)

	for {
		wrote := w.WriteBlockCB(func(w *Writer) int64 {
			var i int
			for i = 0; w.Error == nil && iter.HasNext() && i < blockLength; i++ {
				keyPtr, elemPtr := iter.UnsafeNext()

				obj := valueAt(e.keyType, keyPtr)
				if e.keyType.IsNullable() && reflect2.IsNil(obj) {
					w.Error = errors.New("avro: mapEncoderMarshaller: encoding nil TextMarshaller")
					return int64(0)
				}
				marshaler := obj.(encoding.TextMarshaler)
				b, err := marshaler.MarshalText()
				if err != nil {
					w.Error = err
					return int64(0)
				}

				w.WriteBytes(b)

				e.encoder.Encode(elemPtr, w)
			}
			return int64(i)
		})

		if wrote == 0 || w.Error != nil {
			break
		}
	}

	if w.Error != nil && !errors.Is(w.Error, io.EOF) {
		w.Error = fmt.Errorf("%v: %w", e.mapType, w.Error)
	}
}

func encoderOfMapAppender(e *encoderContext, m *MapSchema, typ reflect2.Type) ValEncoder {
	mapType := typ.(*reflect2.UnsafeMapType)
	encoder := encoderOfType(e, m.Values(), mapType.Elem())

	return &mapEncoderAppender{
		blockLength: e.cfg.getBlockLength(),
		mapType:     mapType,
		keyType:     mapType.Key(),
		encoder:     encoder,
	}
}

type mapEncoderAppender struct {
	blockLength int
	mapType     *reflect2.UnsafeMapType
	keyType     reflect2.Type
	encoder     ValEncoder
}

func (e *mapEncoderAppender) Encode(ptr unsafe.Pointer, w *Writer) {
	blockLength := e.blockLength

	iter := e.mapType.UnsafeIterate(ptr)

	for {
		wrote := w.WriteBlockCB(func(w *Writer) int64 {
			var i int
			for i = 0; w.Error == nil && iter.HasNext() && i < blockLength; i++ {
				keyPtr, elemPtr := iter.UnsafeNext()

				obj := valueAt(e.keyType, keyPtr)
				if e.keyType.IsNullable() && reflect2.IsNil(obj) {
					w.Error = errors.New("avro: mapEncoderAppender: encoding nil TextAppender")
					return int64(0)
				}
				// AppendText must derive its result from the passed-in buffer, not alias internal state, or w.scratch reuse will corrupt later keys.
				appender := obj.(encoding.TextAppender)
				b, err := appender.AppendText(w.scratch[:0])
				if err != nil {
					w.Error = err
					return int64(0)
				}
				w.scratch = b

				w.WriteBytes(b)

				e.encoder.Encode(elemPtr, w)
			}
			return int64(i)
		})

		if wrote == 0 || w.Error != nil {
			break
		}
	}

	if w.Error != nil && !errors.Is(w.Error, io.EOF) {
		w.Error = fmt.Errorf("%v: %w", e.mapType, w.Error)
	}
}
