package avro

import (
	"errors"
	"fmt"
	"io"
	"reflect"
	"unsafe"

	"github.com/modern-go/reflect2"
)

func createDecoderOfArray(d *decoderContext, schema *ArraySchema, typ reflect2.Type) ValDecoder {
	if typ.Kind() != reflect.Slice {
		return &errorDecoder{err: fmt.Errorf("avro: %s is unsupported for Avro %s", typ.String(), schema.Type())}
	}

	sliceType := typ.(*reflect2.UnsafeSliceType)
	if dec, ok := newScalarArrayDecoder(schema, sliceType); ok {
		return dec
	}

	return decoderOfArray(d, schema, typ)
}

func createEncoderOfArray(e *encoderContext, schema *ArraySchema, typ reflect2.Type) ValEncoder {
	if typ.Kind() != reflect.Slice {
		return &errorEncoder{err: fmt.Errorf("avro: %s is unsupported for Avro %s", typ.String(), schema.Type())}
	}

	sliceType := typ.(*reflect2.UnsafeSliceType)
	if enc, ok := newScalarArrayEncoder(e, schema, sliceType); ok {
		return enc
	}

	return encoderOfArray(e, schema, typ)
}

func decoderOfArray(d *decoderContext, arr *ArraySchema, typ reflect2.Type) ValDecoder {
	sliceType := typ.(*reflect2.UnsafeSliceType)
	item := arr.item()
	size := int(sliceType.Elem().Type1().Size())
	if item.minWireSize == 0 {
		item.valuesWithoutInput = max(item.valuesWithoutInput, size/bytesPerEmptyItemValue)
	} else {
		item.memory = size
	}
	decoder := chargeOnStart("decode array", item, decoderOfType(d, arr.Items(), sliceType.Elem()))

	return &arrayDecoder{
		typ:     sliceType,
		decoder: decoder,
		item:    arr.item(),
		chunk:   preallocItems(sliceType.Elem().Type1().Size()),
		backed:  item.minWireSize > 0 && size/item.minWireSize <= maxBackedMemory,
	}
}

type arrayDecoder struct {
	typ     *reflect2.UnsafeSliceType
	decoder ValDecoder
	item    itemShape
	chunk   int
	// backed reports whether the input that an item takes at least pays for its memory.
	backed bool
}

func (d *arrayDecoder) Decode(ptr unsafe.Pointer, r *Reader) {
	var size int
	sliceType := d.typ

	for {
		l, _ := r.ReadBlockHeader()
		if l == 0 {
			break
		}

		if !r.allowArrayBlock(l, d.item) {
			return
		}

		// Grow by what the input backs so a forged count cannot allocate ahead of it.
		owed := r.owe(l, d.item.minWireSize)
		for end := size + l; size < end; {
			next := size + r.allocItems(end-size, d.chunk, d.backed)
			growSlice(sliceType, ptr, next)
			for ; size < next; size++ {
				r.limits.owed -= owed
				d.decoder.Decode(sliceType.UnsafeGetIndex(ptr, size), r)
				if r.Error != nil {
					r.addErrorContext("reading " + d.typ.String())
					return
				}
			}
		}
	}

	if size == 0 {
		emptySlice(sliceType, ptr)
	}

	if r.Error != nil && !errors.Is(r.Error, io.EOF) {
		r.addErrorContext(d.typ.String())
	}
}

// maxDoubledSlice is the memory up to which a slice of items over bytesPerMemoryValue doubles as it grows.
const maxDoubledSlice = 1 << 20

// growSlice makes the slice at ptr n items long. A slice of large items that takes much memory gets little to spare,
// since only its items count toward the limits.
func growSlice(typ *reflect2.UnsafeSliceType, ptr unsafe.Pointer, n int) {
	size, spare := int(typ.Elem().Type1().Size()), typ.UnsafeCap(ptr)
	if size < bytesPerMemoryValue || n <= spare || spare*size < maxDoubledSlice {
		typ.UnsafeGrow(ptr, n)
		return
	}
	slice := reflect.NewAt(typ.Type1(), ptr).Elem()
	grown := reflect.MakeSlice(typ.Type1(), n, max(n, spare+spare/4))
	reflect.Copy(grown, slice)
	slice.Set(grown)
}

// emptySlice makes the slice at ptr empty but not nil, keeping the capacity it has.
func emptySlice(typ *reflect2.UnsafeSliceType, ptr unsafe.Pointer) {
	if typ.UnsafeIsNil(ptr) {
		typ.UnsafeSet(ptr, typ.UnsafeMakeSlice(0, 0))
		return
	}
	slice := (*[]struct{})(ptr)
	*slice = (*slice)[:0]
}

func encoderOfArray(e *encoderContext, arr *ArraySchema, typ reflect2.Type) ValEncoder {
	sliceType := typ.(*reflect2.UnsafeSliceType)
	encoder := encoderOfType(e, arr.Items(), sliceType.Elem())

	return &arrayEncoder{
		blockLength: e.cfg.getBlockLength(),
		typ:         sliceType,
		encoder:     encoder,
	}
}

type arrayEncoder struct {
	blockLength int
	typ         *reflect2.UnsafeSliceType
	encoder     ValEncoder
}

func (e *arrayEncoder) Encode(ptr unsafe.Pointer, w *Writer) {
	blockLength := e.blockLength
	length := e.typ.UnsafeLengthOf(ptr)

	for i := 0; i < length && w.Error == nil; i += blockLength {
		w.WriteBlockCB(func(w *Writer) int64 {
			count := int64(0)
			for j := i; j < i+blockLength && j < length; j++ {
				elemPtr := e.typ.UnsafeGetIndex(ptr, j)
				e.encoder.Encode(elemPtr, w)
				if w.Error != nil && !errors.Is(w.Error, io.EOF) {
					w.Error = fmt.Errorf("%s: %w", e.typ.String(), w.Error)
					return count
				}
				count++
			}

			return count
		})
	}

	w.WriteBlockHeader(0, 0)

	if w.Error != nil && !errors.Is(w.Error, io.EOF) {
		w.Error = fmt.Errorf("%v: %w", e.typ, w.Error)
	}
}
