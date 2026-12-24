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
	elemSize := int(sliceType.Elem().Type1().Size())
	item := arr.item()
	if item.minWireSize == 0 {
		item.valuesWithoutInput = max(item.valuesWithoutInput, elemSize/bytesPerEmptyItemValue)
	}

	return &arrayDecoder{
		typ:      sliceType,
		decoder:  chargeOnStart("decode array", item, decoderOfType(d, arr.Items(), sliceType.Elem())),
		item:     arr.item(),
		elemSize: elemSize,
	}
}

type arrayDecoder struct {
	typ      *reflect2.UnsafeSliceType
	decoder  ValDecoder
	item     itemShape
	elemSize int
}

func (d *arrayDecoder) Decode(ptr unsafe.Pointer, r *Reader) {
	var size int
	sliceType := d.typ

	for {
		l, _ := r.ReadBlockHeader()
		if l == 0 {
			break
		}

		if !r.allowArrayBlock(l, size, d.item) {
			return
		}

		// Grow by what the input backs so a forged count cannot allocate ahead of it.
		owed := r.owe(l, d.item.minWireSize)
		for end := size + l; size < end; {
			next := d.grow(ptr, r, size, end)
			if r.Error != nil {
				r.addErrorContext("reading " + d.typ.String())
				return
			}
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

// grow makes the slice at ptr longer than its size decoded items, up to end, and returns its new length.
func (d *arrayDecoder) grow(ptr unsafe.Pointer, r *Reader, size, end int) int {
	next := size + r.allocItems(end-size, preallocItems(uintptr(d.elemSize)), d.item.minWireSize > 0)
	spare := d.typ.UnsafeCap(ptr)
	if d.elemSize < bytesPerMemoryValue || d.item.minWireSize == 0 || next <= spare {
		growSlice(d.typ, ptr, next)
		return next
	}

	// Large items are charged as they are allocated, no more of them at once than the limits have left, unless that
	// is so few that the slice would be copied over and over.
	grown := min(max(next, spare+spare/4), spare+r.valuesLeft()/(d.elemSize/bytesPerMemoryValue))
	grown = max(grown, spare+spare/8+1)
	if !r.chargeMemory(saturatingMul(grown-spare, d.elemSize)) {
		return size
	}
	next = min(grown, end)
	reallocSlice(d.typ, ptr, next, grown)
	return next
}

// growSlice makes the slice at ptr n items long, with room to spare when it has to move them.
func growSlice(typ *reflect2.UnsafeSliceType, ptr unsafe.Pointer, n int) {
	spare := typ.UnsafeCap(ptr)
	size := spare * int(typ.Elem().Type1().Size())
	if n <= spare || size <= bytesPerCopy {
		typ.UnsafeGrow(ptr, n)
		return
	}
	grown := spare + spare/4
	if size < maxDoubledSliceBytes {
		grown = 2 * spare
	}
	reallocSlice(typ, ptr, n, max(n, grown))
}

const (
	// maxDoubledSliceBytes is up to how many bytes a slice doubles as it grows.
	maxDoubledSliceBytes = 16 << 20
	// bytesPerCopy is how many bytes of a slice are copied at once. The garbage collector cannot interrupt a copy, and
	// waits busily for it to end.
	bytesPerCopy = 64 << 10
)

// reallocSlice moves the slice at ptr to a new one of n items and the given capacity.
func reallocSlice(typ *reflect2.UnsafeSliceType, ptr unsafe.Pointer, n, capacity int) {
	slice := reflect.NewAt(typ.Type1(), ptr).Elem()
	items := reflect.MakeSlice(typ.Type1(), n, capacity)
	step := max(1, bytesPerCopy/max(1, int(typ.Elem().Type1().Size())))
	for from := 0; from < slice.Len(); from += step {
		to := min(from+step, slice.Len())
		reflect.Copy(items.Slice(from, to), slice.Slice(from, to))
	}
	slice.Set(items)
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
