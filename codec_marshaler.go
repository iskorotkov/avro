package avro

import (
	"encoding"
	"errors"
	"math/big"
	"strconv"
	"strings"
	"unsafe"

	"github.com/modern-go/reflect2"
)

var (
	textMarshalerType   = reflect2.TypeOfPtr((*encoding.TextMarshaler)(nil)).Elem()
	textUnmarshalerType = reflect2.TypeOfPtr((*encoding.TextUnmarshaler)(nil)).Elem()
	// textAppenderType is preferred over textMarshalerType at every dispatch site; encoding contract requires AppendText output to match MarshalText.
	textAppenderType = reflect2.TypeOfPtr((*encoding.TextAppender)(nil)).Elem()
)

func createDecoderOfMarshaler(schema Schema, typ reflect2.Type) ValDecoder {
	if typ.Implements(textUnmarshalerType) && schema.Type() == String {
		return &textMarshalerCodec{typ}
	}
	ptrType := reflect2.PtrTo(typ)
	if ptrType.Implements(textUnmarshalerType) && schema.Type() == String {
		return &referenceDecoder{
			&textMarshalerCodec{ptrType},
		}
	}
	return nil
}

func createEncoderOfMarshaler(schema Schema, typ reflect2.Type) ValEncoder {
	if schema.Type() != String {
		return nil
	}
	if typ.Implements(textAppenderType) {
		return &textAppenderCodec{typ: typ}
	}
	if typ.Implements(textMarshalerType) {
		return &textMarshalerCodec{typ: typ}
	}
	return nil
}

type textMarshalerCodec struct {
	typ reflect2.Type
}

func (c textMarshalerCodec) Decode(ptr unsafe.Pointer, r *Reader) {
	obj := valueAt(c.typ, ptr)
	if reflect2.IsNil(obj) {
		ptrType, ok := c.typ.(*reflect2.UnsafePtrType)
		if !ok {
			r.ReportError("decode text", "cannot decode into nil "+c.typ.String())
			return
		}
		newPtr := r.newValue(ptrType.Elem())
		if newPtr == nil {
			return
		}
		*(*unsafe.Pointer)(ptr) = newPtr
		obj = valueAt(c.typ, ptr)
	}
	unmarshaler := obj.(encoding.TextUnmarshaler)
	b := r.ReadBytes()
	if r.Error != nil || !r.chargeMemory(len(b)) {
		return
	}
	if _, isRat := unmarshaler.(*big.Rat); isRat && hasLargeExponent(string(b)) {
		r.ReportError("decode text", "exponent of a number is too large")
		return
	}
	err := unmarshaler.UnmarshalText(b)
	if err != nil {
		r.ReportError("textMarshalerCodec", err.Error())
	}
}

// maxRatExponent is the largest exponent of a text that decodes into a big.Rat, which holds all digits it stands for.
const maxRatExponent = 1000

// hasLargeExponent reports whether the number in text has an exponent beyond maxRatExponent.
func hasLargeExponent(text string) bool {
	marks := "eEpP"
	if digits := strings.TrimLeft(text, "+-"); strings.HasPrefix(digits, "0x") || strings.HasPrefix(digits, "0X") {
		marks = "pP"
	}
	i := strings.LastIndexAny(text, marks)
	if i < 0 {
		return false
	}
	exponent, err := strconv.Atoi(strings.ReplaceAll(text[i+1:], "_", ""))
	return errors.Is(err, strconv.ErrRange) || exponent > maxRatExponent || exponent < -maxRatExponent
}

func (c textMarshalerCodec) Encode(ptr unsafe.Pointer, w *Writer) {
	obj := valueAt(c.typ, ptr)
	if c.typ.IsNullable() && reflect2.IsNil(obj) {
		w.WriteBytes(nil)
		return
	}
	marshaler := obj.(encoding.TextMarshaler)
	b, err := marshaler.MarshalText()
	if err != nil {
		w.Error = err
		return
	}
	w.WriteBytes(b)
}

type textAppenderCodec struct {
	typ reflect2.Type
}

func (c textAppenderCodec) Encode(ptr unsafe.Pointer, w *Writer) {
	obj := valueAt(c.typ, ptr)
	if c.typ.IsNullable() && reflect2.IsNil(obj) {
		w.WriteBytes(nil)
		return
	}
	// AppendText must derive its result from the passed-in buffer, not alias internal state, or w.scratch reuse will corrupt later calls.
	appender := obj.(encoding.TextAppender)
	b, err := appender.AppendText(w.scratch[:0])
	if err != nil {
		w.Error = err
		return
	}
	w.scratch = b
	w.WriteBytes(b)
}
