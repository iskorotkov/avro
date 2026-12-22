package avro

import (
	"errors"
	"math/big"
	"reflect"
	"time"
	"unsafe"

	"github.com/modern-go/reflect2"
)

func genericDecode(typ reflect2.Type, dec ValDecoder, r *Reader) any {
	// A byte array holds a fixed value, checked against the input before the array is made so a short input cannot
	// make it allocate. A stream of unknown length is read in steps first.
	if typ.Kind() == reflect.Array {
		size := typ.Type1().Len()
		switch rem := r.remainingInput(); {
		case rem < 0:
			b := r.readFixed(size)
			if r.Error != nil {
				return nil
			}
			array := typ.UnsafeNew()
			copy(unsafe.Slice((*byte)(array), size), b)
			return typ.UnsafeIndirect(array)
		case size > rem:
			r.reportTruncated("read fixed", "fixed size exceeds remaining input")
			return nil
		}
	}
	ptr := typ.UnsafeNew()
	dec.Decode(ptr, r)
	if r.Error != nil {
		return nil
	}

	obj := typ.UnsafeIndirect(ptr)
	if reflect2.IsNil(obj) {
		return nil
	}
	return obj
}

func genericReceiver(schema Schema) (reflect2.Type, error) {
	if schema.Type() == Ref {
		schema = schema.(*RefSchema).Schema()
	}

	var ls LogicalSchema
	lts, ok := schema.(LogicalTypeSchema)
	if ok {
		ls = lts.Logical()
	}

	schemaName := string(schema.Type())
	if ls != nil {
		schemaName += "." + string(ls.Type())
	}

	switch schema.Type() {
	case Null:
		return reflect2.TypeOf((*null)(nil)), nil
	case Boolean:
		var v bool
		return reflect2.TypeOf(v), nil
	case Int:
		if ls != nil {
			switch ls.Type() {
			case Date:
				var v time.Time
				return reflect2.TypeOf(v), nil

			case TimeMillis:
				var v time.Duration
				return reflect2.TypeOf(v), nil
			}
		}
		var v int
		return reflect2.TypeOf(v), nil
	case Long:
		if ls != nil {
			switch ls.Type() {
			case TimeMicros:
				var v time.Duration
				return reflect2.TypeOf(v), nil
			case TimestampMillis, TimestampMicros, TimestampNanos,
				LocalTimestampMillis, LocalTimestampMicros, LocalTimestampNanos:
				var v time.Time
				return reflect2.TypeOf(v), nil
			}
		}
		var v int64
		return reflect2.TypeOf(v), nil
	case Float:
		var v float32
		return reflect2.TypeOf(v), nil
	case Double:
		var v float64
		return reflect2.TypeOf(v), nil
	case String:
		var v string
		return reflect2.TypeOf(v), nil
	case Bytes:
		if ls != nil && ls.Type() == Decimal {
			var v *big.Rat
			return reflect2.TypeOf(v), nil
		}
		var v []byte
		return reflect2.TypeOf(v), nil
	case Record:
		var v map[string]any
		return reflect2.TypeOf(v), nil
	case Enum:
		var v string
		return reflect2.TypeOf(v), nil
	case Array:
		v := make([]any, 0)
		return reflect2.TypeOf(v), nil
	case Map:
		var v map[string]any
		return reflect2.TypeOf(v), nil
	case Union:
		var v map[string]any
		return reflect2.TypeOf(v), nil
	case Fixed:
		fixed := schema.(*FixedSchema)
		ls := fixed.Logical()
		if ls != nil {
			switch ls.Type() {
			case Duration:
				var v LogicalDuration
				return reflect2.TypeOf(v), nil
			case Decimal:
				var v *big.Rat
				return reflect2.TypeOf(v), nil
			}
		}
		typ, err := byteArrayType(fixed.Size())
		if err != nil {
			return nil, err
		}
		return reflect2.Type2(typ), nil
	default:
		// This should not be possible.
		return nil, errors.New("dynamic receiver not found for schema " + schemaName)
	}
}
