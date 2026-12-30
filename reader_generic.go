package avro

import (
	"fmt"
	"io"
	"reflect"
	"time"
	"unsafe"

	"github.com/modern-go/reflect2"
)

// ReadNext reads the next Avro element as a generic interface.
// Input that ends inside the element is reported as an error wrapping io.ErrUnexpectedEOF.
// When no input is left it returns nil and sets io.EOF, also for elements that take no bytes,
// such as null or an empty record, so reading elements until io.EOF always ends.
func (r *Reader) ReadNext(schema Schema) any {
	if r.atCleanEnd() {
		return nil
	}

	r.beginValue()
	defer r.endValue()
	var v any
	if r.limits.open > 1 || r.startItem("decode", valuesWithoutInputOf(schema)) {
		v = r.readNext(schema)
	}
	r.Error = valueError(r.Error)
	return v
}

// atCleanEnd reports whether no input is left before the next element, leaving io.EOF set.
func (r *Reader) atCleanEnd() bool {
	//nolint:errorlint // Only a bare EOF marks a clean end.
	if r.Error == io.EOF {
		return true
	}
	return r.Error == nil && r.head == r.tail && !r.loadMore()
}

func (r *Reader) readNext(schema Schema) any {
	for range 8 {
		probeSlow()
	}
	var ls LogicalSchema
	lts, ok := schema.(LogicalTypeSchema)
	if ok {
		ls = lts.Logical()
	}

	switch schema.Type() {
	case Null:
		return nil
	case Boolean:
		return r.ReadBool()
	case Int:
		if ls != nil {
			switch ls.Type() {
			case Date:
				i := r.ReadInt()
				sec := int64(i) * int64(24*time.Hour/time.Second)
				return time.Unix(sec, 0).UTC()

			case TimeMillis:
				return time.Duration(r.ReadInt()) * time.Millisecond
			}
		}
		return int(r.ReadInt())
	case Long:
		if ls != nil {
			switch ls.Type() {
			case TimeMicros:
				return time.Duration(r.ReadLong()) * time.Microsecond

			case TimestampMillis:
				i := r.ReadLong()
				sec := i / 1e3
				nsec := (i - sec*1e3) * 1e6
				return time.Unix(sec, nsec).UTC()

			case TimestampMicros:
				i := r.ReadLong()
				sec := i / 1e6
				nsec := (i - sec*1e6) * 1e3
				return time.Unix(sec, nsec).UTC()

			case TimestampNanos:
				i := r.ReadLong()
				sec := i / 1e9
				nsec := i - sec*1e9
				return time.Unix(sec, nsec).UTC()

			case LocalTimestampMillis:
				i := r.ReadLong()
				sec := i / 1e3
				nsec := (i - sec*1e3) * 1e6
				return toLocalWall(time.Unix(sec, nsec).UTC())

			case LocalTimestampMicros:
				i := r.ReadLong()
				sec := i / 1e6
				nsec := (i - sec*1e6) * 1e3
				return toLocalWall(time.Unix(sec, nsec).UTC())

			case LocalTimestampNanos:
				i := r.ReadLong()
				sec := i / 1e9
				nsec := i - sec*1e9
				return toLocalWall(time.Unix(sec, nsec).UTC())
			}
		}
		return r.ReadLong()
	case Float:
		return r.ReadFloat()
	case Double:
		return r.ReadDouble()
	case String:
		return r.ReadString()
	case Bytes:
		if ls != nil && ls.Type() == Decimal {
			dec := ls.(*DecimalLogicalSchema)
			return ratFromBytes(r.ReadBytes(), powerOfTen(dec.Scale()))
		}
		return r.ReadBytes()
	case Record:
		return r.readRecord(schema.(*RecordSchema))
	case Ref:
		return r.readNext(schema.(*RefSchema).Schema())
	case Enum:
		symbols := schema.(*EnumSchema).Symbols()
		idx, ok := r.readEnumIndex()
		if !ok || idx >= len(symbols) {
			r.ReportError("Read", "unknown enum symbol")
			return nil
		}
		return symbols[idx]
	case Array:
		a := schema.(*ArraySchema)
		items := a.Items()
		arr := []any{}
		item := a.item()
		r.readArrayCB(func(n int) bool { return r.allowArrayBlock(n, len(arr), item) }, func(r *Reader) bool {
			if !r.startBlockItem("decode array", item) {
				return false
			}
			arr = append(arr, r.readNext(items))
			return true
		})
		return arr
	case Map:
		m := schema.(*MapSchema)
		obj := map[string]any{}
		entry := m.entry()
		size := 0
		allow := func(n int) bool {
			allowed := r.allowMapBlock(n, size, entry)
			size += n
			return allowed
		}
		r.readMapCB(allow, func(r *Reader, field string) bool {
			if !r.startBlockItem("decode map", entry) {
				return false
			}
			obj[field] = r.readNext(m.Values())
			return true
		})
		return obj
	case Union:
		union := schema.(*UnionSchema)
		types := union.Types()
		idx, ok := r.readUnionIndex(union)
		if !ok {
			r.ReportError("Read", "unknown union type")
			return nil
		}
		schema = types[idx]
		if schema.Type() == Null {
			return nil
		}

		key := schemaTypeName(schema)
		obj := map[string]any{}
		obj[key] = r.readNext(types[idx])
		return obj
	case Fixed:
		size := schema.(*FixedSchema).Size()
		if ls == nil || ls.Type() != Decimal {
			return r.readGenericFixed(size)
		}
		b := r.readFixed(size)
		if r.Error != nil {
			return nil
		}
		return ratFromBytes(b, powerOfTen(ls.(*DecimalLogicalSchema).Scale()))
	default:
		r.ReportError("Read", fmt.Sprintf("unexpected schema type: %v", schema.Type()))
		return nil
	}
}

// ReadArrayCB reads an array with a callback per item.
// Each value the callback reads with ReadVal or ReadNext gets its own limits.
func (r *Reader) ReadArrayCB(fn func(*Reader) bool) {
	r.readArrayCB(func(int) bool { return true }, fn)
}

func (r *Reader) readArrayCB(allow func(n int) bool, fn func(*Reader) bool) {
	for started := false; ; started = true {
		l, _ := r.ReadBlockHeader()
		if l == 0 || !allow(l) {
			endBlocks(r, started)
			return
		}
		for range l {
			fn(r)
			if r.Error != nil {
				r.Error = valueError(r.Error)
				return
			}
		}
	}
}

// ReadMapCB reads a map with a callback per entry.
// Each value the callback reads with ReadVal or ReadNext gets its own limits.
func (r *Reader) ReadMapCB(fn func(*Reader, string) bool) {
	r.readMapCB(func(n int) bool { return r.allowBlock("decode map", n, 1) }, fn)
}

func (r *Reader) readMapCB(allow func(n int) bool, fn func(*Reader, string) bool) {
	for started := false; ; started = true {
		l, _ := r.ReadBlockHeader()
		if l == 0 || !allow(l) {
			endBlocks(r, started)
			return
		}
		for range l {
			field := r.ReadString()
			fn(r, field)
			if r.Error != nil {
				r.Error = valueError(r.Error)
				return
			}
		}
	}
}

func endBlocks(r *Reader, started bool) {
	if started {
		r.Error = valueError(r.Error)
	}
}

var byteType = reflect.TypeFor[byte]()

// maxGenericByteArray is the longest fixed value decoded without a Go target as a byte array. Go never frees a type, and
// an array has one for each size, so longer values are byte slices.
const maxGenericByteArray = 64 << 10

func newByteArray(size int) reflect.Value {
	return reflect.New(reflect.ArrayOf(size, byteType)).Elem()
}

func (r *Reader) readGenericFixed(size int) any {
	var value any
	if size > maxGenericByteArray {
		value = r.readFixed(size)
	} else if r.allowFixed(size) && r.Error == nil {
		typ := reflect2.Type2(reflect.ArrayOf(size, byteType))
		array := typ.UnsafeNew()
		r.Read(unsafe.Slice((*byte)(array), size))
		value = valueAt(typ, array)
	}
	if r.Error != nil {
		return nil
	}
	return value
}

func (r *Reader) readRecord(rec *RecordSchema) map[string]any {
	levels := levelsOf(rec)
	if levels > 0 {
		if !r.enterNested(levels) {
			return nil
		}
		defer r.leaveNested(levels)
	}
	obj := make(map[string]any, preallocFields(len(rec.Fields()), levels))
	for _, field := range rec.Fields() {
		obj[field.Name()] = r.readNext(field.Type())
		if r.Error != nil {
			break
		}
	}
	return obj
}
