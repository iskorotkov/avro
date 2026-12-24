package avro

import (
	"fmt"
	"io"
	"reflect"
	"sync"
	"sync/atomic"
	"time"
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

// atCleanEnd reports whether no input is left before the next element, leaving io.EOF set, as Decoder.Decode does.
// Elements that take no bytes are no exception, so reading them in a loop still ends.
// A bare io.EOF from an earlier call means the input already ended cleanly.
func (r *Reader) atCleanEnd() bool {
	//nolint:errorlint // Only a bare EOF marks a clean end.
	if r.Error == io.EOF {
		return true
	}
	return r.Error == nil && r.head == r.tail && !r.loadMore()
}

func (r *Reader) readNext(schema Schema) any {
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
			return ratFromBytes(r.ReadBytes(), dec.Scale())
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
		value := m.value()
		size := 0
		allow := func(n int) bool {
			allowed := r.allowMapBlock(n, size, value)
			size += n
			return allowed
		}
		r.readMapCB(allow, func(r *Reader, field string) bool {
			if !r.startBlockItem("decode map", value) {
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
		obj := r.readFixed(size)
		if r.Error != nil {
			return nil
		}
		if ls != nil && ls.Type() == Decimal {
			dec := ls.(*DecimalLogicalSchema)
			return ratFromBytes(obj, dec.Scale())
		}
		array, err := byteSliceToArray(obj, size)
		if err != nil {
			r.reportErr("read fixed", err)
			return nil
		}
		return array
	default:
		r.ReportError("Read", fmt.Sprintf("unexpected schema type: %v", schema.Type()))
		return nil
	}
}

// ReadArrayCB reads an array with a callback per item.
// Each value the callback reads with ReadVal or ReadNext gets its own limits.
func (r *Reader) ReadArrayCB(fn func(*Reader) bool) {
	// Callbacks stream items without allocating, so only ReadNext charges the element budget.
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
				// The block promised more items, so the end of input here cuts the array short.
				r.Error = valueError(r.Error)
				return
			}
		}
	}
}

// ReadMapCB reads a map with a callback per entry.
// Each value the callback reads with ReadVal or ReadNext gets its own limits.
func (r *Reader) ReadMapCB(fn func(*Reader, string) bool) {
	// Every entry carries a key of at least one byte; the element budget is left to ReadNext.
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
				// The block promised more entries, so the end of input here cuts the map short.
				r.Error = valueError(r.Error)
				return
			}
		}
	}
}

// endBlocks reports input that ends where a block header is due after a block was read
// as cutting the value short, since a complete array or map ends with an empty block.
func endBlocks(r *Reader, started bool) {
	if started {
		r.Error = valueError(r.Error)
	}
}

var byteType = reflect.TypeFor[byte]()

const (
	// smallByteArray is the longest byte array whose type is made without counting it.
	smallByteArray = 1024

	// maxByteArrayTypes is how many types of longer byte arrays the process makes. Go never frees a type, so the fixed
	// sizes that container files bring with their schemas must not add up without end.
	maxByteArrayTypes = 4096
)

var (
	byteArrayTypes     sync.Map // map[int]reflect.Type
	byteArrayTypeCount atomic.Int64
)

// byteArrayType returns the type of a byte array of the given size.
func byteArrayType(size int) (reflect.Type, error) {
	if size <= smallByteArray {
		return reflect.ArrayOf(size, byteType), nil
	}
	if typ, ok := byteArrayTypes.Load(size); ok {
		return typ.(reflect.Type), nil
	}
	if byteArrayTypeCount.Add(1) > maxByteArrayTypes {
		byteArrayTypeCount.Add(-1)
		return nil, fmt.Errorf("avro: more than %d different sizes of fixed", maxByteArrayTypes)
	}
	typ := reflect.ArrayOf(size, byteType)
	if _, known := byteArrayTypes.LoadOrStore(size, typ); known {
		byteArrayTypeCount.Add(-1)
	}
	return typ, nil
}

func byteSliceToArray(b []byte, size int) (any, error) {
	typ, err := byteArrayType(size)
	if err != nil {
		return nil, err
	}
	array := reflect.New(typ).Elem()
	reflect.Copy(array, reflect.ValueOf(b))
	return array.Interface(), nil
}

// readRecord reads rec, counting it toward `Config.MaxDepth` when it can contain itself, as typed decoding does.
func (r *Reader) readRecord(rec *RecordSchema) map[string]any {
	if levels := levelsOf(rec); levels > 0 {
		if !r.enterNested(levels) {
			return nil
		}
		defer r.leaveNested(levels)
	}
	obj := make(map[string]any, preallocFields(len(rec.Fields()), levelsOf(rec)))
	for _, field := range rec.Fields() {
		obj[field.Name()] = r.readNext(field.Type())
		if r.Error != nil {
			break
		}
	}
	return obj
}
