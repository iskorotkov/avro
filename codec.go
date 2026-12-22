package avro

import (
	"fmt"
	"math/big"
	"reflect"
	"sync"
	"time"
	"unsafe"

	"github.com/modern-go/reflect2"
)

var (
	timeType         = reflect.TypeFor[time.Time]()
	timeDurationType = reflect.TypeFor[time.Duration]()
	ratType          = reflect.TypeFor[big.Rat]()
	durType          = reflect.TypeFor[LogicalDuration]()
)

type null struct{}

// ValDecoder represents an internal value decoder.
//
// You should never use ValDecoder directly.
type ValDecoder interface {
	Decode(ptr unsafe.Pointer, r *Reader)
}

// ValEncoder represents an internal value encoder.
//
// You should never use ValEncoder directly.
type ValEncoder interface {
	Encode(ptr unsafe.Pointer, w *Writer)
}

// ReadVal parses Avro value and stores the result in the value pointed to by obj.
func (r *Reader) ReadVal(schema Schema, obj any) {
	decoder := r.cachedDecoder(schema, reflect2.RTypeOf(obj))
	if decoder == nil {
		typ := reflect2.TypeOf(obj)
		if typ.Kind() != reflect.Pointer {
			r.ReportError("ReadVal", "can only unmarshal into pointer")
			return
		}
		decoder = r.decoderOf(schema, typ)
	}

	ptr := reflect2.PtrOf(obj)
	if ptr == nil {
		r.ReportError("ReadVal", "can not read into nil pointer")
		return
	}

	decoder.Decode(ptr, r)
}

func (r *Reader) cachedDecoder(schema Schema, rtype uintptr) ValDecoder {
	if r.ownDecoders == nil {
		return r.cfg.getDecoderFromCache(schema.CacheFingerprint(), rtype)
	}
	if dec, ok := r.ownDecoders[contextKey{schema: schema, rtype: rtype}]; ok {
		return dec
	}
	return nil
}

func (r *Reader) decoderOf(schema Schema, typ reflect2.Type) ValDecoder {
	if r.ownDecoders == nil {
		return r.cfg.DecoderOf(schema, typ)
	}
	dec := newValueDecoder(r.cfg, schema, typ)
	r.ownDecoders[contextKey{schema: schema, rtype: typ.RType()}] = dec
	return dec
}

// WriteVal writes the Avro encoding of obj.
func (w *Writer) WriteVal(schema Schema, val any) {
	encoder := w.cfg.getEncoderFromCache(schema.CacheFingerprint(), reflect2.RTypeOf(val))
	if encoder == nil {
		typ := reflect2.TypeOf(val)
		encoder = w.cfg.EncoderOf(schema, typ)
	}
	encoder.Encode(reflect2.PtrOf(val), w)
}

func (c *frozenConfig) DecoderOf(schema Schema, typ reflect2.Type) ValDecoder {
	rtype := typ.RType()
	decoder := c.getDecoderFromCache(schema.CacheFingerprint(), rtype)
	if decoder != nil {
		return decoder
	}

	decoder = newValueDecoder(c, schema, typ)
	c.addDecoderToCache(schema.CacheFingerprint(), rtype, decoder)
	return decoder
}

func newValueDecoder(cfg *frozenConfig, schema Schema, typ reflect2.Type) ValDecoder {
	ptrType := typ.(*reflect2.UnsafePtrType)
	return &valueDecoder{values: valuesWithoutInputOf(schema), decoder: decoderOfType(newDecoderContext(cfg), schema, ptrType.Elem())}
}

// valueDecoder decodes one whole value, which owns its nesting depth, element budgets and deep error,
// so every top-level decode starts from fresh limits without each caller having to remember it.
type valueDecoder struct {
	// values is how many values a value builds that take no bytes, charged when it opens a value. A value decoded
	// inside another, as dynamic decoding does, was already charged with the value that holds it.
	values  int
	decoder ValDecoder
}

func (d *valueDecoder) Decode(ptr unsafe.Pointer, r *Reader) {
	r.beginValue()
	defer r.endValue()
	if r.limits.open == 1 && !r.startItem("decode", d.values) {
		return
	}
	d.decoder.Decode(ptr, r)
}

// chargeOnStart returns dec charging the values that take no bytes each item of the given shape builds, and its memory,
// as the item starts, or dec itself when there is nothing to charge.
func chargeOnStart(op string, item itemShape, dec ValDecoder) ValDecoder {
	if item.valuesWithoutInput == 0 && item.memory < bytesPerMemoryValue {
		return dec
	}
	plain := item.minWireSize > 0 && item.memory == 0
	return &startItemDecoder{op: op, item: item, plain: plain, decoder: dec}
}

// startItemDecoder charges the values that take no bytes an item builds before decoding it.
type startItemDecoder struct {
	op   string
	item itemShape
	// plain items count nothing but their values, which most often is far from the limit.
	plain   bool
	decoder ValDecoder
}

func (d *startItemDecoder) Decode(ptr unsafe.Pointer, r *Reader) {
	if d.plain && !r.limits.helper && d.item.valuesWithoutInput <= r.cfg.getMaxValuesWithoutInput()-r.limits.withoutInput {
		r.limits.withoutInput += d.item.valuesWithoutInput
		d.decoder.Decode(ptr, r)
		return
	}
	if r.startBlockItem(d.op, d.item) {
		d.decoder.Decode(ptr, r)
	}
}

type deferDecoder struct {
	decoder ValDecoder
}

func (d *deferDecoder) Decode(ptr unsafe.Pointer, r *Reader) {
	d.decoder.Decode(ptr, r)
}

type deferEncoder struct {
	encoder ValEncoder
}

func (d *deferEncoder) Encode(ptr unsafe.Pointer, w *Writer) {
	d.encoder.Encode(ptr, w)
}

// encoderLevels returns how many nesting levels the encoder of rec for typ counts: those of rec when it can contain
// itself, the only way data nests without limit, and typ holds the record itself, as a struct or a map of strings to
// any value does. A pointer passes the record on to the encoder of the type that holds it.
func encoderLevels(rec *RecordSchema, typ reflect2.Type) int {
	switch typ.Kind() {
	case reflect.Struct:
		return levelsOf(rec)
	case reflect.Map:
		mapType := typ.(reflect2.MapType)
		if mapType.Key().Kind() == reflect.String && mapType.Elem().Kind() == reflect.Interface {
			return levelsOf(rec)
		}
	}
	return 0
}

// nestedEncoder bounds the nesting depth of the value encoded by encoder, which also stops cyclic values.
// It stands in for the encoder of a recursive record while that is built, as deferEncoder does for other records,
// so each level costs one call.
type nestedEncoder struct {
	levels  int
	encoder ValEncoder
}

func (e *nestedEncoder) Encode(ptr unsafe.Pointer, w *Writer) {
	if !w.enterNested(e.levels) {
		return
	}
	defer w.leaveNested(e.levels)
	e.encoder.Encode(ptr, w)
}

// contextKey identifies a record codec within one build. Records are told apart by identity: references lead back to
// the record itself, and a fingerprint would print the whole schema below each nested record again.
type contextKey struct {
	schema Schema
	rtype  uintptr
}

type decoderContext struct {
	cfg      *frozenConfig
	decoders map[contextKey]ValDecoder
	// skips holds the decoders of skipped records, shared by all fields that skip them.
	skips map[Schema]ValDecoder
	// structs holds the descriptions of Go structs, since many records of a schema may decode into one.
	structs map[uintptr]*structDescriptor
	// defaults builds the encoders of field defaults.
	defaults *encoderContext
	// late guards the maps once decoding has started, when unions still add the decoders of branches they reach.
	late sync.Mutex
}

func newDecoderContext(cfg *frozenConfig) *decoderContext {
	return &decoderContext{
		cfg:      cfg,
		decoders: make(map[contextKey]ValDecoder),
		skips:    make(map[Schema]ValDecoder),
		structs:  make(map[uintptr]*structDescriptor),
		defaults: newEncoderContext(cfg, &dynamicEncoders{}),
	}
}

type encoderContext struct {
	cfg      *frozenConfig
	encoders map[contextKey]ValEncoder
	// dynamic is shared by all encoders of one build that learn the type of a value as they encode it.
	dynamic *dynamicEncoders
}

func newEncoderContext(cfg *frozenConfig, dynamic *dynamicEncoders) *encoderContext {
	return &encoderContext{
		cfg:      cfg,
		encoders: make(map[contextKey]ValEncoder),
		dynamic:  dynamic,
	}
}

//nolint:dupl
func decoderOfType(d *decoderContext, schema Schema, typ reflect2.Type) ValDecoder {
	if dec := createDecoderOfMarshaler(schema, typ); dec != nil {
		return dec
	}

	// Handle eface (empty interface) case when it isn't a union
	if typ.Kind() == reflect.Interface && schema.Type() != Union {
		if _, ok := typ.(*reflect2.UnsafeIFaceType); !ok {
			return newEfaceDecoder(d, schema)
		}
	}

	switch schema.Type() {
	case Null:
		return &nullCodec{}
	case String, Bytes, Int, Long, Float, Double, Boolean:
		return createDecoderOfNative(schema.(*PrimitiveSchema), typ)
	case Record:
		if dec, f := d.decoders[contextKey{schema: schema, rtype: typ.RType()}]; f {
			return dec
		}
		return createDecoderOfRecord(d, schema.(*RecordSchema), typ)
	case Ref:
		key := contextKey{schema: schema.(*RefSchema).Schema(), rtype: typ.RType()}
		if dec, f := d.decoders[key]; f {
			return dec
		}
		return decoderOfType(d, schema.(*RefSchema).Schema(), typ)
	case Enum:
		return createDecoderOfEnum(schema.(*EnumSchema), typ)
	case Array:
		return createDecoderOfArray(d, schema.(*ArraySchema), typ)
	case Map:
		return createDecoderOfMap(d, schema.(*MapSchema), typ)
	case Union:
		return createDecoderOfUnion(d, schema.(*UnionSchema), typ)
	case Fixed:
		return createDecoderOfFixed(schema.(*FixedSchema), typ)
	default:
		// It is impossible to get here with a valid schema
		return &errorDecoder{err: fmt.Errorf("avro: schema type %s is unsupported", schema.Type())}
	}
}

func (c *frozenConfig) EncoderOf(schema Schema, typ reflect2.Type) ValEncoder {
	if typ == nil {
		typ = nullType
	}

	rtype := typ.RType()
	encoder := c.getEncoderFromCache(schema.CacheFingerprint(), rtype)
	if encoder != nil {
		return encoder
	}

	encoder = encoderOfValue(newEncoderContext(c, &dynamicEncoders{}), schema, typ)
	c.addEncoderToCache(schema.CacheFingerprint(), rtype, encoder)
	return encoder
}

var nullType = reflect2.TypeOf((*null)(nil))

// encoderOfValue returns the encoder of values of typ held in an interface.
func encoderOfValue(e *encoderContext, schema Schema, typ reflect2.Type) ValEncoder {
	encoder := encoderOfType(e, schema, typ)
	if typ.LikePtr() {
		encoder = &onePtrEncoder{encoder}
	}
	return encoder
}

type onePtrEncoder struct {
	enc ValEncoder
}

func (e *onePtrEncoder) Encode(ptr unsafe.Pointer, w *Writer) {
	e.enc.Encode(noescape(unsafe.Pointer(&ptr)), w)
}

//nolint:dupl
func encoderOfType(e *encoderContext, schema Schema, typ reflect2.Type) ValEncoder {
	if enc := createEncoderOfMarshaler(schema, typ); enc != nil {
		return enc
	}

	if typ.Kind() == reflect.Interface {
		return &interfaceEncoder{schema: schema, typ: typ, dynamic: e.dynamic}
	}

	switch schema.Type() {
	case Null:
		return &nullCodec{}
	case String, Bytes, Int, Long, Float, Double, Boolean:
		return createEncoderOfNative(schema.(*PrimitiveSchema), typ)
	case Record:
		rec := schema.(*RecordSchema)
		key := contextKey{schema: schema, rtype: typ.RType()}
		if enc, f := e.encoders[key]; f {
			return enc
		}
		if levels := encoderLevels(rec, typ); levels > 0 {
			nested := &nestedEncoder{levels: levels}
			e.encoders[key] = nested
			nested.encoder = createEncoderOfRecord(e, rec, typ)
			return nested
		}
		defEnc := &deferEncoder{}
		e.encoders[key] = defEnc
		defEnc.encoder = createEncoderOfRecord(e, rec, typ)
		return defEnc.encoder
	case Ref:
		key := contextKey{schema: schema.(*RefSchema).Schema(), rtype: typ.RType()}
		if enc, f := e.encoders[key]; f {
			return enc
		}
		return encoderOfType(e, schema.(*RefSchema).Schema(), typ)
	case Enum:
		return createEncoderOfEnum(schema.(*EnumSchema), typ)
	case Array:
		return createEncoderOfArray(e, schema.(*ArraySchema), typ)
	case Map:
		return createEncoderOfMap(e, schema.(*MapSchema), typ)
	case Union:
		return createEncoderOfUnion(e, schema.(*UnionSchema), typ)
	case Fixed:
		return createEncoderOfFixed(schema.(*FixedSchema), typ)
	default:
		// It is impossible to get here with a valid schema
		return &errorEncoder{err: fmt.Errorf("avro: schema type %s is unsupported", schema.Type())}
	}
}

type errorDecoder struct {
	err error
}

func (d *errorDecoder) Decode(_ unsafe.Pointer, r *Reader) {
	if r.Error == nil {
		r.Error = d.err
	}
}

type errorEncoder struct {
	err error
}

func (e *errorEncoder) Encode(_ unsafe.Pointer, w *Writer) {
	if w.Error == nil {
		w.Error = e.err
	}
}
