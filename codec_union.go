package avro

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"unsafe"

	"github.com/modern-go/reflect2"
)

// UnionConverter to handle Avro Union's in a type-safe way.
type UnionConverter interface {
	// FromAny payload decode into any of the mentioned types in the Union.
	FromAny(payload any) error
	// ToAny from the Union struct
	ToAny() (any, error)
}

// isMapOfAny reports whether typ is a map of strings to values of any type.
func isMapOfAny(typ reflect2.Type) bool {
	mapType := typ.(reflect2.MapType)
	_, isAny := mapType.Elem().(*reflect2.UnsafeEFaceType)
	return isAny && mapType.Key().Kind() == reflect.String
}

func createDecoderOfUnion(d *decoderContext, schema *UnionSchema, typ reflect2.Type) ValDecoder {
	switch typ.Kind() {
	case reflect.Map:
		if !isMapOfAny(typ) {
			break
		}
		return decoderOfMapUnion(d, schema, typ)
	case reflect.Slice:
		if !schema.Nullable() {
			break
		}
		return decoderOfNullableUnion(d, schema, typ)
	case reflect.Pointer:
		if typ.Implements(reflect2.Type2(reflect.TypeFor[UnionConverter]())) {
			return decoderOfUnionConverterCodec(d, schema, typ)
		}

		if !schema.Nullable() {
			break
		}
		return decoderOfNullableUnion(d, schema, typ)
	case reflect.Interface:
		if _, ok := typ.(*reflect2.UnsafeIFaceType); !ok {
			dec, err := decoderOfResolvedUnion(d, schema, typ)
			if err != nil {
				return &errorDecoder{err: fmt.Errorf("avro: problem resolving decoder for Avro %s: %w", schema.Type(), err)}
			}
			return dec
		}
	case reflect.Struct:
		ptrType := reflect2.PtrTo(typ)
		if !ptrType.Implements(reflect2.Type2(reflect.TypeFor[UnionConverter]())) {
			break
		}
		return &unionConverterValueDecoder{typ: typ, decoder: decoderOfUnionConverterCodec(d, schema, ptrType)}
	}

	return &errorDecoder{err: fmt.Errorf("avro: %s is unsupported for Avro %s", typ.String(), schema.Type())}
}

// unionConverterValueDecoder decodes into a UnionConverter held by value, through a pointer to a new one.
type unionConverterValueDecoder struct {
	typ     reflect2.Type
	decoder ValDecoder
}

func (d *unionConverterValueDecoder) Decode(ptr unsafe.Pointer, r *Reader) {
	var value unsafe.Pointer
	d.decoder.Decode(unsafe.Pointer(&value), r)
	if r.Error != nil {
		return
	}
	if value == nil {
		value = d.typ.UnsafeNew()
	}
	d.typ.UnsafeSet(ptr, value)
}

func createEncoderOfUnion(e *encoderContext, schema *UnionSchema, typ reflect2.Type) ValEncoder {
	switch typ.Kind() {
	case reflect.Map:
		if !isMapOfAny(typ) {
			break
		}
		return encoderOfMapUnion(e, schema, typ)
	case reflect.Slice:
		if !schema.Nullable() {
			break
		}
		return encoderOfNullableUnion(e, schema, typ)
	case reflect.Pointer:
		if typ.Implements(reflect2.Type2(reflect.TypeFor[UnionConverter]())) {
			return encoderOfUnionConverterCodec(e, schema, typ)
		}

		if !schema.Nullable() {
			break
		}
		return encoderOfNullableUnion(e, schema, typ)
	}

	return encoderOfResolverUnion(e, schema, typ)
}

func decoderOfMapUnion(d *decoderContext, union *UnionSchema, typ reflect2.Type) ValDecoder {
	mapType := typ.(*reflect2.UnsafeMapType)

	typeDecs := make([]ValDecoder, len(union.Types()))
	for i, s := range union.Types() {
		if s.Type() == Null {
			continue
		}
		typeDecs[i] = newEfaceDecoder(d, s)
	}

	return &mapUnionDecoder{
		cfg:      d.cfg,
		schema:   union,
		mapType:  mapType,
		elemType: mapType.Elem(),
		typeDecs: typeDecs,
	}
}

type mapUnionDecoder struct {
	cfg      *frozenConfig
	schema   *UnionSchema
	mapType  *reflect2.UnsafeMapType
	elemType reflect2.Type
	typeDecs []ValDecoder
}

func (d *mapUnionDecoder) Decode(ptr unsafe.Pointer, r *Reader) {
	idx, resSchema := getUnionSchema(d.schema, r)
	if resSchema == nil {
		return
	}

	if resSchema.Type() == Null {
		*(*unsafe.Pointer)(ptr) = nil
		return
	}

	if d.mapType.UnsafeIsNil(ptr) {
		d.mapType.UnsafeSet(ptr, d.mapType.UnsafeMakeMap(1))
	} else {
		clear(*(*map[string]any)(ptr))
	}

	key := schemaTypeName(resSchema)
	keyPtr := reflect2.PtrOf(key)

	elemPtr := d.elemType.UnsafeNew()
	d.typeDecs[idx].Decode(elemPtr, r)

	d.mapType.UnsafeSetIndex(ptr, keyPtr, elemPtr)
}

func encoderOfMapUnion(e *encoderContext, union *UnionSchema, _ reflect2.Type) ValEncoder {
	return &mapUnionEncoder{
		cfg:    e.cfg,
		schema: union,
	}
}

type mapUnionEncoder struct {
	cfg    *frozenConfig
	schema *UnionSchema
}

func (e *mapUnionEncoder) Encode(ptr unsafe.Pointer, w *Writer) {
	m := *(*map[string]any)(ptr)

	if len(m) > 1 {
		w.Error = errors.New("avro: cannot encode union map with multiple entries")
		return
	}

	name := "null"
	val := any(nil)
	for k, v := range m {
		name = k
		val = v
		break
	}

	schema, pos := e.schema.Types().Get(name)
	if schema == nil {
		w.Error = fmt.Errorf("avro: unknown union type %s", name)
		return
	}

	w.WriteInt(int32(pos))

	if schema.Type() == Null && val == nil {
		return
	}

	// encode a nil slice as an empty array
	if schema.Type() == Array && val == nil {
		// element data type doesn't matter since it skips iterating the slice
		val = []struct{}{}
	}

	val, err := w.cfg.typeConverters.EncodeTypeConvert(val, e.schema)
	if err != nil && !errors.Is(err, errNoTypeConverter) {
		w.Error = err
		return
	}

	if val == nil {
		w.Error = fmt.Errorf("avro: cannot encode nil as union type %s", name)
		return
	}

	elemType := reflect2.TypeOf(val)
	elemPtr := reflect2.PtrOf(val)

	encoder := encoderOfType(newEncoderContext(e.cfg), schema, elemType)
	if elemType.LikePtr() {
		encoder = &onePtrEncoder{encoder}
	}
	encoder.Encode(elemPtr, w)
}

func decoderOfNullableUnion(d *decoderContext, schema Schema, typ reflect2.Type) ValDecoder {
	union := schema.(*UnionSchema)
	_, typeIdx := union.Indices()

	var (
		baseTyp reflect2.Type
		isPtr   bool
	)
	switch v := typ.(type) {
	case *reflect2.UnsafePtrType:
		baseTyp = v.Elem()
		isPtr = true
	case *reflect2.UnsafeSliceType:
		baseTyp = v
	}
	decoder := decoderOfType(d, union.Types()[typeIdx], baseTyp)

	return &unionNullableDecoder{
		schema:  union,
		typ:     baseTyp,
		isPtr:   isPtr,
		decoder: decoder,
	}
}

type unionNullableDecoder struct {
	schema  *UnionSchema
	typ     reflect2.Type
	isPtr   bool
	decoder ValDecoder
}

func (d *unionNullableDecoder) Decode(ptr unsafe.Pointer, r *Reader) {
	_, schema := getUnionSchema(d.schema, r)
	if schema == nil {
		return
	}

	if schema.Type() == Null {
		d.clear(ptr)
		return
	}

	if r.cfg.typeConverters.HasAny() {
		defer func() {
			if r.Error != nil {
				return
			}
			value := ptr
			if d.isPtr {
				value = *(*unsafe.Pointer)(ptr)
			}
			obj, err := r.cfg.typeConverters.DecodeTypeConvert(valueAt(d.typ, value), d.schema)
			if errors.Is(err, errNoTypeConverter) {
				return
			}
			if err == nil {
				err = d.setConverted(ptr, obj)
			}
			if err != nil {
				d.clear(ptr)
				r.Error = err
			}
		}()
	}

	// Handle the non-ptr case separately.
	if !d.isPtr {
		if d.typ.UnsafeIsNil(ptr) {
			// Create a new instance.
			newPtr := d.typ.UnsafeNew()
			d.decoder.Decode(newPtr, r)
			d.typ.UnsafeSet(ptr, newPtr)
			return
		}

		// Reuse the existing instance.
		d.decoder.Decode(ptr, r)
		return
	}

	if *(*unsafe.Pointer)(ptr) == nil {
		// Create new instance.
		newPtr := r.newValue(d.typ)
		if newPtr == nil {
			return
		}
		d.decoder.Decode(newPtr, r)
		*(*unsafe.Pointer)(ptr) = newPtr
		return
	}

	// Reuse existing instance.
	d.decoder.Decode(*(*unsafe.Pointer)(ptr), r)
}

// setConverted stores obj, which a type converter returned, as the value or as what the pointer at ptr points to.
func (d *unionNullableDecoder) setConverted(ptr unsafe.Pointer, obj any) error {
	typ := d.typ.Type1()
	value := reflect.ValueOf(obj)
	if !value.IsValid() {
		d.clear(ptr)
		return nil
	}
	if d.isPtr && value.Type() == reflect.PointerTo(typ) {
		*(*unsafe.Pointer)(ptr) = value.UnsafePointer()
		return nil
	}

	converted, ok := convertWithoutLoss(value, typ)
	if !ok {
		return fmt.Errorf("avro: type converter returned %T for %s", obj, typ)
	}
	if d.isPtr {
		target := reflect.New(typ)
		target.Elem().Set(converted)
		*(*unsafe.Pointer)(ptr) = target.UnsafePointer()
		return nil
	}
	reflect.NewAt(typ, ptr).Elem().Set(converted)
	return nil
}

// convertWithoutLoss converts value to typ when that keeps what it holds.
func convertWithoutLoss(value reflect.Value, typ reflect.Type) (reflect.Value, bool) {
	from, to := value.Type(), typ
	switch {
	case from.AssignableTo(to):
		return value, true
	case !value.CanConvert(to):
		return reflect.Value{}, false
	}
	converted := value.Convert(to)
	switch {
	case from.Kind() == to.Kind(), from.Kind() == reflect.String && to.Kind() == reflect.Slice, from.Kind() == reflect.Slice && to.Kind() == reflect.String:
		return converted, true
	case value.CanInt() && converted.CanInt():
		return converted, value.Int() == converted.Int()
	case value.CanUint() && converted.CanUint():
		return converted, value.Uint() == converted.Uint()
	default:
		return reflect.Value{}, false
	}
}

// clear sets the pointer or slice at ptr to nil. All of a slice is cleared, since its length outlives its data otherwise.
func (d *unionNullableDecoder) clear(ptr unsafe.Pointer) {
	if d.isPtr {
		*(*unsafe.Pointer)(ptr) = nil
		return
	}
	*(*[]byte)(ptr) = nil
}

func encoderOfUnionConverterCodec(_ *encoderContext, schema Schema, typ reflect2.Type) ValEncoder {
	union := schema.(*UnionSchema)
	var nullIdx int32
	var nullable bool

	if i := slices.IndexFunc(union.Types(), func(s Schema) bool { return s.Type() == Null }); i >= 0 {
		nullIdx = int32(i)
		nullable = true
	}

	return &unionConverterToAnyCodec{
		schema:   union,
		typ:      typ,
		nullable: nullable,
		nullIdx:  nullIdx,
	}
}

type unionConverterToAnyCodec struct {
	schema   *UnionSchema
	typ      reflect2.Type
	nullable bool
	nullIdx  int32
}

func (e *unionConverterToAnyCodec) Encode(ptr unsafe.Pointer, w *Writer) {
	if *(*unsafe.Pointer)(ptr) == nil {
		if !e.nullable {
			w.Error = errors.New("avro: unionConverterToAnyCodec: encoding nil value for non nillable union")
			return
		}
		w.WriteInt(e.nullIdx)
		return
	}

	target := e.typ.UnsafeIndirect(ptr)
	marshaller := target.(UnionConverter)
	val, err := marshaller.ToAny()
	if err != nil {
		w.Error = fmt.Errorf("avro: unable to convert union: %w", err)
		return
	}

	typeOf := reflect2.TypeOf(val)
	typeOfUnsafePtr, ok := typeOf.(*reflect2.UnsafePtrType)
	if !ok {
		w.Error = fmt.Errorf("avro: expected ptr but received %q", typeOf.String())
		return
	}

	elemType := typeOfUnsafePtr.Elem()
	w.WriteVal(e.schema, elemType.Indirect(val))
}

func encoderOfNullableUnion(e *encoderContext, schema Schema, typ reflect2.Type) ValEncoder {
	union := schema.(*UnionSchema)
	nullIdx, typeIdx := union.Indices()

	var (
		baseTyp reflect2.Type
		isPtr   bool
	)
	switch v := typ.(type) {
	case *reflect2.UnsafePtrType:
		baseTyp = v.Elem()
		isPtr = true
	case *reflect2.UnsafeSliceType:
		baseTyp = v
	}
	encoder := encoderOfType(e, union.Types()[typeIdx], baseTyp)

	return &unionNullableEncoder{
		schema:  union,
		encoder: encoder,
		isPtr:   isPtr,
		nullIdx: int32(nullIdx),
		typeIdx: int32(typeIdx),
	}
}

type unionNullableEncoder struct {
	schema  *UnionSchema
	encoder ValEncoder
	isPtr   bool
	nullIdx int32
	typeIdx int32
}

func (e *unionNullableEncoder) Encode(ptr unsafe.Pointer, w *Writer) {
	if *(*unsafe.Pointer)(ptr) == nil {
		w.WriteInt(e.nullIdx)
		return
	}

	w.WriteInt(e.typeIdx)
	newPtr := ptr
	if e.isPtr {
		newPtr = *(*unsafe.Pointer)(ptr)
	}
	e.encoder.Encode(newPtr, w)
}

func decoderOfResolvedUnion(d *decoderContext, schema Schema, _ reflect2.Type) (ValDecoder, error) {
	union := schema.(*UnionSchema)

	types := make([]reflect2.Type, len(union.Types()))
	decoders := make([]ValDecoder, len(union.Types()))
	for i, schema := range union.Types() {
		name := unionResolutionName(schema)

		typ, err := d.cfg.resolver.Type(name)
		if err != nil {
			if d.cfg.config.UnionResolutionError {
				return nil, err
			}

			if d.cfg.config.PartialUnionTypeResolution {
				decoders[i] = nil
				types[i] = nil
				continue
			}

			decoders = []ValDecoder{}
			types = []reflect2.Type{}
			break
		}

		decoder := decoderOfType(d, schema, typ)
		decoders[i] = decoder
		types[i] = typ
	}

	return &unionResolvedDecoder{
		cfg:      d.cfg,
		schema:   union,
		types:    types,
		decoders: decoders,
		context:  d,
		generic:  make([]atomic.Pointer[genericBranch], len(union.Types())),
	}, nil
}

type unionResolvedDecoder struct {
	cfg      *frozenConfig
	schema   *UnionSchema
	types    []reflect2.Type
	decoders []ValDecoder
	context  *decoderContext
	// generic holds the decoders of branches without a registered type, built when data first selects them.
	generic []atomic.Pointer[genericBranch]
}

type genericBranch struct {
	typ     reflect2.Type
	decoder ValDecoder
}

func (d *unionResolvedDecoder) genericBranchOf(i int, schema Schema) (*genericBranch, error) {
	if branch := d.generic[i].Load(); branch != nil {
		return branch, nil
	}
	typ, err := genericReceiver(schema)
	if err != nil {
		return nil, err
	}

	d.context.late.Lock()
	defer d.context.late.Unlock()
	if branch := d.generic[i].Load(); branch != nil {
		return branch, nil
	}
	branch := &genericBranch{typ: typ, decoder: decoderOfType(d.context, schema, typ)}
	d.generic[i].Store(branch)
	return branch, nil
}

func (d *unionResolvedDecoder) Decode(ptr unsafe.Pointer, r *Reader) {
	i, schema := getUnionSchema(d.schema, r)
	if schema == nil {
		return
	}

	pObj := (*any)(ptr)

	if schema.Type() == Null {
		*pObj = nil
		return
	}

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

	if i >= len(d.decoders) || d.decoders[i] == nil {
		if d.cfg.config.UnionResolutionError {
			r.ReportError("decode union type", "unknown union type")
			return
		}

		// We cannot resolve this, set it to the map type
		name := schemaTypeName(schema)
		obj := map[string]any{}
		branch, err := d.genericBranchOf(i, schema)
		if err != nil {
			r.ReportError("Union", err.Error())
			return
		}
		obj[name] = genericDecode(branch.typ, branch.decoder, r)

		*pObj = obj
		return
	}

	typ := d.types[i]
	var newPtr unsafe.Pointer
	switch typ.Kind() {
	case reflect.Map:
		mapType := typ.(*reflect2.UnsafeMapType)
		newPtr = mapType.UnsafeMakeMap(0)

	case reflect.Slice:
		mapType := typ.(*reflect2.UnsafeSliceType)
		newPtr = mapType.UnsafeMakeSlice(0, 0)

	default:
		newPtr = r.newValue(typ)
		if newPtr == nil {
			return
		}
	}

	d.decoders[i].Decode(newPtr, r)

	*pObj = valueAt(typ, newPtr)
}

// valueAt returns the value of typ at ptr. Go keeps a struct or an array that amounts to one pointer in an interface as
// that pointer, also where reflect2 does not know it, as with fields of no size.
func valueAt(typ reflect2.Type, ptr unsafe.Pointer) any {
	if t := typ.Type1(); (t.Kind() == reflect.Struct || t.Kind() == reflect.Array) && t.Size() == unsafe.Sizeof(ptr) {
		return reflect.NewAt(t, ptr).Elem().Interface()
	}
	return typ.UnsafeIndirect(ptr)
}

func decoderOfUnionConverterCodec(d *decoderContext, schema *UnionSchema, typ reflect2.Type) ValDecoder {
	anyDecoder := createDecoderOfUnion(d, schema, reflect2.Type2(reflect.TypeFor[any]()))
	nullable := slices.ContainsFunc(schema.Types(), func(schema Schema) bool {
		return schema.Type() == Null
	})

	return &unionConverterFromAnyCodec{
		decoder:  anyDecoder,
		schema:   schema,
		nullable: nullable,
		typ:      typ,
	}
}

type unionConverterFromAnyCodec struct {
	decoder  ValDecoder
	schema   *UnionSchema
	nullable bool
	typ      reflect2.Type
}

func (d *unionConverterFromAnyCodec) Decode(ptr unsafe.Pointer, r *Reader) {
	obj := new(any)
	newPtr := reflect2.PtrOf(obj)
	d.decoder.Decode(newPtr, r)
	if r.Error != nil {
		return
	}

	if *obj == nil {
		if d.nullable {
			*(*unsafe.Pointer)(ptr) = nil
			return
		}

		r.Error = errors.New("avro: cannot decode nil value in non-nullable union type")
		return
	}

	if d.typ.Kind() == reflect.Pointer {
		ptrType := d.typ.(*reflect2.UnsafePtrType).Elem()
		elemPtr := r.newValue(ptrType)
		if elemPtr == nil {
			return
		}
		*(*unsafe.Pointer)(ptr) = elemPtr
	}
	target := d.typ.UnsafeIndirect(ptr)

	unionConverter := target.(UnionConverter)
	if err := unionConverter.FromAny(*obj); err != nil {
		r.ReportError("Union", err.Error())
		return
	}
}

func unionResolutionName(schema Schema) string {
	name := schemaTypeName(schema)
	switch schema.Type() {
	case Map:
		name += ":"
		valSchema := schema.(*MapSchema).Values()
		valName := schemaTypeName(valSchema)

		name += valName

	case Array:
		name += ":"
		itemSchema := schema.(*ArraySchema).Items()
		itemName := schemaTypeName(itemSchema)

		name += itemName
	}

	return name
}

func encoderOfResolverUnion(e *encoderContext, schema Schema, typ reflect2.Type) ValEncoder {
	union := schema.(*UnionSchema)

	names, err := e.cfg.resolver.Name(typ)
	if err != nil {
		return &errorEncoder{err: err}
	}

	var pos int
	for _, name := range names {
		if idx := strings.Index(name, ":"); idx > 0 {
			name = name[:idx]
		}

		schema, pos = union.Types().Get(name)
		if schema != nil {
			break
		}
	}
	if schema == nil {
		return &errorEncoder{err: fmt.Errorf("avro: unknown union type %s", names[0])}
	}

	encoder := encoderOfType(e, schema, typ)

	return &unionResolverEncoder{
		pos:     pos,
		encoder: encoder,
	}
}

type unionResolverEncoder struct {
	pos     int
	encoder ValEncoder
}

func (e *unionResolverEncoder) Encode(ptr unsafe.Pointer, w *Writer) {
	w.WriteInt(int32(e.pos))

	e.encoder.Encode(ptr, w)
}

func getUnionSchema(schema *UnionSchema, r *Reader) (int, Schema) {
	types := schema.Types()

	idx, ok := r.readUnionIndex(schema)
	if !ok {
		r.ReportError("decode union type", "unknown union type")
		return 0, nil
	}

	return idx, types[idx]
}
