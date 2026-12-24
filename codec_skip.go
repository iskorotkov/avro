package avro

import (
	"cmp"
	"fmt"
	"unsafe"
)

// createSkipDecoder returns a decoder that reads past a value of schema as it is on the wire, where schema resolution
// may have left a primitive in the type of its writer and leaves out the fields it sets from defaults.
func createSkipDecoder(schema Schema, cache map[Schema]ValDecoder) ValDecoder {
	typ := schema.Type()
	if primitive, ok := schema.(*PrimitiveSchema); ok {
		typ = cmp.Or(primitive.encodedType, typ)
	}
	switch typ {
	case Null:
		return &nullCodec{}

	case Boolean:
		return &boolSkipDecoder{}

	case Int:
		return &intSkipDecoder{}

	case Long:
		return &longSkipDecoder{}

	case Float:
		return &floatSkipDecoder{}

	case Double:
		return &doubleSkipDecoder{}

	case String:
		return &stringSkipDecoder{}

	case Bytes:
		return &bytesSkipDecoder{}

	case Record:
		if decoder, ok := cache[schema]; ok {
			return decoder
		}

		rec := schema.(*RecordSchema)
		decoder := &recordSkipDecoder{levels: levelsOf(rec)}
		cache[schema] = decoder
		decoder.decoders = skipDecodersOfFields(rec, cache)
		return decoder

	case Ref:
		ref := schema.(*RefSchema).Schema()
		if decoder, ok := cache[ref]; ok {
			return decoder
		}
		return createSkipDecoder(ref, cache)

	case Enum:
		return &enumSkipDecoder{enum: schema.(*EnumSchema)}

	case Array:
		return skipDecoderOfArray(schema, cache)

	case Map:
		return skipDecoderOfMap(schema, cache)

	case Union:
		return skipDecoderOfUnion(schema, cache)

	case Fixed:
		return &fixedSkipDecoder{size: schema.(*FixedSchema).Size()}

	default:
		return &errorDecoder{err: fmt.Errorf("avro: schema type %s is unsupported", schema.Type())}
	}
}

type boolSkipDecoder struct{}

func (*boolSkipDecoder) Decode(_ unsafe.Pointer, r *Reader) {
	r.SkipBool()
}

type intSkipDecoder struct{}

func (*intSkipDecoder) Decode(_ unsafe.Pointer, r *Reader) {
	r.SkipInt()
}

type longSkipDecoder struct{}

func (*longSkipDecoder) Decode(_ unsafe.Pointer, r *Reader) {
	r.SkipLong()
}

type floatSkipDecoder struct{}

func (*floatSkipDecoder) Decode(_ unsafe.Pointer, r *Reader) {
	r.SkipFloat()
}

type doubleSkipDecoder struct{}

func (*doubleSkipDecoder) Decode(_ unsafe.Pointer, r *Reader) {
	r.SkipDouble()
}

type stringSkipDecoder struct{}

func (*stringSkipDecoder) Decode(_ unsafe.Pointer, r *Reader) {
	r.SkipString()
}

type bytesSkipDecoder struct{}

func (c *bytesSkipDecoder) Decode(_ unsafe.Pointer, r *Reader) {
	r.SkipBytes()
}

func skipDecodersOfFields(rec *RecordSchema, cache map[Schema]ValDecoder) []ValDecoder {
	decoders := make([]ValDecoder, 0, len(rec.Fields()))
	for field := range wireFields(rec) {
		decoders = append(decoders, createSkipDecoder(field.Type(), cache))
	}
	return decoders
}

type recordSkipDecoder struct {
	// levels is how many nesting levels each value counts, zero for a record that cannot contain itself.
	levels   int
	decoders []ValDecoder
}

func (d *recordSkipDecoder) Decode(_ unsafe.Pointer, r *Reader) {
	if d.levels > 0 {
		if !r.enterNested(d.levels) {
			return
		}
		defer r.leaveNested(d.levels)
	}
	for _, decoder := range d.decoders {
		decoder.Decode(nil, r)
		if r.Error != nil {
			return
		}
	}
}

type enumSkipDecoder struct {
	enum *EnumSchema
}

func (c *enumSkipDecoder) Decode(_ unsafe.Pointer, r *Reader) {
	if _, ok := r.readEnumSymbol(c.enum); !ok {
		r.ReportError("skip enum", "unknown enum symbol")
	}
}

func skipDecoderOfArray(schema Schema, cache map[Schema]ValDecoder) ValDecoder {
	arr := schema.(*ArraySchema)
	decoder := chargeOnStart("decode array", arr.item(), createSkipDecoder(arr.Items(), cache))

	return &sliceSkipDecoder{
		decoder: decoder,
		item:    arr.item(),
	}
}

type sliceSkipDecoder struct {
	decoder ValDecoder
	item    itemShape
}

func (d *sliceSkipDecoder) Decode(_ unsafe.Pointer, r *Reader) {
	for {
		l, size := r.ReadBlockHeader()
		if l == 0 {
			break
		}

		if size > 0 {
			r.SkipNBytes(size)
			continue
		}

		if !r.allowItems("decode array", l, d.item.minWireSize) {
			return
		}

		for range l {
			d.decoder.Decode(nil, r)
			if r.Error != nil {
				return
			}
		}
	}
}

func skipDecoderOfMap(schema Schema, cache map[Schema]ValDecoder) ValDecoder {
	m := schema.(*MapSchema)
	decoder := chargeOnStart("decode map", m.value(), createSkipDecoder(m.Values(), cache))

	return &mapSkipDecoder{
		decoder: decoder,
		value:   m.value(),
	}
}

type mapSkipDecoder struct {
	decoder ValDecoder
	value   itemShape
}

func (d *mapSkipDecoder) Decode(_ unsafe.Pointer, r *Reader) {
	for {
		l, size := r.ReadBlockHeader()
		if l == 0 {
			break
		}

		if size > 0 {
			r.SkipNBytes(size)
			continue
		}

		if !r.allowItems("decode map", l, mapEntryWireSize(d.value)) {
			return
		}

		for range l {
			r.SkipString()
			d.decoder.Decode(nil, r)
			if r.Error != nil {
				return
			}
		}
	}
}

func skipDecoderOfUnion(schema Schema, cache map[Schema]ValDecoder) ValDecoder {
	union := schema.(*UnionSchema)

	decoders := make([]ValDecoder, len(union.Types()))
	for i, typ := range union.Types() {
		decoders[i] = createSkipDecoder(typ, cache)
	}

	return &unionSkipDecoder{
		schema:   union,
		decoders: decoders,
	}
}

type unionSkipDecoder struct {
	schema   *UnionSchema
	decoders []ValDecoder
}

func (d *unionSkipDecoder) Decode(_ unsafe.Pointer, r *Reader) {
	idx, resSchema := getUnionSchema(d.schema, r)
	if resSchema == nil {
		return
	}

	d.decoders[idx].Decode(nil, r)
}

type fixedSkipDecoder struct {
	size int
}

func (d *fixedSkipDecoder) Decode(_ unsafe.Pointer, r *Reader) {
	r.SkipNBytes(d.size)
}
