package avro

import (
	"io"
	"math"
	"sync"

	"github.com/modern-go/reflect2"
)

const (
	defaultMaxByteSliceSize      = 1_048_576 // 1 MiB
	defaultMaxDepth              = 10_000
	defaultMaxValuesWithoutInput = 1 << 20

	defaultSlabSize = 1024

	defaultWriteBufSize = 512
	defaultReadBufSize  = 512
)

// DefaultConfig is the default API.
var DefaultConfig = Config{}.Freeze()

// Config customises how the codec should behave.
type Config struct {
	// TagKey is the struct tag key used when en/decoding structs.
	// This defaults to "avro".
	TagKey string

	// BlockLength is the length of blocks for maps and arrays.
	// This defaults to 100.
	BlockLength int

	// DisableBlockSizeHeader disables encoding of an array/map size in bytes.
	// Encoded array/map will be prefixed with only the number of elements in
	// contrast with default behavior which prefixes them with the number of elements
	// and the total number of bytes in the array/map. Both approaches are valid according to the
	// Avro specification, however not all decoders support the latter.
	DisableBlockSizeHeader bool

	// UnionResolutionError determines if an error will be returned
	// when a type cannot be resolved while decoding a union.
	UnionResolutionError bool

	// PartialUnionTypeResolution dictates if the union type resolution
	// should be attempted even when not all union types are registered.
	// When enabled, the underlying type will get resolved if it is registered
	// even if other types of the union are not. If resolution fails, logic
	// falls back to default union resolution behavior based on the value of
	// UnionResolutionError.
	PartialUnionTypeResolution bool

	// Disable caching layer for encoders and decoders, forcing them to get rebuilt on every
	// call to Marshal() and Unmarshal()
	DisableCaching bool

	// MaxByteSliceSize is the maximum size of `bytes` or `string` types the Reader will create, defaulting to 1MiB.
	// If this size is exceeded, the Reader returns an error. This can be disabled by setting a negative number.
	MaxByteSliceSize int

	// MaxSliceAllocSize is the maximum number of items of one array the decoder will read, set to the max heap
	// allocation size by default. It does not apply to field defaults and skipped fields.
	// If this size is exceeded, the decoder returns an error.
	MaxSliceAllocSize int

	// MaxMapAllocSize is the maximum number of entries of one map the decoder will read, set to the max heap
	// allocation size by default. It does not apply to field defaults and skipped fields.
	// If this size is exceeded, the decoder returns an error.
	MaxMapAllocSize int

	// MaxTotalItems is the maximum number of array items and map entries the decoder will read for a single decoded
	// value, counted together over all arrays and maps it contains, including skipped fields and field defaults.
	// It is unlimited when set to zero or a negative number.
	// If this number is exceeded, the decoder returns an error.
	MaxTotalItems int

	// MaxDepth is the maximum number of nested values of recursive record types (records that can
	// contain themselves) the decoder and encoder will follow. It defaults to 10000 when set to zero.
	// If this depth is exceeded, decoding or encoding returns an error. This can be disabled by setting
	// a negative number, which lets deep or hostile input exhaust the stack.
	MaxDepth int

	// MaxValuesWithoutInput is the maximum number of values that take no bytes the decoder will build for a single
	// decoded value, such as nulls, empty records and field defaults, which count what each use builds. Each byte
	// the value has read allows four more. It defaults to 1,048,576 when set to zero.
	// If this number is exceeded, the decoder returns an error. This can be disabled by setting a negative number,
	// which lets a few bytes of hostile input build unbounded data.
	MaxValuesWithoutInput int

	// SlabSize is the size of the byte slab used by the Reader for small string/bytes allocations.
	// This defaults to 1024 bytes. Reads up to this size use the slab allocator, avoiding per-read
	// heap allocations. Larger values reduce allocations but may retain more memory.
	SlabSize int

	// WriteBufSize is the initial capacity of the Writer buffer.
	// This defaults to 512 bytes.
	WriteBufSize int

	// ReadBufSize is the size of the Reader buffer used when reading from an io.Reader.
	// This defaults to 512 bytes.
	ReadBufSize int
}

// Freeze makes the configuration immutable.
func (c Config) Freeze() API {
	api := &frozenConfig{
		config:         c,
		resolver:       NewTypeResolver(),
		typeConverters: NewTypeConverters(),
	}

	api.readerPool = &sync.Pool{
		New: func() any {
			return &Reader{
				cfg: api,
			}
		},
	}
	api.writerPool = &sync.Pool{
		New: func() any {
			return &Writer{
				cfg: api,
				buf: make([]byte, 0, api.getWriteBufSize()),
			}
		},
	}

	return api
}

// API represents a frozen Config.
type API interface {
	// Marshal returns the Avro encoding of v.
	Marshal(schema Schema, v any) ([]byte, error)

	// Unmarshal parses the Avro encoded data and stores the result in the value pointed to by v.
	// If v is nil or not a pointer, Unmarshal returns an error.
	Unmarshal(schema Schema, data []byte, v any) error

	// NewEncoder returns a new encoder that writes to w using schema.
	NewEncoder(schema Schema, w io.Writer) *Encoder

	// NewDecoder returns a new decoder that reads from reader r using schema.
	NewDecoder(schema Schema, r io.Reader) *Decoder

	// DecoderOf returns the value decoder for a given schema and type.
	DecoderOf(schema Schema, typ reflect2.Type) ValDecoder

	// EncoderOf returns the value encoder for a given schema and type.
	EncoderOf(schema Schema, typ reflect2.Type) ValEncoder

	// Register registers names to their types for resolution. All primitive types are pre-registered.
	Register(name string, obj any)

	// RegisterTypeConverters registers type conversion functions.
	RegisterTypeConverters(conv ...TypeConverter)

	// TypeOf returns the schema type for a given name.
	TypeOf(name string) (reflect2.Type, error)

	// NamesOf returns the names associated with a given type.
	NamesOf(typ reflect2.Type) ([]string, error)
}

type frozenConfig struct {
	config Config

	decoderCache sync.Map // map[cacheKey]ValDecoder
	encoderCache sync.Map // map[cacheKey]ValEncoder

	readerPool *sync.Pool
	writerPool *sync.Pool

	resolver *TypeResolver

	typeConverters *TypeConverters
}

func (c *frozenConfig) Marshal(schema Schema, v any) ([]byte, error) {
	writer := c.borrowWriter()
	defer c.returnWriter(writer)

	writer.WriteVal(schema, v)
	if err := writer.Error; err != nil {
		return nil, err
	}

	result := writer.Buffer()
	copied := make([]byte, len(result))
	copy(copied, result)

	return copied, nil
}

func (c *frozenConfig) borrowWriter() *Writer {
	writer := c.writerPool.Get().(*Writer)
	writer.Reset(nil)
	return writer
}

func (c *frozenConfig) returnWriter(writer *Writer) {
	writer.out = nil
	writer.Error = nil
	if cap(writer.scratch) > maxPooledScratchCap {
		writer.scratch = nil
	}

	c.writerPool.Put(writer)
}

func (c *frozenConfig) Unmarshal(schema Schema, data []byte, v any) error {
	reader := c.borrowReader(data)
	defer c.returnReader(reader)

	reader.ReadVal(schema, v)
	return valueError(reader.Error)
}

func (c *frozenConfig) borrowReader(data []byte) *Reader {
	reader := c.readerPool.Get().(*Reader)
	reader.Reset(data)
	return reader
}

func (c *frozenConfig) returnReader(reader *Reader) {
	reader.Error = nil
	c.readerPool.Put(reader)
}

func (c *frozenConfig) NewEncoder(schema Schema, w io.Writer) *Encoder {
	writer, ok := w.(*Writer)
	if !ok {
		writer = NewWriter(w, c.getWriteBufSize(), WithWriterConfig(c))
	}
	return &Encoder{
		s: schema,
		w: writer,
	}
}

func (c *frozenConfig) NewDecoder(schema Schema, r io.Reader) *Decoder {
	reader := NewReader(r, c.getReadBufSize(), WithReaderConfig(c))
	return &Decoder{
		s: schema,
		r: reader,
	}
}

func (c *frozenConfig) Register(name string, obj any) {
	c.resolver.Register(name, obj)
}

func (c *frozenConfig) RegisterTypeConverters(convs ...TypeConverter) {
	c.typeConverters.RegisterTypeConverters(convs...)
}

func (c *frozenConfig) TypeOf(name string) (reflect2.Type, error) {
	return c.resolver.Type(name)
}

func (c *frozenConfig) NamesOf(typ reflect2.Type) ([]string, error) {
	return c.resolver.Name(typ)
}

type cacheKey struct {
	fingerprint [32]byte
	rtype       uintptr
}

func (c *frozenConfig) addDecoderToCache(fingerprint [32]byte, rtype uintptr, dec ValDecoder) {
	if c.config.DisableCaching {
		return
	}
	key := cacheKey{fingerprint: fingerprint, rtype: rtype}
	c.decoderCache.Store(key, dec)
}

func (c *frozenConfig) getDecoderFromCache(fingerprint [32]byte, rtype uintptr) ValDecoder {
	if c.config.DisableCaching {
		return nil
	}
	key := cacheKey{fingerprint: fingerprint, rtype: rtype}
	if dec, ok := c.decoderCache.Load(key); ok {
		return dec.(ValDecoder)
	}

	return nil
}

func (c *frozenConfig) addEncoderToCache(fingerprint [32]byte, rtype uintptr, enc ValEncoder) {
	if c.config.DisableCaching {
		return
	}
	key := cacheKey{fingerprint: fingerprint, rtype: rtype}
	c.encoderCache.Store(key, enc)
}

func (c *frozenConfig) getEncoderFromCache(fingerprint [32]byte, rtype uintptr) ValEncoder {
	if c.config.DisableCaching {
		return nil
	}
	key := cacheKey{fingerprint: fingerprint, rtype: rtype}
	if enc, ok := c.encoderCache.Load(key); ok {
		return enc.(ValEncoder)
	}

	return nil
}

func (c *frozenConfig) getTagKey() string {
	tagKey := c.config.TagKey
	if tagKey == "" {
		return "avro"
	}
	return tagKey
}

func (c *frozenConfig) getBlockLength() int {
	blockSize := c.config.BlockLength
	if blockSize <= 0 {
		return 100
	}
	return blockSize
}

func (c *frozenConfig) getMaxByteSliceSize() int {
	size := c.config.MaxByteSliceSize
	if size == 0 {
		return defaultMaxByteSliceSize
	}
	return size
}

func (c *frozenConfig) getMaxSliceAllocSize() int {
	size := c.config.MaxSliceAllocSize
	if size > maxAllocSize || size <= 0 {
		return maxAllocSize
	}
	return size
}

func (c *frozenConfig) getMaxMapAllocSize() int {
	size := c.config.MaxMapAllocSize
	if size > maxAllocSize || size <= 0 {
		return maxAllocSize
	}
	return size
}

func (c *frozenConfig) getMaxTotalItems() int {
	if c.config.MaxTotalItems <= 0 {
		return math.MaxInt
	}
	return c.config.MaxTotalItems
}

func (c *frozenConfig) getMaxDepth() int {
	depth := c.config.MaxDepth
	switch {
	case depth == 0:
		return defaultMaxDepth
	case depth < 0:
		return math.MaxInt
	}
	return depth
}

func (c *frozenConfig) getMaxValuesWithoutInput() int {
	n := c.config.MaxValuesWithoutInput
	switch {
	case n == 0:
		return defaultMaxValuesWithoutInput
	case n < 0:
		return math.MaxInt
	}
	return n
}

func (c *frozenConfig) getSlabSize() int {
	size := c.config.SlabSize
	if size <= 0 {
		return defaultSlabSize
	}
	return size
}

func (c *frozenConfig) getWriteBufSize() int {
	size := c.config.WriteBufSize
	if size <= 0 {
		return defaultWriteBufSize
	}
	return size
}

func (c *frozenConfig) getReadBufSize() int {
	size := c.config.ReadBufSize
	if size <= 0 {
		return defaultReadBufSize
	}
	return size
}
