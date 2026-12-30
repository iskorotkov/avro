// Package ocf implements encoding and decoding of Avro Object Container Files as defined by the Avro specification.
//
// See the Avro specification for an understanding of Avro: http://avro.apache.org/docs/current/
package ocf

import (
	"bytes"
	"compress/flate"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"

	"github.com/iskorotkov/avro/v2"
	"github.com/iskorotkov/avro/v2/internal/bytesx"
	"github.com/klauspost/compress/zstd"
)

const (
	schemaKey = "avro.schema"
	codecKey  = "avro.codec"
)

var (
	magicBytes = [4]byte{'O', 'b', 'j', 1}

	// HeaderSchema is the Avro schema of a container file header.
	HeaderSchema = avro.MustParse(`{
	"type": "record",
	"name": "org.apache.avro.file.Header",
	"fields": [
		{"name": "magic", "type": {"type": "fixed", "name": "Magic", "size": 4}},
		{"name": "meta", "type": {"type": "map", "values": "bytes"}},
		{"name": "sync", "type": {"type": "fixed", "name": "Sync", "size": 16}}
	]
}`)

	// headerBodySchema is HeaderSchema without the magic, which readHeader checks before it decodes the rest.
	headerBodySchema = avro.MustParse(`{
	"type": "record",
	"name": "org.apache.avro.file.HeaderBody",
	"fields": [
		{"name": "meta", "type": {"type": "map", "values": "bytes"}},
		{"name": "sync", "type": {"type": "fixed", "name": "Sync", "size": 16}}
	]
}`)

	// DefaultSchemaMarshaler calls the schema's String() method, to produce
	// a "canonical" schema.
	DefaultSchemaMarshaler = defaultMarshalSchema
	// FullSchemaMarshaler calls the schema's MarshalJSON() method, to produce
	// a schema with all details preserved. The "canonical" schema returned by
	// the default marshaler does not preserve a type's extra properties.
	FullSchemaMarshaler = fullMarshalSchema
)

// Header represents an Avro container file header.
type Header struct {
	Magic [4]byte           `avro:"magic"`
	Meta  map[string][]byte `avro:"meta"`
	Sync  [16]byte          `avro:"sync"`
}

type decoderConfig struct {
	DecoderConfig             avro.API
	SchemaCache               *avro.SchemaCache
	CodecOptions              codecOptions
	MaxBlockBytes             int
	MaxDecompressedBlockBytes int
}

// DecoderFunc represents a configuration function for Decoder.
type DecoderFunc func(cfg *decoderConfig)

// WithDecoderConfig sets the value decoder config on the OCF decoder.
func WithDecoderConfig(wCfg avro.API) DecoderFunc {
	return func(cfg *decoderConfig) {
		cfg.DecoderConfig = wCfg
	}
}

// WithDecoderSchemaCache sets the schema cache for the decoder.
// If not specified, each decoder uses a cache of its own, so that the types a file defines
// stay out of the schemas that the rest of the program parses.
func WithDecoderSchemaCache(cache *avro.SchemaCache) DecoderFunc {
	return func(cfg *decoderConfig) {
		cfg.SchemaCache = cache
	}
}

// WithZStandardDecoderOptions sets the options for the ZStandard decoder.
func WithZStandardDecoderOptions(opts ...zstd.DOption) DecoderFunc {
	return func(cfg *decoderConfig) {
		cfg.CodecOptions.ZStandardOptions.DOptions = append(cfg.CodecOptions.ZStandardOptions.DOptions, opts...)
	}
}

// WithZStandardDecoder sets a pre-created ZStandard decoder to be reused.
// This allows sharing a single decoder across multiple OCF decoders for efficiency.
// The caller is responsible for closing the decoder after all OCF decoders are done.
func WithZStandardDecoder(dec *zstd.Decoder) DecoderFunc {
	return func(cfg *decoderConfig) {
		cfg.CodecOptions.ZStandardOptions.Decoder = dec
	}
}

// WithMaxBlockBytes caps the declared compressed size of a single OCF data block; a header claiming more errors out before any allocation. Values <= 0 disable the check (the default).
//
// It does not bound decompression amplification — a small block can still expand much larger; combine it with WithMaxDecompressedBlockBytes.
func WithMaxBlockBytes(n int) DecoderFunc {
	return func(cfg *decoderConfig) {
		cfg.MaxBlockBytes = n
	}
}

// WithMaxDecompressedBlockBytes caps the size of a single OCF data block after the codec decompresses it; built-in codecs (deflate, snappy, zstandard) reject inputs that would expand past it. Values <= 0 disable the check (the default).
//
// It does not apply to user-supplied codecs registered outside this package; with a zstandard decoder shared via WithZStandardDecoder it still rejects oversized output but cannot prevent the allocation, so set zstd.WithDecoderMaxMemory on the shared decoder to reject earlier.
func WithMaxDecompressedBlockBytes(n int) DecoderFunc {
	return func(cfg *decoderConfig) {
		cfg.MaxDecompressedBlockBytes = n
	}
}

// Decoder reads and decodes Avro values from a container file.
type Decoder struct {
	reader      *avro.Reader
	resetReader *bytesx.ResetReader
	block       *avro.Reader
	meta        map[string][]byte
	sync        [16]byte
	schema      avro.Schema

	codec Codec

	count         int64
	maxBlockBytes int
}

// NewDecoder returns a new decoder that reads from reader r.
func NewDecoder(r io.Reader, opts ...DecoderFunc) (*Decoder, error) {
	cfg := decoderConfig{
		DecoderConfig: avro.DefaultConfig,
		SchemaCache:   &avro.SchemaCache{},
		CodecOptions: codecOptions{
			DeflateCompressionLevel: flate.DefaultCompression,
		},
	}
	for _, opt := range opts {
		opt(&cfg)
	}

	cfg.CodecOptions.MaxDecompressedBytes = cfg.MaxDecompressedBlockBytes

	reader := avro.NewReader(r, 0, avro.WithReaderConfig(cfg.DecoderConfig))

	h, err := readHeader(reader, cfg.SchemaCache, cfg.CodecOptions)
	if err != nil {
		return nil, fmt.Errorf("decoder: %w", err)
	}

	decReader := bytesx.NewResetReader([]byte{})

	return &Decoder{
		reader:        reader,
		resetReader:   decReader,
		block:         avro.NewReader(decReader, 0, avro.WithReaderConfig(cfg.DecoderConfig)),
		meta:          h.Meta,
		sync:          h.Sync,
		codec:         h.Codec,
		schema:        h.Schema,
		maxBlockBytes: cfg.MaxBlockBytes,
	}, nil
}

// Metadata returns the header metadata.
func (d *Decoder) Metadata() map[string][]byte {
	return d.meta
}

// Schema returns the schema that was parsed from the file's metadata
// and that is used to interpret the file's contents.
func (d *Decoder) Schema() avro.Schema {
	return d.schema
}

// HasNext determines if there is another value to read.
func (d *Decoder) HasNext() bool {
	for d.count <= 0 && d.reader.Error == nil {
		if d.hasUnreadData() {
			d.reader.Error = errors.New("decoder: block holds more data than the values it counts")
			break
		}
		d.count = d.readBlock()
	}

	return d.reader.Error == nil
}

func (d *Decoder) hasUnreadData() bool {
	_ = d.block.Peek()
	atEnd := errors.Is(d.block.Error, io.EOF)
	d.block.Error = nil
	return !atEnd
}

// Decode reads the next Avro encoded value from its input and stores it in the value pointed to by v.
func (d *Decoder) Decode(v any) error {
	if d.count <= 0 {
		return errors.New("decoder: no data found, call HasNext first")
	}

	d.count--

	d.block.ReadVal(d.schema, v)
	err := d.block.Error
	if errors.Is(err, io.EOF) {
		err = fmt.Errorf("decoder: block holds fewer values than it counts: %w: %s", io.ErrUnexpectedEOF, err.Error())
	}
	if err != nil {
		// The next value starts where this one should have ended, so nothing after it can be read.
		d.count = 0
		d.reader.Error = err
	}
	return err
}

// Error returns the last reader error.
func (d *Decoder) Error() error {
	if errors.Is(d.reader.Error, io.EOF) {
		return nil
	}

	return d.reader.Error
}

// Close releases codec resources.
func (d *Decoder) Close() error {
	if c, ok := d.codec.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

func (d *Decoder) readBlock() int64 {
	_ = d.reader.Peek()
	if errors.Is(d.reader.Error, io.EOF) {
		// There is no next block
		return 0
	}

	count := d.reader.ReadLong()
	if count < 0 {
		d.reader.ReportError("ocf decoder: read block", "negative record count")
		return 0
	}
	size64 := d.reader.ReadLong()
	if size64 < 0 {
		d.reader.ReportError("ocf decoder: read block", "block size is too small")
		return 0
	}
	if size64 > math.MaxInt {
		d.reader.ReportError("ocf decoder: read block", "block size is too big")
		return 0
	}
	if d.maxBlockBytes > 0 && size64 > int64(d.maxBlockBytes) {
		d.reader.ReportError("ocf decoder: read block", "block size is greater than `WithMaxBlockBytes`")
		return 0
	}
	size := int(size64)

	data, err := readBounded(d.reader, size)
	if err != nil {
		d.reader.Error = err
		return 0
	}

	var sync [16]byte
	d.reader.Read(sync[:])
	if d.sync != sync && !errors.Is(d.reader.Error, io.EOF) {
		d.reader.Error = errors.New("decoder: invalid block")
		return 0
	}

	if count > 0 {
		decoded, err := d.codec.Decode(data)
		if err != nil {
			d.reader.Error = err
			return 0
		}
		d.resetReader.Reset(decoded)
	}

	return count
}

const blockReadChunkSize = 64 * 1024

func readBounded(r *avro.Reader, size int) ([]byte, error) {
	if size == 0 {
		return nil, nil
	}
	if size <= blockReadChunkSize {
		buf := make([]byte, size)
		r.Read(buf)
		if r.Error != nil {
			return nil, r.Error
		}
		return buf, nil
	}

	var out bytes.Buffer
	out.Grow(blockReadChunkSize)
	chunk := make([]byte, blockReadChunkSize)
	remaining := size
	for remaining > 0 {
		n := min(remaining, blockReadChunkSize)
		r.Read(chunk[:n])
		if r.Error != nil {
			return nil, r.Error
		}
		out.Write(chunk[:n])
		remaining -= n
	}
	return out.Bytes(), nil
}

type encoderConfig struct {
	BlockLength     int
	BlockSize       int
	CodecName       CodecName
	CodecOptions    codecOptions
	Metadata        map[string][]byte
	Sync            [16]byte
	EncodingConfig  avro.API
	SchemaCache     *avro.SchemaCache
	SchemaMarshaler func(avro.Schema) ([]byte, error)
}

// EncoderFunc represents a configuration function for Encoder.
type EncoderFunc func(cfg *encoderConfig)

// WithBlockLength sets the block length on the encoder.
func WithBlockLength(length int) EncoderFunc {
	return func(cfg *encoderConfig) {
		cfg.BlockLength = length
	}
}

// WithBlockSize sets the maximum uncompressed size of a buffered block before
// it is written and flushed to the underlying io.Writer (after compression).
func WithBlockSize(size int) EncoderFunc {
	return func(cfg *encoderConfig) {
		cfg.BlockSize = size
	}
}

// WithCodec sets the compression codec on the encoder.
func WithCodec(codec CodecName) EncoderFunc {
	return func(cfg *encoderConfig) {
		cfg.CodecName = codec
	}
}

// WithCompressionLevel sets the compression codec to deflate and
// the compression level on the encoder.
func WithCompressionLevel(compLvl int) EncoderFunc {
	return func(cfg *encoderConfig) {
		cfg.CodecName = Deflate
		cfg.CodecOptions.DeflateCompressionLevel = compLvl
	}
}

// WithZStandardEncoderOptions sets the options for the ZStandard encoder.
func WithZStandardEncoderOptions(opts ...zstd.EOption) EncoderFunc {
	return func(cfg *encoderConfig) {
		cfg.CodecOptions.ZStandardOptions.EOptions = append(cfg.CodecOptions.ZStandardOptions.EOptions, opts...)
	}
}

// WithZStandardEncoder sets a pre-created ZStandard encoder to be reused.
// This allows sharing a single encoder across multiple OCF encoders for efficiency.
// The caller is responsible for closing the encoder after all OCF encoders are done.
func WithZStandardEncoder(enc *zstd.Encoder) EncoderFunc {
	return func(cfg *encoderConfig) {
		cfg.CodecOptions.ZStandardOptions.Encoder = enc
	}
}

// WithMetadata sets the metadata on the encoder header.
func WithMetadata(meta map[string][]byte) EncoderFunc {
	return func(cfg *encoderConfig) {
		cfg.Metadata = meta
	}
}

// WithMetadataKeyVal sets a single key-value pair for the metadata on
// the encoder header.
func WithMetadataKeyVal(key string, val []byte) EncoderFunc {
	return func(cfg *encoderConfig) {
		cfg.Metadata[key] = val
	}
}

// WithEncoderSchemaCache sets the schema cache for the encoder.
// If not specified, defaults to avro.DefaultSchemaCache.
func WithEncoderSchemaCache(cache *avro.SchemaCache) EncoderFunc {
	return func(cfg *encoderConfig) {
		cfg.SchemaCache = cache
	}
}

// WithSchemaMarshaler sets the schema marshaler for the encoder.
// If not specified, defaults to DefaultSchemaMarshaler.
func WithSchemaMarshaler(m func(avro.Schema) ([]byte, error)) EncoderFunc {
	return func(cfg *encoderConfig) {
		cfg.SchemaMarshaler = m
	}
}

// WithSyncBlock sets the sync block.
func WithSyncBlock(sync [16]byte) EncoderFunc {
	return func(cfg *encoderConfig) {
		cfg.Sync = sync
	}
}

// WithEncodingConfig sets the value encoder config on the OCF encoder.
func WithEncodingConfig(wCfg avro.API) EncoderFunc {
	return func(cfg *encoderConfig) {
		cfg.EncodingConfig = wCfg
	}
}

// Encoder writes Avro container file to an output stream.
type Encoder struct {
	writer  *avro.Writer
	buf     *bytes.Buffer
	encoder *avro.Encoder
	sync    [16]byte

	codec Codec

	blockLength int
	count       int
	blockSize   int

	// Stored for Reset.
	header Header
}

// NewEncoder returns a new encoder that writes to w using schema s.
//
// If the writer is an existing ocf file, it will append data using the
// existing schema, with the field defaults of s when only those differ and it has
// all that the file has. If the existing schema is used and its defaults take more
// than 4 KiB, it returns an error.
func NewEncoder(s string, w io.Writer, opts ...EncoderFunc) (*Encoder, error) {
	cfg := computeEncoderConfig(opts)
	schema, err := avro.ParseWithCache(s, "", cfg.SchemaCache)
	if err != nil {
		return nil, err
	}
	return newEncoder(schema, w, cfg)
}

// NewEncoderWithSchema returns a new encoder that writes to w using schema s.
//
// If the writer is an existing ocf file, it will append data using the
// existing schema, with the field defaults of schema when only those differ and it has
// all that the file has. If the existing schema is used and its defaults take
// more than 4 KiB, it returns an error.
func NewEncoderWithSchema(schema avro.Schema, w io.Writer, opts ...EncoderFunc) (*Encoder, error) {
	return newEncoder(schema, w, computeEncoderConfig(opts))
}

func newEncoder(schema avro.Schema, w io.Writer, cfg encoderConfig) (*Encoder, error) {
	switch file := w.(type) {
	case nil:
		return nil, errors.New("writer cannot be nil")
	case *os.File:
		info, err := file.Stat()
		if err != nil {
			return nil, err
		}

		if info.Size() > 0 {
			reader := avro.NewReader(file, 0, avro.WithReaderConfig(cfg.EncodingConfig))
			cache := cfg.SchemaCache
			if cache == avro.DefaultSchemaCache {
				// The types the file defines stay out of the schemas that the rest of the program parses.
				cache = &avro.SchemaCache{}
			}
			h, err := readHeader(reader, cache, cfg.CodecOptions)
			if err != nil {
				return nil, err
			}
			if schema, err = appendedSchema(h.Schema, schema); err != nil {
				return nil, err
			}
			if err = skipToEnd(reader, h.Sync); err != nil {
				return nil, err
			}

			writer := avro.NewWriter(w, 0, avro.WithWriterConfig(cfg.EncodingConfig))
			buf := &bytes.Buffer{}
			e := &Encoder{
				writer:      writer,
				buf:         buf,
				encoder:     cfg.EncodingConfig.NewEncoder(schema, buf),
				sync:        h.Sync,
				codec:       h.Codec,
				blockLength: cfg.BlockLength,
				blockSize:   cfg.BlockSize,
				header: Header{
					Magic: magicBytes,
					Meta:  h.Meta,
					Sync:  h.Sync,
				},
			}
			return e, nil
		}
	}

	schemaJSON, err := cfg.SchemaMarshaler(schema)
	if err != nil {
		return nil, err
	}

	cfg.Metadata[schemaKey] = schemaJSON
	cfg.Metadata[codecKey] = []byte(cfg.CodecName)
	header := Header{
		Magic: magicBytes,
		Meta:  cfg.Metadata,
	}
	header.Sync = cfg.Sync
	if header.Sync == [16]byte{} {
		_, _ = rand.Read(header.Sync[:])
	}

	codec, err := resolveCodec(cfg.CodecName, cfg.CodecOptions)
	if err != nil {
		return nil, err
	}

	writer := avro.NewWriter(w, 0, avro.WithWriterConfig(cfg.EncodingConfig))
	writer.WriteVal(HeaderSchema, header)
	if err = writer.Flush(); err != nil {
		return nil, err
	}

	buf := &bytes.Buffer{}
	e := &Encoder{
		writer:      writer,
		buf:         buf,
		encoder:     cfg.EncodingConfig.NewEncoder(schema, buf),
		sync:        header.Sync,
		codec:       codec,
		blockLength: cfg.BlockLength,
		blockSize:   cfg.BlockSize,
		header:      header,
	}
	return e, nil
}

func computeEncoderConfig(opts []EncoderFunc) encoderConfig {
	cfg := encoderConfig{
		BlockLength: 100,
		CodecName:   Null,
		CodecOptions: codecOptions{
			DeflateCompressionLevel: flate.DefaultCompression,
		},
		Metadata:        map[string][]byte{},
		EncodingConfig:  avro.DefaultConfig,
		SchemaCache:     avro.DefaultSchemaCache,
		SchemaMarshaler: DefaultSchemaMarshaler,
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	return cfg
}

func (e *Encoder) shouldWriteDataBlock() bool {
	blockLengthReached := e.blockLength != 0 && e.count >= e.blockLength
	blockSizeReached := e.blockSize != 0 && e.buf.Len() >= e.blockSize
	return blockLengthReached || blockSizeReached
}

// Write v to the internal buffer. This method skips the internal encoder and
// therefore the caller is responsible for encoding the bytes. No error will be
// thrown if the bytes does not conform to the schema given to NewEncoder, but
// the final ocf data will be corrupted.
func (e *Encoder) Write(p []byte) (n int, err error) {
	n, err = e.buf.Write(p)
	if err != nil {
		return n, err
	}

	e.count++
	if e.shouldWriteDataBlock() {
		if err = e.writerBlock(); err != nil {
			return n, err
		}
	}

	return n, e.writer.Error
}

// Encode writes the Avro encoding of v to the stream.
func (e *Encoder) Encode(v any) error {
	if err := e.encoder.Encode(v); err != nil {
		return err
	}

	e.count++
	if e.shouldWriteDataBlock() {
		if err := e.writerBlock(); err != nil {
			return err
		}
	}

	return e.writer.Error
}

// Flush flushes the underlying writer.
func (e *Encoder) Flush() error {
	if e.count == 0 {
		return nil
	}

	if err := e.writerBlock(); err != nil {
		return err
	}

	return e.writer.Error
}

// Close closes the encoder, flushing the writer and releasing codec resources.
func (e *Encoder) Close() error {
	err := e.Flush()
	if c, ok := e.codec.(io.Closer); ok {
		if cerr := c.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}
	return err
}

// Reset flushes any pending data, resets the encoder to write to a new io.Writer,
// and writes a fresh header with a new sync marker. The schema, codec, and other
// settings are preserved from the original encoder.
// This allows reusing the encoder for multiple files without reallocating buffers.
func (e *Encoder) Reset(w io.Writer) error {
	if err := e.Flush(); err != nil {
		return err
	}

	// Generate new sync marker for the new file.
	_, _ = rand.Read(e.header.Sync[:])
	e.sync = e.header.Sync

	// Reset writer to new output and write header.
	e.writer.Reset(w)
	e.writer.WriteVal(HeaderSchema, e.header)
	if err := e.writer.Flush(); err != nil {
		return err
	}

	// Reset buffer and encoder.
	e.buf.Reset()
	e.encoder.Reset(e.buf)
	e.count = 0

	return nil
}

func (e *Encoder) writerBlock() error {
	e.writer.WriteLong(int64(e.count))

	b := e.codec.Encode(e.buf.Bytes())

	e.writer.WriteLong(int64(len(b)))
	_, _ = e.writer.Write(b)

	_, _ = e.writer.Write(e.sync[:])

	e.count = 0
	e.buf.Reset()
	return e.writer.Flush()
}

type ocfHeader struct {
	Schema avro.Schema
	Codec  Codec
	Meta   map[string][]byte
	Sync   [16]byte
}

func readHeader(reader *avro.Reader, schemaCache *avro.SchemaCache, codecOpts codecOptions) (*ocfHeader, error) {
	// The magic is checked before the metadata map is decoded: the map decoder allocates for the entry count the input claims, and input that is not a container file can claim any count.
	var magic [4]byte
	reader.Read(magic[:])
	if reader.Error != nil {
		return nil, fmt.Errorf("unexpected error: Magic: %w", reader.Error)
	}
	if magic != magicBytes {
		return nil, errors.New("invalid avro file")
	}

	var h struct {
		Meta map[string][]byte `avro:"meta"`
		Sync [16]byte          `avro:"sync"`
	}
	reader.ReadVal(headerBodySchema, &h)
	if reader.Error != nil {
		return nil, fmt.Errorf("unexpected error: %w", reader.Error)
	}

	schema, err := avro.ParseBytesWithCache(h.Meta[schemaKey], "", schemaCache)
	if err != nil {
		return nil, err
	}

	codec, err := resolveCodec(CodecName(h.Meta[codecKey]), codecOpts)
	if err != nil {
		return nil, err
	}

	return &ocfHeader{
		Schema: schema,
		Codec:  codec,
		Meta:   h.Meta,
		Sync:   h.Sync,
	}, nil
}

func skipToEnd(reader *avro.Reader, sync [16]byte) error {
	for {
		// Only an end before the first byte of a block is the end of the file.
		_ = reader.Peek()
		if errors.Is(reader.Error, io.EOF) {
			return nil
		}

		count := reader.ReadLong()
		if count < 0 {
			return errors.New("ocf decoder: negative record count")
		}
		size := reader.ReadLong()
		if size < 0 {
			return errors.New("ocf decoder: negative block size")
		}
		reader.SkipNBytesInt64(size)
		if reader.Error != nil {
			return reader.Error
		}

		var synMark [16]byte
		reader.Read(synMark[:])
		if sync != synMark && !errors.Is(reader.Error, io.EOF) {
			reader.Error = errors.New("invalid block")
		}
	}
}

func defaultMarshalSchema(schema avro.Schema) ([]byte, error) {
	return []byte(schema.String()), nil
}

func fullMarshalSchema(schema avro.Schema) ([]byte, error) {
	return json.Marshal(schema)
}
