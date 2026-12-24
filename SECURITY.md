# Memory Allocation Controls

## Summary

This library includes configuration options to prevent denial-of-service attacks through excessive memory allocation when processing untrusted Avro data. Users should configure appropriate limits based on their use case.

## Required Configuration

Users processing untrusted Avro data **must** configure appropriate size limits using the `Config` struct. Adjust these values based on your legitimate data requirements. Lower values provide better protection but may reject valid large datasets.

```go
cfg := avro.Config{
    MaxByteSliceSize:  102_400, // 100 kiB - limit for bytes/string types
    MaxSliceAllocSize: 10_000,  // 10k - limit for array lengths
    MaxMapAllocSize:   10_000,  // 10k - limit for map sizes
}
api := cfg.Freeze()

// Now use the frozen API for untrusted data, e.g.:
err := api.Unmarshal(schema, untrustedData, &result)
```

Alternatively update the defaults globally:

```go
avro.DefaultConfig = avro.Config{
    MaxByteSliceSize:  102_400, // 100 kiB - limit for bytes/string types
    MaxSliceAllocSize: 10_000,  // 10k - limit for array lengths
    MaxMapAllocSize:   10_000,  // 10k - limit for map sizes
}.Freeze()

// Now use the Avro functionality for untrusted data, e.g.:
decoder, err := avro.NewDecoder(schema, untrustedReader)
```

## Configuration Guidelines

1. **MaxByteSliceSize**: Controls the maximum size of individual `bytes` or `string` values. Default: 1 MiB. Set to -1 to disable (not recommended for untrusted input).

2. **MaxSliceAllocSize**: Controls the maximum length of an individual array. It does not apply to skipped fields, which allocate nothing, and to field defaults, whose length the schema gives. Default: unlimited. Set this to a reasonable value based on your expected data size.

3. **MaxMapAllocSize**: Controls the maximum number of entries of an individual map, in the same way. Default: unlimited. Set this to a reasonable value based on your expected data size.

4. **MaxTotalItems**: Controls how many array items and map entries one decoded value may hold together, summed over all arrays and maps it contains, including skipped fields (except blocks that give their size in bytes and are skipped whole) and field defaults. Arrays and maps can nest, so the two limits above do not bound how much a value holds in all. Default: unlimited. Without it a value is still bounded by the size of its input and by `MaxValuesWithoutInput`; set it when your values never hold more than a known number of items.

5. **MaxDepth**: Controls how many values of recursive record types (records that can contain themselves, such as linked lists or trees) may nest inside each other. Every ten arrays, maps, unions or other records between two such values count as one more level, because they take stack too. Default: 10000. Zero selects the default; a negative value disables the limit, which lets deep or hostile input exhaust the stack and crash the process. Deeper data fails to decode, and cyclic Go values fail to encode. Non-recursive schemas are not affected because their nesting is fixed by the schema.

6. **MaxValuesWithoutInput**: Controls how many values that take no bytes one decoded value may build: nulls, empty records and fixed values of size zero, and field defaults, which count what each use builds: nothing when a null or a plain number or string fills a struct field, otherwise each value, and each byte of the bytes and fixed values they copy (strings share the bytes of the default). The value itself and each array item, map value and union branch are counted as they start, and each byte the value has read by then, or that its open arrays and maps still need, allows four more, so data with a few nulls and defaults among its bytes decodes far beyond the limit, while a few bytes cannot build unbounded data. An array item that takes no bytes counts 16 times, or once for every 16 bytes of the Go type that holds it if that is more, so an array of nulls holds at most 65,536 items by default. Every other Go value that decoding allocates for your types counts once for every 512 bytes all of them take, so large structs filled from few bytes are limited too. By default that is about 0.5 GB for a value and 2 KB more for each byte of its input, and while a list of large structs grows the process may hold up to about three times as much until Go frees the shorter copies. Each value starts from a fresh budget, apart from what must not add up without end: values that take no bytes at all, array items that take no bytes, and, in an OCF file, values beyond 512 for each value of the file carry over to the next value, less four for each byte read. Default: 1,048,576. Zero selects the default; a negative value disables the limit, which lets a few bytes of hostile input build unbounded data.

## Built-in Protections

These checks always apply and need no configuration:

- An array or map block count must fit in the remaining input, assuming each item takes the minimum number of bytes its schema allows. A `bytes` or `string` length must fit in the remaining input as well. The remaining input is known when decoding a byte slice, a `*bytes.Reader`, `*bytes.Buffer` or `*strings.Reader`, or an OCF data block; other readers are treated as streams.
- A count that fits in the remaining input is allocated in one step, because that input backs every item. On a stream, and for items that take no bytes, slices and maps are pre-allocated for at most 4096 items, and at most 1 MiB, and grow as items are actually decoded, so a forged count cannot allocate ahead of the data.
- A fixed value must fit in the remaining input before it is allocated; on a stream it grows as its bytes arrive.
- Decoding stops at the first error, so truncated or corrupt input fails fast. An `ocf.Decoder` reads nothing more after a value fails to decode.
- Text decoded into a `big.Rat`, or a type that embeds one, may be at most 10,000 bytes long and have an exponent of at most 1000, since the number holds every digit it stands for. What other text unmarshalers do with the text is up to them: a `regexp.Regexp`, for example, takes far more memory than its text.
- An error names at most the 32 innermost arrays, maps and records around the failure.
- Schemas are limited when parsed: a full name, a field name, an alias or an enum symbol is at most 1024 bytes, the field defaults of a schema hold at most 250,000 values including those filled in from nested defaults and one for every 16 bytes of text, a default for a fixed type larger than 4096 bytes must have its exact length, and a decimal with a precision above 1000 is read as its underlying type.
- A fixed value decoded without a Go target, such as into `any`, becomes a byte array up to 64 KiB (65,536 bytes) and a byte slice above that, since Go never frees the type it makes for each array size. All sizes together keep about 40 MB.
- Appending to an existing OCF file with a schema that differs from its own writes the field defaults of the file into every record that lacks the fields, so `ocf.NewEncoder` refuses a file whose defaults take more than 4 KiB.
- `Reader.ReadNext` keeps to all limits above. Fields skipped because the target struct lacks them keep to all but the lengths of one array or map. `Reader.ReadArrayCB` and `Reader.ReadMapCB` stream items to a callback without allocating, so they skip the limits on items; `ReadMapCB` still checks map counts against the remaining input, while `ReadArrayCB` leaves validating counts to the callback because its items may have no wire representation.

## Truncated Input

`Unmarshal`, `Decoder.Decode` and `Reader.ReadNext` return an error wrapping `io.ErrUnexpectedEOF` when the input ends inside a value. Earlier versions returned `nil` and left the target partially filled. `Decoder.Decode` and `Reader.ReadNext` still return `io.EOF` when the input ends cleanly between values; `ReadNext` does so for every schema, including ones whose values take no bytes, such as `null`. `Reader.ReadArrayCB` and `Reader.ReadMapCB` report input that ends inside an item, or before the empty block that ends the array or map, as `io.ErrUnexpectedEOF`. `Reader.ReadBytes` and `Reader.ReadString` return `nil` and `""` when they fail instead of a partially read value.

## Matching Limit Errors

Every configurable limit violation wraps an exported sentinel, so callers can tell hostile input apart from other failures with `errors.Is`:

| Sentinel | Reported when |
| --- | --- |
| `avro.ErrMaxDepth` | recursive values nest deeper than `MaxDepth` (decoding and encoding) |
| `avro.ErrMaxSliceAllocSize` | an array holds more items than `MaxSliceAllocSize` |
| `avro.ErrMaxMapAllocSize` | a map holds more entries than `MaxMapAllocSize` |
| `avro.ErrMaxTotalItems` | the arrays and maps of a value hold more items together than `MaxTotalItems` |
| `avro.ErrMaxByteSliceSize` | a `bytes` or `string` value is longer than `MaxByteSliceSize` |
| `avro.ErrMaxValuesWithoutInput` | a value builds more values without reading input than `MaxValuesWithoutInput` |

An array or map count, or a fixed value, that cannot fit in the remaining input is reported like any other truncated input, with an error wrapping `io.ErrUnexpectedEOF`.

## Decoding untrusted OCF (Object Container Files)

An OCF file carries its own schema. Each `ocf.Decoder` parses it into a schema cache of its own and keeps the decoders it builds to itself, so a file cannot change how the rest of the program resolves type names, unless a shared cache is passed with `ocf.WithDecoderSchemaCache`.

OCF files contain a sequence of *blocks*. Each block declares its compressed size in a header, then carries a compressed payload (deflate, snappy, or zstandard) followed by a 16-byte sync marker. Two separate caps protect the decoder against hostile or corrupt input:

```go
dec, err := ocf.NewDecoder(
    untrustedReader,
    ocf.WithMaxBlockBytes(16 << 20),             // compressed cap, 16 MiB
    ocf.WithMaxDecompressedBlockBytes(64 << 20), // decompressed cap, 64 MiB
)
```

| Option | What it bounds | Defends against |
| --- | --- | --- |
| `WithMaxBlockBytes(n)` | the **compressed** block size declared in the block header, checked before any allocation | a header that claims a huge block (forced pre-allocation OOM) |
| `WithMaxDecompressedBlockBytes(n)` | the **decompressed** output produced by the codec | zip-bomb-style amplification (small block expands to gigabytes) |

Both caps default to unlimited for backward compatibility. **For untrusted input, both must be set.** A compressed cap alone is not sufficient: deflate, snappy, and zstandard all support amplification ratios well past 1000:1.

### Codec coverage

- **`null`** — no compression, no amplification. The decompressed cap is implicitly enforced by the compressed cap.
- **`deflate`** — the cap is enforced by a `LimitReader` wrapping `io.ReadAll`. Streams that would expand past the cap error out without growing the buffer further.
- **`snappy`** — the cap is checked against the varint length header *before* `snappy.Decode` allocates the destination buffer. A header claiming N bytes of decoded data is rejected when N exceeds the cap, or, with or without a cap, when the block is too small to hold that much.
- **`zstandard`** — for a decoder the library constructs itself, the cap is installed as `zstd.WithDecoderMaxMemory` at construction time, so an oversized frame is rejected *during* decoding before it is fully materialized. **A shared decoder supplied via `WithZStandardDecoder` does not get this protection:** the library cannot install `WithDecoderMaxMemory` on a decoder it does not own, so `DecodeAll` materializes the *entire* decompressed frame in memory and the OCF-level cap only rejects it afterwards. That post-decode check stops the oversized data from being *used*, but it does **not** prevent the allocation — a small block can still OOM the process. If you process untrusted input with a shared decoder, you **must** construct that decoder yourself with `zstd.WithDecoderMaxMemory` set, or simply not share a decoder.

### Reading OCF metadata (header)

The OCF header itself contains a `map<string, bytes>` of arbitrary metadata, parsed *before* any data block — and therefore before any of the block-level caps above can apply. It is bounded only by `MaxByteSliceSize` and `MaxMapAllocSize` from the value-decoder config. `MaxMapAllocSize` defaults to effectively unbounded (`1<<48` on 64-bit platforms). The header map is pre-allocated for at most 4096 entries when the file is read as a stream, and for no more entries than the remaining input can hold when its length is known, so a forged entry count alone no longer allocates ahead of the data, but a large header that really contains that many entries is still accepted. **For untrusted input you must** pass `WithDecoderConfig` a frozen `avro.Config` that sets `MaxMapAllocSize` (and `MaxByteSliceSize`) to sane values, in addition to the OCF-specific caps above.
