<picture>
  <source media="(prefers-color-scheme: dark)" srcset="http://svg.wiersma.co.za/hamba/project?title=avro&tag=A%20fast%20Go%20avro%20codec&mode=dark">
  <source media="(prefers-color-scheme: light)" srcset="http://svg.wiersma.co.za/hamba/project?title=avro&tag=A%20fast%20Go%20avro%20codec">
  <img alt="Logo" src="http://svg.wiersma.co.za/hamba/project?title=avro&tag=A%20fast%20Go%20avro%20codec">
</picture>

[![Go Report Card](https://goreportcard.com/badge/github.com/iskorotkov/avro/v2)](https://goreportcard.com/report/github.com/iskorotkov/avro/v2)
[![Build Status](https://github.com/iskorotkov/avro/actions/workflows/test.yml/badge.svg)](https://github.com/iskorotkov/avro/actions)
[![Coverage Status](https://coveralls.io/repos/github/iskorotkov/avro/badge.svg?branch=main)](https://coveralls.io/github/iskorotkov/avro?branch=main)
[![Go Reference](https://pkg.go.dev/badge/github.com/iskorotkov/avro/v2.svg)](https://pkg.go.dev/github.com/iskorotkov/avro/v2)
[![GitHub release](https://img.shields.io/github/release/iskorotkov/avro.svg)](https://github.com/iskorotkov/avro/releases)
[![GitHub license](https://img.shields.io/badge/license-MIT-blue.svg)](https://raw.githubusercontent.com/iskorotkov/avro/master/LICENSE)

A fast Go avro codec

---

## Why this fork?

`hamba/avro` was archived in January 2026 and will receive no further updates or bug fixes. There is no other actively maintained Go Avro library that matches its performance. This fork exists to keep the library maintained, fix bugs, and improve it further.

Unresolved issues from hamba/avro are tracked in [ISSUES.md](./ISSUES.md).

## Changes since fork

- **Feature:** added Avro 1.12 nanosecond-precision timestamp logical types (`timestamp-nanos`, `local-timestamp-nanos`)
- **Bug fix:** timestamp encoders return an error when the value does not fit the `long` range of the schema precision instead of silently wrapping
- **Bug fix:** corrected `local-timestamp-*` decoding to reinterpret wall-clock components in the local zone instead of subtracting the zone offset, fixing values around DST transitions
- **Bug fix:** `time.Duration` values are now rejected for `local-timestamp-*` schemas instead of being silently encoded as raw nanoseconds
- **Bug fix:** registered missing logical types for local timestamps (`local-timestamp-millis`, `local-timestamp-micros`), which caused decoding errors
- **Bug fix:** a value read with a schema from `SchemaCompatibility.Resolve` is no longer decoded with the decoder of another writer whose schema differs only in which nested field has another type
- **Bug fix:** fixed enum type duplication in Go code generation (`avrogen`)
- **Security:** decoding rejects hostile payloads: nesting of recursive records is limited by the new `Config.MaxDepth` (default 10000, negative disables it, also applied when encoding, which rejects cyclic values), array and map counts are checked against the remaining input, or allocated in bounded chunks when its length is unknown, values built without reading input (nulls, empty records, field defaults) are limited by the new `Config.MaxValuesWithoutInput`, fixed values are checked against the remaining input before they are allocated, decoding stops at the first error, and skipped fields and `Reader.ReadNext` obey the same limits
- **Breaking:** a value that builds more than 1,048,576 values that take no bytes, such as nulls, empty records and field defaults, beyond four for each byte it reads now fails with `ErrMaxValuesWithoutInput` unless `Config.MaxValuesWithoutInput` is raised; `Reader.ReadNext` now keeps to `Config.MaxSliceAllocSize` and `Config.MaxMapAllocSize`, which it ignored; a field default is no longer left empty when it is longer than they allow
- **Breaking:** recursive data nested deeper than 10,000 levels, such as a long linked list, fails to decode and encode unless `Config.MaxDepth` is raised; text read into a `big.Rat` is limited to 10,000 bytes and an exponent of 1000; `ocf.NewEncoder` refuses to append to a file that ends inside a block, or whose schema differs from the given one and has field defaults of more than 4 KiB
- **Breaking:** a fixed value over 64 KiB (65,536 bytes) decoded into `any` or read with `Reader.ReadNext` is a `[]byte` instead of a `[n]byte`
- **Feature:** fixed values can be decoded into and encoded from `[]byte`; encoding fails when the length differs from the size of the fixed type
- **Feature:** `Config.MaxTotalItems` limits how many array items and map entries one decoded value holds together, over all of its arrays and maps
- **Bug fix:** `Unmarshal`, `Decoder.Decode` and `Reader.ReadNext` return an error wrapping `io.ErrUnexpectedEOF` when the input ends inside a value instead of silently returning a partially filled value; `Decoder.Decode` still returns `io.EOF` at a clean value boundary; `Reader.ReadBytes` and `Reader.ReadString` return `nil`/`""` when they fail, and `soe` `DecodeUnverified` fails with `io.ErrUnexpectedEOF` when the payload after the header is empty or truncated
- **Bug fix:** `Decoder.Decode` returns the error of its reader instead of `io.EOF` when reading fails between two values, and an OCF block that holds fewer values than it counts fails with an error wrapping `io.ErrUnexpectedEOF` instead of `io.EOF`
- **Bug fix:** an OCF decoder reads on after a block without values and reads values that take no bytes, such as records of nulls, up to `Config.MaxValuesWithoutInput`; a block that holds more data than the values it counts fails instead of being read as part of the next block, unless it counts none and is skipped
- **Bug fix:** a union branch index outside the `int` range fails with `unknown union type` on every decode path instead of being truncated to a valid branch; before, only `Reader.ReadNext` rejected it
- **Bug fix:** an enum symbol index outside the `int` range fails with `unknown enum symbol` on every decode path instead of being truncated to a valid symbol
- **Bug fix:** a `SchemaCompatibility` that is used for several checks or from several goroutines no longer reports incompatible schemas as compatible: checks that have not finished or have failed are not reused, and schemas that differ only in defaults or aliases are told apart
- **Security:** schemas are limited when parsed: names, field names, aliases and enum symbols to 1024 bytes, field defaults to 250,000 values over the whole schema, and the default of a fixed type over 4096 bytes to its exact length; a decimal with a precision above 1000 is read as its underlying type
- **Breaking:** an OCF decoder uses a schema cache of its own unless `ocf.WithDecoderSchemaCache` is given, instead of `avro.DefaultSchemaCache` (as does an encoder that appends to an existing file, for the types the file defines), and stops at the first value that fails to decode
- **Bug fix:** a union decoded into a struct that does not implement `UnionConverter`, or into a map of interfaces other than `any`, returns an error; type converters and `UnionConverter`s are not called after an error, and what a converter returns for a union must fit the field; schemas that differ only in field defaults no longer share an encoder; encoding a field left out of a struct writes a null default of a union of more than two types instead of panicking; an empty array or a null union replaces what a reused target held; a field skipped after schema resolution is read as its writer wrote it; appending to a slice returned for a `bytes` value no longer writes over later values; a `bytes` decimal decodes into a `big.Rat` held by value; `uint64` values of a fixed type can be encoded and decoded concurrently
- **Bug fix:** `SchemaCompatibility.Resolve` resolves schemas whose records contain themselves instead of overflowing the stack
- **Feature:** limit violations can be matched with `errors.Is` against the exported `ErrMaxDepth`, `ErrMaxSliceAllocSize`, `ErrMaxMapAllocSize`, `ErrMaxTotalItems`, `ErrMaxByteSliceSize` and `ErrMaxValuesWithoutInput`; an array or map count that cannot fit in the remaining input is reported as truncated input, wrapping `io.ErrUnexpectedEOF`
- **Go 1.26+ required:** minimum Go version raised to 1.26; codebase updated to use latest Go idioms
- **CI updated:** tested on Go 1.26 and 1.27; tools (golangci-lint, gotestsum) pinned via `go.mod` `tool` directive
- **19.5% decode speedup on internally used benchmark:** optimized inlining and bounds checks in number parsing; iskorotkov/avro now decodes at 118.6 ns/op vs hamba/avro's 147.3 ns/op (Apple M4 Pro, zero allocations)

## How to migrate from hamba/avro?

Rewrite the imports in your Go files from hamba/avro to this library:

```sh
grep -rl --include='*.go' 'github.com/hamba/avro/v2' . | xargs perl -pi -e 's#github\.com/hamba/avro/v2#github.com/iskorotkov/avro/v2#g'
go get github.com/iskorotkov/avro/v2@latest
go mod tidy
```

<details>
<summary>Fallback: <code>replace</code> directive, when a dependency you cannot change imports hamba/avro</summary>

Run these commands in your module:

```sh
go mod edit \
  -require=github.com/iskorotkov/avro/v2@v2.36.1-0.20261230105117-fa8b32921da6 \
  -replace=github.com/hamba/avro/v2=github.com/iskorotkov/avro/v2@latest
go mod tidy
```

They replace hamba/avro with the latest release of this library. `go mod tidy` writes the number of that release into your `go.mod`, so run them again to update.

It has limits:

- It works for the root `avro` package only. The `ocf`, `soe`, `registry` and `gen` packages import the root package by this library's path, so code that uses them through a replacement does not compile.
- The `-require` version is needed because `go mod tidy` also loads the tests of the root package, which import this library by its own path. It has to differ from the replacement, or `go mod tidy` fails with "used for two different module paths". If your own code imports this library too, it uses the `-require` version.

</details>

## Overview

Install with:

```shell
go get github.com/iskorotkov/avro/v2
```

**Note:** This project has renamed the default branch from `master` to `main`. You will need to update your local environment.

## Usage

```go
type SimpleRecord struct {
	A int64  `avro:"a"`
	B string `avro:"b"`
}

schema, err := avro.Parse(`{
    "type": "record",
    "name": "simple",
    "namespace": "org.iskorotkov.avro",
    "fields" : [
        {"name": "a", "type": "long"},
        {"name": "b", "type": "string"}
    ]
}`)
if err != nil {
	log.Fatal(err)
}

in := SimpleRecord{A: 27, B: "foo"}

data, err := avro.Marshal(schema, in)
if err != nil {
	log.Fatal(err)
}

fmt.Println(data)
// Outputs: [54 6 102 111 111]

out := SimpleRecord{}
err = avro.Unmarshal(schema, data, &out)
if err != nil {
	log.Fatal(err)
}

fmt.Println(out)
// Outputs: {27 foo}
```

More examples in the [godoc](https://pkg.go.dev/github.com/iskorotkov/avro/v2).

### Types Conversions

| Avro                          | Go Struct                                                  | Go Interface             |
| ----------------------------- | ---------------------------------------------------------- | ------------------------ |
| `null`                        | `nil`                                                      | `nil`                    |
| `boolean`                     | `bool`                                                     | `bool`                   |
| `bytes`                       | `[]byte`                                                   | `[]byte`                 |
| `float`                       | `float32`                                                  | `float32`                |
| `double`                      | `float64`                                                  | `float64`                |
| `long`                        | `int`\*, `int64`, `uint32`\**                              | `int`, `int64`, `uint32` |
| `int`                         | `int`\*, `int32`, `int16`, `int8`, `uint8`\**, `uint16`\** | `int`, `uint8`, `uint16` |
| `fixed`                       | `uint64`                                                   | `uint64`                 |
| `string`                      | `string`                                                   | `string`                 |
| `array`                       | `[]T`                                                      | `[]any`                  |
| `enum`                        | `string`                                                   | `string`                 |
| `fixed`                       | `[n]byte`                                                  | `[n]byte`                |
| `fixed`                       | `[]byte`                                                   | `[]byte`                 |
| `map`                         | `map[string]T{}`                                           | `map[string]any`         |
| `record`                      | `struct`                                                   | `map[string]any`         |
| `union`                       | *see below*                                                | *see below*              |
| `int.date`                    | `time.Time`                                                | `time.Time`              |
| `int.time-millis`             | `time.Duration`                                            | `time.Duration`          |
| `long.time-micros`            | `time.Duration`                                            | `time.Duration`          |
| `long.timestamp-millis`       | `time.Time`                                                | `time.Time`              |
| `long.timestamp-micros`       | `time.Time`                                                | `time.Time`              |
| `long.timestamp-nanos`        | `time.Time`                                                | `time.Time`              |
| `long.local-timestamp-millis` | `time.Time`                                                | `time.Time`              |
| `long.local-timestamp-micros` | `time.Time`                                                | `time.Time`              |
| `long.local-timestamp-nanos`  | `time.Time`                                                | `time.Time`              |
| `bytes.decimal`               | `*big.Rat`                                                 | `*big.Rat`               |
| `fixed.decimal`               | `*big.Rat`                                                 | `*big.Rat`               |
| `string.uuid`                 | `string`                                                   | `string`                 |

\* Please note that the size of the Go type `int` is platform dependent. Decoding an Avro `long` into a Go `int` is
only allowed on 64-bit platforms and will result in an error on 32-bit platforms. Similarly, be careful when encoding a
Go `int` using Avro `int` on a 64-bit platform, as that can result in an integer overflow causing misinterpretation of
the data.

\** Please note that when the Go type is an unsigned integer care must be taken to ensure that information is not lost
when converting between the Avro type and Go type. For example, storing a *negative* number in Avro of `int = -100`
would be interpreted as `uint16 = 65,436` in Go. Another example would be storing numbers in Avro `int = 256` that
are larger than the Go type `uint8 = 0`.

Decoded into `any`, a `fixed` is a `[n]byte` up to 64 KiB and a `[]byte` above that.

#### Unions

The following union types are accepted: `map[string]any`, `*T` and `any`.

* **map[string]any:** If the union value is `nil`, a `nil` map will be en/decoded.
When a non-`nil` union value is encountered, a single key is en/decoded. The key is the avro
type name, or schema full name in the case of a named schema (enum, fixed or record).
* ***T:** This is allowed in a "nullable" union. A nullable union is defined as a two schema union,
with one of the types being `null` (ie. `["null", "string"]` or `["string", "null"]`), in this case
a `*T` is allowed, with `T` matching the conversion table above. In the case of a slice, the slice can be used
directly.
* ***struct{}:** implementing the `UnionConverter` interface:

```go
// UnionConverter to handle Avro Union's in a type-safe way
type UnionConverter interface {
    // FromAny payload decode into any of the mentioned types in the Union.
    FromAny(payload any) error
    // ToAny from the Union struct
    ToAny() (any, error)
}

// for example:
const Schema = `{"name": "Payload", "type": "record", "fields": [{"name": "union", "type": ["int", {"type": "record", "name": "test", "fields" : [{"name": "a", "type": "long"}, {"name": "b", "type": "string"}]}]}]}`

type Payload struct {
    Union *UnionRecord `avro:"union"`
}

type UnionRecord struct {
    Int  *int
    Test *TestRecord
}

func (u *UnionRecord) ToAny() (any, error) {
    if u.Int != nil {
        return u.Int, nil
    } else if u.Test != nil {
        return u.Test, nil
    }

    return nil, errors.New("no value to encode")
}

func (u *UnionRecord) FromAny(payload any) error {
    switch t := payload.(type) {
    case int:
        u.Int = &t
    case TestRecord:
        u.Test = &t
    default:
        return errors.New("unknown type during decode of union")
    }

    return nil
}

type TestRecord struct {
    A int64  `avro:"a"`
    B string `avro:"b"`
}
```

Note due to way Go checks if some type implements these interface, the type used *must* be a pointer as the interface methods *must*
be implemented with pointer receivers.

* **any:** An `interface` can be provided and the type or name resolved. Primitive types
are pre-registered, but named types, maps and slices will need to be registered with the `Register` function.
In the case of arrays and maps the enclosed schema type or name is postfix to the type with a `:` separator,
e.g `"map:string"`. Behavior when a type cannot be resolved will depend on your chosen configuation options:
 	* !Config.UnionResolutionError && !Config.PartialUnionTypeResolution: the map type above is used
 	* Config.UnionResolutionError && !Config.PartialUnionTypeResolution: an error is returned
 	* !Config.UnionResolutionError && Config.PartialUnionTypeResolution: any registered type will get resolved while any unregistered type will fallback to the map type above.
 	* Config.UnionResolutionError && !Config.PartialUnionTypeResolution: any registered type will get resolved while any unregistered type will return an error.

#### TextMarshaler and TextUnmarshaler

The interfaces `TextMarshaler` and `TextUnmarshaler` are supported for a `string` schema type. The object will
be tested first for implementation of these interfaces, in the case of a `string` schema, before trying regular
encoding and decoding.

Enums may also implement `TextMarshaler` and `TextUnmarshaler`, and must resolve to valid symbols in the given enum schema.

#### Identical Underlying Types

One type can be [ConvertibleTo](https://go.dev/ref/spec#Conversions) another type if they have identical underlying types.
A non-native type is allowed to be used if it can be convertible to *time.Time*, *big.Rat* or *avro.LogicalDuration* for the particular of *LogicalTypes*.

Ex.: `type Timestamp time.Time`

#### Custom Type Conversion

In case of incompatible types, custom type conversion functions can be registered with the `RegisterTypeConverters` function.
This requires the use of `map[string]any` or `[]any`.
The type conversion for encoding will receive the original value that is to be encoded, and must return a data type that is compatible with the schema, as specified in the table above.
The type conversion for decoding will receive the decoded value with a data type that is compatible with the schema, and its return value will be used as the final decoded value.

#### Untrusted Input

When processing untrusted Avro data, it is important to configure protection against Denial of Service (DoS) attacks. The library provides these configuration options to limit resource allocation:

- `Config.MaxByteSliceSize` - Restricts the maximum size of `bytes` and `string` types (default: `1MiB`)
- `Config.MaxSliceAllocSize` - Limits the number of items of each array (default: unlimited)
- `Config.MaxMapAllocSize` - Limits the number of entries of each map (default: unlimited)
- `Config.MaxTotalItems` - Limits the number of array items and map entries in one decoded value together (default: unlimited)
- `Config.MaxDepth` - Limits how deeply recursive records (such as linked lists and trees) nest when decoding and encoding, where every ten arrays, maps, unions or other records in between count as one more level (default: `10000`, negative disables)
- `Config.MaxValuesWithoutInput` - Limits the values that take no bytes, such as nulls, empty records and field defaults, that one decoded value builds; each byte the value has read allows four more, and an array item that takes no bytes counts at least 16 times (default: `1048576`, negative disables)

Independently of these options, array and map counts must fit in the remaining input when it is known (byte slices, `bytes.Reader`, `bytes.Buffer`, `strings.Reader`), with other readers allocation grows in chunks as items are decoded, and a fixed value must fit in the remaining input before it is allocated.

`MaxTotalItems` and `MaxValuesWithoutInput` are budgets per decoded value: all arrays and maps inside one value, including field defaults and skipped fields that are not skipped by their size in bytes, share them, and the budget is reset for the next value, except that values without input keep counting over successive values that take no bytes, for array items that take no bytes, and in an OCF file beyond 512 for each value.

For comprehensive security considerations and configuration requirements, please refer to [SECURITY.md](SECURITY.md).

## Benchmark

Benchmark source code can be found at: [https://github.com/iskorotkov/avro-benchmarks](https://github.com/iskorotkov/avro-benchmarks)

```go
goos: darwin
goarch: arm64
pkg: github.com/iskorotkov/avro-benchmarks
cpu: Apple M4 Pro
BenchmarkGoAvroDecode-12                 1248079               960.1 ns/op           418 B/op         27 allocs/op
BenchmarkGoAvroEncode-12                  941415              1310 ns/op             877 B/op         63 allocs/op
BenchmarkGoGenAvroDecode-12              2594593               466.0 ns/op           320 B/op         11 allocs/op
BenchmarkGoGenAvroEncode-12              5187818               229.2 ns/op           240 B/op          3 allocs/op
BenchmarkHambaDecode-12                  8118740               147.3 ns/op            47 B/op          0 allocs/op
BenchmarkHambaEncode-12                  8540484               139.7 ns/op           112 B/op          1 allocs/op
BenchmarkHeetchDecode-12                   96644             12441 ns/op           37773 B/op        385 allocs/op
BenchmarkHeetchEncode-12                 5392798               221.5 ns/op           384 B/op          5 allocs/op
BenchmarkIskorotkovDecode-12            10105106               118.6 ns/op            47 B/op          0 allocs/op
BenchmarkIskorotkovEncode-12             8573349               139.3 ns/op           112 B/op          1 allocs/op
BenchmarkLinkedinDecode-12               1882018               637.8 ns/op          1688 B/op         35 allocs/op
BenchmarkLinkedinEncode-12               4127374               288.0 ns/op           248 B/op          5 allocs/op
```

Always benchmark with your own workload. The result depends heavily on the data input.

## Command-line tools

The module ships two command-line tools: [`avrogen`](#go-structs-generation) generates Go structs from schemas and
[`avrosv`](#avrosv) validates schemas. Both support `--help` and `--version`. Install them in one of these ways.

As a Go tool pinned in your `go.mod` (Go 1.24+), so everyone on the project runs the same version:

```shell
go get -tool github.com/iskorotkov/avro/v2/cmd/avrogen@<version>
go tool avrogen --version
```

With `go install`, which puts the binary in `$(go env GOPATH)/bin`:

```shell
go install github.com/iskorotkov/avro/v2/cmd/avrogen@<version>
```

As a prebuilt binary, without a Go toolchain (for example in CI). Releases after v2.35.0 have an archive for each tool
named `<tool>_<os>_<arch>.tar.gz` (`.zip` on Windows), for Linux (`386`, `amd64`, `armv7`, `arm64`, `ppc64le`,
`s390x`), macOS (`amd64`, `arm64`) and Windows (`386`, `amd64`), plus a `checksums.txt`:

```shell
curl -fsSL https://github.com/iskorotkov/avro/releases/latest/download/avrogen_linux_amd64.tar.gz | tar -xz avrogen
./avrogen --version
```

Replace `avrogen` with `avrosv` (or the other way round) in any of the commands above to get the other tool.

## Go structs generation

Go structs can be generated for you from the schema. The types generated follow the same logic in [types conversions](#types-conversions)
You can use the avrogen command line tool to generate the structs, or use it as a lib in internal commands, it's the `gen` package.

Install the struct generator as described in [Command-line tools](#command-line-tools).

Example usage assuming there's a valid schema in `in.avsc`:

```shell
avrogen -pkg avro -o bla.go -tags json:snake,yaml:upper-camel in.avsc
```

**Tip:** Omit `-o FILE` to dump the generated Go structs to stdout instead of a file.

Check the options and usage with `-h`:

```shell
avrogen -h
```

### Custom logical type mapping with avrogen

You can register custom logical type mappings to be used during code generation.

The format of a custom logical type mapper is `avroLogicalType,goType[,importPath]`. For example,
to map the logical type `uuid` to the Go type `github.com/google/uuid.UUID`, you would use:

```shell
avrogen -pkg avro -o bla.go -logical-type uuid,uuid.UUID,github.com/google/uuid in.avsc
```

If the type you are mapping to is a built-in Go type (e.g., `string`, `int`, etc.), you can omit the import path element in the mapping definition:

```shell
avrogen -pkg avro -o bla.go -logical-type date,int32 in.avsc
```

If you intend to use multiple custom logical type mappings, you can specify the `-logicaltype` flag multiple times.

### Field type overrides

You can override the generated Go type of a specific field, identified by its record's full name and field
name, without editing the schema. The format is `record.field,goType[,importPath]`, and you can specify
`-fieldtype` multiple times, omitting the import path for built-in Go types:

```shell
avrogen -pkg avro -o bla.go -fieldtype a.b.test.someBytes,json.RawMessage,encoding/json in.avsc
```

A union field receives the override type verbatim, so a nullable field needs an explicit `*` in the Go type
(e.g. `*json.RawMessage`).

## Avro schema validation

### avrosv

A small Avro schema validation command-line utility is also available. This simple tool leverages the
schema parsing functionality of the library, showing validation errors or optionally dumping parsed
schemas to the console. It can be used in CI/CD pipelines to validate schema changes in a repository.

Install the Avro schema validator as described in [Command-line tools](#command-line-tools).

Example usage assuming there's a valid schema in `in.avsc` (exit status code is `0`):

```shell
avrosv in.avsc
```

An invalid schema will result in a diagnostic output and a non-zero exit status code:

```shell
avrosv bad-default-schema.avsc; echo $?
Error: avro: invalid default for field someString. <nil> not a string
2
```

Schemas referencing other schemas can also be validated by providing all of them (schemas are parsed in order):

```shell
avrosv base-schema.avsc schema-withref.avsc
```

Check the options and usage with `-h`:

```shell
avrosv -h
```

### Name Validation

Avro names are validated according to the
[Avro specification](https://avro.apache.org/docs/1.11.1/specification/#names).

However, the official Java library does not validate said names accordingly, resulting to some files out in the wild
to have invalid names. Thus, this library has a configuration option to allow for these invalid names to be parsed.

```go
avro.SkipNameValidation = true
```

Note that this variable is global, so ideally you'd need to unset it after you're done with the invalid schema.

## Go Version Support

This library supports the last two versions of Go. While the minimum Go version is
not guaranteed to increase along side Go, it may jump from time to time to support
additional features. This will be not be considered a breaking change.

## Who uses this library?

* [Apache Arrow for Go](https://github.com/apache/arrow-go)
* [confluent-kafka-go](https://github.com/confluentinc/confluent-kafka-go)
* [pulsar-client-go](https://github.com/apache/pulsar-client-go)

Create a GitHub Issue if you use this library and want to be included in this list!
