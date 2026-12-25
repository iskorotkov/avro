package ocf

import (
	"bytes"
	"compress/flate"
	"math/rand"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestZstdEncodeDecodeLowEntropyLong(t *testing.T) {
	input := makeTestData(8762, func() byte { return 'a' })

	verifyZstdEncodeDecode(t, input)
}

func TestZstdEncodeDecodeLowEntropyShort(t *testing.T) {
	input := makeTestData(7, func() byte { return 'a' })

	verifyZstdEncodeDecode(t, input)
}

func TestZstdEncodeDecodeHighEntropyLong(t *testing.T) {
	input := makeTestData(8762, func() byte { return byte(rand.Uint32()) })

	verifyZstdEncodeDecode(t, input)
}

func TestZstdEncodeDecodeHighEntropyShort(t *testing.T) {
	input := makeTestData(7, func() byte { return byte(rand.Uint32()) })

	verifyZstdEncodeDecode(t, input)
}

func TestDeflateEncodeMatchesFreshWriter(t *testing.T) {
	var wg sync.WaitGroup
	for level := flate.HuffmanOnly; level <= flate.BestCompression; level++ {
		codec, err := resolveCodec(Deflate, codecOptions{DeflateCompressionLevel: level})
		require.NoError(t, err)

		inputs := [][]byte{
			makeTestData(8762, func() byte { return 'a' }),
			nil,
			makeTestData(8762, func() byte { return byte(rand.Uint32()) }),
			makeTestData(7, func() byte { return 'b' }),
			makeTestData(70_000, func() byte { return byte(rand.Uint32() % 4) }),
		}
		for range 2 {
			wg.Go(func() {
				var got [][]byte
				for _, input := range inputs {
					got = append(got, codec.Encode(input))
				}
				for i, input := range inputs {
					var want bytes.Buffer
					w, err := flate.NewWriter(&want, level)
					if !assert.NoError(t, err) {
						return
					}
					_, _ = w.Write(input)
					_ = w.Close()
					assert.Equal(t, want.Bytes(), got[i], "level %d, input %d", level, i)
				}
			})
		}
	}
	wg.Wait()
}

func BenchmarkDeflateEncode(b *testing.B) {
	input := makeTestData(8762, func() byte { return byte(rand.Uint32() % 16) })

	codec, err := resolveCodec(Deflate, codecOptions{DeflateCompressionLevel: flate.DefaultCompression})
	require.NoError(b, err)

	b.ReportAllocs()

	for b.Loop() {
		codec.Encode(input)
	}
}

/*
benchmark results always creating a new zstd encoder/decoder

goos: linux
goarch: amd64
pkg: github.com/iskorotkov/avro/v2/ocf
cpu: AMD Ryzen 5 3550H with Radeon Vega Mobile Gfx


BenchmarkZstdEncodeDecodeLowEntropyLong
BenchmarkZstdEncodeDecodeLowEntropyLong-8    	     289	   3523847 ns/op	10891887 B/op	      40 allocs/op
BenchmarkZstdEncodeDecodeHighEntropyLong
BenchmarkZstdEncodeDecodeHighEntropyLong-8   	     298	   3390952 ns/op	10894703 B/op	      40 allocs/op


benchmark results reusing an existing zstd encoder/decoder

BenchmarkZstdEncodeDecodeLowEntropyLong
BenchmarkZstdEncodeDecodeLowEntropyLong-8    	   55628	     22883 ns/op	   19220 B/op	       2 allocs/op
BenchmarkZstdEncodeDecodeHighEntropyLong
BenchmarkZstdEncodeDecodeHighEntropyLong-8   	   47652	     25064 ns/op	   31553 B/op	       3 allocs/op
*/

func BenchmarkZstdEncodeDecodeLowEntropyLong(b *testing.B) {
	input := makeTestData(8762, func() byte { return 'a' })

	codec, err := resolveCodec(ZStandard, codecOptions{})
	require.NoError(b, err)

	b.ReportAllocs()

	for b.Loop() {
		compressed := codec.Encode(input)
		_, decodeErr := codec.Decode(compressed)
		require.NoError(b, decodeErr)
	}
}

func BenchmarkZstdEncodeDecodeHighEntropyLong(b *testing.B) {
	input := makeTestData(8762, func() byte { return byte(rand.Uint32()) })

	codec, err := resolveCodec(ZStandard, codecOptions{})
	require.NoError(b, err)

	b.ReportAllocs()

	for b.Loop() {
		compressed := codec.Encode(input)
		_, decodeErr := codec.Decode(compressed)
		require.NoError(b, decodeErr)
	}
}

func verifyZstdEncodeDecode(t *testing.T, input []byte) {
	codec, err := resolveCodec(ZStandard, codecOptions{})
	require.NoError(t, err)

	compressed := codec.Encode(input)
	actual, decodeErr := codec.Decode(compressed)

	require.NoError(t, decodeErr)
	assert.Equal(t, input, actual)
}

func makeTestData(length int, charMaker func() byte) []byte {
	input := make([]byte, length)
	for i := range length {
		input[i] = charMaker()
	}
	return input
}
