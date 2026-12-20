package avro_test

import (
	"io"
	"testing"

	"github.com/iskorotkov/avro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func fuzzTargets() map[string]fuzzTarget {
	return map[string]fuzzTarget{"record": fuzzRecordTarget(), "recursive": fuzzTreeTarget()}
}

func TestDecoder_EveryTruncationReturnsUnexpectedEOF(t *testing.T) {
	defer ConfigTeardown()

	for name, target := range fuzzTargets() {
		t.Run(name, func(t *testing.T) {
			for _, seed := range target.seeds {
				data, err := avro.Marshal(target.schema, seed)
				require.NoError(t, err)

				// An empty input ends cleanly before the value, so truncations start at one byte.
				for n := 1; n < len(data); n++ {
					for _, o := range decodeAllWays(avro.DefaultConfig, target.schema, target.newTyped, data[:n]) {
						assert.ErrorIsf(t, o.err, io.ErrUnexpectedEOF, "prefix of %d/%d bytes decoded by %s", n, len(data), o.way)
						assert.NotErrorIsf(t, o.err, io.EOF, "prefix of %d/%d bytes decoded by %s", n, len(data), o.way)
					}
				}
			}
		})
	}
}

func TestDecoder_EveryCorruptedByteDecodesAlikeEveryWay(t *testing.T) {
	defer ConfigTeardown()

	for name, target := range fuzzTargets() {
		t.Run(name, func(t *testing.T) {
			for _, seed := range target.seeds {
				data, err := avro.Marshal(target.schema, seed)
				require.NoError(t, err)

				for i, b := range data {
					// 0x06 is one past the last union branch and enum symbol, 0x7e far past them, and 0x80 and 0xff continue a varint.
					for _, corrupted := range []byte{0x00, 0x06, 0x7e, 0x7f, 0x80, 0xff, b ^ 0x01} {
						mutated := append([]byte(nil), data...)
						mutated[i] = corrupted
						checkDecodeAgreement(t, avro.DefaultConfig, target, decodeAllWays(avro.DefaultConfig, target.schema, target.newTyped, mutated))
					}
				}
			}
		})
	}
}
