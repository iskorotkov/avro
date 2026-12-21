package avro

import (
	"hash"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var crc64Tests = []struct {
	name string
	in   string
	sum  uint64
	be   []byte
	le   []byte
}{
	{
		name: "empty",
		in:   ``,
		sum:  13933329357911598997,
		be:   []byte{0xc1, 0x5d, 0x21, 0x3a, 0xa4, 0xd7, 0xa7, 0x95},
		le:   []byte{0x95, 0xa7, 0xd7, 0xa4, 0x3a, 0x21, 0x5d, 0xc1},
	},
	{
		name: "primitive",
		in:   `"null"`,
		sum:  7195948357588979594,
		be:   []byte{0x63, 0xdd, 0x24, 0xe7, 0xcc, 0x25, 0x8f, 0x8a},
		le:   []byte{0x8a, 0x8f, 0x25, 0xcc, 0xe7, 0x24, 0xdd, 0x63},
	},
	{
		name: "fixed",
		in:   `{"name":"foo","type":"fixed","size":15}`,
		sum:  1756455273707447556,
		be:   []byte{0x18, 0x60, 0x2e, 0xc3, 0xed, 0x31, 0xa5, 0x04},
		le:   []byte{0x04, 0xa5, 0x31, 0xed, 0xc3, 0x2e, 0x60, 0x18},
	},
	{
		name: "record",
		in:   `{"name":"foo","type":"record","fields":[{"name":"f1","type":"boolean"}]}`,
		sum:  7843277075252814651,
		be:   []byte{0x6c, 0xd8, 0xea, 0xf1, 0xc9, 0x68, 0xa3, 0x3b},
		le:   []byte{0x3b, 0xa3, 0x68, 0xc9, 0xf1, 0xea, 0xd8, 0x6c},
	},
}

func TestSumCRC64(t *testing.T) {
	for _, test := range crc64Tests {
		t.Run(test.name, func(t *testing.T) {
			got := SumCRC64([]byte(test.in))

			assert.Equal(t, test.be, got[:])
		})
	}
}

func TestSumCRC64WithByteOrder(t *testing.T) {
	for _, test := range crc64Tests {
		t.Run(test.name, func(t *testing.T) {
			be := SumCRC64WithByteOrder([]byte(test.in), CRC64BigEndian)
			le := SumCRC64WithByteOrder([]byte(test.in), CRC64LittleEndian)

			assert.Equal(t, test.be, be[:])
			assert.Equal(t, test.le, le[:])
		})
	}
}

func TestSumCRC64WithByteOrder_UnknownByteOrder(t *testing.T) {
	assert.Panics(t, func() {
		SumCRC64WithByteOrder(nil, CRC64ByteOrder(2))
	})
}

func TestNewCRC64(t *testing.T) {
	for _, test := range crc64Tests {
		t.Run(test.name, func(t *testing.T) {
			h := writeCRC64(t, NewCRC64(), test.in)

			assert.Equal(t, test.sum, h.Sum64())
			assert.Equal(t, test.be, h.Sum(nil))
			assert.Equal(t, CRC64Size, h.Size())
			assert.Equal(t, 1, h.BlockSize())
		})
	}
}

func TestNewCRC64WithByteOrder(t *testing.T) {
	for _, test := range crc64Tests {
		t.Run(test.name, func(t *testing.T) {
			be := writeCRC64(t, NewCRC64WithByteOrder(CRC64BigEndian), test.in)
			le := writeCRC64(t, NewCRC64WithByteOrder(CRC64LittleEndian), test.in)

			assert.Equal(t, test.be, be.Sum(nil))
			assert.Equal(t, test.le, le.Sum(nil))
		})
	}
}

func TestCRC64Digest_Reset(t *testing.T) {
	h := writeCRC64(t, NewCRC64(), `"null"`)

	h.Reset()

	assert.Equal(t, uint64(CRC64Empty), h.Sum64())
}

func writeCRC64(t *testing.T, h hash.Hash64, in string) hash.Hash64 {
	t.Helper()

	n, err := h.Write([]byte(in))
	require.NoError(t, err)
	require.Equal(t, len(in), n)

	return h
}
