package avro

import (
	"encoding/binary"
	"hash"
)

// CRC64Size is the size of an Avro CRC-64 checksum in bytes.
const CRC64Size = 8

// CRC64Empty is the Avro CRC-64 checksum of empty data.
const CRC64Empty = 0xc15d213aa4d7a795

// CRC64ByteOrder denotes how an Avro CRC-64 checksum is encoded into bytes.
type CRC64ByteOrder int

// CRC64ByteOrder constants.
const (
	CRC64LittleEndian CRC64ByteOrder = iota
	CRC64BigEndian
)

// NewCRC64 creates a new hash.Hash64 computing the Avro CRC-64 checksum.
// Its Sum method will lay the value out in big-endian byte order.
// See https://avro.apache.org/docs/current/spec.html#schema_fingerprints for information.
func NewCRC64() hash.Hash64 {
	return newCRC64Digest(CRC64BigEndian)
}

// NewCRC64WithByteOrder creates a new hash.Hash64 computing the Avro CRC-64
// checksum. Its Sum method will lay the value out in specified byte order.
func NewCRC64WithByteOrder(byteOrder CRC64ByteOrder) hash.Hash64 {
	return newCRC64Digest(byteOrder)
}

// SumCRC64 returns the Avro CRC-64 checksum of the data, in big-endian byte order.
func SumCRC64(data []byte) [CRC64Size]byte {
	return SumCRC64WithByteOrder(data, CRC64BigEndian)
}

// SumCRC64WithByteOrder returns the Avro CRC-64 checksum of the data, in
// specified byte order.
func SumCRC64WithByteOrder(data []byte, byteOrder CRC64ByteOrder) [CRC64Size]byte {
	d := newCRC64Digest(byteOrder)
	_, _ = d.Write(data)
	return d.sumBytes()
}

var crc64Table = makeCRC64Table()

type crc64Digest struct {
	crc       uint64
	byteOrder CRC64ByteOrder
}

func newCRC64Digest(byteOrder CRC64ByteOrder) *crc64Digest {
	return &crc64Digest{crc: CRC64Empty, byteOrder: byteOrder}
}

func (d *crc64Digest) Size() int {
	return CRC64Size
}

func (d *crc64Digest) BlockSize() int {
	return 1
}

func (d *crc64Digest) Reset() {
	d.crc = CRC64Empty
}

func (d *crc64Digest) Write(p []byte) (int, error) {
	for _, b := range p {
		d.crc = (d.crc >> 8) ^ crc64Table[byte(d.crc)^b]
	}
	return len(p), nil
}

func (d *crc64Digest) Sum64() uint64 {
	return d.crc
}

func (d *crc64Digest) Sum(in []byte) []byte {
	b := d.sumBytes()
	return append(in, b[:]...)
}

func (d *crc64Digest) sumBytes() [CRC64Size]byte {
	var b [CRC64Size]byte
	switch d.byteOrder {
	case CRC64LittleEndian:
		binary.LittleEndian.PutUint64(b[:], d.crc)
	case CRC64BigEndian:
		binary.BigEndian.PutUint64(b[:], d.crc)
	default:
		panic("avro: unknown crc64 byte order")
	}
	return b
}

func makeCRC64Table() *[256]uint64 {
	t := new([256]uint64)
	for i := range t {
		fp := uint64(i)
		for range 8 {
			fp = (fp >> 1) ^ (CRC64Empty & -(fp & 1))
		}
		t[i] = fp
	}
	return t
}
