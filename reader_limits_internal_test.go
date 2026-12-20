package avro

import (
	"bytes"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/assert"
)

func TestReader_AllocItems(t *testing.T) {
	input := make([]byte, 16)

	tests := []struct {
		name        string
		reader      *Reader
		left        int
		minWireSize int
		want        int
	}{
		{name: "count backed by input of known length", reader: NewReader(nil, 0).Reset(input), left: 10_000, minWireSize: 1, want: 10_000},
		{name: "count backed by a reader of known length", reader: NewReader(bytes.NewReader(input), 8), left: 10_000, minWireSize: 1, want: 10_000},
		{name: "items that take no bytes", reader: NewReader(nil, 0).Reset(input), left: 10_000, minWireSize: 0, want: 512},
		{name: "stream of unknown length", reader: NewReader(iotest.OneByteReader(bytes.NewReader(input)), 8), left: 10_000, minWireSize: 1, want: 512},
		{name: "fewer items left than a chunk", reader: NewReader(iotest.OneByteReader(bytes.NewReader(input)), 8), left: 3, minWireSize: 1, want: 3},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.want, test.reader.allocItems(test.left, 512, test.minWireSize))
		})
	}
}

func TestPreallocItems(t *testing.T) {
	tests := []struct {
		name     string
		elemSize uintptr
		want     int
	}{
		{name: "zero-size items", elemSize: 0, want: maxBlockPrealloc},
		{name: "one-byte items", elemSize: 1, want: maxBlockPrealloc},
		{name: "items limited by bytes", elemSize: 512, want: 2048},
		{name: "items larger than the byte cap", elemSize: 2 << 20, want: 1},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.want, preallocItems(test.elemSize))
		})
	}
}
