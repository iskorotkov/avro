package avro

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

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
