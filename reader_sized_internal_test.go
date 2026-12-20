package avro

import (
	"bytes"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

type inMemoryStub struct{ io.Reader }

func (inMemoryStub) Len() int  { return 3 }
func (inMemoryStub) InMemory() {}

type lenOnlyStub struct{ io.Reader }

func (lenOnlyStub) Len() int { return 3 }

func TestSizedReader(t *testing.T) {
	tests := []struct {
		name string
		r    io.Reader
		want bool
	}{
		{name: "bytes reader", r: bytes.NewReader(nil), want: true},
		{name: "bytes buffer", r: &bytes.Buffer{}, want: true},
		{name: "strings reader", r: strings.NewReader(""), want: true},
		{name: "in-memory reader of this module", r: inMemoryStub{}, want: true},
		{name: "reader with only a length", r: lenOnlyStub{}, want: false},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := sizedReader(test.r)

			assert.Equal(t, test.want, got != nil)
		})
	}
}
