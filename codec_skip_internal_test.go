package avro

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestCreateSkipDecoder_UnsupportedType(t *testing.T) {
	schema := NewPrimitiveSchema(Type("test"), nil)

	dec := createSkipDecoder(schema, map[Schema]ValDecoder{})

	assert.IsType(t, &errorDecoder{}, dec)
}
