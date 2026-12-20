package avro_test

import (
	"bytes"
	"errors"
	"strconv"
	"testing"

	"github.com/iskorotkov/avro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewEncoder_SchemaError(t *testing.T) {
	defer ConfigTeardown()

	schema := "{}"
	_, err := avro.NewEncoder(schema, nil)

	assert.Error(t, err)
}

func TestEncoder_EncodeUnsupportedType(t *testing.T) {
	defer ConfigTeardown()

	schema := avro.NewPrimitiveSchema(avro.Type("test"), nil)
	buf := bytes.NewBuffer([]byte{})
	enc := avro.NewEncoderForSchema(schema, buf)

	err := enc.Encode(true)

	assert.Error(t, err)
}

func TestMarshal(t *testing.T) {
	defer ConfigTeardown()

	schema := avro.MustParse("boolean")

	b, err := avro.Marshal(schema, true)

	require.NoError(t, err)
	assert.Equal(t, []byte{0x01}, b)
}

func TestMarshal_Error(t *testing.T) {
	defer ConfigTeardown()

	schema := avro.MustParse("int")

	_, err := avro.Marshal(schema, true)

	assert.Error(t, err)
}

// countedKey counts the map keys an encoder writes, so a test can tell whether encoding went on after an error.
type countedKey struct {
	id    int
	calls *int
}

func (k countedKey) MarshalText() ([]byte, error) {
	*k.calls++
	return []byte(strconv.Itoa(k.id)), nil
}

type countedAppendKey struct {
	id    int
	calls *int
}

func (k countedAppendKey) AppendText(b []byte) ([]byte, error) {
	*k.calls++
	return strconv.AppendInt(b, int64(k.id), 10), nil
}

type countedRecord struct {
	X int `avro:"x"`
}

// failingText fails to encode and counts each try.
type failingText struct {
	calls *int
}

func (f failingText) MarshalText() ([]byte, error) {
	*f.calls++
	return nil, errors.New("cannot encode")
}

func TestMarshal_StopsAtTheFirstError(t *testing.T) {
	// Every item fails to encode, and each try is counted, so an encoder that stopped tried once.
	const record = `{"type":"record","name":"R","fields":[{"name":"x","type":"int"}]}`

	tests := []struct {
		name   string
		cfg    avro.Config
		schema string
		value  func(calls *int) any
	}{
		{
			name:   "array in blocks of one item",
			cfg:    avro.Config{BlockLength: 1},
			schema: `{"type":"array","items":"string"}`,
			value:  func(calls *int) any { return []failingText{{calls}, {calls}} },
		},
		{
			name:   "map with string keys",
			schema: `{"type":"map","values":"string"}`,
			value:  func(calls *int) any { return map[string]failingText{"a": {calls}, "b": {calls}} },
		},
		{
			// A nil pointer to a record fails to encode, so a stopped encoder writes one key.
			name:   "map with text marshaler keys",
			schema: `{"type":"map","values":` + record + `}`,
			value: func(calls *int) any {
				return map[countedKey]*countedRecord{{1, calls}: nil, {2, calls}: nil}
			},
		},
		{
			name:   "map with text appender keys",
			schema: `{"type":"map","values":` + record + `}`,
			value: func(calls *int) any {
				return map[countedAppendKey]*countedRecord{{1, calls}: nil, {2, calls}: nil}
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var calls int

			_, err := test.cfg.Freeze().Marshal(avro.MustParse(test.schema), test.value(&calls))

			require.Error(t, err)
			assert.Equal(t, 1, calls)
		})
	}
}
