package avro_test

import (
	"bytes"
	"errors"
	"math/big"
	"strconv"
	"testing"
	"time"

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

func TestEncoder_RecordDefaults(t *testing.T) {
	defer ConfigTeardown()

	withDefault := func(def string) avro.Schema {
		schema, err := avro.ParseWithCache(`{"type":"record","name":"R","fields":[{"name":"f","type":["null","int","string"],"default":null},
			{"name":"s","type":"string","default":"`+def+`"}]}`, "", &avro.SchemaCache{})
		require.NoError(t, err)
		return schema
	}

	// Schemas that differ only in a default share a fingerprint, but not an encoder.
	for _, def := range []string{"a", "b"} {
		data, err := avro.Marshal(withDefault(def), struct{}{})
		require.NoError(t, err)
		assert.Equal(t, append([]byte{0x00, 0x02}, def...), data)
	}
}

func TestEncoder_NilWhereSchemaHasNoNull(t *testing.T) {
	defer ConfigTeardown()

	tests := []struct {
		name   string
		schema string
		v      any
	}{
		{name: "bytes decimal", schema: `{"type":"bytes","logicalType":"decimal","precision":4,"scale":2}`, v: map[string]*big.Rat{"k": nil}},
		{name: "fixed decimal", schema: `{"type":"fixed","name":"F","size":8,"logicalType":"decimal","precision":4,"scale":2}`, v: map[string]*big.Rat{"k": nil}},
		{name: "union branch", schema: `["null",{"type":"record","name":"R","fields":[]}]`, v: map[string]any{"k": map[string]any{"R": nil}}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := avro.Marshal(avro.MustParse(`{"type":"map","values":`+test.schema+`}`), test.v)
			assert.ErrorContains(t, err, "cannot encode nil")
		})
	}
}

func TestEncoder_DecimalNeedsBytesAndRat(t *testing.T) {
	defer ConfigTeardown()

	const decimal = `{"type":"bytes","logicalType":"decimal","precision":4,"scale":2}`
	tests := []struct {
		name   string
		schema string
		v      any
	}{
		{name: "time as a decimal", schema: decimal, v: time.Unix(1, 0)},
		{name: "rat as a string", schema: `"string"`, v: *big.NewRat(1, 2)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := avro.Marshal(avro.MustParse(test.schema), test.v)
			assert.ErrorContains(t, err, "is unsupported for Avro")
		})
	}
}
