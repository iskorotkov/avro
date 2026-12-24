package avro_test

import (
	"bytes"
	"errors"
	"fmt"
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

func TestMarshal_StopsAtTheFirstError(t *testing.T) {
	defer ConfigTeardown()

	const record = `{"type":"record","name":"R","fields":[{"name":"a","type":"string"},{"name":"b","type":"string"}]}`
	type item struct {
		A failingText `avro:"a"`
		B failingText `avro:"b"`
	}

	tests := []struct {
		name   string
		schema string
		value  func(calls *int) any
	}{
		{name: "record", schema: record, value: func(calls *int) any { return item{A: failingText{calls}, B: failingText{calls}} }},
		{name: "generic record", schema: record, value: func(calls *int) any { return map[string]any{"a": failingText{calls}, "b": failingText{calls}} }},
		{name: "array", schema: arrayOf(`"string"`), value: func(calls *int) any { return []failingText{{calls}, {calls}} }},
		{name: "map with string keys", schema: mapOf(`"string"`), value: func(calls *int) any { return map[string]failingText{"a": {calls}, "b": {calls}} }},
		// A nil pointer to a record fails to encode after its key is counted.
		{name: "map with text marshaler keys", schema: mapOf(record), value: func(calls *int) any { return map[countedKey]*item{{1, calls}: nil, {2, calls}: nil} }},
		{name: "map with text appender keys", schema: mapOf(record), value: func(calls *int) any { return map[countedAppendKey]*item{{1, calls}: nil, {2, calls}: nil} }},
	}

	for _, test := range tests {
		for _, blockLength := range []int{1, 2} {
			t.Run(fmt.Sprintf("%s in blocks of %d", test.name, blockLength), func(t *testing.T) {
				var calls int

				_, err := avro.Config{BlockLength: blockLength}.Freeze().Marshal(avro.MustParse(test.schema), test.value(&calls))

				require.Error(t, err)
				assert.Equal(t, 1, calls)
			})
		}
	}
}

func TestMarshal_RejectsUnsupportedValues(t *testing.T) {
	defer ConfigTeardown()

	type tree struct {
		Kids []map[string]int `avro:"kids"`
	}
	const (
		bytesDecimal = `{"type":"bytes","logicalType":"decimal","precision":4,"scale":2}`
		fixedDecimal = `{"type":"fixed","name":"F","size":8,"logicalType":"decimal","precision":4,"scale":2}`
	)
	tests := []struct {
		name    string
		schema  string
		v       any
		wantErr string
	}{
		{name: "nil bytes decimal", schema: mapOf(bytesDecimal), v: map[string]*big.Rat{"k": nil}, wantErr: "cannot encode nil"},
		{name: "nil fixed decimal", schema: mapOf(fixedDecimal), v: map[string]*big.Rat{"k": nil}, wantErr: "cannot encode nil"},
		{name: "nil record in a union", schema: mapOf(`["null",{"type":"record","name":"R","fields":[]}]`), v: map[string]any{"k": map[string]any{"R": nil}}, wantErr: "cannot encode nil"},
		{name: "time as a decimal", schema: bytesDecimal, v: time.Unix(1, 0), wantErr: "is unsupported for Avro"},
		{name: "rat as a string", schema: `"string"`, v: *big.NewRat(1, 2), wantErr: "is unsupported for Avro"},
		{name: "map as a record at the nesting limit", schema: `{"type":"record","name":"T","fields":[{"name":"kids","type":{"type":"array","items":"T"}}]}`, v: tree{Kids: []map[string]int{{}}}, wantErr: "map[string]int is unsupported for avro record"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := avro.Config{MaxDepth: 1}.Freeze().Marshal(avro.MustParse(test.schema), test.v)

			assert.ErrorContains(t, err, test.wantErr)
		})
	}
}

func TestMarshal_SchemasThatDifferInADefault(t *testing.T) {
	defer ConfigTeardown()

	for _, def := range []string{"a", "b"} {
		schema, err := parseAlone(`{"type":"record","name":"R","fields":[{"name":"f","type":["null","int","string"],"default":null},{"name":"s","type":"string","default":"` + def + `"}]}`)
		require.NoError(t, err)

		data, err := avro.Marshal(schema, struct{}{})

		require.NoError(t, err)
		assert.Equal(t, append([]byte{0x00, 0x02}, def...), data)
	}
}

// failingText fails to encode and counts each try.
type failingText struct{ calls *int }

func (f failingText) MarshalText() ([]byte, error) {
	*f.calls++
	return nil, errors.New("cannot encode")
}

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
