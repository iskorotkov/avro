package avro_test

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/big"
	"strings"
	"sync"
	"testing"

	"github.com/iskorotkov/avro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// wrapSchema nests schema in levels types that open leads into, and closes them.
func wrapSchema(levels int, open, schema string) string {
	return strings.Repeat(open, levels) + schema + strings.Repeat("}", levels)
}

func TestEncoderDecoder_MaxDepthCountsContainersBetweenRecords(t *testing.T) {
	defer ConfigTeardown()

	// A record that holds itself below 25 arrays or maps counts as three levels.
	const containers = 25
	tests := []struct {
		name  string
		field string
		// open leads to the one node below, which is empty, and end closes what surrounds it.
		open, end []byte
	}{
		{
			name:  "arrays",
			field: wrapSchema(containers, `{"type":"array","items":`, `"N"`),
			open:  bytes.Repeat([]byte{0x02}, containers),
			end:   bytes.Repeat([]byte{0x00}, containers),
		},
		{
			name:  "maps",
			field: wrapSchema(containers, `{"type":"map","values":`, `"N"`),
			open:  bytes.Repeat([]byte{0x02, 0x02, 'k'}, containers),
			end:   bytes.Repeat([]byte{0x00}, containers),
		},
	}
	limits := []struct {
		depth   int
		wantErr error
	}{
		{depth: 6},
		{depth: 5, wantErr: avro.ErrMaxDepth},
	}

	for _, test := range tests {
		for _, limit := range limits {
			t.Run(fmt.Sprintf("%s within %d levels", test.name, limit.depth), func(t *testing.T) {
				schema := avro.MustParse(`{"type":"record","name":"N","fields":[{"name":"f","type":` + test.field + `}]}`)
				data := bytes.Join([][]byte{test.open, {0x00}, test.end}, nil)
				api := avro.Config{MaxDepth: limit.depth}.Freeze()

				var value any
				require.NoError(t, avro.Unmarshal(schema, data, &value))
				_, encodeErr := api.Marshal(schema, value)

				outcomes := append(decodeAllWays(api, schema, newAny, data), decodeOutcome{way: "encode", err: encodeErr})
				for _, o := range outcomes {
					assert.ErrorIs(t, o.err, limit.wantErr, o.way)
				}
			})
		}
	}
}

func TestDecoder_BuildsEachDecoderOnce(t *testing.T) {
	defer ConfigTeardown()

	fields := func(n int, typ string) string {
		list := make([]string, n)
		for i := range list {
			list[i] = fmt.Sprintf(`{"name":"f%d","type":%s}`, i, typ)
		}
		return strings.Join(list, ",")
	}
	wide := `{"type":"record","name":"Wide","fields":[` + fields(200, `"int"`) + `]}`
	nested := `"int"`
	for i := range 300 {
		nested = fmt.Sprintf(`{"type":"record","name":"R%d","fields":[{"name":"a","type":%s}]}`, i, nested)
	}

	tests := []struct {
		name   string
		schema string
		data   []byte
		v      any
		max    uint64
	}{
		{
			name:   "union branch chosen by many items",
			schema: `{"type":"array","items":["null",{"type":"record","name":"R","fields":[{"name":"n","type":{"type":"array","items":` + wide + `}}]}]}`,
			data:   append(append(avro.EncodeIntToBytes(500), bytes.Repeat([]byte{0x02, 0x00}, 500)...), 0x00),
			v:      new(any),
			max:    2 << 20,
		},
		{
			name:   "record skipped by many fields",
			schema: `{"type":"record","name":"S","fields":[{"name":"first","type":` + wide + `},` + fields(200, `"Wide"`) + `]}`,
			data:   make([]byte, 201*200),
			v:      &struct{}{},
			max:    300 << 10,
		},
		{
			name:   "records nested in one another",
			schema: nested,
			data:   []byte{0x02},
			v:      new(any),
			max:    2 << 20,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema := avro.MustParse(test.schema)

			allocated := allocatedBytes(func() {
				require.NoError(t, avro.Unmarshal(schema, test.data, test.v))
			})

			assert.Less(t, allocated, test.max)
		})
	}
}

func TestDecoder_EmptyItemsCountTheirMemory(t *testing.T) {
	defer ConfigTeardown()

	// Each empty record counts as 16 values, or as one for each 16 bytes of the type that holds it if those are more.
	schema := avro.MustParse(`{"type":"array","items":{"type":"record","name":"E","fields":[]}}`)
	data := append(avro.EncodeIntToBytes(50), 0x00)
	api := avro.Config{MaxValuesWithoutInput: 1000}.Freeze()

	tests := []struct {
		name    string
		v       any
		wantErr error
	}{
		{name: "small items", v: new([]struct{ A int64 })},
		{name: "large items", v: new([]struct{ A [1000]byte }), wantErr: avro.ErrMaxValuesWithoutInput},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.ErrorIs(t, api.Unmarshal(schema, data, test.v), test.wantErr)
		})
	}
}

func TestDecoder_ValuesOfNoBytesEnd(t *testing.T) {
	defer ConfigTeardown()

	schema := avro.MustParse(`"null"`)
	api := avro.Config{MaxValuesWithoutInput: 100}.Freeze()
	dec := api.NewDecoder(schema, bytes.NewReader([]byte{0x00}))
	r := avro.NewReader(nil, 0, avro.WithReaderConfig(api)).Reset([]byte{0x00})

	tests := []struct {
		name   string
		decode func() error
	}{
		{name: "Decoder", decode: func() error { return dec.Decode(new(any)) }},
		{name: "ReadNext", decode: func() error { r.ReadNext(schema); return r.Error }},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			for range 100 {
				require.NoError(t, test.decode())
			}
			assert.ErrorIs(t, test.decode(), avro.ErrMaxValuesWithoutInput)
		})
	}
}

func TestReader_ResetStartsFreshBudget(t *testing.T) {
	defer ConfigTeardown()

	schema := avro.MustParse(`"null"`)
	r := avro.NewReader(nil, 0, avro.WithReaderConfig(avro.Config{MaxValuesWithoutInput: 2}.Freeze()))
	for range 10 {
		r.Reset([]byte{0x00}).ReadNext(schema)
		require.NoError(t, r.Error)
	}
}

func TestDecoder_ErrorNamesOnlyInnermostContainers(t *testing.T) {
	defer ConfigTeardown()

	const levels = 500
	tests := []struct {
		name    string
		schema  string
		open    []byte
		context string
	}{
		{name: "arrays", schema: `{"type":"array","items":`, open: []byte{0x02}, context: "reading []interface {}: "},
		{name: "maps", schema: `{"type":"map","values":`, open: []byte{0x02, 0x00}, context: "reading map[string]interface {}: "},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema := avro.MustParse(wrapSchema(levels, test.schema, `{"type":"record","name":"Leaf","fields":[{"name":"b","type":"boolean"}]}`))

			err := avro.Unmarshal(schema, append(bytes.Repeat(test.open, levels), 0x05), new(any))

			require.Error(t, err)
			assert.Equal(t, 31, strings.Count(err.Error(), test.context))
			assert.ErrorContains(t, err, test.context+"map[string]interface {}: avro: ")
		})
	}
}

func TestDecoder_NullLeavesReusedSliceEmpty(t *testing.T) {
	defer ConfigTeardown()

	schema := avro.MustParse(`["null","bytes"]`)
	got := []byte{1, 2, 3}

	require.NoError(t, avro.Unmarshal(schema, []byte{0x00}, &got))

	assert.Nil(t, got)
	assert.Zero(t, len(got))
}

func TestDecoder_UnionIntoPlainStructIsUnsupported(t *testing.T) {
	defer ConfigTeardown()

	type inner struct{ A, B int64 }
	type outer struct {
		Before int64
		Inner  inner
	}
	const record = `{"type":"record","name":"I","fields":[{"name":"A","type":"long"},{"name":"B","type":"long"}]}`
	tests := []struct {
		name  string
		union string
		data  []byte
	}{
		{name: "nullable", union: `["null",` + record + `]`, data: []byte{0x02, 0x02, 0x04}},
		{name: "null", union: `["null",` + record + `]`, data: []byte{0x00}},
		{name: "several types", union: `["null","int",` + record + `]`, data: []byte{0x04, 0x02, 0x04}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := outer{Before: 7, Inner: inner{A: 8, B: 9}}
			want := got
			schema := avro.MustParse(recordOfFields(`{"name":"Inner","type":` + test.union + `}`))

			err := avro.Unmarshal(schema, append([]byte{0x02}, test.data...), &got)

			assert.ErrorContains(t, err, "unsupported for Avro union")
			assert.Equal(t, want, got)
		})
	}
}

func TestDecoder_DecimalHeldByValue(t *testing.T) {
	defer ConfigTeardown()

	type held struct {
		D     big.Rat `avro:"d"`
		After int64
	}
	schema := avro.MustParse(recordOfFields(`{"name":"d","type":{"type":"bytes","logicalType":"decimal","precision":4,"scale":2}}`))
	got := held{After: 7}

	require.NoError(t, avro.Unmarshal(schema, []byte{0x02, 0x04, 0x87, 0x78}, &got))
	assert.Zero(t, got.D.Cmp(big.NewRat(-7714, 25)))
	assert.Equal(t, int64(7), got.After)

	require.Error(t, avro.Unmarshal(schema, []byte{0x02, 0x04, 0x01}, &got))
	assert.Zero(t, got.D.Cmp(big.NewRat(-7714, 25)))
}

func TestEncoderDecoder_FixedUint64IsConcurrent(t *testing.T) {
	defer ConfigTeardown()

	schema := avro.MustParse(`{"type":"fixed","name":"F","size":8}`)

	var wg sync.WaitGroup
	for i := range uint64(4) {
		wg.Go(func() {
			want := i * 0x0101010101010101
			for range 2000 {
				data, err := avro.Marshal(schema, want)
				var got uint64
				if !assert.NoError(t, err) || !assert.Equal(t, binary.BigEndian.AppendUint64(nil, want), data) ||
					!assert.NoError(t, avro.Unmarshal(schema, data, &got)) || !assert.Equal(t, want, got) {
					return
				}
			}
		})
	}
	wg.Wait()
}
