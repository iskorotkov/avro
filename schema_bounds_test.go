package avro_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/iskorotkov/avro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParse_LimitsWhatDefaultsHold(t *testing.T) {
	// Each level holds the one below twice, and every record is filled in from the defaults of its fields.
	doubled := func(levels int) string {
		fields := `{"name":"f0","type":{"type":"record","name":"L0","fields":[{"name":"v","type":"int","default":1}]}}`
		for i := 1; i <= levels; i++ {
			fields += fmt.Sprintf(`,{"name":"f%d","type":{"type":"record","name":"L%[1]d","fields":[{"name":"a","type":"L%d","default":{}},{"name":"b","type":"L%[2]d","default":{}}]}}`, i, i-1)
		}
		return fields
	}
	filledBy := func(uses int, inner string) string {
		return `{"name":"f","type":{"type":"record","name":"W","fields":[` + inner + `]}},` + numbered(uses, `{"name":"f%d","type":"W","default":{}}`)
	}
	repeated := func(n int, def, items string) string {
		return `{"name":"f","type":` + arrayOf(items) + `,"default":[` + strings.TrimSuffix(strings.Repeat(def+",", n), ",") + `]}`
	}
	enum := func(symbols int) string {
		return `{"type":"enum","name":"E","symbols":[` + numbered(symbols, `"s%d"`) + `]}`
	}
	fixed := func(size int, def string) string {
		return fmt.Sprintf(`{"name":"f","type":{"type":"fixed","name":"F","size":%d},"default":"%s"}`, size, def)
	}
	longDefault := `{"type":"record","name":"L","fields":[{"name":"s","type":"string","default":"` + strings.Repeat("s", 100_000) + `"}]}`
	longName := `{"name":"` + strings.Repeat("n", 1024) + `","type":"int","default":1}`
	const tooMany = "more than 250000 values"

	tests := []struct {
		name    string
		field   string
		wantErr string
	}{
		{name: "record that holds itself", field: `{"name":"f","type":"R","default":{}}`, wantErr: "invalid default"},
		{name: "array of the record it belongs to", field: repeated(1, `{}`, `"R"`), wantErr: "invalid default"},
		{name: "records doubled a few times", field: doubled(8)},
		{name: "records doubled many times", field: doubled(40), wantErr: tooMany},
		{name: "wide record filled in by a few fields", field: filledBy(100, numbered(100, `{"name":"v%d","type":"int","default":1}`))},
		{name: "wide record filled in by many fields", field: filledBy(1000, numbered(1000, `{"name":"v%d","type":"int","default":1}`)), wantErr: tooMany},
		{name: "long field name filled in a few times", field: filledBy(3000, longName)},
		{name: "long field name filled in many times", field: filledBy(5000, longName), wantErr: tooMany},
		{name: "a few items looked up in many symbols", field: repeated(50, `"s0"`, enum(1000))},
		{name: "many items looked up in many symbols", field: repeated(500, `"s0"`, enum(16_000)), wantErr: tooMany},
		{name: "long default filled in a few times", field: repeated(10, `{}`, longDefault)},
		{name: "long default filled in many times", field: repeated(1000, `{}`, longDefault), wantErr: tooMany},
		{name: "many short defaults of a small fixed", field: repeated(1000, `"a"`, `{"type":"fixed","name":"F","size":4096}`), wantErr: tooMany},
		{name: "short default of a small fixed", field: fixed(4096, "a")},
		{name: "short default of a large fixed", field: fixed(4097, "a"), wantErr: "invalid default"},
		{name: "whole default of a large fixed", field: fixed(4097, strings.Repeat("a", 4097))},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := parseAlone(`{"type":"record","name":"R","fields":[` + test.field + `]}`)

			if test.wantErr == "" {
				require.NoError(t, err)
				return
			}
			assert.ErrorContains(t, err, test.wantErr)
		})
	}
}

func TestParse_LimitsNameLength(t *testing.T) {
	name := func(length int) string { return strings.Repeat("n", length) }

	tests := []struct {
		name    string
		schema  string
		wantErr string
	}{
		{name: "longest name", schema: `{"type":"fixed","size":1,"name":"` + name(1024) + `"}`},
		{name: "longer name", schema: `{"type":"fixed","size":1,"name":"` + name(1025) + `"}`, wantErr: "name is longer than 1024 bytes"},
		{name: "longer with its namespace", schema: `{"type":"fixed","size":1,"name":"nn","namespace":"` + name(1022) + `"}`, wantErr: "name is longer than 1024 bytes"},
		{name: "longer alias", schema: `{"type":"fixed","size":1,"name":"n","aliases":["` + name(1025) + `"]}`, wantErr: "alias is longer than 1024 bytes"},
		{name: "longer field name", schema: `{"type":"record","name":"n","fields":[{"name":"` + name(1025) + `","type":"int"}]}`, wantErr: "field name is longer than 1024 bytes"},
		{name: "longer field alias", schema: `{"type":"record","name":"n","fields":[{"name":"f","type":"int","aliases":["` + name(1025) + `"]}]}`, wantErr: "field name is longer than 1024 bytes"},
		{name: "longest symbol", schema: `{"type":"enum","name":"E","symbols":["` + name(1024) + `"]}`},
		{name: "longer symbol", schema: `{"type":"enum","name":"E","symbols":["` + name(1025) + `"]}`, wantErr: "symbol is longer than 1024 bytes"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := parseAlone(test.schema)

			if test.wantErr == "" {
				require.NoError(t, err)
				return
			}
			assert.ErrorContains(t, err, test.wantErr)
		})
	}
}

func TestParse_IgnoresDecimalOutOfRange(t *testing.T) {
	tests := []struct {
		name   string
		schema string
		want   bool
	}{
		{name: "largest precision", schema: `{"type":"bytes","logicalType":"decimal","precision":1000,"scale":2}`, want: true},
		{name: "larger precision", schema: `{"type":"bytes","logicalType":"decimal","precision":1001,"scale":2}`},
		{name: "fixed of no bytes", schema: `{"type":"fixed","name":"F","size":0,"logicalType":"decimal","precision":1000,"scale":1000}`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema, err := parseAlone(test.schema)

			require.NoError(t, err)
			assert.Equal(t, test.want, schema.(avro.LogicalTypeSchema).Logical() != nil)
		})
	}
}

func TestNewField_LeavesDefaultUnchanged(t *testing.T) {
	schema, err := parseAlone(`{"type":"record","name":"R","fields":[{"name":"a","type":"int","default":1}]}`)
	require.NoError(t, err)
	items := []any{map[string]any{}}

	field, err := avro.NewField("f", avro.NewArraySchema(schema), avro.WithDefault(items))

	require.NoError(t, err)
	assert.Equal(t, []any{map[string]any{}}, items)
	assert.Equal(t, []any{map[string]any{"a": 1}}, field.Default())
}

func TestParse_DropsDefaultsOfUnknownFields(t *testing.T) {
	schema, err := parseAlone(`{"type":"record","name":"T","fields":[{"name":"f","type":{"type":"record","name":"R","fields":[{"name":"a","type":"int"}]},"default":{"a":1,"b":"unknown"}}]}`)
	require.NoError(t, err)

	assert.Equal(t, map[string]any{"a": 1}, schema.(*avro.RecordSchema).Fields()[0].Default())
}

func TestSchema_StringIsCanonicalAndLinear(t *testing.T) {
	const everyType = `{"name":"a.R","type":"record","fields":[` +
		`{"name":"none","type":{"name":"a.E","type":"error","fields":[]}},` +
		`{"name":"enum","type":{"name":"a.S","type":"enum","symbols":["X","Y"]}},` +
		`{"name":"many","type":{"type":"array","items":{"type":"map","values":["null","a.R",{"name":"a.F","type":"fixed","size":2}]}}},` +
		`{"name":"int","type":"int"}]}`
	nested := `"int"`
	for i := range 1000 {
		nested = fmt.Sprintf(`{"name":"R%d","type":"record","fields":[{"name":"a","type":%s}]}`, i, nested)
	}
	const levels = 2000

	tests := []struct {
		name   string
		schema string
	}{
		{name: "every type", schema: everyType},
		{name: "nested records", schema: nested},
		{name: "nested arrays", schema: strings.Repeat(`{"type":"array","items":`, levels) + `"int"` + strings.Repeat("}", levels)},
		{name: "nested maps", schema: strings.Repeat(`{"type":"map","values":`, levels) + `"int"` + strings.Repeat("}", levels)},
		{name: "wide record", schema: `{"name":"R","type":"record","fields":[` + numbered(2000, `{"name":"f%d","type":"int"}`) + `]}`},
		{name: "wide enum", schema: `{"name":"E","type":"enum","symbols":[` + numbered(2000, `"S%d"`) + `]}`},
		{name: "wide union", schema: `[` + numbered(2000, `{"name":"F%d","type":"fixed","size":1}`) + `]`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema, err := parseAlone(test.schema)
			require.NoError(t, err)

			var got string
			allocated := allocatedBytes(func() { got = schema.String() })

			assert.Equal(t, test.schema, got)
			assert.Less(t, allocated, uint64(20*len(got)))
		})
	}
}
