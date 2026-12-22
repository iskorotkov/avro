package avro_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/iskorotkov/avro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// parseAlone parses schema apart from the types other tests define.
func parseAlone(schema string) (avro.Schema, error) {
	return avro.ParseWithCache(schema, "", &avro.SchemaCache{})
}

// numbered repeats format for the numbers below n, separated by commas.
func numbered(n int, format string) string {
	list := make([]string, n)
	for i := range list {
		list[i] = fmt.Sprintf(format, i)
	}
	return strings.Join(list, ",")
}

func TestParse_LimitsWhatDefaultsHold(t *testing.T) {
	// Each level holds the one below twice, and every record is filled in from the defaults of its fields.
	doubled := func(levels int) string {
		fields := []string{`{"name":"f0","type":{"type":"record","name":"L0","fields":[{"name":"v","type":"int","default":1}]}}`}
		for i := 1; i <= levels; i++ {
			below := fmt.Sprintf(`"L%d"`, i-1)
			fields = append(fields, fmt.Sprintf(`{"name":"f%d","type":{"type":"record","name":"L%[1]d","fields":[{"name":"a","type":%s,"default":{}},{"name":"b","type":%[2]s,"default":{}}]}}`, i, below))
		}
		return strings.Join(fields, ",")
	}
	wide := func(width, uses int) string {
		inner := numbered(width, `{"name":"v%d","type":"int","default":1}`)
		return `{"name":"f","type":{"type":"record","name":"W","fields":[` + inner + `]}},` + numbered(uses, `{"name":"f%d","type":"W","default":{}}`)
	}
	longDefault := func(length, uses int) string {
		return `{"name":"f","type":{"type":"array","items":{"type":"record","name":"L","fields":[{"name":"s","type":"string","default":"` +
			strings.Repeat("s", length) + `"}]}},"default":[{}` + strings.Repeat(`,{}`, uses-1) + `]}`
	}
	symbols := func(n, items int) string {
		def := strings.TrimSuffix(strings.Repeat(`"s0",`, items), ",")
		return `{"name":"f","type":{"type":"array","items":{"type":"enum","name":"E","symbols":[` + numbered(n, `"s%d"`) + `]}},"default":[` + def + `]}`
	}
	fixed := func(size int, def string) string {
		return fmt.Sprintf(`{"name":"f","type":{"type":"fixed","name":"F","size":%d},"default":"%s"}`, size, def)
	}

	tests := []struct {
		name    string
		field   string
		wantErr string
	}{
		{name: "record that holds itself", field: `{"name":"f","type":"R","default":{}}`, wantErr: "invalid default"},
		{name: "array of the record it belongs to", field: `{"name":"f","type":{"type":"array","items":"R"},"default":[{}]}`, wantErr: "invalid default"},
		{name: "records doubled a few times", field: doubled(8)},
		{name: "records doubled many times", field: doubled(40), wantErr: "more than 250000 values"},
		{name: "wide record filled in by many fields", field: wide(1000, 1000), wantErr: "more than 250000 values"},
		{name: "wide record filled in by a few fields", field: wide(100, 100)},
		{name: "many items looked up in many symbols", field: symbols(16_000, 500), wantErr: "more than 250000 values"},
		{name: "a few items looked up in many symbols", field: symbols(1000, 50)},
		{name: "long default filled in many times", field: longDefault(100_000, 1000), wantErr: "more than 250000 values"},
		{name: "long default filled in a few times", field: longDefault(100_000, 10)},
		{name: "many short defaults of a small fixed", field: `{"name":"f","type":{"type":"array","items":{"type":"fixed","name":"F","size":4096}},"default":["a"` + strings.Repeat(`,"a"`, 1000) + `]}`, wantErr: "more than 250000 values"},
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

func TestNewField_LeavesDefaultUnchanged(t *testing.T) {
	schema, err := parseAlone(`{"type":"record","name":"R","fields":[{"name":"a","type":"int","default":1}]}`)
	require.NoError(t, err)
	items := []any{map[string]any{}}

	field, err := avro.NewField("f", avro.NewArraySchema(schema), avro.WithDefault(items))

	require.NoError(t, err)
	assert.Equal(t, []any{map[string]any{}}, items)
	assert.Equal(t, []any{map[string]any{"a": 1}}, field.Default())
}

func TestNewEnumSchema_LimitsSymbolLength(t *testing.T) {
	_, err := avro.NewEnumSchema("E", "", []string{strings.Repeat("s", 1024)})
	require.NoError(t, err)

	_, err = avro.NewEnumSchema("E", "", []string{strings.Repeat("s", 1025)})
	assert.ErrorContains(t, err, "symbol is longer than 1024 bytes")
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

func TestParse_IgnoresDecimalOfHugePrecision(t *testing.T) {
	tests := []struct {
		precision int
		want      bool
	}{
		{precision: 1000, want: true},
		{precision: 1001, want: false},
	}

	for _, test := range tests {
		t.Run(fmt.Sprint(test.precision), func(t *testing.T) {
			schema, err := parseAlone(fmt.Sprintf(`{"type":"bytes","logicalType":"decimal","precision":%d,"scale":2}`, test.precision))

			require.NoError(t, err)
			assert.Equal(t, test.want, schema.(*avro.PrimitiveSchema).Logical() != nil)
		})
	}
}

func TestSchema_StringIsCanonicalAndLinear(t *testing.T) {
	const everyType = `{"name":"a.R","type":"record","fields":[` +
		`{"name":"none","type":{"name":"a.E","type":"error","fields":[]}},` +
		`{"name":"enum","type":{"name":"a.S","type":"enum","symbols":["X","Y"]}},` +
		`{"name":"many","type":{"type":"array","items":{"type":"map","values":["null","a.R",{"name":"a.F","type":"fixed","size":2}]}}},` +
		`{"name":"int","type":"int"}]}`
	schema, err := parseAlone(everyType)
	require.NoError(t, err)
	assert.Equal(t, everyType, schema.String())

	list := func(n int, format string) string {
		parts := make([]string, n)
		for i := range parts {
			parts[i] = fmt.Sprintf(format, i)
		}
		return strings.Join(parts, ",")
	}
	nested := `"int"`
	for i := range 1000 {
		nested = fmt.Sprintf(`{"name":"R%d","type":"record","fields":[{"name":"a","type":%s}]}`, i, nested)
	}
	tests := []struct {
		name   string
		schema string
	}{
		{name: "nested records", schema: nested},
		{name: "nested arrays", schema: wrapSchema(2000, `{"type":"array","items":`, `"int"`)},
		{name: "nested maps", schema: wrapSchema(2000, `{"type":"map","values":`, `"int"`)},
		{name: "wide record", schema: `{"name":"R","type":"record","fields":[` + list(2000, `{"name":"f%d","type":"int"}`) + `]}`},
		{name: "wide enum", schema: `{"name":"E","type":"enum","symbols":[` + list(2000, `"S%d"`) + `]}`},
		{name: "wide union", schema: `[` + list(2000, `{"name":"F%d","type":"fixed","size":1}`) + `]`},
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

func TestParse_IgnoresDecimalOfNoBytes(t *testing.T) {
	schema, err := parseAlone(`{"type":"fixed","name":"F","size":0,"logicalType":"decimal","precision":1000,"scale":1000}`)

	require.NoError(t, err)
	assert.Nil(t, schema.(*avro.FixedSchema).Logical())
}

func TestParse_CountsFieldNamesOfFilledDefaults(t *testing.T) {
	fields := func(n int, schema string) string {
		all := make([]string, n)
		for i := range all {
			all[i] = fmt.Sprintf(schema, i)
		}
		return strings.Join(all, ",")
	}
	// Each of the uses fills in a field whose name counts as 64 values.
	schema := func(uses int) string {
		held := `{"type":"record","name":"R","fields":[{"name":"` + strings.Repeat("n", 1024) + `","type":"int","default":1}]}`
		return `{"type":"record","name":"T","fields":[{"name":"r","type":` + held + `},` + fields(uses, `{"name":"f%d","type":"R","default":{}}`) + `]}`
	}

	_, err := parseAlone(schema(3000))
	require.NoError(t, err)

	_, err = parseAlone(schema(5000))
	assert.ErrorContains(t, err, "hold more than 250000 values")
}

func TestParse_DropsDefaultsOfUnknownFields(t *testing.T) {
	schema, err := parseAlone(`{"type":"record","name":"T","fields":[{"name":"f","type":{"type":"record","name":"R","fields":[{"name":"a","type":"int"}]},"default":{"a":1,"b":"unknown"}}]}`)
	require.NoError(t, err)

	assert.Equal(t, map[string]any{"a": 1}, schema.(*avro.RecordSchema).Fields()[0].Default())
}
