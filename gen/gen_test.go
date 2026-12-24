package gen_test

import (
	"bytes"
	"flag"
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/iskorotkov/avro/v2"
	"github.com/iskorotkov/avro/v2/gen"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/tools/imports"
)

var update = flag.Bool("update", false, "Update golden files")

func TestStruct_InvalidSchemaYieldsErr(t *testing.T) {
	err := gen.Struct(`asd`, &bytes.Buffer{}, gen.Config{})

	assert.Error(t, err)
}

func TestStruct_NonRecordSchemasAreNotSupported(t *testing.T) {
	err := gen.Struct(`{"type": "string"}`, &bytes.Buffer{}, gen.Config{})

	require.Error(t, err)
	assert.Contains(t, strings.ToLower(err.Error()), "only")
	assert.Contains(t, strings.ToLower(err.Error()), "record schema")
}

func TestStruct_AvroStyleCannotBeOverridden(t *testing.T) {
	schema := `{
  "type": "record",
  "name": "test",
  "fields": [
    { "name": "someString", "type": "string" }
  ]
}`
	gc := gen.Config{
		PackageName: "Something",
		Tags: map[string]gen.TagStyle{
			"avro": gen.Kebab,
		},
	}

	_, lines := generate(t, schema, gc)

	for _, expected := range []string{
		"package something",
		"type Test struct {",
		"SomeString string `avro:\"someString\"`",
		"}",
	} {
		assert.Contains(t, lines, expected, "avro tags should not be configurable, they need to match the schema")
	}
}

func TestStruct_HandlesGoInitialisms(t *testing.T) {
	schema := `{
  "type": "record",
  "name": "httpRecord",
  "fields": [
    { "name": "someString", "type": "string" }
  ]
}`
	gc := gen.Config{
		PackageName: "Something",
	}

	_, lines := generate(t, schema, gc)

	assert.Contains(t, lines, "type HTTPRecord struct {")
}

func TestStruct_MultilineDoc(t *testing.T) {
	schema := `{
  "type": "record",
  "name": "Test",
  "doc": "Test record doc\nMultiline record comments",
  "fields": [
    { "name": "someString", "type": "string", "doc": "Test field doc\nMultiline field comments" }
  ]
}`
	gc := gen.Config{
		PackageName: "Something",
	}

	_, lines := generate(t, schema, gc)

	for _, expected := range []string{
		"// Test record doc",
		"// Multiline record comments.",
		"// Test field doc",
		"// Multiline field comments.",
	} {
		assert.Contains(t, lines, expected)
	}
}

func TestStruct_EscapeBacktick(t *testing.T) {
	schema := `{
  "type": "record",
  "name": "Test",
  "doc": "Test record doc with ` + "`" + `backticks` + "`" + `",
  "fields": [
    { "name": "someString", "type": "string" }
  ]
}`
	gc := gen.Config{
		PackageName: "Something",
		Encoders:    true,
		FullSchema:  true,
	}

	_, lines := generate(t, schema, gc)

	for _, expected := range []string{
		"var schemaTest = avro.MustParse(`{\"name\":\"Test\",\"doc\":\"Test record doc with ` + \"`\" + `backticks` + \"`\" + `\",\"type\":\"record\",\"fields\":[{\"name\":\"someString\",\"type\":\"string\"}]}`)",
	} {
		assert.Contains(t, lines, expected)
	}
}

func TestStruct_HandlesAdditionalInitialisms(t *testing.T) {
	schema := `{
  "type": "record",
  "name": "CidOverHttpRecord",
  "fields": [
    { "name": "someString", "type": "string" }
  ]
}`
	gc := gen.Config{
		PackageName: "Something",
		Initialisms: []string{"CID"},
	}

	_, lines := generate(t, schema, gc)

	assert.Contains(t, lines, "type CIDOverHTTPRecord struct {")
}

func TestStruct_HandlesStrictTypes(t *testing.T) {
	schema := `{
  "type": "record",
  "name": "test",
  "fields": [
    { "name": "someString", "type": "int" }
  ]
}`
	gc := gen.Config{
		PackageName: "Something",
		StrictTypes: true,
	}

	_, lines := generate(t, schema, gc)

	assert.Contains(t, lines, "SomeString int32 `avro:\"someString\"`")
}

func TestStruct_ConfigurableFieldTags(t *testing.T) {
	schema := `{
  "type": "record",
  "name": "test",
  "fields": [
    { "name": "someSTRING", "type": "string" }
  ]
}`

	tests := []struct {
		tagStyle    gen.TagStyle
		expectedTag string
	}{
		{tagStyle: gen.Camel, expectedTag: "json:\"someString\""},
		{tagStyle: gen.Snake, expectedTag: "json:\"some_string\""},
		{tagStyle: gen.Kebab, expectedTag: "json:\"some-string\""},
		{tagStyle: gen.UpperCamel, expectedTag: "json:\"SomeString\""},
		{tagStyle: gen.Original, expectedTag: "json:\"someSTRING\""},
		{tagStyle: gen.TagStyle(""), expectedTag: "json:\"someSTRING\""},
	}

	for _, test := range tests {
		t.Run(string(test.tagStyle), func(t *testing.T) {
			gc := gen.Config{
				PackageName: "Something",
				Tags: map[string]gen.TagStyle{
					"json": test.tagStyle,
				},
			}
			_, lines := generate(t, schema, gc)

			for _, expected := range []string{
				"package something",
				"type Test struct {",
				"SomeString string `avro:\"someSTRING\" " + test.expectedTag + "`",
				"}",
			} {
				assert.Contains(t, lines, expected)
			}
		})
	}
}

func TestStruct_ConfigurableLogicalTypes(t *testing.T) {
	schema := `{
  "type": "record",
  "name": "test",
  "fields": [
    { "name": "id", "type": {"type": "string", "logicalType": "uuid"} }
  ]
}`

	gc := gen.Config{
		PackageName: "Something",
		LogicalTypes: []gen.LogicalType{{
			Name:             "uuid",
			Typ:              "uuid.UUID",
			ThirdPartyImport: "github.com/google/uuid",
		}},
	}
	_, lines := generate(t, schema, gc)

	for _, expected := range []string{
		"package something",
		"import (",
		"\"github.com/google/uuid\"",
		"type Test struct {",
		"ID uuid.UUID `avro:\"id\"`",
		"}",
	} {
		assert.Contains(t, lines, expected)
	}
}

func TestStruct_FieldTypeOverride(t *testing.T) {
	tests := []struct {
		name      string
		schema    string
		fieldType gen.FieldType
		expected  []string
		notWanted []string
	}{
		{
			name: "stdlib import",
			schema: `{
  "type": "record",
  "name": "test",
  "fields": [
    { "name": "someBytes", "type": "bytes" }
  ]
}`,
			fieldType: gen.FieldType{
				Record: "test",
				Field:  "someBytes",
				Typ:    "json.RawMessage",
				Import: "encoding/json",
			},
			expected: []string{
				"import (",
				"\"encoding/json\"",
				"SomeBytes json.RawMessage `avro:\"someBytes\"`",
			},
		},
		{
			name: "third-party import",
			schema: `{
  "type": "record",
  "name": "test",
  "fields": [
    { "name": "id", "type": "string" }
  ]
}`,
			fieldType: gen.FieldType{
				Record:           "test",
				Field:            "id",
				Typ:              "uuid.UUID",
				ThirdPartyImport: "github.com/google/uuid",
			},
			expected: []string{
				"import (",
				"\"github.com/google/uuid\"",
				"ID uuid.UUID `avro:\"id\"`",
			},
		},
		{
			name: "built-in type with no import",
			schema: `{
  "type": "record",
  "name": "test",
  "fields": [
    { "name": "someString", "type": "string" }
  ]
}`,
			fieldType: gen.FieldType{
				Record: "test",
				Field:  "someString",
				Typ:    "[]byte",
			},
			expected: []string{
				"SomeString []byte `avro:\"someString\"`",
			},
		},
		{
			name: "override of nullable union",
			schema: `{
  "type": "record",
  "name": "test",
  "fields": [
    { "name": "maybeBytes", "type": ["null", "bytes"] }
  ]
}`,
			fieldType: gen.FieldType{
				Record: "test",
				Field:  "maybeBytes",
				Typ:    "*json.RawMessage",
				Import: "encoding/json",
			},
			expected: []string{
				"MaybeBytes *json.RawMessage `avro:\"maybeBytes\"`",
			},
			notWanted: []string{
				"[]byte",
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			gc := gen.Config{
				PackageName: "Something",
				FieldTypes:  []gen.FieldType{test.fieldType},
			}
			_, lines := generate(t, test.schema, gc)

			for _, expected := range test.expected {
				assert.Contains(t, lines, expected)
			}
			for _, notWanted := range test.notWanted {
				for _, line := range lines {
					assert.NotContains(t, line, notWanted)
				}
			}
		})
	}
}

func TestStruct_FieldTypeOverrideStillEmitsNestedRecord(t *testing.T) {
	schema := `{
  "type": "record",
  "name": "test",
  "fields": [
    { "name": "inner", "type": {
      "name": "Inner",
      "type": "record",
      "fields": [
        { "name": "aString", "type": "string" }
      ]
    } }
  ]
}`

	gc := gen.Config{
		PackageName: "Something",
		FieldTypes: []gen.FieldType{{
			Record: "test",
			Field:  "inner",
			Typ:    "*Inner",
		}},
	}
	_, lines := generate(t, schema, gc)

	for _, expected := range []string{
		"Inner *Inner `avro:\"inner\"`",
		"type Inner struct {",
	} {
		assert.Contains(t, lines, expected)
	}
}

func TestGenerator_UnusedFieldTypes(t *testing.T) {
	schema := `{
  "type": "record",
  "name": "test",
  "fields": [
    { "name": "someString", "type": "string" }
  ]
}`
	parsed, err := avro.Parse(schema)
	require.NoError(t, err)

	g := gen.NewGenerator("something", map[string]gen.TagStyle{}, gen.WithFieldType(gen.FieldType{
		Record: "test",
		Field:  "doesNotExist",
		Typ:    "string",
	}))
	g.Parse(parsed)

	assert.Equal(t, []string{"test.doesNotExist"}, g.UnusedFieldTypes())
}

func TestGenerator_ResetClearsUsedFieldTypes(t *testing.T) {
	withField := `{
  "type": "record",
  "name": "test",
  "fields": [
    { "name": "someString", "type": "string" }
  ]
}`
	withoutField := `{
  "type": "record",
  "name": "test",
  "fields": [
    { "name": "someOtherString", "type": "string" }
  ]
}`
	parsedWith, err := avro.Parse(withField)
	require.NoError(t, err)
	parsedWithout, err := avro.Parse(withoutField)
	require.NoError(t, err)

	g := gen.NewGenerator("something", map[string]gen.TagStyle{}, gen.WithFieldType(gen.FieldType{
		Record: "test",
		Field:  "someString",
		Typ:    "string",
	}))
	g.Parse(parsedWith)
	assert.Empty(t, g.UnusedFieldTypes())

	g.Reset()
	g.Parse(parsedWithout)
	assert.Equal(t, []string{"test.someString"}, g.UnusedFieldTypes())
}

func TestStruct_ErrorsWhenFieldTypeOverrideUnused(t *testing.T) {
	schema := `{
  "type": "record",
  "name": "test",
  "fields": [
    { "name": "someString", "type": "string" }
  ]
}`

	gc := gen.Config{
		PackageName: "Something",
		FieldTypes: []gen.FieldType{{
			Record: "test",
			Field:  "doesNotExist",
			Typ:    "string",
		}},
	}
	err := gen.Struct(schema, &bytes.Buffer{}, gc)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "test.doesNotExist")
	assert.Contains(t, err.Error(), "matched no field")
}

func TestStruct_GenFromRecordSchema(t *testing.T) {
	fileName := "testdata/golden.go"
	gc := gen.Config{PackageName: "Something"}
	schema, err := os.ReadFile("testdata/golden.avsc")
	require.NoError(t, err)

	file, _ := generate(t, string(schema), gc)

	if *update {
		err = os.WriteFile(fileName, file, 0o600)
		require.NoError(t, err)
	}

	want, err := os.ReadFile(fileName)
	require.NoError(t, err)
	assert.Equal(t, string(want), string(file))
}

func TestStruct_GenFromRecordSchemaWithCustomLogicalTypes(t *testing.T) {
	fileName := "testdata/golden_logicaltype.go"

	gc := gen.Config{PackageName: "Something", LogicalTypes: []gen.LogicalType{{
		Name:             "uuid",
		Typ:              "uuid.UUID",
		ThirdPartyImport: "github.com/google/uuid",
	}}}
	schema, err := os.ReadFile("testdata/golden.avsc")
	require.NoError(t, err)

	file, _ := generate(t, string(schema), gc)

	if *update {
		err = os.WriteFile(fileName, file, 0o600)
		require.NoError(t, err)
	}

	want, err := os.ReadFile(fileName)
	require.NoError(t, err)
	assert.Equal(t, string(want), string(file))
}

func TestStruct_GenFromRecordSchemaWithFieldTypes(t *testing.T) {
	fileName := "testdata/golden_fieldtype.go"

	gc := gen.Config{PackageName: "Something", FieldTypes: []gen.FieldType{{
		Record: "a.b.test",
		Field:  "justBytes",
		Typ:    "json.RawMessage",
		Import: "encoding/json",
	}}}
	schema, err := os.ReadFile("testdata/golden.avsc")
	require.NoError(t, err)

	file, _ := generate(t, string(schema), gc)

	if *update {
		err = os.WriteFile(fileName, file, 0o600)
		require.NoError(t, err)
	}

	want, err := os.ReadFile(fileName)
	require.NoError(t, err)
	assert.Equal(t, string(want), string(file))
}

func TestStruct_GenFromRecordSchemaWithFullName(t *testing.T) {
	schema, err := os.ReadFile("testdata/golden.avsc")
	require.NoError(t, err)

	gc := gen.Config{PackageName: "Something", FullName: true}
	file, _ := generate(t, string(schema), gc)

	if *update {
		err = os.WriteFile("testdata/golden_fullname.go", file, 0o600)
		require.NoError(t, err)
	}

	want, err := os.ReadFile("testdata/golden_fullname.go")
	require.NoError(t, err)
	assert.Equal(t, string(want), string(file))
}

func TestStruct_GenFromRecordSchemaWithEncoders(t *testing.T) {
	schema, err := os.ReadFile("testdata/golden.avsc")
	require.NoError(t, err)

	gc := gen.Config{PackageName: "Something", Encoders: true}
	file, _ := generate(t, string(schema), gc)

	if *update {
		err = os.WriteFile("testdata/golden_encoders.go", file, 0o600)
		require.NoError(t, err)
	}

	want, err := os.ReadFile("testdata/golden_encoders.go")
	require.NoError(t, err)
	assert.Equal(t, string(want), string(file))
}

func TestStruct_GenFromRecordSchemaWithFullSchema(t *testing.T) {
	schema, err := os.ReadFile("testdata/golden.avsc")
	require.NoError(t, err)

	gc := gen.Config{PackageName: "Something", FullSchema: true, Encoders: true}
	file, _ := generate(t, string(schema), gc)

	if *update {
		err = os.WriteFile("testdata/golden_encoders_fullschema.go", file, 0o600)
		require.NoError(t, err)
	}

	want, err := os.ReadFile("testdata/golden_encoders_fullschema.go")
	require.NoError(t, err)
	assert.Equal(t, string(want), string(file))
}

func TestGenerator_GenEnum(t *testing.T) {
	goldenSchema, err := avro.ParseFiles("testdata/golden.avsc")
	require.NoError(t, err)

	g := gen.NewGenerator("something", map[string]gen.TagStyle{}, gen.WithEnums(true))
	g.Parse(goldenSchema)

	var buf bytes.Buffer
	err = g.Write(&buf)
	require.NoError(t, err)

	formatted, err := imports.Process("", buf.Bytes(), nil)
	require.NoError(t, err)

	if *update {
		err = os.WriteFile("testdata/golden_enum.go", formatted, 0o600)
		require.NoError(t, err)
	}

	want, err := os.ReadFile("testdata/golden_enum.go")
	require.NoError(t, err)
	assert.Equal(t, string(want), string(formatted))
}

func TestGenerator_GenEnumDeduplication(t *testing.T) {
	schema, err := avro.ParseFiles("testdata/duplicate_enum.avsc")
	require.NoError(t, err)

	g := gen.NewGenerator("something", map[string]gen.TagStyle{}, gen.WithEnums(true))
	g.Parse(schema)

	var buf bytes.Buffer
	err = g.Write(&buf)
	require.NoError(t, err)

	formatted, err := imports.Process("", buf.Bytes(), nil)
	require.NoError(t, err)

	output := string(formatted)
	count := strings.Count(output, "type Color string")
	assert.Equal(t, 1, count, "enum Color should appear exactly once, got %d", count)
}

func TestGenerator(t *testing.T) {
	unionSchema, err := avro.ParseFiles("testdata/uniontype.avsc")
	require.NoError(t, err)

	mainSchema, err := avro.ParseFiles("testdata/main.avsc")
	require.NoError(t, err)

	g := gen.NewGenerator("something", map[string]gen.TagStyle{})
	g.Parse(unionSchema)
	g.Parse(mainSchema)

	var buf bytes.Buffer
	err = g.Write(&buf)
	require.NoError(t, err)

	formatted, err := imports.Process("", buf.Bytes(), nil)
	require.NoError(t, err)

	if *update {
		err = os.WriteFile("testdata/golden_multiple.go", formatted, 0o600)
		require.NoError(t, err)
	}

	want, err := os.ReadFile("testdata/golden_multiple.go")
	require.NoError(t, err)
	assert.Equal(t, string(want), string(formatted))
}

func TestStruct_ComplexUnionTypes(t *testing.T) {
	schema, err := os.ReadFile("testdata/complex_unions.avsc")
	require.NoError(t, err)

	gc := gen.Config{PackageName: "test_unions"}
	file, _ := generate(t, string(schema), gc)

	if *update {
		err = os.WriteFile("testdata/complex_unions.go", file, 0o600)
		require.NoError(t, err)
	}

	want, err := os.ReadFile("testdata/complex_unions.go")
	require.NoError(t, err)
	assert.Equal(t, string(want), string(file))

	// Verify the generated code contains union types and methods
	generated := string(file)
	assert.Contains(t, generated, "type EmailContactPhoneContactUnion struct", "Should generate union type")
	assert.Contains(t, generated, "func (u *EmailContactPhoneContactUnion) ToAny() (any, error)", "Should generate ToAny method")
	assert.Contains(t, generated, "func (u *EmailContactPhoneContactUnion) FromAny(v any) error", "Should generate FromAny method")
	assert.Contains(t, generated, "type StringIntCustomDataUnion struct", "Should generate mixed union type")
	assert.Contains(t, generated, "type CreditCardBankTransferPayPalUnion struct", "Should generate three-way union")
}

func TestGenerator_CustomTemplateWithMetadata(t *testing.T) {
	unionSchema, err := avro.ParseFiles("testdata/uniontype.avsc")
	require.NoError(t, err)

	mainSchema, err := avro.ParseFiles("testdata/main.avsc")
	require.NoError(t, err)

	template := `// Code generated by avro/gen. DO NOT EDIT.
package {{ .PackageName }}

{{- range .Typedefs }}
	{{- if .Metadata }}
	// metadata: {{ .Metadata }}
	{{- end }}
	type {{ .Name }} struct {
	// fields ommitted for brevity
	}
{{- end }}`

	g := gen.NewGenerator("something", map[string]gen.TagStyle{}, gen.WithTemplate(template))
	g.ParseWithMetadata(unionSchema, "metadata for union schema")
	g.ParseWithMetadata(mainSchema, map[string]any{"metadata for": "main schema"})

	var buf bytes.Buffer
	err = g.Write(&buf)
	require.NoError(t, err)

	formatted, err := imports.Process("", buf.Bytes(), nil)
	require.NoError(t, err)

	if *update {
		err = os.WriteFile("testdata/golden_metadata.go", formatted, 0o600)
		require.NoError(t, err)
	}

	want, err := os.ReadFile("testdata/golden_metadata.go")
	require.NoError(t, err)
	assert.Equal(t, string(want), string(formatted))
}

func TestStruct_UnionStrictTypesAcceptsInt(t *testing.T) {
	// The UnionConverter decoder decodes the union into any first, which turns an Avro int
	// into a Go int. With strict types the variant is *int32, so FromAny must accept int too.
	schema := `{
  "type": "record",
  "name": "Test",
  "fields": [{"name": "value", "type": ["string", "int"]}]
}`

	gc := gen.Config{PackageName: "test", StrictTypes: true}
	_, lines := generate(t, schema, gc)

	assert.Contains(t, lines, "Int *int32")
	assert.Contains(t, lines, "case int32:")
	assert.Contains(t, lines, "case int:")
	assert.Contains(t, lines, "x := int32(val)")
}

func TestStruct_UnionStructCollisions(t *testing.T) {
	// Test case where two different union types would generate the same name
	// but have different actual types (String record vs string primitive)
	schema := `{
  "type": "record",
  "name": "Test",
  "fields": [
    {
      "name": "field1",
      "type": [
        {
          "type": "record",
          "name": "String",
          "fields": [{"name": "text", "type": "string"}]
        },
        "int"
      ]
    },
    {
      "name": "field2",
      "type": ["string", "int"]
    }
  ]
}`

	gc := gen.Config{PackageName: "test"}
	file, lines := generate(t, schema, gc)

	generated := string(file)

	// Verify that two different union types are generated
	assert.Contains(t, lines, "type StringIntUnion struct {", "Should generate first union type")
	assert.Contains(t, lines, "type StringIntUnion2 struct {", "Should generate second union type with disambiguated name")

	// Verify first union (record + int) has the correct field types
	assert.Regexp(t, `type StringIntUnion struct \{[^}]*String \*String`, generated, "First union should have String record type")
	assert.Regexp(t, `type StringIntUnion struct \{[^}]*Int\s+\*int`, generated, "First union should have int type")

	// Verify second union (primitive + int) has the correct field types
	assert.Regexp(t, `type StringIntUnion2 struct \{[^}]*String \*string`, generated, "Second union should have primitive string type")
	assert.Regexp(t, `type StringIntUnion2 struct \{[^}]*Int\s+\*int`, generated, "Second union should have int type")

	// Verify fields use the correct union types
	assert.Contains(t, generated, "Field1 *StringIntUnion", "field1 should use StringIntUnion")
	assert.Contains(t, generated, "Field2 *StringIntUnion2", "field2 should use StringIntUnion2")
}

func TestStruct_UnionNameCollisions(t *testing.T) {
	schema, err := os.ReadFile("testdata/union_name_collision.avsc")
	require.NoError(t, err)

	gc := gen.Config{PackageName: "test_collisions"}
	file, lines := generate(t, string(schema), gc)

	if *update {
		err = os.WriteFile("testdata/union_name_collision.go", file, 0o600)
		require.NoError(t, err)
	}

	want, err := os.ReadFile("testdata/union_name_collision.go")
	require.NoError(t, err)
	assert.Equal(t, string(want), string(file))

	// Verify the generated code handles name collisions properly
	generated := string(file)

	// Check that union types are generated with disambiguated names
	assert.Contains(t, lines, "type StringValueStringTypeUnion struct {", "Should generate union type with disambiguated names")
	assert.Contains(t, lines, "type IntValueIntTypeUnion struct {", "Should generate union type with disambiguated names")
	assert.Contains(t, lines, "type BooleanValueBooleanTypeUnion struct {", "Should generate union type with disambiguated names")
	assert.Contains(t, lines, "type ArrayValueArrayTypeUnion struct {", "Should generate union type with disambiguated names")
	assert.Contains(t, lines, "type MapValueMapTypeUnion struct {", "Should generate union type with disambiguated names")

	// Verify that the fields are disambiguated properly
	assert.Contains(t, generated, "StringValue", "Primitive should use 'Value' suffix")
	assert.Contains(t, generated, "StringType", "Record should use 'Type' suffix")
	assert.Contains(t, generated, "IntValue", "Primitive should use 'Value' suffix")
	assert.Contains(t, generated, "IntType", "Record should use 'Type' suffix")
	assert.Contains(t, generated, "ArrayValue", "Array should use 'Value' suffix")
	assert.Contains(t, generated, "ArrayType", "Record should use 'Type' suffix")
	assert.Contains(t, generated, "MapValue", "Map should use 'Value' suffix")
	assert.Contains(t, generated, "MapType", "Record should use 'Type' suffix")

	// Verify that the generated code compiles and has proper structure
	assert.Contains(t, generated, "func (u *StringValueStringTypeUnion) ToAny() (any, error)", "Should generate ToAny method")
	assert.Contains(t, generated, "func (u *StringValueStringTypeUnion) FromAny(v any) error", "Should generate FromAny method")

	// Verify no duplicate field names exist in union structs
	// This is critical - duplicate field names will cause compilation errors
	verifyNoDuplicateFields(t, generated, "StringValueStringTypeUnion")
	verifyNoDuplicateFields(t, generated, "IntValueIntTypeUnion")
	verifyNoDuplicateFields(t, generated, "BooleanValueBooleanTypeUnion")
	verifyNoDuplicateFields(t, generated, "ArrayValueArrayTypeUnion")
	verifyNoDuplicateFields(t, generated, "MapValueMapTypeUnion")
}

// verifyNoDuplicateFields checks that a union struct doesn't have duplicate field names
func verifyNoDuplicateFields(t *testing.T, generated, unionTypeName string) {
	t.Helper()

	// Find the struct definition
	structStart := strings.Index(generated, "type "+unionTypeName+" struct {")
	if structStart == -1 {
		t.Fatalf("Could not find struct definition for %s", unionTypeName)
	}

	// Find the closing brace
	structEnd := strings.Index(generated[structStart:], "\n}")
	if structEnd == -1 {
		t.Fatalf("Could not find end of struct definition for %s", unionTypeName)
	}

	structDef := generated[structStart : structStart+structEnd]
	lines := strings.Split(structDef, "\n")

	// Extract field names
	fieldNames := make(map[string]int)
	for i, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "type ") || strings.HasPrefix(line, "//") {
			continue
		}

		// Parse field name (first word before space or tab)
		parts := strings.Fields(line)
		if len(parts) >= 2 {
			fieldName := parts[0]
			if _, exists := fieldNames[fieldName]; exists {
				t.Errorf("Duplicate field name '%s' found in %s (line %d). Field names must be unique!",
					fieldName, unionTypeName, i+1)
			}
			fieldNames[fieldName]++
		}
	}

	// Ensure we found at least 2 fields (for a union)
	if len(fieldNames) < 2 {
		t.Errorf("Expected at least 2 fields in %s, but found %d", unionTypeName, len(fieldNames))
	}
}

// generate is a utility to run the generation and return the result as a tuple
func generate(t *testing.T, schema string, gc gen.Config) ([]byte, []string) {
	t.Helper()

	buf := &bytes.Buffer{}
	err := gen.Struct(schema, buf, gc)
	require.NoError(t, err)

	b := make([]byte, buf.Len())
	copy(b, buf.Bytes())

	return buf.Bytes(), removeSpaceAndEmptyLines(b)
}

func removeSpaceAndEmptyLines(goCode []byte) []string {
	var lines []string
	for lineBytes := range bytes.SplitSeq(goCode, []byte("\n")) {
		if len(lineBytes) == 0 {
			continue
		}
		trimmed := removeMoreThanOneConsecutiveSpaces(lineBytes)
		lines = append(lines, trimmed)
	}
	return lines
}

// removeMoreThanOneConsecutiveSpaces replaces all sequences of more than one space, with a single one
func removeMoreThanOneConsecutiveSpaces(lineBytes []byte) string {
	lines := strings.TrimSpace(string(lineBytes))
	return strings.Join(regexp.MustCompile(`\s+|\t+`).Split(lines, -1), " ")
}

func TestGenerator_ValidateFieldTypesReportsDuplicates(t *testing.T) {
	schema := `{
  "type": "record",
  "name": "test",
  "fields": [
    { "name": "someString", "type": "string" }
  ]
}`
	parsed, err := avro.Parse(schema)
	require.NoError(t, err)

	override := gen.FieldType{Record: "test", Field: "someString", Typ: "string"}
	g := gen.NewGenerator("something", map[string]gen.TagStyle{},
		gen.WithFieldType(override), gen.WithFieldType(override))
	g.Parse(parsed)

	err = g.ValidateFieldTypes()
	require.Error(t, err)
	assert.Equal(t, "duplicate field type overrides: test.someString", err.Error())
}
