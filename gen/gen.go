// Package gen allows generating Go structs from avro schemas.
package gen

import (
	"bytes"
	_ "embed"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"text/template"
	"unicode/utf8"

	"github.com/ettle/strcase"
	"github.com/iskorotkov/avro/v2"
	"golang.org/x/tools/imports"
)

// Config configures the code generation.
type Config struct {
	PackageName  string
	Tags         map[string]TagStyle
	FullName     bool
	Encoders     bool
	FullSchema   bool
	StrictTypes  bool
	Initialisms  []string
	LogicalTypes []LogicalType
	FieldTypes   []FieldType
	Metadata     any
}

// TagStyle defines the styling for a tag.
type TagStyle string

const (
	// Original is a style like whAtEVer_IS_InthEInpuT.
	Original TagStyle = "original"
	// Snake is a style like im_written_in_snake_case.
	Snake TagStyle = "snake"
	// Camel is a style like imWrittenInCamelCase.
	Camel TagStyle = "camel"
	// Kebab is a style like im-written-in-kebab-case.
	Kebab TagStyle = "kebab"
	// UpperCamel is a style like ImWrittenInUpperCamel.
	UpperCamel TagStyle = "upper-camel"
)

//go:embed output_template.tmpl
var outputTemplate string

var (
	primitiveMappings = map[avro.Type]string{
		"string":  "string",
		"bytes":   "[]byte",
		"int":     "int",
		"long":    "int64",
		"float":   "float32",
		"double":  "float64",
		"boolean": "bool",
	}
	strictTypeMappings = map[string]string{
		"int": "int32",
	}
)

// Struct generates Go structs based on the schema and writes them to w.
func Struct(s string, w io.Writer, cfg Config) error {
	schema, err := avro.Parse(s)
	if err != nil {
		return err
	}
	return StructFromSchema(schema, w, cfg)
}

// StructFromSchema generates Go structs based on the schema and writes them to w.
func StructFromSchema(schema avro.Schema, w io.Writer, cfg Config) error {
	rec, ok := schema.(*avro.RecordSchema)
	if !ok {
		return errors.New("can only generate Go code from Record Schemas")
	}

	opts := []OptsFunc{
		WithFullName(cfg.FullName),
		WithEncoders(cfg.Encoders),
		WithInitialisms(cfg.Initialisms),
		WithStrictTypes(cfg.StrictTypes),
		WithFullSchema(cfg.FullSchema),
		WithMetadata(cfg.Metadata),
	}
	for _, opt := range cfg.LogicalTypes {
		opts = append(opts, WithLogicalType(opt))
	}
	for _, opt := range cfg.FieldTypes {
		opts = append(opts, WithFieldType(opt))
	}
	g := NewGenerator(strcase.ToSnake(cfg.PackageName), cfg.Tags, opts...)
	g.Parse(rec)

	if err := g.ValidateFieldTypes(); err != nil {
		return err
	}

	buf := &bytes.Buffer{}
	if err := g.Write(buf); err != nil {
		return err
	}

	formatted, err := imports.Process("", buf.Bytes(), nil)
	if err != nil {
		_, _ = w.Write(buf.Bytes())
		return fmt.Errorf("generated code could not be formatted: %w", err)
	}

	_, err = w.Write(formatted)
	return err
}

// OptsFunc is a function that configures a generator.
type OptsFunc func(*Generator)

// WithFullName configures the generator to use the full name of a record
// when creating the struct name.
func WithFullName(b bool) OptsFunc {
	return func(g *Generator) {
		g.fullName = b
	}
}

// WithEncoders configures the generator to generate schema and encoders on
// all objects.
func WithEncoders(b bool) OptsFunc {
	return func(g *Generator) {
		g.encoders = b
		if b {
			g.thirdPartyImports = append(g.thirdPartyImports, "github.com/iskorotkov/avro/v2")
		}
	}
}

// WithInitialisms configures the generator to use additional custom initialisms
// when styling struct and field names.
func WithInitialisms(ss []string) OptsFunc {
	return func(g *Generator) {
		g.initialisms = ss
	}
}

// WithTemplate configures the generator to use a custom template provided by the user.
func WithTemplate(template string) OptsFunc {
	return func(g *Generator) {
		if template == "" {
			return
		}
		g.template = template
	}
}

// WithStrictTypes configures the generator to use strict type sizes.
func WithStrictTypes(b bool) OptsFunc {
	return func(g *Generator) {
		g.strictTypes = b
	}
}

// WithPackageDoc configures the generator to output the given text as a package doc comment.
func WithPackageDoc(text string) OptsFunc {
	return func(g *Generator) {
		g.pkgdoc = ensureTrailingPeriod(text)
	}
}

// WithFullSchema configures the generator to store the full schema within the generation context.
func WithFullSchema(b bool) OptsFunc {
	return func(g *Generator) {
		g.fullSchema = b
	}
}

// WithMetadata configures the generator to store the metadata within the generation context.
func WithMetadata(m any) OptsFunc {
	return func(g *Generator) {
		g.metadata = m
	}
}

// WithEnums configures the generator to output the enum symbols.
func WithEnums(b bool) OptsFunc {
	return func(g *Generator) {
		g.genEnums = b
	}
}

// LogicalType used when the name of the "LogicalType" field in the Avro schema matches the Name attribute.
type LogicalType struct {
	// Name of the LogicalType
	Name string
	// Typ returned, has to be a valid Go type
	Typ string
	// Import added as import (if not empty)
	Import string
	// ThirdPartyImport added as import (if not empty)
	ThirdPartyImport string
}

// WithLogicalType registers a LogicalType which takes precedence over the default logical types
// defined by this package.
func WithLogicalType(logicalType LogicalType) OptsFunc {
	return func(g *Generator) {
		if g.logicalTypes == nil {
			g.logicalTypes = map[avro.LogicalType]LogicalType{}
		}
		g.logicalTypes[avro.LogicalType(logicalType.Name)] = logicalType
	}
}

// FieldType overrides the generated Go type of one record field.
type FieldType struct {
	// Record is the full name of the record schema.
	Record string
	// Field is the Avro field name.
	Field string
	// Typ returned, has to be a valid Go type.
	Typ string
	// Import added as import (if not empty).
	Import string
	// ThirdPartyImport added as import (if not empty).
	ThirdPartyImport string
}

// WithFieldType registers a FieldType override for the matching record field.
func WithFieldType(fieldType FieldType) OptsFunc {
	return func(g *Generator) {
		if g.fieldTypes == nil {
			g.fieldTypes = map[string]FieldType{}
			g.usedFieldTypes = map[string]bool{}
		}
		key := fieldTypeKey(fieldType.Record, fieldType.Field)
		if _, ok := g.fieldTypes[key]; ok && !slices.Contains(g.duplicateFieldTypes, key) {
			g.duplicateFieldTypes = append(g.duplicateFieldTypes, key)
		}
		g.fieldTypes[key] = fieldType
	}
}

func fieldTypeKey(record, field string) string {
	return record + "." + field
}

func ensureTrailingPeriod(text string) string {
	if text == "" {
		return text
	}
	if last, _ := utf8.DecodeLastRuneInString(text); last == '.' {
		return text
	}
	return text + "."
}

// Generator generates Go structs from schemas.
type Generator struct {
	template       string
	pkg            string
	pkgdoc         string
	tags           map[string]TagStyle
	fullName       bool
	encoders       bool
	fullSchema     bool
	strictTypes    bool
	genEnums       bool
	initialisms    []string
	logicalTypes   map[avro.LogicalType]LogicalType
	fieldTypes     map[string]FieldType
	usedFieldTypes map[string]bool
	// duplicateFieldTypes holds keys registered more than once, reported by ValidateFieldTypes.
	duplicateFieldTypes []string
	metadata            any

	imports           []string
	thirdPartyImports []string
	typedefs          []typedef
	typeenums         []typeenum
	typeunions        []typeunion
	nameCaser         *strcase.Caser
}

// NewGenerator returns a generator.
func NewGenerator(pkg string, tags map[string]TagStyle, opts ...OptsFunc) *Generator {
	clonedTags := maps.Clone(tags)
	delete(clonedTags, "avro")

	g := &Generator{
		template: outputTemplate,
		pkg:      pkg,
		tags:     clonedTags,
	}

	for _, opt := range opts {
		opt(g)
	}

	initialisms := map[string]bool{}
	for _, v := range g.initialisms {
		initialisms[v] = true
	}

	g.nameCaser = strcase.NewCaser(
		true, // use standard Golint's initialisms
		initialisms,
		nil, // use default word split function
	)

	return g
}

// Reset reset the generator.
func (g *Generator) Reset() {
	g.imports = g.imports[:0]
	g.thirdPartyImports = g.thirdPartyImports[:0]
	g.typedefs = g.typedefs[:0]
	clear(g.usedFieldTypes)
	g.typeunions = g.typeunions[:0]
}

// Parse parses an avro schema into Go types.
func (g *Generator) Parse(schema avro.Schema) {
	_ = g.generate(schema, nil)
}

// ParseWithMetadata parses an avro schema into Go types with arbitrary metadata attached.
// The metadata is then passed to the template as `Typedefs[].Metadata`.
func (g *Generator) ParseWithMetadata(schema avro.Schema, metadata any) {
	_ = g.generate(schema, metadata)
}

func (g *Generator) generate(schema avro.Schema, metadata any) string {
	switch s := schema.(type) {
	case *avro.RefSchema:
		return g.resolveRefSchema(s, metadata)
	case *avro.RecordSchema:
		return g.resolveRecordSchema(s, metadata)
	case *avro.PrimitiveSchema:
		typ := primitiveMappings[s.Type()]
		if ls := s.Logical(); ls != nil {
			typ = g.resolveLogicalSchema(ls.Type())
		}
		if g.strictTypes {
			if newTyp, ok := strictTypeMappings[typ]; ok {
				typ = newTyp
			}
		}
		return typ
	case *avro.ArraySchema:
		return "[]" + g.generate(s.Items(), metadata)
	case *avro.EnumSchema:
		if g.genEnums {
			return g.resolveEnum(s)
		}
		return "string"
	case *avro.FixedSchema:
		typ := fmt.Sprintf("[%d]byte", s.Size())
		if ls := s.Logical(); ls != nil {
			typ = g.resolveLogicalSchema(ls.Type())
		}
		return typ
	case *avro.MapSchema:
		return "map[string]" + g.generate(s.Values(), metadata)
	case *avro.UnionSchema:
		return g.resolveUnionTypes(s, metadata)
	default:
		return ""
	}
}

func (g *Generator) resolveEnum(s *avro.EnumSchema) string {
	if !g.hasTypeEnum(s.Name()) {
		g.typeenums = append(g.typeenums, newTypeEnum(s.Name(), s.Symbols()))
	}
	return s.Name()
}

func (g *Generator) hasTypeEnum(name string) bool {
	return slices.ContainsFunc(g.typeenums, func(e typeenum) bool { return e.Name == name })
}

func (g *Generator) resolveTypeName(s avro.NamedSchema) string {
	if g.fullName {
		return g.nameCaser.ToPascal(s.FullName())
	}
	return g.nameCaser.ToPascal(s.Name())
}

func (g *Generator) resolveRecordSchema(schema *avro.RecordSchema, metadata any) string {
	fields := make([]field, len(schema.Fields()))
	for i, f := range schema.Fields() {
		typ := g.generate(f.Type(), metadata)
		key := fieldTypeKey(schema.FullName(), f.Name())
		if ft, ok := g.fieldTypes[key]; ok {
			g.usedFieldTypes[key] = true
			typ = ft.Typ
			g.addImports(ft.Import, ft.ThirdPartyImport)
		}
		fields[i] = g.newField(g.nameCaser.ToPascal(f.Name()), typ, f.Doc(), f.Name(), f.Props())
	}

	typeName := g.resolveTypeName(schema)
	if !g.hasTypeDef(typeName) {
		g.typedefs = append(
			g.typedefs,
			newType(typeName, schema.Doc(), fields, g.rawSchema(schema), schema.Props(), metadata),
		)
	}
	return typeName
}

// UnusedFieldTypes returns the sorted record.field keys of overrides that matched no field.
func (g *Generator) UnusedFieldTypes() []string {
	var unused []string
	for key := range g.fieldTypes {
		if !g.usedFieldTypes[key] {
			unused = append(unused, key)
		}
	}
	slices.Sort(unused)
	return unused
}

// ValidateFieldTypes reports field type overrides that were registered more than once or matched no field.
func (g *Generator) ValidateFieldTypes() error {
	var errs []error
	if len(g.duplicateFieldTypes) > 0 {
		errs = append(errs, fmt.Errorf("duplicate field type overrides: %s",
			strings.Join(slices.Sorted(slices.Values(g.duplicateFieldTypes)), ", ")))
	}
	if unused := g.UnusedFieldTypes(); len(unused) > 0 {
		errs = append(errs, fmt.Errorf("field type overrides matched no field: %s", strings.Join(unused, ", ")))
	}
	return errors.Join(errs...)
}

func (g *Generator) rawSchema(schema *avro.RecordSchema) string {
	if g.fullSchema {
		schemaJSON, err := schema.MarshalJSON()
		if err != nil {
			panic(fmt.Errorf("failed to marshal raw schema for '%s': %w", schema.FullName(), err))
		}
		return string(schemaJSON)
	}
	return schema.String()
}

func (g *Generator) hasTypeDef(name string) bool {
	return slices.ContainsFunc(g.typedefs, func(def typedef) bool { return def.Name == name })
}

func (g *Generator) resolveRefSchema(s *avro.RefSchema, metadata any) string {
	if sx, ok := s.Schema().(*avro.RecordSchema); ok {
		return g.resolveTypeName(sx)
	}
	return g.generate(s.Schema(), metadata)
}

func (g *Generator) resolveUnionTypes(s *avro.UnionSchema, metadata any) string {
	types := make([]string, 0, len(s.Types()))
	for _, elem := range s.Types() {
		if _, ok := elem.(*avro.NullSchema); ok {
			continue
		}
		types = append(types, g.generate(elem, metadata))
	}

	if s.Nullable() && len(types) == 1 {
		return "*" + types[0]
	}

	return g.resolveComplexUnion(s, metadata)
}

func (g *Generator) resolveComplexUnion(s *avro.UnionSchema, metadata any) string {
	variants := make([]unionVariant, 0, len(s.Types()))
	typeNames := make([]string, 0, len(s.Types()))

	// First pass: collect all field names and detect collisions
	fieldNames := make(map[string][]int) // map field name to indices in variants
	tempVariants := make([]struct {
		schema         avro.Schema
		goType         string
		schemaTypeName string
		fieldName      string
		pointerType    string
	}, 0, len(s.Types()))

	for _, elem := range s.Types() {
		if _, ok := elem.(*avro.NullSchema); ok {
			continue
		}

		goType := g.generate(elem, metadata)
		schemaTypeName := g.getSchemaTypeName(elem)
		fieldName, pointerType := g.makeUnionVariant(elem, schemaTypeName, goType)

		idx := len(tempVariants)
		tempVariants = append(tempVariants, struct {
			schema         avro.Schema
			goType         string
			schemaTypeName string
			fieldName      string
			pointerType    string
		}{elem, goType, schemaTypeName, fieldName, pointerType})

		fieldNames[fieldName] = append(fieldNames[fieldName], idx)
	}

	// Second pass: disambiguate collisions and build final variants
	for _, temp := range tempVariants {
		fieldName := temp.fieldName

		// If there's a collision, disambiguate
		if indices := fieldNames[fieldName]; len(indices) > 1 {
			fieldName = g.disambiguateFieldName(temp.schema, temp.fieldName)
		}

		variants = append(variants, unionVariant{
			Name:       fieldName,
			Type:       temp.pointerType,
			SchemaType: temp.schemaTypeName,
		})
		typeNames = append(typeNames, fieldName)
	}

	if existingUnionName := g.findMatchingUnionType(variants); existingUnionName != "" {
		return "*" + existingUnionName
	}

	unionTypeName := strings.Join(typeNames, "") + "Union"

	// If the name conflicts with an existing union (with different variants),
	// disambiguate by adding a numeric suffix
	if g.hasUnionType(unionTypeName) {
		suffix := 2
		for g.hasUnionType(fmt.Sprintf("%s%d", unionTypeName, suffix)) {
			suffix++
		}
		unionTypeName = fmt.Sprintf("%s%d", unionTypeName, suffix)
	}

	g.typeunions = append(g.typeunions, newTypeUnion(unionTypeName, variants, s.Nullable()))

	return "*" + unionTypeName
}

// makeUnionVariant creates a union variant field name and ensures the type is a pointer.
// It returns the field name (based on schema type) and the pointer type.
// All union fields must be pointers to detect which variant is set via nil-check.
func (g *Generator) makeUnionVariant(schema avro.Schema, schemaTypeName, goType string) (fieldName, pointerType string) {
	// For named types (record, enum), use the full name if FullName is enabled
	// For other types (array, map, primitives), use schema type name to avoid invalid Go identifiers
	switch s := schema.(type) {
	case *avro.RecordSchema:
		if g.fullName {
			fieldName = g.nameCaser.ToPascal(s.FullName())
		} else {
			fieldName = g.nameCaser.ToPascal(s.Name())
		}
	case *avro.EnumSchema:
		if g.fullName {
			fieldName = g.nameCaser.ToPascal(s.FullName())
		} else {
			fieldName = g.nameCaser.ToPascal(s.Name())
		}
	case *avro.RefSchema:
		// Recurse to get the actual schema
		return g.makeUnionVariant(s.Schema(), schemaTypeName, goType)
	default:
		// Use schema type name for field name (e.g., "array" → "Array", not "[]string")
		fieldName = g.nameCaser.ToPascal(schemaTypeName)
	}

	// Ensure the type is a pointer for nil-checking
	if strings.HasPrefix(goType, "*") {
		pointerType = goType
	} else {
		pointerType = "*" + goType
	}

	return fieldName, pointerType
}

// disambiguateFieldName adds a suffix to a field name to avoid collisions.
// For named types (records, enums), it appends "Type".
// For primitives, arrays, and maps, it appends "Value".
func (g *Generator) disambiguateFieldName(schema avro.Schema, fieldName string) string {
	switch s := schema.(type) {
	case *avro.RecordSchema, *avro.EnumSchema, *avro.FixedSchema:
		// Named types get "Type" suffix
		return fieldName + "Type"
	case *avro.RefSchema:
		// RefSchema wraps another schema, recurse to get the actual type
		return g.disambiguateFieldName(s.Schema(), fieldName)
	default:
		// Primitives, arrays, and maps get "Value" suffix
		return fieldName + "Value"
	}
}

func (g *Generator) getSchemaTypeName(schema avro.Schema) string {
	switch s := schema.(type) {
	case *avro.RecordSchema:
		return s.Name()
	case *avro.EnumSchema:
		return s.Name()
	case *avro.FixedSchema:
		return s.Name()
	case *avro.PrimitiveSchema:
		return string(s.Type())
	case *avro.ArraySchema:
		return "array"
	case *avro.MapSchema:
		return "map"
	case *avro.RefSchema:
		return g.getSchemaTypeName(s.Schema())
	default:
		return "unknown"
	}
}

func (g *Generator) hasUnionType(name string) bool {
	for _, union := range g.typeunions {
		if union.Name == name {
			return true
		}
	}
	return false
}

// findMatchingUnionType finds a union type with matching variants.
// Returns the union name if found, empty string otherwise.
func (g *Generator) findMatchingUnionType(variants []unionVariant) string {
	for _, union := range g.typeunions {
		if g.variantsMatch(union.Variants, variants) {
			return union.Name
		}
	}
	return ""
}

// variantsMatch checks if two variant lists are equivalent.
// Variants match if they have the same types in the same order.
func (g *Generator) variantsMatch(a, b []unionVariant) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Type != b[i].Type {
			return false
		}
	}
	return true
}

func (g *Generator) resolveLogicalSchema(logicalType avro.LogicalType) string {
	if g.logicalTypes != nil {
		if typ, ok := g.logicalTypes[logicalType]; ok {
			g.addImports(typ.Import, typ.ThirdPartyImport)

			return typ.Typ
		}
	}

	var typ string
	switch logicalType {
	case "date", "timestamp-millis", "timestamp-micros", "timestamp-nanos",
		"local-timestamp-millis", "local-timestamp-micros", "local-timestamp-nanos":
		typ = "time.Time"
	case "time-millis", "time-micros":
		typ = "time.Duration"
	case "decimal":
		typ = "*big.Rat"
	case "duration":
		typ = "avro.LogicalDuration"
	case "uuid":
		typ = "string"
	}
	if strings.Contains(typ, "time") {
		g.addImport("time")
	}
	if strings.Contains(typ, "big") {
		g.addImport("math/big")
	}
	if strings.Contains(typ, "avro") {
		g.addThirdPartyImport("github.com/iskorotkov/avro/v2")
	}
	return typ
}

func (g *Generator) newField(name, typ, doc, avroFieldName string, props map[string]any) field {
	return field{
		Name:          name,
		Type:          typ,
		AvroFieldName: avroFieldName,
		Doc:           ensureTrailingPeriod(doc),
		Tags:          g.tags,
		Props:         props,
	}
}

func (g *Generator) addImport(pkg string) {
	if slices.Contains(g.imports, pkg) {
		return
	}
	g.imports = append(g.imports, pkg)
}

func (g *Generator) addThirdPartyImport(pkg string) {
	if slices.Contains(g.thirdPartyImports, pkg) {
		return
	}
	g.thirdPartyImports = append(g.thirdPartyImports, pkg)
}

func (g *Generator) addImports(stdImport, thirdPartyImport string) {
	if stdImport != "" {
		g.addImport(stdImport)
	}
	if thirdPartyImport != "" {
		g.addThirdPartyImport(thirdPartyImport)
	}
}

// Write writes Go code from the parsed schemas.
func (g *Generator) Write(w io.Writer) error {
	parsed, err := template.New("out").
		Funcs(template.FuncMap{
			"kebab":      strcase.ToKebab,
			"upperCamel": strcase.ToPascal,
			"camel":      strcase.ToCamel,
			"snake":      strcase.ToSnake,
			"replace":    strings.Replace,
		}).
		Parse(g.template)
	if err != nil {
		return err
	}

	if len(g.typeunions) > 0 {
		g.addImport("errors")
	}

	data := struct {
		WithEncoders      bool
		PackageName       string
		PackageDoc        string
		Imports           []string
		ThirdPartyImports []string
		Typedefs          []typedef
		Metadata          any
		Typeenums         []typeenum
		Typeunions        []typeunion
	}{
		WithEncoders: g.encoders,
		PackageName:  g.pkg,
		PackageDoc:   g.pkgdoc,
		Imports:      append(g.imports, g.thirdPartyImports...),
		Typedefs:     g.typedefs,
		Metadata:     g.metadata,
		Typeenums:    g.typeenums,
		Typeunions:   g.typeunions,
	}
	return parsed.Execute(w, data)
}

type typedef struct {
	Name     string
	Doc      string
	Fields   []field
	Schema   string
	Props    map[string]any
	Metadata any
}

func newType(name, doc string, fields []field, schema string, props map[string]any, metadata any) typedef {
	return typedef{
		Name:     name,
		Doc:      ensureTrailingPeriod(doc),
		Fields:   fields,
		Schema:   schema,
		Props:    props,
		Metadata: metadata,
	}
}

type field struct {
	Name          string
	Type          string
	Doc           string
	AvroFieldName string
	Tags          map[string]TagStyle
	Props         map[string]any
}

type typeenum struct {
	Name    string
	Symbols []string
}

func newTypeEnum(name string, symbols []string) typeenum {
	return typeenum{
		Name:    name,
		Symbols: symbols,
	}
}

type typeunion struct {
	Name     string
	Variants []unionVariant
	Nullable bool
}

type unionVariant struct {
	Name       string // Field name in the union struct
	Type       string // Go type
	SchemaType string // Avro schema type name for switching
}

func newTypeUnion(name string, variants []unionVariant, nullable bool) typeunion {
	return typeunion{
		Name:     name,
		Variants: variants,
		Nullable: nullable,
	}
}
