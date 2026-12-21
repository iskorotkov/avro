package avro

import (
	"go/parser"
	"go/token"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRootPackage_ImportsNoModulePackages(t *testing.T) {
	modulePath := reflect.TypeFor[Config]().PkgPath()

	for _, file := range listSourceFiles(t) {
		t.Run(file, func(t *testing.T) {
			got := slices.DeleteFunc(parseImports(t, file), func(path string) bool {
				return !isModulePackage(modulePath, path)
			})

			assert.Empty(t, got, "importing own module breaks go.mod replace of another module path with this one")
		})
	}
}

func listSourceFiles(t *testing.T) []string {
	t.Helper()

	files, err := filepath.Glob("*.go")
	require.NoError(t, err)

	return slices.DeleteFunc(files, func(file string) bool {
		return strings.HasSuffix(file, "_test.go")
	})
}

func parseImports(t *testing.T, file string) []string {
	t.Helper()

	parsed, err := parser.ParseFile(token.NewFileSet(), file, nil, parser.ImportsOnly)
	require.NoError(t, err)

	paths := make([]string, 0, len(parsed.Imports))
	for _, spec := range parsed.Imports {
		path, err := strconv.Unquote(spec.Path.Value)
		require.NoError(t, err)
		paths = append(paths, path)
	}
	return paths
}

func isModulePackage(modulePath, path string) bool {
	return path == modulePath || strings.HasPrefix(path, modulePath+"/")
}
