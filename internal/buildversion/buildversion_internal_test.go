package buildversion

import (
	"runtime/debug"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestResolveVersion(t *testing.T) {
	tests := []struct {
		name   string
		module debug.Module
		want   string
	}{
		{
			name:   "tagged module",
			module: debug.Module{Version: "v2.36.0"},
			want:   "v2.36.0",
		},
		{
			name:   "replaced module",
			module: debug.Module{Version: "v2.36.0", Replace: &debug.Module{Version: "(devel)"}},
			want:   "(devel)",
		},
		{
			name:   "missing version",
			module: debug.Module{},
			want:   unknown,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.want, resolveVersion(test.module))
		})
	}
}
