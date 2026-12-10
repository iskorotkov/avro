// Package buildversion reports the module version a binary was built from.
package buildversion

import (
	"cmp"
	"runtime/debug"
)

const unknown = "unknown"

// Read returns the version of the module that contains the running main package.
func Read() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return unknown
	}
	return resolveVersion(info.Main)
}

func resolveVersion(m debug.Module) string {
	if m.Replace != nil {
		m = *m.Replace
	}
	return cmp.Or(m.Version, unknown)
}
