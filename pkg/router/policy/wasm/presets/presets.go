// Package presets pkg/router/policy/wasm/presets/presets.go c2-net-routing
//
// The compiled-in presets of pkg/router/policy/preset by name. manifest.json lists them, so a
// new preset needs a line there.
package presets

import (
	_ "embed"
	"encoding/json"
	"slices"
)

//go:embed manifest.json
var manifestJSON []byte

var descriptions = loadManifest()

func loadManifest() map[string]string {
	m := map[string]string{}
	_ = json.Unmarshal(manifestJSON, &m) //nolint:errcheck
	return m
}

// Has reports whether name is a compiled-in preset (manifest membership).
func Has(name string) bool {
	_, ok := descriptions[name]
	return ok
}

// Describe returns the one-line manifest description for a preset name,
// if it exists.
func Describe(name string) (string, bool) {
	s, ok := descriptions[name]
	return s, ok
}

// Names returns the available WASM preset names, sorted.
func Names() []string {
	names := make([]string, 0, len(descriptions))
	for n := range descriptions {
		names = append(names, n)
	}
	slices.Sort(names)
	return names
}
