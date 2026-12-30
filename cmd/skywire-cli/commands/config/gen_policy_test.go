package cliconfig

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/skycoin/skywire/pkg/visor/visorconfig"
)

// TestRoutingPolicyDefault checks adaptive is written when no policy is set, and an explicit
// one wins, "none" included. A policy from the old config is not kept.
func TestRoutingPolicyDefault(t *testing.T) {
	oldConf, oldCache, oldPolicy, oldServices := conf, oldConfCache, policyPerDial, services
	t.Cleanup(func() { conf, oldConfCache, policyPerDial, services = oldConf, oldCache, oldPolicy, oldServices })
	services = visorconfig.Services{}
	for _, tt := range []struct{ set, old, want string }{
		{"", "", "preset:adaptive"},
		{"", "none", "preset:adaptive"},
		{"none", "", "none"},
		{"none", "preset:adaptive", "none"},
		{"preset:rotating-bw", "", "preset:rotating-bw"},
	} {
		conf, policyPerDial = new(visorconfig.V1), tt.set
		oldConfCache = &visorconfig.V1{Routing: &visorconfig.Routing{PolicyPerDial: tt.old}}
		configureRouting()
		require.Equal(t, tt.want, conf.Routing.PolicyPerDial, "set %q, old config %q", tt.set, tt.old)
	}
}
