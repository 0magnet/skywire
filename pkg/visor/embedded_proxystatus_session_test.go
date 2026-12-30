package visor

import (
	"testing"

	"github.com/skycoin/skywire/pkg/app/appserver"
	"github.com/skycoin/skywire/pkg/cipher"
	"github.com/skycoin/skywire/pkg/skyenv"
	"github.com/skycoin/skywire/pkg/visor/visorconfig"
)

// TestNamedProxySessionGetsItsOwnStatus checks a skysocks client under another name is told
// its tunnels' shape, as the default one is, and that no other app is.
func TestNamedProxySessionGetsItsOwnStatus(t *testing.T) {
	pk, _ := cipher.GenerateKeyPair()
	v := &Visor{conf: &visorconfig.V1{
		Common: &visorconfig.Common{PK: pk},
		Launcher: &visorconfig.Launcher{Apps: []appserver.AppConfig{
			{Name: skyenv.SkysocksClientName},
			{Name: "work", Binary: skyenv.SkysocksClientName},
			{Name: "home", Args: []string{"app", skyenv.SkysocksClientName, "--addr", ":1090"}},
			{Name: skyenv.VPNClientName},
		}},
	}}
	for _, name := range []string{skyenv.SkysocksClientName, "work", "home"} {
		snap, ok := v.skysocksStatusSnapshot(name)
		if !ok || snap.App != name {
			t.Errorf("%s: app %q ok %v, want its own snapshot", name, snap.App, ok)
		}
	}
	for _, name := range []string{skyenv.VPNClientName, "unknown"} {
		if _, ok := v.skysocksStatusSnapshot(name); ok {
			t.Errorf("%s must get no skysocks snapshot", name)
		}
	}
}
