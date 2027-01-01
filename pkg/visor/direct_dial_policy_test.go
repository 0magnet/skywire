//go:build !tinygo

package visor

import (
	"errors"
	"testing"

	"github.com/skycoin/skywire/pkg/cipher"
	"github.com/skycoin/skywire/pkg/router"
	"github.com/skycoin/skywire/pkg/router/policy"
)

// A visor-wide striping preset must leave the visor's own direct and relay
// dials alone and still steer a named app off the direct path.
func TestDirectDialPolicyCheckVisorWide(t *testing.T) {
	pe, err := loadPolicyEngine("preset:rotating-bw", nil, t.Logf)
	if err != nil {
		t.Fatalf("load preset:rotating-bw: %v", err)
	}
	check := directDialPolicyCheck(policy.NewHook(pe.engine), func(cipher.PubKey) bool { return false })
	peer, _ := cipher.GenerateKeyPair()

	if err := check(peer, "stcpr", "", false); err != nil {
		t.Errorf("visor direct dial refused: %v", err)
	}
	if err := check(peer, "stcpr", "", true); err != nil {
		t.Errorf("visor relay dial refused: %v", err)
	}
	if err := check(peer, "stcpr", "skysocks-client", true); err != nil {
		t.Errorf("app relay hop refused: %v", err)
	}
	if err := check(peer, "stcpr", "skysocks-client", false); !errors.Is(err, router.ErrPolicyAvoidDirect) {
		t.Errorf("app direct dial: got %v, want ErrPolicyAvoidDirect", err)
	}
}

// The adaptive preset gives each direction a leg, so an app gets a routed group although a
// direct transport exists. A same-LAN peer and the visor's own dials stay direct.
func TestDirectDialPolicyCheckAdaptive(t *testing.T) {
	pe, err := loadPolicyEngine("preset:adaptive", nil, t.Logf)
	if err != nil {
		t.Fatalf("load preset:adaptive: %v", err)
	}
	peer, _ := cipher.GenerateKeyPair()
	for _, tc := range []struct {
		name, app string
		sameLAN   bool
		want      error
	}{
		{"app", "skysocks-client", false, router.ErrPolicyAvoidDirect},
		{"app on the LAN", "skysocks-client", true, nil},
		{"chat", "skychat", false, nil},
		{"visor", "", false, nil},
	} {
		check := directDialPolicyCheck(policy.NewHook(pe.engine), func(cipher.PubKey) bool { return tc.sameLAN })
		if err := check(peer, "stcpr", tc.app, false); !errors.Is(err, tc.want) {
			t.Errorf("%s: got %v, want %v", tc.name, err, tc.want)
		}
	}
}

// A same-LAN destination keeps its direct transport even for a named app.
func TestDirectDialPolicyCheckSameLANPassthrough(t *testing.T) {
	pe, err := loadPolicyEngine("preset:rotating-bw", nil, t.Logf)
	if err != nil {
		t.Fatalf("load preset:rotating-bw: %v", err)
	}
	check := directDialPolicyCheck(policy.NewHook(pe.engine), func(cipher.PubKey) bool { return true })
	peer, _ := cipher.GenerateKeyPair()
	if err := check(peer, "stcpr", "skysocks-client", false); err != nil {
		t.Errorf("same-LAN app dial refused: %v", err)
	}
}
