// Package router pkg/router/leg_direct_test.go c2-net-routing
package router

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/skycoin/skywire/pkg/cipher"
	"github.com/skycoin/skywire/pkg/transport"
	tptypes "github.com/skycoin/skywire/pkg/transport/types"
)

// TestLegDirectHops checks the router offers every direct transport to the exit but dmsg,
// and none when the visor asks for more than one hop.
func TestLegDirectHops(t *testing.T) {
	pk, sk := cipher.GenerateKeyPair()
	exit, _ := cipher.GenerateKeyPair()
	relay, _ := cipher.GenerateKeyPair()
	r := newAdoptRouter(t, pk, sk)
	want := map[uuid.UUID]bool{}
	for _, tp := range []struct {
		remote cipher.PubKey
		kind   tptypes.Type
		leg    bool
	}{{exit, tptypes.STCPR, true}, {exit, tptypes.SUDPH, true}, {exit, tptypes.DMSG, false}, {relay, tptypes.STCPR, false}} {
		mt := transport.NewManagedTransportForTest(nil)
		mt.Entry = transport.MakeEntry(pk, tp.remote, tp.kind, transport.LabelUser)
		r.tm.InjectTransportForTest(mt)
		if tp.leg {
			want[mt.Entry.ID] = true
		}
	}
	got := map[uuid.UUID]bool{}
	for _, hop := range r.legDirectHops(pk, exit) {
		require.Equal(t, pk, hop.From)
		require.Equal(t, exit, hop.To)
		got[hop.TpID] = true
	}
	require.Equal(t, want, got)
	r.conf.MinHops = 2
	require.Empty(t, r.legDirectHops(pk, exit))
}
