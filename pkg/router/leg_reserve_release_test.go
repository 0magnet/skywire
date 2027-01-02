// Package router pkg/router/leg_reserve_release_test.go c2-net-routing
package router

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/skycoin/skywire/pkg/logging"
	"github.com/skycoin/skywire/pkg/routing"
)

// reserveStandby is a standby tunnel as the app dials it.
func reserveStandby(t *testing.T, shared *emuShared, n int) *emuRig {
	t.Helper()
	r := newEmuRig(t, emuOpts{Legs: []emuLegSpec{directionLeg("m", 5*emuMB, 5*emuMB, 150*time.Millisecond)},
		Directional: true, LegState: true, LegRehome: true, Shared: shared, RidBase: 20 * n,
		SrcPort: routing.Port(1 + 2*n), DstPort: routing.Port(2 + 2*n)}) //nolint:gosec // small
	r.A.rg.SetAppName(shapeEmuApp)
	r.A.rg.SetTunnelRole(tunnelRoleStandby)
	r.A.rg.setSessionShape("2x2")
	return r
}

// TestPoolKeepsItsSize replaces a leg many times, as a slow download does. Each time the app
// dials a tunnel for the standby that became the leg.
func TestPoolKeepsItsSize(t *testing.T) {
	ml := logging.NewMasterLogger()
	ml.SetLevel(logging.PanicLevel)
	shared := newEmuShared(ml)
	var rigs []*emuRig
	for n := range 10 {
		rigs = append(rigs, reserveStandby(t, shared, n))
	}
	rigs[0].A.rg.SetTunnelRole(tunnelRoleActive)
	rigs[1].A.rg.SetTunnelRole(tunnelRoleActive)

	now := time.Now()
	tick := func() {
		active, pool := shapeSession0(rigs)
		poolArbiterRound(active, pool, now, nil)
	}
	size := func() (groups, legs int) {
		active, pool := shapeSession0(rigs)
		for _, g := range append(active, pool...) {
			legs += g.aliveLegCount()
		}
		return len(active) + len(pool), legs
	}
	settle := func() {
		for range 8 {
			now = now.Add(20 * time.Second)
			tick()
			time.Sleep(20 * time.Millisecond)
		}
	}
	settle()
	require.Equal(t, "2x2", shapeOf(rigs))
	groups, legs := size()
	tunnels := func() (n int) {
		active, pool := shapeSession0(rigs)
		for _, g := range append(active, pool...) {
			if !g.legReserve {
				n++
			}
		}
		return n
	}
	dialed := tunnels()
	same := func() bool {
		g, l := size()
		return g == groups && l == legs
	}
	for n := range 8 {
		g := rigs[n%2].A.rg
		_, err := g.splitLeg(legTpIDs(g)[0], "the download was slow")
		require.NoError(t, err)
		more, _ := size()
		require.Equal(t, groups+1, more, "the chain waits in the pool at first")
		settle()
		if tunnels() < dialed {
			rigs = append(rigs, reserveStandby(t, shared, 10+n))
		}
		settle()
		require.Eventually(t, same, 10*time.Second, 50*time.Millisecond, "after %d replacements", n+1)
	}
	require.Equal(t, "2x2", shapeOf(rigs))
}

// TestReleasedReserveIsNotTaken checks a chain that is closing does not become a leg, as the
// close waits for the peer.
func TestReleasedReserveIsNotTaken(t *testing.T) {
	ml := logging.NewMasterLogger()
	ml.SetLevel(logging.PanicLevel)
	shared := newEmuShared(ml)
	active, spare := reserveStandby(t, shared, 0).A.rg, reserveStandby(t, shared, 1).A.rg
	require.Len(t, poolCandidates(active, []*RouteGroup{spare}, nil), 1)
	spare.reserveReleased.Store(true)
	require.Empty(t, poolCandidates(active, []*RouteGroup{spare}, nil))
}
