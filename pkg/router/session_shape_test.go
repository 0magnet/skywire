// Package router pkg/router/session_shape_test.go c2-net-routing
package router

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/skycoin/skywire/pkg/router/routersettings"
)

// activeLegIDs is the transports a group stripes over.
func activeLegIDs(rg *RouteGroup) []uuid.UUID {
	rg.mu.Lock()
	defer rg.mu.Unlock()
	var out []uuid.UUID
	for i, lg := range rg.legs {
		if lg.tp != nil && !rg.mux.isLegStandby(i) {
			out = append(out, lg.tp.Entry.ID)
		}
	}
	return out
}

// TestSessionShapeKeepsOneLegPerTunnel checks a policy's 4x2 ends with one carrying leg and
// one spare per tunnel on both ends, and that the spare takes over.
func TestSessionShapeKeepsOneLegPerTunnel(t *testing.T) {
	rigs := shapeEmuRig(t, 2, 10)
	for _, r := range rigs {
		r.A.rg.setSessionShape("4x2")
	}
	now := time.Now()
	for range 60 {
		if shapeOf(rigs) == "4x2" {
			break
		}
		active, pool := shapeSession0(rigs)
		poolArbiterRound(active, pool, now, nil)
		shapeAppStep(rigs, now)
		now = now.Add(10 * time.Second)
		time.Sleep(20 * time.Millisecond)
	}
	require.Equal(t, "4x2", shapeOf(rigs))

	active, _ := shapeSession0(rigs)
	require.Len(t, active, 4)
	for _, rg := range active {
		require.Len(t, activeLegIDs(rg), 1, "tunnel :%d stripes one stream over its spare", rg.desc.SrcPort())
	}
	peers := 0
	for _, r := range rigs {
		for _, rg := range r.B.host.allGroups() {
			if rg.isClosed() || rg.aliveLegCount() != 2 {
				continue
			}
			peers++
			require.Eventually(t, func() bool { return len(activeLegIDs(rg)) == 1 }, 5*time.Second, 20*time.Millisecond,
				"the exit must not send on the spare either")
		}
		break // every rig shares one host
	}
	require.Equal(t, 4, peers)

	g := active[0]
	first, spare := legTpIDs(g)[0], legTpIDs(g)[1]
	require.Equal(t, 1, g.pruneDeadLegs([]uuid.UUID{first}, "test", "liveness-dead"))
	require.Equal(t, []uuid.UUID{spare}, activeLegIDs(g), "the spare must carry at once")
}

// TestMuxShapeOverridesSessionShape checks an operator's mux.shape wins and auto does not.
func TestMuxShapeOverridesSessionShape(t *testing.T) {
	t.Cleanup(func() { routersettings.ResetApp(shapeEmuApp) })
	rg := shapeEmuRig(t, 1, 0)[0].A.rg
	require.Equal(t, routersettings.ShapeAuto, rg.shapeSpec())
	rg.setSessionShape("4x2")
	require.Equal(t, "4x2", rg.shapeSpec())
	require.NoError(t, routersettings.SetApp(shapeEmuApp, routersettings.MuxShape.Name(), "2x2"))
	rg.refreshKnobs()
	require.Equal(t, "2x2", rg.shapeSpec())
	rg.setSessionShape("nonsense")
	require.Equal(t, "4x2", rg.sessionShape, "an unreadable shape is ignored")
}

// TestTopUpBacksOffWithoutASecondPath checks a group that finds no second path asks for one
// less and less often.
func TestTopUpBacksOffWithoutASecondPath(t *testing.T) {
	rg, _, _ := createMuxRouteGroup(t, 1)
	now := time.Now()
	require.True(t, rg.topUpDue(now))
	step := rg.knDur(routersettings.LegLivenessInterval)
	for range 10 {
		rg.noteTopUp(false, now)
		require.False(t, rg.topUpDue(now.Add(step-time.Second)))
		require.True(t, rg.topUpDue(now.Add(step)))
		step = min(2*step, topUpBackoffMax)
	}
	rg.noteTopUp(true, now)
	require.True(t, rg.topUpDue(now), "a leg that arrived ends the back-off")
}
