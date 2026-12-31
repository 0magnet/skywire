// Package router pkg/router/mux_shape_converge_test.go c2-net-routing
//
// Tests that the converger conserves chains on release and demotion, and stands down under
// mux.shape=auto.
package router

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/skycoin/skywire/pkg/router/routersettings"
)

// legTpIDs is every live transport of a group, in leg order.
func legTpIDs(rg *RouteGroup) []uuid.UUID {
	rg.mu.Lock()
	defer rg.mu.Unlock()
	out := make([]uuid.UUID, 0, len(rg.legs))
	for _, tp := range legTransports(rg.legs) {
		if tp != nil && !tp.Closed() {
			out = append(out, tp.Entry.ID)
		}
	}
	return out
}

// wideEmuTunnel is one ACTIVE tunnel that has taken `take` chains out of a
// pool of `standby`, so it holds take+1 legs and the pool holds the rest.
func wideEmuTunnel(t *testing.T, take, standby int) ([]*emuRig, *RouteGroup) {
	t.Helper()
	rigs := shapeEmuRig(t, 1, standby)
	active, pool := shapeSession0(rigs)
	require.Len(t, active, 1)
	for i := range take {
		require.NoError(t, rehomeChain(active[0], pool[i]), "take %d", i)
	}
	require.Equal(t, take+1, active[0].aliveLegCount(), "the tunnel must hold every chain it took")
	return rigs, active[0]
}

// TestChainCountConservedAcrossTakeAndRelease checks a released chain becomes a standby
// group with its transport alive.
func TestChainCountConservedAcrossTakeAndRelease(t *testing.T) {
	rigs, g := wideEmuTunnel(t, 2, 4)
	budget, tps := shapeChainBudget(rigs)
	legs := legTpIDs(g)

	// The arbiter's own accounting for the two takes, then a release down to
	// the idle width of two: exactly one leg goes back.
	g.mu.Lock()
	g.poolTaken = []poolTakenLeg{{tpID: legs[1], from: 4}, {tpID: legs[2], from: 6}}
	g.mu.Unlock()
	g.releasePoolLegs(time.Now(), 2)

	require.Eventually(t, func() bool { return g.aliveLegCount() == 2 }, 5*time.Second, 20*time.Millisecond,
		"the leg above the idle width must be given back")
	after, afterTps := shapeChainBudget(rigs)
	require.Equal(t, budget, after, "a release must conserve the chain budget, not spend a chain")
	require.Equal(t, tps, afterTps, "the released chain keeps its transport; nothing is closed and nothing dialed")
	require.NotNil(t, rigs[0].A.host.singleLegGroupOn(legs[2]),
		"the released chain must be back in the pool as a standby group of its own")
}

// TestShedLegsForStandbyReturnsChainsToThePool is step 4's gate: a tunnel the
// app demotes gives its extra chains BACK, it does not burn them.
func TestShedLegsForStandbyReturnsChainsToThePool(t *testing.T) {
	rigs, g := wideEmuTunnel(t, 2, 4)
	budget, tps := shapeChainBudget(rigs)
	legs := legTpIDs(g)

	g.SetTunnelRole(tunnelRoleStandby)
	g.shedLegsForStandby()

	require.Eventually(t, func() bool { return g.aliveLegCount() == 1 }, 5*time.Second, 20*time.Millisecond,
		"a pooled tunnel holds one leg whatever width it had while active")
	after, afterTps := shapeChainBudget(rigs)
	require.Equal(t, budget, after, "a demotion must never destroy a chain")
	require.Equal(t, tps, afterTps, "and must never close a transport to do it")
	for _, id := range legs[1:] {
		require.NotNil(t, rigs[0].A.host.singleLegGroupOn(id),
			"every shed chain must be a standby group of its own, ready to be taken again")
		require.True(t, rigs[0].A.host.singleLegGroupOn(id).legReserve,
			"a split-out group has no app session: it is a leg reserve, never a tunnel")
	}
}

// TestParkOfAWideTunnelConservesChains checks that a tunnel the app parks gives its legs
// back to the pool, and that the session still reaches the shape.
func TestParkOfAWideTunnelConservesChains(t *testing.T) {
	t.Cleanup(func() { routersettings.ResetApp(shapeEmuApp) })
	rigs := shapeEmuRig(t, 2, 6)
	composeTo2x2(t, rigs)
	budget, tps := shapeChainBudget(rigs)

	driveShape(t, rigs, "1x4", "1x4")
	require.Eventually(t, func() bool {
		n, _ := shapeChainBudget(rigs)
		return n == budget
	}, 5*time.Second, 20*time.Millisecond, "the whole demotion must conserve the chain budget")
	_, afterTps := shapeChainBudget(rigs)
	require.Equal(t, tps, afterTps, "and close nothing")
}

// TestShapeStepMakesOneMovePerTick is I5: however far the session is from its
// target, a tick spends one move.
func TestShapeStepMakesOneMovePerTick(t *testing.T) {
	t.Cleanup(func() { routersettings.ResetApp(shapeEmuApp) })
	rigs := shapeEmuRig(t, 2, 6)
	composeTo2x2(t, rigs)
	require.NoError(t, routersettings.SetApp(shapeEmuApp, routersettings.MuxShape.Name(), "4x1"))

	active, pool := shapeSession0(rigs)
	before := shapeOf(rigs)
	require.Equal(t, shapeVerdictMoved, shapeStep(active, pool, time.Now(), nil))
	after := shapeOf(rigs)
	require.NotEqual(t, before, after, "the tick must have made its one move")
	require.Equal(t, "2,1", after, "and exactly one: one leg of one tunnel went back to the pool")
}

// TestShapeStepNeverBreaksMinStandby checks I1, that a move breaking pool.min_standby is
// declined.
func TestShapeStepNeverBreaksMinStandby(t *testing.T) {
	t.Cleanup(func() { routersettings.ResetApp(shapeEmuApp) })
	rigs := shapeEmuRig(t, 1, 2)
	require.NoError(t, routersettings.SetApp(shapeEmuApp, routersettings.MuxShape.Name(), "1x3"))
	require.NoError(t, routersettings.Set(routersettings.PoolMinStandby.Name(), "2"))

	active, pool := shapeSession0(rigs)
	require.Len(t, pool, 2, "the pool holds exactly pool.min_standby tunnels")
	require.Equal(t, shapeVerdictHeld, shapeStep(active, pool, time.Now(), nil),
		"a compose that would strand the pool must be declined")
	require.Equal(t, 1, active[0].aliveLegCount(), "and nothing may have moved")
	require.Equal(t, "1x1", shapeOf(rigs))
}

// TestShapeStepStandsDownUnderAuto checks that under auto composed widths match the plain
// arbiter's.
func TestShapeStepStandsDownUnderAuto(t *testing.T) {
	const app = "skysocks-client-shape-auto-test"
	require.Equal(t, routersettings.ShapeAuto, routersettings.Resolve(app).Text(routersettings.MuxShape),
		"auto is the compiled default; this test is about the untouched visor")

	// Two identical rigs, one through poolArbiterRound and one through poolArbiterStep.
	round := newComposeRig(t, app, 4)
	step := newComposeRig(t, app, 4)

	require.Equal(t, shapeVerdictAuto, shapeStep([]*RouteGroup{round.active}, round.pool, time.Now(), nil),
		"under auto the converger is not in charge of the session")

	width := round.active.mux.knInt(routersettings.PoolActiveWidth)
	now := time.Now()
	for i := 0; i < width+2; i++ {
		grow := round.grow(t)
		poolArbiterRound([]*RouteGroup{round.active}, round.pool, now,
			func(_, s *RouteGroup, _ []uuid.UUID) error { return grow(s) })
		poolArbiterStep(step.active, step.pool, now, step.grow(t))
		now = now.Add(round.active.mux.knDur(routersettings.PoolLegInterval))
	}
	require.Equal(t, width, step.active.aliveLegCount(), "the reference path composes to pool.active_width")
	require.Equal(t, step.active.aliveLegCount(), round.active.aliveLegCount(),
		"and the converger's caller must compose to exactly the same width")
	require.Equal(t, step.composeGrowN, round.composeGrowN,
		"with exactly the same number of takes: auto is bit-for-bit today's arbiter")
	for _, info := range []MuxInfo{{TunnelRole: tunnelRoleActive}} {
		require.Zero(t, info.ShapeTunnels, "auto publishes no k; the app's tunnel.count still owns the count")
	}
}

// TestShapeStepHoldsUnderShapeHold checks I8, that under mux.shape_hold the target reads
// back and nothing moves.
func TestShapeStepHoldsUnderShapeHold(t *testing.T) {
	t.Cleanup(func() { routersettings.ResetApp(shapeEmuApp) })
	rigs := shapeEmuRig(t, 2, 6)
	composeTo2x2(t, rigs)
	require.NoError(t, routersettings.SetApp(shapeEmuApp, routersettings.MuxShape.Name(), "4x1"))
	require.NoError(t, routersettings.SetApp(shapeEmuApp, routersettings.MuxShapeHold.Name(), "true"))

	active, pool := shapeSession0(rigs)
	before := shapeOf(rigs)
	require.Equal(t, shapeVerdictHeld, shapeStep(active, pool, time.Now(), nil),
		"a frozen app's session must not be converged")
	require.Equal(t, before, shapeOf(rigs), "and nothing may have moved")

	// Lifting the hold hands the session straight back to the converger.
	require.NoError(t, routersettings.SetApp(shapeEmuApp, routersettings.MuxShapeHold.Name(), "false"))
	require.Equal(t, shapeVerdictMoved, shapeStep(active, pool, time.Now(), nil))
	require.NotEqual(t, before, shapeOf(rigs), "the move the hold was deferring")
}

// TestShapeStepLeavesTheTunnelCountToTheApp checks the router changes no role. Two sides
// that each park their own choice leave the router with no active tunnel at all.
func TestShapeStepLeavesTheTunnelCountToTheApp(t *testing.T) {
	t.Cleanup(func() { routersettings.ResetApp(shapeEmuApp) })
	rigs := shapeEmuRig(t, 2, 6)
	for _, spec := range []string{"1x1", "4x1"} {
		require.NoError(t, routersettings.SetApp(shapeEmuApp, routersettings.MuxShape.Name(), spec))
		now := time.Now()
		for range 10 {
			active, pool := shapeSession0(rigs)
			require.Equal(t, shapeVerdictHeld, shapeStep(active, pool, now, nil))
			now = now.Add(10 * time.Second)
		}
		require.Equal(t, "2x1", shapeOf(rigs), "the router changed the count for %s", spec)
	}
}

// TestShapeStepGivesSparesWhileATunnelIsMissing checks that the tunnels present get their
// spare legs, and that a chain stays in the pool for each tunnel the app has yet to promote.
func TestShapeStepGivesSparesWhileATunnelIsMissing(t *testing.T) {
	t.Cleanup(func() { routersettings.ResetApp(shapeEmuApp) })
	rigs := shapeEmuRig(t, 3, 6)
	require.NoError(t, routersettings.SetApp(shapeEmuApp, routersettings.MuxShape.Name(), "4x2"))
	require.NoError(t, routersettings.Set(routersettings.PoolMinStandby.Name(), "2"))
	now := time.Now()
	for range 12 {
		active, pool := shapeSession0(rigs)
		shapeStep(active, pool, now, nil)
		now = now.Add(time.Minute)
	}
	require.Equal(t, "3x2", shapeOf(rigs))
	_, pool := shapeSession0(rigs)
	require.Len(t, pool, 3, "two for pool.min_standby and one for the missing tunnel")
}
