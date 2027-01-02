// Package router pkg/router/leg_reserve_release.go c2-net-routing
//
// Closes the chains that left a tunnel and that nobody took, so the pool keeps its size.
package router

import (
	"time"

	"github.com/skycoin/skywire/pkg/router/routersettings"
)

// legReserveKeep is how long a chain stays after a split. The shape, or the app, may take it
// again in that time.
const legReserveKeep = time.Minute

// reserveRelease closes at most one chain that a split left behind. The app dials a tunnel for
// each one that became a leg, so these would only add to the pool.
func (c *shapeConverge) reserveRelease() {
	spares, reserves := 0, 0
	var worst *RouteGroup
	worstSlow := false
	for _, s := range c.pool {
		switch {
		case s == nil || s.isClosed() || !s.standbyTunnel() || s.reserveReleased.Load():
		case !s.legReserve:
			spares++
		default:
			reserves++
			slow := c.active[0].downloadSlowKnown(s.firstLegTpID(), c.now)
			switch {
			case c.now.Sub(s.reserveSince) < legReserveKeep:
			case worst == nil || slow && !worstSlow || slow == worstSlow && s.reserveSince.Before(worst.reserveSince):
				worst, worstSlow = s, slow
			}
		}
	}
	// A tunnel that misses a leg, or an app with few standbys, may still need one.
	keep := max(0, c.active[0].mux.knInt(routersettings.PoolMinStandby)+len(c.active)-spares)
	if !c.current().Equal(c.target) {
		keep = max(keep, len(c.active))
	}
	if worst == nil || reserves <= keep || !worst.reserveReleased.CompareAndSwap(false, true) {
		return
	}
	worst.logger.Infof("Released the chain of :%d, which no tunnel took for %s", worst.desc.SrcPort(), legReserveKeep)
	worst.setCloseReason("pool: no tunnel took this chain back")
	go worst.Close() //nolint:errcheck // the peer may be gone, the rules go either way
}
