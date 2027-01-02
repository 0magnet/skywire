// Package router pkg/router/leg_direct.go c2-net-routing
//
// Gives each tunnel of a policy shaped session a direct leg beside its multihop leg.
package router

import (
	"fmt"
	"slices"

	"github.com/google/uuid"

	"github.com/skycoin/skywire/pkg/cipher"
	"github.com/skycoin/skywire/pkg/router/routersettings"
	"github.com/skycoin/skywire/pkg/routing"
	tptypes "github.com/skycoin/skywire/pkg/transport/types"
)

// legDirectHost is what a tunnel needs from the router to get a direct leg.
type legDirectHost interface {
	legDirectHops(local, remote cipher.PubKey) []routing.Hop
	legDirectDial(g *RouteGroup, hop routing.Hop) error
}

// legDirectHops lists the direct transports to remote that may carry a leg, best first.
func (r *router) legDirectHops(local, remote cipher.PubKey) []routing.Hop {
	if r.conf.MinHops > 1 {
		return nil
	}
	var out []routing.Hop
	for _, route := range r.directRoutes(local, remote) {
		tp := r.tm.Transport(route[0].TpID)
		if tp == nil || tp.Entry.Type == tptypes.DMSG || !poolPlanAdmitted(nil, 0, route, tp) {
			continue
		}
		out = append(out, route[0])
	}
	return out
}

func (r *router) legDirectDial(g *RouteGroup, hop routing.Hop) error {
	fwd := []routing.Hop{hop}
	return r.AddMuxRouteByHops(g.desc, fwd, reverseHops(fwd))
}

// legDirectWanted reports whether g should hold a direct and a multihop leg. Only the
// measured placement uses them apart, and a dial with a hop floor must not go direct.
func (rg *RouteGroup) legDirectWanted() bool {
	return !rg.legDirectRefusedRead() && rg.legDirectionMeasured()
}

func (rg *RouteGroup) legDirectRefusedRead() bool {
	rg.mu.Lock()
	defer rg.mu.Unlock()
	return rg.legDirectRefused
}

func (rg *RouteGroup) legDirectRefuse(refused bool) {
	rg.mu.Lock()
	defer rg.mu.Unlock()
	rg.legDirectRefused = refused
}

// legClasses lists the live legs by class.
func (rg *RouteGroup) legClasses() (direct, multihop []uuid.UUID) {
	rg.mu.Lock()
	defer rg.mu.Unlock()
	for _, lg := range rg.legs {
		switch {
		case lg.tp == nil || lg.tp.Closed():
		case rg.mux.legIsDirectTp(lg.tp):
			direct = append(direct, lg.tp.Entry.ID)
		default:
			multihop = append(multihop, lg.tp.Entry.ID)
		}
	}
	return direct, multihop
}

// legSoleOfClass reports whether a split of leg id would leave g with one class of legs.
func (rg *RouteGroup) legSoleOfClass(id uuid.UUID) bool {
	direct, multihop := rg.legClasses()
	return (len(direct) == 1 && direct[0] == id) || (len(multihop) == 1 && multihop[0] == id)
}

// composeDirect makes at most one move toward a direct and a multihop leg in each tunnel of
// two legs or more. The leg that is then too many goes back to the pool by the shape.
func (c *shapeConverge) composeDirect() bool {
	from := c.current()
	var hops []routing.Hop
	uses := map[uuid.UUID]int{}
	for _, g := range c.active {
		direct, _ := g.legClasses()
		for _, id := range direct {
			uses[id]++
		}
	}
	for i, g := range c.widest() {
		if i >= len(c.target.Legs) || c.target.Legs[i] < 2 || !g.legDirectWanted() {
			continue
		}
		host, ok := g.rehomeHost.(legDirectHost)
		if !ok {
			continue
		}
		direct, multihop := g.legClasses()
		switch {
		case len(direct) > 0 && len(multihop) > 0:
		case len(multihop) == 0:
			if c.compose(g, from, fmt.Sprintf("tunnel :%d has no multihop leg", g.desc.SrcPort())) {
				return true
			}
		case !g.poolTakeDue(c.now) || g.healInFlight.Load():
		default:
			if hops == nil {
				hops = host.legDirectHops(g.desc.DstPK(), g.desc.SrcPK())
			}
			if c.directAdd(g, host, hops, uses, from) {
				return true
			}
		}
	}
	return false
}

// directAdd gives g a direct leg on the transport that the fewest tunnels use. They may
// share it, and a download there counts on its share only.
func (c *shapeConverge) directAdd(g *RouteGroup, host legDirectHost, hops []routing.Hop, uses map[uuid.UUID]int, from Shape) bool {
	hops = slices.DeleteFunc(slices.Clone(hops), func(h routing.Hop) bool { return shapeRetries.backedOff(h.TpID, c.now) })
	if len(hops) == 0 {
		return false
	}
	hop := slices.MinFunc(hops, func(a, b routing.Hop) int { return uses[a.TpID] - uses[b.TpID] })
	var taken poolCandidate
	how, err := "dialed on the direct transport", error(nil)
	if s := c.directReserve(hop.TpID); s != nil {
		how, taken = "re-homed in place", poolCandidate{rg: s, plan: poolLegPlan{firstTp: hop.TpID, port: s.desc.DstPort()}}
		err = rehomeChain(g, s)
	} else {
		err = host.legDirectDial(g, hop)
	}
	if err != nil {
		step := shapeRetries.fail(hop.TpID, c.now, g.knDur(routersettings.ShapeRetryBackoff))
		g.logger.WithError(err).WithField("tp_id", hop.TpID).
			Infof("Shape: tunnel :%d got no direct leg; not retrying that transport for %v", g.desc.SrcPort(), step)
		return false
	}
	shapeRetries.ok(hop.TpID)
	g.parkSpareLeg(hop.TpID)
	reason := fmt.Sprintf("shape %s -> %s: tunnel :%d has no direct leg for uploads", from, c.target, g.desc.SrcPort())
	g.notePoolLegTaken(taken, c.now, reason, how)
	c.done(MuxEventPoolLegTaken, from, reason+" ("+how+")")
	return true
}

// directReserve is a pooled chain on transport id that a split left behind. A standby tunnel
// of the app is not taken.
func (c *shapeConverge) directReserve(id uuid.UUID) *RouteGroup {
	for _, s := range c.pool {
		if s != nil && s.legReserve && !s.isClosed() && !s.reserveReleased.Load() && s.standbyTunnel() && s.aliveLegCount() == 1 && s.firstLegTpID() == id {
			return s
		}
	}
	return nil
}
