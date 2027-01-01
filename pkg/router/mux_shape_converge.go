// Package router pkg/router/mux_shape_converge.go c2-net-routing
//
// Moves a session toward mux.shape, one move per tick, without dialing or closing chains.
// "auto" stays with the arbiter. See docs/design/mux-shape-axis.md.
package router

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/skycoin/skywire/pkg/router/routersettings"
)

// shapeVerdict is what one shapeStep did with a session.
type shapeVerdict int

const (
	// shapeVerdictAuto: mux.shape=auto, so the converger is not in charge and
	// the caller runs today's arbiter unchanged.
	shapeVerdictAuto shapeVerdict = iota
	// shapeVerdictHeld: an explicit shape owns this session and no move was
	// made — it is converged, or every candidate move was blocked.
	shapeVerdictHeld
	// shapeVerdictMoved: one move was made. Per I5 that is the session's whole
	// budget for this tick.
	shapeVerdictMoved
)

// MuxShapeMove is a session's last shape move, reported as MuxInfo.LastMove. Move is one of
// four mux event names.
type MuxShapeMove struct {
	Move   string    `json:"move"`
	From   string    `json:"from"`
	To     string    `json:"to"`
	Reason string    `json:"reason"`
	At     time.Time `json:"at"`
}

// shapeLedger is the move history per (app, exit) and the converger's only state between
// ticks.
type shapeLedger struct {
	mu      sync.Mutex
	entries map[shapeSession]*shapeLedgerEntry
}

type shapeLedgerEntry struct {
	counts map[string]uint64
	last   MuxShapeMove
	seen   time.Time
}

var shapeMoves = &shapeLedger{entries: map[shapeSession]*shapeLedgerEntry{}}

// shapeLedgerTTL drops the record of a session whose groups have all gone. It
// is long enough that a session that merely goes quiet keeps its history.
const shapeLedgerTTL = time.Hour

// note records one move and prunes sessions nothing has touched for the TTL,
// so a visor that opens and closes sessions all day does not accumulate them.
func (l *shapeLedger) note(key shapeSession, m MuxShapeMove) {
	l.mu.Lock()
	defer l.mu.Unlock()
	e := l.entries[key]
	if e == nil {
		e = &shapeLedgerEntry{counts: map[string]uint64{}}
		l.entries[key] = e
	}
	e.counts[m.Move]++
	e.last = m
	e.seen = m.At
	for k, v := range l.entries {
		if k != key && !v.seen.IsZero() && m.At.Sub(v.seen) > shapeLedgerTTL {
			delete(l.entries, k)
		}
	}
}

// read returns a copy of one session's counters and last move.
func (l *shapeLedger) read(key shapeSession) (map[string]uint64, *MuxShapeMove) {
	l.mu.Lock()
	defer l.mu.Unlock()
	e := l.entries[key]
	if e == nil {
		return nil, nil
	}
	counts := make(map[string]uint64, len(e.counts))
	maps.Copy(counts, e.counts)
	last := e.last
	return counts, &last
}

// shapeSessionKey names the session a set of active tunnels belongs to.
func shapeSessionKey(active []*RouteGroup) shapeSession {
	for _, g := range active {
		if g != nil {
			return sessionKeyFor(g)
		}
	}
	return shapeSession{}
}

// shapeStep makes at most one move toward mux.shape for one session. grow is the compose
// fallback without the capability and may be nil.
func shapeStep(active, pool []*RouteGroup, now time.Time,
	grow func(g, standby *RouteGroup, exclude []uuid.UUID) error) shapeVerdict {
	live := make([]*RouteGroup, 0, len(active))
	for _, g := range active {
		if g != nil && g.mux != nil && !g.isClosed() && g.TunnelRole() == tunnelRoleActive {
			// Refresh knobs here, so a new mux.shape acts on the next tick.
			g.refreshKnobs()
			live = append(live, g)
		}
	}
	if len(live) == 0 {
		return shapeVerdictAuto
	}
	target, source := shapeTarget(live[0].shapeSpec(), nil)
	if source != shapeSourceKnob || target.Tunnels() < 1 {
		return shapeVerdictAuto
	}
	legSpeedsShare(live, now)
	for _, g := range live {
		g.uploadPlace(time.Now()) // an idle tunnel has no other tick, and its next request has to go right
	}
	frozen := live[0].knobs().Bool(routersettings.MuxShapeHold)
	if downloadPlace(live, now, frozen) {
		return shapeVerdictMoved
	}
	if frozen {
		// I8, the app froze its tunnels, so only the moves stop.
		live[0].logger.Debugf("Shape %s deferred; mux.shape_hold is set", target)
		return shapeVerdictHeld
	}
	// Keep sampling the load marks, which I7 reads and the arbiter no longer updates here.
	for _, g := range live {
		_, _ = g.poolLoadSignal(now)
	}

	c := &shapeConverge{key: shapeSessionKey(live), active: live, pool: pool, now: now, grow: grow, target: target}
	if c.composeDirect() {
		return shapeVerdictMoved
	}
	if c.current().Equal(target) {
		return shapeVerdictHeld
	}
	if c.move() {
		return shapeVerdictMoved
	}
	return shapeVerdictHeld
}

// shapeConverge is one session's convergence decision, with the inputs it
// needs gathered once.
type shapeConverge struct {
	key    shapeSession
	active []*RouteGroup
	pool   []*RouteGroup
	now    time.Time
	grow   func(g, standby *RouteGroup, exclude []uuid.UUID) error
	target Shape
}

// current is the session's measured shape.
func (c *shapeConverge) current() Shape {
	legs := make([]int, 0, len(c.active))
	for _, g := range c.active {
		legs = append(legs, g.aliveLegCount())
	}
	return newShape(legs)
}

// widest orders the session's tunnels the way Shape orders its entries — most
// legs first — so index i of the ordering lines up with entry i of the shape.
func (c *shapeConverge) widest() []*RouteGroup {
	out := append([]*RouteGroup(nil), c.active...)
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j].aliveLegCount() > out[j-1].aliveLegCount(); j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}

// move makes at most one move, and only to leg widths. The app owns the tunnel count, since
// only it can put streams on a tunnel, and SetTunnelRole gives a parked tunnel's legs back.
func (c *shapeConverge) move() bool {
	from := c.current()
	order := c.widest()
	kCur, kTgt := len(order), c.target.Tunnels()

	if kCur > kTgt {
		c.blocked(from, "waiting for the app to park a tunnel")
		return false
	}
	if kCur < kTgt {
		// Free a chain from any over-wide tunnel, so the app has one more to promote.
		for _, g := range c.overWide(order) {
			if c.decompose(g, from, "freeing a chain for the tunnel the target still wants") {
				return true
			}
		}
		c.blocked(from, "waiting for the app to promote a tunnel")
		// The tunnels that are here still get their spares, or one dead route ends a download.
	}
	// Wrong widths. A declined move falls through to the next mismatch.
	for i, g := range order {
		have, want := g.aliveLegCount(), c.target.Legs[i]
		switch {
		case have > want:
			if c.decompose(g, from, fmt.Sprintf("tunnel :%d holds %d legs, the target wants %d", g.desc.SrcPort(), have, want)) {
				return true
			}
		case have < want:
			if c.compose(g, from, fmt.Sprintf("tunnel :%d holds %d legs, the target wants %d", g.desc.SrcPort(), have, want)) {
				return true
			}
		}
	}
	return false
}

// overWide is every tunnel holding more legs than any entry of the target asks
// for — chains that are certain to be wanted elsewhere, widest first.
func (c *shapeConverge) overWide(order []*RouteGroup) []*RouteGroup {
	max := 0
	for _, n := range c.target.Legs {
		if n > max {
			max = n
		}
	}
	out := make([]*RouteGroup, 0, len(order))
	for _, g := range order {
		if g.aliveLegCount() > max {
			out = append(out, g)
		}
	}
	return out
}

// compose takes the best pooled chain and makes it a leg of g — the arbiter's
// own take, under the shape's reasons instead of the load latch's.
func (c *shapeConverge) compose(g *RouteGroup, from Shape, why string) bool {
	if !g.poolTakeDue(c.now) { // I5
		c.blocked(from, "the compose is inside pool.leg_interval")
		return false
	}
	if g.healInFlight.Load() {
		c.blocked(from, "the self-heal top-up is already dialing this group's missing leg")
		return false
	}
	sibling := c.heldFirstHops(g) // I2 + I3
	cands := poolCandidates(g, c.pool, sibling)
	if direct, multihop := g.legClasses(); len(direct) > 0 && len(multihop) == 0 && g.legDirectWanted() {
		cands = slices.DeleteFunc(cands, func(x poolCandidate) bool { return len(x.plan.fwd) == 1 })
	}
	if len(cands) == 0 {
		c.blocked(from, "no pooled chain is takeable; every standby shares a first hop with an active tunnel (I2/I3) or has the wrong length (leg.hops_match)")
		return false
	}
	missing := max(0, c.target.Tunnels()-len(c.active))                                // tunnels the app has yet to promote
	if min := g.mux.knInt(routersettings.PoolMinStandby); len(cands)-1 < min+missing { // I1
		c.blocked(from, fmt.Sprintf("taking it would leave %d standby, pool.min_standby=%d and %d tunnel(s) are missing", len(cands)-1, min, missing))
		return false
	}
	// A chain whose last re-home went unanswered is left alone for its backoff
	// exactly as a leg is, and the next-best candidate is taken instead.
	cand := cands[0]
	picked := false
	for _, x := range cands {
		if first := x.rg.firstLegTpID(); !shapeRetries.backedOff(first, c.now) && !g.downloadSlowKnown(first, c.now) {
			cand, picked = x, true
			break
		}
	}
	if !picked {
		c.blocked(from, fmt.Sprintf("all %d takeable chains are inside their retry backoff or were slow", len(cands)))
		return false
	}
	tp := cand.rg.firstLegTpID()
	how := "re-homed in place"
	err := rehomeChain(g, cand.rg)
	if (errors.Is(err, ErrRehomeUnsupported) || errors.Is(err, ErrRehomeNoAck)) && c.grow != nil {
		how = "dialed on the pool's plan"
		err = c.grow(g, cand.rg, heldFirstHopIDs(sibling))
	}
	if err != nil {
		if errors.Is(err, ErrRehomeNoAck) || errors.Is(err, ErrRehomeUnsupported) {
			step := shapeRetries.fail(tp, c.now, g.knDur(routersettings.ShapeRetryBackoff))
			g.logger.WithError(err).WithField("tp_id", tp).
				Infof("Shape %s -> %s deferred: standby :%d did not ack its re-home into tunnel :%d; not retrying that chain until %s (%v)",
					from, c.target, cand.plan.port, g.desc.SrcPort(), c.now.Add(step).Format(time.RFC3339), step)
			return false
		}
		g.logger.WithError(err).Debugf("Shape: could not take the chain of :%d", cand.plan.port)
		c.blocked(from, fmt.Sprintf("the chain of standby :%d could not be taken: %v", cand.plan.port, err))
		return false
	}
	shapeRetries.ok(tp)
	reason := fmt.Sprintf("shape %s -> %s: %s", from, c.target, why)
	g.notePoolLegTaken(cand, c.now, reason, how)
	c.done(MuxEventPoolLegTaken, from, reason+fmt.Sprintf("; standby :%d became a leg of tunnel :%d (%s)",
		cand.plan.port, g.desc.SrcPort(), how))
	return true
}

// decompose splits g's last leg into a standby group. It never closes the transport instead
// (I4).
func (c *shapeConverge) decompose(g *RouteGroup, from Shape, why string) bool {
	if !g.splitOnRelease() { // the router-side operator hold, I8
		c.blocked(from, "leg.split_on_release is off, and a shape move never closes a chain (I4)")
		return false
	}
	if g.shapeBusy(c.now) {
		// splitLeg quiesces the leg for leg.rehome_ack_timeout, so do not split a carrying tunnel
		// (I7).
		c.blocked(from, fmt.Sprintf("tunnel :%d is carrying and the split's ack wait would park one of its legs (I7)", g.desc.SrcPort()))
		return false
	}
	leg, held, ok := splitCandidate(g, c.now, c.target.Legs[0] > 1 && g.legDirectWanted())
	if !ok {
		if held > 0 {
			c.blocked(from, fmt.Sprintf("all %d splittable legs of tunnel :%d are inside their retry backoff", held, g.desc.SrcPort()))
		} else { // I6: the first leg IS the tunnel
			c.blocked(from, "the tunnel holds one leg and a tunnel never reaches zero (I6)")
		}
		return false
	}
	idx := leg.idx
	reason := fmt.Sprintf("shape %s -> %s: %s", from, c.target, why)
	ns, err := g.splitLeg(leg.tp, reason)
	if err != nil {
		if errors.Is(err, ErrRehomeNoAck) || errors.Is(err, ErrRehomeUnsupported) {
			// The dropping hop will drop again, so back off this chain and log once per step.
			step := shapeRetries.fail(leg.tp, c.now, g.knDur(routersettings.ShapeRetryBackoff))
			g.logger.WithError(err).WithField("tp_id", leg.tp).
				Infof("Shape %s -> %s deferred: the %s leg %d of tunnel :%d did not ack its split; not retrying that chain until %s (%v)",
					from, c.target, shapeLegHint(leg), idx, g.desc.SrcPort(), c.now.Add(step).Format(time.RFC3339), step)
			return false
		}
		g.logger.WithError(err).Debugf("Shape: leg %d of :%d could not be split back out", idx, g.desc.SrcPort())
		c.blocked(from, fmt.Sprintf("leg %d of tunnel :%d could not be split back out: %v", idx, g.desc.SrcPort(), err))
		return false
	}
	shapeRetries.ok(leg.tp)
	g.noteMuxEvent(MuxEvent{
		Event: MuxEventPoolLegReleased, By: MuxByLocal, LegIndex: idx, Legs: g.legCount(),
		Reason: reason + fmt.Sprintf("; split back out as standby :%d, transport kept", ns.desc.SrcPort()),
	})
	c.done(MuxEventPoolLegReleased, from, fmt.Sprintf("split leg :%d of tunnel :%d into standby :%d",
		g.desc.SrcPort(), g.desc.SrcPort(), ns.desc.SrcPort())+"; "+reason)
	return true
}

// heldFirstHops is the first hops of the active tunnels except g's. pool.allow_duplicate_route
// opts g out.
func (c *shapeConverge) heldFirstHops(g *RouteGroup) map[uuid.UUID]struct{} {
	if g != nil && g.knBool(routersettings.PoolAllowDuplicateRoute) {
		return nil
	}
	held := make(map[uuid.UUID]struct{})
	for _, a := range c.active {
		if a != g {
			noteHeldFirstHops(a, held)
		}
	}
	return held
}

// done records a completed move and logs it at Info with the shapes either
// side of it — the operator-facing line of the design's §4.
func (c *shapeConverge) done(move string, from Shape, reason string) {
	to := c.current()
	m := MuxShapeMove{Move: move, From: from.String(), To: to.String(), Reason: reason, At: c.now}
	shapeMoves.note(c.key, m)
	if len(c.active) > 0 {
		c.active[0].logger.Infof("Shape %s -> %s (%s): %s", from, to, move, reason)
	}
}

// shapeBlockedEvery limits repeats of one unchanged deferral reason, since the converger
// ticks about twice a second.
const shapeBlockedEvery = 30 * time.Second

// shapeBlockedSaid records when each reason was last logged. It is package-wide because a
// shapeConverge lives one tick.
var shapeBlockedSaid sync.Map // string -> time.Time

func (c *shapeConverge) blocked(from Shape, why string) {
	if len(c.active) == 0 {
		return
	}
	g := c.active[0]
	// Keyed by the tunnel as well as by the sentence: two tunnels held back for
	// the same reason are two facts, and each deserves its line.
	key := fmt.Sprintf(":%d|%v->%v|%s", g.desc.SrcPort(), from, c.target, why)
	if last, ok := shapeBlockedSaid.Load(key); ok {
		if at, ok := last.(time.Time); ok && c.now.Sub(at) < shapeBlockedEvery {
			return
		}
	}
	shapeBlockedSaid.Range(func(other, at any) bool {
		if at, ok := at.(time.Time); ok && c.now.Sub(at) >= shapeBlockedEvery {
			shapeBlockedSaid.Delete(other)
		}
		return true
	})
	shapeBlockedSaid.Store(key, c.now)
	g.logger.Debugf("Shape %s -> %s deferred; %s", from, c.target, why)
}

// shapeBusy is the router's view of I7, carrying, from the arbiter's load episode.
func (rg *RouteGroup) shapeBusy(now time.Time) bool {
	if rg.mux == nil {
		return false
	}
	if rg.mux.forwardFanoutActive() {
		return true
	}
	rg.mu.Lock()
	at := rg.poolLoadAt
	rg.mu.Unlock()
	if at.IsZero() {
		return false
	}
	return now.Sub(at) < rg.mux.knDur(routersettings.PoolLegRelease)
}
