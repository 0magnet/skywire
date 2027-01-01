// Package router pkg/router/leg_direction_overflow.go c2-net-routing
package router

import (
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/skycoin/skywire/pkg/router/routersettings"
)

const (
	// uploadOverflowShare is the least an overflow leg has to carry, against the first leg, for
	// its speed to mean something.
	uploadOverflowShare = 0.05
	// uploadOverflowSlowWindows is how long two legs have to be slower than one before the
	// overflow stops.
	uploadOverflowSlowWindows = 3
	// uploadOverflowLoss is the margin of that comparison.
	uploadOverflowLoss = 1.05
	// uploadQueueRoundTrips bounds what a leg holds, counted with the delay of the acks.
	uploadQueueRoundTrips = 1.5
	// uploadAckWindow is the shortest time that evens out the delayed acks.
	uploadAckWindow = 300 * time.Millisecond
	// uploadAckLagMax is where late acks count as lost again.
	uploadAckLagMax = time.Second
	// legSlowShare bounds how slow a leg without any acks is taken for, so that its queue ends.
	legSlowShare = 16
)

// uploadOverflow judges whether the overflow helps. Guarded by legDirection.mu.
type uploadOverflow struct {
	leg     uuid.UUID // where the overflow goes, uuid.Nil for nowhere
	windows int       // slow windows in a row
	changed string    // why it stopped or resumed since the last tick
	stopped bool
}

// legPair is a first leg and its overflow leg.
type legPair struct{ first, overflow uuid.UUID }

// legPairRule is what the session measured of two legs used together.
type legPairRule struct {
	together float64 // what both gave when the overflow stopped
	stopped  bool
	until    time.Time // the overflow stays off, or is not judged again, until then
	wait     time.Duration
}

// pairRule returns the rule of a pair, or a zero one.
func (s *legSpeeds) pairRule(p legPair) legPairRule {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pairs[p]
}

func (s *legSpeeds) pairRuleSet(p legPair, r legPairRule) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pairs[p] = r
}

// aloneNote records what a leg gave while nothing overflowed.
func (s *legSpeeds) aloneNote(id uuid.UUID, bps float64, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := s.entryLocked(id)
	v.alone, v.aloneAt = bps, now
}

// alone is the last speed of a leg without overflow, 0 when unknown or too old.
func (s *legSpeeds) alone(id uuid.UUID, now time.Time) float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if v := s.legs[id]; v != nil && now.Sub(v.aloneAt) <= legSpeedRecall {
		return v.alone
	}
	return 0
}

// uploadOverflowJudge compares both legs together with the first one alone and stops or
// resumes the overflow. It reports whether it changed.
func (d *legDirection) uploadOverflowJudge(now time.Time, level map[uuid.UUID]float64) bool {
	o, first, speeds := &d.upload.overflow, d.upload.leg, d.session.upload
	pair := legPair{first, o.leg}
	rule := speeds.pairRule(pair)
	// All tunnels on a leg together, or sharing it would look like a loss.
	one, more := speeds.total(first, now), speeds.total(o.leg, now)
	alone := speeds.alone(first, now)
	if o.leg == uuid.Nil || level[o.leg] < uploadOverflowShare*level[first] {
		o.windows = 0
		speeds.aloneNote(first, one, now)
		// The leg alone is no faster, so the overflow was not what made it slow.
		if rule.stopped && one < uploadOverflowLoss*rule.together {
			rule.stopped, rule.until = false, now.Add(rule.wait)
			speeds.pairRuleSet(pair, rule)
			o.stopped, o.changed = rule.stopped, fmt.Sprintf("one leg alone gives %s, both gave %s", legSpeedText(one), legSpeedText(rule.together))
			return true
		}
		return false
	}
	// Frames wait behind the overflow only when its leg is the slower one. With no speed of the
	// first leg alone, a much slower second leg is left out once to measure it.
	slower := uploadOverflowLoss*(one+more) < alone || (alone == 0 && legSpeedCollapse*more < one)
	if more >= one || !slower || now.Before(rule.until) {
		o.windows = 0
		return false
	}
	if o.windows++; o.windows < uploadOverflowSlowWindows {
		return false
	}
	o.windows = 0
	rule.wait = min(max(2*rule.wait, legRetryWait), legRetryWaitMax)
	rule.together, rule.stopped, rule.until = one+more, true, now.Add(rule.wait)
	speeds.pairRuleSet(pair, rule)
	o.stopped, o.changed = rule.stopped, fmt.Sprintf("both legs give %s, one alone gave %s (0 is not measured)", legSpeedText(one+more), legSpeedText(alone))
	return true
}

// uploadOverflowChoose picks the leg for the overflow. The fastest known leg goes first, but
// a leg nobody measured goes before one that is slower than the first leg.
func (d *legDirection) uploadOverflowChoose(now time.Time, s uploadSample, current uuid.UUID) uuid.UUID {
	speeds := d.speedsLocked(now).upload
	to, bps := speeds.fastest(d, s.legs, current, now)
	if to == uuid.Nil || bps < speeds.share(d, current, now) {
		for _, id := range s.legs {
			if id != current && speeds.share(d, id, now) == 0 {
				to = id
				break
			}
		}
	}
	d.upload.overflow.leg = to
	rule := speeds.pairRule(legPair{current, to})
	if rule.stopped && now.Before(rule.until) {
		return uuid.Nil
	}
	return to
}

// legBacklog is what a leg still has to carry and how fast its acks came back lately, which
// shows a collapse long before a window of the placement ends.
type legBacklog struct {
	ticks  []legBacklogTick // of the last second
	copies float64          // bytes queued on the leg that were sent again on another one
	slow   float64          // the speed of a collapsed leg until its queue is gone, else 0
}

// legBacklogTick is a look at the counters of a leg.
type legBacklogTick struct {
	at          time.Time
	sent, acked uint64 // since the start
	left        uint64 // sent again elsewhere
	queued      float64
}

// due is how much of what was sent should be acked by now at the expected speed, which is what
// the leg had in its queue at some tick, plus a round trip.
func (r *legBacklog) due(now time.Time, latencyMs, expected float64) uint64 {
	for i := len(r.ticks) - 1; i >= 0 && expected > 0; i-- {
		t := r.ticks[i]
		drain := time.Duration(t.queued / expected * float64(time.Second))
		if now.Sub(t.at) >= drain+time.Duration(latencyMs)*time.Millisecond+delayedAckDelayDefault {
			return t.sent
		}
	}
	return 0
}

// before is the last tick that is at least age old, or false.
func (r *legBacklog) before(now time.Time, age time.Duration) (legBacklogTick, bool) {
	for i := len(r.ticks) - 1; i >= 0; i-- {
		if now.Sub(r.ticks[i].at) >= age {
			return r.ticks[i], true
		}
	}
	return legBacklogTick{}, false
}

// sample folds one tick and returns the speed to count with. expected is what the leg gave,
// and a leg that has overdue frames and acks far less than that has collapsed.
func (r *legBacklog) sample(now time.Time, t legBacklogTick, latencyMs, bps, expected float64) float64 {
	t.at = now
	gone := t.acked + t.left
	start, measured := r.before(now, uploadAckWindow)
	if measured && t.sent > gone {
		acks := float64(byteDelta(t.acked, start.acked)) / now.Sub(start.at).Seconds()
		due := min(r.due(now, latencyMs, expected), t.sent)
		switch {
		case legSpeedCollapse*acks >= expected || due <= gone: // a small window gives few acks
			r.slow = 0
		case due >= gone+uint64(EcfMinWindowBytes()): //nolint:gosec // positive
			r.slow = max(acks, expected/legSlowShare)
		}
	}
	if r.copies == 0 && t.sent == gone {
		r.slow = 0
	}
	if r.slow > 0 {
		bps = r.slow
	}
	if n := len(r.ticks); n > 0 {
		r.copies += float64(byteDelta(t.left, r.ticks[n-1].left)) - bps*now.Sub(r.ticks[n-1].at).Seconds()
	}
	if r.copies < 0 || bps <= 0 {
		r.copies = 0
	}
	t.queued = float64(byteDelta(t.sent, gone)) + r.copies
	r.ticks = append(r.ticks, t)
	for len(r.ticks) > 1 && now.Sub(r.ticks[0].at) > time.Second {
		r.ticks = r.ticks[1:]
	}
	return bps
}

// uploadRoomLeg is what the send path knows of a leg of the upload.
type uploadRoomLeg struct {
	id        uuid.UUID
	idx       int     // -1 when there is no such leg
	latencyMs float64 // end to end, 0 when unknown
	bps       float64 // what this tunnel can expect of it, 0 when unknown
	mostBps   float64 // bounds what it holds, the best of the session while bps is unknown
	copies    float64 // bytes in its queue that count as in flight elsewhere
}

// uploadRoom is the first leg of the upload and the one for the overflow.
type uploadRoom struct{ first, overflow uploadRoomLeg }

// uploadPick returns the leg for the next frame of the upload and whether it has room. It
// runs without rg.mu when a writer waits, so it checks that the legs are where they were.
func (m *routeMux) uploadPick(legs []groupLeg, first int) (int, bool) {
	r := m.uploadRoom.Load()
	if r == nil || r.first.idx != first {
		return first, !m.tpSelector.Saturated(first)
	}
	if m.tpSelector.LegRoom(r.first) {
		return first, true
	}
	if !r.overflowUsable(legs) {
		return first, false
	}
	if m.tpSelector.OverflowRoom(r.first, r.overflow) {
		return r.overflow.idx, true
	}
	// A writer that waited long enough sends without room. On a collapsed leg that frame would
	// be the one the exit waits for.
	if m.tpSelector.legArrives(r.overflow) < m.tpSelector.legArrives(r.first) {
		return r.overflow.idx, false
	}
	return first, false
}

// overflowUsable reports whether the overflow leg is still up and at its index.
func (r *uploadRoom) overflowUsable(legs []groupLeg) bool {
	i := r.overflow.idx
	return i >= 0 && i < len(legs) && i != r.first.idx && legs[i].tp != nil && !legs[i].tp.Closed() &&
		legs[i].tp.Entry.ID == r.overflow.id
}

// uploadRetxPick returns the leg to send a frame again that was last sent on avoid. The other
// leg takes it, or a retransmit queues on the slow leg and blocks the reader of the acks.
func (m *routeMux) uploadRetxPick(legs []groupLeg, first int, avoid uuid.UUID) int {
	r := m.uploadRoom.Load()
	if r == nil || r.first.idx != first || m.tpSelector == nil || !r.overflowUsable(legs) {
		return first
	}
	last, other := r.overflow, r.first
	if avoid == r.first.id {
		last, other = other, last
	}
	if m.tpSelector.legArrives(other) <= legSpeedCollapse*m.tpSelector.legArrives(last) {
		return other.idx
	}
	return last.idx
}

// legArrives is arrivalMs of a leg with what it holds now.
func (ts *transportSelector) legArrives(leg uploadRoomLeg) float64 {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if leg.idx < 0 || leg.idx >= len(ts.ecfLegs) {
		return leg.latencyMs
	}
	return leg.arrivalMs(ts.ecfLegs[leg.idx])
}

// legSpace is how many bytes the leg takes before it is full.
func (ts *transportSelector) legSpace(leg uploadRoomLeg) float64 {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if leg.idx < 0 || leg.idx >= len(ts.ecfLegs) {
		return 0
	}
	l := ts.ecfLegs[leg.idx]
	most := leg.most(l)
	if leg.bps <= 0 {
		most = min(most, max(l.cwndBytes, float64(EcfMinWindowBytes()))) // it may be a slow one
	}
	return most - l.inflightBytes - leg.copies
}

// LegRoom reports whether the leg takes another frame.
func (ts *transportSelector) LegRoom(leg uploadRoomLeg) bool {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if !ts.realInflight || leg.idx < 0 || leg.idx >= len(ts.ecfLegs) {
		return true
	}
	return leg.room(ts.ecfLegs[leg.idx])
}

// OverflowRoom reports whether a frame on the overflow leg arrives no later than behind the
// queue of the full first leg. A later one would stall the in-order delivery.
func (ts *transportSelector) OverflowRoom(first, overflow uploadRoomLeg) bool {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if !ts.realInflight || max(first.idx, overflow.idx) >= len(ts.ecfLegs) {
		return false
	}
	a, b := ts.ecfLegs[first.idx], ts.ecfLegs[overflow.idx]
	return overflow.room(b) && overflow.arrivalMs(b) <= first.arrivalMs(a)
}

// baseMs is the round trip of the idle leg. The baseline of the window creeps up under load.
func (leg uploadRoomLeg) baseMs(l ecfLegState) float64 {
	if leg.latencyMs > 0 {
		return leg.latencyMs
	}
	return l.rttMinMs
}

// most bounds the window by the measured speed too. Acks come in bursts when a gap closes,
// and the window then reads them as a very fast leg. A queue of our own must not widen it.
func (leg uploadRoomLeg) most(l ecfLegState) float64 {
	if leg.mostBps <= 0 {
		return max(l.cwndBytes, float64(EcfMinWindowBytes()))
	}
	idleMs := leg.baseMs(l) + float64(delayedAckDelayDefault)/float64(time.Millisecond)
	feedbackMs := min(max(l.rttMs, idleMs), uploadQueueRoundTrips*idleMs)
	return max(uploadQueueRoundTrips*leg.mostBps*feedbackMs/1000, float64(EcfMinWindowBytes()))
}

// room reports whether the leg takes another frame.
func (leg uploadRoomLeg) room(l ecfLegState) bool {
	return !ecfSaturated(l) && (leg.mostBps <= 0 || l.inflightBytes+leg.copies < leg.most(l))
}

// arrivalMs estimates when a frame sent now arrives. Without a speed the window tells it,
// which holds EcfWindowMargin round trips.
func (leg uploadRoomLeg) arrivalMs(l ecfLegState) float64 {
	base, queued := leg.baseMs(l), l.inflightBytes+leg.copies
	if leg.bps > 0 {
		return base + 1000*queued/leg.bps
	}
	window := l.cwndBytes
	if window <= 0 {
		window = float64(routersettings.EcfColdBootstrapBytes.Bytes())
	}
	return base + max(l.rttMs, leg.latencyMs)*EcfWindowMargin()*queued/window
}

// uploadAckLag is how much later the acks of every leg come, as when a download fills their
// way back. It is no sign of a slow leg. A collapse makes the acks of one leg late.
func (rg *RouteGroup) uploadAckLag(s uploadSample) float64 {
	lag, known := float64(uploadAckLagMax/time.Millisecond), 0
	for _, id := range s.legs {
		idx, tp := rg.legByID(id)
		if tp == nil {
			continue
		}
		if late, ok := rg.mux.tpSelector.legAckLateMs(idx, s.latency[id]); ok {
			lag = min(lag, late)
			known++
		}
	}
	if known < 2 {
		return 0
	}
	return max(lag, 0)
}

// legAckLateMs is how much longer acks take than on the idle leg, false when unknown.
func (ts *transportSelector) legAckLateMs(i int, latencyMs float64) (float64, bool) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if i < 0 || i >= len(ts.ecfLegs) || ts.ecfLegs[i].rttMs <= 0 {
		return 0, false
	}
	l := ts.ecfLegs[i]
	return l.rttMs - uploadRoomLeg{latencyMs: latencyMs}.baseMs(l) - float64(delayedAckDelayDefault/time.Millisecond), true
}

// legBaseMs is the round trip of the idle leg, for a leg without a measured latency.
func (ts *transportSelector) legBaseMs(i int, latencyMs float64) float64 {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if i < 0 || i >= len(ts.ecfLegs) {
		return latencyMs
	}
	return uploadRoomLeg{latencyMs: latencyMs}.baseMs(ts.ecfLegs[i])
}

// uploadRoomSet tells the send path which legs the upload uses from now on, and moves frames
// that are stuck on one of them.
func (rg *RouteGroup) uploadRoomSet(s uploadSample, first, overflow uuid.UUID, now time.Time) {
	lag := rg.uploadAckLag(s)
	for id := range s.latency {
		idx, _ := rg.legByID(id)
		s.latency[id] = rg.mux.tpSelector.legBaseMs(idx, s.latency[id]) + lag
	}
	d, room := &rg.direction, &uploadRoom{}
	for id, leg := range map[uuid.UUID]*uploadRoomLeg{first: &room.first, overflow: &room.overflow} {
		*leg = uploadRoomLeg{id: id, idx: -1, latencyMs: s.latency[id]}
		if idx, tp := rg.legByID(id); id != uuid.Nil && tp != nil {
			leg.idx = idx
		}
	}
	d.mu.Lock()
	speeds := d.speedsLocked(now).upload
	shown := speeds.shown(now)
	backlogs := make(map[uuid.UUID]*legBacklog, len(s.acked))
	for id, acked := range s.acked {
		r := d.upload.backlogs[id]
		if r == nil {
			r = &legBacklog{}
		}
		backlogs[id] = r
		rg.mux.retxBuf.LatencySet(id, time.Duration(s.latency[id]*float64(time.Millisecond)))
		bps := speeds.share(d, id, now)
		tick := legBacklogTick{acked: acked, left: s.left[id], sent: acked + s.left[id] + uint64(max(s.held[id], 0))} //nolint:gosec // not negative
		bps = r.sample(now, tick, s.latency[id], bps, max(bps, shown))
		for _, leg := range []*uploadRoomLeg{&room.first, &room.overflow} {
			if leg.id == id {
				leg.bps, leg.mostBps, leg.copies = bps, bps, r.copies
				if bps == 0 {
					leg.mostBps = shown
				}
			}
		}
	}
	d.upload.backlogs = backlogs
	d.mu.Unlock()
	rg.mux.uploadRoom.Store(room)
	rg.uploadUnstick(room)
}

// uploadUnstick sends frames again that would leave their leg much later than they arrive
// over the other one. Lowest first, because the exit waits for those, and never more than fit.
func (rg *RouteGroup) uploadUnstick(room *uploadRoom) {
	if room.overflow.idx < 0 || room.first.idx < 0 {
		return
	}
	for _, pair := range [][2]uploadRoomLeg{{room.first, room.overflow}, {room.overflow, room.first}} {
		from, to := pair[0], pair[1]
		held := rg.mux.retxBuf.HeldBytes([]uuid.UUID{from.id})[0]
		if held == 0 || from.bps <= 0 || (float64(held)+from.copies)/from.bps < uploadDrainMax.Seconds() {
			continue
		}
		space := rg.mux.tpSelector.legSpace(to)
		if legSpeedCollapse*rg.mux.tpSelector.legArrives(to) > rg.mux.tpSelector.legArrives(from) {
			continue
		}
		seqs := rg.mux.heldRetxSeqsOnTps([]uuid.UUID{from.id})
		slices.Sort(seqs)
		fit := 0
		for ; fit < len(seqs); fit++ {
			if space -= float64(len(rg.mux.retxBuf.Get(seqs[fit]))); space < 0 {
				break
			}
		}
		if fit == 0 {
			continue
		}
		rg.mux.retxReqFlush.Add(uint64(fit)) //nolint:gosec // positive
		if err := rg.resendSeqs(seqs[:fit]); err != nil {
			rg.logger.WithError(err).Debug("No leg to send stuck frames of the upload again")
		}
		return
	}
}
