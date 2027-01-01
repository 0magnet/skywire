// Package router pkg/router/leg_direction_upload.go c2-net-routing
package router

import (
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
)

const (
	// uploadWindow holds several acks of a leg of 100 ms and more.
	uploadWindow = 500 * time.Millisecond
	// uploadSlowWindows is the ramp-up window and two slow ones in a row.
	uploadSlowWindows = 3
	// uploadUnmeasuredWindows is at least 8 s, so an upload of 8 MB never pays for a trial of a
	// leg that nothing says is faster.
	uploadUnmeasuredWindows = 16
	// uploadTrialWindows is the ramp-up window and three to reach the speed of the leg.
	uploadTrialWindows = 4
	// uploadHopelessWindows ends the trial of a leg under half the speed. One window is not
	// enough, because a second copy of the held frames can fill it.
	uploadHopelessWindows = 3
	// uploadDrainMax is the longest a left leg may take to drain. Past it a second copy on the
	// new leg is cheaper than the wait.
	uploadDrainMax = 2 * time.Second
)

// uploadSample is one look at the upload of a tunnel.
type uploadSample struct {
	current uuid.UUID
	legs    []uuid.UUID // usable, lowest latency first
	home    uuid.UUID   // where an upload goes when nothing is measured
	direct  bool        // home goes straight to the exit
	acked   map[uuid.UUID]uint64
	busy    time.Duration // how long a writer waited for the leg since the last sample
}

// uploadTrial is an upload that moved and is not proven faster yet.
type uploadTrial struct {
	from, to uuid.UUID
	baseline float64
}

// uploadPlacement decides which leg the upload rides. Guarded by legDirection.mu.
type uploadPlacement struct {
	leg         uuid.UUID
	windowAt    time.Time
	windowAcked uint64
	windowBusy  time.Duration
	windows     int // demand windows in a row on leg
	previous    float64
	trial       *uploadTrial
}

// legMove is a decision to move a direction to another leg.
type legMove struct {
	to      uuid.UUID
	reason  string
	leaving float64 // speed of the leg that is left, 0 when unknown
}

func (p *uploadPlacement) windowStart(now time.Time, s uploadSample) {
	p.windowAt, p.windowAcked, p.windowBusy = now, s.acked[p.leg], 0
}

// uploadStep folds one sample and returns the move to make, if any. A move to the current
// leg means the trial there is won.
func (d *legDirection) uploadStep(now time.Time, s uploadSample) (legMove, bool) {
	p, speeds := &d.upload, d.speedsLocked(now).upload
	if p.trial != nil && s.current != p.trial.to {
		p.trial = nil // the leg on trial is gone
	}
	if s.current != p.leg || d.download.moving {
		p.leg, p.windows, p.previous = s.current, 0, 0
		p.windowStart(now, s)
		if d.download.moving || s.busy > 0 {
			return legMove{}, false
		}
	}
	p.windowBusy += s.busy
	if p.windows == 0 && p.trial == nil &&
		(p.windowBusy == 0 || (s.current != s.home && speeds.share(d, p.leg, now) == 0)) {
		p.windowStart(now, s)
		return d.uploadStart(now, s)
	}
	elapsed := now.Sub(p.windowAt)
	if elapsed < uploadWindow {
		return legMove{}, false
	}
	demand := 4*p.windowBusy >= 3*elapsed
	bps := float64(byteDelta(s.acked[p.leg], p.windowAcked)) / elapsed.Seconds()
	p.windowStart(now, s)
	if !demand {
		atLeast := max(bps, p.previous)
		p.windows, p.previous = 0, 0
		return d.uploadTrialEnd(now, s, atLeast)
	}
	p.windows++
	if p.windows == 1 {
		return legMove{}, false // the leg was still ramping up
	}
	// The better of two windows, so that one late ack does not look like a slow leg.
	level := max(bps, p.previous)
	p.previous = bps
	speeds.note(d, p.leg, level, now)
	if p.trial != nil {
		return d.uploadTrialStep(now, s, level)
	}
	return d.uploadTrialStart(now, s, level)
}

// uploadStart chooses the leg of the next upload, the fastest one that is trusted. With no
// trusted speed that is home, unless home lost the last comparison.
func (d *legDirection) uploadStart(now time.Time, s uploadSample) (legMove, bool) {
	speeds := d.session.upload
	known, shown := speeds.share(d, s.current, now), speeds.shown(now)
	slow := legSpeedCollapse*max(known, speeds.flowing(now)) < shown
	if s.home != uuid.Nil && speeds.trialDue(s.home, now, slow) && (known == 0 || slow) {
		if s.current == s.home {
			return legMove{}, false
		}
		d.movedAt = now
		return legMove{to: s.home, reason: fmt.Sprintf("the next upload starts on the %s, no faster leg was measured in the last %v",
			s.homeText(), legSpeedTrust)}, true
	}
	to, bps := speeds.fastest(d, s.legs, s.current, now)
	if to == uuid.Nil || bps < legSpeedGain*known || now.Sub(d.movedAt) < legMoveInterval ||
		(known == 0 && legSpeedCollapse*bps < shown) {
		return legMove{}, false
	}
	d.movedAt = now
	why := "this one is not measured"
	if known > 0 {
		why = fmt.Sprintf("this one uploaded %s", legSpeedText(known))
	}
	return legMove{to: to, reason: fmt.Sprintf("the next upload starts on the leg that uploaded %s, %s", legSpeedText(bps), why)}, true
}

// uploadTrialStart tries another leg when this one is slow for what the session has shown,
// or when a long upload never saw another usable leg.
func (d *legDirection) uploadTrialStart(now time.Time, s uploadSample, level float64) (legMove, bool) {
	p, speeds := &d.upload, d.session.upload
	if now.Sub(d.movedAt) < legMoveInterval {
		return legMove{}, false
	}
	to, bps := speeds.fastest(d, s.legs, s.current, now)
	why := fmt.Sprintf("the other leg uploaded %s", legSpeedText(bps))
	if bps < legSpeedGain*level {
		shown := speeds.shown(now)
		slow := p.windows >= uploadSlowWindows && legSpeedCollapse*max(level, speeds.flowing(now)) < shown
		if !slow && p.windows < uploadUnmeasuredWindows {
			return legMove{}, false
		}
		to = uuid.Nil
		for _, id := range s.legs {
			if id != s.current && speeds.trialDue(id, now, slow) {
				to = id
				break
			}
		}
		why = fmt.Sprintf("the best of this session is %s and the other leg is not measured", legSpeedText(shown))
	}
	if to == uuid.Nil {
		return legMove{}, false
	}
	d.movedAt = now
	p.trial = &uploadTrial{from: s.current, to: to, baseline: level}
	return legMove{to: to, leaving: level, reason: fmt.Sprintf("trial: the upload fills its leg at %s, %s", legSpeedText(level), why)}, true
}

// uploadTrialWon asks for a clear gain to leave home. To return there it only has to be as
// fast.
func (d *legDirection) uploadTrialWon(s uploadSample, level float64) bool {
	if s.current == s.home {
		return level*legSpeedGain >= d.upload.trial.baseline
	}
	return level >= legSpeedGain*d.upload.trial.baseline
}

// uploadTrialKeep ends a won trial. The leg that lost waits like one that lost a trial.
func (d *legDirection) uploadTrialKeep(now time.Time, s uploadSample, level float64) legMove {
	p, speeds := &d.upload, d.session.upload
	speeds.trialWon(s.current)
	wait := speeds.trialLost(p.trial.from, now, level < legSpeedGain*p.trial.baseline)
	kept := legMove{to: s.current, reason: fmt.Sprintf("trial won: %s here against %s before, the other leg waits %v",
		legSpeedText(level), legSpeedText(p.trial.baseline), wait)}
	p.trial = nil
	return kept
}

func (d *legDirection) uploadTrialStep(now time.Time, s uploadSample, level float64) (legMove, bool) {
	p := &d.upload
	if d.uploadTrialWon(s, level) {
		return d.uploadTrialKeep(now, s, level), true
	}
	hopeless := p.windows >= uploadHopelessWindows && legSpeedCollapse*level < p.trial.baseline
	if p.windows < uploadTrialWindows && !hopeless {
		return legMove{}, false
	}
	return d.uploadTrialReturn(now, level), true
}

// uploadTrialEnd closes a trial whose upload ended. What it delivered is then a lower bound,
// so it can win but not lose.
func (d *legDirection) uploadTrialEnd(now time.Time, s uploadSample, atLeast float64) (legMove, bool) {
	p, speeds := &d.upload, d.session.upload
	if p.trial == nil {
		return legMove{}, false
	}
	if d.uploadTrialWon(s, atLeast) {
		speeds.note(d, p.leg, atLeast, now)
		return d.uploadTrialKeep(now, s, atLeast), true
	}
	trial := p.trial
	p.trial = nil
	if legSpeedCollapse*trial.baseline < speeds.shown(now) {
		return legMove{to: s.current, reason: fmt.Sprintf("the upload ended during the trial, the next one does not go back to a leg at %s",
			legSpeedText(trial.baseline))}, true
	}
	return legMove{to: trial.from, reason: fmt.Sprintf("the upload ended during the trial, %s before is not slow",
		legSpeedText(trial.baseline))}, true
}

func (d *legDirection) uploadTrialReturn(now time.Time, level float64) legMove {
	p := &d.upload
	wait := d.session.upload.trialLost(p.leg, now, level*legSpeedGain >= p.trial.baseline)
	back := legMove{to: p.trial.from, leaving: level, reason: fmt.Sprintf("trial lost: %s here against %s before, next trial in %v at the earliest",
		legSpeedText(level), legSpeedText(p.trial.baseline), wait)}
	p.trial = nil
	return back
}

// writerMeter adds up how long the app's writes were inside Write, which is the time the
// upload wanted more than its leg gave.
type writerMeter struct {
	mu      sync.Mutex
	writers int
	since   time.Time
	busy    time.Duration
}

func (w *writerMeter) start() {
	w.mu.Lock()
	if w.writers == 0 {
		w.since = time.Now()
	}
	w.writers++
	w.mu.Unlock()
}

func (w *writerMeter) stop() {
	w.mu.Lock()
	w.writers--
	if w.writers == 0 {
		w.busy += time.Since(w.since)
	}
	w.mu.Unlock()
}

// take returns the busy time since the last take, the running write included.
func (w *writerMeter) take(now time.Time) time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	busy := w.busy
	if w.writers > 0 {
		busy += max(0, now.Sub(w.since))
		w.since = now
	}
	w.busy = 0
	return busy
}

// uploadPlace is the tick of the upload placement, run after each send window refresh.
func (rg *RouteGroup) uploadPlace(now time.Time) {
	if rg.mux == nil {
		return
	}
	on := rg.legDirectionMeasured()
	if was := rg.mux.legDirectionOn.Swap(on); !on {
		if was {
			rg.mu.Lock()
			rg.mux.uploadLegForget()
			rg.mu.Unlock()
		}
		return
	}
	s := rg.uploadSampleRead()
	s.busy = rg.uploadWriters.take(now)
	if s.current == uuid.Nil {
		return
	}
	rg.direction.mu.Lock()
	move, due := rg.direction.uploadStep(now, s)
	rg.direction.mu.Unlock()
	if due && move.to == s.current {
		rg.uploadKept(move)
		return
	}
	if due {
		rg.uploadMove(s.current, move)
	}
}

func (rg *RouteGroup) uploadSampleRead() uploadSample {
	s := uploadSample{acked: map[uuid.UUID]uint64{}}
	rg.mu.Lock()
	defer rg.mu.Unlock()
	first, lat := uuid.Nil, map[uuid.UUID]float64{}
	for i, lg := range rg.legs {
		if lg.tp == nil || lg.tp.Closed() || lg.fwd == nil || !rg.mux.legSelectableIgnoringStandby(i) {
			continue
		}
		id := lg.tp.Entry.ID
		s.acked[id] = rg.mux.retxBuf.AckedBytes(id)
		if i == rg.mux.confinedFwdIdx {
			s.current = id
		}
		if first == uuid.Nil && !rg.mux.isLegStandby(i) {
			first = id
		}
		// The direct leg has the shortest round trip, and uploads were steady on it where the
		// multihop legs were not (live comparison of 2027-01-01).
		if direct := rg.mux.legIsDirectTp(lg.tp); (direct && !s.direct) || (s.home == uuid.Nil && !rg.mux.isLegStandby(i)) {
			s.home, s.direct = id, direct
		}
		if _, held := rg.adaptiveParkHeld(id); held && i != rg.mux.confinedFwdIdx {
			continue
		}
		lat[id] = rg.legEndToEndLatencyMs(id)
		at := len(s.legs)
		for at > 0 && lat[id] > 0 && (lat[s.legs[at-1]] <= 0 || lat[id] < lat[s.legs[at-1]]) {
			at--
		}
		s.legs = append(s.legs[:at], append([]uuid.UUID{id}, s.legs[at:]...)...)
	}
	if s.current == uuid.Nil {
		s.current = first // nothing was sent yet
	}
	return s
}

// uploadMove puts the upload on another leg. The exit takes frames on a leg that is standby
// for it, and a promotion would make it stripe the download.
func (rg *RouteGroup) uploadMove(from uuid.UUID, move legMove) {
	rg.mu.Lock()
	idx := rg.legIndexLocked(move.to)
	if idx < 0 {
		rg.mu.Unlock()
		return
	}
	prev := rg.legIndexLocked(from)
	rg.mux.uploadLegSet(move.to, idx)
	tp, legs := rg.legs[idx].tp, len(rg.legs)
	rg.mu.Unlock()
	rg.noteLegEvent(MuxEventUploadMoved, fmt.Sprintf("leg %d to leg %d, %s", prev, idx, move.reason),
		MuxByAdaptive, idx, legs, tp, nil)
	rg.mux.signalWindow()
	// In-order delivery waits for what the slow leg still holds, so send it again.
	if held := rg.mux.retxBuf.HeldBytes([]uuid.UUID{from})[0]; float64(held) > move.leaving*uploadDrainMax.Seconds() && move.leaving > 0 {
		rg.resendHeldOn([]uuid.UUID{from}, "upload move")
	}
}

// uploadLegSet records the leg of the upload. Caller holds rg.mu, as for the next two.
func (m *routeMux) uploadLegSet(id uuid.UUID, idx int) {
	m.uploadLeg = id
	m.confinedFwdIdx, m.confinedFwdLatMs, m.confinedFwdAtNano = idx, 0, 0
	m.confinedFwdChalIdx, m.confinedFwdChalHits = -1, 0
	m.confinedFwdCur.Store(int64(idx))
}

func (m *routeMux) uploadLegForget() { m.uploadLeg = uuid.Nil }

// uploadLegIdx is the leg the upload was placed on, or -1 when it was not placed or is gone.
func (m *routeMux) uploadLegIdx(legs []groupLeg) int {
	if m.uploadLeg == uuid.Nil {
		return -1
	}
	for idx := range legs {
		tp := legs[idx].tp
		if tp != nil && tp.Entry.ID == m.uploadLeg && !tp.Closed() && m.legSelectableIgnoringStandby(idx) {
			return idx
		}
	}
	return -1
}

// uploadKept records how a trial ended that did not move the upload again.
func (rg *RouteGroup) uploadKept(move legMove) {
	idx, tp := rg.legByID(move.to)
	rg.noteLegEvent(MuxEventUploadKept, fmt.Sprintf("the upload stays on leg %d, %s", idx, move.reason),
		MuxByAdaptive, idx, rg.legCount(), tp, nil)
}

func (s *uploadSample) homeText() string {
	if s.direct {
		return "direct leg"
	}
	return "leg of the download"
}
