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
	// uploadUnmeasuredWindows is a longer wait, for a leg that nothing says is slow.
	uploadUnmeasuredWindows = 5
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
	active  uuid.UUID   // the leg that carries the download
	spare   bool        // current is standby, so only the placement keeps the upload there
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
	speeds      legSpeeds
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

// uploadStep folds one sample and returns the move to make, if any.
func (d *legDirection) uploadStep(now time.Time, s uploadSample) (legMove, bool) {
	p := &d.upload
	if p.speeds == nil {
		p.speeds = legSpeeds{}
	}
	if p.trial != nil && s.current != p.trial.to {
		p.trial = nil // the leg on trial is gone
	}
	if s.current != p.leg || d.download.moving {
		p.leg, p.windows, p.previous = s.current, 0, 0
		p.windowStart(now, s)
		return legMove{}, false
	}
	p.windowBusy += s.busy
	stale := s.spare && p.speeds.latest(p.leg, now) == 0
	if p.windows == 0 && p.trial == nil && (p.windowBusy == 0 || stale) {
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
	p.speeds.note(p.leg, level, now)
	if p.trial != nil {
		return d.uploadTrialStep(now, s, level)
	}
	return d.uploadTrialStart(now, s, level)
}

// uploadStart puts the next upload on the leg with the best trusted speed.
func (d *legDirection) uploadStart(now time.Time, s uploadSample) (legMove, bool) {
	speeds := d.upload.speeds
	known := speeds.latest(s.current, now)
	if s.spare && known == 0 && s.active != uuid.Nil {
		d.movedAt = now
		return legMove{to: s.active, reason: fmt.Sprintf("back to the leg of the download, the last speeds are older than %v", legSpeedTrust)}, true
	}
	to, bps := speeds.fastest(s.legs, s.current, now)
	if known == 0 || bps < legSpeedGain*known || now.Sub(d.movedAt) < legMoveInterval {
		return legMove{}, false
	}
	d.movedAt = now
	return legMove{to: to, reason: fmt.Sprintf("the next upload starts on the leg that uploaded %s, this one uploaded %s",
		legSpeedText(bps), legSpeedText(known))}, true
}

// uploadTrialStart tries another leg when this one is slow for what the tunnel has shown, or
// when a usable leg was never measured.
func (d *legDirection) uploadTrialStart(now time.Time, s uploadSample, level float64) (legMove, bool) {
	p := &d.upload
	if now.Sub(d.movedAt) < legMoveInterval {
		return legMove{}, false
	}
	shown := 0.0
	for _, id := range s.legs {
		shown = max(shown, p.speeds.best(id, now))
	}
	to, bps := p.speeds.fastest(s.legs, s.current, now)
	why := fmt.Sprintf("the other leg uploaded %s", legSpeedText(bps))
	if bps < legSpeedGain*level {
		slow := p.windows >= uploadSlowWindows && legSpeedCollapse*level < shown
		if !slow && p.windows < uploadUnmeasuredWindows {
			return legMove{}, false
		}
		to = uuid.Nil
		for _, id := range s.legs {
			if id != s.current && p.speeds.trialDue(id, now) {
				to = id
				break
			}
		}
		why = fmt.Sprintf("the best of this tunnel is %s and the other leg is not measured", legSpeedText(shown))
	}
	if to == uuid.Nil {
		return legMove{}, false
	}
	d.movedAt = now
	p.trial = &uploadTrial{from: s.current, to: to, baseline: level}
	return legMove{to: to, leaving: level, reason: fmt.Sprintf("trial: the upload fills its leg at %s, %s", legSpeedText(level), why)}, true
}

// uploadTrialWon asks for a clear gain before the directions part. Sharing the leg of the
// download again only has to be as fast.
func (d *legDirection) uploadTrialWon(s uploadSample, level float64) bool {
	if s.current == s.active {
		return level*legSpeedGain >= d.upload.trial.baseline
	}
	return level >= legSpeedGain*d.upload.trial.baseline
}

func (d *legDirection) uploadTrialStep(now time.Time, s uploadSample, level float64) (legMove, bool) {
	p := &d.upload
	if d.uploadTrialWon(s, level) {
		p.speeds.trialWon(s.current)
		p.trial = nil
		return legMove{}, false
	}
	hopeless := p.windows >= uploadHopelessWindows && legSpeedCollapse*level < p.trial.baseline
	if p.windows < uploadTrialWindows && !hopeless {
		return legMove{}, false
	}
	return d.uploadTrialReturn(now, level), true
}

// uploadTrialEnd closes a trial whose upload ended. What it delivered is then a lower bound.
func (d *legDirection) uploadTrialEnd(now time.Time, s uploadSample, atLeast float64) (legMove, bool) {
	p := &d.upload
	if p.trial == nil {
		return legMove{}, false
	}
	if d.uploadTrialWon(s, atLeast) {
		p.speeds.note(p.leg, atLeast, now)
		p.speeds.trialWon(p.leg)
		p.trial = nil
		return legMove{}, false
	}
	return d.uploadTrialReturn(now, atLeast), true
}

func (d *legDirection) uploadTrialReturn(now time.Time, level float64) legMove {
	p := &d.upload
	p.speeds.trialLost(p.leg, now)
	back := legMove{to: p.trial.from, leaving: level, reason: fmt.Sprintf("trial lost: %s here against %s before, next trial in %v at the earliest",
		legSpeedText(level), legSpeedText(p.trial.baseline), p.speeds[p.leg].retryWait)}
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
	if due {
		rg.uploadMove(s.current, move)
	}
}

func (rg *RouteGroup) uploadSampleRead() uploadSample {
	s := uploadSample{acked: map[uuid.UUID]uint64{}}
	rg.mu.Lock()
	defer rg.mu.Unlock()
	lat := map[uuid.UUID]float64{}
	for i, lg := range rg.legs {
		if lg.tp == nil || lg.tp.Closed() || lg.fwd == nil || !rg.mux.legSelectableIgnoringStandby(i) {
			continue
		}
		id := lg.tp.Entry.ID
		s.acked[id] = rg.mux.retxBuf.AckedBytes(id)
		if i == rg.mux.confinedFwdIdx {
			s.current, s.spare = id, rg.mux.isLegStandby(i)
		}
		if s.active == uuid.Nil && !rg.mux.isLegStandby(i) {
			s.active = id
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
