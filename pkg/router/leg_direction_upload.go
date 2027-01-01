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
	// uploadDrainMax is the longest a leg may take for what it holds. Past it a second copy on the
	// other leg is cheaper than the wait.
	uploadDrainMax = time.Second
)

// uploadSample is one look at the upload of a tunnel.
type uploadSample struct {
	current uuid.UUID
	legs    []uuid.UUID // usable, lowest latency first
	home    uuid.UUID   // where an upload goes when nothing is measured
	direct  bool        // home goes straight to the exit
	acked   map[uuid.UUID]uint64
	held    map[uuid.UUID]int64   // in flight
	left    map[uuid.UUID]uint64  // sent again on another leg
	latency map[uuid.UUID]float64 // end to end, in ms, 0 when unknown
	busy    time.Duration         // how long a writer waited for the legs since the last sample
}

// uploadPlacement decides which leg the upload fills first. Guarded by legDirection.mu.
type uploadPlacement struct {
	leg         uuid.UUID
	windowAt    time.Time
	windowAcked map[uuid.UUID]uint64
	windowBusy  time.Duration
	windows     int // demand windows in a row with leg first
	previous    map[uuid.UUID]float64
	overflow    uploadOverflow
	backlogs    map[uuid.UUID]*legBacklog
}

// legMove is a decision to move a direction to another leg.
type legMove struct {
	to     uuid.UUID
	reason string
}

func (p *uploadPlacement) windowStart(now time.Time, s uploadSample) {
	p.windowAt, p.windowAcked, p.windowBusy = now, s.acked, 0
}

// restart forgets the windows so far. The next one counts as ramp-up.
func (p *uploadPlacement) restart() { p.windows, p.previous = 0, nil }

// uploadStep folds one sample and returns the move to make, if any.
func (d *legDirection) uploadStep(now time.Time, s uploadSample) (legMove, bool) {
	p, speeds := &d.upload, d.speedsLocked(now).upload
	if s.current != p.leg || d.download.moving {
		p.leg = s.current
		p.restart()
		p.windowStart(now, s)
		if d.download.moving || s.busy > 0 {
			return legMove{}, false
		}
	}
	p.windowBusy += s.busy
	if p.windows == 0 && p.windowBusy == 0 {
		p.windowStart(now, s)
		return d.uploadStart(now, s)
	}
	elapsed := now.Sub(p.windowAt)
	if elapsed < uploadWindow {
		return legMove{}, false
	}
	demand := 4*p.windowBusy >= 3*elapsed
	bps := make(map[uuid.UUID]float64, len(s.legs))
	for id, n := range s.acked {
		if before, known := p.windowAcked[id]; known {
			bps[id] = float64(byteDelta(n, before)) / elapsed.Seconds()
		}
	}
	p.windowStart(now, s)
	if !demand {
		p.restart()
		return legMove{}, false
	}
	p.windows++
	if p.windows == 1 {
		return legMove{}, false // the legs were still ramping up
	}
	// The better of two windows, so that one late ack does not look like a slow leg.
	level := make(map[uuid.UUID]float64, len(bps))
	for id := range bps {
		level[id] = max(bps[id], p.previous[id])
	}
	p.previous = bps
	// Every leg was full while the writer waited, so each has shown what it gives.
	level[p.leg] = max(level[p.leg], 1) // 0 means not measured
	speeds.note(d, p.leg, level[p.leg], now)
	for id, v := range level {
		if id != p.leg && v >= uploadOverflowShare*level[p.leg] && v > 0 {
			speeds.note(d, id, v, now)
		}
	}
	if d.uploadOverflowJudge(now, level) {
		p.restart()
		return legMove{}, false
	}
	return d.uploadRaise(now, s, level[p.leg])
}

// uploadStart chooses the first leg of the next upload, the fastest one that is trusted.
// With no trusted speed that is home.
func (d *legDirection) uploadStart(now time.Time, s uploadSample) (legMove, bool) {
	speeds := d.session.upload
	known, home := speeds.share(d, s.current, now), speeds.share(d, s.home, now)
	if s.home != uuid.Nil && s.current != s.home && home >= known {
		d.movedAt = now
		return legMove{to: s.home, reason: fmt.Sprintf("the next upload starts on the %s, no leg measured faster in the last %v",
			s.homeText(), legSpeedTrust)}, true
	}
	return d.uploadRaise(now, s, known)
}

// uploadRaise puts a leg that measured clearly faster than the first one in its place.
func (d *legDirection) uploadRaise(now time.Time, s uploadSample, level float64) (legMove, bool) {
	to, bps := d.session.upload.fastest(d, s.legs, s.current, now)
	if to == uuid.Nil || level <= 0 || bps < legSpeedGain*level || now.Sub(d.movedAt) < legMoveInterval {
		return legMove{}, false
	}
	d.movedAt = now
	return legMove{to: to, reason: fmt.Sprintf("that leg uploads %s and this one %s",
		legSpeedText(bps), legSpeedText(level))}, true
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
	first := s.current
	if due {
		first = move.to
	}
	overflow := rg.direction.uploadOverflowChoose(now, s, first)
	changed, stopped := rg.direction.upload.overflow.changed, rg.direction.upload.overflow.stopped
	rg.direction.upload.overflow.changed = ""
	rg.direction.mu.Unlock()
	if due {
		rg.uploadMove(s.current, move)
	}
	rg.uploadRoomSet(s, first, overflow, now)
	if changed != "" {
		idx, _ := rg.legByID(first)
		rg.noteForwardFanout(!stopped, idx, changed)
	}
}

func (rg *RouteGroup) uploadSampleRead() uploadSample {
	lat := map[uuid.UUID]float64{}
	s := uploadSample{acked: map[uuid.UUID]uint64{}, held: map[uuid.UUID]int64{}, left: map[uuid.UUID]uint64{}, latency: lat}
	rg.mu.Lock()
	defer rg.mu.Unlock()
	first := uuid.Nil
	for i, lg := range rg.legs {
		if lg.tp == nil || lg.tp.Closed() || lg.fwd == nil || !rg.mux.legSelectableIgnoringStandby(i) {
			continue
		}
		id := lg.tp.Entry.ID
		s.acked[id] = rg.mux.retxBuf.AckedBytes(id)
		s.held[id] = rg.mux.retxBuf.HeldBytes([]uuid.UUID{id})[0]
		s.left[id] = rg.mux.retxBuf.LeftBytes(id)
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

func (s *uploadSample) homeText() string {
	if s.direct {
		return "direct leg"
	}
	return "leg of the download"
}
