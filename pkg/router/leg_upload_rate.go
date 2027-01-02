// Package router pkg/router/leg_upload_rate.go c2-net-routing
//
// Measures how fast each leg delivers whole uploads, from the acks of the peer.
package router

import (
	"sync"
	"time"

	"github.com/google/uuid"
)

const (
	// legUploadBusyBytes without an ack make a leg busy with an upload. Requests have less.
	legUploadBusyBytes = 64 * 1024
	// legUploadRunning is what a running upload must last before its speed is known. After that the
	// older half of it counts less each time, so that a cold start is soon forgotten.
	legUploadRunning = 4 * time.Second
	// legUploadLook is how long the speed of this moment is measured at least, and
	// legUploadLookTrips how many round trips. The start of a cold connection is no crawl.
	legUploadLook      = 1500 * time.Millisecond
	legUploadLookTrips = 4
	// legUploadBlocked is how long the write of a frame takes at least when its connection is full.
	legUploadBlocked = 20 * time.Millisecond
)

// legUploadLoad is what a leg, or the whole group, has to deliver.
type legUploadLoad struct {
	acked uint64
	held  int64
	busy  int64 // UnixNano of the last time that it got busy
}

func (l *legUploadLoad) hold(n int64, now time.Time) {
	before := l.held
	l.held = max(0, l.held+n)
	if before < legUploadBusyBytes && l.held >= legUploadBusyBytes {
		l.busy = now.UnixNano()
	}
}

// legUploadMark is the count of acked bytes at one time.
type legUploadMark struct {
	at    int64
	acked uint64
}

// legUploadRate is the speed of one leg in whole uploads. The time runs from the first byte sent, so
// acks that come in a burst count over the time in which the bytes were sent.
type legUploadRate struct {
	acked   uint64
	busy    int64 // the stretch that was counted last
	running bool
	from    legUploadMark // where the stretch begins
	endAt   int64
	bytes   uint64 // of the earlier stretches of this upload
	nanos   int64
	full    bool // the connection of the leg took no more, or much waited there
	spared  bool // it got less on purpose, as it helps a faster leg
	notedAt int64
	marks   [2]legUploadMark
	bps     float64
	at      int64 // UnixNano, 0 for a leg of unknown speed
}

// record takes what the peer acked until now, and what waits. It is called with each ack.
func (r *legUploadRate) record(l legUploadLoad, now int64) {
	before := r.acked
	r.acked = l.acked
	if !r.running {
		if l.busy == 0 || l.busy == r.busy {
			return
		}
		if l.busy-r.endAt > int64(legBurstGap) {
			r.bytes, r.nanos, r.notedAt, r.full, r.spared = 0, 0, 0, false, false
		}
		r.running, r.from = true, legUploadMark{l.busy, before}
		if l.busy-r.endAt > int64(legBurstGap) {
			r.marks = [2]legUploadMark{r.from, r.from}
		}
	}
	r.busy, r.full = l.busy, r.full || l.held >= uploadBurstBytes
	if now-r.marks[1].at >= int64(legUploadLook) {
		r.marks = [2]legUploadMark{r.marks[1], {now, l.acked}}
	}
	bytes, nanos := r.bytes+byteDelta(l.acked, r.from.acked), r.nanos+now-r.from.at
	if l.held < legUploadBusyBytes {
		r.running, r.endAt, r.bytes, r.nanos = false, now, bytes, nanos
		r.note(bytes, nanos, now)
		return
	}
	if nanos < int64(legUploadRunning) || now-r.notedAt < int64(legRateTime) {
		return
	}
	r.note(bytes, nanos, now)
	r.notedAt = now
	r.bytes, r.nanos, r.from = bytes/2, nanos/2, legUploadMark{now, l.acked}
}

// note replaces the speed, so one slow upload corrects it at once. A leg that had room gave what it
// was sent, and a short upload is mostly slow start. Both tell only that it is as fast at least.
func (r *legUploadRate) note(bytes uint64, nanos int64, now int64) {
	if nanos <= 0 {
		return
	}
	bps := float64(bytes) / (float64(nanos) / float64(time.Second))
	known := r.at != 0 && now-r.at < int64(legSpeedRecall)
	if !known && !r.full || nanos < int64(legRateTime) && bytes < legRateBytes {
		return
	}
	if known && bps <= r.bps && (nanos < int64(legRateTime) || !r.full || r.spared) {
		return
	}
	r.bps, r.at = bps, now
}

// current is what the running upload gets at this moment, which counts a leg without acks too.
func (r *legUploadRate) current(trip time.Duration, now int64) (bps float64, known bool) {
	nanos := now - r.marks[0].at
	if !r.running || !r.full || r.spared || nanos < int64(max(legUploadLook, legUploadLookTrips*trip)) {
		return 0, false
	}
	return float64(byteDelta(r.acked, r.marks[0].acked)) / (float64(nanos) / float64(time.Second)), true
}

// grown is what the leg delivers at this moment if it was sent enough to tell, 0 otherwise. A leg
// that was slow before and gets little to send shows with it that it is fast again.
func (r *legUploadRate) grown(trip time.Duration, now int64) float64 {
	nanos := now - r.marks[0].at
	if !r.running && now-r.endAt > int64(legBurstGap) || nanos < int64(max(legUploadLook, legUploadLookTrips*trip)) {
		return 0
	}
	return float64(byteDelta(r.acked, r.marks[0].acked)) / (float64(nanos) / float64(time.Second))
}

// legUploadRates is the speed of each leg of a mux by transport, and of all together.
type legUploadRates struct {
	mu    sync.Mutex
	byLeg map[uuid.UUID]*legUploadRate
	all   legUploadRate
}

// uploadRatesNote reads what the peer acked. Call it after each ack.
func (m *routeMux) uploadRatesNote(now int64) {
	loads, all := m.retxBuf.uploadLoads()
	speeds := m.uploadSpeeds.Load()
	u := &m.uploadRates
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.byLeg == nil {
		u.byLeg = make(map[uuid.UUID]*legUploadRate, len(loads))
	}
	for id, load := range loads {
		r := u.byLeg[id]
		if r == nil {
			r = &legUploadRate{}
			u.byLeg[id] = r
		}
		// Another tunnel may have measured the leg since, and what it found is the speed to compare with.
		if bps, seen := speeds.latest(id); bps > 0 && seen.UnixNano() > r.at {
			r.bps, r.at = bps, seen.UnixNano()
		}
		at := r.at
		if r.record(load, now); r.at != at {
			speeds.note(id, r.bps, time.Unix(0, r.at))
		}
	}
	u.all.record(all, now)
}

// uploadRate is the speed of the leg and how old it is, 0 for an unknown one. uuid.Nil is for
// the whole group.
func (m *routeMux) uploadRate(id uuid.UUID) (bps float64, age time.Duration) {
	u := &m.uploadRates
	u.mu.Lock()
	defer u.mu.Unlock()
	r := u.byLeg[id]
	if id == uuid.Nil {
		r = &u.all
	}
	if r != nil && r.at != 0 {
		return r.bps, time.Since(time.Unix(0, r.at))
	}
	return 0, 0
}

// uploadGrown is the speed that a leg shows now, 0 when nothing tells it yet.
func (m *routeMux) uploadGrown(id uuid.UUID, trip time.Duration, now time.Time) float64 {
	u := &m.uploadRates
	u.mu.Lock()
	defer u.mu.Unlock()
	if r := u.byLeg[id]; r != nil {
		return r.grown(trip, now.UnixNano())
	}
	return 0
}

// uploadCurrent is what the leg gives the running upload now.
func (m *routeMux) uploadCurrent(id uuid.UUID, trip time.Duration, now time.Time) (bps float64, known bool) {
	u := &m.uploadRates
	u.mu.Lock()
	defer u.mu.Unlock()
	if r := u.byLeg[id]; r != nil {
		return r.current(trip, now.UnixNano())
	}
	return 0, false
}

// uploadLegSpared notes that the leg gets less than it could take.
func (m *routeMux) uploadLegSpared(id uuid.UUID) {
	u := &m.uploadRates
	u.mu.Lock()
	defer u.mu.Unlock()
	if r := u.byLeg[id]; r != nil && r.running {
		r.spared = true
	}
}

// uploadLegFull notes that a write waited because the connection of the leg took no more.
func (m *routeMux) uploadLegFull(id uuid.UUID) {
	u := &m.uploadRates
	u.mu.Lock()
	defer u.mu.Unlock()
	if r := u.byLeg[id]; r != nil && r.running {
		r.full = true
	}
}
