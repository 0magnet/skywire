// Package router pkg/router/leg_upload_rate.go c2-net-routing
//
// Measures how fast each leg delivers uploads, from the acks of the peer.
package router

import (
	"sync"
	"time"

	"github.com/google/uuid"
)

// legUploadRate is the speed of one leg. An upload shares its bytes over the legs by their
// room, so a leg that was busy shows its own speed.
type legUploadRate struct {
	acked               uint64 // the count of the last look
	owed                bool   // bytes waited for an ack then
	burstAt, burstStart int64
	burstBytes          uint64
	steadyBytes         uint64
	steadyNanos         int64
	bps                 float64
	at                  int64 // UnixNano, 0 for a leg of unknown speed
}

// record takes the bytes acked until now, and the ones that wait for an ack. As for downloads, the
// start of a burst is left out. A leg that owed bytes all the time had no pause, it is slow.
func (r *legUploadRate) record(acked uint64, held int64, now int64) {
	n, owed := byteDelta(acked, r.acked), r.owed
	r.acked, r.owed = acked, held > 0
	gap := now - r.burstAt
	if gap > int64(legBurstGap) && !owed && (n > 0 || held > 0) {
		r.burstAt, r.burstStart, r.burstBytes = now, now, n
		r.steadyBytes, r.steadyNanos = 0, 0
		return
	}
	if n == 0 {
		return
	}
	r.burstAt = now
	r.burstBytes += n
	if r.burstBytes <= legBurstRampBytes && now-r.burstStart <= int64(legBurstRampTime) {
		return
	}
	r.steadyBytes += n
	r.steadyNanos += gap
	if r.steadyNanos < int64(legRateTime) && (r.steadyBytes < legRateBytes || r.steadyNanos <= 0) {
		return
	}
	bps := float64(r.steadyBytes) / (float64(r.steadyNanos) / float64(time.Second))
	if r.at != 0 && now-r.at < int64(legSpeedRecall) {
		bps = (bps + r.bps) / 2
	}
	r.bps, r.at = bps, now
	r.steadyBytes, r.steadyNanos = 0, 0
}

// legUploadRates is the speed of each leg of a mux by transport.
type legUploadRates struct {
	mu    sync.Mutex
	byLeg map[uuid.UUID]*legUploadRate
}

// uploadRatesNote reads what the peer acked. Call it after each ack.
func (m *routeMux) uploadRatesNote(now int64) {
	acked, held := m.retxBuf.ackedByLeg()
	u := &m.uploadRates
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.byLeg == nil {
		u.byLeg = make(map[uuid.UUID]*legUploadRate, len(acked))
	}
	for id, bytes := range acked {
		r := u.byLeg[id]
		if r == nil {
			r = &legUploadRate{}
			u.byLeg[id] = r
		}
		at := r.at
		if r.record(bytes, held[id], now); r.at != at {
			m.uploadSpeeds.Load().note(id, r.bps, time.Unix(0, r.at))
		}
	}
	for id := range u.byLeg {
		if _, known := acked[id]; !known {
			delete(u.byLeg, id)
		}
	}
}

// uploadRate is the speed of the leg and how old it is, 0 for an unknown one.
func (m *routeMux) uploadRate(id uuid.UUID) (bps float64, age time.Duration) {
	u := &m.uploadRates
	u.mu.Lock()
	defer u.mu.Unlock()
	if r := u.byLeg[id]; r != nil && r.at != 0 {
		return r.bps, time.Since(time.Unix(0, r.at))
	}
	return 0, 0
}
