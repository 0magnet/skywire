// Package router pkg/router/leg_upload_pick.go c2-net-routing
//
// Starts an upload on its fastest leg, and the others help by what they deliver meanwhile.
package router

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/skycoin/skywire/pkg/transport"
)

const (
	// uploadBurstBytes written without a pause are an upload. Requests are smaller, and they
	// keep the leg that answers soonest.
	uploadBurstBytes = 256 * 1024
	// uploadLegRefresh is how often a running upload looks for a faster leg.
	uploadLegRefresh = time.Second
	// uploadHelperTrips is how many round trips a helping leg may always hold, so it can grow.
	uploadHelperTrips = 3
	// uploadNearShare of the round trip of the direct leg is about as near.
	uploadNearShare = 1.05
)

// legUploadSpeed is what a transport showed with uploads. triedAt is its last trial.
type legUploadSpeed struct {
	bps         float64
	at, triedAt time.Time
}

// legUploadSpeeds is the upload speed per transport, for all tunnels of a session. Leaf lock.
type legUploadSpeeds struct {
	mu    sync.Mutex
	byLeg map[uuid.UUID]legUploadSpeed
}

func newLegUploadSpeeds() *legUploadSpeeds {
	return &legUploadSpeeds{byLeg: map[uuid.UUID]legUploadSpeed{}}
}

// note keeps the newest speed of the leg, and forgets the old ones.
func (s *legUploadSpeeds) note(id uuid.UUID, bps float64, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for other, v := range s.byLeg {
		if at.Sub(v.at) > legSpeedRecall && at.Sub(v.triedAt) > legSpeedRecall {
			delete(s.byLeg, other)
		}
	}
	if v := s.byLeg[id]; at.After(v.at) {
		v.bps, v.at = bps, at
		s.byLeg[id] = v
	}
}

// latest is the newest speed of the leg, however old, and when it was seen.
func (s *legUploadSpeeds) latest(id uuid.UUID) (bps float64, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := s.byLeg[id]
	return v.bps, v.at
}

// read is the speed of the leg, 0 for one of unknown speed. trial is whether it may be tried.
func (s *legUploadSpeeds) read(id uuid.UUID, now time.Time) (bps float64, trial bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := s.byLeg[id]
	if v.bps > 0 && now.Sub(v.at) <= legSpeedRecall {
		return v.bps, false
	}
	return 0, now.Sub(v.triedAt) > legClassRetryWait
}

func (s *legUploadSpeeds) tried(id uuid.UUID, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := s.byLeg[id]
	v.triedAt = now
	s.byLeg[id] = v
}

// copyTo gives the speeds to the record that this one is replaced by.
func (s *legUploadSpeeds) copyTo(next *legUploadSpeeds) {
	s.mu.Lock()
	speeds := make(map[uuid.UUID]legUploadSpeed, len(s.byLeg))
	for id, v := range s.byLeg {
		speeds[id] = v
	}
	s.mu.Unlock()
	for id, v := range speeds {
		if v.bps > 0 {
			next.note(id, v.bps, v.at)
		}
	}
}

// uploadSpeedsShare makes the mux use the record of its session.
func (m *routeMux) uploadSpeedsShare(s *legUploadSpeeds) {
	if was := m.uploadSpeeds.Swap(s); was != s {
		was.copyTo(s)
	}
}

// uploadBurst counts what the client writes without a pause.
type uploadBurst struct {
	bytes, at atomic.Int64
}

// uploadLegPick is the leg of the running upload. Guarded by the route group's mu, but for trial.
type uploadLegPick struct {
	id       uuid.UUID
	pickedAt time.Time
	looked   bool        // since the burst began, so a running upload starts no trial
	trial    atomic.Bool // the leg is used to learn its speed
}

// uploadWriteStarts and uploadWriteEnds enclose each write. The time that the writer waits for
// room between them is no pause.
func (m *routeMux) uploadWriteStarts(n int) {
	if time.Now().UnixNano()-m.uploadBurst.at.Load() > int64(legBurstGap) {
		m.uploadBurst.bytes.Store(0)
	}
	m.uploadBurst.bytes.Add(int64(n))
	m.uploadWriteEnds()
}

func (m *routeMux) uploadWriteEnds() { m.uploadBurst.at.Store(time.Now().UnixNano()) }

// uploadLeg is the leg for the running upload, or -1 without one or without a known speed.
// Caller holds rg.mu.
func (m *routeMux) uploadLeg(legs []groupLeg) int {
	p := &m.uploadPick
	if m.uploadBurst.bytes.Load() <= uploadBurstBytes {
		p.looked = false
		if p.id != uuid.Nil {
			p.id = uuid.Nil
			p.trial.Store(false)
			m.confinedFwdAtNano = 0
		}
		return -1
	}
	now, held := time.Now(), -1
	if now.Sub(p.pickedAt) < uploadLegRefresh && p.looked && p.id == uuid.Nil {
		return -1
	}
	for idx := range legs {
		if tp := legs[idx].tp; p.id != uuid.Nil && tp != nil && tp.Entry.ID == p.id && !tp.Closed() && m.legReadyAt(idx) {
			held = idx
		}
	}
	if held >= 0 && now.Sub(p.pickedAt) < uploadLegRefresh {
		return held
	}
	p.pickedAt = now
	starts := !p.looked
	p.looked = true
	next, trial, reason := m.uploadLegChoose(legs, held, starts, now)
	if next < 0 {
		p.id = uuid.Nil
		p.trial.Store(false)
		return -1
	}
	prev := m.confinedForwardIdx()
	p.id = legs[next].tp.Entry.ID
	p.trial.Store(trial)
	m.confinedFwdCur.Store(int64(next))
	if prev >= 0 && prev != next && m.onForwardRehome != nil {
		m.onForwardRehome(prev, next, legs[next].tp, len(legs), reason)
	}
	return next
}

// uploadLegChoose picks the fastest leg. One of unknown speed goes first when it is due, and the
// known ones help as soon as its window is full, so the trial costs little.
func (m *routeMux) uploadLegChoose(legs []groupLeg, held int, starts bool, now time.Time) (next int, trial bool, reason string) {
	speeds := m.uploadSpeeds.Load()
	best, bestBps, heldBps, untried := -1, 0.0, 0.0, -1
	for idx := range legs {
		tp := legs[idx].tp
		if tp == nil || tp.Closed() || !m.legReadyAt(idx) {
			continue
		}
		bps, due := m.uploadSpeed(tp, now)
		if idx == held {
			heldBps = bps
		}
		if bps > bestBps {
			best, bestBps = idx, bps
		}
		if bps <= 0 && due && untried < 0 {
			untried = idx
		}
	}
	switch {
	case best < 0 && held >= 0:
		return held, false, ""
	case best < 0:
		if near := m.uploadLegNear(legs); near >= 0 {
			return near, false, fmt.Sprintf("leg %d is no farther than the direct leg, and no upload speed is known", near)
		}
		return -1, false, ""
	case held >= 0 && m.uploadPick.trial.Load() && heldBps <= 0:
		return held, true, ""
	case untried >= 0 && (starts || held >= 0 && m.uploadCrawls(legs[held].tp)):
		speeds.tried(legs[untried].tp.Entry.ID, now)
		return untried, true, fmt.Sprintf("an upload learns the speed of leg %d, leg %d gives %s", untried, best, legSpeedText(bestBps))
	case held >= 0 && heldBps*legSpeedGain >= bestBps:
		return held, false, ""
	}
	return best, false, fmt.Sprintf("leg %d is the fastest for uploads with %s", best, legSpeedText(bestBps))
}

// uploadLegNear is the nearest multihop leg, if it is about as near as the direct one, or -1. Of
// two such legs the direct one is often far slower, as all tunnels share it.
func (m *routeMux) uploadLegNear(legs []groupLeg) int {
	near, nearMs, directMs := -1, 0.0, 0.0
	for idx := range legs {
		tp := legs[idx].tp
		if tp == nil || tp.Closed() || !m.legReadyAt(idx) {
			continue
		}
		ms := m.legE2ERttMsTp(tp.Entry.ID)
		if ms <= 0 {
			continue
		}
		if m.legIsDirectTp(tp) {
			if directMs <= 0 || ms < directMs {
				directMs = ms
			}
		} else if near < 0 || ms < nearMs {
			near, nearMs = idx, ms
		}
	}
	if directMs <= 0 || nearMs > uploadNearShare*directMs {
		return -1
	}
	return near
}

// uploadTrip is the round trip of the whole path of a leg in seconds.
func (m *routeMux) uploadTrip(tp *transport.ManagedTransport) float64 {
	return max(tp.GetLatency(), m.legE2ERttMsTp(tp.Entry.ID)) / 1000
}

// uploadSpeed is the speed of a leg, or what it gives now when that is far less. The oldest bytes
// tell it first, when they come much too late. A cold connection starts slowly for a moment.
func (m *routeMux) uploadSpeed(tp *transport.ManagedTransport, now time.Time) (bps float64, trial bool) {
	id := tp.Entry.ID
	bps, trial = m.uploadSpeeds.Load().read(id, now)
	trip := m.uploadTrip(tp)
	tripTime := time.Duration(trip * float64(time.Second))
	if running, known := m.uploadCurrent(id, tripTime, now); known && (bps <= 0 || legSpeedCollapse*running < bps) {
		return max(running, 1), false
	}
	bps = max(bps, m.uploadGrown(id, tripTime, now))
	if bps <= 0 || m.retxBuf == nil {
		return bps, trial
	}
	held := float64(m.retxBuf.HeldBytes([]uuid.UUID{id})[0])
	late := m.retxBuf.Owed(id).Seconds() - trip
	if late > legRateTime.Seconds() && held > 0 && legSpeedCollapse*held < bps*late {
		bps = held / late
	}
	return bps, false
}

// uploadHelperFull reports whether leg idx holds more than it delivers until the upload's own
// leg cur is through with its bytes. Any more would make the end of the upload wait for it.
func (m *routeMux) uploadHelperFull(legs []groupLeg, idx, cur int) bool {
	if idx == cur || idx >= len(legs) || cur >= len(legs) || legs[idx].tp == nil || legs[cur].tp == nil {
		return false
	}
	now := time.Now()
	own, _ := m.uploadSpeed(legs[cur].tp, now)
	helper, trip := legs[idx].tp.Entry.ID, m.uploadTrip(legs[idx].tp)
	bps, _ := m.uploadSpeeds.Load().read(helper, now)
	if own <= 0 || bps <= 0 {
		return false
	}
	bps = max(bps, m.uploadGrown(helper, time.Duration(trip*float64(time.Second)), now))
	// The round trip without the queue of the leg, or what it holds would allow it to hold more.
	if least := m.tpSelector.LegTripLeast(idx) / 1000; least > 0 {
		trip = min(trip, least)
	}
	held, _ := m.tpSelector.LegWindow(idx)
	ahead, _ := m.tpSelector.LegWindow(cur)
	full := held >= bps*max(uploadHelperTrips*trip, ahead/own)
	if full {
		m.uploadLegSpared(helper)
	}
	return full
}

// uploadCrawls reports whether the upload gets far less from its leg than the leg gave before, so
// that any other leg should help at once.
func (m *routeMux) uploadCrawls(tp *transport.ManagedTransport) bool {
	now := time.Now()
	known, _ := m.uploadSpeeds.Load().read(tp.Entry.ID, now)
	if known <= 0 {
		return false
	}
	bps, _ := m.uploadSpeed(tp, now)
	return bps < known
}

// fanoutLegFull reports whether a fanned out upload has to leave leg idx out for now. The delay of
// its last acks fills no leg that has little to deliver, or it would stay out for seconds.
func (m *routeMux) fanoutLegFull(legs []groupLeg, idx, cur int) bool {
	if held, _ := m.tpSelector.LegWindow(idx); idx != cur && held < legUploadBusyBytes {
		return false
	}
	return m.tpSelector.Saturated(idx) || m.uploadHelperFull(legs, idx, cur)
}
