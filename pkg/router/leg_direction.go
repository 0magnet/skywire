// Package router pkg/router/leg_direction.go c2-net-routing
//
// Places each direction of a policy shaped tunnel on the leg that measured fastest for it.
package router

import (
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/skycoin/skywire/pkg/routing"
)

const (
	// legSpeedTrust outlasts one transfer and the pause before the next. A congestion window
	// that collapsed has usually recovered after it.
	legSpeedTrust = time.Minute
	// legSpeedRecall keeps the best speed longer, or a leg that is slow after a pause looks
	// normal. It only starts a trial, which then decides.
	legSpeedRecall = 10 * time.Minute
	// legSpeedGain is the margin of a clearly faster leg, above the noise of one window.
	legSpeedGain = 1.25
	// legSpeedCollapse is the drop that is not explained by noise or ramp-up.
	legSpeedCollapse = 2.0
	// legMoveInterval is the least time between two decisions to move a direction.
	legMoveInterval = 5 * time.Second
	// legFlowFresh is how long a window counts as running, three windows of an upload.
	legFlowFresh = 3 * uploadWindow
	// legRetryWait is the first wait after a lost trial. It doubles up to legRetryWaitMax.
	legRetryWait    = legSpeedTrust
	legRetryWaitMax = 16 * legRetryWait
)

// legSpeed is what one leg has shown in one direction while the sender wanted more.
type legSpeed struct {
	latest, best     float64 // bytes per second, all tunnels on the leg together
	latestAt, bestAt time.Time
	retryWait        time.Duration
	retryAt          time.Time
	even             bool // the lost trial was about as fast as the leg it left
}

// legFlow is what one tunnel moved in its last window.
type legFlow struct {
	leg uuid.UUID
	bps float64
	at  time.Time
}

// legSpeeds is keyed by first-hop transport, so a leg that leaves and returns is known. All
// tunnels of a session use the same one. Leaf lock.
type legSpeeds struct {
	mu    sync.Mutex
	legs  map[uuid.UUID]*legSpeed
	flows map[*legDirection]legFlow
}

func newLegSpeeds() *legSpeeds {
	return &legSpeeds{legs: map[uuid.UUID]*legSpeed{}, flows: map[*legDirection]legFlow{}}
}

func (s *legSpeeds) entryLocked(id uuid.UUID) *legSpeed {
	v := s.legs[id]
	if v == nil {
		v = &legSpeed{}
		s.legs[id] = v
	}
	return v
}

// note records a window of tunnel d. Tunnels that share the leg add up to its speed.
func (s *legSpeeds) note(d *legDirection, id uuid.UUID, bps float64, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for other, v := range s.legs {
		if now.Sub(v.latestAt) > legSpeedRecall && now.After(v.retryAt.Add(legRetryWaitMax)) {
			delete(s.legs, other)
		}
	}
	s.flows[d] = legFlow{leg: id, bps: bps, at: now}
	total := 0.0
	for other, f := range s.flows {
		if now.Sub(f.at) > legFlowFresh {
			delete(s.flows, other)
		} else if f.leg == id {
			total += f.bps
		}
	}
	v := s.entryLocked(id)
	v.latest, v.latestAt = total, now
	if total >= v.best || now.Sub(v.bestAt) > legSpeedRecall {
		v.best, v.bestAt = total, now
	}
}

func (s *legSpeeds) latestLocked(id uuid.UUID, now time.Time) float64 {
	if v := s.legs[id]; v != nil && now.Sub(v.latestAt) <= legSpeedTrust {
		return v.latest
	}
	return 0
}

// share is what tunnel d can expect of the leg beside the tunnels that use it now. It is 0
// when the speed of the leg is unknown or too old.
func (s *legSpeeds) share(d *legDirection, id uuid.UUID, now time.Time) float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.shareLocked(d, id, now)
}

func (s *legSpeeds) shareLocked(d *legDirection, id uuid.UUID, now time.Time) float64 {
	users := 1.0
	for other, f := range s.flows {
		if other != d && f.leg == id && now.Sub(f.at) <= legFlowFresh {
			users++
		}
	}
	return s.latestLocked(id, now) / users
}

// shown is the highest recent speed of any leg of the session, what "slow" is measured by.
func (s *legSpeeds) shown(now time.Time) float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.shownLocked(now)
}

func (s *legSpeeds) shownLocked(now time.Time) float64 {
	best := 0.0
	for _, v := range s.legs {
		if now.Sub(v.bestAt) <= legSpeedRecall {
			best = max(best, v.best)
		}
	}
	return best
}

// flowing is what all tunnels of the session move now.
func (s *legSpeeds) flowing(now time.Time) float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	total := 0.0
	for _, f := range s.flows {
		if now.Sub(f.at) <= legFlowFresh {
			total += f.bps
		}
	}
	return total
}

// slowKnown reports whether the leg was last seen far below the session.
func (s *legSpeeds) slowKnown(id uuid.UUID, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	latest := s.latestLocked(id, now)
	return latest > 0 && legSpeedCollapse*latest < s.shownLocked(now)
}

// trialDue reports whether the speed of the leg is unknown and no lost trial holds it back.
// A leg that was as fast as the other one may be tried again when that one is slow.
func (s *legSpeeds) trialDue(id uuid.UUID, now time.Time, slow bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := s.legs[id]
	return s.latestLocked(id, now) == 0 && (v == nil || !now.Before(v.retryAt) || (slow && v.even))
}

// trialLost makes the next trial of the leg wait twice as long as the last one.
func (s *legSpeeds) trialLost(id uuid.UUID, now time.Time, even bool) time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := s.entryLocked(id)
	v.retryWait = min(max(2*v.retryWait, legRetryWait), legRetryWaitMax)
	v.retryAt, v.even = now.Add(v.retryWait), even
	return v.retryWait
}

func (s *legSpeeds) trialWon(id uuid.UUID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if v := s.legs[id]; v != nil {
		v.retryWait, v.retryAt, v.even = 0, time.Time{}, false
	}
}

// fastest is the leg other than current that promises tunnel d the most.
func (s *legSpeeds) fastest(d *legDirection, legs []uuid.UUID, current uuid.UUID, now time.Time) (uuid.UUID, float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	id, bps := uuid.Nil, 0.0
	for _, leg := range legs {
		if v := s.shareLocked(d, leg, now); leg != current && v > bps {
			id, bps = leg, v
		}
	}
	return id, bps
}

// legSpeedText prints a speed for the reason of a mux event.
func legSpeedText(bps float64) string { return fmt.Sprintf("%.2f MB/s", bps/1e6) }

// legSpeedSession is what the tunnels of one app to one exit measured.
type legSpeedSession struct {
	createdAt        time.Time
	upload, download *legSpeeds
}

func newLegSpeedSession(now time.Time) *legSpeedSession {
	return &legSpeedSession{createdAt: now, upload: newLegSpeeds(), download: newLegSpeeds()}
}

// legDirection is the state that places both directions of one tunnel.
type legDirection struct {
	mu       sync.Mutex
	session  *legSpeedSession
	movedAt  time.Time // the last move of either direction
	upload   uploadPlacement
	download downloadPlacement
}

// speedsLocked is the session's record. A tunnel has its own until legSpeedsShare joins it.
func (d *legDirection) speedsLocked(now time.Time) *legSpeedSession {
	if d.session == nil {
		d.session = newLegSpeedSession(now)
	}
	return d.session
}

// legSpeedsShare gives the tunnels of a session one record, the oldest of theirs.
func legSpeedsShare(active []*RouteGroup, now time.Time) {
	var oldest *legSpeedSession
	for _, g := range active {
		g.direction.mu.Lock()
		if s := g.direction.speedsLocked(now); oldest == nil || s.createdAt.Before(oldest.createdAt) {
			oldest = s
		}
		g.direction.mu.Unlock()
	}
	for _, g := range active {
		g.direction.mu.Lock()
		g.direction.session = oldest
		g.direction.mu.Unlock()
	}
}

// legDirectionMeasured reports whether this end places the directions. Only the client of a
// policy shaped tunnel does, and an operator's direction pin turns it off.
func (rg *RouteGroup) legDirectionMeasured() bool {
	return rg.initiator && rg.mux != nil && rg.mux.isDirectional() && rg.mux.sackEnabled &&
		rg.mux.flipPinMode() == routing.DirectionAuto && rg.policyShape() != ""
}
