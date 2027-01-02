// Package router pkg/router/leg_direction.go c2-net-routing
//
// Places the download of a policy shaped tunnel on the leg that measured fastest for it.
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
	// normal.
	legSpeedRecall = 10 * time.Minute
	// legSpeedGain is the margin of a clearly faster leg, above the noise of one window.
	legSpeedGain = 1.25
	// legSpeedCollapse is the drop that is not explained by noise or ramp-up.
	legSpeedCollapse = 2.0
	// legMoveInterval is the least time between two decisions to move a download.
	legMoveInterval = 5 * time.Second
	// legFlowFresh is how long a window counts as running.
	legFlowFresh = 1500 * time.Millisecond
	// legRetryWait is the first wait after a change that gained nothing. It doubles up to legRetryWaitMax.
	legRetryWait    = legSpeedTrust
	legRetryWaitMax = 16 * legRetryWait
)

// legSpeed is what one leg has shown with a download that fills it.
type legSpeed struct {
	latest, best     float64 // bytes per second, all tunnels on the leg together
	latestAt, bestAt time.Time
}

// legFlowKey names the part of a leg that one tunnel uses.
type legFlowKey struct {
	tunnel *legDirection
	leg    uuid.UUID
}

// legFlow is what one tunnel moved on one leg in its last window.
type legFlow struct {
	bps float64
	at  time.Time
}

// legSpeeds is keyed by first-hop transport, so a leg that leaves and returns is known. All
// tunnels of a session use the same one. Leaf lock.
type legSpeeds struct {
	createdAt time.Time
	mu        sync.Mutex
	legs      map[uuid.UUID]*legSpeed
	flows     map[legFlowKey]legFlow
	rates     map[uuid.UUID]*legRate // downloads, see leg_download_class.go
	uploads   *legUploadSpeeds       // see leg_upload_pick.go
}

func newLegSpeeds(now time.Time) *legSpeeds {
	return &legSpeeds{createdAt: now, legs: map[uuid.UUID]*legSpeed{}, flows: map[legFlowKey]legFlow{}, rates: map[uuid.UUID]*legRate{}, uploads: newLegUploadSpeeds()}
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
		if now.Sub(v.latestAt) > legSpeedRecall {
			delete(s.legs, other)
		}
	}
	s.flows[legFlowKey{d, id}] = legFlow{bps: bps, at: now}
	total := 0.0
	for other, f := range s.flows {
		if now.Sub(f.at) > legFlowFresh {
			delete(s.flows, other)
		} else if other.leg == id {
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
		if other.tunnel != d && other.leg == id && now.Sub(f.at) <= legFlowFresh {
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

// slowKnown reports whether the leg was last seen far below the session.
func (s *legSpeeds) slowKnown(id uuid.UUID, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	latest := s.latestLocked(id, now)
	return latest > 0 && legSpeedCollapse*latest < s.shownLocked(now)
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

// legDirection is the state that places the download of one tunnel.
type legDirection struct {
	mu       sync.Mutex
	session  *legSpeeds
	movedAt  time.Time // the last move
	download downloadPlacement
	class    downloadClass
}

// speedsLocked is the session's record. A tunnel has its own until legSpeedsShare joins it.
func (d *legDirection) speedsLocked(now time.Time) *legSpeeds {
	if d.session == nil {
		d.session = newLegSpeeds(now)
	}
	return d.session
}

// legSpeedsShare gives the tunnels of a session one record, the oldest of theirs.
func legSpeedsShare(active []*RouteGroup, now time.Time) {
	var oldest *legSpeeds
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
		g.mux.uploadSpeedsShare(oldest.uploads)
		g.direction.mu.Unlock()
	}
}

// legDirectionMeasured reports whether this end places the download. Only the client of a
// policy shaped tunnel does, and an operator's direction pin turns it off.
func (rg *RouteGroup) legDirectionMeasured() bool {
	return rg.initiator && rg.mux != nil && rg.mux.isDirectional() && rg.mux.sackEnabled &&
		rg.mux.flipPinMode() == routing.DirectionAuto && rg.policyShape() != ""
}
