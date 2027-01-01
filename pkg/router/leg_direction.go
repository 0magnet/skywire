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
	// legSpeedGain is the margin of a clearly faster leg, above the noise of one window.
	legSpeedGain = 1.25
	// legSpeedCollapse is the drop that is not explained by noise or ramp-up.
	legSpeedCollapse = 2.0
	// legMoveInterval is the least time between two decisions to move a direction.
	legMoveInterval = 5 * time.Second
	// legRetryWait is the first wait after a lost trial. It doubles up to legRetryWaitMax.
	legRetryWait    = legSpeedTrust
	legRetryWaitMax = 16 * legRetryWait
)

// legSpeed is what one leg has shown in one direction while the sender wanted more.
type legSpeed struct {
	latest, best     float64 // bytes per second
	latestAt, bestAt time.Time
	retryWait        time.Duration
	retryAt          time.Time
}

// legSpeeds is keyed by first-hop transport, so a leg that leaves and returns is known.
type legSpeeds map[uuid.UUID]*legSpeed

func (s legSpeeds) note(id uuid.UUID, bps float64, now time.Time) {
	for other, v := range s {
		if now.Sub(v.latestAt) > legSpeedTrust && now.After(v.retryAt.Add(legRetryWaitMax)) {
			delete(s, other)
		}
	}
	v := s[id]
	if v == nil {
		v = &legSpeed{}
		s[id] = v
	}
	v.latest, v.latestAt = bps, now
	if bps >= v.best || now.Sub(v.bestAt) > legSpeedTrust {
		v.best, v.bestAt = bps, now
	}
}

// latest is the last speed of the leg, 0 when it is unknown or too old.
func (s legSpeeds) latest(id uuid.UUID, now time.Time) float64 {
	if v := s[id]; v != nil && now.Sub(v.latestAt) <= legSpeedTrust {
		return v.latest
	}
	return 0
}

// best is the highest speed of the leg that is still trusted, or 0.
func (s legSpeeds) best(id uuid.UUID, now time.Time) float64 {
	if v := s[id]; v != nil && now.Sub(v.bestAt) <= legSpeedTrust {
		return v.best
	}
	return 0
}

// trialDue reports whether the speed of the leg is unknown and no lost trial holds it back.
func (s legSpeeds) trialDue(id uuid.UUID, now time.Time) bool {
	return s.latest(id, now) == 0 && (s[id] == nil || !now.Before(s[id].retryAt))
}

// trialLost makes the next trial of the leg wait twice as long as the last one.
func (s legSpeeds) trialLost(id uuid.UUID, now time.Time) {
	v := s[id]
	if v == nil {
		v = &legSpeed{}
		s[id] = v
	}
	v.retryWait = min(max(2*v.retryWait, legRetryWait), legRetryWaitMax)
	v.retryAt = now.Add(v.retryWait)
}

func (s legSpeeds) trialWon(id uuid.UUID) {
	if v := s[id]; v != nil {
		v.retryWait, v.retryAt = 0, time.Time{}
	}
}

// fastest is the leg other than current with the highest latest speed.
func (s legSpeeds) fastest(legs []uuid.UUID, current uuid.UUID, now time.Time) (uuid.UUID, float64) {
	id, bps := uuid.Nil, 0.0
	for _, leg := range legs {
		if v := s.latest(leg, now); leg != current && v > bps {
			id, bps = leg, v
		}
	}
	return id, bps
}

// legSpeedText prints a speed for the reason of a mux event.
func legSpeedText(bps float64) string { return fmt.Sprintf("%.2f MB/s", bps/1e6) }

// legDirection is the state that places both directions of one tunnel. Leaf lock.
type legDirection struct {
	mu       sync.Mutex
	movedAt  time.Time // the last move of either direction
	upload   uploadPlacement
	download downloadPlacement
}

// legDirectionMeasured reports whether this end places the directions. Only the client of a
// policy shaped tunnel does, and an operator's direction pin turns it off.
func (rg *RouteGroup) legDirectionMeasured() bool {
	return rg.initiator && rg.mux != nil && rg.mux.isDirectional() && rg.mux.sackEnabled &&
		rg.mux.flipPinMode() == routing.DirectionAuto && rg.policyShape() != ""
}
