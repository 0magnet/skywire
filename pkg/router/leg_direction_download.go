// Package router pkg/router/leg_direction_download.go c2-net-routing
package router

import (
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/skycoin/skywire/pkg/router/routersettings"
)

const (
	// downloadWindow is the least time between two looks, at the cadence of the arbiter.
	downloadWindow = 900 * time.Millisecond
	// downloadSlowWindows is how long a download has to be slow before it moves. A short
	// transfer never gets there.
	downloadSlowWindows = 4
)

// downloadPlacement decides which leg the download rides. Guarded by legDirection.mu. The
// exit never leaves its first leg, so a download moves when its leg goes back to the pool.
type downloadPlacement struct {
	payload  map[uuid.UUID]uint64
	windowAt time.Time
	leg      uuid.UUID     // the leg that carried most of the last window
	bps      float64       // the last window, all legs
	windows  int           // windows in a row with a download on leg
	slowest  []float64     // the last downloadSlowWindows windows
	baseline float64       // the speed before the last move, 0 once it is judged
	wait     time.Duration // after a move that gained nothing
	retryAt  time.Time
	moving   bool
}

// downloadSample folds the payload each leg delivered so far into the speed of the leg that
// carries the download.
func (d *legDirection) downloadSample(now time.Time, payload map[uuid.UUID]uint64, floor float64) {
	p, speeds := &d.download, d.speedsLocked(now).download
	elapsed := now.Sub(p.windowAt)
	if elapsed < downloadWindow {
		return
	}
	first := p.windowAt.IsZero()
	var total, most uint64
	leg := uuid.Nil
	for id, n := range payload {
		prev, known := p.payload[id]
		if !known {
			continue
		}
		moved := byteDelta(n, prev)
		total += moved
		if moved > most {
			leg, most = id, moved
		}
	}
	p.payload, p.windowAt, p.bps = payload, now, float64(total)/elapsed.Seconds()
	if first || p.bps < floor || leg != p.leg {
		p.leg, p.windows, p.slowest = leg, 0, nil
		return
	}
	p.windows++
	p.slowest = append(p.slowest, p.bps)
	if len(p.slowest) > downloadSlowWindows {
		p.slowest = p.slowest[1:]
	}
	speeds.note(d, leg, p.bps, now)
	if p.baseline > 0 && p.windows >= downloadSlowWindows {
		if p.level() >= legSpeedGain*p.baseline {
			p.wait, p.retryAt = 0, time.Time{}
		}
		p.baseline = 0
	}
}

// level is the best of the last windows, so one good second clears the leg.
func (p *downloadPlacement) level() float64 {
	best := 0.0
	for _, bps := range p.slowest {
		best = max(best, bps)
	}
	return best
}

// downloadStep returns why the download should leave its leg, if it should. session is what
// all tunnels to this exit receive, because tunnels that share a line are all slower.
func (d *legDirection) downloadStep(now time.Time, legs []uuid.UUID, session float64) (legMove, bool) {
	p, speeds := &d.download, d.speedsLocked(now).download
	if p.windows < downloadSlowWindows || p.moving || d.upload.trial != nil ||
		now.Sub(d.movedAt) < legMoveInterval || now.Before(p.retryAt) {
		return legMove{}, false
	}
	level := p.level()
	shown := speeds.shown(now)
	to, other := speeds.fastest(d, legs, p.leg, now)
	if legSpeedCollapse*max(level, session) >= shown {
		return legMove{}, false
	}
	if other < legSpeedGain*level {
		to = uuid.Nil
		for _, id := range legs {
			if id != p.leg && speeds.share(d, id, now) == 0 {
				to = id
				break
			}
		}
	}
	if to == uuid.Nil {
		return legMove{}, false
	}
	p.wait = min(max(2*p.wait, legRetryWait), legRetryWaitMax) // until the next windows prove a gain
	p.retryAt = now.Add(p.wait)
	d.movedAt, p.moving, p.baseline = now, true, level
	return legMove{to: to, reason: fmt.Sprintf("the download ran at %s or less for %d s, this session has shown %s",
		legSpeedText(level), downloadSlowWindows, legSpeedText(shown))}, true
}

// downloadLook samples the download of g and returns its speed in the last window.
func (rg *RouteGroup) downloadLook(now time.Time) float64 {
	rg.mu.Lock()
	payload := map[uuid.UUID]uint64{}
	for i, lg := range rg.legs {
		if leg := rg.mux.legAt(i); leg != nil && lg.tp != nil {
			payload[lg.tp.Entry.ID] = leg.payloadBytes.Load()
		}
	}
	rg.mu.Unlock()
	rg.direction.mu.Lock()
	defer rg.direction.mu.Unlock()
	rg.direction.downloadSample(now, payload, float64(rg.knInt(routersettings.PoolLoadMinBps)))
	return rg.direction.download.bps
}

// downloadPlace moves the download of at most one of the session's tunnels off a slow leg.
func downloadPlace(active []*RouteGroup, now time.Time, frozen bool) bool {
	var placed []*RouteGroup
	session := 0.0
	for _, g := range active {
		bps := g.downloadLook(now)
		session += bps
		if g.legDirectionMeasured() && g.mux.legRehomeEnabled && g.splitOnRelease() {
			placed = append(placed, g)
		}
	}
	if frozen {
		return false
	}
	for _, g := range placed {
		s := g.uploadSampleRead()
		g.direction.mu.Lock()
		from := g.direction.download.leg
		move, due := g.direction.downloadStep(now, s.legs, session)
		g.direction.mu.Unlock()
		if due {
			g.downloadMove(from, s.current, move)
			return true
		}
	}
	return false
}

// downloadMove hands the slow leg back to the pool. The upload leaves it first, because the
// exit gives frames that arrive on it after that to another group.
func (rg *RouteGroup) downloadMove(from, upload uuid.UUID, move legMove) {
	if upload == from {
		rg.uploadMove(upload, legMove{to: move.to, reason: "the leg goes back to the pool, " + move.reason})
	}
	prev, _ := rg.legByID(from)
	_, err := rg.splitLeg(from, move.reason)
	rg.direction.mu.Lock()
	rg.direction.download.moving = false
	rg.direction.mu.Unlock()
	if err != nil {
		rg.logger.WithError(err).Infof("The download stays on its leg (%s)", move.reason)
		return
	}
	idx, tp := rg.legByID(move.to)
	rg.noteLegEvent(MuxEventDownloadMoved, fmt.Sprintf("leg %d went back to the pool, %s", prev, move.reason),
		MuxByAdaptive, idx, rg.legCount(), tp, nil)
}

// downloadSlowKnown reports whether the session saw a slow download on this leg not long
// ago, so the leg that a download just left is not taken back at once.
func (rg *RouteGroup) downloadSlowKnown(id uuid.UUID, now time.Time) bool {
	rg.direction.mu.Lock()
	speeds := rg.direction.speedsLocked(now).download
	rg.direction.mu.Unlock()
	return speeds.slowKnown(id, now)
}
