// Package router pkg/router/leg_download_class.go c2-net-routing
//
// Tells the exit whether to send the download of a tunnel on its direct or its multihop leg.
package router

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/skycoin/skywire/pkg/router/routersettings"
	"github.com/skycoin/skywire/pkg/routing"
	"github.com/skycoin/skywire/pkg/transport"
)

const (
	// legBurstGap ends a burst. It is longer than a round trip, which slow start waits for.
	legBurstGap = 250 * time.Millisecond
	// legBurstRampBytes and legBurstRampTime are the start of a burst, in which TCP still
	// grows. Counting it would make short transfers look slow.
	legBurstRampBytes = 1024 * 1024
	legBurstRampTime  = 1500 * time.Millisecond
	// legRateBytes and legRateTime are what a speed needs to be known, whichever comes first.
	legRateBytes = 1024 * 1024
	legRateTime  = time.Second
	// legClassRetryWait is the first wait before a leg that lost is tried again.
	legClassRetryWait = 4 * legSpeedTrust
	// downloadAskWait is how long the exit may take to change the leg, and downloadAskMax how
	// often it is asked before it counts as one that does not know the packet.
	downloadAskWait = 3 * time.Second
	downloadAskMax  = 4
)

// legBurst counts the payload of a leg after the start of each burst, and its time.
type legBurst struct {
	bytes, nanos uint64
}

// recordBurst adds n bytes of payload that arrived at now. Each leg has one reader.
func (l *muxLeg) recordBurst(n uint64, now int64) {
	gap := now - l.burstAt.Swap(now)
	if gap < 0 || gap > int64(legBurstGap) {
		l.burstStart.Store(now)
		l.burstSeen.Store(n)
		return
	}
	if l.burstSeen.Add(n) > legBurstRampBytes || now-l.burstStart.Load() > int64(legBurstRampTime) {
		l.steadyBytes.Add(n)
		l.steadyNanos.Add(uint64(gap)) //nolint:gosec // checked above
	}
}

// legRate is how fast a leg delivered downloads, as far as the session knows.
type legRate struct {
	bps     float64
	at      time.Time
	wait    time.Duration // doubles each time the leg loses
	retryAt time.Time     // zero for a leg that did not lose
}

// downloadClass is the leg class that a tunnel asked the exit for. Guarded by legDirection.mu.
type downloadClass struct {
	direct  bool
	asks    int // in a row without an effect
	askedAt time.Time
	movedAt time.Time
	trial   bool // the leg is used to learn its speed
	crawl   legCrawl
	read    map[uuid.UUID]legBurst
	payload map[uuid.UUID]uint64
}

// downloadView is what one tick needs of one tunnel.
type downloadView struct {
	g        *RouteGroup
	legs     [2]uuid.UUID // multihop, direct
	moved    [2]uint64    // payload since the last tick
	carrying bool
	bps      float64 // the last window of downloadLook
	crawl    float64 // the speed of a download that is far too slow, else 0
}

func classIndex(direct bool) int {
	if direct {
		return 1
	}
	return 0
}

// current is the leg the exit was asked for, and other the one of the other class.
func (v *downloadView) current() uuid.UUID { return v.legs[classIndex(v.g.direction.class.direct)] }
func (v *downloadView) other() uuid.UUID   { return v.legs[classIndex(!v.g.direction.class.direct)] }

// downloadClassLegs is the leg that the exit takes in each class: an active one, else a spare.
func (rg *RouteGroup) downloadClassLegs() (legs [2]uuid.UUID) {
	var active [2]bool
	for i, lg := range rg.legs {
		if lg.tp == nil || lg.tp.Closed() || lg.fwd == nil {
			continue
		}
		c := classIndex(rg.mux.legIsDirectTp(lg.tp))
		if standby := rg.mux.isLegStandby(i); legs[c] == uuid.Nil || (!active[c] && !standby) {
			legs[c], active[c] = lg.tp.Entry.ID, !standby
		}
	}
	return legs
}

// downloadClassLook reads what the legs of g delivered since the last tick.
func (rg *RouteGroup) downloadClassLook() (v downloadView, steady [2]legBurst) {
	v.g = rg
	c := &rg.direction.class
	payload, read := map[uuid.UUID]uint64{}, map[uuid.UUID]legBurst{}
	rg.mu.Lock()
	v.legs = rg.downloadClassLegs()
	for i, lg := range rg.legs {
		if leg := rg.mux.legAt(i); leg != nil && lg.tp != nil {
			payload[lg.tp.Entry.ID] = leg.payloadBytes.Load()
			read[lg.tp.Entry.ID] = legBurst{bytes: leg.steadyBytes.Load(), nanos: leg.steadyNanos.Load()}
		}
	}
	rg.mu.Unlock()
	for i, id := range v.legs {
		before, known := c.payload[id]
		if !known {
			continue
		}
		v.moved[i] = byteDelta(payload[id], before)
		steady[i] = legBurst{bytes: byteDelta(read[id].bytes, c.read[id].bytes), nanos: byteDelta(read[id].nanos, c.read[id].nanos)}
		if v.moved[i] > 0 && steady[i].bytes < legRateBytes && steady[i].nanos < uint64(legRateTime) {
			read[id], steady[i] = c.read[id], legBurst{} // too little yet, so the next tick adds to it
		}
		if steady[i].bytes < legRateBytes && steady[i].nanos < uint64(legRateTime) {
			steady[i] = legBurst{}
		}
	}
	c.payload, c.read = payload, read
	v.carrying = v.moved[0]+v.moved[1] >= uint64(rg.knInt(routersettings.PoolLoadMinBps)) //nolint:gosec // positive
	v.bps = rg.direction.download.bps
	return v, steady
}

// rateNote folds the speed of a leg into what is known. beside tells that other tunnels
// downloaded too, which explains a speed that is a little lower.
func (s *legSpeeds) rateNote(id uuid.UUID, bps float64, beside bool, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.rates[id]
	switch {
	case r == nil:
		s.rates[id] = &legRate{bps: bps, at: now}
		return
	case now.Sub(r.at) > legSpeedRecall || !r.retryAt.IsZero() && !now.Before(r.retryAt):
		r.bps = bps
	case beside && bps < r.bps && legSpeedCollapse*bps >= r.bps:
	default:
		r.bps = (r.bps + bps) / 2
	}
	r.at = now
}

// rateRead is the speed that one more tunnel can expect of a leg that users already have.
func (s *legSpeeds) rateRead(id uuid.UUID, users int) (bps float64, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r := s.rates[id]; r != nil {
		return r.bps / float64(users+1), r.at
	}
	return 0, time.Time{}
}

// rateTrialDue reports whether it is time to learn the speed of the leg.
func (s *legSpeeds) rateTrialDue(id uuid.UUID, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.rates[id]
	switch {
	case r == nil:
		return true
	case r.retryAt.IsZero():
		return now.Sub(r.at) > legSpeedRecall
	}
	return !now.Before(r.retryAt)
}

// rateLost makes the leg wait for its next trial, rateWon forgets earlier losses.
func (s *legSpeeds) rateLost(id uuid.UUID, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r := s.rates[id]; r != nil {
		r.wait = min(max(2*r.wait, legClassRetryWait), legRetryWaitMax)
		r.retryAt = now.Add(r.wait)
	}
}

func (s *legSpeeds) rateWon(id uuid.UUID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r := s.rates[id]; r != nil {
		r.wait, r.retryAt = 0, time.Time{}
	}
}

// downloadClassStep decides whether the tunnel of v changes its leg. The users are how many
// other tunnels have each leg, and trial is whether one of the session is learning.
func (d *legDirection) downloadClassStep(now time.Time, v *downloadView, usersCurrent, usersOther int, trial bool) (string, bool) {
	c, s := &d.class, d.speedsLocked(now)
	current, other := v.current(), v.other()
	have, haveAt := s.rateRead(current, usersCurrent)
	want, _ := s.rateRead(other, usersOther)
	if c.crawl.left != uuid.Nil || c.crawl.settled {
		return "", false // the download stays until it ends
	}
	if v.crawl > 0 && (want <= 0 || want >= legSpeedCollapse*v.crawl) {
		c.trial = false
		c.crawl.leave(current)
		return fmt.Sprintf("the download gets %s on the other leg, which gave %s before", legSpeedText(v.crawl), legSpeedText(have)), true
	}
	margin := legSpeedGain
	if v.carrying {
		margin = legSpeedCollapse // what the old leg still holds comes late
	}
	if c.trial {
		if !haveAt.After(c.movedAt) {
			return "", false
		}
		if have >= want {
			c.trial = false
			s.rateWon(current)
			return "", false
		}
		if v.carrying && want < margin*have {
			return "", false
		}
	} else if have <= 0 || want < margin*have {
		slow := legSpeedCollapse*have < s.shown(now)
		if have <= 0 || (v.carrying && !slow) || trial || !s.rateTrialDue(other, now) {
			return "", false
		}
		c.trial = true
		return fmt.Sprintf("to learn the speed of this leg, the other one gives %s", legSpeedText(have)), true
	}
	if now.Sub(c.movedAt) < legMoveInterval && !c.trial {
		return "", false
	}
	c.trial = false
	s.rateLost(current, now)
	return fmt.Sprintf("this leg gives %s and the other one %s", legSpeedText(want), legSpeedText(have)), true
}

// downloadClassPlace chooses the leg class of every tunnel that has both, and moves at most
// one. An upload makes the exit change the class by itself, so each tunnel asks for its own.
func downloadClassPlace(placed []*RouteGroup, now time.Time, frozen bool) bool {
	views := make([]downloadView, 0, len(placed))
	steady := make([][2]legBurst, 0, len(placed))
	trial := false
	for _, g := range placed {
		g.direction.mu.Lock()
		v, rates := g.downloadClassLook()
		if c := &g.direction.class; v.legs[0] == uuid.Nil || v.legs[1] == uuid.Nil {
			c.asks, c.trial, c.direct = 0, false, false
		}
		trial = trial || g.direction.class.trial
		g.direction.mu.Unlock()
		views, steady = append(views, v), append(steady, rates)
	}
	for i := range views {
		v := &views[i]
		for class, r := range steady[i] {
			if r.nanos == 0 {
				continue
			}
			users, beside := 1, false
			for j := range views {
				if j != i && views[j].carrying {
					beside = true
					if views[j].moved[0] > 0 && views[j].legs[0] == v.legs[class] || views[j].moved[1] > 0 && views[j].legs[1] == v.legs[class] {
						users++
					}
				}
			}
			v.g.direction.mu.Lock()
			speeds := v.g.direction.speedsLocked(now)
			v.g.direction.mu.Unlock()
			speeds.rateNote(v.legs[class], float64(users)*float64(r.bytes)/(float64(r.nanos)/1e9), beside, now)
		}
	}
	downloadCrawlLook(views, now)
	for i := range views {
		v := &views[i]
		if v.legs[0] == uuid.Nil || v.legs[1] == uuid.Nil || !v.g.downloadAskDue(v, now) {
			continue
		}
		v.g.downloadAsk(v.legs[1], now)
	}
	if frozen {
		return false
	}
	for i := range views {
		v := &views[i]
		if v.legs[0] == uuid.Nil || v.legs[1] == uuid.Nil {
			continue
		}
		var users [2]int // of the current and the other leg
		for j := range views {
			if j == i {
				continue
			}
			switch views[j].current() {
			case v.current():
				users[0]++
			case v.other():
				users[1]++
			}
		}
		d := &v.g.direction
		d.mu.Lock()
		if d.class.asks >= downloadAskMax {
			d.mu.Unlock()
			continue
		}
		reason, due := d.downloadClassStep(now, v, users[0], users[1], trial)
		if due {
			d.class.direct, d.class.movedAt, d.class.asks = !d.class.direct, now, 0
		}
		d.mu.Unlock()
		if due {
			v.g.downloadAsk(v.legs[1], now)
			idx, tp := v.g.legByID(v.current())
			v.g.noteLegEvent(MuxEventDownloadMoved, reason, MuxByAdaptive, idx, v.g.legCount(), tp, nil)
			return true
		}
	}
	return false
}

// downloadAskDue reports whether the exit has to be told its class: at first, and again when
// most of the download comes on the other leg.
func (rg *RouteGroup) downloadAskDue(v *downloadView, now time.Time) bool {
	rg.direction.mu.Lock()
	defer rg.direction.mu.Unlock()
	c := &rg.direction.class
	right := v.moved[classIndex(c.direct)]
	wrong := v.moved[classIndex(!c.direct)]
	if c.asks > 0 && v.carrying && right > wrong {
		c.asks = 1
	}
	return c.asks == 0 || c.asks < downloadAskMax && v.carrying && wrong > right && now.Sub(c.askedAt) >= downloadAskWait
}

// downloadAsk sends the class to the exit on the direct leg, where no relay has to know the
// packet. It is the operator's direction pin, so released exits follow it.
func (rg *RouteGroup) downloadAsk(direct uuid.UUID, now time.Time) {
	c := &rg.direction.class
	rg.direction.mu.Lock()
	c.asks++
	c.askedAt = now
	wanted, heard := c.direct, c.asks < downloadAskMax
	rg.direction.mu.Unlock()
	mode := routing.DirectionPinDefault
	if wanted {
		mode = routing.DirectionPinFlipped
	}
	rg.mux.setDownloadClass(wanted, heard)
	var tp *transport.ManagedTransport
	var rule routing.Rule
	rg.mu.Lock()
	if idx := rg.legIndexLocked(direct); idx >= 0 {
		tp, rule = rg.legs[idx].tp, rg.legs[idx].fwd
	}
	rg.mu.Unlock()
	if tp == nil || rule == nil {
		return
	}
	// A full leg blocks the write, and the tick serves other sessions too.
	go func() {
		packet := routing.MakeDirectionPacket(rule.NextRouteID(), mode)
		if err := rg.writePacket(context.Background(), tp, packet, rule.KeyRouteID()); err != nil {
			rg.logger.WithError(err).Debug("The exit could not be told which leg the download should take")
		}
	}()
}

// downloadLegAsked is the leg that the exit was asked to send on, uuid.Nil if it was not
// asked. Caller holds rg.mu.
func (rg *RouteGroup) downloadLegAsked() uuid.UUID {
	if rg.mux == nil || !rg.mux.downloadClassAsked() {
		return uuid.Nil
	}
	return rg.downloadClassLegs()[classIndex(rg.mux.downloadWantsDirect())]
}
