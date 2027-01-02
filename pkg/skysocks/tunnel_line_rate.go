// Package skysocks pkg/skysocks/tunnel_line_rate.go c4-app-proxy
//
// The line rate is the download speed a tunnel reaches with any traffic, HTTPS included.
package skysocks

import (
	"math"
	"time"
)

const (
	lineRateInterval = time.Second
	// lineRateAlpha lowers the estimate once a transfer has run lineRateRun samples. A page
	// load is shorter than that and says nothing about how fast the tunnel could be.
	lineRateAlpha = 0.1
	lineRateRun   = 3
	// lineRateFresh is how long an idle tunnel keeps its estimate.
	lineRateFresh = 30 * time.Minute
	// lineRateSlowRatio is how far below the best active tunnel a slow one is. Parallel
	// downloads share one access line, so a tunnel can look half as fast and be equal.
	lineRateSlowRatio = 3.0
	// lineRateFarRatio is how much longer than the best active round trip a standby's may be
	// for it to be tried unmeasured. TCP over a lossy path slows down with the round trip.
	lineRateFarRatio = 2.0
	// lineRateUntriedShare is the part of the best rate that an unmeasured tunnel is credited, so
	// that a user's download is not the test of it.
	lineRateUntriedShare = 1.0 / 4
	// lonePickBytes is the transfer a lone stream is assumed to be when it is placed.
	lonePickBytes = 512 << 10
	// lonePickRoundTrips is what an HTTPS download waits for: the target, TLS and the request.
	lonePickRoundTrips = 3
	// loneUploadLaterMs is how much later the first byte may be for a faster upload.
	loneUploadLaterMs = 30
	// loneUploadGain is a clear difference between two measured speeds.
	loneUploadGain = 1.25
	// loneUploadMinBps is the least speed that is an upload and not the requests of a download.
	loneUploadMinBps = 256 * 1024
)

// lineRate is one tunnel's estimate. tunnelMeter.mu guards it.
type lineRate struct {
	bps    float64
	at     time.Time // last sample that carried
	lastAt time.Time
	lastRx uint64
	run    int // samples in a row that carried
	// steadyAt is when a transfer last ran long enough to show the tunnel's speed.
	steadyAt time.Time
	// now is the last sample, 0 if it did not carry. peer is what the fastest tunnel beside it got, and
	// 0 after loneRun samples alone.
	now, peer float64
	loneRun   int
}

// sample folds in the bytes received since the last call.
func (l *lineRate) sample(now time.Time, rx uint64, idleBps float64) {
	dt := now.Sub(l.lastAt).Seconds()
	first := l.lastAt.IsZero()
	moved := rx - l.lastRx
	l.lastAt, l.lastRx = now, rx
	l.now = 0
	if first || dt <= 0 {
		return
	}
	bps := float64(moved) / dt
	if bps < idleBps {
		l.run = 0
		return
	}
	l.run++
	l.at, l.now = now, bps
	if l.run >= lineRateRun {
		l.steadyAt = now
	}
	switch {
	case bps > l.bps:
		l.bps = bps
	case l.run >= lineRateRun:
		l.bps += lineRateAlpha * (bps - l.bps)
	}
}

// sampleBeside notes what the fastest tunnel beside this one got, 0 if none carried. Tunnels that
// carry together share the access line, so a share tells nothing against the speed of a lone one.
func (l *lineRate) sampleBeside(peer float64) {
	if peer > 0 {
		l.peer, l.loneRun = max(peer, l.peer*(1-lineRateAlpha)), 0
		return
	}
	if l.loneRun++; l.loneRun >= lineRateRun {
		l.peer = 0
	}
}

// sampleLineRate is called for every tunnel once per lineRateInterval, and returns the sample.
func (m *tunnelMeter) sampleLineRate(now time.Time) float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.line.sample(now, m.rx.Load(), float64(setTunnelPromoteIdleBps()))
	return m.line.now
}

// lineRateBps is the estimate in bytes/s, 0 when the tunnel has carried nothing lately.
func (m *tunnelMeter) lineRateBps(now time.Time) float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.line.at.IsZero() || now.Sub(m.line.at) > lineRateFresh {
		return 0
	}
	return m.line.bps
}

// lineRateSteady reports whether a long transfer showed the line rate after the last probe.
func (m *tunnelMeter) lineRateSteady(now time.Time) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.line.steadyAt.After(m.speed.at) && now.Sub(m.line.steadyAt) <= lineRateFresh
}

// sampleLineRates samples every live tunnel, and then compares those that carry.
func (c *Client) sampleLineRates(now time.Time) {
	c.sessionsMu.Lock()
	defer c.sessionsMu.Unlock()
	var carrying []*tunnelMeter
	for _, s := range c.sessions {
		if m := c.recvStamp[s]; m != nil && !s.IsClosed() {
			if m.sampleLineRate(now) > 0 {
				carrying = append(carrying, m)
			}
		}
	}
	lineRatesCompare(carrying)
}

// lineRatesCompare tells each of the tunnels that carry what the fastest other one gets.
func lineRatesCompare(carrying []*tunnelMeter) {
	rates := make([]float64, len(carrying))
	for i, m := range carrying {
		rates[i] = m.lineRateNow()
	}
	for i, m := range carrying {
		peer := 0.0
		for j, bps := range rates {
			if j != i {
				peer = max(peer, bps)
			}
		}
		m.mu.Lock()
		m.line.sampleBeside(peer)
		m.mu.Unlock()
	}
}

func (m *tunnelMeter) lineRateNow() float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.line.now
}

// lineRatePeer is what the fastest tunnel beside this one got, 0 if this one ran alone.
func (m *tunnelMeter) lineRatePeer() float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.line.peer
}

// pickLoneIndex returns the tunnel expected to finish a lone transfer first, or -1 without
// any ping. An unmeasured one is credited a share of the best rate, less if it is farther away.
func pickLoneIndex(counts []int, rtts, rates []float64) int {
	best, near := 0.0, math.Inf(1)
	for i, n := range counts {
		if n >= 0 && rtts[i] > 0 {
			best, near = max(best, rates[i]), min(near, rtts[i])
		}
	}
	idx, bestMs, bestN := -1, math.Inf(1), 0
	for i, n := range counts {
		if n < 0 || rtts[i] <= 0 {
			continue
		}
		// The streams of a tunnel share its speed, but not its round trips.
		ms := rtts[i] * float64(n+1)
		if best > 0 {
			rate := rates[i]
			if rate <= 0 {
				rate = lineRateUntriedShare * best * near / rtts[i]
			}
			ms = lonePickRoundTrips*rtts[i] + lonePickBytes/rate*1000*float64(n+1)
		}
		if ms < bestMs || (ms == bestMs && n < bestN) {
			idx, bestMs, bestN = i, ms, n
		}
	}
	return idx
}

// chooseSlowSwap replaces an idle active tunnel that is clearly slower than the best one, by a
// standby known to be fast, else the nearest untried one if tryUntried, else any faster one.
func chooseSlowSwap(active, standby []tunnelCandidate, tryUntried bool) (slow, repl *tunnelCandidate) {
	top, near := 0.0, math.Inf(1)
	for i := range active {
		top = max(top, active[i].line)
		if active[i].rtt > 0 {
			near = min(near, active[i].rtt)
		}
		if active[i].carrying || active[i].line <= 0 {
			continue
		}
		if slow == nil || active[i].line < slow.line {
			slow = &active[i]
		}
	}
	if slow == nil {
		return nil, nil
	}
	var known, untried *tunnelCandidate
	for i := range standby {
		sb := &standby[i]
		switch {
		case sb.carrying || sb.rtt <= 0:
		case sb.line > 0:
			if known == nil || sb.line > known.line {
				known = sb
			}
		case tryUntried && sb.rtt <= lineRateFarRatio*near && (untried == nil || sb.rtt < untried.rtt):
			untried = sb
		}
	}
	margin := setTunnelPromoteGoodputMargin()
	if slow.line*lineRateSlowRatio > top {
		// Not very slow, so only a measured speed counts.
		if known != nil && slow.speedKnown() && known.speedKnown() && known.line >= margin*slow.line {
			return slow, known
		}
		return nil, nil
	}
	switch {
	case known != nil && known.line*2 >= top:
		return slow, known
	case untried != nil && slow.slowShown(top):
		return slow, untried
	case known != nil && known.line >= margin*slow.line:
		return slow, known
	}
	return nil, nil
}

// slowShown reports whether the tunnel is slow enough to try one that nobody measured. A share of
// parallel downloads only counts against the shares beside it, and the uploads keep their tunnel.
func (t tunnelCandidate) slowShown(top float64) bool {
	if t.peer > 0 {
		top = min(top, t.peer)
	}
	return !t.uploadHome && t.line*lineRateSlowRatio <= top
}

// pickLoneUpload replaces the tunnel idx by one that is as good for a download and showed a
// clearly faster upload, because a stream that turns out to be an upload cannot move.
func pickLoneUpload(idx int, counts []int, rtts, rates, uploads []float64) int {
	if idx < 0 || uploads[idx] < loneUploadMinBps {
		return idx
	}
	best := idx
	for i, n := range counts {
		if n < 0 || n > counts[idx] || rtts[i] <= 0 || lonePickRoundTrips*(rtts[i]-rtts[idx]) > loneUploadLaterMs ||
			rates[i]*loneUploadGain < rates[idx] || uploads[i] < loneUploadGain*uploads[idx] {
			continue
		}
		if uploads[i] > uploads[best] {
			best = i
		}
	}
	return best
}
