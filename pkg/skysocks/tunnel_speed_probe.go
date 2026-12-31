// Package skysocks pkg/skysocks/tunnel_speed_probe.go c4-app-proxy
//
// The client times its tunnels with speed probes while nothing else moves.
package skysocks

import (
	"encoding/binary"
	"io"
	"net"
	"slices"
	"sync/atomic"
	"time"

	"github.com/0magnet/yamux"

	"github.com/skycoin/skywire/pkg/proxystatus"
)

const (
	tunnelSpeedProbeTimeout = 8 * time.Second
	// tunnelSpeedProbeBudget is how many probes one lineRateFresh period may cost.
	tunnelSpeedProbeBudget = 12
	// tunnelSpeedProbeSpares is how many fast standbys to know of, ready for a swap.
	tunnelSpeedProbeSpares = 2
	// tunnelSpeedProbeUsed is how recently the proxy must have carried traffic for a new period.
	tunnelSpeedProbeUsed = 10 * time.Minute
	// An exit without speed probes may be updated, and a busy one is free again soon.
	tunnelSpeedProbeUnsupportedWait = time.Hour
	tunnelSpeedProbeRefusedWait     = time.Minute
)

// tunnelSpeed is the result of a tunnel's last probe. tunnelMeter.mu guards it.
type tunnelSpeed struct {
	bps float64
	at  time.Time
}

// tunnelSpeedProbes is the client's probe state. The keepalive loop owns the plain fields.
type tunnelSpeedProbes struct {
	allowed atomic.Bool // set by a status snapshot of a network that is not metered
	running atomic.Bool
	waitTo  atomic.Int64 // unix nanoseconds, no probe before

	period time.Time // start of the budget period
	spent  int
	usedAt time.Time
}

// speedKnown reports whether the tunnel's speed was measured lately. A long transfer at half
// the probe's speed is a doubt, as either the tunnel or the server became slow.
func (t tunnelCandidate) speedKnown() bool {
	if t.steady {
		return t.probe <= 0 || t.measured*2 >= t.probe
	}
	return t.probe > 0
}

// tunnelCredits is the download speed to expect of each tunnel, 0 if unknown. A short transfer
// or probe never reaches a tunnel's full speed, so probes are scaled by what transfers reached.
func tunnelCredits(lines []float64, steady []bool, probes []float64) []float64 {
	top := 0.0
	var ratios []float64
	for i, line := range lines {
		top = max(top, line, probes[i])
		if line > 0 && probes[i] > 0 {
			ratios = append(ratios, line/probes[i])
		}
	}
	scale := 1.0
	if len(ratios) > 0 {
		slices.Sort(ratios)
		scale = max(scale, ratios[len(ratios)/2])
	}
	out := make([]float64, len(lines))
	for i, line := range lines {
		out[i] = line
		if !steady[i] && probes[i] > 0 {
			out[i] = min(top, max(line, probes[i]*scale))
		}
	}
	return out
}

// creditCandidates replaces each candidate's line rate with its credit.
func creditCandidates(groups ...[]tunnelCandidate) {
	var lines, probes []float64
	var steady []bool
	for _, g := range groups {
		for _, t := range g {
			lines, probes, steady = append(lines, t.line), append(probes, t.probe), append(steady, t.steady)
		}
	}
	credits := tunnelCredits(lines, steady, probes)
	for _, g := range groups {
		for i := range g {
			g[i].line = credits[i]
		}
		credits = credits[len(g):]
	}
}

// chooseSpeedProbe returns the next tunnel to time, or nil when enough is known. Active ones
// come first, then the nearest standbys until there are spares near the best speed.
func chooseSpeedProbe(active, standby []tunnelCandidate) *tunnelCandidate {
	top, near := 0.0, 0.0
	for i := range active {
		a := &active[i]
		if a.rtt > 0 && !a.speedKnown() {
			return a
		}
		top = max(top, a.line)
		if a.rtt > 0 && (near == 0 || a.rtt < near) {
			near = a.rtt
		}
	}
	need := tunnelSpeedProbeSpares
	for _, a := range active {
		if a.line*lineRateSlowRatio <= top {
			need++
		}
	}
	var next *tunnelCandidate
	for i := range standby {
		s := &standby[i]
		switch {
		case s.speedKnown():
			if s.line*4 >= top*3 {
				need--
			}
		case s.rtt > 0 && s.rtt <= lineRateFarRatio*near && (next == nil || s.rtt < next.rtt):
			next = s
		}
	}
	if need <= 0 {
		return nil
	}
	return next
}

// maybeSpeedProbe starts at most one probe, and none while a tunnel carries traffic.
func (c *Client) maybeSpeedProbe(now time.Time, active, standby []tunnelCandidate) {
	p := &c.speedProbes
	for _, t := range slices.Concat(active, standby) {
		if movedOver(t.moved, setTunnelPromoteQuietBytes()) {
			p.usedAt = now
			return
		}
	}
	size := setTunnelSpeedProbeBytes()
	if size <= 0 || !p.allowed.Load() || p.running.Load() || now.UnixNano() < p.waitTo.Load() {
		return
	}
	if _, source := c.tunnelTarget(); source != shapeSourceMuxShape {
		return // only a policy or an operator that asks for several tunnels pays for probes
	}
	if p.period.IsZero() || (now.Sub(p.period) > lineRateFresh && now.Sub(p.usedAt) < tunnelSpeedProbeUsed) {
		p.period, p.spent = now, 0
	}
	if p.spent >= tunnelSpeedProbeBudget {
		return
	}
	next := chooseSpeedProbe(active, standby)
	if next == nil {
		return
	}
	c.sessionsMu.Lock()
	m := c.recvStamp[next.s]
	c.sessionsMu.Unlock()
	if m == nil {
		return
	}
	p.spent++
	p.running.Store(true)
	go func() {
		c.speedProbeRun(next.s, m, min(size, speedProbeBytesMax))
		p.running.Store(false)
		select {
		case c.speedProbeDoneC <- struct{}{}:
		default:
		}
	}()
}

// speedProbeRun times one tunnel. A tunnel that delivers little before the timeout gets the
// low speed that it showed.
func (c *Client) speedProbeRun(s *yamux.Session, m *tunnelMeter, size int64) {
	m.speedProbing.Store(true)
	defer m.speedProbing.Store(false)
	stream, err := s.Open()
	if err != nil {
		return
	}
	defer stream.Close() //nolint:errcheck,gosec // the probe is over
	n, took, status, err := speedProbeRead(stream, size)
	m.probed.Add(uint64(n)) //nolint:gosec // a byte count
	now := time.Now()
	switch {
	case s.IsClosed():
		return
	case status == speedProbeSilent && err != nil && !isTimeout(err):
		c.speedProbes.waitTo.Store(now.Add(tunnelSpeedProbeUnsupportedWait).UnixNano())
		return
	case status == speedProbeRefused:
		c.speedProbes.waitTo.Store(now.Add(tunnelSpeedProbeRefusedWait).UnixNano())
		return
	}
	bps := max(1, float64(n)/max(took, time.Millisecond).Seconds())
	m.mu.Lock()
	m.speed = tunnelSpeed{bps: bps, at: now}
	m.mu.Unlock()
	if c.appCl != nil {
		c.appCl.Log().Debugf("Speed probe of the tunnel on port %d: %s", m.port, bpsText(bps, true))
	}
}

// speedProbeSilent stands for an exit that closed the stream or stayed silent.
const speedProbeSilent = 0xff

// speedProbeRead asks for size bytes and times them from the exit's status byte on.
func speedProbeRead(stream net.Conn, size int64) (n int64, took time.Duration, status byte, err error) {
	if err := stream.SetDeadline(time.Now().Add(tunnelSpeedProbeTimeout)); err != nil {
		return 0, 0, speedProbeSilent, err
	}
	request := append(speedProbeMagic[:len(speedProbeMagic):len(speedProbeMagic)], speedProbeVersion)
	if _, err := stream.Write(binary.BigEndian.AppendUint32(request, uint32(size))); err != nil { //nolint:gosec // at most speedProbeBytesMax
		return 0, 0, speedProbeSilent, err
	}
	var answer [1]byte
	started := time.Now()
	if _, err := io.ReadFull(stream, answer[:]); err != nil {
		return 0, time.Since(started), speedProbeSilent, err
	}
	started = time.Now()
	n, err = io.Copy(io.Discard, stream)
	return n, time.Since(started), answer[0], err
}

// probeBps is the last probe's speed in bytes/s, 0 when there is none or it is old.
func (m *tunnelMeter) probeBps(now time.Time) float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.speed.at.IsZero() || now.Sub(m.speed.at) > lineRateFresh {
		return 0
	}
	return m.speed.bps
}

// noteMetered allows speed probes unless the network is metered.
func (c *Client) noteMetered(snap proxystatus.Snapshot) { c.speedProbes.allowed.Store(!snap.Metered) }

// speedProbesSupported reports whether an unmeasured tunnel will be timed before long.
func (c *Client) speedProbesSupported(now time.Time) bool {
	p := &c.speedProbes
	if setTunnelSpeedProbeBytes() <= 0 || !p.allowed.Load() {
		return false
	}
	return now.Add(tunnelSpeedProbeRefusedWait).UnixNano() >= p.waitTo.Load()
}
