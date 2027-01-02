// Package skysocks pkg/skysocks/tunnel_parallel_pick.go c4-app-proxy
//
// Spreads downloads that run at the same time over tunnels that do not share a path.
package skysocks

import (
	"math"
	"time"

	"github.com/skycoin/skywire/pkg/proxystatus"
	"github.com/skycoin/skywire/pkg/routing"
)

const (
	// parallelPickBytes is the transfer assumed for a stream that starts beside another. Such
	// downloads are large, or the first one would be over.
	parallelPickBytes = 4 * 1024 * 1024
	// parallelPickSustained caps every rate at this part of the best one. Rates are peaks, and a
	// peak of 10 MB/s went with 4.65 MB/s over whole downloads (live medians of 2027-01-01).
	parallelPickSustained = 0.5
	// parallelPickFresh is how long a stream counts as carrying before its bytes are sampled.
	parallelPickFresh = 2 * time.Second
	// tunnelPathCarryBytes is what a leg has to receive between two looks to be the carrying one.
	tunnelPathCarryBytes = 256 * 1024
)

// tunnelPath is the first transport that carries the downloads of a tunnel.
type tunnelPath struct {
	transport string
	received  map[string]uint64
}

// tunnelPathNext reads the path from a snapshot of the tunnel: the leg the exit was asked for,
// else a multihop leg until another one shows that it carries.
func tunnelPathNext(before tunnelPath, t proxystatus.Tunnel) tunnelPath {
	next := tunnelPath{received: make(map[string]uint64, len(t.Legs))}
	most, kept, first := uint64(0), false, ""
	multihop, asked := "", ""
	for _, leg := range t.Legs {
		if !leg.Alive || leg.TransportID == "" {
			continue
		}
		next.received[leg.TransportID] = leg.RecvBytes
		if first == "" {
			first = leg.TransportID
		}
		if leg.Download {
			asked = leg.TransportID
		}
		if multihop == "" && !leg.Direct {
			multihop = leg.TransportID
		}
		kept = kept || leg.TransportID == before.transport
		if was, known := before.received[leg.TransportID]; known && leg.RecvBytes >= was+tunnelPathCarryBytes && leg.RecvBytes-was > most {
			most, next.transport = leg.RecvBytes-was, leg.TransportID
		}
	}
	switch {
	case asked != "":
		next.transport = asked
	case next.transport != "":
	case kept:
		next.transport = before.transport
	case multihop != "":
		next.transport = multihop
	default:
		next.transport = first
	}
	return next
}

// tunnelsByPort is the tunnels of a snapshot that have a local port.
func tunnelsByPort(snap proxystatus.Snapshot) map[routing.Port]proxystatus.Tunnel {
	tunnels := make(map[routing.Port]proxystatus.Tunnel, len(snap.Tunnels))
	for _, t := range snap.Tunnels {
		if t.LocalPort != 0 {
			tunnels[routing.Port(t.LocalPort)] = t
		}
	}
	return tunnels
}

// applyTunnelPaths updates the path of every live tunnel from a snapshot.
func (c *Client) applyTunnelPaths(snap proxystatus.Snapshot) {
	tunnels := tunnelsByPort(snap)
	c.sessionsMu.Lock()
	defer c.sessionsMu.Unlock()
	now := time.Now()
	c.applyUploadRates(tunnels, now)
	for _, m := range c.recvStamp {
		if t, known := tunnels[m.port]; known {
			m.mu.Lock()
			next := tunnelPathNext(m.path, t)
			c.pathRateSwitch(m, next.transport, now)
			if m.path.transport != "" && m.path.transport != next.transport {
				m.pathAt = now
			}
			m.path = next
			m.mu.Unlock()
		}
	}
}

// pathCarrying returns the tunnel's path and whether a download runs on it, given its open
// streams. An idle connection that a browser keeps open is not a download.
func (m *tunnelMeter) pathCarrying(now time.Time, streams int) (string, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	sampled := m.line.run > 0 && now.Sub(m.line.lastAt) <= parallelPickFresh
	return m.path.transport, streams > 0 && (sampled || now.Sub(m.loneAt) <= parallelPickFresh)
}

// loneStarted notes that a stream starts on the tunnel now.
func (m *tunnelMeter) loneStarted(now time.Time) {
	m.mu.Lock()
	m.loneAt = now
	m.mu.Unlock()
}

// pickParallelIndex returns the tunnel expected to finish a large download first beside others, or
// -1 to let pickLoneIndex decide. rates are peaks, sustained is from whole downloads, 0 if unknown.
func pickParallelIndex(counts []int, rtts, rates, sustained []float64, paths []string, carrying []bool) int {
	best, near := 0.0, math.Inf(1)
	streams, parallel := map[string]int{}, false
	for i, n := range counts {
		if n < 0 || rtts[i] <= 0 {
			continue
		}
		best, near = max(best, rates[i]), min(near, rtts[i])
		if carrying[i] {
			parallel = true
			if paths[i] != "" {
				streams[paths[i]] += n
			}
		}
	}
	if !parallel || best <= 0 {
		return -1
	}
	idx, bestMs := -1, math.Inf(1)
	for i, n := range counts {
		if n < 0 || rtts[i] <= 0 {
			continue
		}
		beside := 0
		switch {
		case paths[i] != "":
			beside = streams[paths[i]]
		case carrying[i]:
			beside = n
		}
		rate := rates[i]
		if rate <= 0 {
			rate = lineRateUntriedShare * best * near / rtts[i]
		}
		rate = min(rate, parallelPickSustained*best)
		if sustained[i] > 0 {
			rate = min(rate, sustained[i])
		}
		if ms := lonePickRoundTrips*rtts[i] + parallelPickBytes/rate*1000*float64(beside+1); ms < bestMs {
			idx, bestMs = i, ms
		}
	}
	return idx
}

// pathRateSwitch keeps the line rate of the path that m leaves, and gives m what the next one
// has shown to any tunnel. The caller holds sessionsMu and m.mu.
func (c *Client) pathRateSwitch(m *tunnelMeter, next string, now time.Time) {
	if c.pathRates == nil {
		c.pathRates = map[string]lineRate{}
	}
	for path, rate := range c.pathRates {
		if now.Sub(rate.at) > lineRateFresh {
			delete(c.pathRates, path)
		}
	}
	if was := m.path.transport; was != "" && m.line.at.After(c.pathRates[was].at) {
		c.pathRates[was] = m.line
	}
	if rate, known := c.pathRates[next]; known && next != m.path.transport {
		m.line.bps, m.line.at, m.line.steadyAt, m.line.run = rate.bps, rate.at, rate.steadyAt, 0
	}
}
