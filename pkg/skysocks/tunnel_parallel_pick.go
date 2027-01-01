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

// tunnelPathNext reads the path from a snapshot of the tunnel. The exit sends on a multihop
// leg when there is one, so that is the path until a leg shows otherwise.
func tunnelPathNext(before tunnelPath, t proxystatus.Tunnel) tunnelPath {
	next := tunnelPath{received: make(map[string]uint64, len(t.Legs))}
	most, kept, first := uint64(0), false, ""
	multihop := ""
	for _, leg := range t.Legs {
		if !leg.Alive || leg.TransportID == "" {
			continue
		}
		next.received[leg.TransportID] = leg.RecvBytes
		if first == "" {
			first = leg.TransportID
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

// applyTunnelPaths updates the path of every live tunnel from a snapshot.
func (c *Client) applyTunnelPaths(snap proxystatus.Snapshot) {
	tunnels := make(map[routing.Port]proxystatus.Tunnel, len(snap.Tunnels))
	for _, t := range snap.Tunnels {
		if t.LocalPort != 0 {
			tunnels[routing.Port(t.LocalPort)] = t
		}
	}
	c.sessionsMu.Lock()
	defer c.sessionsMu.Unlock()
	for _, m := range c.recvStamp {
		if t, known := tunnels[m.port]; known {
			m.mu.Lock()
			m.path = tunnelPathNext(m.path, t)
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

// pickParallelIndex returns the tunnel expected to finish a large download first beside the
// ones that run. It is -1 when none runs or no rate is known, and pickLoneIndex decides.
func pickParallelIndex(counts []int, rtts, rates []float64, paths []string, carrying []bool) int {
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
		if ms := lonePickRoundTrips*rtts[i] + parallelPickBytes/rate*1000*float64(beside+1); ms < bestMs {
			idx, bestMs = i, ms
		}
	}
	return idx
}
