// Package skysocks pkg/skysocks/tunnel_parallel_pick_test.go c4-app-proxy
package skysocks

import (
	"slices"
	"testing"
	"time"

	"github.com/0magnet/yamux"
	"github.com/stretchr/testify/require"

	"github.com/skycoin/skywire/pkg/proxystatus"
	"github.com/skycoin/skywire/pkg/routing"
)

// parallelPlaced places downloads that start together and returns how many each tunnel got.
func parallelPlaced(downloads int, rtts, rates []float64, paths []string) []int {
	counts, carrying := make([]int, len(rtts)), make([]bool, len(rtts))
	for range downloads {
		idx := pickParallelIndex(counts, rtts, rates, make([]float64, len(rtts)), paths, carrying)
		if idx < 0 {
			idx = pickLoneIndex(counts, rtts, rates)
		}
		counts[idx]++
		carrying[idx] = true
	}
	return counts
}

// TestPickParallelIndex uses the round trips and rates of the live session of 2027-01-01,
// where one tunnel got two to three of four downloads and two tunnels got none.
func TestPickParallelIndex(t *testing.T) {
	rtts := []float64{135, 150, 165, 190}
	rates := []float64{10 * testMB, 8 * testMB, 5 * testMB, 0}
	own := []string{"a", "b", "c", "d"}
	require.Equal(t, []int{1, 0, 0, 0}, parallelPlaced(1, rtts, rates, own), "the nearest one goes first")
	require.Equal(t, []int{1, 1, 0, 0}, parallelPlaced(2, rtts, rates, own))
	require.Equal(t, []int{1, 1, 1, 0}, parallelPlaced(3, rtts, rates, own))
	require.Equal(t, []int{2, 1, 1, 0}, parallelPlaced(4, rtts, rates, own), "one that nobody timed waits")
	require.Equal(t, []int{1, 1, 1, 1}, parallelPlaced(4, rtts, []float64{10 * testMB, 8 * testMB, 5 * testMB, 5 * testMB}, own))
	require.Equal(t, []int{2, 1, 1, 0}, parallelPlaced(4, rtts, rates, make([]string, 4)), "a tunnel of unknown path is its own")
}

// TestPickParallelIndexSharedPath checks tunnels whose downloads ride one transport count as
// one busy path.
func TestPickParallelIndexSharedPath(t *testing.T) {
	rtts := []float64{135, 136, 165, 190}
	rates := []float64{8 * testMB, 8 * testMB, 5 * testMB, 5 * testMB}
	require.Equal(t, []int{1, 1, 0, 0}, parallelPlaced(2, rtts, rates, []string{"a", "b", "c", "d"}))
	require.Equal(t, []int{1, 0, 1, 0}, parallelPlaced(2, rtts, rates, []string{"direct", "direct", "c", "d"}))
}

// parallelSession is a client with four tunnels that reached rates, and no stream open.
func parallelSession(t *testing.T, rtts, rates []float64) (*Client, []*tunnelMeter) {
	t.Helper()
	c := &Client{recvStamp: map[*yamux.Session]*tunnelMeter{}, closeC: make(chan struct{})}
	meters := make([]*tunnelMeter, len(rtts))
	for i := range rtts {
		s, closeSession := newTestSession(t)
		t.Cleanup(closeSession)
		meters[i] = &tunnelMeter{rttMs: rtts[i], line: lineRate{bps: rates[i], at: time.Now(), steadyAt: time.Now()}}
		c.sessions, c.recvStamp[s] = append(c.sessions, s), meters[i]
	}
	return c, meters
}

// parallelFluidBps is what downloads of one size get in total until the last one ends, when
// those of a tunnel share its speed and all share the line.
func parallelFluidBps(counts []int, tunnelBps, lineBps float64) float64 {
	const size = 20.0 * testMB
	left, seconds, total := slices.Clone(counts), 0.0, 0.0
	amount := make([]float64, len(counts))
	for i, n := range counts {
		amount[i] = float64(n) * size
		total += amount[i]
	}
	for slices.Max(left) > 0 {
		busy := 0.0
		for _, n := range left {
			if n > 0 {
				busy++
			}
		}
		bps, next := min(tunnelBps, lineBps/busy), 0.0
		for i, n := range left {
			if n > 0 && (next == 0 || amount[i]/bps < next) {
				next = amount[i] / bps
			}
		}
		seconds += next
		for i, n := range left {
			if amount[i] -= next * bps; n > 0 && amount[i] < 1 {
				left[i] = 0
			}
		}
	}
	return total / seconds
}

// TestParallelDownloadsSpread checks four downloads over four tunnels of 5 MB/s and a line of
// 12 MB/s. The speed is from a model of the shares, the placement from the client itself.
func TestParallelDownloadsSpread(t *testing.T) {
	c, _ := parallelSession(t, []float64{135, 150, 165, 190}, []float64{10 * testMB, 8 * testMB, 5 * testMB, 5 * testMB})
	counts := make([]int, 4)
	for range 4 {
		s := c.pickSession()
		counts[slices.Index(c.sessions, s)]++
		_, err := s.Open()
		require.NoError(t, err)
	}
	require.LessOrEqual(t, slices.Max(counts), 2, "%v", counts)
	bps := parallelFluidBps(counts, 5*testMB, 12*testMB)
	t.Logf("%v, %.1f MB/s", counts, bps/testMB)
	require.Greater(t, bps, 9.0*testMB)
}

// TestLoneRequestBesideIdleStreams checks a connection that a browser keeps open does not
// send the next request to a farther tunnel, and a running download does.
func TestLoneRequestBesideIdleStreams(t *testing.T) {
	c, meters := parallelSession(t, []float64{135, 190}, []float64{6 * testMB, 6 * testMB})
	near := c.sessions[0]
	require.Same(t, near, c.pickSession())
	_, err := near.Open()
	require.NoError(t, err)
	meters[0].loneStarted(time.Now().Add(-time.Minute))
	require.Same(t, near, c.pickSession(), "the open stream is idle")
	meters[0].loneStarted(time.Now().Add(-time.Minute))
	meters[0].line.run, meters[0].line.lastAt = 5, time.Now()
	require.Same(t, c.sessions[1], c.pickSession(), "a download runs there")
}

// TestTunnelPathNext checks the path is the multihop leg until another leg carries.
func TestTunnelPathNext(t *testing.T) {
	legs := func(direct, multihop uint64) proxystatus.Tunnel {
		return proxystatus.Tunnel{Legs: []proxystatus.Leg{
			{TransportID: "direct", Direct: true, Alive: true, RecvBytes: direct},
			{TransportID: "multihop", Alive: true, RecvBytes: multihop}}}
	}
	p := tunnelPathNext(tunnelPath{}, legs(0, 0))
	require.Equal(t, "multihop", p.transport)
	p = tunnelPathNext(p, legs(8<<20, 1<<20))
	require.Equal(t, "direct", p.transport)
	p = tunnelPathNext(p, legs(8<<20, 1<<20))
	require.Equal(t, "direct", p.transport, "nothing moved since")
	p = tunnelPathNext(p, proxystatus.Tunnel{Legs: legs(0, 1<<20).Legs[1:]})
	require.Equal(t, "multihop", p.transport, "the leg is gone")
}

// TestPickParallelSlowPath uses the round trips and rates of the live session of 2027-01-01
// after the uploads, in which one tunnel had moved to a path of 1.5 MB/s.
func TestPickParallelSlowPath(t *testing.T) {
	rtts, own := []float64{134, 143, 200, 200}, []string{"a", "b", "c", "d"}
	for _, best := range []float64{6, 8, 10} {
		placed := parallelPlaced(4, rtts, []float64{best * testMB, 1.5 * testMB, 5 * testMB, 5 * testMB}, own)
		require.Zero(t, placed[1], "best %v, %v", best, placed)
		require.Equal(t, []int{2, 0}, parallelPlaced(2, rtts[:2], []float64{best * testMB, 1.5 * testMB}, own[:2]))
	}
}

// TestTunnelPathRate checks a tunnel gets the rate that its next path has shown, and its old
// one when it returns.
func TestTunnelPathRate(t *testing.T) {
	c, meters := parallelSession(t, []float64{134, 143}, []float64{6 * testMB, 5 * testMB})
	legs := func(port uint16, asked string) proxystatus.Tunnel {
		return proxystatus.Tunnel{LocalPort: port, Legs: []proxystatus.Leg{
			{TransportID: "multihop", Alive: true, Download: asked == "multihop"},
			{TransportID: "fast", Direct: true, Alive: true, Download: asked == "fast"}}}
	}
	meters[0].port, meters[1].port = 1, 2
	apply := func(second string) float64 {
		c.applyTunnelPaths(proxystatus.Snapshot{Tunnels: []proxystatus.Tunnel{legs(1, "fast"), legs(2, second)}})
		return meters[1].lineRateBps(time.Now())
	}
	require.InDelta(t, 5*testMB, apply("multihop"), 1)
	require.InDelta(t, 5*testMB, apply("multihop"), 1)
	require.InDelta(t, 6*testMB, apply("fast"), 1)
	require.Equal(t, "fast", meters[1].path.transport)
	require.InDelta(t, 5*testMB, apply("multihop"), 1)
}

// TestParallelDownloadsAvoidSlowPath uses a tunnel of the live session of 2027-01-01 that once
// had a second at 6 MB/s and gave 0.9 MB/s in whole downloads. Its download ended last.
func TestParallelDownloadsAvoidSlowPath(t *testing.T) {
	c, meters := parallelSession(t, []float64{135, 150, 165, 155}, []float64{10 * testMB, 8 * testMB, 7 * testMB, 6 * testMB})
	snap := proxystatus.Snapshot{}
	for i, m := range meters {
		m.port = routing.Port(i + 1) //nolint:gosec // small
		snap.Tunnels = append(snap.Tunnels, proxystatus.Tunnel{LocalPort: uint16(m.port), Legs: []proxystatus.Leg{{
			TransportID: string(rune('a' + i)), Alive: true, Download: true,
			DownloadBps: []float64{5 * testMB, 5 * testMB, 5 * testMB, 0.9 * testMB}[i], DownloadAgeMS: 60_000}}})
	}
	c.applyTunnelPaths(snap)
	counts := make([]int, 4)
	for range 4 {
		s := c.pickSession()
		counts[slices.Index(c.sessions, s)]++
		_, err := s.Open()
		require.NoError(t, err)
	}
	require.Equal(t, []int{2, 1, 1, 0}, counts)
}
