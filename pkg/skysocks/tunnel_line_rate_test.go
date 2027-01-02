// Package skysocks pkg/skysocks/tunnel_line_rate_test.go c4-app-proxy
package skysocks

import (
	"testing"
	"time"

	"github.com/0magnet/yamux"
	"github.com/stretchr/testify/require"
)

const testMB = 1e6

// feedLineRate samples l once a second with the given rates and returns the time after them.
func feedLineRate(l *lineRate, now time.Time, rates ...float64) time.Time {
	for _, r := range rates {
		now = now.Add(time.Second)
		l.sample(now, l.lastRx+uint64(r), 64<<10)
	}
	return now
}

func TestLineRateSample(t *testing.T) {
	var l lineRate
	now := time.Now()
	l.sample(now, 0, 64<<10)
	now = feedLineRate(&l, now, 1*testMB, 4*testMB)
	require.InDelta(t, 4*testMB, l.bps, 1)

	// Open but idle connections and short page loads leave the estimate alone.
	now = feedLineRate(&l, now, 0, 0, 0, 0, 0.1*testMB, 0, 0.1*testMB, 0.1*testMB, 0)
	require.InDelta(t, 4*testMB, l.bps, 1)

	// A long transfer that stays slow lowers it.
	for range 40 {
		now = feedLineRate(&l, now, 0.5*testMB)
	}
	require.Less(t, l.bps, 0.7*testMB)
}

func TestLineRateExpires(t *testing.T) {
	m := new(tunnelMeter)
	now := time.Now()
	m.sampleLineRate(now)
	require.Zero(t, m.lineRateBps(now))
	m.rx.Add(2 * testMB)
	now = now.Add(time.Second)
	m.sampleLineRate(now)
	require.InDelta(t, 2*testMB, m.lineRateBps(now), 1)
	require.Zero(t, m.lineRateBps(now.Add(lineRateFresh+time.Second)))
}

func TestPickLoneIndex(t *testing.T) {
	rtts := []float64{140, 150, 145, 160}
	none := []float64{0, 0, 0, 0}
	// Without a measurement the round trip decides, as before.
	require.Equal(t, 0, pickLoneIndex([]int{0, 0, 0, 0}, rtts, none))
	require.Equal(t, 2, pickLoneIndex([]int{1, 0, 0, 0}, rtts, none))
	require.Equal(t, -1, pickLoneIndex([]int{0, 0}, []float64{0, 0}, []float64{1, 1}))

	// Four downloads at once: none lands on the 1 MB/s tunnel, a fast one gets two.
	rates := []float64{5 * testMB, 4 * testMB, 0.8 * testMB, 5 * testMB}
	counts := []int{0, 0, 0, 0}
	for range 4 {
		counts[pickLoneIndex(counts, rtts, rates)]++
	}
	require.Equal(t, []int{2, 1, 0, 1}, counts)

	// One fast tunnel takes all four rather than give one to a tunnel a fifth as fast.
	rates = []float64{5 * testMB, 1 * testMB, 1 * testMB, 0.8 * testMB}
	counts = []int{0, 0, 0, 0}
	for range 4 {
		counts[pickLoneIndex(counts, []float64{135, 160, 160, 170}, rates)]++
	}
	require.Equal(t, []int{4, 0, 0, 0}, counts)

	// An unmeasured tunnel waits until the measured one is busy, and a parked one never is used.
	require.Equal(t, 0, pickLoneIndex([]int{0, 0}, []float64{150, 140}, []float64{4 * testMB, 0}))
	require.Equal(t, 0, pickLoneIndex([]int{1, 0}, []float64{150, 140}, []float64{4 * testMB, 0}))
	require.Equal(t, 1, pickLoneIndex([]int{3, 0}, []float64{150, 140}, []float64{4 * testMB, 0}))
	require.Equal(t, 0, pickLoneIndex([]int{0, 0}, []float64{150, 480}, []float64{4 * testMB, 0}))
	require.Equal(t, 1, pickLoneIndex([]int{-1, 0}, []float64{100, 300}, []float64{4 * testMB, 0}))
}

func TestChooseSlowSwap(t *testing.T) {
	active := []tunnelCandidate{{rtt: 140, line: 5 * testMB}, {rtt: 141, line: 1 * testMB}, {rtt: 142, line: 2 * testMB}}
	fast := tunnelCandidate{rtt: 200, line: 4 * testMB}
	mid := tunnelCandidate{rtt: 150, line: 2 * testMB}
	untried := tunnelCandidate{rtt: 180}
	near := tunnelCandidate{rtt: 160}
	far := tunnelCandidate{rtt: 480}

	slow, repl := chooseSlowSwap(active, []tunnelCandidate{mid, untried, near, fast}, true)
	require.InDelta(t, 1*testMB, slow.line, 1)
	require.InDelta(t, 4*testMB, repl.line, 1, "a standby known to be fast goes first")

	_, repl = chooseSlowSwap(active, []tunnelCandidate{far, mid, untried, near}, true)
	require.InDelta(t, 160, repl.rtt, 0.1, "then the nearest untried one")
	_, repl = chooseSlowSwap(active, []tunnelCandidate{far, mid}, true)
	require.InDelta(t, 2*testMB, repl.line, 1, "then any that is clearly faster, and a far one is not worth a try")
	_, repl = chooseSlowSwap(active, []tunnelCandidate{{rtt: 100, line: 1.2 * testMB}}, true)
	require.Nil(t, repl)

	_, repl = chooseSlowSwap(active, []tunnelCandidate{near}, false)
	require.Nil(t, repl, "an untried one is timed first")

	active[1].carrying = true
	_, repl = chooseSlowSwap(active, []tunnelCandidate{fast}, true)
	require.Nil(t, repl, "a tunnel in use is left alone, and 2 of 5 MB/s is not clearly slow")
}

// TestChooseSwapKeepsAMeasuredTunnel checks that ping time alone never parks a tunnel whose
// speed is known, and that it does not shield an unmeasured one.
func TestChooseSwapKeepsAMeasuredTunnel(t *testing.T) {
	standby := []tunnelCandidate{{rtt: 100}}
	worst, _, _ := chooseSwap([]tunnelCandidate{{rtt: 200, line: 4 * testMB}}, standby)
	require.Nil(t, worst)
	worst, _, _ = chooseSwap([]tunnelCandidate{{rtt: 400, line: 4 * testMB}, {rtt: 200}}, standby)
	require.NotNil(t, worst)
	require.InDelta(t, 200, worst.rtt, 0.1)
}

// TestChooseSwapIgnoresIdleGoodput checks that a tunnel of known speed is not replaced because
// it was used less than a standby lately. Good tunnels took turns that way.
func TestChooseSwapIgnoresIdleGoodput(t *testing.T) {
	used := func(line, gp float64) tunnelCandidate {
		return tunnelCandidate{rtt: 170, line: line, gp: gp, gpOK: true}
	}
	standby := []tunnelCandidate{used(1*testMB, 0.2*testMB)}
	worst, _, _ := chooseSwap([]tunnelCandidate{used(5*testMB, 0.02*testMB)}, standby)
	require.Nil(t, worst)

	standby = []tunnelCandidate{used(8*testMB, 8*testMB)}
	worst, _, byGoodput := chooseSwap([]tunnelCandidate{used(5*testMB, 0.02*testMB), used(4*testMB, 3*testMB)}, standby)
	require.NotNil(t, worst)
	require.True(t, byGoodput)
	require.InDelta(t, 4*testMB, worst.line, 1, "the slower one goes, not the less used one")
}

// TestPromoteClockFollowsTheActiveTunnel checks standbys that take turns being the best do
// not restart the hold, which kept an unused tunnel active for good.
func TestPromoteClockFollowsTheActiveTunnel(t *testing.T) {
	c := new(Client)
	worst, other := new(yamux.Session), new(yamux.Session)
	now := time.Now()
	_, held := c.notePromoteCandidate(worst, now)
	require.False(t, held)
	_, held = c.notePromoteCandidate(worst, now.Add(setTunnelPromoteHold()))
	require.True(t, held)
	_, held = c.notePromoteCandidate(other, now.Add(setTunnelPromoteHold()))
	require.False(t, held, "another active tunnel starts its own hold")
}

// TestPickLoneIndexCountsTheRoundTrips checks that a far tunnel must be much faster, since a
// download crosses the tunnel three times before its first byte.
func TestPickLoneIndexCountsTheRoundTrips(t *testing.T) {
	rtts := []float64{152, 184}
	require.Equal(t, 0, pickLoneIndex([]int{0, 0}, rtts, []float64{4 * testMB, 5 * testMB}))
	require.Equal(t, 1, pickLoneIndex([]int{0, 0}, rtts, []float64{2 * testMB, 5 * testMB}))
	require.Equal(t, 1, pickLoneIndex([]int{1, 0}, rtts, []float64{4 * testMB, 5 * testMB}), "the next one goes beside it")
}

// TestPickLoneUpload checks a faster upload decides only between tunnels that are equal for a
// download.
func TestPickLoneUpload(t *testing.T) {
	rates, uploads := []float64{4 * testMB, 4 * testMB}, []float64{testMB, 3 * testMB}
	pick := func(counts []int, rtts, rates, uploads []float64) int {
		return pickLoneUpload(0, counts, rtts, rates, uploads)
	}
	require.Equal(t, 1, pick([]int{0, 0}, []float64{145, 150}, rates, uploads))
	require.Equal(t, 0, pick([]int{0, 0}, []float64{145, 160}, rates, uploads), "the first byte is 45 ms later")
	require.Equal(t, 0, pick([]int{0, 1}, []float64{145, 150}, rates, uploads), "busy")
	require.Equal(t, 0, pick([]int{0, -1}, []float64{145, 150}, rates, uploads), "sits out")
	require.Equal(t, 0, pick([]int{0, 0}, []float64{145, 150}, []float64{4 * testMB, 2 * testMB}, uploads))
	require.Equal(t, 0, pick([]int{0, 0}, []float64{145, 150}, rates, []float64{testMB, testMB}))
	require.Equal(t, 0, pick([]int{0, 0}, []float64{145, 150}, rates, []float64{0, testMB}), "nothing to compare with")
	require.Equal(t, -1, pickLoneUpload(-1, nil, nil, nil, nil))
}

// TestSlowSwapOfShare checks a share of parallel downloads is not slow beside the speed of a lone
// one, so no tunnel makes way for one that nobody measured. A tunnel slower than its peers does.
func TestSlowSwapOfShare(t *testing.T) {
	c, meters := parallelSession(t, []float64{134, 143, 150, 160, 170}, make([]float64, 5))
	c.standby = map[*yamux.Session]bool{c.sessions[4]: true}
	meters[4].stamp.Store(time.Now().Add(time.Hour).UnixNano())
	for _, m := range meters {
		m.line = lineRate{}
	}
	now := time.Now().Add(-time.Minute)
	run := func(seconds int, speeds ...float64) {
		for range seconds {
			now = now.Add(time.Second)
			for i, mbps := range speeds {
				meters[i].rx.Add(uint64(mbps * testMB))
			}
			c.sampleLineRates(now)
		}
	}
	slow := func() *tunnelCandidate {
		meters[4].rttWin.push(170, now)
		active, standby := c.tunnelCandidates(now)
		for i := range active {
			active[i].carrying = false
		}
		require.Len(t, active, 4)
		require.Len(t, standby, 1)
		worst, _ := chooseSlowSwap(active, standby, true)
		return worst
	}
	run(1, 0)
	run(4, 7.9)
	run(6, 1.1, 0.9, 1.2, 0.95)
	require.Nil(t, slow(), "each has its share of the line")
	run(20, 3, 3, 3, 0.2)
	require.Same(t, c.sessions[3], slow().s)
	c.uploadHome, meters[3].uploadWhole = c.sessions[3], legUpload{4 * testMB, now}
	require.Nil(t, slow(), "the uploads are good there")
}
