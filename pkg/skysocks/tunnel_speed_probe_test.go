// Package skysocks pkg/skysocks/tunnel_speed_probe_test.go c4-app-proxy
package skysocks

import (
	"net"
	"testing"
	"time"

	"github.com/0magnet/yamux"
	"github.com/stretchr/testify/require"

	"github.com/skycoin/skywire/pkg/proxystatus"
)

func TestTunnelCredits(t *testing.T) {
	// The first tunnel reached 5 MB/s with a transfer and 2 in its probe, so probes count 2.5 fold.
	require.InDeltaSlice(t, []float64{5 * testMB, 2.5 * testMB, 0.5 * testMB, 0},
		tunnelCredits([]float64{5 * testMB, 0, 0, 0}, make([]bool, 4), []float64{2 * testMB, 1 * testMB, 0.2 * testMB, 0}), 1)
	// The usual ratio counts, not the best one.
	require.InDelta(t, 2*testMB, tunnelCredits([]float64{5 * testMB, 4 * testMB, 4 * testMB, 0}, make([]bool, 4),
		[]float64{1 * testMB, 2 * testMB, 2 * testMB, 1 * testMB})[3], 1)
	// A page load at 0.1 MB/s says nothing against a fast probe, a long transfer does.
	require.InDeltaSlice(t, []float64{3 * testMB, 0.1 * testMB},
		tunnelCredits([]float64{0.1 * testMB, 0.1 * testMB}, []bool{false, true}, []float64{3 * testMB, 3 * testMB}), 1)
	// One slow probe must not credit the others with more than any tunnel ever showed.
	require.InDeltaSlice(t, []float64{5 * testMB, 5 * testMB},
		tunnelCredits([]float64{5 * testMB, 0}, make([]bool, 2), []float64{0.5 * testMB, 4 * testMB}), 1)
}

// A measured spare replaces an active tunnel that is only half as fast, a guess does not.
func TestChooseSlowSwapMeasuredSpare(t *testing.T) {
	measured := func(speed float64) tunnelCandidate {
		return tunnelCandidate{rtt: 150, line: speed, probe: speed}
	}
	active := []tunnelCandidate{measured(4 * testMB), measured(2 * testMB)}
	slow, spare := chooseSlowSwap(active, []tunnelCandidate{measured(2.5 * testMB), measured(3.8 * testMB)}, false)
	require.InDelta(t, 2*testMB, slow.line, 1)
	require.InDelta(t, 3.8*testMB, spare.line, 1)
	_, spare = chooseSlowSwap(active, []tunnelCandidate{measured(2.5 * testMB)}, false)
	require.Nil(t, spare, "too little to gain")
	_, spare = chooseSlowSwap(active, []tunnelCandidate{{rtt: 150, line: 3.8 * testMB}}, false)
	require.Nil(t, spare, "a page load is no measurement")
}

func TestChooseSpeedProbe(t *testing.T) {
	fast := func(rtt float64) tunnelCandidate {
		return tunnelCandidate{rtt: rtt, line: 4 * testMB, probe: 4 * testMB}
	}
	slow := tunnelCandidate{rtt: 150, line: 0.3 * testMB, probe: 0.3 * testMB}
	near, far := tunnelCandidate{rtt: 160}, tunnelCandidate{rtt: 900}

	next := chooseSpeedProbe([]tunnelCandidate{fast(130), {rtt: 400}}, []tunnelCandidate{near})
	require.InDelta(t, 400, next.rtt, 0.1, "an active tunnel goes first, a far one too")
	next = chooseSpeedProbe([]tunnelCandidate{fast(130), fast(140)}, []tunnelCandidate{far, {rtt: 170}, near})
	require.InDelta(t, 160, next.rtt, 0.1, "then the nearest standby")
	require.Nil(t, chooseSpeedProbe([]tunnelCandidate{fast(130)}, []tunnelCandidate{far}))

	spares := []tunnelCandidate{fast(150), fast(155), near}
	require.Nil(t, chooseSpeedProbe([]tunnelCandidate{fast(130), fast(140)}, spares), "two fast spares are enough")
	require.NotNil(t, chooseSpeedProbe([]tunnelCandidate{fast(130), slow}, spares), "a slow active tunnel needs one more")

	doubt := fast(130)
	doubt.steady, doubt.measured = true, 0.5*testMB
	require.NotNil(t, chooseSpeedProbe([]tunnelCandidate{doubt}, nil), "a slow transfer is checked with a new probe")
}

func TestSpeedProbeRunMeasures(t *testing.T) {
	c, m := new(Client), new(tunnelMeter)
	c.speedProbeRun(speedProbeSession(t), m, 1<<20)
	require.Greater(t, m.probeBps(time.Now()), 1*testMB)
	require.EqualValues(t, 1<<20, m.probed.Load())
	require.False(t, m.speedProbing.Load())
	require.Zero(t, c.speedProbes.waitTo.Load())
	require.Zero(t, m.probeBps(time.Now().Add(lineRateFresh+time.Second)))
}

// An older exit closes the stream, which must not count as a slow tunnel.
func TestSpeedProbeRunOldExit(t *testing.T) {
	near, remote := net.Pipe()
	server, err := yamux.Server(remote, yamux.DefaultConfig())
	require.NoError(t, err)
	defer server.Close() //nolint:errcheck
	go func() {
		stream, err := server.Accept()
		if err == nil {
			_, _ = stream.Read(make([]byte, 1)) //nolint:errcheck
			_ = stream.Close()                  //nolint:errcheck
		}
	}()
	session, err := yamux.Client(near, yamux.DefaultConfig())
	require.NoError(t, err)
	defer session.Close() //nolint:errcheck

	c, m := new(Client), new(tunnelMeter)
	c.noteMetered(proxystatus.Snapshot{})
	now := time.Now()
	require.True(t, c.speedProbesSupported(now))
	c.speedProbeRun(session, m, 1<<20)
	require.Zero(t, m.probeBps(now))
	require.False(t, c.speedProbesSupported(now))
	require.True(t, c.speedProbesSupported(now.Add(2*tunnelSpeedProbeUnsupportedWait)), "the exit may be updated")
}

func TestMaybeSpeedProbeGates(t *testing.T) {
	session, now := speedProbeSession(t), time.Now()
	setup := func() *Client {
		c := &Client{recvStamp: map[*yamux.Session]*tunnelMeter{session: new(tunnelMeter)}, speedProbeDoneC: make(chan struct{}, 1)}
		c.noteMetered(proxystatus.Snapshot{})
		c.applyShapeTarget(4, shapeSourceMuxShape)
		return c
	}
	active := []tunnelCandidate{{s: session, rtt: 100}}
	probed := func(c *Client, active []tunnelCandidate, now time.Time) bool {
		before := c.speedProbes.spent
		c.maybeSpeedProbe(now, active, nil)
		if !c.speedProbes.running.Load() && c.speedProbes.spent == before {
			return false
		}
		<-c.speedProbeDoneC
		return true
	}
	c := setup()
	require.True(t, probed(c, active, now))
	require.Greater(t, c.recvStamp[session].probeBps(now), 0.0)

	c = setup()
	c.noteMetered(proxystatus.Snapshot{Metered: true})
	require.False(t, probed(c, active, now), "a metered network")
	c = setup()
	c.applyShapeTarget(2, shapeSourceAuto)
	require.False(t, probed(c, active, now), "no shape, as with the policy none")
	c = setup()
	require.False(t, probed(c, []tunnelCandidate{{s: session, rtt: 100, moved: 10 << 20}}, now), "a download runs")

	c = setup()
	for range tunnelSpeedProbeBudget {
		require.True(t, probed(c, active, now))
	}
	require.False(t, probed(c, active, now), "the budget is spent")
	later := now.Add(lineRateFresh + time.Minute)
	require.False(t, probed(c, active, later), "nobody used the proxy since")
	c.speedProbes.usedAt = later
	require.True(t, probed(c, active, later))
}
