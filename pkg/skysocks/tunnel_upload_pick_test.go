// Package skysocks pkg/skysocks/tunnel_upload_pick_test.go c4-app-proxy
package skysocks

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/skycoin/skywire/pkg/proxystatus"
	"github.com/skycoin/skywire/pkg/routing"
)

const uploadHost = "upload.example:443"

// uploadSession has two tunnels as in the live trace. The first is as good for a download, and
// its legs carried uploads at 2.5 MB/s together.
func uploadSession(t *testing.T) (c *Client, snapshot func(age time.Duration, speeds ...float64)) {
	t.Helper()
	c, meters := parallelSession(t, []float64{134, 143}, []float64{6 * testMB, 6 * testMB})
	meters[0].port, meters[1].port = 1, 2
	return c, func(age time.Duration, speeds ...float64) {
		var snap proxystatus.Snapshot
		for port := range 2 {
			tunnel := proxystatus.Tunnel{LocalPort: uint16(port + 1)} //nolint:gosec // 1 or 2
			for i := range 2 {
				n := 2*port + i
				leg := proxystatus.Leg{TransportID: fmt.Sprint(n), Alive: true}
				if speeds[n] > 0 {
					leg.UploadBps, leg.UploadAgeMS = speeds[n]*testMB, float64(age.Milliseconds())
				}
				tunnel.Legs = append(tunnel.Legs, leg)
			}
			snap.Tunnels = append(snap.Tunnels, tunnel)
		}
		c.applyTunnelPaths(snap)
	}
}

// uploadStream is a stream that sent and received so much, and ended.
func uploadStream(c *Client, target string, sent, recv uint64) {
	key := streamKey{id: 77}
	up, down := c.addStream(key, target)
	up.Store(sent)
	down.Store(recv)
	c.removeStream(key)
}

// TestPickUploadTunnel checks an upload leaves the tunnel with slow legs, and other streams
// stay where a download is best.
func TestPickUploadTunnel(t *testing.T) {
	c, snapshot := uploadSession(t)
	snapshot(time.Second, 1.5, 1, 3, 3)
	require.Same(t, c.sessions[0], c.pickSessionTo("page.example:443"))
	uploadStream(c, uploadHost, 8*testMB, 5000)
	require.True(t, c.uploadEnded.Load(), "the next tick asks for the new speeds")
	require.Same(t, c.sessions[1], c.pickSessionTo(uploadHost))
	require.Same(t, c.sessions[0], c.pickSessionTo("page.example:443"))
	uploadStream(c, uploadHost, 1000, 8*testMB)
	require.Same(t, c.sessions[0], c.pickSessionTo(uploadHost), "the target serves downloads now")
}

// TestPickUploadTriesUnknownTunnel checks a tunnel that was not used yet gets one upload when the
// known one is poor, loses if it is no better, and is tried again when that is long ago.
func TestPickUploadTriesUnknownTunnel(t *testing.T) {
	c, snapshot := uploadSession(t)
	uploadStream(c, uploadHost, 8*testMB, 5000)
	require.Same(t, c.sessions[0], c.pickSessionTo(uploadHost), "nothing is known")
	snapshot(0, 3, 1, 0, 0)
	require.Same(t, c.sessions[0], c.pickSessionTo(uploadHost), "a good one keeps the uploads")
	snapshot(0, 0.9, 0.8, 0, 0)
	require.Same(t, c.sessions[1], c.pickSessionTo(uploadHost))
	snapshot(0, 0.9, 0.8, 1, 1)
	require.Same(t, c.sessions[0], c.pickSessionTo(uploadHost), "the gain is too small to move")
	c.uploadRates["2"] = legUpload{testMB, time.Now().Add(-uploadRateFresh - time.Second)}
	c.uploadRates["3"] = c.uploadRates["2"]
	require.Same(t, c.sessions[1], c.pickSessionTo(uploadHost), "it may have recovered")
}

// uploadRatesOf has measured speeds of now in MB/s.
func uploadRatesOf(now time.Time, speeds ...float64) (rates []legUpload) {
	for _, mbps := range speeds {
		rates = append(rates, legUpload{mbps * testMB, now})
	}
	return rates
}

// TestPickUploadsTogether checks a second upload goes to the other tunnel, and that one needs
// more than a little speed to get the next upload.
func TestPickUploadsTogether(t *testing.T) {
	now, rtts := time.Now(), []float64{134, 143}
	pick := func(home int, counts, beside []int, speeds ...float64) int {
		i, _ := pickUploadIndex(0, uploadChoice{counts: counts, beside: beside, rtts: rtts, rates: uploadRatesOf(now, speeds...), home: home}, now)
		return i
	}
	require.Equal(t, 0, pick(-1, []int{0, 0}, []int{0, 0}, 4, 5))
	require.Equal(t, 1, pick(1, []int{0, 0}, []int{0, 0}, 5, 4), "it stays with the warm one")
	require.Equal(t, 0, pick(1, []int{0, 0}, []int{0, 0}, 5, 3))
	require.Equal(t, 1, pick(0, []int{1, 0}, []int{1, 0}, 4, 5))
	require.Equal(t, 0, pick(-1, []int{1, 0}, []int{0, 0}, 4, 4), "a download runs there")
	require.Equal(t, 0, pick(-1, []int{0, 0}, []int{0, 0}, 0, 0))
	require.Equal(t, 0, pick(1, []int{0, -1}, []int{0, 0}, 1, 9), "a tunnel that sits out")
}

// TestPickUploadsInARow plays 15 uploads over four tunnels of r25, each with what it gave there.
// Policy none found a tunnel of 4 MB/s and stayed. The ones in the first rounds learn the speeds.
func TestPickUploadsInARow(t *testing.T) {
	// A whole upload in MB/s by tunnel. 49297 has a cold 7503 that crawls in every fifth round.
	gives := func(tunnel, round int) float64 {
		if tunnel == 1 && round%5 == 4 {
			return 0.9
		}
		return []float64{0.84, 3.4, 4.2, 1.1}[tunnel]
	}
	c, meters := parallelSession(t, []float64{134, 143, 150, 160}, []float64{6 * testMB, 6 * testMB, 6 * testMB, 6 * testMB})
	uploadStream(c, uploadHost, 8*testMB, 5000)
	c.downloadRates = map[string]legUpload{"d": {5 * testMB, time.Now()}}
	var got []float64
	moves, last := 0, -1
	for round := range 15 {
		i := slices.Index(c.sessions, c.pickSessionTo(uploadHost))
		if i != last {
			moves++
		}
		last = i
		got = append(got, gives(i, round))
		meters[i].uploadWhole = legUpload{gives(i, round) * testMB, time.Now()}
	}
	t.Log(got)
	require.LessOrEqual(t, moves, 4)
	for _, mbps := range got[5:] {
		require.Equal(t, 4.2, mbps, "%v", got)
	}
}

// TestUploadTargetsBounded checks the memory of targets does not grow without end.
func TestUploadTargetsBounded(t *testing.T) {
	c := &Client{}
	for i := range 2 * uploadTargetMax {
		uploadStream(c, fmt.Sprint(i), 2*uploadTargetBytes, 0)
	}
	require.Len(t, c.uploadTargets, uploadTargetMax)
	require.True(t, c.uploadTarget(fmt.Sprint(2*uploadTargetMax-1)))
}

// TestPickUploadTargetServesDownloads checks a site that gets uploads and serves downloads
// keeps the tunnel for a download, whichever came last, until an hour passed without one.
func TestPickUploadTargetServesDownloads(t *testing.T) {
	c, snapshot := uploadSession(t)
	snapshot(time.Second, 1.5, 1, 3, 3)
	uploadStream(c, uploadHost, 1000, 8*testMB)
	uploadStream(c, uploadHost, 8*testMB, 5000)
	require.Same(t, c.sessions[0], c.pickSessionTo(uploadHost))
	u := c.uploadTargets[uploadHost]
	u.served = u.served.Add(-uploadTargetKeep - time.Second)
	c.uploadTargets[uploadHost] = u
	require.Same(t, c.sessions[1], c.pickSessionTo(uploadHost))
}

// TestUploadEndedKeepsPriors checks the end of an upload brings its speed at once, and leaves
// what the picks of other streams use until the next refresh.
func TestUploadEndedKeepsPriors(t *testing.T) {
	c, _ := uploadSession(t)
	meter := c.recvStamp[c.sessions[0]]
	leg := proxystatus.Leg{TransportID: "0", Alive: true, UploadBps: testMB, Hops: []proxystatus.Hop{{ThroughputBps: 4e6}}}
	c.appProxyStatus = func() (proxystatus.Snapshot, error) {
		return proxystatus.Snapshot{Tunnels: []proxystatus.Tunnel{{LocalPort: 1, Legs: []proxystatus.Leg{leg}}}}, nil
	}
	now := time.Now()
	c.priorsAt = now
	uploadStream(c, uploadHost, 8*testMB, 5000)
	path := meter.path
	c.pullCapacityPriors(now.Add(time.Second))
	require.Equal(t, float64(testMB), c.uploadRates["0"].bps)
	require.Zero(t, meter.prior())
	require.Equal(t, path, meter.path)
	require.Equal(t, now, c.priorsAt)
	c.pullCapacityPriors(now.Add(2 * tunnelPriorRefresh))
	require.Equal(t, 4e6, meter.prior())
}

// TestPickUploadsAfterStart plays the first 8 uploads after a start, with no speed known. The first
// tunnel is the one of the lean run, which kept all of them at 0.7 to 3 MB/s.
func TestPickUploadsAfterStart(t *testing.T) {
	c, meters := parallelSession(t, []float64{134, 143, 150, 160}, []float64{6 * testMB, 6 * testMB, 6 * testMB, 6 * testMB})
	uploadStream(c, uploadHost, 8*testMB, 5000)
	legs := [][]float64{{1.1, 0.5}, {4.4, 0.6}, {4, 0.5}, {2.4, 0.6}}
	known := map[int]bool{}
	var got []int
	for range 8 {
		i := slices.Index(c.sessions, c.pickSessionTo(uploadHost))
		got, known[i] = append(got, i), true
		var snap proxystatus.Snapshot
		for n := range meters {
			meters[n].port = routing.Port(n + 1)                   //nolint:gosec // 1 to 4
			tunnel := proxystatus.Tunnel{LocalPort: uint16(n + 1)} //nolint:gosec // 1 to 4
			for leg, mbps := range legs[n] {
				l := proxystatus.Leg{TransportID: fmt.Sprint(n, leg), Alive: true}
				if known[n] {
					l.UploadBps = mbps * testMB
					tunnel.UploadBps += l.UploadBps
				}
				tunnel.Legs = append(tunnel.Legs, l)
			}
			snap.Tunnels = append(snap.Tunnels, tunnel)
		}
		c.applyTunnelPaths(snap)
	}
	require.Equal(t, []int{0, 1, 1, 1, 1, 1, 1, 1}, got)
}
