// Package skysocks pkg/skysocks/tunnel_upload_pick_test.go c4-app-proxy
package skysocks

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/skycoin/skywire/pkg/proxystatus"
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

// TestPickUploadTriesUnknownLegs checks an unknown tunnel gets one upload when the known one
// has a slow leg, loses if it is no better, and is tried again when its speed is old.
func TestPickUploadTriesUnknownLegs(t *testing.T) {
	c, snapshot := uploadSession(t)
	uploadStream(c, uploadHost, 8*testMB, 5000)
	require.Same(t, c.sessions[0], c.pickSessionTo(uploadHost), "nothing is known")
	snapshot(0, 3, 1, 0, 0)
	require.Same(t, c.sessions[1], c.pickSessionTo(uploadHost))
	snapshot(0, 3, 1, 1, 1)
	require.Same(t, c.sessions[0], c.pickSessionTo(uploadHost))
	c.uploadRates["2"] = legUpload{testMB, time.Now().Add(-uploadRateFresh - time.Second)}
	c.uploadRates["3"] = c.uploadRates["2"]
	require.Same(t, c.sessions[1], c.pickSessionTo(uploadHost), "it may have recovered")
}

// TestPickUploadsTogether checks a second upload goes to the other tunnel, and that a far one
// needs more than a little speed.
func TestPickUploadsTogether(t *testing.T) {
	rtts, uploads := []float64{134, 143}, []float64{4 * testMB, 5 * testMB}
	require.Equal(t, 0, pickUploadIndex(0, []int{0, 0}, rtts, uploads, []int{0, 0}))
	require.Equal(t, 1, pickUploadIndex(0, []int{1, 0}, rtts, uploads, []int{1, 0}))
	require.Equal(t, 0, pickUploadIndex(0, []int{1, 0}, rtts, []float64{4 * testMB, 4 * testMB}, []int{0, 0}), "a download runs there")
	require.Equal(t, -1, pickUploadIndex(0, []int{0, 0}, rtts, []float64{0, 0}, []int{0, 0}))
	require.Equal(t, 0, pickUploadIndex(0, []int{0, -1}, rtts, []float64{testMB, 9 * testMB}, []int{0, 0}), "a tunnel that sits out")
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
