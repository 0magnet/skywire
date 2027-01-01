// Package skysocks pkg/skysocks/tunnel_upload_pick.go c4-app-proxy
//
// Sends uploads over the tunnel with the fastest legs, to targets that got an upload before.
package skysocks

import (
	"math"
	"slices"
	"time"

	"github.com/0magnet/yamux"

	"github.com/skycoin/skywire/pkg/proxystatus"
	"github.com/skycoin/skywire/pkg/routing"
)

const (
	// uploadTargetBytes and uploadTargetRatio make a stream an upload: that many bytes sent, and
	// that many times what came back.
	uploadTargetBytes = 1024 * 1024
	uploadTargetRatio = 4
	// uploadTargetKeep and uploadTargetMax bound what is remembered. It stays in memory only.
	uploadTargetKeep = time.Hour
	uploadTargetMax  = 256
	// uploadRateFresh is how long the speed of a leg counts. After it the leg is tried again, so
	// that one which was slow comes back.
	uploadRateFresh = 8 * time.Minute
	// uploadPickBytes is the upload that a tunnel is picked for.
	uploadPickBytes = 4 * 1024 * 1024
)

// legUpload is how fast a transport carried uploads, in any tunnel.
type legUpload struct {
	bps float64
	at  time.Time
}

// applyUploadRates notes the speeds in a snapshot, and the legs of each tunnel. The caller
// holds sessionsMu.
func (c *Client) applyUploadRates(tunnels map[routing.Port]proxystatus.Tunnel, now time.Time) {
	if c.uploadRates == nil {
		c.uploadRates = map[string]legUpload{}
	}
	for id, r := range c.uploadRates {
		if now.Sub(r.at) > uploadRateFresh {
			delete(c.uploadRates, id)
		}
	}
	for _, t := range tunnels {
		for _, leg := range t.Legs {
			at := now.Add(-time.Duration(leg.UploadAgeMS * float64(time.Millisecond)))
			if leg.UploadBps > 0 && now.Sub(at) <= uploadRateFresh && at.After(c.uploadRates[leg.TransportID].at) {
				c.uploadRates[leg.TransportID] = legUpload{leg.UploadBps, at}
			}
		}
	}
	for _, m := range c.recvStamp {
		if t, known := tunnels[m.port]; known {
			m.uploadLegs = m.uploadLegs[:0]
			for _, leg := range t.Legs {
				if leg.Alive && leg.TransportID != "" {
					m.uploadLegs = append(m.uploadLegs, leg.TransportID)
				}
			}
		}
	}
}

// uploadRateOf adds up the legs of a tunnel, which an upload uses together. A leg of unknown
// speed counts like the best one, so that it gets tried. The caller holds sessionsMu.
func (c *Client) uploadRateOf(m *tunnelMeter, now time.Time) (bps float64) {
	best := 0.0
	for _, r := range c.uploadRates {
		if now.Sub(r.at) <= uploadRateFresh {
			best = max(best, r.bps)
		}
	}
	for _, id := range m.uploadLegs {
		if r, known := c.uploadRates[id]; known && now.Sub(r.at) <= uploadRateFresh {
			bps += r.bps
		} else {
			bps += best
		}
	}
	return bps
}

// pickUploadIndex returns the tunnel expected to finish an upload first, or -1 without any
// speed. beside counts the uploads that run on each tunnel, and idx is the pick for a download.
func pickUploadIndex(idx int, counts []int, rtts, uploads []float64, beside []int) int {
	finish := func(i int) float64 {
		if counts[i] < 0 || rtts[i] <= 0 || uploads[i] <= 0 {
			return math.Inf(1)
		}
		return lonePickRoundTrips*rtts[i] + uploadPickBytes/uploads[i]*1000*float64(beside[i]+1)
	}
	best := -1
	for i := range counts {
		if !math.IsInf(finish(i), 1) && (best < 0 || finish(i) < finish(best)) {
			best = i
		}
	}
	// The pick for a download also answers soonest, so only a clear gain is worth leaving it.
	if best >= 0 && idx >= 0 && finish(idx) < loneUploadGain*finish(best) {
		return idx
	}
	return best
}

// uploading reports whether the stream has sent enough, and got little back.
func (m *streamMeta) uploading() (upload, download bool) {
	if m.sent == nil || m.recv == nil {
		return false, false
	}
	sent, recv := m.sent.Load(), m.recv.Load()
	return sent >= uploadTargetBytes && sent >= uploadTargetRatio*recv, recv >= uploadTargetBytes && recv > sent
}

// noteUploadTargetLocked remembers the target of an upload, and forgets one that serves
// downloads. The caller holds streamsMu.
func (c *Client) noteUploadTargetLocked(m *streamMeta, now time.Time) {
	upload, download := m.uploading()
	switch {
	case download:
		delete(c.uploadTargets, m.target)
	case upload:
		if c.uploadTargets == nil {
			c.uploadTargets = map[string]time.Time{}
		}
		if _, known := c.uploadTargets[m.target]; !known && len(c.uploadTargets) >= uploadTargetMax {
			oldest := ""
			for target, at := range c.uploadTargets {
				if oldest == "" || at.Before(c.uploadTargets[oldest]) {
					oldest = target
				}
			}
			delete(c.uploadTargets, oldest)
		}
		c.uploadTargets[m.target] = now
	}
}

// noteUploadTargets looks at the streams that are open.
func (c *Client) noteUploadTargets(now time.Time) {
	c.streamsMu.Lock()
	defer c.streamsMu.Unlock()
	for _, m := range c.streams {
		c.noteUploadTargetLocked(&m, now)
	}
}

// uploadTarget reports whether the last large stream to target was an upload.
func (c *Client) uploadTarget(target string) bool {
	c.streamsMu.Lock()
	defer c.streamsMu.Unlock()
	at, known := c.uploadTargets[target]
	return known && time.Since(at) <= uploadTargetKeep
}

// uploadsBySession counts the open streams to upload targets on each tunnel. The caller holds
// sessionsMu.
func (c *Client) uploadsBySession() []int {
	c.streamsMu.Lock()
	defer c.streamsMu.Unlock()
	uploads := make([]int, len(c.sessions))
	for key, m := range c.streams {
		if _, known := c.uploadTargets[m.target]; known {
			if i := slices.Index(c.sessions, key.tunnel); i >= 0 {
				uploads[i]++
			}
		}
	}
	return uploads
}

// pickSessionTo is pickSession for a stream to target.
func (c *Client) pickSessionTo(target string) *yamux.Session {
	if c.uploadTarget(target) {
		return c.pickSessionKind(pickAny, pickUpload)
	}
	return c.pickSession()
}
