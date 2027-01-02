// Package skysocks pkg/skysocks/tunnel_upload_pick.go c4-app-proxy
//
// Sends uploads over the tunnel with the fastest legs, to targets that only got uploads.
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
	// uploadPoorShare of the speed of a download is what an upload should get. Below it a tunnel that
	// carried none lately gets the next one.
	uploadPoorShare = 0.75
)

// legUpload is how fast a transport carried long transfers of one direction, in any tunnel.
type legUpload struct {
	bps float64
	at  time.Time
}

// noteUploadRates takes only the upload speeds from a snapshot.
func (c *Client) noteUploadRates(snap proxystatus.Snapshot) {
	c.sessionsMu.Lock()
	defer c.sessionsMu.Unlock()
	c.applyUploadRates(tunnelsByPort(snap), time.Now())
}

// applyUploadRates notes the speeds in a snapshot, and the legs of each tunnel. The caller
// holds sessionsMu.
func (c *Client) applyUploadRates(tunnels map[routing.Port]proxystatus.Tunnel, now time.Time) {
	if c.downloadRates == nil {
		c.downloadRates = map[string]legUpload{}
	}
	if c.uploadRates == nil {
		c.uploadRates = map[string]legUpload{}
	}
	for id, r := range c.uploadRates {
		if now.Sub(r.at) > uploadRateFresh {
			delete(c.uploadRates, id)
		}
	}
	for id, r := range c.downloadRates {
		if now.Sub(r.at) > uploadRateFresh {
			delete(c.downloadRates, id)
		}
	}
	for _, t := range tunnels {
		for _, leg := range t.Legs {
			if leg.DownloadBps > 0 {
				seen := now.Add(-time.Duration(leg.DownloadAgeMS * float64(time.Millisecond)))
				if now.Sub(seen) <= uploadRateFresh && seen.After(c.downloadRates[leg.TransportID].at) {
					c.downloadRates[leg.TransportID] = legUpload{leg.DownloadBps, seen}
				}
			}
			at := now.Add(-time.Duration(leg.UploadAgeMS * float64(time.Millisecond)))
			if leg.UploadBps > 0 && now.Sub(at) <= uploadRateFresh && at.After(c.uploadRates[leg.TransportID].at) {
				c.uploadRates[leg.TransportID] = legUpload{leg.UploadBps, at}
			}
		}
	}
	for _, m := range c.recvStamp {
		if t, known := tunnels[m.port]; known {
			if t.UploadBps > 0 {
				m.uploadWhole = legUpload{t.UploadBps, now.Add(-time.Duration(t.UploadAgeMS * float64(time.Millisecond)))}
			}
			m.uploadLegs = m.uploadLegs[:0]
			for _, leg := range t.Legs {
				if leg.Alive && leg.TransportID != "" {
					m.uploadLegs = append(m.uploadLegs, leg.TransportID)
				}
			}
		}
	}
}

// uploadRateOf is what a tunnel gives an upload, and when that was seen. It is its last whole
// upload, or the best leg that is known from other tunnels. The caller holds sessionsMu.
func (c *Client) uploadRateOf(m *tunnelMeter, now time.Time) (rate legUpload) {
	legs, known := 0.0, 0
	for _, id := range m.uploadLegs {
		if r, seen := c.uploadRates[id]; seen && now.Sub(r.at) <= uploadRateFresh {
			legs += r.bps
			known++
			if r.bps > rate.bps {
				rate = r
			}
		}
	}
	whole := m.uploadWhole
	if whole.bps <= 0 || now.Sub(whole.at) > uploadTargetKeep {
		return rate
	}
	if known > 0 && known == len(m.uploadLegs) && legs < whole.bps {
		whole.bps = legs // another tunnel found them slower since
	}
	return whole
}

// uploadChoice is what the tunnel for an upload is chosen from, by index of the session.
type uploadChoice struct {
	counts []int // streams, or -1 for a tunnel that sits out
	beside []int // uploads that run there
	rtts   []float64
	rates  []legUpload // zero is unknown
	home   int         // where the uploads went until now, or -1
	// downloadBps is what a download gets at best. An upload far below it is worth a try elsewhere.
	downloadBps float64
}

func (u *uploadChoice) finishMs(i int) float64 {
	if i < 0 || u.counts[i] < 0 || u.rtts[i] <= 0 || u.rates[i].bps <= 0 {
		return math.Inf(1)
	}
	return lonePickRoundTrips*u.rtts[i] + uploadPickBytes/u.rates[i].bps*1000*float64(u.beside[i]+1)
}

// pickUploadIndex returns the tunnel for an upload, and whether the next ones should go there too. It
// stays on the warm one unless another showed a clear gain. idx is the pick for a download.
func pickUploadIndex(idx int, u uploadChoice, now time.Time) (pick int, home bool) {
	pick = idx
	if u.home >= 0 && u.counts[u.home] >= 0 {
		pick = u.home
	}
	best := -1
	for i := range u.counts {
		if f := u.finishMs(i); !math.IsInf(f, 1) && (best < 0 || f < u.finishMs(best)) {
			best = i
		}
	}
	if best >= 0 && u.finishMs(pick) >= loneUploadGain*u.finishMs(best) {
		pick = best
	}
	if pick < 0 || u.rates[pick].bps <= 0 || u.rates[pick].bps >= uploadPoorShare*u.downloadBps {
		return pick, true
	}
	try := -1
	for i, n := range u.counts {
		unknown := u.rates[i].bps <= 0 || now.Sub(u.rates[i].at) > uploadRateFresh
		if i != pick && n >= 0 && u.rtts[i] > 0 && unknown && (try < 0 || u.rtts[i] < u.rtts[try]) {
			try = i
		}
	}
	if try >= 0 {
		return try, false
	}
	return pick, true
}

// pickUploadLocked is pickUploadIndex with what the client knows. The caller holds sessionsMu.
func (c *Client) pickUploadLocked(idx int, u uploadChoice, now time.Time) int {
	u.home = -1
	if c.uploadHome != nil {
		u.home = slices.Index(c.sessions, c.uploadHome)
	}
	for _, r := range c.downloadRates {
		if now.Sub(r.at) <= uploadRateFresh {
			u.downloadBps = max(u.downloadBps, r.bps)
		}
	}
	pick, home := pickUploadIndex(idx, u, now)
	if pick >= 0 && home && (u.home < 0 || u.beside[u.home] == 0) {
		c.uploadHome = c.sessions[pick]
	}
	return pick
}

// uploading reports whether the stream has sent enough, and got little back.
func (m *streamMeta) uploading() (upload, download bool) {
	if m.sent == nil || m.recv == nil {
		return false, false
	}
	sent, recv := m.sent.Load(), m.recv.Load()
	return sent >= uploadTargetBytes && sent >= uploadTargetRatio*recv, recv >= uploadTargetBytes && recv > sent
}

// uploadTarget is when a target last got a large upload and served a large download.
type uploadTarget struct {
	sent, served time.Time
}

func (u uploadTarget) latest() time.Time {
	if u.served.After(u.sent) {
		return u.served
	}
	return u.sent
}

// uploadsOnly reports whether the target got an upload lately and served no download. One that
// does both keeps the tunnel that suits a download, as a new stream can be either.
func (u uploadTarget) uploadsOnly(now time.Time) bool {
	return !u.sent.IsZero() && now.Sub(u.sent) <= uploadTargetKeep &&
		(u.served.IsZero() || now.Sub(u.served) > uploadTargetKeep)
}

// noteUploadTargetLocked remembers what a large stream did with its target. The caller holds
// streamsMu.
func (c *Client) noteUploadTargetLocked(m *streamMeta, now time.Time) {
	upload, download := m.uploading()
	if !upload && !download {
		return
	}
	if c.uploadTargets == nil {
		c.uploadTargets = map[string]uploadTarget{}
	}
	u, known := c.uploadTargets[m.target]
	if !known && len(c.uploadTargets) >= uploadTargetMax {
		oldest := ""
		for target, other := range c.uploadTargets {
			if oldest == "" || other.latest().Before(c.uploadTargets[oldest].latest()) {
				oldest = target
			}
		}
		delete(c.uploadTargets, oldest)
	}
	if upload {
		u.sent = now
	} else {
		u.served = now
	}
	c.uploadTargets[m.target] = u
}

// noteUploadTargets looks at the streams that are open.
func (c *Client) noteUploadTargets(now time.Time) {
	c.streamsMu.Lock()
	defer c.streamsMu.Unlock()
	for _, m := range c.streams {
		c.noteUploadTargetLocked(&m, now)
	}
}

// uploadTarget reports whether a stream to target is probably an upload.
func (c *Client) uploadTarget(target string) bool {
	c.streamsMu.Lock()
	defer c.streamsMu.Unlock()
	return c.uploadTargets[target].uploadsOnly(time.Now())
}

// uploadsBySession counts the open streams to upload targets on each tunnel. The caller holds
// sessionsMu.
func (c *Client) uploadsBySession() []int {
	c.streamsMu.Lock()
	defer c.streamsMu.Unlock()
	now, uploads := time.Now(), make([]int, len(c.sessions))
	for key, m := range c.streams {
		if c.uploadTargets[m.target].uploadsOnly(now) {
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
