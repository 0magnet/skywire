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
	// uploadRateFresh is how long the speed of a leg counts, as one that was slow can recover.
	uploadRateFresh = 8 * time.Minute
	// uploadPickBytes is the upload that a tunnel is picked for.
	uploadPickBytes = 4 * 1024 * 1024
	// uploadPoorShare of the speed of a download is the least an upload should get. Below it the next
	// ones go to a tunnel that carried none yet.
	uploadPoorShare = 0.25
	// uploadNearerShare of the round trip is clearly nearer. The nearest tunnels gave uploads the most.
	uploadNearerShare = 0.95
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
			m.noteUploadTrips(t.Legs)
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
// upload, or the best leg that is known from other tunnels. untried is whether a leg may be faster.
func (c *Client) uploadRateOf(m *tunnelMeter, now time.Time) (rate legUpload, untried bool) {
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
		return rate, known < len(m.uploadLegs) || known == 0
	}
	if known > 0 && known == len(m.uploadLegs) && legs < whole.bps {
		whole.bps = legs // another tunnel found them slower since
	}
	return whole, false
}

// uploadChoice is what the tunnel for an upload is chosen from, by index of the session.
type uploadChoice struct {
	counts  []int // streams, or -1 for a tunnel that sits out
	beside  []int // uploads that run there
	rtts    []float64
	trips   []float64   // least round trip over a multihop leg, or 0
	rates   []legUpload // zero is unknown
	untried []bool      // it had no upload, and the speed of a leg is unknown
	home    int         // where the uploads went until now, or -1
	placed  bool        // an upload was placed before
	// downloadBps is what a download gets at best. An upload far below it is worth a try elsewhere.
	downloadBps float64
}

func (u *uploadChoice) finishMs(i int) float64 {
	if i < 0 || u.counts[i] < 0 || u.rtts[i] <= 0 || u.rates[i].bps <= 0 {
		return math.Inf(1)
	}
	return lonePickRoundTrips*u.rtts[i] + uploadPickBytes/u.rates[i].bps*1000*float64(u.beside[i]+1)
}

// nearestUntried is the nearest untried tunnel that is no busier than pick, or -1.
func (u *uploadChoice) nearestUntried(pick int) int {
	near, nearMs := -1, 0.0
	for i, n := range u.counts {
		ms := u.trips[i]
		if ms <= 0 {
			ms = u.rtts[i]
		}
		if i != pick && n >= 0 && n <= u.counts[pick] && ms > 0 && u.untried[i] && (near < 0 || ms < nearMs) {
			near, nearMs = i, ms
		}
	}
	return near
}

// pickUploadIndex returns the tunnel for an upload. It stays on the warm one unless another showed a
// clear gain. idx is the pick for a download.
func pickUploadIndex(idx int, u uploadChoice) (pick int) {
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
	if pick < 0 {
		return pick
	}
	near := u.nearestUntried(pick)
	if near < 0 {
		return pick
	}
	nearer := u.trips[near] > 0 && u.trips[near] < uploadNearerShare*u.trips[pick]
	poor := u.rates[pick].bps > 0 && u.rates[pick].bps < uploadPoorShare*u.downloadBps
	if poor || nearer && !u.placed {
		return near
	}
	return pick
}

// pickUploadLocked is pickUploadIndex with what the client knows. The caller holds sessionsMu.
func (c *Client) pickUploadLocked(idx int, u uploadChoice, now time.Time) int {
	u.home, u.placed = -1, c.uploadHome != nil
	if u.placed {
		u.home = slices.Index(c.sessions, c.uploadHome)
	}
	u.trips = make([]float64, len(c.sessions))
	for i, s := range c.sessions {
		if m := c.recvStamp[s]; m != nil {
			u.trips[i] = m.uploadTrip()
		}
	}
	for _, r := range c.downloadRates {
		if now.Sub(r.at) <= uploadRateFresh {
			u.downloadBps = max(u.downloadBps, r.bps)
		}
	}
	pick := pickUploadIndex(idx, u)
	if pick >= 0 && (u.home < 0 || u.beside[u.home] == 0) {
		c.uploadHome = c.sessions[pick]
	}
	return pick
}

// noteUploadTrips keeps the least round trip of each multihop leg, as the queue of a transfer adds to
// it. Direct legs do not count, they are near whatever they give. Client.sessionsMu guards it.
func (m *tunnelMeter) noteUploadTrips(legs []proxystatus.Leg) {
	trips := make(map[string]float64, len(legs))
	for _, leg := range legs {
		if !leg.Alive || leg.Direct || leg.TransportID == "" || leg.RouteLatencyMS <= 0 {
			continue
		}
		trips[leg.TransportID] = leg.RouteLatencyMS
		if least := m.uploadTrips[leg.TransportID]; least > 0 {
			trips[leg.TransportID] = min(least, leg.RouteLatencyMS)
		}
	}
	m.uploadTrips = trips
}

// uploadTrip is the round trip over the nearest multihop leg in ms, or 0 without one.
func (m *tunnelMeter) uploadTrip() (ms float64) {
	for _, trip := range m.uploadTrips {
		if ms <= 0 || trip < ms {
			ms = trip
		}
	}
	return ms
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
