// Package router pkg/router/leg_direction_test.go c2-net-routing
package router

import (
	"maps"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// directionClock drives the placement of one tunnel with made up legs and no real time.
type directionClock struct {
	d        legDirection
	now      time.Time
	current  uuid.UUID
	active   uuid.UUID
	direct   uuid.UUID // uuid.Nil without a direct leg
	overflow uuid.UUID
	legs     []uuid.UUID
	up       map[uuid.UUID]float64 // bytes per second the leg gives an upload
	stall    float64               // share of the first leg that is left while the other one is used
	acked    map[uuid.UUID]uint64
	moves    []legMove
	sent     float64
	stops    int
}

func newDirectionClock(up ...float64) *directionClock {
	c := &directionClock{now: time.Unix(1, 0), up: map[uuid.UUID]float64{}, acked: map[uuid.UUID]uint64{}, stall: 1}
	for _, bps := range up {
		id := uuid.New()
		c.legs, c.up[id] = append(c.legs, id), bps
	}
	c.current, c.active = c.legs[0], c.legs[0]
	return c
}

// withDirect makes the second leg direct, so an upload starts there.
func (c *directionClock) withDirect() *directionClock {
	c.direct = c.legs[1]
	return c
}

// upload runs the tick of the placement for a span in which the app always wants more.
func (c *directionClock) upload(span time.Duration) { c.run(span, 1) }

func (c *directionClock) idle(span time.Duration) { c.run(span, 0) }

func (c *directionClock) run(span time.Duration, demand float64) {
	const tick = 100 * time.Millisecond
	for end := c.now.Add(span); c.now.Before(end); {
		c.now = c.now.Add(tick)
		first := demand * c.up[c.current] * tick.Seconds()
		if c.overflow != uuid.Nil {
			more := demand * c.up[c.overflow] * tick.Seconds()
			first *= c.stall
			c.acked[c.overflow] += uint64(more)
			c.sent += more
		}
		c.acked[c.current] += uint64(first)
		c.sent += first
		s := uploadSample{current: c.current, home: c.active, legs: c.legs, acked: maps.Clone(c.acked),
			busy: time.Duration(demand * float64(tick))}
		if c.direct != uuid.Nil {
			s.home, s.direct = c.direct, true
		}
		if move, due := c.d.uploadStep(c.now, s); due {
			c.current = move.to
			c.moves = append(c.moves, move)
		}
		c.overflow = c.d.uploadOverflowChoose(c.now, s, c.current)
		if c.d.upload.overflow.changed != "" && c.d.upload.overflow.stopped {
			c.stops++
		}
		c.d.upload.overflow.changed = ""
	}
}

// TestUploadPlacementEqualLegs checks equal legs are used together and never change places.
func TestUploadPlacementEqualLegs(t *testing.T) {
	c := newDirectionClock(4e6, 4.5e6)
	c.upload(30 * time.Minute)
	require.Empty(t, c.moves)
	require.Zero(t, c.stops)
	require.Greater(t, c.sent, 0.99*8.5e6*30*60)
}

// TestUploadPlacementFollowsTheFasterLeg checks the faster leg becomes the first within two
// seconds, and a leg that recovers is seen while the overflow runs on it.
func TestUploadPlacementFollowsTheFasterLeg(t *testing.T) {
	c := newDirectionClock(1e6, 4e6)
	c.upload(6 * time.Second)
	require.Len(t, c.moves, 1)
	require.Equal(t, c.legs[1], c.current)
	c.upload(5 * time.Minute)
	require.Len(t, c.moves, 1)

	c.up[c.legs[0]] = 8e6
	c.upload(2 * time.Second)
	require.Equal(t, c.legs[0], c.current)
}

// TestUploadPlacementCollapse checks an upload whose first leg collapses goes on with the
// other one, which is the first two seconds later.
func TestUploadPlacementCollapse(t *testing.T) {
	c := newDirectionClock(4e6, 4e6)
	c.upload(20 * time.Second)
	c.up[c.legs[0]], c.sent = 0.5e6, 0
	c.upload(2 * time.Second)
	require.Equal(t, c.legs[1], c.current)
	require.Greater(t, c.sent, 2*4e6)
	require.Zero(t, c.stops)
}

// TestUploadPlacementNextUpload checks the first leg stays while its speed is trusted, and
// the next upload after that starts at home.
func TestUploadPlacementNextUpload(t *testing.T) {
	c := newDirectionClock(1e6, 4e6)
	c.upload(20 * time.Second)
	c.idle(legSpeedTrust / 2)
	require.Equal(t, c.legs[1], c.current)
	c.idle(legSpeedTrust)
	require.Equal(t, c.active, c.current)
}

// TestUploadPlacementStartsDirect checks the direct leg is the default, loses an upload that
// measures slow there, and gets the upload back when it recovers.
func TestUploadPlacementStartsDirect(t *testing.T) {
	c := newDirectionClock(3e6, 4e6).withDirect()
	c.idle(time.Second)
	require.Equal(t, c.direct, c.current)
	c.upload(7 * time.Second)
	require.Len(t, c.moves, 1, "the direct leg is not slow")

	c.up[c.direct] = 0.4e6
	c.upload(4 * time.Second)
	require.Equal(t, c.active, c.current)
	c.idle(legSpeedTrust / 2)
	require.Equal(t, c.active, c.current, "the measured speed wins over the default")

	c.up[c.direct] = 4e6
	c.upload(5 * time.Second)
	c.idle(time.Second)
	require.Equal(t, c.direct, c.current)
}

// TestUploadOverflowStops checks an overflow that costs more than it brings is off, and a
// collapse of the first leg turns it on again.
func TestUploadOverflowStops(t *testing.T) {
	c := newDirectionClock(4e6, 0.4e6)
	c.stall = 0.5
	c.upload(time.Minute)
	require.Equal(t, 1, c.stops)
	require.Empty(t, c.moves)
	require.Greater(t, c.sent, 0.95*4e6*60)

	c.up[c.legs[0]], c.stall = 0.3e6, 1
	c.upload(2 * time.Second)
	require.NotEqual(t, uuid.Nil, c.overflow)
}

// TestUploadOverflowKept checks a slow second leg that does no harm is measured once and then
// used.
func TestUploadOverflowKept(t *testing.T) {
	c := newDirectionClock(4e6, 0.4e6)
	c.upload(5 * time.Minute)
	require.Equal(t, 1, c.stops)
	require.NotEqual(t, uuid.Nil, c.overflow)
}

// TestUploadOverflowThirdLeg checks the overflow finds the good one of two spares.
func TestUploadOverflowThirdLeg(t *testing.T) {
	c := newDirectionClock(1e6, 0.5e6, 4e6)
	c.upload(8 * time.Second)
	require.Equal(t, c.legs[2], c.current)
}

// TestLegSpeedsShared checks tunnels on one leg add up to its speed and each expects its
// share.
func TestLegSpeedsShared(t *testing.T) {
	now := time.Unix(1, 0)
	s := newLegSpeeds()
	var a, b, c legDirection
	leg, other := uuid.New(), uuid.New()
	s.note(&a, leg, 2e6, now)
	s.note(&b, leg, 2e6, now)
	s.note(&a, other, 1e6, now)
	require.InDelta(t, 4e6, s.shown(now), 1)
	require.InDelta(t, 4e6, s.total(leg, now), 1)
	require.InDelta(t, 2e6, s.share(&a, leg, now), 1, "a uses it beside b")
	require.InDelta(t, 4e6/3, s.share(&c, leg, now), 1, "c would be the third")
	later := now.Add(2 * legFlowFresh)
	require.InDelta(t, 4e6, s.share(&c, leg, later), 1, "both stopped")
}

// downloadClock feeds the download placement once a second.
func (c *directionClock) download(seconds int, bps, others float64, payload map[uuid.UUID]uint64) (legMove, bool) {
	for range seconds {
		c.now = c.now.Add(time.Second)
		payload[c.active] += uint64(bps)
		read := map[uuid.UUID]uint64{}
		for _, id := range c.legs {
			read[id] = payload[id]
		}
		c.d.downloadSample(c.now, read, 64*1024)
		if move, due := c.d.downloadStep(c.now, c.legs, c.d.download.bps+others); due {
			return move, true
		}
	}
	return legMove{}, false
}

// TestDownloadPlacementNeedsEvidence checks a download moves only when it is slow for long,
// slow for its tunnel, and not because other tunnels share the line.
func TestDownloadPlacementNeedsEvidence(t *testing.T) {
	c := newDirectionClock(0, 0)
	payload := map[uuid.UUID]uint64{}
	_, due := c.download(30, 1e6, 0, payload)
	require.False(t, due, "slow from the start proves nothing")
	_, due = c.download(10, 5e6, 0, payload)
	require.False(t, due)
	_, due = c.download(20, 1e6, 4e6, payload)
	require.False(t, due, "the other tunnels carry the rest")
	_, due = c.download(3, 5e6, 0, payload)
	require.False(t, due)
	_, due = c.download(3, 1e6, 0, payload)
	require.False(t, due, "three slow seconds are not long")
	move, due := c.download(2, 1e6, 0, payload)
	require.True(t, due)
	require.Equal(t, c.legs[1], move.to)
}

// TestDownloadPlacementWaitsAfterNoGain checks a move that gained nothing holds back the next.
func TestDownloadPlacementWaitsAfterNoGain(t *testing.T) {
	c := newDirectionClock(0, 0)
	payload := map[uuid.UUID]uint64{}
	c.download(10, 5e6, 0, payload)
	_, due := c.download(10, 1e6, 0, payload)
	require.True(t, due)
	c.d.download.moving = false
	c.active, c.legs = c.legs[1], []uuid.UUID{c.legs[1], uuid.New()}
	_, due = c.download(50, 1e6, 0, payload)
	require.False(t, due)
	require.Equal(t, legRetryWait, c.d.download.wait)
}

// TestLegBacklogCollapse checks overdue frames with few acks mark a leg as slow until its
// queue is gone, and a leg that holds nothing is never marked.
func TestLegBacklogCollapse(t *testing.T) {
	now, r, sent, acked := time.Unix(1000, 0), &legBacklog{}, uint64(0), uint64(0)
	step := func(bytes, acks uint64) float64 {
		now, sent, acked = now.Add(100*time.Millisecond), sent+bytes, acked+acks
		return r.sample(now, legBacklogTick{sent: sent, acked: acked}, 135, 4*emuMB, 4*emuMB)
	}
	step(800<<10, 0)
	for range 20 {
		require.Equal(t, 4.0*emuMB, step(400<<10, 400<<10))
	}
	slow := 0.0
	for range 8 {
		slow = step(0, 50<<10)
	}
	require.InDelta(t, 0.5*emuMB, slow, 0.1*emuMB)
	step(0, sent-acked)
	require.Equal(t, 4.0*emuMB, step(0, 0), "the queue is gone")

	// A frame that is acked on no leg leaves the count of what was sent.
	sent += 800 << 10
	step(0, 0)
	sent -= 800 << 10
	for range 6 {
		require.Equal(t, 4.0*emuMB, step(64<<10, 0))
		sent -= 64 << 10
	}
}

// TestRetxBufferCredit checks an ack that comes too early for the second copy of a frame
// counts for the leg of the first one.
func TestRetxBufferCredit(t *testing.T) {
	first, second := uuid.New(), uuid.New()
	for _, tc := range []struct {
		latency time.Duration
		credit  uuid.UUID
	}{{time.Hour, first}, {0, second}} {
		rb := newRetxBuffer(8)
		rb.LatencySet(second, tc.latency)
		rb.Store(1, make([]byte, 100), first)
		rb.SetTpID(1, second)
		rb.ProcessSACK(1, nil, 0)
		require.Equal(t, uint64(100), rb.AckedBytes(tc.credit))
		require.Equal(t, uint64(100), rb.AckedBytes(first)+rb.AckedBytes(second))
		require.Zero(t, rb.HeldBytes([]uuid.UUID{second})[0])
	}
}

// TestLegBacklogRecovers checks a slow mark goes when the leg acks all it gets in time. A
// small window never shows the full speed, so the speed alone would keep the mark.
func TestLegBacklogRecovers(t *testing.T) {
	now, r := time.Unix(1000, 0), &legBacklog{slow: 0.25 * emuMB}
	sent, acked := uint64(0), uint64(0)
	last := 0.0
	for range 12 {
		now, sent = now.Add(100*time.Millisecond), sent+64<<10
		if sent > 128<<10 {
			acked = sent - 128<<10
		}
		last = r.sample(now, legBacklogTick{sent: sent, acked: acked}, 65, 4*emuMB, 4*emuMB)
	}
	require.Equal(t, 4.0*emuMB, last)
}
