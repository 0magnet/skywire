// Package router pkg/router/leg_direction_test.go c2-net-routing
package router

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// directionClock drives the placement of one tunnel with made up legs and no real time.
type directionClock struct {
	d       legDirection
	now     time.Time
	current uuid.UUID
	active  uuid.UUID
	legs    []uuid.UUID
	up      map[uuid.UUID]float64 // bytes per second the leg gives an upload
	acked   map[uuid.UUID]uint64
	moves   []legMove
	sent    float64
}

func newDirectionClock(up ...float64) *directionClock {
	c := &directionClock{now: time.Unix(1, 0), up: map[uuid.UUID]float64{}, acked: map[uuid.UUID]uint64{}}
	for _, bps := range up {
		id := uuid.New()
		c.legs, c.up[id] = append(c.legs, id), bps
	}
	c.current, c.active = c.legs[0], c.legs[0]
	return c
}

// upload runs the tick of the placement for a span in which the app always wants more.
func (c *directionClock) upload(span time.Duration) { c.run(span, 1) }

func (c *directionClock) idle(span time.Duration) { c.run(span, 0) }

func (c *directionClock) run(span time.Duration, demand float64) {
	const tick = 100 * time.Millisecond
	for end := c.now.Add(span); c.now.Before(end); {
		c.now = c.now.Add(tick)
		c.acked[c.current] += uint64(demand * c.up[c.current] * tick.Seconds())
		c.sent += demand * c.up[c.current] * tick.Seconds()
		move, due := c.d.uploadStep(c.now, uploadSample{current: c.current, active: c.active, legs: c.legs,
			spare: c.current != c.active, acked: c.acked, busy: time.Duration(demand * float64(tick))})
		if due {
			c.current = move.to
			c.moves = append(c.moves, move)
		}
	}
}

// TestUploadPlacementEqualLegs checks two equal legs get one trial in a minute and the
// trials after it get rarer.
func TestUploadPlacementEqualLegs(t *testing.T) {
	c := newDirectionClock(4e6, 4e6)
	c.upload(time.Minute)
	require.Len(t, c.moves, 2, "one trial and its way back")
	require.Equal(t, c.active, c.current)
	c.upload(29 * time.Minute)
	require.LessOrEqual(t, len(c.moves), 2*5, "the wait doubles: 1, 2, 4, 8 and 16 minutes")
	require.Equal(t, c.active, c.current)
}

// TestUploadPlacementFollowsTheFasterLeg checks a tunnel turns one-way when a leg is slow up
// and two-way again when it recovers.
func TestUploadPlacementFollowsTheFasterLeg(t *testing.T) {
	c := newDirectionClock(1e6, 4e6)
	c.upload(10 * time.Second)
	require.Len(t, c.moves, 1)
	require.Equal(t, c.legs[1], c.current, "one-way flow")
	c.upload(5 * time.Minute)
	require.Equal(t, c.legs[1], c.current)
	require.LessOrEqual(t, len(c.moves), 1+2*3, "a slow leg is tried at most at 1, 2 and 4 minutes")

	c.up[c.legs[0]] = 4e6
	c.upload(8 * time.Minute)
	require.Equal(t, c.legs[0], c.current, "equal legs go back to two-way flow")
}

// TestUploadPlacementCollapse checks a known good leg takes over within two seconds.
func TestUploadPlacementCollapse(t *testing.T) {
	c := newDirectionClock(4e6, 4e6)
	c.upload(20 * time.Second)
	moves := len(c.moves)
	c.up[c.legs[0]] = 0.8e6
	c.upload(2 * time.Second)
	require.Len(t, c.moves, moves+1)
	require.Equal(t, c.legs[1], c.current)
	c.upload(20 * time.Second)
	require.Len(t, c.moves, moves+1, "and it stays there")
}

// TestUploadPlacementShortUploads checks uploads of a second never try a leg.
func TestUploadPlacementShortUploads(t *testing.T) {
	c := newDirectionClock(4e6, 4e6)
	for range 100 {
		c.upload(time.Second)
		c.idle(2 * time.Second)
	}
	require.Empty(t, c.moves)
}

// TestUploadPlacementNextUpload checks a placement outlives its upload while its speeds are
// trusted, and the next upload after that starts on the leg of the download.
func TestUploadPlacementNextUpload(t *testing.T) {
	c := newDirectionClock(1e6, 4e6)
	c.upload(10 * time.Second)
	c.idle(legSpeedTrust / 2)
	require.Equal(t, c.legs[1], c.current)
	c.idle(legSpeedTrust)
	require.Equal(t, c.active, c.current)
}

// TestUploadPlacementWorseLeg checks a bad second leg costs one window of ramp-up and one of
// measurement.
func TestUploadPlacementWorseLeg(t *testing.T) {
	c := newDirectionClock(4e6, 0.5e6)
	c.upload(time.Minute)
	require.Len(t, c.moves, 2)
	require.Greater(t, c.sent, 0.95*4e6*60)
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
	require.Equal(t, legRetryWait, c.d.download.waits.retryWait)
}

// TestUploadPlacementTrialLegGone checks a trial ends when its leg dies, and the leg the
// upload fell back to is not judged for it.
func TestUploadPlacementTrialLegGone(t *testing.T) {
	c := newDirectionClock(4e6, 4e6)
	c.upload(3 * time.Second)
	require.NotNil(t, c.d.upload.trial)
	c.current, c.legs = c.legs[0], c.legs[:1]
	c.upload(time.Minute)
	require.Nil(t, c.d.upload.trial)
	require.Len(t, c.moves, 1)
	require.Equal(t, c.active, c.current)
}
