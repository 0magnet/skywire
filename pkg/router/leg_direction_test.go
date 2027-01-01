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
	d      legDirection
	now    time.Time
	active uuid.UUID
	legs   []uuid.UUID
}

func newDirectionClock() *directionClock {
	legs := []uuid.UUID{uuid.New(), uuid.New()}
	return &directionClock{now: time.Unix(1, 0), active: legs[0], legs: legs}
}

// TestLegSpeedsShared checks tunnels on one leg add up to its speed and each expects its
// share.
func TestLegSpeedsShared(t *testing.T) {
	now := time.Unix(1, 0)
	s := newLegSpeeds(now)
	var a, b, c legDirection
	leg, other := uuid.New(), uuid.New()
	s.note(&a, leg, 2e6, now)
	s.note(&b, leg, 2e6, now)
	s.note(&a, other, 1e6, now)
	require.InDelta(t, 4e6, s.shown(now), 1)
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
	c := newDirectionClock()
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
	c := newDirectionClock()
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
