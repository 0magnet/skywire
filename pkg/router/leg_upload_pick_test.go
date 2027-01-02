// Package router pkg/router/leg_upload_pick_test.go c2-net-routing
package router

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/skycoin/skywire/pkg/cipher"
	"github.com/skycoin/skywire/pkg/logging"
	"github.com/skycoin/skywire/pkg/transport"
)

func uploadPickMux(t *testing.T) (*routeMux, []groupLeg, []uuid.UUID) {
	t.Helper()
	m := newRouteMux(logging.MustGetLogger("upload-pick"), true)
	m.setDirectional(true, cipher.PubKey{}, cipher.PubKey{})
	m.growLegs(3)
	tps, ids := make([]*transport.ManagedTransport, 3), make([]uuid.UUID, 3)
	for i := range tps {
		tps[i] = &transport.ManagedTransport{}
		tps[i].Entry.ID = uuid.New()
		tps[i].SetLatency(130 + 10*float64(i))
		ids[i] = tps[i].Entry.ID
		m.markLegReady(i)
	}
	m.uploadBurst.bytes.Store(uploadBurstBytes + 1)
	m.uploadWriteEnds()
	return m, tpLegs(tps), ids
}

// TestUploadLegFastest checks an upload takes the fastest leg, and a request the one of its class.
func TestUploadLegFastest(t *testing.T) {
	m, legs, ids := uploadPickMux(t)
	now := time.Now()
	require.Equal(t, -1, m.uploadLeg(legs), "no speed is known")
	for i, bps := range []float64{1.5e6, 2e6, 4e6} {
		m.uploadSpeeds.Load().note(ids[i], bps, now)
	}
	m.uploadPick.pickedAt = time.Time{}
	require.Equal(t, 2, m.uploadLeg(legs))
	m.uploadPick.pickedAt = time.Time{}
	m.uploadSpeeds.Load().note(ids[1], 4.5e6, now.Add(time.Second))
	require.Equal(t, 2, m.uploadLeg(legs), "a small gain moves no running upload")
	m.uploadBurst.at.Store(now.Add(-time.Second).UnixNano())
	m.uploadWriteStarts(500)
	require.Equal(t, -1, m.uploadLeg(legs), "a request after a pause is no upload")
}

// TestUploadLegTrial checks a leg of unknown speed is tried once, and left when it is slow.
func TestUploadLegTrial(t *testing.T) {
	m, legs, ids := uploadPickMux(t)
	s, now := m.uploadSpeeds.Load(), time.Now()
	s.note(ids[0], 3e6, now)
	s.note(ids[1], 2e6, now)
	require.Equal(t, 2, m.uploadLeg(legs))
	require.True(t, m.uploadPick.trial.Load())
	m.uploadPick.pickedAt = time.Time{}
	require.Equal(t, 2, m.uploadLeg(legs), "its speed is still unknown")
	s.note(ids[2], 1e6, now.Add(time.Second))
	m.uploadPick.pickedAt = time.Time{}
	require.Equal(t, 0, m.uploadLeg(legs))
	require.False(t, m.uploadPick.trial.Load())

	s = newLegUploadSpeeds()
	s.note(ids[0], 3e6, now)
	s.tried(ids[2], now)
	_, due := s.read(ids[2], now.Add(time.Minute))
	require.False(t, due, "a trial that showed nothing waits")
	_, due = s.read(ids[2], now.Add(legClassRetryWait+time.Second))
	require.True(t, due)
}

// TestUploadSpeedsShare checks the tunnels of a session know what each of them measured.
func TestUploadSpeedsShare(t *testing.T) {
	a, b := newRouteMux(logging.MustGetLogger("a"), true), newRouteMux(logging.MustGetLogger("b"), true)
	id, now, shared := uuid.New(), time.Now(), newLegUploadSpeeds()
	a.uploadSpeeds.Load().note(id, 2e6, now)
	for range 2 {
		a.uploadSpeedsShare(shared)
		b.uploadSpeedsShare(shared)
	}
	bps, _ := b.uploadSpeeds.Load().read(id, now)
	require.Equal(t, 2e6, bps)
}

// TestUploadHelperFull checks a slow leg holds no more than it delivers beside the fast one.
func TestUploadHelperFull(t *testing.T) {
	m, legs, ids := uploadPickMux(t)
	now := time.Now()
	m.uploadSpeeds.Load().note(ids[0], 4e6, now)
	m.uploadSpeeds.Load().note(ids[1], 1e6, now)
	m.tpSelector.SetECFState(make([]ecfLegState, 3))
	m.tpSelector.SetInflight([]int64{4e6, 9e5, 0})
	require.False(t, m.uploadHelperFull(legs, 1, 0), "the fast leg needs another second")
	m.tpSelector.SetInflight([]int64{4e6, 11e5, 0})
	require.True(t, m.uploadHelperFull(legs, 1, 0))
	m.tpSelector.SetInflight([]int64{0, 2e5, 0})
	require.False(t, m.uploadHelperFull(legs, 1, 0), "it may always hold two round trips")
	require.False(t, m.uploadHelperFull(legs, 2, 0), "a leg of unknown speed keeps its window")
	require.False(t, m.uploadHelperFull(legs, 0, 0))
}

// TestUploadHelperDelayed checks a helping leg whose last acks came late gets frames again once it
// has delivered them.
func TestUploadHelperDelayed(t *testing.T) {
	m, legs, _ := uploadPickMux(t)
	late := ecfLegState{rttMs: 900, rttMinMs: 150, cwndBytes: 1e6, ready: true}
	m.tpSelector.SetECFState([]ecfLegState{late, late, late})
	m.tpSelector.SetInflight([]int64{3e5, 3e5, 0})
	require.True(t, m.fanoutLegFull(legs, 0, 0))
	require.True(t, m.fanoutLegFull(legs, 1, 0))
	require.False(t, m.fanoutLegFull(legs, 2, 0))
}

// TestUploadHelperQueue checks the queue of a helping leg does not allow it to hold more.
func TestUploadHelperQueue(t *testing.T) {
	m, legs, _ := uploadPickMux(t)
	id := legs[1].tp.Entry.ID
	now := time.Now()
	m.uploadSpeeds.Load().note(legs[0].tp.Entry.ID, 4e6, now)
	m.uploadSpeeds.Load().note(id, 0.5e6, now)
	m.legE2EMu.Lock()
	m.legE2EByTp = map[uuid.UUID]float64{id: 1500}
	m.legE2EMu.Unlock()
	leg := ecfLegState{rttMs: 150, rttMinMs: 150, cwndBytes: 1e7, ready: true}
	m.tpSelector.SetECFState([]ecfLegState{leg, leg, leg})
	m.tpSelector.SetInflight([]int64{1e5, 3e5, 0})
	require.True(t, m.uploadHelperFull(legs, 1, 0))
	m.tpSelector.SetInflight([]int64{1e5, 1e5, 0})
	require.False(t, m.uploadHelperFull(legs, 1, 0))
}
