// Package router pkg/router/leg_send_queue_test.go c2-net-routing
package router

import (
	"bytes"
	"errors"
	"io"
	"math/rand"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func queueRig(t *testing.T, bps int64) *emuRig {
	t.Helper()
	leg := func(name string) emuLegSpec {
		l := directionLeg(name, bps, 4*emuMB, 20*time.Millisecond)
		l.Up.QueueBytes = 1
		return l
	}
	return newEmuRig(t, emuOpts{Legs: []emuLegSpec{leg("a"), leg("b")}, Directional: true, LegState: true})
}

// TestLegSendQueueBound checks blocked legs hold no more than the limit and one frame, and
// that the write then ends at its deadline.
func TestLegSendQueueBound(t *testing.T) {
	rig := queueRig(t, 1024)
	rg := rig.A.rg
	require.NoError(t, rg.SetWriteDeadline(time.Now().Add(1500*time.Millisecond)))
	started := time.Now()
	n, err := rg.Write(make([]byte, 4*emuMB))
	var timeout interface{ Timeout() bool }
	require.True(t, errors.As(err, &timeout) && timeout.Timeout(), "%v", err)
	require.Less(t, time.Since(started), 3*time.Second)
	require.LessOrEqual(t, n, 2*(legSendQueueBytes+2*64*1024), "each link holds one more frame")
	for i := range 2 {
		require.LessOrEqual(t, rg.mux.legAt(i).queue.bytes, legSendQueueBytes+64*1024)
	}
	require.NoError(t, rg.SetWriteDeadline(time.Time{}))
}

// TestLegSendQueueClose checks a close right after a write does not lose what the legs hold.
func TestLegSendQueueClose(t *testing.T) {
	rig := queueRig(t, emuMB)
	sent := make([]byte, 96*1024)
	rand.New(rand.NewSource(1)).Read(sent) //nolint:errcheck,gosec
	read := make(chan []byte, 1)
	go func() {
		got, _ := io.ReadAll(rig.B.rg) //nolint:errcheck // the bytes tell
		read <- got
	}()
	_, err := rig.A.rg.Write(sent)
	require.NoError(t, err)
	require.NoError(t, rig.A.rg.Close())
	select {
	case got := <-read:
		require.True(t, bytes.Equal(sent, got), "%d of %d bytes", len(got), len(sent))
	case <-time.After(10 * time.Second):
		t.Fatal("the peer did not see the close")
	}
}

// TestLegSendQueueLegFails checks the frames of a leg that goes away reach the peer, and that
// a group without any leg left fails its next write.
func TestLegSendQueueLegFails(t *testing.T) {
	rig := queueRig(t, 4*emuMB)
	done := make(chan *emuTransfer, 1)
	go func() { done <- rig.Transfer(emuUp, 16*emuMB, emuTimeout) }()
	time.Sleep(time.Second)
	rig.A.tps[1].CloseForTest()
	x := <-done
	require.NoError(t, x.Err)
	require.True(t, x.HashOK)
	rig.A.tps[0].CloseForTest()
	require.Eventually(t, func() bool {
		_, err := rig.A.rg.Write(make([]byte, 1024))
		return err != nil
	}, 5*time.Second, 10*time.Millisecond)
}

// TestLegSendQueueOrder checks frames of a leg leave in order and the queue empties.
func TestLegSendQueueOrder(t *testing.T) {
	var q legSendQueue
	<-q.drained()
	require.True(t, q.reserve(legSendQueueBytes-1))
	require.True(t, q.reserve(10), "the frame that passes the limit")
	require.False(t, q.reserve(1))
	require.True(t, q.push(legFrame{seq: 1}))
	require.False(t, q.push(legFrame{seq: 2}), "one sender")
	empty := q.drained()
	for want := range uint32(2) {
		f, ok := q.take()
		require.True(t, ok)
		require.Equal(t, want+1, f.seq)
	}
	require.True(t, q.release(10), "there is room again")
	require.False(t, q.release(legSendQueueBytes-1))
	<-empty
	require.True(t, q.stop())
}

// TestLegSendRetransmitDoesNotBlock checks the reader of the acks goes on while every leg is
// full, and that what the peer acks meanwhile is not sent again.
func TestLegSendRetransmitDoesNotBlock(t *testing.T) {
	rig := queueRig(t, 1024)
	rg := rig.A.rg
	require.NoError(t, rg.SetWriteDeadline(time.Now().Add(500*time.Millisecond)))
	_, err := rg.Write(make([]byte, 4*emuMB))
	require.Error(t, err)
	held := rg.mux.heldRetxSeqs()
	require.NotEmpty(t, held)
	require.NoError(t, rg.SetWriteDeadline(time.Time{}))

	started := time.Now()
	require.NoError(t, rg.resendSeqs(held))
	require.NoError(t, rg.resendSeqs(held))
	require.Less(t, time.Since(started), 100*time.Millisecond)
	require.LessOrEqual(t, len(rg.mux.retransmits.seqs), len(held), "no duplicates")

	rg.mux.retxBuf.ProcessSACK(held[len(held)-1], nil, time.Hour)
	for i := range 2 {
		rig.A.conns[i].Egress().RateSet(0)
	}
	require.Eventually(t, func() bool { return !rg.mux.retransmits.waiting() }, 5*time.Second, 10*time.Millisecond)
	require.LessOrEqual(t, rg.mux.retransmitsAt(0)+rg.mux.retransmitsAt(1), uint64(2), "what was under way before the ack")
}
