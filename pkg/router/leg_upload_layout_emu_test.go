// Package router pkg/router/leg_upload_layout_emu_test.go c2-net-routing
package router

import (
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// pathLatencySet sets the latency of a whole path on the client, which the pings of the group
// measure on a live tunnel.
func pathLatencySet(rig *emuRig, leg int, ms float64) {
	rg, id := rig.A.rg, rig.ids[leg]
	rg.legLivenessMu.Lock()
	if rg.legE2ELatency == nil {
		rg.legE2ELatency = make(map[uuid.UUID]float64)
	}
	rg.legE2ELatency[id] = ms
	rg.legLivenessMu.Unlock()
	rg.mux.setLegE2ERTT(id, ms)
}

// TestEmuUploadRetransmitsOnce checks an upload does not send a frame again while the copy before
// it still waits in a deep socket.
func TestEmuUploadRetransmitsOnce(t *testing.T) {
	for _, flipped := range []bool{false, true} {
		t.Run(fmt.Sprintf("flipped %v", flipped), func(t *testing.T) {
			t.Parallel()
			direct := tcpLeg("direct", true, 4*emuMB, tcpThresholdHigh, 190*time.Millisecond)
			multihop := tcpLeg("multihop", false, 65*emuMB/100, tcpThresholdHigh, 340*time.Millisecond)
			direct.Up.QueueBytes, multihop.Up.QueueBytes = 2*emuMB, 2*emuMB
			rig := newEmuRig(t, emuOpts{Legs: []emuLegSpec{direct, multihop}, Directional: true, LegState: true, HolRetx: true})
			directionShape(t, rig, false)
			rig.writeBytes = 32 * 1024
			rig.A.tps[1].SetLatency(61) // its first hop alone
			pathLatencySet(rig, 0, 250)
			pathLatencySet(rig, 1, 343)
			require.True(t, rig.Transfer(emuUp, 4*emuMB, emuTimeout).HashOK)
			rig.A.rg.mux.setFlipped(flipped)
			rig.A.conns[0].Egress().RateSet(emuMB / 20)
			before := rig.sentBytes()
			x := rig.Transfer(emuUp, 8*emuMB, 4*emuTimeout)
			require.NoError(t, x.Err)
			sent := float64(rig.sentBytes()-before) / (8 * emuMB)
			m := rig.A.rg.mux
			t.Logf("%.1f s, sent %.2f of the payload, asked by ack %d, by hole %d", x.Elapsed.Seconds(), sent, m.retxReqSACK.Load(), m.retxReqHOL.Load())
			require.True(t, x.HashOK)
			require.Less(t, sent, 1.5)
		})
	}
}

// sentBytes is what the client wrote on all legs.
func (r *emuRig) sentBytes() (n uint64) {
	for _, s := range r.A.rg.mux.snapshotLegs() {
		n += s.SentBytes
	}
	return n
}
