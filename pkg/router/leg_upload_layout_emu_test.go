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

// TestEmuUploadUsesTheFasterLeg checks an upload takes the other leg when the one it is on is
// slow, in every layout of a tunnel.
func TestEmuUploadUsesTheFasterLeg(t *testing.T) {
	for _, adaptive := range []bool{false, true} {
		for _, slowDirect := range []bool{false, true} {
			for _, flipped := range []bool{false, true} {
				for _, path := range []float64{208, 450} {
					t.Run(fmt.Sprintf("adaptive %v slow direct %v flipped %v path %v", adaptive, slowDirect, flipped, path), func(t *testing.T) {
						t.Parallel()
						slow := tcpLeg("slow", slowDirect, emuMB/4, tcpThresholdHigh, 160*time.Millisecond)
						fast := tcpLeg("fast", !slowDirect, 2*emuMB, tcpThresholdHigh, time.Duration(path)*time.Millisecond)
						slow.Up.QueueBytes, fast.Up.QueueBytes = 256*1024, 256*1024
						rig := newEmuRig(t, emuOpts{Legs: []emuLegSpec{slow, fast}, Directional: true, LegState: true, HolRetx: true})
						if adaptive {
							directionShape(t, rig, false)
							// The exit tells it of a leg that was just dialed, as its own copy starts parked.
							rig.B.rg.sendLegStateByID(rig.ids[1], true)
							time.Sleep(time.Second)
						}
						rig.writeBytes = 32 * 1024
						pathLatencySet(rig, 0, 160)
						pathLatencySet(rig, 1, path)
						rig.A.rg.mux.setFlipped(flipped)
						x := rig.Transfer(emuUp, 8*emuMB, 4*emuTimeout)
						require.NoError(t, x.Err)
						require.True(t, x.HashOK)
						legs := rig.A.rg.mux.snapshotLegs()
						speed := 8 / x.Elapsed.Seconds()
						t.Logf("%.2f MB/s, slow leg %.1f MB, fast leg %.1f MB", speed, float64(legs[0].SentBytes)/emuMB, float64(legs[1].SentBytes)/emuMB)
						require.Greater(t, speed, 0.8, "the slow leg alone gives 0.25")
					})
				}
			}
		}
	}
}

// TestEmuDownloadBesideStuckUpload checks a download goes on while the leg of its acks holds
// seconds of an upload.
func TestEmuDownloadBesideStuckUpload(t *testing.T) {
	for _, adaptive := range []bool{false, true} {
		t.Run(map[bool]string{false: "none", true: "adaptive"}[adaptive], func(t *testing.T) {
			t.Parallel()
			rig := deepRig(t, adaptive, 15*emuMB/10, emuMB)
			pathLatencySet(rig, 0, 140)
			pathLatencySet(rig, 1, 180)
			require.True(t, rig.Transfer(emuUp, 4*emuMB, emuTimeout).HashOK)
			rig.A.conns[0].Egress().RateSet(emuMB / 20)
			up := make(chan *emuTransfer, 1)
			go func() { up <- rig.Transfer(emuUp, 8*emuMB, 4*emuTimeout) }()
			time.Sleep(700 * time.Millisecond)
			down := rig.Transfer(emuDown, 10*emuMB, 4*emuTimeout)
			require.True(t, down.HashOK)
			u := <-up
			require.True(t, u.HashOK)
			t.Logf("down %.1f s, up %.1f s", down.Elapsed.Seconds(), u.Elapsed.Seconds())
			require.Less(t, down.Elapsed, 7*time.Second)
		})
	}
}
