// Package router pkg/router/leg_direct_emu_test.go c2-net-routing
//
// A session beside a direct path, with the numbers of the live comparison of 2027-01-01.
package router

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/skycoin/skywire/pkg/cipher"
	"github.com/skycoin/skywire/pkg/logging"
	"github.com/skycoin/skywire/pkg/router/emu"
	"github.com/skycoin/skywire/pkg/routing"
	"github.com/skycoin/skywire/pkg/transport"
)

// emuDirect is a direct transport between the two visors that several groups may share.
type emuDirect struct {
	id     uuid.UUID
	conns  [2]*emu.Conn
	tps    [2]*transport.ManagedTransport
	peer   *emuHost
	routes atomic.Int64
}

func (h *emuHost) legDirectHops(local, remote cipher.PubKey) []routing.Hop {
	var out []routing.Hop
	for _, d := range h.directs {
		out = append(out, routing.Hop{TpID: d.id, From: local, To: remote})
	}
	return out
}

// legDirectDial sets up a route on a direct transport, as AddMuxRouteByHops does.
func (h *emuHost) legDirectDial(g *RouteGroup, hop routing.Hop) error {
	at := slices.IndexFunc(h.directs, func(d *emuDirect) bool { return d.id == hop.TpID })
	if at < 0 {
		return errors.New("no such direct transport")
	}
	d := h.directs[at]
	peer := d.peer.rehomeGroupFor(routing.NewRouteDescriptor(g.desc.DstPK(), g.desc.SrcPK(), g.desc.DstPort(), g.desc.SrcPort()))
	if peer == nil {
		return errors.New("no group at the exit")
	}
	base := routing.RouteID(50000 + 1000*at + 4*int(d.routes.Add(1))) //nolint:gosec // small
	for i, end := range []struct {
		rg *RouteGroup
		tp *transport.ManagedTransport
	}{{peer, d.tps[1]}, {g, d.tps[0]}} {
		own, far := base+routing.RouteID(2*i), base+routing.RouteID(2*(1-i)) //nolint:gosec // small
		desc := end.rg.desc
		fwd := routing.ForwardRule(DefaultRouteKeepAlive, own, far+1, d.id, desc.SrcPK(), desc.DstPK(), desc.SrcPort(), desc.DstPort())
		rvs := routing.ConsumeRule(DefaultRouteKeepAlive, own+1, desc.SrcPK(), desc.DstPK(), desc.SrcPort(), desc.DstPort())
		if err := errors.Join(end.rg.rt.SaveRule(fwd), end.rg.rt.SaveRule(rvs)); err != nil {
			return err
		}
		end.rg.appendRules(fwd, rvs, end.tp, "direct leg")
		end.rg.mu.Lock()
		end.rg.mux.markLegReady(len(end.rg.legs) - 1)
		end.rg.mu.Unlock()
	}
	g.recordLegRoute([]routing.Hop{hop}, nil)
	return nil
}

// emuDirectAdd opens a direct transport of 4 MB/s up between the two visors of shared.
func emuDirectAdd(t *testing.T, shared *emuShared, down int64, rtt time.Duration) *emuDirect {
	t.Helper()
	dst, src, _, _, _ := endpointsForTest(t)
	spec := directionLeg("direct", 4*emuMB, down, rtt)
	d := &emuDirect{id: uuid.New(), peer: shared.B}
	d.conns[0], d.conns[1] = emu.NewPair(emu.PairConfig{Name: "direct", AtoB: spec.Up, BtoA: spec.Down, APK: src, BPK: dst, Type: "emu"})
	stop := make(chan struct{})
	for i, host := range []*emuHost{shared.A, shared.B} {
		d.tps[i] = transport.NewManagedTransportForTest(d.conns[i])
		d.tps[i].Entry = transport.Entry{ID: d.id, Type: "emu"}
		d.tps[i].SetLatency(spec.LatencyMs)
		setRemoteForTest(d.tps[i], []cipher.PubKey{dst, src}[i])
		reader := &emuRig{stop: stop}
		go reader.serveLeg(&emuEnd{host: host, conns: []*emu.Conn{d.conns[i]}}, 0)
	}
	shared.A.directs = append(shared.A.directs, d)
	t.Cleanup(func() {
		close(stop)
		for i := range d.conns {
			_ = d.conns[i].Close() //nolint:errcheck // the test is over
			d.tps[i].CloseForTest()
		}
	})
	return d
}

// directSession is a session of k tunnels with a policy shape and standbys, all multihop:
// 150 to 200 ms, 5 MB/s down.
func directSession(t *testing.T, tunnels, standbys int, up int64, shape string) ([]*emuRig, *emuShared) {
	t.Helper()
	ml := logging.NewMasterLogger()
	ml.SetLevel(logging.PanicLevel)
	shared := newEmuShared(ml)
	rigs := make([]*emuRig, 0, tunnels+standbys)
	for i := range tunnels + standbys {
		r := newEmuRig(t, emuOpts{
			Legs:        []emuLegSpec{directionLeg(fmt.Sprintf("m%d", i), up, 5*emuMB, time.Duration(150+50*i/(tunnels+standbys))*time.Millisecond)},
			Directional: true, LegState: true, LegRehome: true, Shared: shared, RidBase: 20 * i,
			SrcPort: routing.Port(1 + 2*i), DstPort: routing.Port(2 + 2*i), //nolint:gosec // small
		})
		r.A.rg.SetAppName(shapeEmuApp)
		r.A.rg.SetTunnelRole(tunnelRoleStandby)
		if i < tunnels {
			r.A.rg.SetTunnelRole(tunnelRoleActive)
		}
		if shape != "" {
			r.A.rg.setSessionShape(shape)
		}
		rigs = append(rigs, r)
	}
	return rigs, shared
}

// directConverge ticks the arbiter until the session stops moving.
func directConverge(rigs []*emuRig) {
	now := time.Now()
	for range 20 {
		active, pool := shapeSession0(rigs)
		poolArbiterRound(active, pool, now, nil)
		now = now.Add(10 * time.Second)
		time.Sleep(10 * time.Millisecond)
	}
}

// directTick runs the arbiter at its own pace until the returned func is called.
func directTick(rigs []*emuRig) func() {
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(poolArbiterInterval)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case now := <-tick.C:
				active, pool := shapeSession0(rigs)
				poolArbiterRound(active, pool, now, nil)
			}
		}
	}()
	return func() { close(stop); <-done }
}

// directUneven changes what the multihop uploads get every 1.5 s, as the live paths did.
func directUneven(rigs []*emuRig) func() {
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		rates := []int64{3 * emuMB / 10, 5 * emuMB, 8 * emuMB / 10, 2 * emuMB}
		for n := 0; ; n++ {
			for i, r := range rigs {
				r.A.conns[0].Egress().RateSet(rates[(n+i)%len(rates)])
			}
			select {
			case <-stop:
				return
			case <-time.After(1500 * time.Millisecond):
			}
		}
	}()
	return func() { close(stop); <-done }
}

func directMedian(v []float64) float64 {
	slices.Sort(v)
	return v[len(v)/2]
}

func directSent(d *emuDirect, end int) uint64 { return d.conns[end].Egress().Stats().SentBytes }

// TestShapeGivesEachTunnelADirectLeg checks every tunnel ends with one multihop and one
// direct leg, spread over the direct transports, also when it held two multihop legs before.
func TestShapeGivesEachTunnelADirectLeg(t *testing.T) {
	rigs, shared := directSession(t, 4, 8, 5*emuMB, "4x2")
	directConverge(rigs)
	active, _ := shapeSession0(rigs)
	require.Equal(t, "4x2", shapeOf(rigs))
	for _, g := range active {
		direct, multihop := g.legClasses()
		require.Empty(t, direct, "no direct transport, so nothing changes")
		require.Len(t, multihop, 2)
	}

	first := emuDirectAdd(t, shared, 4*emuMB, 135*time.Millisecond)
	second := emuDirectAdd(t, shared, 4*emuMB, 136*time.Millisecond)
	directConverge(rigs)
	uses := map[uuid.UUID]int{}
	for _, g := range active {
		direct, multihop := g.legClasses()
		require.Len(t, direct, 1)
		require.Len(t, multihop, 1)
		uses[direct[0]]++
		require.Equal(t, multihop, legTpIDs(g)[:1], "the multihop leg is the first")
		require.Equal(t, multihop, activeLegIDs(g), "and carries the download")
	}
	require.Equal(t, map[uuid.UUID]int{first.id: 2, second.id: 2}, uses)
	dialed := first.routes.Load() + second.routes.Load()
	require.EqualValues(t, 4, dialed)
	directConverge(rigs)
	require.Equal(t, dialed, first.routes.Load()+second.routes.Load(), "and it stays so")
}

// TestShapeWithoutPolicyGetsNoDirectLeg checks a session without a policy shape, and one
// whose dial had a hop floor, never get a direct leg.
func TestShapeWithoutPolicyGetsNoDirectLeg(t *testing.T) {
	for _, shape := range []string{"", "2x2"} {
		rigs, shared := directSession(t, 2, 6, 5*emuMB, shape)
		d := emuDirectAdd(t, shared, 4*emuMB, 135*time.Millisecond)
		for _, r := range rigs {
			r.A.rg.legDirectRefuse(shape != "")
		}
		directConverge(rigs)
		require.Zero(t, d.routes.Load())
	}
}

// TestShapeGivesADirectTunnelAMultihopLeg checks a tunnel that was dialed direct, with one
// leg or two, ends with one direct and one multihop leg, and its download goes multihop.
func TestShapeGivesADirectTunnelAMultihopLeg(t *testing.T) {
	for legs := 1; legs <= 2; legs++ {
		rigs, shared := directSession(t, 0, 4, 5*emuMB, "1x2")
		leg := directionLeg("direct", 4*emuMB, 32*emuMB/10, 135*time.Millisecond)
		leg.Direct = true
		tunnel := newEmuRig(t, emuOpts{Legs: slices.Repeat([]emuLegSpec{leg}, legs), Directional: true, LegState: true,
			LegRehome: true, Shared: shared, RidBase: 400, SrcPort: 101, DstPort: 102})
		tunnel.A.rg.SetAppName(shapeEmuApp)
		tunnel.A.rg.SetTunnelRole(tunnelRoleActive)
		tunnel.A.rg.setSessionShape("1x2")
		directConverge(append(rigs, tunnel))
		direct, multihop := tunnel.A.rg.legClasses()
		require.Len(t, direct, 1)
		require.Len(t, multihop, 1)
		before := tunnel.B.conns[0].Egress().Stats().SentBytes
		require.True(t, tunnel.Transfer(emuDown, 4*emuMB, emuTimeout).HashOK)
		require.Less(t, tunnel.B.conns[0].Egress().Stats().SentBytes-before, uint64(emuMB))
	}
}

// TestEmuDirectSession checks uploads go direct and downloads multihop from the first
// transfer on, each at least as fast as the better path of its direction.
func TestEmuDirectSession(t *testing.T) {
	rigs, shared := directSession(t, 2, 4, 5*emuMB, "2x2")
	d := emuDirectAdd(t, shared, 32*emuMB/10, 135*time.Millisecond)
	directConverge(rigs)
	defer directUneven(rigs)()
	defer directTick(rigs)()
	time.Sleep(300 * time.Millisecond) // the first window service tick

	var up, down []float64
	for i := range 6 {
		rig := rigs[i%2]
		sentUp, sentDown := directSent(d, 0), directSent(d, 1)
		x := rig.Transfer(emuUp, 8*emuMB, emuTimeout)
		require.True(t, x.HashOK)
		t.Logf("upload %d %.2f MB/s", i, 8/x.Elapsed.Seconds())
		require.Greater(t, directSent(d, 0)-sentUp, uint64(7*emuMB), "upload %d goes direct", i)
		up = append(up, 8/x.Elapsed.Seconds())
		x = rig.Transfer(emuDown, 8*emuMB, emuTimeout)
		require.True(t, x.HashOK)
		require.Less(t, directSent(d, 1)-sentDown, uint64(emuMB), "download %d goes multihop", i)
		down = append(down, 8/x.Elapsed.Seconds())
	}
	t.Logf("up %.2f down %.2f", up, down)
	require.Greater(t, directMedian(up), 3.2, "the direct path alone gives 4 MB/s without the ramp-up")
	require.Greater(t, directMedian(down), 3.4, "the direct path alone gives 3.2 MB/s at most")
	for _, r := range rigs[:2] {
		require.LessOrEqual(t, len(directionMoves(r)), 1, "only the default, no trial")
	}
}

// TestEmuDirectCollapse checks uploads leave a direct path that got slow, and the second
// tunnel does not go back to it.
func TestEmuDirectCollapse(t *testing.T) {
	rigs, shared := directSession(t, 2, 4, 4*emuMB, "2x2")
	d := emuDirectAdd(t, shared, 32*emuMB/10, 135*time.Millisecond)
	directConverge(rigs)
	defer directTick(rigs)()
	require.True(t, rigs[0].Transfer(emuUp, 8*emuMB, emuTimeout).HashOK)
	d.conns[0].Egress().RateSet(emuMB / 2)
	for i := range 4 {
		x := rigs[i%2].Transfer(emuUp, 12*emuMB, emuTimeout)
		require.True(t, x.HashOK)
		t.Logf("tunnel %d %.2f MB/s %v", i%2, 12/x.Elapsed.Seconds(), len(directionMoves(rigs[i%2])))
		require.Less(t, x.Elapsed, 12*time.Second, "the direct path alone needs 24 s")
	}
}

// TestEmuDirectUploadsTogether checks tunnels that upload at once over one direct path do
// not take each other for a slow leg.
func TestEmuDirectUploadsTogether(t *testing.T) {
	rigs, shared := directSession(t, 4, 4, emuMB/2, "4x2")
	d := emuDirectAdd(t, shared, 32*emuMB/10, 135*time.Millisecond)
	directConverge(rigs)
	defer directTick(rigs)()
	require.True(t, rigs[0].Transfer(emuUp, 8*emuMB, emuTimeout).HashOK, "the session knows 4 MB/s")
	sent := directSent(d, 0)
	start := time.Now()
	var wg sync.WaitGroup
	for _, r := range rigs[:4] {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if x := r.Transfer(emuUp, 7*emuMB, emuTimeout); !x.HashOK {
				t.Errorf("upload: %v", x.Err)
			}
		}()
	}
	wg.Wait()
	moves := 0
	for _, r := range rigs[:4] {
		moves += len(directionMoves(r))
		for _, e := range directionMoves(r) {
			t.Logf("%s %s", e.At.Format("05.000"), e.Reason)
		}
	}
	t.Logf("28 MB in %.1f s, %d moves", time.Since(start).Seconds(), moves)
	require.LessOrEqual(t, moves, 4, "only the default of each tunnel")
	require.Greater(t, directSent(d, 0)-sent, uint64(27*emuMB))
	require.Less(t, time.Since(start), 11*time.Second)
}
