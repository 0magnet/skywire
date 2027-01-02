// Package router pkg/router/leg_download_crawl_test.go c2-net-routing
package router

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// TestEmuDownloadLeavesCrawlingLeg checks a download of 0.8 MB/s with pauses, which restart the
// measurement of its leg, beside a fast one, which makes the session look healthy.
func TestEmuDownloadLeavesCrawlingLeg(t *testing.T) {
	rigs, shared := directSession(t, 2, 4, 5*emuMB, "2x2")
	emuDirectAdd(t, shared, 4*emuMB, 135*time.Millisecond)
	directConverge(rigs)
	for _, r := range rigs { // the converging ran ahead of the clock
		r.A.rg.direction.mu.Lock()
		r.A.rg.direction.download = downloadPlacement{}
		r.A.rg.direction.mu.Unlock()
	}
	defer directTick(rigs)()
	for range 2 {
		for _, r := range rigs[:2] {
			require.True(t, r.Transfer(emuDown, 10*emuMB, emuTimeout).HashOK)
			time.Sleep(2200 * time.Millisecond)
		}
	}
	slow := rigs[0]
	require.Equal(t, slow.ids[0], legTpIDs(slow.A.rg)[0])
	require.False(t, slow.A.rg.mux.downloadWantsDirect())
	moves := len(directionMoves(slow))
	beside, down := make(chan *emuTransfer, 1), make(chan *emuTransfer, 1)
	go func() { beside <- rigs[1].Transfer(emuDown, 80*emuMB, 2*emuTimeout) }()
	go func() { down <- slow.Transfer(emuDown, 16*emuMB, 2*emuTimeout) }()
	time.Sleep(time.Second)
	slow.B.conns[0].Egress().RateSet(14 * emuMB / 10)
	paused := time.NewTicker(600 * time.Millisecond)
	defer paused.Stop()
	var x *emuTransfer
	for x == nil {
		select {
		case x = <-down:
		case <-paused.C:
			slow.B.conns[0].Egress().Pause(400 * time.Millisecond)
		}
	}
	t.Logf("%.1f s, %v", x.Elapsed.Seconds(), directionMoves(slow)[moves:])
	require.True(t, x.HashOK)
	require.True(t, (<-beside).HashOK)
	require.Less(t, x.Elapsed, 12*time.Second, "the slow leg alone takes 17 s")
}

// crawlTicks lets a download run for some ticks, in which each leg would give the speeds.
func crawlTicks(v *downloadView, now *time.Time, ticks int, bps [2]float64) (moves int) {
	d := &v.g.direction
	for range ticks {
		*now = now.Add(time.Second)
		at := classIndex(d.class.direct)
		v.bps, v.crawl, v.carrying, v.moved = bps[at], 0, bps[at] >= 262144, [2]uint64{}
		v.moved[at] = uint64(bps[at])
		d.download.windowAt = *now
		views := []downloadView{*v}
		downloadCrawlLook(views, *now)
		*v = views[0]
		if _, due := d.downloadClassStep(*now, v, 0, 0, false); due {
			d.class.direct, d.class.movedAt = !d.class.direct, *now
			moves++
		}
	}
	return moves
}

func crawlView(now time.Time, known ...float64) *downloadView {
	v := &downloadView{g: &RouteGroup{}, legs: [2]uuid.UUID{uuid.New(), uuid.New()}}
	for i, bps := range known {
		v.g.direction.speedsLocked(now).rateNote(v.legs[i], bps, false, now)
	}
	return v
}

// TestDownloadCrawlSlowServer checks a server that sends slowly does not make a leg look slow.
// The download moves once, and the next fast one is where it was.
func TestDownloadCrawlSlowServer(t *testing.T) {
	now := time.Unix(1000, 0)
	v := crawlView(now, 6e6, 4e6)
	require.Equal(t, 1, crawlTicks(v, &now, 120, [2]float64{3e5, 3e5}))
	speeds := v.g.direction.speedsLocked(now)
	for i, want := range []float64{6e6, 4e6} {
		got, _ := speeds.rateRead(v.legs[i], 0)
		require.InDelta(t, want, got, 1)
	}
	require.Equal(t, 1, crawlTicks(v, &now, 10, [2]float64{}), "it goes back when the download is over")
	require.False(t, v.g.direction.class.direct)
	require.Zero(t, crawlTicks(v, &now, 30, [2]float64{3e5, 3e5}), "the next slow one does not move at all")
}

// TestDownloadCrawlSlowLeg checks the speed of the leg is noted, and nothing goes back to it.
func TestDownloadCrawlSlowLeg(t *testing.T) {
	now := time.Unix(1000, 0)
	v := crawlView(now, 6e6, 4e6)
	require.Equal(t, 1, crawlTicks(v, &now, 6, [2]float64{8e5, 4e6}))
	require.True(t, v.g.direction.class.direct)
	got, _ := v.g.direction.speedsLocked(now).rateRead(v.legs[0], 0)
	require.InDelta(t, 8e5, got, 1)
	require.Zero(t, crawlTicks(v, &now, 10, [2]float64{8e5, 4e6})+crawlTicks(v, &now, 60, [2]float64{}))
}

// TestDownloadCrawlInTrial checks a leg that crawls in its trial does not keep the download.
func TestDownloadCrawlInTrial(t *testing.T) {
	now := time.Unix(1000, 0)
	v := crawlView(now, 5e6)
	v.g.direction.class.direct, v.g.direction.class.trial, v.g.direction.class.movedAt = true, true, now
	require.Equal(t, 1, crawlTicks(v, &now, 8, [2]float64{5e6, 3e5}))
	require.False(t, v.g.direction.class.direct)
}

// TestLegCrawlBeside checks tunnels that share a full line are not taken for crawling ones, and
// one that is far behind the others is.
func TestLegCrawlBeside(t *testing.T) {
	crawl := func(beside ...float64) (bps float64) {
		c, leg, now := legCrawl{}, uuid.New(), time.Unix(1000, 0)
		for range 2 * legCrawlWindows {
			now = now.Add(time.Second)
			bps = max(bps, c.next(leg, now, 1e6, 6e6, 65536, beside))
		}
		return bps
	}
	require.Zero(t, crawl(1.2e6, 1e6, 1.1e6))
	require.InDelta(t, 1e6, crawl(5e6, 4e6, 5e6), 1)
	require.InDelta(t, 1e6, crawl(), 1)
}
