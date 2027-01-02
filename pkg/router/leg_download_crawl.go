// Package router pkg/router/leg_download_crawl.go c2-net-routing
//
// Moves a running download off a far slower leg, if the other one proves that the leg is slow.
package router

import (
	"time"

	"github.com/google/uuid"

	"github.com/skycoin/skywire/pkg/router/routersettings"
)

const (
	// legCrawlRatio is how many times slower than known a crawling leg is.
	legCrawlRatio = 3.0
	// legCrawlWindows is for how many looks a download has to crawl, and how many the other
	// leg gets to do better.
	legCrawlWindows = 3
	// legCrawlPauses is how many looks without a download end it.
	legCrawlPauses = 4
)

// legCrawl follows one download. Guarded by legDirection.mu.
type legCrawl struct {
	leg            uuid.UUID
	windowAt       time.Time
	windows, pause int
	level          float64 // the best of these windows
	// left is the leg that the download moved away from, until the other one is compared.
	left    uuid.UUID
	gained  uint64 // payload of the other leg since startAt
	startAt time.Time
	looks   int
	settled bool // compared, so the download stays where it is
	quietAt time.Time
}

// next takes the last window of the download on leg, and returns the speed of a leg that crawls
// or 0. known is what the leg gives at other times, and beside what the other tunnels get now.
func (c *legCrawl) next(leg uuid.UUID, windowAt time.Time, bps, known, floor float64, beside []float64) float64 {
	if leg != c.leg {
		c.leg, c.windowAt, c.windows, c.pause, c.level = leg, windowAt, 0, 0, 0
		return 0
	}
	if windowAt.Equal(c.windowAt) {
		return 0
	}
	c.windowAt = windowAt
	if bps < floor {
		if c.pause++; c.pause >= legCrawlPauses {
			c.windows, c.level, c.settled = 0, 0, false
		}
		return 0
	}
	c.pause = 0
	total, most := bps, 0.0
	for _, other := range beside {
		total, most = total+other, max(most, other)
	}
	// Tunnels that share a full line are all slower, and then none is far behind the others.
	shared := legSpeedCollapse*total >= known && most < legCrawlRatio*bps
	if known <= 0 || legCrawlRatio*bps >= known || shared {
		c.windows, c.level = 0, 0
		return 0
	}
	c.windows, c.level = c.windows+1, max(c.level, bps)
	if c.windows < legCrawlWindows || c.settled || windowAt.Before(c.quietAt) {
		return 0
	}
	return c.level
}

// leave starts the comparison with the other leg.
func (c *legCrawl) leave(leg uuid.UUID) {
	c.left, c.gained, c.startAt, c.looks = leg, 0, time.Time{}, 0
}

// compare adds what the other leg delivered since the last tick. It reports whether the leg
// that the download left was the slow part, once that is known.
func (c *legCrawl) compare(moved uint64, now time.Time) (slow, known bool) {
	if c.startAt.IsZero() {
		c.startAt = now // the first tick is from before the exit has heard of it
		return false, false
	}
	c.gained += moved
	c.looks++
	bps := float64(c.gained) / now.Sub(c.startAt).Seconds()
	slow = bps >= legSpeedGain*c.level
	if c.looks < legCrawlWindows && bps < legSpeedCollapse*c.level {
		return false, false
	}
	if !slow {
		c.quietAt = now.Add(legClassRetryWait)
	}
	c.left, c.settled = uuid.Nil, true
	return slow, true
}

// downloadCrawlLook sets the speed of the views whose download crawls, and notes the speed of
// a leg once the other one has shown that it was the slow part.
func downloadCrawlLook(views []downloadView, now time.Time) {
	for i := range views {
		v := &views[i]
		if v.legs[0] == uuid.Nil || v.legs[1] == uuid.Nil {
			continue
		}
		var beside []float64
		for j := range views {
			if j != i && views[j].carrying {
				beside = append(beside, views[j].bps)
			}
		}
		d := &v.g.direction
		d.mu.Lock()
		c, speeds := &d.class.crawl, d.speedsLocked(now)
		if left := c.left; left != uuid.Nil {
			if slow, _ := c.compare(v.moved[classIndex(d.class.direct)], now); slow {
				speeds.rateCrawl(left, c.level, now)
				speeds.rateLost(left, now)
			}
			d.mu.Unlock()
			continue
		}
		known, _ := speeds.rateRead(v.current(), 0)
		if d.class.trial {
			other, _ := speeds.rateRead(v.other(), 0)
			known = max(known, other) // a leg that crawls in its trial may never show a speed
		}
		v.crawl = c.next(v.current(), d.download.windowAt, v.bps, known,
			float64(v.g.knInt(routersettings.PoolLoadMinBps))/legCrawlRatio, beside)
		d.mu.Unlock()
	}
}

// rateCrawl sets the speed of a leg to what a crawling download got. The mean with the speed
// of before would still look fast.
func (s *legSpeeds) rateCrawl(id uuid.UUID, bps float64, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.rates[id]
	if r == nil {
		r = &legRate{}
		s.rates[id] = r
	}
	r.bps, r.at = bps, now
}
