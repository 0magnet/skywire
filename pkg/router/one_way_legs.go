// Package router pkg/router/one_way_legs.go c2-net-routing
//
// A policy shape of three or more legs gives each direction its own leg and keeps the rest spare.
package router

import (
	"github.com/google/uuid"

	"github.com/skycoin/skywire/pkg/cipher"
)

// oneWayMinLegs is an upload leg, a download leg and a spare for either.
const oneWayMinLegs = 3

// keepOneWayLegs turns one-way legs on or off for the width the shape in force gives each
// tunnel, and keeps one active leg per class. The exit stripes downloads over active legs.
func (rg *RouteGroup) keepOneWayLegs(width int) {
	if rg.mux == nil {
		return
	}
	on := width >= oneWayMinLegs && rg.policyShape() != "" && rg.mux.isDirectional()
	was := rg.mux.oneWay.Swap(on)
	if !on && !was {
		return
	}
	promote, park := rg.oneWayLegMoves(on)
	for _, id := range promote {
		rg.promoteLegAdaptive(id, "session shape: this leg carries one direction")
	}
	for _, id := range park {
		rg.parkSpareLeg(id)
	}
}

// oneWayLegMoves lists the legs to promote and to park. With on false every leg but the
// first is parked.
func (rg *RouteGroup) oneWayLegMoves(on bool) (promote, park []uuid.UUID) {
	rg.mu.Lock()
	defer rg.mu.Unlock()
	active := map[bool]bool{} // by class, true is direct
	type spare struct {
		id  uuid.UUID
		lat float64
	}
	best := map[bool]spare{}
	for i, lg := range rg.legs {
		if lg.tp == nil || lg.tp.Closed() {
			continue
		}
		id, direct := lg.tp.Entry.ID, rg.mux.legIsDirectTp(lg.tp)
		if !rg.mux.isLegStandby(i) {
			if i > 0 && (!on || active[direct]) {
				park = append(park, id)
				continue
			}
			active[direct] = true
			continue
		}
		if !rg.mux.legSelectableIgnoringStandby(i) {
			continue
		}
		lat := rg.legEndToEndLatencyMs(id)
		if b, ok := best[direct]; !ok || (lat > 0 && (b.lat <= 0 || lat < b.lat)) {
			best[direct] = spare{id: id, lat: lat}
		}
	}
	if on {
		for direct, s := range best {
			if !active[direct] {
				promote = append(promote, s.id)
			}
		}
	}
	return promote, park
}

// oneWayDownloadLeg is the leg the exit sends on, or 0, which it always holds active. It
// prefers the class this end does not send on, as selectByDirection does.
func (m *routeMux) oneWayDownloadLeg(legs []groupLeg, wantDirect bool, dst, src cipher.PubKey) int {
	for _, usable := range []func(int) bool{m.legReadyAt, m.legSelectableIgnoringStandby} {
		for idx := range legs {
			tp := legs[idx].tp
			if tp != nil && !tp.Closed() && legIsDirect(tp, dst, src) != wantDirect && usable(idx) {
				return idx
			}
		}
	}
	return 0
}

// oneWayUploadCandidates are the legs the upload may take without sharing the download's.
// A spare needs no promotion, which would make the exit stripe downloads over it.
func (m *routeMux) oneWayUploadCandidates(legs []groupLeg, wantDirect bool, dst, src cipher.PubKey) []int {
	download := m.oneWayDownloadLeg(legs, wantDirect, dst, src)
	class := func(idx int) bool { return legIsDirect(legs[idx].tp, dst, src) == wantDirect }
	for _, match := range []func(int) bool{
		func(idx int) bool { return class(idx) && m.legReadyAt(idx) },
		class,
		func(int) bool { return true },
	} {
		var cand []int
		for idx := range legs {
			tp := legs[idx].tp
			if idx != download && tp != nil && !tp.Closed() && m.legSelectableIgnoringStandby(idx) && match(idx) {
				cand = append(cand, idx)
			}
		}
		if len(cand) > 0 {
			return cand
		}
	}
	return nil
}

// forwardLegUsable reports whether the upload may stay on leg idx. One-way legs upload on
// a leg that is standby for the exit.
func (m *routeMux) forwardLegUsable(idx int) bool {
	if m.oneWay.Load() {
		return m.legSelectableIgnoringStandby(idx)
	}
	return m.legReadyAt(idx)
}
