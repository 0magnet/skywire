// Package router pkg/router/leg_send_retx.go c2-net-routing
//
// Retransmits of an upload use the queues of its legs, so the reader of the acks never blocks.
package router

import (
	"slices"
	"sync"

	"github.com/skycoin/skywire/pkg/routing"
)

// legRetransmits are the sequences that wait for room on a leg, without duplicates.
type legRetransmits struct {
	mu      sync.Mutex
	seqs    []uint32 // in order, as the peer waits for the lowest
	running bool
}

// add takes the sequences. start tells the caller to run the sender.
func (q *legRetransmits) add(seqs []uint32) (start bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, seq := range seqs {
		if i, known := slices.BinarySearch(q.seqs, seq); !known {
			q.seqs = slices.Insert(q.seqs, i, seq)
		}
	}
	start = !q.running && len(q.seqs) > 0
	q.running = q.running || start
	return start
}

// next is the lowest sequence, and done removes it. Without one the sender ends.
func (q *legRetransmits) next() (seq uint32, ok bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.seqs) == 0 {
		q.running, q.seqs = false, nil
		return 0, false
	}
	return q.seqs[0], true
}

func (q *legRetransmits) done(seq uint32) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if i, known := slices.BinarySearch(q.seqs, seq); known {
		q.seqs = slices.Delete(q.seqs, i, i+1)
	}
}

func (q *legRetransmits) waiting() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.seqs) > 0
}

// retxQueued hands the sequences to the sender of retransmits, on a group whose legs have
// queues.
func (rg *RouteGroup) retxQueued(seqs []uint32) bool {
	rg.mu.Lock()
	legs := len(rg.legs)
	queued := legs > 1 && rg.legSendQueued(rg.mux.legAt(0), legs)
	rg.mu.Unlock()
	if queued && rg.mux.retransmits.add(seqs) {
		go rg.retxLoop()
	}
	return queued
}

// retxLoop ends with the last sequence. What the peer acked meanwhile is not sent.
func (rg *RouteGroup) retxLoop() {
	q := &rg.mux.retransmits
	for {
		seq, ok := q.next()
		if !ok {
			return
		}
		if !rg.isClosed() && !rg.retxPush(seq) {
			if rg.legRoomWait(nil) == nil {
				continue
			}
		}
		q.done(seq)
	}
}

// retxPush gives seq to a leg, or reports false when that one is full.
func (rg *RouteGroup) retxPush(seq uint32) bool {
	payload := rg.mux.getRetxPayload(seq)
	if payload == nil {
		return true
	}
	tried := rg.mux.retxBuf.TriedTps(seq)
	rg.mu.Lock()
	tp, rule, leg, untried, err := rg.nextRetxTransportUntried(tried)
	rg.mu.Unlock()
	if err != nil || leg == nil || tp == nil {
		rg.mux.retxSendErrors.Add(1)
		return true // a later ack asks for it again
	}
	if rg.mux.retxBuf.QueuedOn(seq, tp.Entry.ID) {
		return true // it did not leave yet, so a second one brings nothing
	}
	if !leg.queue.reserve(len(payload)) {
		return false
	}
	packet, err := routing.MakeSequencedDataPacket(rule.NextRouteID(), seq, payload)
	if err != nil {
		leg.queue.release(len(payload))
		rg.mux.retxSendErrors.Add(1)
		return true
	}
	if !untried {
		rg.mux.retxBuf.RetxCycleRestart(seq)
	}
	rg.mux.retxBuf.Copied(seq, tp.Entry.ID)
	rg.mux.retxBuf.Queued(seq)
	if leg.queue.push(legFrame{packet: packet, tp: tp, ruleID: rule.KeyRouteID(), seq: seq, room: len(payload), again: true}) {
		go rg.legSendLoop(leg)
	}
	return true
}
