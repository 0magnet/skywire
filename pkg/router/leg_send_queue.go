// Package router pkg/router/leg_send_queue.go c2-net-routing
//
// Gives each leg of an upload a short send queue, so a leg that blocks does not stop the writer.
package router

import (
	"context"
	"io"
	"sync"
	"time"

	"github.com/skycoin/skywire/pkg/router/routersettings"
	"github.com/skycoin/skywire/pkg/routing"
	"github.com/skycoin/skywire/pkg/transport"
)

const (
	// legSendQueueBytes makes a leg full, the frame being written included. The frame that
	// reaches it may pass it, so a leg holds at most this plus one frame of 64 KB.
	legSendQueueBytes = 64 * 1024
	// legSendIdle is how long the goroutine of a leg waits for the next frame.
	legSendIdle = 5 * time.Second
)

// legFrame is a data frame that waits for its leg.
type legFrame struct {
	packet routing.Packet
	tp     *transport.ManagedTransport
	ruleID routing.RouteID
	seq    uint32
	room   int  // what was reserved for it
	again  bool // a retransmit
}

// legSendQueue keeps the frames of a leg in order. The zero value is ready for use.
type legSendQueue struct {
	mu      sync.Mutex
	frames  []legFrame
	bytes   int // reserved, waiting or being written
	running bool
	wake    chan struct{}
	empty   chan struct{} // closed when bytes gets to zero, nil when nobody waits
}

// reserve takes room for n bytes unless the leg is full.
func (q *legSendQueue) reserve(n int) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.bytes >= legSendQueueBytes {
		return false
	}
	q.bytes += n
	return true
}

// release gives back room, and reports whether the leg was full until now.
func (q *legSendQueue) release(n int) (reopened bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	before := q.bytes
	q.bytes -= n
	if q.bytes == 0 && q.empty != nil {
		close(q.empty)
		q.empty = nil
	}
	return before >= legSendQueueBytes && q.bytes < legSendQueueBytes
}

func (q *legSendQueue) full() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.bytes >= legSendQueueBytes
}

// push adds a frame whose room is reserved. start tells the caller to run the sender.
func (q *legSendQueue) push(f legFrame) (start bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.wake == nil {
		q.wake = make(chan struct{}, 1)
	}
	q.frames = append(q.frames, f)
	start, q.running = !q.running, true
	select {
	case q.wake <- struct{}{}:
	default:
	}
	return start
}

func (q *legSendQueue) take() (f legFrame, ok bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.frames) == 0 {
		return f, false
	}
	f = q.frames[0]
	q.frames[0] = legFrame{}
	q.frames = q.frames[1:]
	return f, true
}

// stop ends the sender unless a frame came meanwhile.
func (q *legSendQueue) stop() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.frames) > 0 {
		return false
	}
	q.running, q.frames = false, nil
	return true
}

// drained is closed once everything was written.
func (q *legSendQueue) drained() <-chan struct{} {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.empty == nil {
		q.empty = make(chan struct{})
		if q.bytes == 0 {
			done := q.empty
			close(done)
			q.empty = nil
			return done
		}
	}
	return q.empty
}

// legSendQueued reports whether frames for leg go through its queue: on the uploading end of
// a group with several legs. SACK is needed to repair a frame that a leg loses.
func (rg *RouteGroup) legSendQueued(leg *muxLeg, legs int) bool {
	return leg != nil && legs > 1 && rg.mux != nil && rg.mux.sackEnabled && rg.mux.retxBuf != nil && rg.mux.forwardSender()
}

// writeQueued numbers data and leaves it to the sender of the leg. The caller has reserved
// room for reserved bytes.
func (rg *RouteGroup) writeQueued(data []byte, tp *transport.ManagedTransport, rule routing.Rule, leg *muxLeg, reserved int) (int, error) {
	packet, seq, err := rg.mux.wrapPayload(rule.NextRouteID(), data, tpEntryID(tp))
	if err != nil {
		leg.queue.release(reserved)
		return 0, err
	}
	rg.mux.retxBuf.Queued(seq)
	if leg.queue.push(legFrame{packet: packet, tp: tp, ruleID: rule.KeyRouteID(), seq: seq, room: reserved}) {
		go rg.legSendLoop(leg)
	}
	if rg.mux.fecEnabled && rg.mux.fecRepairsPending() {
		go rg.flushFECRepairs()
	}
	return len(data), nil
}

// legSendLoop writes the frames of one leg and ends when none came for legSendIdle.
func (rg *RouteGroup) legSendLoop(leg *muxLeg) {
	q := &leg.queue
	idle := time.NewTimer(legSendIdle)
	defer idle.Stop()
	for {
		f, ok := q.take()
		if ok {
			rg.legSend(leg, f)
			if q.release(f.room) {
				rg.mux.signalWindow()
			}
			continue
		}
		idle.Reset(legSendIdle)
		select {
		case <-q.wake:
			continue
		case <-rg.closed:
		case <-idle.C:
		}
		if q.stop() {
			return
		}
	}
}

// legSend writes one frame, unless it was acked or another leg took it over meanwhile. Another
// leg takes it if this one fails, and only a group without one fails the next Write.
func (rg *RouteGroup) legSend(leg *muxLeg, f legFrame) {
	if rg.isClosed() || rg.isRemoteClosed() || !rg.mux.retxBuf.QueuedOn(f.seq, tpEntryID(f.tp)) {
		return
	}
	start := time.Now()
	err := rg.writePacket(context.Background(), f.tp, f.packet, f.ruleID)
	if time.Since(start) >= legUploadBlocked {
		rg.mux.uploadLegFull(tpEntryID(f.tp))
	}
	rg.mux.retxBuf.Written(f.seq, tpEntryID(f.tp))
	if err != nil {
		if !rg.resendOnAnotherLeg(f.tp, f.seq) {
			rg.mux.queueErr.Store(&err)
		}
		return
	}
	rg.lastSent.Store(time.Now().UnixNano())
	leg.recordSent(uint64(f.packet.Size()))
	if f.again {
		leg.recordRetransmit()
		// The next probe waits from here, or it comes right after this frame.
		rg.mux.lastSendNano.Store(time.Now().UnixNano())
	}
}

// legRoomWait waits until a leg may have room again. It fails like a blocked write does, and a
// nil deadline never comes.
func (rg *RouteGroup) legRoomWait(deadline <-chan struct{}) error {
	poll := time.NewTimer(rg.knDur(routersettings.SendWindowPoll))
	defer poll.Stop()
	select {
	case <-rg.mux.windowCh:
	case <-poll.C:
	case <-deadline:
		return timeoutError{}
	case <-rg.closed:
		return io.ErrClosedPipe
	}
	return nil
}

// legQueuesDrain waits until every leg has written its frames, so that a close does not
// overtake them.
func (rg *RouteGroup) legQueuesDrain(limit time.Duration) {
	if rg.mux == nil {
		return
	}
	rg.mux.legMu.RLock()
	legs := append([]*muxLeg(nil), rg.mux.legs...)
	rg.mux.legMu.RUnlock()
	timer := time.NewTimer(limit)
	defer timer.Stop()
	for _, leg := range legs {
		if leg == nil {
			continue
		}
		select {
		case <-leg.queue.drained():
		case <-timer.C:
			return
		}
	}
}

// legQueueDrained is closed once the leg on tp has written its frames.
func (rg *RouteGroup) legQueueDrained(tp *transport.ManagedTransport) <-chan struct{} {
	if rg.mux != nil {
		rg.mux.legMu.RLock()
		defer rg.mux.legMu.RUnlock()
		for _, leg := range rg.mux.legs {
			if leg != nil && leg.id == tpEntryID(tp) {
				return leg.queue.drained()
			}
		}
	}
	return (&legSendQueue{}).drained()
}

// legQueuesFull tells which of the first n legs are full.
func (m *routeMux) legQueuesFull(n int) []bool {
	m.legMu.RLock()
	defer m.legMu.RUnlock()
	full := make([]bool, n)
	for i := range min(n, len(m.legs)) {
		full[i] = m.legs[i] != nil && m.legs[i].queue.full()
	}
	return full
}
