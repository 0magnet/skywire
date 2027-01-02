// Package router pkg/router/sack.go c2-net-routing
package router

import (
	"math"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/skycoin/skywire/pkg/router/routersettings"
)

// retxMinAge is the fallback retransmit age when the caller gives no threshold. Legs are
// reliable, so gaps are mostly in flight.
const retxMinAgeDefault = 750 * time.Millisecond

// sackMaxWords bounds the bitmap to the 2048-sequence reorder window. It mirrors
// routing.SACKMaxWords.
const sackMaxWords = 32

// sackTracker builds SACKs covering the whole window, so the sender can purge past a
// frontier gap (#86).
type sackTracker struct {
	mu             sync.Mutex
	begun          bool   // sequence 0 has arrived
	lastContiguous uint32 // means nothing before begun
	highest        uint32 // highest sequence ever recorded (0 = none yet)
	received       map[uint32]bool
	// maxReceived caps the out-of-order set, or a stuck frontier grows it without bound.
	// Refused seqs stay un-SACKed.
	maxReceived int

	// DSACK (RFC 8985 §7.2) reports a sequence received again, so the sender widens its RACK
	// window. Reported once.
	dsackSeq     uint32
	dsackPending bool
}

func newSACKTracker() *sackTracker {
	return &sackTracker{
		received:    make(map[uint32]bool),
		maxReceived: routersettings.ReorderWindow.Int(),
	}
}

// alreadyBuffered reports whether seq is held out of order, to credit a leg's unique
// payload only once.
func (st *sackTracker) alreadyBuffered(seq uint32) bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.received[seq]
}

// RecordReceived records that seq has been received. Returns true if this
// created an out-of-order gap (caller should trigger immediate SACK).
func (st *sackTracker) RecordReceived(seq uint32) (gapDetected bool) {
	st.mu.Lock()
	defer st.mu.Unlock()

	if seq > st.highest {
		st.highest = seq
	}

	if st.begun && seq <= st.lastContiguous {
		// Already delivered in order, now arriving again → a duplicate. Report it
		// as a DSACK so the sender learns its retransmit of this seq was spurious.
		st.dsackSeq = seq
		st.dsackPending = true
		return false
	}

	if st.received[seq] {
		// Duplicate of a still-buffered out-of-order seq → same DSACK signal. Not
		// a new gap, so report no gap (the original already opened one).
		st.dsackSeq = seq
		st.dsackPending = true
		return false
	}

	if (st.begun && seq == st.lastContiguous+1) || (!st.begun && seq == 0) {
		// In-order: advance contiguous pointer
		st.begun = true
		st.lastContiguous = seq
		// Drain any consecutive buffered seqs
		for st.received[st.lastContiguous+1] {
			delete(st.received, st.lastContiguous+1)
			st.lastContiguous++
		}
		return false
	}

	// Above the reorder window refuse it, so the map stays bounded. The sender keeps it and the
	// gap is still reported.
	if st.maxReceived > 0 && len(st.received) >= st.maxReceived {
		return true
	}
	st.received[seq] = true
	return true
}

// AdvanceContiguous advances lastContiguous to match the reorder buffer's
// delivery state. This synchronizes the SACK tracker with actual delivery.
func (st *sackTracker) AdvanceContiguous(nextSeq uint32) {
	st.mu.Lock()
	defer st.mu.Unlock()
	if nextSeq > 0 && (!st.begun || nextSeq-1 > st.lastContiguous) {
		st.begun = true
		st.lastContiguous = nextSeq - 1
		// Clean up any received entries that are now contiguous
		for seq := range st.received {
			if seq <= st.lastContiguous {
				delete(st.received, seq)
			}
		}
	}
}

// Ready reports whether a SACK can be sent. Its wire form always acknowledges
// sequence 0, so one sent before that arrived makes the sender forget it.
func (st *sackTracker) Ready() bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.begun
}

// GenerateSACK returns the last contiguous seq and a bitmap where word w bit i is
// lastContiguous+1+w*64+i.
func (st *sackTracker) GenerateSACK() (lastContiguous uint32, words []uint64) {
	st.mu.Lock()
	defer st.mu.Unlock()

	lastContiguous = st.lastContiguous
	if st.highest <= lastContiguous {
		return lastContiguous, nil
	}
	span := st.highest - lastContiguous // number of sequences above the contiguous point
	nWords := min(int((span+63)/64), sackMaxWords)
	words = make([]uint64, nWords)
	for w := range nWords {
		for i := range uint32(64) {
			seq := lastContiguous + 1 + uint32(w)*64 + i
			if st.received[seq] {
				words[w] |= 1 << i
			}
		}
	}
	return lastContiguous, words
}

// takeDSACK returns the pending duplicate seq and clears it, so each is reported once.
func (st *sackTracker) takeDSACK() (seq uint32, ok bool) {
	st.mu.Lock()
	defer st.mu.Unlock()
	if !st.dsackPending {
		return 0, false
	}
	st.dsackPending = false
	return st.dsackSeq, true
}

// retxEntry holds a sent packet awaiting acknowledgment.
type retxEntry struct {
	seq    uint32
	data   []byte
	sentAt time.Time
	// tpID is the transport this seq was last sent on (Nil unknown). A UUID, because leg
	// indices shift on compaction.
	tpID uuid.UUID
	// lastTxAt and retxCount gate re-retransmission, or every SACK resends the same hole and
	// storms.
	lastTxAt  time.Time
	retxCount uint8
	copies    uint8 // retransmits given to a leg, which retxCount follows
	// queued is set while the latest copy waits in the send queue of its leg.
	queued bool
	// writeAt is when the latest copy was written. Zero stands for sentAt.
	writeAt time.Time
	// tried lists the transports this sequence has been sent on since its
	// retransmits last cycled through every ready leg (see TriedTps).
	tried []uuid.UUID
}

// overdueAfter is how long the latest copy is given when the first one gets wait. It doubles
// with each copy, as every copy makes the queue it waits in longer.
func (e *retxEntry) overdueAfter(wait time.Duration) time.Duration {
	return wait << min(e.retxCount, uint8(routersettings.RackRetxBackoffMaxShift.Int())) //nolint:gosec
}

// age is the time since the latest copy was written. While it waits for that it is the time since
// it was asked for.
func (e *retxEntry) age(now time.Time) time.Duration {
	if e.lastTxAt.After(e.sentAt) {
		return now.Sub(e.lastTxAt)
	}
	return now.Sub(e.sentAt)
}

func (e *retxEntry) writtenAt() time.Time {
	if e.writeAt.IsZero() {
		return e.sentAt
	}
	return e.writeAt
}

// asked starts the wait for the copy that is about to be sent.
func (e *retxEntry) asked(now time.Time) {
	e.lastTxAt = now
	if e.retxCount < math.MaxUint8 {
		e.retxCount++
	}
}

// retxBackoffMaxShift caps per-entry backoff at threshold×2^this, bounding waste when the
// RTT is underestimated.
const retxBackoffMaxShiftDefault = 3

// retxBuffer is a bounded buffer of unacknowledged sent packets for
// retransmission on SACK-detected loss.
type retxBuffer struct {
	mu       sync.Mutex
	entries  map[uint32]*retxEntry
	capacity int

	// onAckDelay gets the largest never-retransmitted ack delay per SACK (Karn). Called with
	// rb.mu held, keep it cheap.
	onAckDelay func(time.Duration)
	// onAckDelayTp gets each never-retransmitted ack delay with its transport, for per-leg
	// estimates.
	onAckDelayTp func(uuid.UUID, time.Duration)
	// onAckDelayLeastTp gets the least delay that the ack of a retransmitted frame proves.
	onAckDelayLeastTp func(uuid.UUID, time.Duration)
	// heldByTp and ackedByTp count unacked and acked bytes per transport, for the send window.
	// Nil is unknown.
	heldByTp  map[uuid.UUID]int64
	ackedByTp map[uuid.UUID]uint64
	// busyByTp is when a transport last got enough to be busy with an upload, and uploadAll is all of
	// them together (leg_upload_rate.go).
	busyByTp  map[uuid.UUID]int64
	uploadAll legUploadLoad
	// evictedQueued has the leg of each frame that a full buffer forgot while it waited in a send
	// queue. Nobody acked it, so it must still be sent.
	evictedQueued map[uint32]uuid.UUID
	// owedByTp is what each transport has not proven to deliver. A transport keeps the order of
	// its frames, so the ack of one proves the ones before it.
	owedByTp map[uuid.UUID]*retxOwed
}

// retxOwedCopies bounds the times kept for a transport. The oldest ones count.
const retxOwedCopies = 1024

// retxOwed has the time up to which a transport has proven its frames, and the times of later
// ones that were sent again. They may still wait in the socket.
type retxOwed struct {
	proven time.Time
	copied []time.Time
}

func newRetxBuffer(capacity int) *retxBuffer {
	return &retxBuffer{
		entries:   make(map[uint32]*retxEntry),
		capacity:  capacity,
		heldByTp:  make(map[uuid.UUID]int64),
		ackedByTp: make(map[uuid.UUID]uint64),
		busyByTp:  make(map[uuid.UUID]int64),
		owedByTp:  make(map[uuid.UUID]*retxOwed),

		evictedQueued: make(map[uint32]uuid.UUID),
	}
}

// Store keeps a packet for retransmission, evicting the lowest seq when full, which the
// receiver has flushed past.
func (rb *retxBuffer) Store(seq uint32, data []byte, tpID uuid.UUID) bool {
	rb.mu.Lock()
	defer rb.mu.Unlock()

	if len(rb.entries) >= rb.capacity {
		var lowest uint32
		first := true
		for s := range rb.entries {
			if first || s < lowest {
				lowest, first = s, false
			}
		}
		if !first {
			if e := rb.entries[lowest]; e != nil {
				rb.subHeld(e.tpID, len(e.data))
				if e.queued {
					rb.evictedQueued[lowest] = e.tpID
				}
			}
			delete(rb.entries, lowest)
		}
	}

	cp := make([]byte, len(data))
	copy(cp, data)
	rb.entries[seq] = &retxEntry{
		seq:    seq,
		data:   cp,
		sentAt: time.Now(),
		tpID:   tpID,
	}
	rb.addHeld(tpID, len(cp))
	return true
}

// addHeld adds n bytes to tp's in-flight accounting. Caller holds rb.mu.
func (rb *retxBuffer) addHeld(tp uuid.UUID, n int) {
	leg, now := legUploadLoad{held: rb.heldByTp[tp], busy: rb.busyByTp[tp]}, time.Now()
	leg.hold(int64(n), now)
	rb.heldByTp[tp], rb.busyByTp[tp] = leg.held, leg.busy
	rb.uploadAll.hold(int64(n), now)
}

// subHeld releases n bytes from tp's in-flight accounting. Caller holds rb.mu.
func (rb *retxBuffer) subHeld(tp uuid.UUID, n int) {
	rb.uploadAll.hold(-int64(n), time.Time{})
	if v := rb.heldByTp[tp] - int64(n); v > 0 {
		rb.heldByTp[tp] = v
	} else {
		delete(rb.heldByTp, tp)
	}
}

// acked retires a purged entry: its bytes leave the leg's in-flight and join
// the leg's delivered total. Caller holds rb.mu.
func (rb *retxBuffer) acked(e *retxEntry) {
	rb.subHeld(e.tpID, len(e.data))
	rb.ackedByTp[e.tpID] += uint64(len(e.data))
	rb.uploadAll.acked += uint64(len(e.data))
	if e.retxCount == 0 && len(e.tried) == 0 && !e.queued {
		rb.owed(e.tpID).prove(e.writtenAt())
	}
}

func (rb *retxBuffer) owed(tpID uuid.UUID) *retxOwed {
	o := rb.owedByTp[tpID]
	if o == nil {
		o = new(retxOwed)
		rb.owedByTp[tpID] = o
	}
	return o
}

func (o *retxOwed) prove(at time.Time) {
	if at.After(o.proven) {
		o.proven = at
		o.copied = slices.DeleteFunc(o.copied, func(t time.Time) bool { return !t.After(at) })
	}
}

// Owed is the age of the oldest frame that tpID has not proven to deliver, so the next one may
// take that long as well.
func (rb *retxBuffer) Owed(tpID uuid.UUID) (oldest time.Duration) {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	o, now := rb.owedByTp[tpID], time.Now()
	if o != nil && len(o.copied) > 0 {
		oldest = now.Sub(slices.MinFunc(o.copied, time.Time.Compare))
	}
	for _, e := range rb.entries {
		if e.tpID == tpID && (e.queued || o == nil || e.writtenAt().After(o.proven)) {
			oldest = max(oldest, e.age(now))
		}
	}
	return oldest
}

// OwedUntil is for the answer to a ping of that time, which waited in the same socket.
func (rb *retxBuffer) OwedUntil(tpID uuid.UUID, at time.Time) {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	rb.owed(tpID).prove(at)
}

// OwedForget is for a transport that left the group.
func (rb *retxBuffer) OwedForget(tpID uuid.UUID) {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	delete(rb.owedByTp, tpID)
}

// HeldBytes returns, for each transport id, the bytes still unacknowledged
// that last rode it — the leg's real in-flight. One lock for the whole set.
func (rb *retxBuffer) HeldBytes(ids []uuid.UUID) []int64 {
	out := make([]int64, len(ids))
	rb.mu.Lock()
	for i, id := range ids {
		out[i] = rb.heldByTp[id]
	}
	rb.mu.Unlock()
	return out
}

// AckedBytes returns the cumulative bytes the peer's SACKs have acknowledged
// on transport tp.
func (rb *retxBuffer) AckedBytes(tp uuid.UUID) uint64 {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	return rb.ackedByTp[tp]
}

// uploadLoads copies what every transport has to deliver, and all of them together.
func (rb *retxBuffer) uploadLoads() (legs map[uuid.UUID]legUploadLoad, all legUploadLoad) {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	legs = make(map[uuid.UUID]legUploadLoad, len(rb.ackedByTp))
	for id, acked := range rb.ackedByTp {
		legs[id] = legUploadLoad{acked: acked, held: rb.heldByTp[id], busy: rb.busyByTp[id]}
	}
	return legs, rb.uploadAll
}

// SetTpID re-tags seq's last-send transport (a retransmit moved it). No-op for
// a seq no longer held.
func (rb *retxBuffer) SetTpID(seq uint32, tpID uuid.UUID) {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	if e, ok := rb.entries[seq]; ok && e.tpID != tpID {
		rb.subHeld(e.tpID, len(e.data))
		rb.addHeld(tpID, len(e.data))
		if e.tpID != uuid.Nil && !slices.Contains(e.tried, e.tpID) {
			e.tried = append(e.tried, e.tpID)
		}
		// It was written there just now, or is queued again after this.
		e.tpID, e.queued, e.writeAt = tpID, false, time.Now()
	}
}

// Queued notes that the copy of seq on its transport waits in a send queue.
func (rb *retxBuffer) Queued(seq uint32) {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	if e, ok := rb.entries[seq]; ok {
		e.queued = true
	}
}

// QueuedOn reports whether the latest copy of seq still waits in the send queue of tpID. An
// acked frame, or one that another leg took over, does not.
func (rb *retxBuffer) QueuedOn(seq uint32, tpID uuid.UUID) bool {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	if leg, evicted := rb.evictedQueued[seq]; evicted {
		return leg == tpID
	}
	e, ok := rb.entries[seq]
	return ok && e.queued && e.tpID == tpID
}

// Written starts the wait for the ack of seq, now that tpID took the copy from its queue.
func (rb *retxBuffer) Written(seq uint32, tpID uuid.UUID) {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	delete(rb.evictedQueued, seq)
	if e, ok := rb.entries[seq]; ok && e.tpID == tpID {
		e.writeAt = time.Now()
		e.queued, e.lastTxAt = false, e.writeAt
	}
}

// Copied counts a retransmit given to tpID. Asking for one that was not sent yet adds nothing
// to the wait.
func (rb *retxBuffer) Copied(seq uint32, tpID uuid.UUID) {
	rb.mu.Lock()
	if e, ok := rb.entries[seq]; ok {
		if o := rb.owed(e.tpID); !e.queued && e.writtenAt().After(o.proven) && len(o.copied) < retxOwedCopies {
			o.copied = append(o.copied, e.writtenAt())
		}
		if e.copies < math.MaxUint8 {
			e.copies++
		}
		e.writeAt = time.Now()
		e.queued, e.retxCount, e.lastTxAt = false, e.copies, e.writeAt
	}
	rb.mu.Unlock()
	rb.SetTpID(seq, tpID)
}

// RetxOverdue reports whether the latest copy of seq is older than it may get, and its age. wait
// is the time for a first copy.
func (rb *retxBuffer) RetxOverdue(seq uint32, now time.Time, wait time.Duration) (overdue bool, age time.Duration) {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	e, ok := rb.entries[seq]
	if !ok {
		return false, 0
	}
	age = e.age(now)
	return age >= e.overdueAfter(wait), age
}

// RetxAsked starts the wait for the next copy of seq.
func (rb *retxBuffer) RetxAsked(seq uint32, now time.Time) {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	if e, ok := rb.entries[seq]; ok {
		e.asked(now)
	}
}

// TriedTps returns the transports seq has been sent on in this retransmit
// cycle, the current one last. Nil for a seq no longer held.
func (rb *retxBuffer) TriedTps(seq uint32) []uuid.UUID {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	e, ok := rb.entries[seq]
	if !ok {
		return nil
	}
	out := make([]uuid.UUID, 0, len(e.tried)+1)
	for _, id := range e.tried {
		if id != e.tpID {
			out = append(out, id)
		}
	}
	return append(out, e.tpID)
}

// RetxCycleRestart starts a new retransmit cycle for seq: every ready leg has
// been tried, so only the transport of the latest send stays on the list.
func (rb *retxBuffer) RetxCycleRestart(seq uint32) {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	if e, ok := rb.entries[seq]; ok {
		e.tried = nil
	}
}

// HeldSeqsOnTps returns held seqs last sent on tps, ascending, including unknown
// transports.
func (rb *retxBuffer) HeldSeqsOnTps(tps map[uuid.UUID]bool) []uint32 {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	seqs := make([]uint32, 0, len(rb.entries))
	for seq, e := range rb.entries {
		if e.tpID == uuid.Nil || tps[e.tpID] {
			seqs = append(seqs, seq)
		}
	}
	slices.Sort(seqs)
	return seqs
}

// ProcessSACK purges acked entries, above gaps too (#86), and returns holes older than
// threshold (0 uses retxMinAge).
func (rb *retxBuffer) ProcessSACK(lastContiguous uint32, words []uint64, threshold time.Duration) []uint32 {
	retx, _ := rb.ProcessSACKWith(lastContiguous, words, threshold, nil)
	return retx
}

// ProcessSACKWith judges each hole by thresholdFor its leg. deferredYoung counts those only
// the group would resend.
func (rb *retxBuffer) ProcessSACKWith(lastContiguous uint32, words []uint64, threshold time.Duration, thresholdFor func(uuid.UUID) time.Duration) (retransmit []uint32, deferredYoung int) {
	if threshold <= 0 {
		threshold = routersettings.RackRetxMinAge.Duration()
	}
	rb.mu.Lock()
	defer rb.mu.Unlock()

	// Ack-delay sampling (see onAckDelay): the largest send→ack delay among the
	// never-retransmitted entries this SACK purges.
	var ackDelayMax time.Duration
	sampleNow := time.Now()
	sample := func(e *retxEntry) time.Duration {
		if e.retxCount != 0 {
			return 0
		}
		d := sampleNow.Sub(e.sentAt)
		if d > ackDelayMax {
			ackDelayMax = d
		}
		return d
	}
	// sampleLeg feeds per-leg delays, only for newly acked frames, each timed from its own
	// send.
	sampleLeg := func(e *retxEntry, d time.Duration) {
		if rb.onAckDelayTp == nil || e.tpID == uuid.Nil {
			return
		}
		if e.retxCount != 0 && !e.queued && rb.onAckDelayLeastTp != nil {
			// The ack is for this copy or for an earlier one, so this one takes at least that long.
			rb.onAckDelayLeastTp(e.tpID, e.age(sampleNow))
		}
		if d <= 0 {
			return
		}
		rb.onAckDelayTp(e.tpID, d)
	}

	// Only the entry at the frontier is a per-leg sample. Those behind it were purged on its
	// schedule.
	for seq, e := range rb.entries {
		if seq <= lastContiguous {
			d := sample(e)
			if seq == lastContiguous {
				sampleLeg(e, d)
			}
			rb.acked(e)
			delete(rb.entries, seq)
		}
	}

	// Retransmit unset bits only when overdue since the last send, with backoff, marked under
	// rb.mu. Higher seqs stay.
	now := time.Now()
	for w, word := range words {
		base := lastContiguous + 1 + uint32(w)*64
		for i := range uint32(64) {
			checkSeq := base + i
			if word&(1<<i) != 0 {
				if e, ok := rb.entries[checkSeq]; ok {
					// A set bit purges its entry, so an entry we still hold with its
					// bit set is one THIS SACK first reports: a per-leg sample.
					sampleLeg(e, sample(e))
					rb.acked(e)
					delete(rb.entries, checkSeq)
				}
			} else if e, ok := rb.entries[checkSeq]; ok {
				// Judge the hole against its own leg's delay, or an in-flight frame is duplicated. A later
				// SACK or RACK catches it.
				th := threshold
				legTh := time.Duration(0)
				if thresholdFor != nil && e.tpID != uuid.Nil {
					if t := thresholdFor(e.tpID); t > 0 {
						legTh, th = t, t
					}
				}
				age := e.age(now)
				switch {
				case age >= e.overdueAfter(th):
					retransmit = append(retransmit, checkSeq)
					e.asked(now)
				case legTh > threshold && age >= e.overdueAfter(threshold):
					// Overdue on the group's clock, young on its own leg's.
					deferredYoung++
				}
			}
		}
	}

	if ackDelayMax > 0 && rb.onAckDelay != nil {
		rb.onAckDelay(ackDelayMax)
	}

	return retransmit, deferredYoung
}

// MaxSeq returns the highest unacked seq, which a tail-loss probe re-sends.
func (rb *retxBuffer) MaxSeq() (uint32, bool) {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	if len(rb.entries) == 0 {
		return 0, false
	}
	var max uint32
	first := true
	for s := range rb.entries {
		if first || s > max {
			max, first = s, false
		}
	}
	return max, true
}

// Get returns the stored payload for a given sequence number, or nil.
func (rb *retxBuffer) Get(seq uint32) []byte {
	rb.mu.Lock()
	defer rb.mu.Unlock()

	if entry, ok := rb.entries[seq]; ok {
		return entry.data
	}
	return nil
}

// SentAt returns when seq was first sent. ok is false once it is acked or purged.
func (rb *retxBuffer) SentAt(seq uint32) (time.Time, bool) {
	rb.mu.Lock()
	defer rb.mu.Unlock()

	if entry, ok := rb.entries[seq]; ok {
		return entry.sentAt, true
	}
	return time.Time{}, false
}

// SentInfo is SentAt plus the last transport, so overdueness is judged by that leg's RTT,
// not the fastest.
func (rb *retxBuffer) SentInfo(seq uint32) (time.Time, uuid.UUID, bool) {
	rb.mu.Lock()
	defer rb.mu.Unlock()

	if entry, ok := rb.entries[seq]; ok {
		return entry.sentAt, entry.tpID, true
	}
	return time.Time{}, uuid.Nil, false
}

// Len returns current buffer occupancy.
func (rb *retxBuffer) Len() int {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	return len(rb.entries)
}

// Seqs returns every held seq ascending, for the demote-time flush, so the lowest gap heals
// first (#86).
func (rb *retxBuffer) Seqs() []uint32 {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	out := make([]uint32, 0, len(rb.entries))
	for s := range rb.entries {
		out = append(out, s)
	}
	slices.Sort(out)
	return out
}

// Stats returns held count and seq range (0,0 empty), showing if the sender still holds a
// stuck frontier seq.
func (rb *retxBuffer) Stats() (held int, minSeq, maxSeq uint32) {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	held = len(rb.entries)
	if held == 0 {
		return 0, 0, 0
	}
	first := true
	for s := range rb.entries {
		if first {
			minSeq, maxSeq, first = s, s, false
			continue
		}
		if s < minSeq {
			minSeq = s
		}
		if s > maxSeq {
			maxSeq = s
		}
	}
	return held, minSeq, maxSeq
}
