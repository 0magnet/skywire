// Package emu pkg/router/emu/tcp.go c2-net-routing
package emu

import "time"

const (
	// tcpSegmentBytes is the payload of a segment on a path with an MTU of 1500.
	tcpSegmentBytes = 1448
	// tcpStartSegments is the initial window, RFC 6928 section 2.
	tcpStartSegments = 10
	// tcpTimeoutVariance is what the kernel adds to the round trip for its timeout, TCP_RTO_MIN.
	tcpTimeoutVariance = 200 * time.Millisecond
)

// tcpWindow is the congestion window of one direction that is a TCP connection. It grows
// without loss, and starts again after an idle timeout, RFC 5681 section 4.1.
type tcpWindow struct {
	threshold float64 // where slow start ends, in segments
	segments  float64
	flight    []tcpFlight
	inFlight  int64
	lastSent  time.Time
}

// tcpFlight is one segment on the wire.
type tcpFlight struct {
	bytes   int64
	ackedAt time.Time
}

func newTCPWindow(threshold int) *tcpWindow {
	return &tcpWindow{threshold: float64(threshold), segments: tcpStartSegments}
}

// depart returns when the last byte of a frame leaves. Frames go in order, so the whole
// frame is settled at once. at is when the line is free.
func (w *tcpWindow) depart(at time.Time, n, rateBps int64, roundTrip time.Duration) time.Time {
	w.settle(at)
	if len(w.flight) == 0 && at.Sub(w.lastSent) > roundTrip+tcpTimeoutVariance {
		w.segments = min(w.segments, tcpStartSegments)
	}
	for n > 0 {
		size := min(n, tcpSegmentBytes)
		for w.inFlight+size > int64(w.segments)*tcpSegmentBytes {
			at = later(at, w.flight[0].ackedAt)
			w.settle(at)
		}
		if rateBps > 0 {
			at = at.Add(time.Duration(float64(size) / float64(rateBps) * float64(time.Second)))
		}
		w.flight = append(w.flight, tcpFlight{bytes: size, ackedAt: at.Add(roundTrip)})
		w.inFlight += size
		w.lastSent = at
		n -= size
	}
	return at
}

// settle takes the acks that came until at.
func (w *tcpWindow) settle(at time.Time) {
	for len(w.flight) > 0 && !w.flight[0].ackedAt.After(at) {
		w.inFlight -= w.flight[0].bytes
		w.flight = w.flight[1:]
		if w.segments < w.threshold {
			w.segments++
		} else {
			w.segments += 1 / w.segments
		}
	}
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}
