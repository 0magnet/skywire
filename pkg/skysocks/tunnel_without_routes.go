// Package skysocks pkg/skysocks/tunnel_without_routes.go c4-app-proxy
//
// Replaces a tunnel that has no route group once a tunnel with one is held.
package skysocks

import (
	"net"
	"time"

	"github.com/0magnet/yamux"

	"github.com/skycoin/skywire/pkg/app/appnet"
)

// connWithoutRoutes reports whether conn is an app conn with no route group, which is a
// direct stream (it has no local port) or dmsg. The router cannot see such a tunnel.
func connWithoutRoutes(conn net.Conn) bool {
	if conn == nil {
		return false
	}
	a, ok := conn.LocalAddr().(appnet.Addr)
	return ok && (a.Net == appnet.TypeDmsg || a.Port == 0)
}

// tunnelsWithoutRoutesReplace swaps each active tunnel without a route group for the best
// standby with one. The first dial takes such a tunnel while no route can be set up.
func (c *Client) tunnelsWithoutRoutesReplace(now time.Time) {
	if target, _ := c.tunnelTarget(); target < 2 || setPoolFreeze() || tunnelFreezeActive() {
		return
	}
	for _, s := range c.tunnelsWithoutRoutesParked() {
		c.retireTunnel(s, "replaced by a tunnel with a route group")
	}
	const why = "the tunnel has no route group, so the router cannot give it a spare route"
	for {
		c.sessionsMu.Lock()
		var old *yamux.Session
		for _, s := range c.sessions {
			if m := c.recvStamp[s]; m != nil && m.withoutRoutes && !s.IsClosed() && !c.standby[s] {
				old = s
				break
			}
		}
		best, _ := c.bestStandbyWhereLocked(now, func(m *tunnelMeter) bool {
			return m != nil && !m.withoutRoutes && !m.onBench(now)
		})
		c.sessionsMu.Unlock()
		if old == nil || best == nil || !c.parkTunnel(old, why) {
			return
		}
		if !c.promoteTunnel(best, why) {
			return
		}
	}
}

// tunnelsWithoutRoutesParked lists the replaced tunnels whose last stream has ended.
func (c *Client) tunnelsWithoutRoutesParked() []*yamux.Session {
	c.sessionsMu.Lock()
	defer c.sessionsMu.Unlock()
	var out []*yamux.Session
	for s := range c.parkedAt {
		if m := c.recvStamp[s]; m != nil && m.withoutRoutes && c.standby[s] && s.NumStreams() == 0 {
			out = append(out, s)
		}
	}
	return out
}
