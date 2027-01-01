// Package skysocks pkg/skysocks/tunnel_without_routes_test.go c4-app-proxy
package skysocks

import (
	"net"
	"testing"
	"time"

	"github.com/0magnet/yamux"
	"github.com/stretchr/testify/require"

	"github.com/skycoin/skywire/pkg/app/appnet"
	"github.com/skycoin/skywire/pkg/skysocks/skysettings"
)

type localAddrConn struct {
	net.Conn
	addr net.Addr
}

func (c localAddrConn) LocalAddr() net.Addr { return c.addr }

func TestConnWithoutRoutes(t *testing.T) {
	require.True(t, connWithoutRoutes(localAddrConn{addr: appnet.Addr{Net: appnet.TypeSkynet}}), "a direct stream")
	require.True(t, connWithoutRoutes(localAddrConn{addr: appnet.Addr{Net: appnet.TypeDmsg, Port: 49170}}), "dmsg")
	require.False(t, connWithoutRoutes(localAddrConn{addr: appnet.Addr{Net: appnet.TypeSkynet, Port: 49170}}))
	require.False(t, connWithoutRoutes(localAddrConn{addr: &net.TCPAddr{}}), "not an app conn")
}

// directAndRouted is a client whose first active tunnel is a direct stream, as an exit
// restart leaves it, with two routed active tunnels and one standby.
func directAndRouted(t *testing.T) (*Client, *yamux.Session) {
	t.Helper()
	t.Cleanup(func() { skysettings.Reset() })
	c := liveOpsClient(t, 3)
	direct := c.sessions[0]
	c.recvStamp[direct].port, c.recvStamp[direct].withoutRoutes = 0, true
	require.True(t, c.applyShapeTarget(3, shapeSourceMuxShape))
	c.reconcileActiveSet("shape")
	require.False(t, c.standby[direct])
	require.Equal(t, 3, c.activeLiveCount())
	return c, direct
}

func TestTunnelsWithoutRoutesReplaceIdle(t *testing.T) {
	c, direct := directAndRouted(t)
	c.tunnelsWithoutRoutesReplace(time.Now())
	require.True(t, c.standby[direct], "it takes no new stream")
	require.Equal(t, 3, c.activeLiveCount(), "a standby took its place")
	worst, _ := c.bestStandbyLocked(time.Now())
	require.Same(t, direct, worst, "it can still step in when nothing else is held")
	c.tunnelsWithoutRoutesReplace(time.Now())
	require.True(t, direct.IsClosed())
	require.Equal(t, 3, c.activeLiveCount())
}

func TestTunnelsWithoutRoutesReplaceKeepsOpenStreams(t *testing.T) {
	c, direct := directAndRouted(t)
	st, err := direct.OpenStream()
	require.NoError(t, err)
	for range 3 {
		c.tunnelsWithoutRoutesReplace(time.Now())
	}
	require.True(t, c.standby[direct])
	require.False(t, direct.IsClosed(), "its stream is still open")
	_, err = st.Write([]byte("x"))
	require.NoError(t, err)
}

// TestTunnelsWithoutRoutesStay checks that nothing is swapped without a route group to use.
func TestTunnelsWithoutRoutesStay(t *testing.T) {
	t.Cleanup(func() { skysettings.Reset() })
	c := liveOpsClient(t, 1)
	for _, m := range c.recvStamp {
		m.withoutRoutes = true
	}
	c.SetTunnelTarget(2)
	c.tunnelsWithoutRoutesReplace(time.Now())
	require.Equal(t, 1, c.activeLiveCount())
	require.False(t, c.standby[c.sessions[0]])
}

func TestBestStandbyRanksTunnelsWithoutRoutesLast(t *testing.T) {
	c := liveOpsClient(t, 2)
	c.recvStamp[c.sessions[1]].withoutRoutes = true // the lowest round trip of the two
	best, _ := c.bestStandbyLocked(time.Now())
	require.Same(t, c.sessions[2], best)
}
