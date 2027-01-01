// Package router pkg/router/leg_upload_not_stalled_test.go c2-net-routing
package router

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestUploadLegIsNotStalled checks the silent upload leg survives a heavy download, while a
// silent download leg is still dropped.
func TestUploadLegIsNotStalled(t *testing.T) {
	rg, mts, _ := createMuxRouteGroup(t, 3)
	rg.initiator = true
	rg.standbyNewLegs = true // silent legs are pruned, not parked
	rg.mux.setDirectional(true, rg.desc.DstPK(), rg.desc.SrcPK())
	setRemoteForTest(mts[0], rg.desc.DstPK())
	upload, silent := mts[0].Entry.ID, mts[2].Entry.ID

	rg.legDataProgressServiceFn(0) // seed the per-leg recv snapshot
	rg.mux.recordPayload(1, 8<<20)
	rg.legDataProgressServiceFn(0)
	_, tp := rg.legByID(upload)
	require.NotNil(t, tp, "the upload leg was pruned for receiving nothing")
	_, tp = rg.legByID(silent)
	require.Nil(t, tp)
}
