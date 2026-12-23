package anysyncx

import (
	"context"
	"testing"
	"time"

	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// One hanging node does not hold up the streams of the healthy nodes, also
// when several spaces send right after the wake. The senders ask for the
// nodes one after another, as GetNodePeers does.
func TestReconnect_HangingNodeDoesNotDelayHealthyNodes(t *testing.T) {
	cluster := startLocalCluster(t, 3)
	a := newClusterApp(t, cluster)
	spaceId := "bafyreiwake0.s0"
	publishSpace(a.sync, &countingSyncSpace{id: spaceId})
	nodes := a.nodeConf.NodeIds(spaceId)
	down, healthy := nodes[0], nodes[1:]
	cluster.nodes[down].gate.setMode(gateHang)

	payload, err := subscribePayload([]string{spaceId})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	started := time.Now()
	a.FlushAndReconnect()
	for i := 0; i < 6; i++ {
		_ = a.streamPool.Send(ctx, &spacesyncproto.ObjectSyncMessage{Payload: payload},
			func(ctx context.Context) (out []peer.Peer, err error) {
				for _, n := range nodes {
					if p, e := a.Pool().Get(ctx, n); e == nil {
						out = append(out, p)
					}
				}
				return out, nil
			})
	}
	for _, n := range healthy {
		assert.Eventually(t, func() bool { return a.hasLiveNodeStream(n, 1) }, 25*time.Second, 10*time.Millisecond)
	}
	took := time.Since(started)
	t.Logf("RESULT healthy nodes had streams after %v", took.Round(10*time.Millisecond))
	assert.Less(t, took, 2*time.Second)
}
