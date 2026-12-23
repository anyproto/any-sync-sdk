package anysyncx

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sendSubscribe opens missing node streams the way the per-space loops
// and writes do: through the stream pool.
func sendSubscribe(a *App, nodes []string, payload []byte) {
	_ = a.streamPool.Send(context.Background(), &spacesyncproto.ObjectSyncMessage{Payload: payload},
		func(ctx context.Context) (out []peer.Peer, err error) {
			for _, n := range nodes {
				if p, e := a.Pool().Get(ctx, n); e == nil {
					out = append(out, p)
				}
			}
			return out, nil
		})
}

// Every node has exactly one stream after a wake, also when a space loop
// or a write opens streams at the same moment.
func TestReconnect_OneStreamPerNodeWithConcurrentSenders(t *testing.T) {
	cluster := startLocalCluster(t, 3)
	a := newClusterApp(t, cluster)
	spaceId := "bafyreiwake0.s0"
	publishSpace(a.sync, &countingSyncSpace{id: spaceId})
	nodes := a.nodeConf.NodeIds(spaceId)
	payload, err := subscribePayload([]string{spaceId})
	require.NoError(t, err)

	for i := 0; i < 10; i++ {
		a.FlushAndReconnect()
		gen := a.stream.currentFlushGen()
		var wg sync.WaitGroup
		for k := 0; k < 3; k++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				sendSubscribe(a, nodes, payload)
			}()
		}
		wg.Wait()
		require.Eventually(t, func() bool {
			for _, n := range nodes {
				if !a.hasLiveNodeStream(n, gen) {
					return false
				}
			}
			return true
		}, 5*time.Second, 20*time.Millisecond, "round %d did not open all node streams", i)
		time.Sleep(100 * time.Millisecond)
		for _, n := range nodes {
			assert.Len(t, a.streamPool.Streams(nodePeerStreamTag(n)), 1, "round %d", i)
		}
	}
}

// A stream opened on a pre-flush peer does not count as recovered, even
// if it carries the post-flush generation.
func TestReconnect_StreamOpenedBeforeFlushIsReplaced(t *testing.T) {
	ctx := context.Background()
	cluster := startLocalCluster(t, 3)
	a := newClusterApp(t, cluster)
	spaceId := "bafyreiwake0.s0"
	publishSpace(a.sync, &countingSyncSpace{id: spaceId})
	node := a.nodeConf.NodeIds(spaceId)[0]

	for i := 0; i < 60; i++ {
		old, err := a.Pool().Get(ctx, node)
		require.NoError(t, err)
		gen := a.stream.nextFlushGen()
		st, tags, size, err := a.stream.OpenStream(peer.CtxWithPeerId(ctx, old.Id()), old)
		require.NoError(t, err)
		require.NoError(t, a.streamPool.AddStream(st, size, tags...))
		require.NoError(t, a.Pool().Flush(ctx))
		a.closeStreamsBefore(ctx, gen, 50*time.Millisecond)
		a.reconnect.runPass(ctx, gen)
		time.Sleep(100 * time.Millisecond)
		assert.True(t, a.hasLiveNodeStream(node, gen), "round %d left the node without a stream", i)
	}
}
