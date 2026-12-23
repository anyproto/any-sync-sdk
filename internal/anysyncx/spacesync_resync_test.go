package anysyncx

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/net/rpc/rpctest"
	"github.com/anyproto/any-sync/nodeconf"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type stubSyncStreamServer struct {
	spacesyncproto.DRPCSpaceSyncUnimplementedServer
}

func (*stubSyncStreamServer) ObjectSyncStream(stream spacesyncproto.DRPCSpaceSync_ObjectSyncStreamStream) error {
	<-stream.Context().Done()
	return nil
}

type nodeTypesConf struct {
	nodeconf.Service
	types map[string][]nodeconf.NodeType
}

func (c *nodeTypesConf) NodeTypes(nodeId string) []nodeconf.NodeType {
	return c.types[nodeId]
}

type countingSyncSpace struct {
	commonspace.Space
	id     string
	calls  atomic.Int32
	onSync func(ctx context.Context, call int32)
}

func (s *countingSyncSpace) Id() string { return s.id }

func (s *countingSyncSpace) SyncHeads(ctx context.Context) error {
	n := s.calls.Add(1)
	if s.onSync != nil {
		s.onSync(ctx, n)
	}
	return ctx.Err()
}

func TestStreamHandler_OpenStreamTagsNodeByPeerId(t *testing.T) {
	ctx := context.Background()
	srv := rpctest.NewTestServer()
	require.NoError(t, spacesyncproto.DRPCRegisterSpaceSync(srv, &stubSyncStreamServer{}))

	const (
		nodeId = "node-peer-1"
		lanId  = "lan-peer-1"
	)
	nodePeer, err := srv.Dial(nodeId)
	require.NoError(t, err)
	t.Cleanup(func() { _ = nodePeer.Close() })
	lanPeer, err := srv.Dial(lanId)
	require.NoError(t, err)
	t.Cleanup(func() { _ = lanPeer.Close() })

	sh := newStreamHandler(newSpaceSyncHandler())
	sh.resyncWait = 5 * time.Millisecond
	sh.nodeConf = &nodeTypesConf{
		types: map[string][]nodeconf.NodeType{
			nodeId: {nodeconf.NodeTypeTree},
		},
	}
	t.Cleanup(func() { require.NoError(t, sh.Close(ctx)) })

	st, tags, queueSize, err := sh.OpenStream(ctx, nodePeer)
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	assert.Equal(t, []string{nodeStreamTag, nodePeerStreamTag(nodeId)}, tags)
	assert.Equal(t, outgoingQueueSize, queueSize)
	assert.False(t, validSpaceId(nodePeerStreamTag(nodeId)), "per-node tag must be rejected as a remote space id")

	p2pSt, p2pTags, _, err := sh.OpenStream(ctx, lanPeer)
	require.NoError(t, err)
	t.Cleanup(func() { _ = p2pSt.Close() })
	assert.Equal(t, []string{p2pStreamTag}, p2pTags)
}

func TestStreamHandler_KickResyncQueuesSecondPassWhileRunning(t *testing.T) {
	h := newSpaceSyncHandler()
	sh := newStreamHandler(h)
	sh.resyncWait = 15 * time.Millisecond
	t.Cleanup(func() { require.NoError(t, sh.Close(context.Background())) })

	inFirst := make(chan struct{})
	releaseFirst := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(releaseFirst) }) })

	spA := &countingSyncSpace{
		id: "space-a",
		onSync: func(_ context.Context, call int32) {
			if call == 1 {
				close(inFirst)
				<-releaseFirst
			}
		},
	}
	publishSpace(h, spA)

	// Bursts during the initial debounce coalesce into the first pass.
	sh.kickResync()
	sh.kickResync()

	select {
	case <-inFirst:
	case <-time.After(waitTimeout):
		require.FailNow(t, "first resync pass did not start")
	}

	// A second space publishes and a new kick arrives while pass 1 runs.
	spB := &countingSyncSpace{id: "space-b"}
	publishSpace(h, spB)
	sh.kickResync()

	releaseOnce.Do(func() { close(releaseFirst) })

	require.Eventually(t, func() bool {
		return spA.calls.Load() == 2 && spB.calls.Load() == 1
	}, waitTimeout, 10*time.Millisecond, "queued kick must trigger one more pass")

	// No extra pass runs after the queued one completes.
	assert.Never(t, func() bool {
		return spA.calls.Load() > 2 || spB.calls.Load() > 1
	}, 100*time.Millisecond, 10*time.Millisecond)
}

func TestStreamHandler_CloseCancelsAndJoinsResync(t *testing.T) {
	h := newSpaceSyncHandler()
	sh := newStreamHandler(h)
	sh.resyncWait = 10 * time.Millisecond

	entered := make(chan struct{})
	var canceled atomic.Bool
	sp := &countingSyncSpace{
		id: "space-cancel",
		onSync: func(ctx context.Context, _ int32) {
			close(entered)
			<-ctx.Done()
			canceled.Store(true)
		},
	}
	publishSpace(h, sp)

	sh.kickResync()
	select {
	case <-entered:
	case <-time.After(waitTimeout):
		require.FailNow(t, "resync did not start")
	}

	done := make(chan error, 1)
	go func() { done <- sh.Close(context.Background()) }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(waitTimeout):
		require.FailNow(t, "Close did not join resync")
	}
	assert.True(t, canceled.Load())

	// Subsequent kicks after Close are no-ops.
	sh.kickResync()
	assert.Equal(t, int32(1), sp.calls.Load())
}
