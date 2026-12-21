package anysyncsdk

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/net/rpc/rpctest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/space"
)

// missingTreeId names a tree no peer of these tests gives.
const missingTreeId = "bafyreiamissingtreeoftheclosetests"

// Close keeps the boot replay of a space with a tree in storage and not
// in the projection, as the App's parked set reports it: a tree a round
// parked before Close, and the tree an inline round was fetching when
// Close interrupted it.
func TestClose_ParkedTreeKeepsTheBootReplay(t *testing.T) {
	t.Run("parked by a round", func(t *testing.T) {
		dir := t.TempDir()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		sdk, closeSDK := openOffline(t, ctx, dir)
		waitBoot(t, ctx, sdk)
		sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "Parked"})
		require.NoError(t, err)
		wmWrite(t, ctx, sp, 3)
		p := (&treeNode{}).join(t, ctx, sdk)

		require.NoError(t, syncMissing(ctx, sdk, sp.Id(), p))
		require.Equal(t, 1, sdk.app.ParkedTreeCount(sp.Id()), "the round parks the tree the peer does not give")
		require.NoError(t, closeSDK())
		requireBootReplay(t, ctx, dir, sp.Id())
	})

	t.Run("inline round interrupted by Close", func(t *testing.T) {
		dir := t.TempDir()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		cfg := offlineConfig(t, dir)
		// Under selective sync a round syncs its trees inline.
		cfg.Sync.TreeTypes = []string{"selected-type"}
		sdk, err := Open(ctx, cfg, wmProvider(t, dir))
		require.NoError(t, err)
		closeSDK := sync.OnceValue(sdk.Close)
		t.Cleanup(func() { _ = closeSDK() })
		waitBoot(t, ctx, sdk)
		sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "Inline"})
		require.NoError(t, err)
		wmWrite(t, ctx, sp, 3)
		node := &treeNode{asked: make(chan string, 1), hold: true}
		p := node.join(t, ctx, sdk)

		round := make(chan error, 1)
		go func() { round <- syncMissing(ctx, sdk, sp.Id(), p) }()
		select {
		case id := <-node.asked:
			require.Equal(t, missingTreeId, id)
		case <-time.After(closeBound):
			require.FailNow(t, "the inline round does not ask the peer for the tree")
		}
		require.Zero(t, sdk.app.ParkedTreeCount(sp.Id()), "the round holds the tree")
		require.NoError(t, closeSDK())
		select {
		case err := <-round:
			require.NoError(t, err)
		case <-time.After(closeBound):
			require.FailNow(t, "the inline round does not end with Close")
		}
		assert.Equal(t, 1, sdk.app.ParkedTreeCount(sp.Id()), "the interrupted round parks its tree")
		requireBootReplay(t, ctx, dir, sp.Id())
	})
}

// treeNode is a peer that gives no tree: it refuses every tree request,
// or with hold set takes it and answers nothing until the request ends.
type treeNode struct {
	spacesyncproto.DRPCSpaceSyncUnimplementedServer
	// asked, when set, gets the id of each tree asked for, while it has
	// room.
	asked chan string
	hold  bool
}

func (n *treeNode) ObjectSyncRequestStream(msg *spacesyncproto.ObjectSyncMessage, stream spacesyncproto.DRPCSpaceSync_ObjectSyncRequestStreamStream) error {
	if n.asked != nil {
		select {
		case n.asked <- msg.ObjectId:
		default:
		}
	}
	if !n.hold {
		return spacesyncproto.ErrUnexpected
	}
	<-stream.Context().Done()
	return stream.Context().Err()
}

// join connects the node to sdk's peer pool and returns it as a peer.
func (n *treeNode) join(t *testing.T, ctx context.Context, sdk *SDK) peer.Peer {
	t.Helper()
	server := rpctest.NewTestServer()
	require.NoError(t, spacesyncproto.DRPCRegisterSpaceSync(server, n))
	p, err := server.Dial("tree-node")
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })
	require.NoError(t, sdk.app.Pool().AddPeer(ctx, p))
	return p
}

// syncMissing runs a round of spaceId's tree syncer with p that names
// missingTreeId as missing.
func syncMissing(ctx context.Context, sdk *SDK, spaceId string, p peer.Peer) error {
	h, err := sdk.app.GetSpace(ctx, spaceId)
	if err != nil {
		return err
	}
	return h.Inner().TreeSyncer().SyncAll(ctx, p, nil, []string{missingTreeId})
}

// requireBootReplay checks, with the SDK over dir closed, that spaceId
// stores changes and has no saved watermark: the next boot replays it.
func requireBootReplay(t *testing.T, ctx context.Context, dir, spaceId string) {
	t.Helper()
	require.Positive(t, headWatermark(t, ctx, dir, spaceId))
	assert.Zero(t, wmRead(t, dir, spaceId), "a saved watermark skips the boot replay")
}
