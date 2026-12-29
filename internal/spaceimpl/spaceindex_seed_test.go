package spaceimpl

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/anyproto/any-sync/app/ldiff"
	"github.com/anyproto/any-sync/commonspace/headsync"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/net/rpc/rpctest"
	"github.com/anyproto/any-sync/nodeconf"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/anyproto/any-sync-sdk/internal/spaceobjects"
	"github.com/anyproto/any-sync-sdk/internal/techspace"
	"github.com/anyproto/any-sync-sdk/space"
)

// roundsNode is a sync node that compares every space as empty and
// counts the comparisons of spaceId.
type roundsNode struct {
	spacesyncproto.DRPCSpaceSyncUnimplementedServer
	spaceId string
	rounds  atomic.Int32
}

func (n *roundsNode) HeadSync(ctx context.Context, req *spacesyncproto.HeadSyncRequest) (*spacesyncproto.HeadSyncResponse, error) {
	if req.SpaceId == n.spaceId {
		n.rounds.Add(1)
	}
	return headsync.HandleRangeRequest(ctx, ldiff.New(32, 256), req)
}

// ObjectSyncStream stays open: a stream that ends starts a sync round.
func (n *roundsNode) ObjectSyncStream(stream spacesyncproto.DRPCSpaceSync_ObjectSyncStreamStream) error {
	<-stream.Context().Done()
	return nil
}

// join connects the node to e's App as every sync node of its network.
func (n *roundsNode) join(t *testing.T, e *lifecycleEnv) {
	t.Helper()
	var conf nodeconf.Configuration
	require.NoError(t, yaml.Unmarshal([]byte(wtOfflineNodeConf), &conf))
	server := rpctest.NewTestServer()
	require.NoError(t, spacesyncproto.DRPCRegisterSpaceSync(server, n))
	for _, node := range conf.Nodes {
		if !node.HasType(nodeconf.NodeTypeTree) {
			continue
		}
		p, err := server.Dial(node.PeerId)
		require.NoError(t, err)
		t.Cleanup(func() { _ = p.Close() })
		require.NoError(t, e.s.app.Pool().AddPeer(e.ctx, p))
	}
}

// treeHeads returns the heads of treeId in sp, nil when sp has no such
// tree.
func (e *lifecycleEnv) treeHeads(t *testing.T, sp space.Space, treeId string) []string {
	t.Helper()
	all, err := sp.TreeHeads(e.ctx)
	require.NoError(t, err)
	i := slices.IndexFunc(all, func(th space.TreeHeads) bool { return th.TreeId == treeId })
	if i < 0 {
		return nil
	}
	return all[i].Heads
}

// Opening a space of the account whose index is not here asks the peers
// for it once and writes none, although no node lists one: another
// device may hold it.
func TestGet_WritesNoIndex(t *testing.T) {
	e := newLifecycleEnv(t, "get-no-index")
	id := storedSpace(t, e.ctx, e.s.app)
	node := &roundsNode{spaceId: id}
	node.join(t, e)
	_, err := e.s.tsp.Add(e.ctx, techspace.SpaceIndexRecord{
		Id: id, Type: space.SpaceTypeAny, Name: "Stale", LocalStatus: techspace.StatusActive, RemoteStatus: techspace.StatusActive,
	})
	require.NoError(t, err)

	a, err := e.s.attachment(e.ctx, id)
	require.NoError(t, err)
	require.NoError(t, a.sp.SyncHeads(e.ctx))
	loaded := node.rounds.Load()
	require.Positive(t, loaded)

	get := func() int32 {
		sp, a := e.load(t, id)
		a.background.Wait()
		assert.False(t, sp.IndexSeeded(e.ctx))
		assert.Empty(t, e.treeHeads(t, sp, sp.SpaceIndexObjectId()))
		return node.rounds.Load()
	}
	first := get()
	assert.Greater(t, first, loaded, "the first Get runs a round")
	// The space's own rounds may land in between, but not one per Get.
	const gets = 50
	last := first
	for range gets {
		last = get()
	}
	assert.Less(t, last-first, int32(gets), "a later Get runs none")
}

// SeedIndex writes the metadata from the tech-space row once, and keeps
// what the index already has.
func TestSeedIndex(t *testing.T) {
	e := newLifecycleEnv(t, "seed-index")
	id := e.addSpace(t, techspace.SpaceIndexRecord{Type: space.SpaceTypeAny, Name: "Mine", Description: "About", IconCID: "icon"})
	sp, _ := e.load(t, id)
	_, _, err := sp.Bundles().Ensure(e.ctx, space.EnsureBundleRequest{Id: "early/v1", Name: "Early", XKey: "early", Parts: []space.PartDraft{}})
	require.NoError(t, err)
	require.False(t, sp.IndexSeeded(e.ctx), "a bundle is no metadata")

	require.NoError(t, sp.SeedIndex(e.ctx))
	require.True(t, sp.IndexSeeded(e.ctx))
	indexId := sp.SpaceIndexObjectId()
	info, ok := readSpaceIndexRow(e.ctx, sp.store, indexId, id)
	require.True(t, ok)
	assert.Equal(t, "Mine", info.Name)
	assert.Equal(t, "About", info.Description)
	assert.Equal(t, "icon", info.IconCID)
	assert.Equal(t, space.SpaceTypeAny, info.SpaceType, "the header type stands in for a row without a space type")
	b, err := sp.Bundles().Get(e.ctx, "early/v1")
	require.NoError(t, err)
	assert.Len(t, b.Roots, 1)

	name := "Renamed"
	require.NoError(t, sp.SetMetadata(e.ctx, space.SetMetadataRequest{Name: &name}))
	before := e.treeHeads(t, sp, indexId)
	require.NoError(t, sp.SeedIndex(e.ctx))
	assert.Equal(t, before, e.treeHeads(t, sp, indexId), "a seeded index is left alone")
}

// Neither side of a 1-1 is its owner, and a guest is none, although its
// writes are refused as read-only.
func TestSeedIndex_OwnerOnly(t *testing.T) {
	e := newLifecycleEnv(t, "seed-index-owner")
	_, oneToOne, _ := e.loadedOneToOne(t)

	key, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	guestKey, err := crypto.EncodeKeyToString(key)
	require.NoError(t, err)
	e.wireGuestKeys()
	guest, _ := e.load(t, e.addSpace(t, techspace.SpaceIndexRecord{Type: space.SpaceTypeAny, GuestKey: guestKey}))

	for name, sp := range map[string]space.Space{"1-1": oneToOne, "guest": guest} {
		assert.ErrorIs(t, sp.SeedIndex(e.ctx), space.ErrInsufficientPermissions, name)
		assert.False(t, sp.IndexSeeded(e.ctx), name)
	}
}

// A handle kept across an evict does not load the space again, and a
// deleted space takes no index before its offload.
func TestSeedIndex_NotOnAClosedOrDeletedSpace(t *testing.T) {
	e := newLifecycleEnv(t, "seed-index-gone")
	evicted := e.addSpace(t, techspace.SpaceIndexRecord{Type: space.SpaceTypeAny})
	sp, _ := e.load(t, evicted)
	require.NoError(t, e.s.Evict(e.ctx, evicted))
	assert.ErrorIs(t, sp.SeedIndex(e.ctx), spaceobjects.ErrStoreClosed)
	e.requireNotLoaded(t, evicted)

	deleted := e.addSpace(t, techspace.SpaceIndexRecord{Type: space.SpaceTypeAny})
	sp, _ = e.load(t, deleted)
	_, err := e.s.tsp.SetRemoteStatus(e.ctx, deleted, techspace.StatusDeleted)
	require.NoError(t, err)
	assert.ErrorIs(t, sp.SeedIndex(e.ctx), space.ErrSpaceDeleted)
	assert.Empty(t, e.treeHeads(t, sp, sp.SpaceIndexObjectId()))
}

// A Derive that finds the row of a Derive that did not get to the seed,
// failed or still running, seeds the index.
func TestDerive_SeedsAfterAnotherStopped(t *testing.T) {
	e := newLifecycleEnv(t, "derive-unseeded")
	req := space.DeriveRequest{Seed: []byte("derive-unseeded/v1"), Name: "Derived"}
	id, _, err := e.s.loadDerived(e.ctx, req)
	require.NoError(t, err)
	_, ok := e.s.tsp.Get(e.ctx, id)
	require.True(t, ok, "the row is there")

	sp, err := e.s.Derive(e.ctx, req)
	require.NoError(t, err)
	assert.True(t, sp.IndexSeeded(e.ctx))
	assert.False(t, e.s.isUnseeded(id))
}

// Every one of concurrent Derives returns a seeded space, and the index
// is written once.
func TestDerive_Concurrent(t *testing.T) {
	e := newLifecycleEnv(t, "derive-concurrent")
	req := space.DeriveRequest{Seed: []byte("derive-concurrent/v1"), Name: "Derived"}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			sp, err := e.s.Derive(e.ctx, req)
			if assert.NoError(t, err) {
				assert.True(t, sp.IndexSeeded(e.ctx))
			}
		})
	}
	wg.Wait()
	sp, err := e.s.Derive(e.ctx, req)
	require.NoError(t, err)
	obj, err := sp.Debug().Object(e.ctx, sp.SpaceIndexObjectId())
	require.NoError(t, err)
	assert.Equal(t, 2, obj.TreeLen, "the root and one seed")
}
