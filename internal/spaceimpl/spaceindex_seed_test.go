package spaceimpl

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/anyproto/any-sync/app/ldiff"
	"github.com/anyproto/any-sync/commonspace/headsync"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/net/rpc/rpctest"
	"github.com/anyproto/any-sync/nodeconf"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/anyproto/any-sync-sdk/internal/techspace"
	"github.com/anyproto/any-sync-sdk/space"
)

// treeHeads returns the heads of treeId in sp, nil when sp has no such
// tree.
func (e *lifecycleEnv) treeHeads(t *testing.T, sp space.Space, treeId string) []string {
	t.Helper()
	all, err := sp.TreeHeads(e.ctx)
	require.NoError(t, err)
	for _, th := range all {
		if th.TreeId == treeId {
			return th.Heads
		}
	}
	return nil
}

// roundsNode is a sync node that compares every space as empty and
// counts the comparisons.
type roundsNode struct {
	spacesyncproto.DRPCSpaceSyncUnimplementedServer
	rounds atomic.Int32
}

func (n *roundsNode) HeadSync(ctx context.Context, req *spacesyncproto.HeadSyncRequest) (*spacesyncproto.HeadSyncResponse, error) {
	n.rounds.Add(1)
	return headsync.HandleRangeRequest(ctx, ldiff.New(32, 256), req)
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

// Opening a space of the account whose index is not here asks the peers
// for it once and writes none, although no node lists one: another
// device may hold it.
func TestGet_WritesNoIndex(t *testing.T) {
	e := newLifecycleEnv(t, "get-no-index")
	node := &roundsNode{}
	node.join(t, e)
	id := storedSpace(t, e.ctx, e.s.app)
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
	assert.Equal(t, first, get(), "a later Get runs none")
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

// Neither side of a 1-1 is its owner.
func TestSeedIndex_OwnerOnly(t *testing.T) {
	e := newLifecycleEnv(t, "seed-index-owner")
	_, sp, _ := e.loadedOneToOne(t)
	assert.ErrorIs(t, sp.SeedIndex(e.ctx), space.ErrInsufficientPermissions)
	assert.False(t, sp.IndexSeeded(e.ctx))
}
