package spaceimpl

import (
	"context"
	"errors"
	"sync"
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

// indexNode is a sync node that compares one space and gives no tree.
type indexNode struct {
	spacesyncproto.DRPCSpaceSyncUnimplementedServer
	spaceId string

	mu sync.Mutex
	// trees are the ids its diff names.
	trees   []string
	diffErr error
	asked   map[string]int
}

func (n *indexNode) set(diffErr error, trees ...string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.diffErr, n.trees, n.asked = diffErr, trees, map[string]int{}
}

func (n *indexNode) askedFor(treeId string) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.asked[treeId]
}

func (n *indexNode) HeadSync(ctx context.Context, req *spacesyncproto.HeadSyncRequest) (*spacesyncproto.HeadSyncResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if req.SpaceId != n.spaceId {
		return nil, spacesyncproto.ErrUnexpected
	}
	if n.diffErr != nil {
		return nil, n.diffErr
	}
	d := ldiff.New(32, 256)
	for _, id := range n.trees {
		d.Set(ldiff.Element{Id: id, Head: "head"})
	}
	return headsync.HandleRangeRequest(ctx, d, req)
}

func (n *indexNode) ObjectSyncRequestStream(msg *spacesyncproto.ObjectSyncMessage, _ spacesyncproto.DRPCSpaceSync_ObjectSyncRequestStreamStream) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.asked[msg.ObjectId]++
	return spacesyncproto.ErrUnexpected
}

// join connects the node to e's App as every sync node of its network.
func (n *indexNode) join(t *testing.T, e *lifecycleEnv) {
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

// An owner's device seeds the index of a space only after a round that
// proves no index exists: a node that names the index without giving it,
// or fails the comparison, leaves the space unseeded, and a later Get
// seeds it once a round is clean.
func TestLazySeed_NeedsProofOfAbsence(t *testing.T) {
	e := newLifecycleEnv(t, "seed-proof")
	id := storedSpace(t, e.ctx, e.s.app)
	_, err := e.s.tsp.Add(e.ctx, techspace.SpaceIndexRecord{
		Id: id, Type: space.SpaceTypeAny, Name: "Stale", RemoteStatus: techspace.StatusActive,
	})
	require.NoError(t, err)
	_, err = e.s.tsp.SetLocalStatus(e.ctx, id, techspace.StatusActive)
	require.NoError(t, err)
	indexId, err := spaceIndexTreeId(id)
	require.NoError(t, err)
	node := &indexNode{spaceId: id}
	node.set(nil, indexId)
	node.join(t, e)

	get := func() space.Space {
		sp, a := e.load(t, id)
		a.seeds.Wait()
		return sp
	}
	assert.False(t, get().IndexSeeded(e.ctx), "the node names an index it does not give")
	assert.Positive(t, node.askedFor(indexId), "the round asked for the index")

	node.set(errors.New("diff failed"))
	assert.False(t, get().IndexSeeded(e.ctx), "the comparison failed")

	node.set(nil)
	sp := get()
	require.True(t, sp.IndexSeeded(e.ctx), "no node holds an index")
	assert.Equal(t, "Stale", sp.Info().Name)
}

// One seed runs per loaded space at a time.
func TestLazySeed_OneAtATime(t *testing.T) {
	e := newLifecycleEnv(t, "seed-slot")
	_, a := e.load(t, e.addSpace(t, techspace.SpaceIndexRecord{}))
	a.seeds.Wait()
	require.True(t, a.beginSeed())
	assert.False(t, a.beginSeed())
	a.endSeed()
	assert.True(t, a.beginSeed())
	a.endSeed()
}
