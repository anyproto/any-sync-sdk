package spaceimpl

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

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
	// failures is how many questions for one entry fail before diffErr
	// applies.
	failures int
	asked    map[string]int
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
	if n.failures > 0 && req.Ranges[0].Elements && req.Ranges[0].From == req.Ranges[0].To {
		n.failures--
		return nil, errors.New("asked too early")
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

// ownedSpace stores a space of the account that syncs, under an active
// row and with no index. The space is not loaded.
func (e *lifecycleEnv) ownedSpace(t *testing.T, name string) string {
	t.Helper()
	id := storedSpace(t, e.ctx, e.s.app)
	_, err := e.s.tsp.Add(e.ctx, techspace.SpaceIndexRecord{
		Id: id, Type: space.SpaceTypeAny, Name: name, RemoteStatus: techspace.StatusActive,
	})
	require.NoError(t, err)
	_, err = e.s.tsp.SetLocalStatus(e.ctx, id, techspace.StatusActive)
	require.NoError(t, err)
	return id
}

// setSeedRetries sets the pauses of a seed for one test.
func setSeedRetries(t *testing.T, delays ...time.Duration) {
	t.Helper()
	prev := seedRetryDelays
	seedRetryDelays = delays
	t.Cleanup(func() { seedRetryDelays = prev })
}

// An owner's device seeds the index of a space only once its peers list
// none: a node that lists the index without giving it, or fails to
// answer, leaves the space unseeded, and a later Get seeds it.
func TestLazySeed_NeedsProofOfAbsence(t *testing.T) {
	setSeedRetries(t)
	e := newLifecycleEnv(t, "seed-proof")
	id := e.ownedSpace(t, "Stale")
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

// A seed that got no answer tries again by itself: the app may keep its
// handle and never call Get.
func TestLazySeed_RetriesWithoutAnAnswer(t *testing.T) {
	setSeedRetries(t, time.Millisecond, time.Millisecond)
	e := newLifecycleEnv(t, "seed-retry")
	id := e.ownedSpace(t, "Retried")
	node := &indexNode{spaceId: id, failures: 2}
	node.set(nil)
	node.join(t, e)

	sp, a := e.load(t, id)
	a.seeds.Wait()
	assert.True(t, sp.IndexSeeded(e.ctx))
}

// A node that lacks the space and is not given it, as for an account over
// its space limit, proves that the network holds no index.
func TestLazySeed_NodeLacksTheSpace(t *testing.T) {
	setSeedRetries(t)
	e := newLifecycleEnv(t, "seed-space-missing")
	id := e.ownedSpace(t, "Refused")
	node := &indexNode{spaceId: id}
	node.set(spacesyncproto.ErrSpaceMissing)
	node.join(t, e)

	sp, a := e.load(t, id)
	a.seeds.Wait()
	assert.True(t, sp.IndexSeeded(e.ctx))
}

// One seed runs per loaded space at a time.
func TestLazySeed_OneAtATime(t *testing.T) {
	e := newLifecycleEnv(t, "seed-slot")
	_, a := e.load(t, e.addSpace(t, techspace.SpaceIndexRecord{}))
	a.seeds.Wait()
	require.True(t, a.beginSeed())
	assert.False(t, a.endSeed(), "nobody asked again")
	require.True(t, a.beginSeed())
	assert.False(t, a.beginSeed(), "one seed is in flight")
	assert.True(t, a.endSeed(), "the seed asked for meanwhile")
	assert.False(t, a.beginSeed(), "the slot is kept for it")
	assert.True(t, a.endSeed())
	assert.False(t, a.endSeed())
}
