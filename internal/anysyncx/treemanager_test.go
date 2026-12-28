package anysyncx

import (
	"context"
	"errors"
	"testing"

	"github.com/anyproto/any-sync/commonspace/object/acl/list"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/treechangeproto"
	"github.com/anyproto/any-sync/commonspace/object/tree/treestorage"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/stretchr/testify/require"
)

// pushRegistry answers HasTree from a fixed set and serves every tree
// from GetTree, so the adapter's "new from this peer" detection can be
// pinned without any-sync internals.
type pushRegistry struct {
	stored map[string]bool
	trees  map[string]objecttree.ObjectTree
}

func (r *pushRegistry) GetTree(_ context.Context, _, treeId string) (objecttree.ObjectTree, error) {
	if tr, ok := r.trees[treeId]; ok {
		return tr, nil
	}
	return nil, ErrSpaceRegistryUnknown
}
func (r *pushRegistry) HasTree(_ context.Context, _, treeId string) (bool, error) {
	return r.stored[treeId], nil
}
func (r *pushRegistry) PutTree(context.Context, string, treestorage.TreeStorageCreatePayload) error {
	return nil
}
func (r *pushRegistry) MarkTreeDeleted(context.Context, string, string) error { return nil }
func (r *pushRegistry) DeleteTree(context.Context, string, string) error      { return nil }
func (r *pushRegistry) ShouldPullTree(context.Context, string, string, *treechangeproto.RawTreeChangeWithId, []string) bool {
	return true
}
func (r *pushRegistry) PullFirst(context.Context, string) []string { return nil }
func (r *pushRegistry) PullFirstTypes(string) []string             { return nil }
func (r *pushRegistry) ReleaseTree(string, string)                 {}

var ErrSpaceRegistryUnknown = context.Canceled

// A tree built for the first time under a peer's request context is
// reported as fetched from that peer; a tree that already existed, or
// a load without a peer in the context, is not.
func TestTreeManagerReportsPushedTrees(t *testing.T) {
	tm := newTreeManager()
	tm.registry = &pushRegistry{
		stored: map[string]bool{"existing": true},
		trees: map[string]objecttree.ObjectTree{
			"pushed":   headsTree{heads: []string{"h1", "h2"}},
			"existing": headsTree{heads: []string{"h3"}},
		},
	}
	var got []string
	tm.onFetched = func(spaceId, peerId, treeId string, heads []string) {
		got = append(got, spaceId+"/"+peerId+"/"+treeId+"/"+heads[0])
	}
	peerCtx := peer.CtxWithPeerId(context.Background(), "p1")

	_, err := tm.GetTree(peerCtx, "s1", "pushed")
	require.NoError(t, err)
	_, err = tm.GetTree(peerCtx, "s1", "existing")
	require.NoError(t, err)
	_, err = tm.GetTree(context.Background(), "s1", "pushed")
	require.NoError(t, err)
	_, err = tm.GetTree(peerCtx, "s1", "missing")
	require.Error(t, err)

	require.Equal(t, []string{"s1/p1/pushed/h1"}, got)
}

// A stored tree whose load fails for a missing read key is parked: it
// came by push, so no sync round holds it. A syncer that shares the
// parked set retries it.
func TestTreeManagerParksAStoredTreeWithoutItsReadKey(t *testing.T) {
	reg := &scriptedRegistry{
		fail: map[string]error{"stored": list.ErrNoReadKey, "absent": list.ErrNoReadKey, "broken": errors.New("disk")},
		has:  map[string]bool{"stored": true, "broken": true},
	}
	tm := newTreeManager()
	tm.registry = reg
	parked := newParkedSet()
	tm.onNoReadKey = func(_, treeId string) { parked.park(treeId) }
	for _, id := range []string{"stored", "absent", "broken"} {
		_, err := tm.GetTree(context.Background(), "space1", id)
		require.Error(t, err)
	}
	require.Equal(t, 1, parked.count())

	ts := newTreeSyncer("space1", reg, nil)
	ts.parked = parked
	delete(reg.fail, "stored")
	reg.calls = nil
	require.NoError(t, ts.SyncAll(context.Background(), fakePeer{id: "peer1"}, nil, nil))
	require.Equal(t, []string{"stored"}, reg.got())
	require.Zero(t, parked.count())
}
