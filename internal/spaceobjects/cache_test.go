package spaceobjects

import (
	"context"
	"testing"

	"github.com/anyproto/any-sync/app/ocache2"
	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/treestorage"
	"github.com/anyproto/any-sync/commonspace/objecttreebuilder"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/object"
)

// stubCache is an object cache over load, with no idle eviction.
func stubCache(load func(ctx context.Context, id string) (*object.Object, error)) *objectCache {
	return ocache2.New(func(ctx context.Context, id string, _ loadInput) (*object.Object, error) {
		return load(ctx, id)
	}, ocache2.Options{})
}

// TestGet_LoadOpensTreeWithCallersPeer checks that the peer a Get's ctx
// names is the one the tree open of its load sees, and that a Get whose
// ctx names none opens with none.
func TestGet_LoadOpensTreeWithCallersPeer(t *testing.T) {
	env := newLoadEnv(t, "a")
	w := env.open(t, "writer", 1)
	objectId, _ := w.createWithHistory(1)
	w.close()

	var peers []string
	sp := peerTreeSpace{Space: env.space(t), peers: &peers}
	st, _ := storeOver{db: "reader", space: sp, version: 1}.open(t, env)

	_, err := st.Get(peer.CtxWithPeerId(env.ctx, "peerA"), objectId)
	require.ErrorIs(t, err, treestorage.ErrUnknownTreeId)
	_, err = st.Get(env.ctx, objectId)
	require.ErrorIs(t, err, treestorage.ErrUnknownTreeId)
	assert.Equal(t, []string{"peerA", ""}, peers)
}

// peerTreeSpace is a space whose tree builds fail as a missing tree
// after recording the peer their ctx names.
type peerTreeSpace struct {
	commonspace.Space
	peers *[]string
}

func (s peerTreeSpace) TreeBuilder() objecttreebuilder.TreeBuilder {
	return peerTreeBuilder{TreeBuilder: s.Space.TreeBuilder(), peers: s.peers}
}

type peerTreeBuilder struct {
	objecttreebuilder.TreeBuilder
	peers *[]string
}

func (b peerTreeBuilder) BuildTree(ctx context.Context, _ string, _ objecttreebuilder.BuildTreeOpts) (objecttree.ObjectTree, error) {
	id, _ := peer.CtxPeerId(ctx)
	*b.peers = append(*b.peers, id)
	return nil, treestorage.ErrUnknownTreeId
}
