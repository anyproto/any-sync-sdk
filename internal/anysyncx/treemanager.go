package anysyncx

import (
	"context"
	"errors"
	"slices"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/commonspace/object/acl/list"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/treechangeproto"
	"github.com/anyproto/any-sync/commonspace/object/tree/treestorage"
	"github.com/anyproto/any-sync/commonspace/object/treemanager"
	"github.com/anyproto/any-sync/net/peer"
)

// ErrSpaceRegistryUnset is returned when a tree is asked of a space
// loaded with no hooks wired, so with no attachment.
var ErrSpaceRegistryUnset = errors.New("anysyncx: space registry not set")

// SpaceRegistry is what the tree manager, the tree syncers and the sync
// jobs resolve trees through, by space id. The App's implementation
// (runtimeRegistry) routes each call to the TreeRegistry of the space's
// runtime.
type SpaceRegistry interface {
	// GetTree returns the live ObjectTree for (spaceId, treeId), loading
	// the object as needed. It never loads the space.
	GetTree(ctx context.Context, spaceId, treeId string) (objecttree.ObjectTree, error)

	// HasTree reports whether the tree already exists in local storage.
	HasTree(ctx context.Context, spaceId, treeId string) (bool, error)

	// PutTree stores a remote-built tree payload — used by sync when a
	// node delivers a tree we don't have yet.
	PutTree(ctx context.Context, spaceId string, payload treestorage.TreeStorageCreatePayload) error

	// MarkTreeDeleted is the soft-delete hook fired when the settings
	// tree announces a deletion. Implementations typically clean up
	// cached state; the actual storage delete happens via DeleteTree.
	MarkTreeDeleted(ctx context.Context, spaceId, treeId string) error

	// DeleteTree removes a tree's local state.
	DeleteTree(ctx context.Context, spaceId, treeId string) error

	// ShouldPullTree decides whether a locally-missing tree announced by
	// a head update should be fetched (selective sync by tree type).
	// root is the tree's raw root change carried by the update;
	// heads are the sender's current heads. Implementations returning
	// false are expected to record the heads so the sync diff converges
	// without the tree's change bodies. Full-sync deployments always
	// return true.
	ShouldPullTree(ctx context.Context, spaceId, treeId string, root *treechangeproto.RawTreeChangeWithId, heads []string) bool

	// PullFirst lists the trees of spaceId that a sync round handles
	// before its other trees, when the round has them to fetch, sync
	// or retry. nil when none. A round asks twice: what handling the
	// first answer brought in can add to the second. Called from sync
	// rounds, which can race a space's teardown: implementations read
	// what is local and stay free of side effects — no store built, no
	// tree fetched (ctx carries no peer).
	PullFirst(ctx context.Context, spaceId string) []string

	// PullFirstTypes lists the root changeTypes whose trees the space's
	// sync job materializes ahead of the other trees it fetched: types
	// and collections. nil = the space is synced one tree at a time,
	// within the round that found the trees, in diff order (the tech
	// space, selective sync).
	PullFirstTypes(spaceId string) []string

	// ReleaseTree closes the cached object of a tree the sync job
	// fetched and materialized once it has gone a second unused,
	// instead of at the cache's TTL: a backlog loads objects faster than
	// the TTL evicts them. A later GetTree loads it again.
	ReleaseTree(spaceId, treeId string)
}

// treeManagerAdapter implements treemanager.TreeManager by routing
// every call through SpaceRegistry.
type treeManagerAdapter struct {
	registry SpaceRegistry
	// onFetched reports a tree that did not exist locally and was built
	// from the peer named by the request context: a head update for an
	// unknown tree makes any-sync pull it whole from the sender through
	// GetTree, and that pull is the tree's sync with the sender. nil-safe.
	onFetched func(spaceId, peerId, treeId string, heads []string)
	// onNoReadKey reports a stored tree whose load failed for a missing
	// read key. A tree that arrived by push is in no sync round, and no
	// later diff names it. nil-safe.
	onNoReadKey func(spaceId, treeId string)
}

func newTreeManager() *treeManagerAdapter { return &treeManagerAdapter{} }

func (t *treeManagerAdapter) Init(_ *app.App) error         { return nil }
func (t *treeManagerAdapter) Name() string                  { return treemanager.CName }
func (t *treeManagerAdapter) Run(_ context.Context) error   { return nil }
func (t *treeManagerAdapter) Close(_ context.Context) error { return nil }

func (t *treeManagerAdapter) GetTree(ctx context.Context, spaceId, treeId string) (objecttree.ObjectTree, error) {
	if t.registry == nil {
		return nil, ErrSpaceRegistryUnset
	}
	peerId, _ := peer.CtxPeerId(ctx)
	report := peerId != "" && t.onFetched != nil
	if report {
		existed, err := t.registry.HasTree(ctx, spaceId, treeId)
		report = err == nil && !existed
	}
	tree, err := t.registry.GetTree(ctx, spaceId, treeId)
	if err != nil && t.onNoReadKey != nil && errors.Is(err, list.ErrNoReadKey) {
		if stored, hErr := t.registry.HasTree(ctx, spaceId, treeId); hErr == nil && stored {
			t.onNoReadKey(spaceId, treeId)
		}
	}
	if err != nil || !report || tree == nil {
		return tree, err
	}
	tree.Lock()
	heads := slices.Clone(tree.Heads())
	tree.Unlock()
	t.onFetched(spaceId, peerId, treeId, heads)
	return tree, nil
}

func (t *treeManagerAdapter) ValidateAndPutTree(ctx context.Context, spaceId string, payload treestorage.TreeStorageCreatePayload) error {
	if t.registry == nil {
		return ErrSpaceRegistryUnset
	}
	return t.registry.PutTree(ctx, spaceId, payload)
}

func (t *treeManagerAdapter) MarkTreeDeleted(ctx context.Context, spaceId, treeId string) error {
	if t.registry == nil {
		return ErrSpaceRegistryUnset
	}
	return t.registry.MarkTreeDeleted(ctx, spaceId, treeId)
}

func (t *treeManagerAdapter) DeleteTree(ctx context.Context, spaceId, treeId string) error {
	if t.registry == nil {
		return ErrSpaceRegistryUnset
	}
	return t.registry.DeleteTree(ctx, spaceId, treeId)
}
