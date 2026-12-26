package spaceobjects

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/treestorage"
	"github.com/anyproto/any-sync/commonspace/objecttreebuilder"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/object"
)

// TestLoad_FailedOpenGapsStoredTree checks that a load that fails while
// the storage holds the tree's changes above the object's watermark, as
// a pull cut off after its first batch leaves it, puts the object in the
// gap set, whatever the open fails with. A failed load with nothing
// stored above the watermark, and one of a missing or deleted tree,
// leave no gap.
func TestLoad_FailedOpenGapsStoredTree(t *testing.T) {
	env := newLoadEnv(t, "a")
	w := env.open(t, "writer", 1)
	objectId, _ := w.createWithHistory(3)
	watermark := w.get(objectId).Controller().MaxAddSeq()
	w.close()
	entry, err := env.space(t).Storage().HeadStorage().GetEntry(env.ctx, objectId)
	require.NoError(t, err)
	require.Equal(t, watermark, entry.LastAddSeq, "the writer applied every stored change")

	canceled := fmt.Errorf("pull: %w", context.Canceled)
	failed := errors.New("pull failed")
	for _, tc := range []struct {
		name   string
		db     string // "writer" has applied the tree; any other name starts empty
		err    error
		cancel bool // the open cancels the load's ctx before it fails
		gap    bool
	}{
		{name: "canceled above the watermark", db: "canceled", err: canceled, gap: true},
		{name: "ctx done above the watermark", db: "done", err: failed, cancel: true, gap: true},
		{name: "failed with a live ctx", db: "failed", err: failed, gap: true},
		{name: "nothing above the watermark", db: "writer", err: canceled},
		{name: "missing tree", db: "missing", err: treestorage.ErrUnknownTreeId, cancel: true},
		{name: "deleted tree", db: "deleted", err: spacestorage.ErrTreeStorageAlreadyDeleted, cancel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(env.ctx)
			defer cancel()
			st, gaps := openFailingStore(t, env, tc.db, func() error {
				if tc.cancel {
					cancel()
				}
				return tc.err
			})
			// The loader runs here, so that the open cancels its ctx.
			_, err := st.load(ctx, objectId, loadInput{})
			require.ErrorIs(t, err, tc.err)
			assert.Equal(t, tc.gap, gaps.Has(objectId))
		})
	}
}

// TestLoad_FailedRebuildKeepsGapOfStoredTree checks that a rebuild that
// fails after the tree opened keeps the object in the gap set while the
// storage holds the tree's changes above the object's watermark, and
// takes it out when nothing is stored above.
func TestLoad_FailedRebuildKeepsGapOfStoredTree(t *testing.T) {
	env := newLoadEnv(t, "a")
	b := env.open(t, "behind", 1)
	objectId, _ := b.createWithHistory(2)
	b.close()
	c := env.open(t, "current", 1)
	c.appendHistory(c.get(objectId), 2, 2)
	c.close()

	for _, tc := range []struct {
		db  string
		gap bool
	}{
		{db: "behind", gap: true},
		{db: "current"},
	} {
		t.Run(tc.db, func(t *testing.T) {
			ctx, cancel := context.WithCancel(env.ctx)
			defer cancel()
			// The new handler version rebuilds the object; the load's ctx
			// ends as its tree opens, so the rebuild fails after the open.
			st, gaps := storeOver{db: tc.db, space: openedTreeSpace{Space: env.space(t), opened: cancel}, version: 2}.open(t, env)
			_, err := st.load(ctx, objectId, loadInput{})
			require.ErrorIs(t, err, context.Canceled)
			require.ErrorContains(t, err, "reindex")
			assert.Equal(t, tc.gap, gaps.Has(objectId))
		})
	}
}

// TestLoad_CutOffWhileStoreClosesGapsStoredTree checks that a load cut
// off after Close started puts a tree stored above the object's
// watermark in the gap set.
func TestLoad_CutOffWhileStoreClosesGapsStoredTree(t *testing.T) {
	env := newLoadEnv(t, "a")
	w := env.open(t, "writer", 1)
	objectId, _ := w.createWithHistory(3)
	w.close()

	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	st, gaps := openFailingStore(t, env, "closing", func() error {
		once.Do(func() { close(entered) })
		<-release
		return context.Canceled
	})
	got, closed := make(chan error, 1), make(chan error, 1)
	go func() {
		_, err := st.Get(env.ctx, objectId)
		got <- err
	}()
	requireRecv(t, entered, "the tree open")
	go func() { closed <- st.Close() }()
	require.Eventually(t, st.Closed, 10*time.Second, time.Millisecond)
	close(release)
	require.Error(t, requireRecv(t, got, "the load"))
	require.NoError(t, requireRecv(t, closed, "the close"))
	assert.True(t, gaps.Has(objectId))
}

// requireRecv returns the next value of ch, failing the test when what
// does not deliver one in time.
func requireRecv[T any](t *testing.T, ch <-chan T, what string) (v T) {
	t.Helper()
	select {
	case v = <-ch:
	case <-time.After(10 * time.Second):
		require.FailNow(t, "timed out", what)
	}
	return v
}

// openFailingStore starts a store over the named database whose tree
// opens fail with the error fail returns, and returns it with its gap
// set.
func openFailingStore(t *testing.T, e *loadEnv, name string, fail func() error) (*Store, *GapSet) {
	t.Helper()
	return storeOver{db: name, space: failingTreeSpace{Space: e.space(t), fail: fail}, version: 1}.open(t, e)
}

// storeOver is a store of the env's space, reached through space, over
// the named database at the given handler version.
type storeOver struct {
	db      string
	space   commonspace.Space
	version int
}

// open starts the store and returns it with its gap set.
func (o storeOver) open(t *testing.T, e *loadEnv) (*Store, *GapSet) {
	t.Helper()
	db, err := anystore.Open(e.ctx, filepath.Join(e.dir, o.db+".db"), nil)
	require.NoError(t, err)
	st := NewStore(StoreConfig{
		Space: o.space, DB: db, SignKey: e.signKey, SpaceId: e.spaceId,
		Alloc: object.NewVersionAllocator(""), ExtTypes: ltTypes(o.version, e.probe),
	})
	t.Cleanup(func() {
		_ = st.Close()
		_ = db.Close()
	})
	require.NoError(t, st.EnsureApplySeq(e.ctx))
	gaps := NewGapSet()
	st.SetGapSet(gaps)
	return st, gaps
}

// failingTreeSpace is a space whose tree builds fail with the error
// fail returns, and run when it returns nil.
type failingTreeSpace struct {
	commonspace.Space
	fail func() error
}

func (s failingTreeSpace) TreeBuilder() objecttreebuilder.TreeBuilder {
	return failingTreeBuilder{TreeBuilder: s.Space.TreeBuilder(), fail: s.fail}
}

type failingTreeBuilder struct {
	objecttreebuilder.TreeBuilder
	fail func() error
}

func (b failingTreeBuilder) BuildTree(ctx context.Context, id string, opts objecttreebuilder.BuildTreeOpts) (objecttree.ObjectTree, error) {
	if err := b.fail(); err != nil {
		return nil, err
	}
	return b.TreeBuilder.BuildTree(ctx, id, opts)
}

// openedTreeSpace is a space that runs opened after every tree build.
type openedTreeSpace struct {
	commonspace.Space
	opened func()
}

func (s openedTreeSpace) TreeBuilder() objecttreebuilder.TreeBuilder {
	return openedTreeBuilder{TreeBuilder: s.Space.TreeBuilder(), opened: s.opened}
}

// openedTreeBuilder runs opened after every BuildTree.
type openedTreeBuilder struct {
	objecttreebuilder.TreeBuilder
	opened func()
}

func (b openedTreeBuilder) BuildTree(ctx context.Context, id string, opts objecttreebuilder.BuildTreeOpts) (objecttree.ObjectTree, error) {
	tree, err := b.TreeBuilder.BuildTree(ctx, id, opts)
	b.opened()
	return tree, err
}
