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

// TestLoad_FailedOpenGapsStoredTree checks that a load cut off while the
// storage holds the tree's changes above the object's watermark, as a
// pull cut off after its first batch leaves it, puts the object in the
// gap set, whether the open fails with context.Canceled or the load's
// ctx is done by then. A load that fails for another reason with a live
// ctx, a cut-off load with nothing stored above the watermark, and one
// of a missing or deleted tree leave no gap.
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
		{name: "failed with a live ctx", db: "failed", err: failed},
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
			_, err := st.Get(ctx, objectId)
			require.ErrorIs(t, err, tc.err)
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
	db, err := anystore.Open(e.ctx, filepath.Join(e.dir, name+".db"), nil)
	require.NoError(t, err)
	st := NewStore(StoreConfig{
		Space: failingTreeSpace{Space: e.space(t), fail: fail}, DB: db, SignKey: e.signKey, SpaceId: e.spaceId,
		Alloc: object.NewVersionAllocator(""), ExtTypes: ltTypes(1, e.probe),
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
// fail returns.
type failingTreeSpace struct {
	commonspace.Space
	fail func() error
}

func (s failingTreeSpace) TreeBuilder() objecttreebuilder.TreeBuilder {
	return failingTreeBuilder{TreeBuilder: s.Space.TreeBuilder(), fail: s.fail}
}

// failingTreeBuilder fails every BuildTree with the error fail returns.
type failingTreeBuilder struct {
	objecttreebuilder.TreeBuilder
	fail func() error
}

func (b failingTreeBuilder) BuildTree(context.Context, string, objecttreebuilder.BuildTreeOpts) (objecttree.ObjectTree, error) {
	return nil, b.fail()
}
