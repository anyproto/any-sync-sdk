package spaceobjects

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
)

// gappedObject is a resident object whose tree stored a peer's changes
// that failed to apply.
type gappedObject struct {
	*loadSession
	id  string
	obj *object.Object
	// failing makes every apply fail; applies counts the tries.
	failing atomic.Bool
	applies atomic.Int64
	// onApply runs inside every apply. Optional.
	onApply func()
}

// newGappedObject delivers three changes of another device to an open
// object while its applies fail.
func newGappedObject(t *testing.T) *gappedObject {
	t.Helper()
	a := newLoadEnv(t, "a")
	w := a.open(t, "writer", 1)
	objectId, _ := w.createWithHistory(3)
	w.close()
	payload := a.treePayload(t, objectId)
	a.closeApp()

	env := newLoadEnv(t, "b")
	g := &gappedObject{loadSession: env.open(t, "sdk", 1), id: objectId}
	var err error
	g.obj, err = g.st.PutTreeFromPayload(env.ctx, payload)
	require.NoError(t, err)
	ctrl := g.obj.Controller()
	hook := g.st.composedApplyHook(ctrl)
	ctrl.SetApplyHook(func(ctx context.Context, ch *crdt.Change, ids []string, res *crdt.ApplyResult) error {
		g.applies.Add(1)
		if g.onApply != nil {
			g.onApply()
		}
		if g.failing.Load() {
			return errors.New("disk")
		}
		return hook(ctx, ch, ids, res)
	})

	g.failing.Store(true)
	tree := g.obj.Tree()
	tree.Lock()
	_, err = tree.AddRawChanges(env.ctx, objecttree.RawChangesPayload{NewHeads: payload.Heads, RawChanges: payload.Changes})
	tree.Unlock()
	require.ErrorContains(t, err, "disk")
	require.True(t, g.st.gaps.Has(objectId))
	require.False(t, g.inspectTree(objectId).Complete())
	return g
}

// getResident is a Get that finds the Object still in the cache.
func (g *gappedObject) getResident() {
	g.t.Helper()
	obj, err := g.st.Get(g.env.ctx, g.id)
	require.NoError(g.t, err)
	require.Same(g.t, g.obj, obj, "the Object stays resident")
}

// requireCaughtUp checks that every stored change is applied.
func (g *gappedObject) requireCaughtUp() {
	g.t.Helper()
	assert.False(g.t, g.st.gaps.Has(g.id))
	assert.True(g.t, g.inspectTree(g.id).Complete())
	assert.Equal(g.t, map[string]string{"r0": "v0", "r1": "v1", "r2": "v2"}, ltTexts(g.t, g.state(g.id).rows))
}

// setGapRetry sets the pause after a first failed catch-up.
func setGapRetry(t *testing.T, d time.Duration) {
	t.Helper()
	restore := gapRetryMin
	gapRetryMin = d
	t.Cleanup(func() { gapRetryMin = restore })
}

// A resident object with changes that failed to apply replays them on the
// next Get: it does not have to leave the cache first, which Gets more
// frequent than its TTL never let it do.
func TestGet_CatchesUpAResidentGappedObject(t *testing.T) {
	g := newGappedObject(t)
	g.failing.Store(false)
	g.getResident()
	g.requireCaughtUp()

	applies := g.applies.Load()
	g.getResident()
	assert.Equal(t, applies, g.applies.Load(), "nothing is left to replay")
}

// A catch-up that fails leaves the object usable and gapped, and is not
// repeated before its pause ends, however many readers ask.
func TestGet_FailedCatchUpPauses(t *testing.T) {
	setGapRetry(t, time.Hour)
	g := newGappedObject(t)
	before := g.applies.Load()
	g.getResident()
	tried := g.applies.Load()
	require.Greater(t, tried, before, "the Get tries the replay")

	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			for range 20 {
				_, err := g.st.Get(g.env.ctx, g.id)
				assert.NoError(t, err)
			}
		})
	}
	wg.Wait()
	assert.Equal(t, tried, g.applies.Load())
	assert.True(t, g.st.gaps.Has(g.id))
}

// A caller whose context is over, or ends during the replay, leaves the
// object gapped without a pause: the next Get replays it.
func TestGet_AnEndedContextDoesNotPauseTheCatchUp(t *testing.T) {
	setGapRetry(t, time.Hour)
	t.Run("before the catch-up", func(t *testing.T) {
		g := newGappedObject(t)
		g.failing.Store(false)
		ctx, cancel := context.WithDeadline(g.env.ctx, time.Now().Add(-time.Second))
		defer cancel()
		before := g.applies.Load()
		obj, err := g.st.Get(ctx, g.id)
		require.NoError(t, err)
		require.Same(t, g.obj, obj)
		assert.Equal(t, before, g.applies.Load(), "no replay starts")

		g.getResident()
		g.requireCaughtUp()
	})
	t.Run("during the replay", func(t *testing.T) {
		g := newGappedObject(t)
		g.failing.Store(false)
		ctx, cancel := context.WithCancel(g.env.ctx)
		defer cancel()
		g.onApply = cancel
		before := g.applies.Load()
		_, err := g.st.Get(ctx, g.id)
		require.NoError(t, err)
		require.Greater(t, g.applies.Load(), before, "the replay starts")
		require.True(t, g.st.gaps.Has(g.id), "and does not finish")

		g.getResident()
		g.requireCaughtUp()
	})
}

// The replay of a catch-up can ask for its own object, as an apply hook
// does, and so can other readers: they get the Object at once, and one
// replay runs.
func TestGet_DuringACatchUpReturnsAtOnce(t *testing.T) {
	g := newGappedObject(t)
	g.failing.Store(false)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	g.onApply = func() {
		once.Do(func() {
			_, err := g.st.Get(g.env.ctx, g.id)
			assert.NoError(t, err)
			close(entered)
			<-release
		})
	}
	before := g.applies.Load()
	caughtUp := make(chan error, 1)
	go func() {
		_, err := g.st.Get(g.env.ctx, g.id)
		caughtUp <- err
	}()
	requireRecv(t, entered, "the replay")
	read := make(chan error, 1)
	go func() {
		_, err := g.st.Get(g.env.ctx, g.id)
		read <- err
	}()
	require.NoError(t, requireRecv(t, read, "a Get during the replay"))
	assert.True(t, g.st.gaps.Has(g.id), "the replay still runs")
	close(release)
	require.NoError(t, requireRecv(t, caughtUp, "the catch-up"))
	assert.Equal(t, before+3, g.applies.Load(), "each change applies once")
	g.requireCaughtUp()
}
