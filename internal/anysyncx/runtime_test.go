package anysyncx

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anyproto/any-sync/auth/authclient"
	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/treechangeproto"
	"github.com/anyproto/any-sync/commonspace/object/tree/treestorage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/syncstatus"
)

var (
	errTestAttach = errors.New("test: attach failed")
	errTestStart  = errors.New("test: start failed")
	errTestGet    = errors.New("test: get tree failed")
)

const (
	// waitTimeout bounds every wait for a result a test expects.
	waitTimeout = 10 * time.Second
	// stillBlocked is how long a test watches a call it expects to block.
	stillBlocked = 100 * time.Millisecond
)

// recvWithin returns what ch delivers, failing the test when nothing
// comes within d.
func recvWithin[T any](t *testing.T, ch <-chan T, d time.Duration, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(d):
		require.FailNow(t, what+": timed out")
		var zero T
		return zero
	}
}

// recv is recvWithin waitTimeout.
func recv[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	return recvWithin(t, ch, waitTimeout, what)
}

// requireBlocked checks ch delivers nothing for stillBlocked.
func requireBlocked[T any](t *testing.T, ch <-chan T, what string) {
	t.Helper()
	select {
	case <-ch:
		require.FailNow(t, what+": returned, should block")
	case <-time.After(stillBlocked):
	}
}

// publishSpace enters sp in h's table as a published runtime, the way a
// finished load leaves it.
func publishSpace(h *spaceSyncHandler, sp commonspace.Space) *spaceRuntime {
	rt := newSpaceRuntime(nil, sp.Id())
	rt.cs = sp
	close(rt.ready)
	h.put(rt)
	return rt
}

// syncerOf returns the registered tree syncer of id, nil when none.
func syncerOf(a *App, id string) *treeSyncerAdapter {
	a.syncersMu.Lock()
	defer a.syncersMu.Unlock()
	return a.syncers[id]
}

// storeRefs reports the references held on id's store; open is false
// when the provider holds no store for id.
func storeRefs(a *App, id string) (refs int, open bool) {
	a.storage.mu.Lock()
	defer a.storage.mu.Unlock()
	e, ok := a.storage.stores[id]
	if !ok {
		return 0, false
	}
	return e.refs, true
}

// requireGone checks nothing of id's runtime is left: no table entry, no
// cache entry, no tree syncer, no storage reference.
func requireGone(t *testing.T, a *App, id string) {
	t.Helper()
	assert.Nil(t, a.sync.runtime(id), "runtime in the table")
	_, ok := a.PeekSpace(id)
	assert.False(t, ok, "space in the cache")
	assert.Nil(t, syncerOf(a, id), "tree syncer registered")
	_, open := storeRefs(a, id)
	assert.False(t, open, "storage held")
}

// testHooks admits every load and attaches a testAttachment that setup,
// when set, scripts; a setup error fails Attach. It counts, per space,
// the attachments built and not yet closed.
type testHooks struct {
	mu       sync.Mutex
	setup    func(att *testAttachment) error
	built    []*testAttachment
	alive    map[string]int
	maxAlive int
}

// newTestHooks wires hooks scripted by setup into a.
func newTestHooks(a *App, setup func(att *testAttachment) error) *testHooks {
	h := &testHooks{setup: setup, alive: map[string]int{}}
	a.SetSpaceHooks(h)
	return h
}

func (h *testHooks) Admit(context.Context, string) error { return nil }

func (h *testHooks) Attach(_ context.Context, sp commonspace.Space) (SpaceAttachment, error) {
	att := &testAttachment{h: h, sp: sp, initDone: sp.KeyValue() != nil && sp.TreeSyncer() != nil}
	h.mu.Lock()
	setup := h.setup
	h.mu.Unlock()
	if setup != nil {
		if err := setup(att); err != nil {
			return nil, err
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.built = append(h.built, att)
	h.alive[sp.Id()]++
	h.maxAlive = max(h.maxAlive, h.alive[sp.Id()])
	return att, nil
}

// attachments lists the attachments built for id, oldest first.
func (h *testHooks) attachments(id string) []*testAttachment {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(h.built), func(att *testAttachment) bool { return att.sp.Id() != id })
}

// aliveCounts reports the attachments of id alive and the most of any
// space ever alive at once.
func (h *testHooks) aliveCounts(id string) (alive, maxAlive int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.alive[id], h.maxAlive
}

func (h *testHooks) closed(att *testAttachment) {
	h.mu.Lock()
	h.alive[att.sp.Id()]--
	h.mu.Unlock()
}

// testAttachment is a SpaceAttachment whose calls a test scripts. It
// records the trees asked of it and its closes.
type testAttachment struct {
	h  *testHooks
	sp commonspace.Space
	// initDone: Attach found the commonspace initialised.
	initDone bool

	// Set by the hooks' setup; nil does nothing.
	start      func(ctx, life context.Context) error
	getTree    func(ctx context.Context, treeId string) error
	onClose    func()
	firstTypes []string

	mu     sync.Mutex
	life   context.Context
	gets   []string
	closes int
	// drains lists the drained flag of each Close.
	drains []bool
	// late counts the calls that reached the attachment after its Close.
	late int
}

func (att *testAttachment) GetTree(ctx context.Context, treeId string) (objecttree.ObjectTree, error) {
	att.mu.Lock()
	att.gets = append(att.gets, treeId)
	if att.closes > 0 {
		att.late++
	}
	att.mu.Unlock()
	if att.getTree != nil {
		return nil, att.getTree(ctx, treeId)
	}
	return nil, nil
}

func (*testAttachment) HasTree(context.Context, string) (bool, error) { return false, nil }

func (*testAttachment) PutTree(context.Context, treestorage.TreeStorageCreatePayload) error {
	return nil
}

func (*testAttachment) MarkTreeDeleted(context.Context, string) error { return nil }

func (*testAttachment) DeleteTree(context.Context, string) error { return nil }

func (*testAttachment) ShouldPullTree(context.Context, string, *treechangeproto.RawTreeChangeWithId, []string) bool {
	return true
}

func (*testAttachment) PullFirst(context.Context) []string { return nil }

func (att *testAttachment) PullFirstTypes() []string { return att.firstTypes }

func (*testAttachment) ReleaseTree(string) {}

func (att *testAttachment) Start(ctx, life context.Context) error {
	att.mu.Lock()
	att.life = life
	att.mu.Unlock()
	if att.start != nil {
		return att.start(ctx, life)
	}
	return nil
}

func (att *testAttachment) Close(drained bool) error {
	if att.onClose != nil {
		att.onClose()
	}
	att.mu.Lock()
	att.closes++
	att.drains = append(att.drains, drained)
	att.mu.Unlock()
	att.h.closed(att)
	return nil
}

func (att *testAttachment) closeCount() int {
	att.mu.Lock()
	defer att.mu.Unlock()
	return att.closes
}

// closeDrains lists the drained flag of each Close, in order.
func (att *testAttachment) closeDrains() []bool {
	att.mu.Lock()
	defer att.mu.Unlock()
	return slices.Clone(att.drains)
}

func (att *testAttachment) lateCalls() int {
	att.mu.Lock()
	defer att.mu.Unlock()
	return att.late
}

func (att *testAttachment) gotTrees() []string {
	att.mu.Lock()
	defer att.mu.Unlock()
	return slices.Clone(att.gets)
}

func (att *testAttachment) lifeCtx() context.Context {
	att.mu.Lock()
	defer att.mu.Unlock()
	return att.life
}

// firstAttachment returns a setup that scripts only the first attachment
// built.
func firstAttachment(script func(att *testAttachment) error) func(att *testAttachment) error {
	var n atomic.Int32
	return func(att *testAttachment) error {
		if n.Add(1) > 1 {
			return nil
		}
		return script(att)
	}
}

// A call before the publish fails without wait; with wait it waits for
// the publish, bounded by its ctx and by the runtime's.
func TestSpaceRuntime_HoldBeforePublish(t *testing.T) {
	ctx := context.Background()

	t.Run("no wait", func(t *testing.T) {
		r := newSpaceRuntime(nil, "sp")
		t.Cleanup(r.cancel)
		_, err := r.hold(ctx, false)
		require.ErrorIs(t, err, ErrSpaceClosing)
		_, _, err = r.enter(ctx, false)
		require.ErrorIs(t, err, ErrSpaceClosing)
	})

	t.Run("waits for the publish", func(t *testing.T) {
		r := newSpaceRuntime(nil, "sp")
		t.Cleanup(r.cancel)
		held := make(chan error, 1)
		go func() {
			release, err := r.hold(ctx, true)
			if err == nil {
				release()
			}
			held <- err
		}()
		requireBlocked(t, held, "a hold before the publish")
		close(r.ready)
		require.NoError(t, recv(t, held, "the hold"))
	})

	t.Run("bounded by ctx", func(t *testing.T) {
		r := newSpaceRuntime(nil, "sp")
		t.Cleanup(r.cancel)
		callCtx, cancel := context.WithCancel(ctx)
		held := make(chan error, 1)
		go func() {
			_, err := r.hold(callCtx, true)
			held <- err
		}()
		requireBlocked(t, held, "a hold before the publish")
		cancel()
		require.ErrorIs(t, recv(t, held, "the hold"), context.Canceled)
	})

	t.Run("bounded by the runtime", func(t *testing.T) {
		r := newSpaceRuntime(nil, "sp")
		held := make(chan error, 1)
		go func() {
			_, err := r.hold(ctx, true)
			held <- err
		}()
		requireBlocked(t, held, "a hold before the publish")
		r.cancel()
		require.ErrorIs(t, recv(t, held, "the hold"), ErrSpaceClosing)
	})
}

// seal refuses new calls at once and returns when the last call inside
// has left.
func TestSpaceRuntime_SealWaitsForCallsInside(t *testing.T) {
	ctx := context.Background()
	r := newSpaceRuntime(nil, "sp")
	t.Cleanup(r.cancel)
	close(r.ready)
	require.True(t, r.published())

	first, err := r.hold(ctx, false)
	require.NoError(t, err)
	second, err := r.hold(ctx, true)
	require.NoError(t, err)

	sealed := make(chan struct{})
	go func() {
		r.seal()
		close(sealed)
	}()
	require.Eventually(t, func() bool { return !r.published() }, waitTimeout, time.Millisecond)
	_, err = r.hold(ctx, false)
	assert.ErrorIs(t, err, ErrSpaceClosing)
	_, err = r.hold(ctx, true)
	assert.ErrorIs(t, err, ErrSpaceClosing)

	first()
	requireBlocked(t, sealed, "seal with a call inside")
	second()
	recv(t, sealed, "seal")

	idle := newSpaceRuntime(nil, "idle")
	t.Cleanup(idle.cancel)
	close(idle.ready)
	done := make(chan struct{})
	go func() {
		idle.seal()
		close(done)
	}()
	recv(t, done, "seal with no call inside")
}

// enter's ctx ends when the runtime starts to close, and with the
// release.
func TestSpaceRuntime_EnterCtxEndsWithTheRuntime(t *testing.T) {
	ctx := context.Background()
	r := newSpaceRuntime(nil, "sp")
	close(r.ready)

	releasedCtx, release, err := r.enter(ctx, false)
	require.NoError(t, err)
	release()
	require.ErrorIs(t, releasedCtx.Err(), context.Canceled)

	callCtx, release, err := r.enter(ctx, false)
	require.NoError(t, err)
	defer release()
	require.NoError(t, callCtx.Err())
	r.cancel()
	recv(t, callCtx.Done(), "the call's ctx")
	assert.ErrorIs(t, callCtx.Err(), context.Canceled)
}

// A load attaches over the initialised commonspace and starts the
// attachment before it publishes: Start sees the runtime in the table,
// not published, not served, not in the cache, its tree syncer not
// registered. The published handle carries the attachment, and the
// attachment's life ends with the runtime.
func TestLoadSpace_AttachesAfterInitAndStartsBeforePublish(t *testing.T) {
	ctx := context.Background()
	a := newOfflineApp(t)
	sp := deriveTestSpace(t, a, "test.runtime.order", true)
	type seen struct {
		inTable, published, served, listed, cached, syncer bool
		lifeErr                                            error
	}
	var atStart seen
	hooks := newTestHooks(a, func(att *testAttachment) error {
		att.start = func(_, life context.Context) error {
			rt := a.sync.runtime(sp.id)
			_, err := a.sync.getSpace(sp.id)
			_, cached := a.PeekSpace(sp.id)
			atStart = seen{
				inTable:   rt != nil,
				published: rt != nil && rt.published(),
				served:    err == nil,
				listed: slices.ContainsFunc(a.sync.snapshotSpaces(), func(cs commonspace.Space) bool {
					return cs.Id() == sp.id
				}),
				cached:  cached,
				syncer:  syncerOf(a, sp.id) != nil,
				lifeErr: life.Err(),
			}
			return nil
		}
		return nil
	})

	h, err := sp.load(ctx, a)
	require.NoError(t, err)
	atts := hooks.attachments(sp.id)
	require.Len(t, atts, 1)
	att := atts[0]
	assert.True(t, att.initDone, "Attach before Init")
	assert.Same(t, h.Inner(), att.sp, "Attach got another commonspace")
	assert.Same(t, att, h.Attachment())
	assert.Equal(t, seen{inTable: true}, atStart)

	rt := a.sync.runtime(sp.id)
	require.NotNil(t, rt)
	assert.True(t, rt.published())
	assert.NotNil(t, syncerOf(a, sp.id))
	require.NoError(t, att.lifeCtx().Err())
	closed, err := rt.TryClose(0)
	require.NoError(t, err)
	assert.False(t, closed, "the cache's idle close")
	assert.True(t, rt.published())

	require.NoError(t, a.EvictSpace(ctx, sp.id))
	assert.ErrorIs(t, att.lifeCtx().Err(), context.Canceled, "life outlived the runtime")
	assert.Equal(t, 1, att.closeCount())
	requireGone(t, a, sp.id)
}

// A load whose Attach or Start fails returns the error and closes what it
// built: the attachment once when it was built, the commonspace, the
// storage reference; no runtime is left. The storage holds no reference
// a delete would refuse, the space then loads again, and its storage is
// deleted once it is closed.
func TestLoadSpace_FailedAttachmentClosesTheLoad(t *testing.T) {
	for _, tc := range []struct {
		name  string
		err   error
		built int
	}{
		{"attach", errTestAttach, 0},
		{"start", errTestStart, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			a := newOfflineApp(t)
			sp := deriveTestSpace(t, a, "test.runtime.fail."+tc.name, true)
			hooks := newTestHooks(a, firstAttachment(func(att *testAttachment) error {
				if tc.err == errTestAttach {
					return errTestAttach
				}
				att.start = func(context.Context, context.Context) error { return errTestStart }
				return nil
			}))

			_, err := sp.load(ctx, a)
			require.ErrorIs(t, err, tc.err)
			requireGone(t, a, sp.id)
			atts := hooks.attachments(sp.id)
			require.Len(t, atts, tc.built)
			for _, att := range atts {
				assert.Equal(t, 1, att.closeCount())
				assert.ErrorIs(t, att.lifeCtx().Err(), context.Canceled)
			}
			require.NoError(t, deleteStorage(ctx, a, sp.id))
			assert.False(t, a.SpaceExists(sp.id))

			h, err := sp.load(ctx, a)
			require.NoError(t, err)
			require.NotNil(t, h.Attachment())
			require.NoError(t, a.EvictSpace(ctx, sp.id))
			requireGone(t, a, sp.id)

			require.NoError(t, deleteStorage(ctx, a, sp.id))
			assert.False(t, a.SpaceExists(sp.id))
		})
	}
}

// deleteStorage deletes id's storage in a section that closes the space.
func deleteStorage(ctx context.Context, a *App, id string) error {
	return a.WithSpaceClosed(ctx, id, func(ctx context.Context) error {
		return a.DeleteSpaceStorage(ctx, id)
	})
}

// A registry call for a space whose attachment is still starting waits
// for the publish, then runs in the attachment; when the load fails it
// fails with ErrSpaceClosing and reaches no attachment.
func TestRuntimeRegistry_CallDuringStartWaitsForPublish(t *testing.T) {
	for _, tc := range []struct {
		name     string
		startErr error
	}{
		{"published", nil},
		{"load fails", errTestStart},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			a := newOfflineApp(t)
			sp := deriveTestSpace(t, a, "test.runtime.callback."+tc.name, true)
			starting := make(chan struct{})
			release := make(chan struct{})
			hooks := newTestHooks(a, firstAttachment(func(att *testAttachment) error {
				att.start = func(context.Context, context.Context) error {
					close(starting)
					<-release
					return tc.startErr
				}
				return nil
			}))

			loaded := make(chan error, 1)
			go func() {
				_, err := sp.load(ctx, a)
				loaded <- err
			}()
			recv(t, starting, "Start")

			waiting := newJoinCtx(ctx)
			called := make(chan error, 1)
			go func() {
				_, err := a.tree.GetTree(waiting, sp.id, "tree-1")
				called <- err
			}()
			recv(t, waiting.joined, "the call waiting for the publish")
			requireBlocked(t, called, "a call before the publish")
			atts := hooks.attachments(sp.id)
			require.Len(t, atts, 1)
			assert.Empty(t, atts[0].gotTrees())

			close(release)
			if tc.startErr == nil {
				require.NoError(t, recv(t, loaded, "the load"))
				require.NoError(t, recv(t, called, "the call"))
				assert.Equal(t, []string{"tree-1"}, atts[0].gotTrees())
				return
			}
			require.ErrorIs(t, recv(t, loaded, "the load"), errTestStart)
			require.ErrorIs(t, recv(t, called, "the call"), ErrSpaceClosing)
			assert.Empty(t, atts[0].gotTrees())
			requireGone(t, a, sp.id)
		})
	}
}

// A registry call in flight holds the close back and new calls are
// refused meanwhile. The attachment closes after the commonspace has
// released its storage reference and before the runtime releases its
// own; then nothing of the runtime is left and GetSpace builds a fresh
// runtime with a fresh attachment.
func TestSpaceRuntime_CloseOrder(t *testing.T) {
	ctx := context.Background()
	a := newOfflineApp(t)
	sp := deriveTestSpace(t, a, "test.runtime.close", true)
	inGet := make(chan struct{})
	releaseGet := make(chan struct{})
	type seen struct {
		refs          int
		open, inTable bool
	}
	var atClose seen
	hooks := newTestHooks(a, firstAttachment(func(att *testAttachment) error {
		att.getTree = func(_ context.Context, treeId string) error {
			if treeId == "tree-1" {
				close(inGet)
				<-releaseGet
			}
			return nil
		}
		att.onClose = func() {
			refs, open := storeRefs(a, sp.id)
			atClose = seen{refs: refs, open: open, inTable: a.sync.runtime(sp.id) != nil}
		}
		return nil
	}))
	first, err := sp.load(ctx, a)
	require.NoError(t, err)
	refs, open := storeRefs(a, sp.id)
	require.True(t, open)
	assert.Equal(t, 2, refs, "the commonspace's reference and the runtime's")
	rt := a.sync.runtime(sp.id)
	require.NotNil(t, rt)

	called := make(chan error, 1)
	go func() {
		_, err := a.tree.GetTree(ctx, sp.id, "tree-1")
		called <- err
	}()
	recv(t, inGet, "the call in the attachment")

	evicted := make(chan error, 1)
	go func() { evicted <- a.EvictSpace(ctx, sp.id) }()
	require.Eventually(t, func() bool { return !rt.published() }, waitTimeout, time.Millisecond)
	requireBlocked(t, evicted, "the close with a call in flight")
	att := hooks.attachments(sp.id)[0]
	assert.Zero(t, att.closeCount())
	_, err = a.GetSpace(ctx, sp.id)
	assert.ErrorIs(t, err, ErrSpaceClosing)
	_, ok := a.PickSpace(ctx, sp.id)
	assert.False(t, ok)
	_, err = a.tree.GetTree(ctx, sp.id, "tree-2")
	assert.ErrorIs(t, err, ErrSpaceClosing, "a new call reached the closing runtime")

	close(releaseGet)
	require.NoError(t, recv(t, called, "the call"))
	require.NoError(t, recv(t, evicted, "the close"))
	assert.Equal(t, []string{"tree-1"}, att.gotTrees())
	assert.Equal(t, 1, att.closeCount())
	assert.Equal(t, seen{refs: 1, open: true, inTable: true}, atClose,
		"the attachment closes between the commonspace and the runtime's storage reference")
	requireGone(t, a, sp.id)

	second, err := a.GetSpace(ctx, sp.id)
	require.NoError(t, err)
	assert.NotSame(t, first, second)
	atts := hooks.attachments(sp.id)
	require.Len(t, atts, 2)
	assert.Same(t, atts[1], second.Attachment())
	assert.Zero(t, atts[1].closeCount())
}

// A registry call in flight when the close starts runs under the
// runtime's context: its context ends, so a call that honours it returns
// and the close goes on.
func TestRuntimeRegistry_InFlightCallEndsWithTheRuntime(t *testing.T) {
	ctx := context.Background()
	a := newOfflineApp(t)
	sp := deriveTestSpace(t, a, "test.runtime.abort", true)
	inGet := make(chan struct{})
	unblock := make(chan struct{})
	// Runs before the App closes: a call left blocked would hold its close.
	t.Cleanup(func() { close(unblock) })
	newTestHooks(a, firstAttachment(func(att *testAttachment) error {
		att.getTree = func(ctx context.Context, treeId string) error {
			if treeId != "tree-1" {
				return nil
			}
			close(inGet)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-unblock:
				return errTestGet
			}
		}
		return nil
	}))
	_, err := sp.load(ctx, a)
	require.NoError(t, err)

	called := make(chan error, 1)
	go func() {
		_, err := a.tree.GetTree(context.Background(), sp.id, "tree-1")
		called <- err
	}()
	recv(t, inGet, "the call in the attachment")
	evicted := make(chan error, 1)
	go func() { evicted <- a.EvictSpace(ctx, sp.id) }()

	err = recvWithin(t, called, 5*time.Second, "the in-flight registry call to end with the runtime")
	assert.ErrorIs(t, err, context.Canceled)
	require.NoError(t, recv(t, evicted, "the close"))
}

// While the attachment closes GetSpace refuses the id with
// ErrSpaceClosing and PickSpace misses, also when called from inside the
// attachment's Close, which does not deadlock.
func TestGetSpace_RefusesWhileClosing(t *testing.T) {
	ctx := context.Background()
	a := newOfflineApp(t)
	sp := deriveTestSpace(t, a, "test.runtime.closing", true)
	inClose := make(chan struct{})
	releaseClose := make(chan struct{})
	var (
		insideGet, insideTree error
		insidePick            bool
	)
	newTestHooks(a, firstAttachment(func(att *testAttachment) error {
		att.onClose = func() {
			_, insideGet = a.GetSpace(ctx, sp.id)
			_, insidePick = a.PickSpace(ctx, sp.id)
			_, insideTree = a.tree.GetTree(ctx, sp.id, "tree-1")
			close(inClose)
			<-releaseClose
		}
		return nil
	}))
	_, err := sp.load(ctx, a)
	require.NoError(t, err)

	evicted := make(chan error, 1)
	go func() { evicted <- a.EvictSpace(ctx, sp.id) }()
	recv(t, inClose, "the attachment's Close")
	assert.ErrorIs(t, insideGet, ErrSpaceClosing)
	assert.False(t, insidePick)
	assert.ErrorIs(t, insideTree, ErrSpaceClosing)

	got := make(chan error, 1)
	go func() {
		_, err := a.GetSpace(ctx, sp.id)
		got <- err
	}()
	assert.ErrorIs(t, recv(t, got, "GetSpace while closing"), ErrSpaceClosing)
	_, ok := a.PickSpace(ctx, sp.id)
	assert.False(t, ok)
	_, ok = a.PeekSpace(sp.id)
	assert.False(t, ok)

	close(releaseClose)
	require.NoError(t, recv(t, evicted, "the close"))
	_, err = a.GetSpace(ctx, sp.id)
	require.NoError(t, err, "the space loads again once closed")
}

// EvictSpace racing GetSpace and registry calls ends, never leaves two
// attachments of one space alive at once, closes every attachment it
// built, and no call reaches a closed attachment.
func TestEvictSpace_RacesGetSpace(t *testing.T) {
	ctx := context.Background()
	a := newOfflineApp(t)
	sp := deriveTestSpace(t, a, "test.runtime.race", true)
	hooks := newTestHooks(a, nil)
	_, err := sp.load(ctx, a)
	require.NoError(t, err)

	const getters, callers, evictors, evictions = 4, 2, 2, 50
	stop := make(chan struct{})
	failed := make(chan error, getters+callers)
	var wg sync.WaitGroup
	loop := func(call func() error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if err := call(); err != nil && !errors.Is(err, ErrSpaceClosing) {
					failed <- err
					return
				}
			}
		}()
	}
	for range getters {
		loop(func() error {
			_, err := a.GetSpace(ctx, sp.id)
			return err
		})
	}
	for range callers {
		loop(func() error {
			_, err := a.tree.GetTree(ctx, sp.id, "tree-1")
			return err
		})
	}
	evicted := make(chan error, evictors)
	for range evictors {
		go func() {
			for range evictions {
				if err := a.EvictSpace(ctx, sp.id); err != nil {
					evicted <- err
					return
				}
			}
			evicted <- nil
		}()
	}
	for range evictors {
		require.NoError(t, recvWithin(t, evicted, time.Minute, "the evictions"))
	}
	close(stop)
	joined := make(chan struct{})
	go func() {
		wg.Wait()
		close(joined)
	}()
	recv(t, joined, "the getters")
	close(failed)
	for err := range failed {
		assert.NoError(t, err)
	}

	require.NoError(t, a.EvictSpace(ctx, sp.id))
	alive, maxAlive := hooks.aliveCounts(sp.id)
	assert.Equal(t, 1, maxAlive, "two attachments of the space alive at once")
	assert.Zero(t, alive)
	atts := hooks.attachments(sp.id)
	assert.Greater(t, len(atts), 1, "the space never reloaded")
	for _, att := range atts {
		assert.Equal(t, 1, att.closeCount())
		assert.Zero(t, att.lateCalls(), "a call reached a closed attachment")
	}
	requireGone(t, a, sp.id)
}

// CloseSpaces closes every loaded space but keep.
func TestCloseSpaces_ClosesAllButKeep(t *testing.T) {
	ctx := context.Background()
	a := newOfflineApp(t)
	hooks := newTestHooks(a, nil)
	var ids []string
	for _, name := range []string{"a", "b", "c"} {
		sp := deriveTestSpace(t, a, "test.runtime.closeall."+name, true)
		_, err := sp.load(ctx, a)
		require.NoError(t, err)
		ids = append(ids, sp.id)
	}
	keep := ids[1]

	require.NoError(t, a.CloseSpaces(ctx, keep))
	var loaded []string
	for _, h := range a.LoadedSpaces() {
		loaded = append(loaded, h.Id())
	}
	assert.Equal(t, []string{keep}, loaded)
	for _, id := range ids {
		atts := hooks.attachments(id)
		require.Len(t, atts, 1)
		if id == keep {
			assert.Zero(t, atts[0].closeCount())
			continue
		}
		assert.Equal(t, 1, atts[0].closeCount())
		requireGone(t, a, id)
	}
}

// A tree in storage and not in the projection stays in the space's retry
// set across its runtimes: parked by a round, or fetched and left
// unmaterialized by the sync job at close, it is counted after
// EvictSpace and after the reload, the reloaded tree syncer retries it,
// and ForgetParked drops the set.
func TestParkedTrees_SurviveEvictAndReload(t *testing.T) {
	p := fakePeer{id: "peer1"}

	t.Run("parked by a round", func(t *testing.T) {
		ctx := context.Background()
		a := newOfflineApp(t)
		sp := deriveTestSpace(t, a, "test.runtime.parked.round", true)
		hooks := newTestHooks(a, firstAttachment(func(att *testAttachment) error {
			att.getTree = func(context.Context, string) error { return errTestGet }
			return nil
		}))
		_, err := sp.load(ctx, a)
		require.NoError(t, err)
		ts := syncerOf(a, sp.id)
		require.NotNil(t, ts)

		require.NoError(t, ts.SyncAll(ctx, p, nil, []string{"tree-1"}))
		require.Equal(t, 1, a.ParkedTreeCount(sp.id))
		requireParkedAcrossReload(t, a, hooks, sp.id, ts)
	})

	t.Run("unfinished in the sync job", func(t *testing.T) {
		ctx := context.Background()
		a := newOfflineApp(t)
		sp := deriveTestSpace(t, a, "test.runtime.parked.job", true)
		inGet := make(chan struct{})
		hooks := newTestHooks(a, firstAttachment(func(att *testAttachment) error {
			att.firstTypes = []string{"type"}
			att.getTree = func(ctx context.Context, treeId string) error {
				if treeId != "tree-1" {
					return nil
				}
				close(inGet)
				<-ctx.Done()
				return ctx.Err()
			}
			return nil
		}))
		_, err := sp.load(ctx, a)
		require.NoError(t, err)
		ts := syncerOf(a, sp.id)
		require.NotNil(t, ts)
		fetcher := &scriptedFetcher{}
		ts.fetcher = fetcher

		round := make(chan error, 1)
		go func() { round <- ts.SyncAll(ctx, p, nil, []string{"tree-1"}) }()
		recv(t, inGet, "the replay of the fetched tree")
		assert.Equal(t, []string{"tree-1"}, fetcher.got())
		assert.Zero(t, a.ParkedTreeCount(sp.id), "the sync job holds the tree")

		require.NoError(t, a.EvictSpace(ctx, sp.id))
		require.NoError(t, recv(t, round, "the round"))
		requireParkedAcrossReload(t, a, hooks, sp.id, ts)
	})
}

// requireParkedAcrossReload checks tree-1, the one tree parked in id's
// retry set, is counted after id is evicted and reloaded, that the
// reloaded syncer retries it, and that ForgetParked drops a parked tree.
func requireParkedAcrossReload(t *testing.T, a *App, hooks *testHooks, id string, old *treeSyncerAdapter) {
	t.Helper()
	ctx := context.Background()
	require.NoError(t, a.EvictSpace(ctx, id))
	assert.Equal(t, 1, a.ParkedTreeCount(id), "after the eviction")

	_, err := a.GetSpace(ctx, id)
	require.NoError(t, err)
	assert.Equal(t, 1, a.ParkedTreeCount(id), "after the reload")
	ts := syncerOf(a, id)
	require.NotNil(t, ts)
	require.NotSame(t, old, ts)
	assert.True(t, ts.parkedMissing("tree-1"), "parked as missing")

	require.NoError(t, ts.SyncAll(ctx, fakePeer{id: "peer1"}, nil, nil))
	atts := hooks.attachments(id)
	assert.Equal(t, []string{"tree-1"}, atts[len(atts)-1].gotTrees(), "the reloaded syncer retries the parked tree")
	assert.Zero(t, a.ParkedTreeCount(id), "a successful retry clears the tree")

	ts.markPending("tree-2", true)
	require.NoError(t, a.EvictSpace(ctx, id))
	require.Equal(t, 1, a.ParkedTreeCount(id))
	a.ForgetParked(id)
	assert.Zero(t, a.ParkedTreeCount(id))
	_, err = a.GetSpace(ctx, id)
	require.NoError(t, err)
	assert.Zero(t, a.ParkedTreeCount(id), "the reload after ForgetParked starts empty")
}

// Once the sync jobs are closed a load cannot register its tree syncer:
// it fails with ErrSpaceClosing and closes what it built.
func TestLoadSpace_RefusedAfterCloseSyncJobs(t *testing.T) {
	ctx := context.Background()
	a := newOfflineApp(t)
	sp := deriveTestSpace(t, a, "test.runtime.jobsclosed", true)
	hooks := newTestHooks(a, nil)
	a.CloseSyncJobs()
	assert.False(t, a.registerTreeSyncer("other", newTreeSyncer("other", nil, nil)))

	_, err := sp.load(ctx, a)
	require.ErrorIs(t, err, ErrSpaceClosing)
	atts := hooks.attachments(sp.id)
	require.Len(t, atts, 1)
	assert.Equal(t, 1, atts[0].closeCount())
	requireGone(t, a, sp.id)
}

// An inbound call is served only by a published runtime and holds its
// close back for the whole call; the call's ctx ends when the close
// starts.
func TestSpaceSyncHandler_ServeHoldsTheRuntime(t *testing.T) {
	ctx := context.Background()
	a := newOfflineApp(t)
	sp := deriveTestSpace(t, a, "test.runtime.serve", true)
	starting := make(chan struct{})
	release := make(chan struct{})
	newTestHooks(a, firstAttachment(func(att *testAttachment) error {
		att.start = func(context.Context, context.Context) error {
			close(starting)
			<-release
			return nil
		}
		return nil
	}))
	loaded := make(chan error, 1)
	go func() {
		_, err := sp.load(ctx, a)
		loaded <- err
	}()
	recv(t, starting, "Start")
	_, err := a.sync.serve(ctx, sp.id)
	require.ErrorIs(t, err, ErrSpaceClosing, "a loading space is served")
	close(release)
	require.NoError(t, recv(t, loaded, "the load"))

	call, err := a.sync.serve(ctx, sp.id)
	require.NoError(t, err)
	assert.Equal(t, sp.id, call.sp.Id())
	evicted := make(chan error, 1)
	go func() { evicted <- a.EvictSpace(ctx, sp.id) }()
	recv(t, call.ctx.Done(), "the call's ctx")
	requireBlocked(t, evicted, "the close with a call in flight")
	call.release()
	require.NoError(t, recv(t, evicted, "the close"))
	_, err = a.sync.serve(ctx, sp.id)
	assert.Error(t, err)
}

// gatedSyncSpace is a commonspace whose SyncHeads blocks until its ctx
// ends or release closes, and reports whether it has returned.
type gatedSyncSpace struct {
	commonspace.Space
	id       string
	entered  chan struct{}
	release  chan struct{}
	returned atomic.Bool
}

func (s *gatedSyncSpace) Id() string { return s.id }

func (s *gatedSyncSpace) SyncHeads(ctx context.Context) error {
	defer s.returned.Store(true)
	select {
	case s.entered <- struct{}{}:
	default:
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.release:
		return nil
	}
}

// The head-sync an auth resume runs on a space that gained writability
// is a call into its runtime: the runtime's close waits for it and its
// ctx ends when the close starts.
func TestAuthResume_SyncHeadsRunsInTheRuntime(t *testing.T) {
	ac := &fakeAuthClient{writable: false, state: authclient.State{Enforced: true, Fetched: true}}
	h := newSpaceSyncHandler()
	sp := &gatedSyncSpace{id: "space-a", entered: make(chan struct{}, 1), release: make(chan struct{})}
	t.Cleanup(func() { close(sp.release) })
	rt := publishSpace(h, sp)
	a := &App{
		auth:       ac,
		sync:       h,
		localOnly:  newLocalOnlySpaces(),
		syncStatus: syncstatus.NewService(),
	}
	a.startAuthObserver()
	t.Cleanup(a.StopAuthObserver)

	ac.setStateAndNotify(false, map[string]bool{sp.id: true}, authclient.State{Enforced: true, Fetched: true})
	recv(t, sp.entered, "the resume head-sync")

	sealed := make(chan struct{})
	go func() {
		rt.cancel()
		rt.seal()
		close(sealed)
	}()
	recv(t, sealed, "the runtime's seal")
	assert.True(t, sp.returned.Load(), "the runtime sealed with the resume head-sync still running in it")
}

// An inline round interrupted by the sync job's close parks the tree it
// was on: the watermark gate of the attachment's Close still counts it,
// and it outlives the runtime.
func TestParkedTrees_InlineRoundInterruptedByClose(t *testing.T) {
	ctx := context.Background()
	a := newOfflineApp(t)
	sp := deriveTestSpace(t, a, "inline.close", true)
	inGet := make(chan struct{})
	gateAtClose := -1
	beforeClose := -1
	newTestHooks(a, firstAttachment(func(att *testAttachment) error {
		att.getTree = func(ctx context.Context, treeId string) error {
			if treeId != "tree-1" {
				return nil
			}
			close(inGet)
			<-ctx.Done()
			return ctx.Err()
		}
		att.onClose = func() {
			gateAtClose = a.ParkedTreeCount(sp.id) + a.SyncingTreeCount(sp.id)
		}
		return nil
	}))
	_, err := sp.load(ctx, a)
	require.NoError(t, err)
	ts := syncerOf(a, sp.id)
	require.NotNil(t, ts)

	round := make(chan error, 1)
	go func() { round <- ts.SyncAll(ctx, fakePeer{id: "peer1"}, nil, []string{"tree-1"}) }()
	recv(t, inGet, "the inline fetch")

	// SDK.Close order: the sync jobs close first, then the runtimes.
	a.CloseSyncJobs()
	require.NoError(t, recv(t, round, "the round"))
	beforeClose = a.ParkedTreeCount(sp.id) + a.SyncingTreeCount(sp.id)
	require.NoError(t, a.EvictSpace(ctx, sp.id))
	assert.Equal(t, 1, beforeClose, "gate before the runtime closes")
	assert.Equal(t, 1, gateAtClose, "gate the attachment's Close sees")
	assert.Equal(t, 1, a.ParkedTreeCount(sp.id), "the tree stays parked after the runtime")
}
