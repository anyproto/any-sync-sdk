package anysyncx

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/anyproto/any-sync/app/ocache"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// recordingHooks is testHooks that records the spaces admission is asked
// for, in order, with the ctx of each ask.
type recordingHooks struct {
	*testHooks
	mu    sync.Mutex
	asked []string
	asks  chan context.Context
}

// newRecordingHooks wires recording hooks into a.
func newRecordingHooks(a *App) *recordingHooks {
	h := &recordingHooks{testHooks: &testHooks{alive: map[string]int{}}, asks: make(chan context.Context, 16)}
	a.SetSpaceHooks(h)
	return h
}

func (h *recordingHooks) Admit(ctx context.Context, spaceId string) error {
	h.mu.Lock()
	h.asked = append(h.asked, spaceId)
	h.mu.Unlock()
	h.asks <- ctx
	return nil
}

func (h *recordingHooks) askedIds() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.asked)
}

// EvictSpace of a space whose load waits in a pull no node answers
// cancels the pull and returns. The Get that waited on the pull loads
// again and ends with its own ctx, and nothing of the space is left: no
// storage, no runtime, no cache entry.
func TestEvictSpace_EndsWhileAPullWaits(t *testing.T) {
	a := newOfflineApp(t)
	hooks := newRecordingHooks(a)
	sp := deriveTestSpace(t, a, "test.sections.evict.pull", true)
	getCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	got := goGet(getCtx, a, sp.id)
	pull := recv(t, hooks.asks, "the pull")
	requireBlocked(t, got, "a Get of a space no node serves")

	require.NoError(t, recv(t, goErr(func() error { return a.EvictSpace(context.Background(), sp.id) }), "the evict"))
	require.ErrorIs(t, pull.Err(), context.Canceled, "the evict left the pull running")
	reload := recv(t, hooks.asks, "the Get loading again")

	cancel()
	require.ErrorIs(t, recv(t, got, "the Get").err, context.Canceled)
	require.ErrorIs(t, reload.Err(), context.Canceled, "the load outlived its last caller")
	require.Eventually(t, func() bool { return a.spaceCache.Len() == 0 }, waitTimeout, time.Millisecond, "the cache keeps the space")
	requireNotLoaded(t, a, sp.id)
	assert.Nil(t, a.sync.runtime(sp.id))
	assert.Empty(t, hooks.attachments(sp.id))
}

// CloseSpaces cancels the loads in flight of the spaces other than keep
// and returns while their pulls wait for a node; the load of keep goes
// on.
func TestCloseSpaces_CancelsLoadsInFlight(t *testing.T) {
	ctx := context.Background()
	a := newOfflineApp(t)
	hooks := newRecordingHooks(a)
	kept := deriveTestSpace(t, a, "test.sections.close.kept", true)
	closed := deriveTestSpace(t, a, "test.sections.close.closed", true)
	getCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	gotKept := goGet(getCtx, a, kept.id)
	keptPull := recv(t, hooks.asks, "the pull of keep")
	gotClosed := goGet(getCtx, a, closed.id)
	closedPull := recv(t, hooks.asks, "the other pull")
	requireBlocked(t, gotClosed, "a Get of a space no node serves")

	require.NoError(t, recv(t, goErr(func() error { return a.CloseSpaces(ctx, kept.id) }), "CloseSpaces"))
	assert.ErrorIs(t, closedPull.Err(), context.Canceled, "CloseSpaces left a load running")
	assert.NoError(t, keptPull.Err(), "CloseSpaces cancelled the load of keep")

	cancel()
	assert.ErrorIs(t, recv(t, gotKept, "the Get of keep").err, context.Canceled)
	assert.ErrorIs(t, recv(t, gotClosed, "the other Get").err, context.Canceled)
}

// A seeded load of a space whose pull waits for a node builds the
// storage locally and loads it: the pull is cancelled, and the Get that
// waited on it gets the space the seeded load built.
func TestLoadSeeded_EndsWhileAPullWaits(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	a := newOfflineApp(t)
	hooks := newRecordingHooks(a)
	sp := deriveTestSpace(t, a, "test.sections.seed.pull", true)

	got := goGet(ctx, a, sp.id)
	pull := recv(t, hooks.asks, "the pull")
	requireBlocked(t, got, "a Get of a space no node serves")
	require.False(t, a.SpaceExists(sp.id))

	h, prepared, err := a.LoadSeeded(ctx, sp.seed())
	require.NoError(t, err)
	assert.True(t, prepared)
	assert.ErrorIs(t, pull.Err(), context.Canceled, "the pull outlived the seeded load")
	requireLoaded(t, a, sp.id)
	r := recv(t, got, "the Get")
	require.NoError(t, r.err)
	assert.Same(t, h, r.h)
	assert.Equal(t, []string{sp.id, sp.id}, hooks.askedIds(), "the pull and one local load")
}

// A seeded load of a loaded space leaves it alone: Prepare
// does not run and the handle is the loaded runtime.
func TestLoadSeeded_LeavesALoadedSpace(t *testing.T) {
	ctx := context.Background()
	a := newOfflineApp(t)
	hooks := newTestHooks(a, nil)
	sp := deriveTestSpace(t, a, "test.sections.seed.loaded", true)
	first, err := sp.load(ctx, a)
	require.NoError(t, err)

	h, prepared, err := a.LoadSeeded(ctx, SpaceSeed{Payload: sp.create, Prepare: func(context.Context, func() (bool, error)) error {
		assert.Fail(t, "Prepare ran over a loaded space")
		return nil
	}})
	require.NoError(t, err)
	assert.False(t, prepared)
	assert.Same(t, first, h)
	atts := hooks.attachments(sp.id)
	require.Len(t, atts, 1)
	assert.Zero(t, atts[0].closeCount())
}

// A Prepare that fails without building leaves nothing: no load, no
// storage, and the error is Prepare's.
func TestLoadSeeded_PrepareErrorLoadsNothing(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	errPrepare := errors.New("test: prepare failed")
	a := newOfflineApp(t)
	hooks := &switchHooks{}
	a.SetSpaceHooks(hooks)
	sp := deriveTestSpace(t, a, "test.sections.seed.prepare", true)

	_, prepared, err := a.LoadSeeded(ctx, SpaceSeed{Payload: sp.create, Prepare: func(context.Context, func() (bool, error)) error {
		return errPrepare
	}})
	require.ErrorIs(t, err, errPrepare)
	assert.True(t, prepared)
	requireNotLoaded(t, a, sp.id)
	assert.Zero(t, hooks.calls.Load(), "a load ran")
}

// A seeded load over a husk, what a killed create or an open with
// nothing created leaves, rebuilds the space in one call: the first load
// removes the husk, and the section runs again and builds.
func TestLoadSeeded_RebuildsAHusk(t *testing.T) {
	for _, mode := range []string{"opened", killAtCommit, killAtSpilledCommit} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
			defer cancel()
			a := newOfflineApp(t)
			hooks := &switchHooks{}
			a.SetSpaceHooks(hooks)
			sp := deriveTestSpace(t, a, "test.sections.seed.husk."+mode, true)
			if mode == "opened" {
				makeOpenedHusk(t, a.storage.dbPath(sp.id), a.storage.anyStoreConfig())
			} else {
				killedCreate(t, a.storage, sp.id, mode)
			}

			var built []bool
			h, prepared, err := a.LoadSeeded(ctx, SpaceSeed{Payload: sp.create, Prepare: func(_ context.Context, build func() (bool, error)) error {
				created, err := build()
				built = append(built, created)
				return err
			}})
			require.NoError(t, err)
			assert.True(t, prepared)
			assert.Equal(t, []bool{false, true}, built, "the first round finds the husk, the second builds")
			assert.EqualValues(t, 2, hooks.calls.Load(), "the load of the husk and the load of the space")
			requireLoaded(t, a, sp.id)
			requireSpace(t, h.Inner().Storage(), idsOf(sp.create))
		})
	}
}

// Prepare runs while the space cannot load: a GetSpace of the space waits
// for it and then gets the space the seeded load loaded.
func TestLoadSeeded_GetWaitsForPrepare(t *testing.T) {
	ctx := context.Background()
	a := newOfflineApp(t)
	hooks := &switchHooks{}
	a.SetSpaceHooks(hooks)
	sp := deriveTestSpace(t, a, "test.sections.seed.wait", true)
	sp.store(t, a)

	var got <-chan handleResult
	h, prepared, err := a.LoadSeeded(ctx, SpaceSeed{Payload: sp.create, Prepare: func(_ context.Context, build func() (bool, error)) error {
		waiting := newJoinCtx(ctx)
		got = goGet(waiting, a, sp.id)
		recv(t, waiting.joined, "the Get waiting")
		requireBlocked(t, got, "a Get during Prepare")
		assert.Zero(t, hooks.calls.Load(), "a load ran during Prepare")
		created, err := build()
		assert.False(t, created, "the stored space was built again")
		return err
	}})
	require.NoError(t, err)
	assert.True(t, prepared)
	r := recv(t, got, "the Get")
	require.NoError(t, r.err)
	assert.Same(t, h, r.h)
	assert.EqualValues(t, 1, hooks.calls.Load(), "one load")
}

// WithSpaceClosed closes a loaded space before fn: fn runs with no
// runtime in the table and the space neither peeked nor picked, a
// GetSpace waits for fn and then loads a new runtime. fn's error is
// returned.
func TestWithSpaceClosed_GetWaitsForFn(t *testing.T) {
	ctx := context.Background()
	errFn := errors.New("test: fn failed")
	a := newOfflineApp(t)
	hooks := newTestHooks(a, nil)
	sp := deriveTestSpace(t, a, "test.sections.closed", true)
	first, err := sp.load(ctx, a)
	require.NoError(t, err)

	type seen struct {
		closes                  int
		inTable, peeked, picked bool
	}
	var inFn seen
	var got <-chan handleResult
	err = a.WithSpaceClosed(ctx, sp.id, func(ctx context.Context) error {
		_, peeked := a.PeekSpace(sp.id)
		_, picked := a.PickSpace(ctx, sp.id)
		inFn = seen{
			closes:  hooks.attachments(sp.id)[0].closeCount(),
			inTable: a.sync.runtime(sp.id) != nil,
			peeked:  peeked,
			picked:  picked,
		}
		waiting := newJoinCtx(context.Background())
		got = goGet(waiting, a, sp.id)
		recv(t, waiting.joined, "the Get waiting")
		requireBlocked(t, got, "a Get during fn")
		return errFn
	})
	require.ErrorIs(t, err, errFn)
	assert.Equal(t, seen{closes: 1}, inFn)
	r := recv(t, got, "the Get")
	require.NoError(t, r.err)
	assert.NotSame(t, first, r.h)
	atts := hooks.attachments(sp.id)
	require.Len(t, atts, 2)
	assert.Same(t, atts[1], r.h.Attachment())
}

// A close driven by EvictSpace or WithSpaceClosed refuses GetSpace and
// registry calls from inside the attachment's Close with
// ErrSpaceClosing, PickSpace misses there, and nothing deadlocks.
func TestSection_GetInsideCloseFailsFast(t *testing.T) {
	for _, tc := range []struct {
		name  string
		close func(ctx context.Context, a *App, id string) error
	}{
		{"EvictSpace", func(ctx context.Context, a *App, id string) error { return a.EvictSpace(ctx, id) }},
		{"WithSpaceClosed", func(ctx context.Context, a *App, id string) error {
			return a.WithSpaceClosed(ctx, id, func(context.Context) error { return nil })
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			a := newOfflineApp(t)
			sp := deriveTestSpace(t, a, "test.sections.inside."+tc.name, true)
			type seen struct {
				getErr, treeErr error
				picked          bool
			}
			inside := make(chan seen, 1)
			newTestHooks(a, firstAttachment(func(att *testAttachment) error {
				att.onClose = func() {
					var s seen
					_, s.getErr = a.GetSpace(ctx, sp.id)
					_, s.picked = a.PickSpace(ctx, sp.id)
					_, s.treeErr = a.tree.GetTree(ctx, sp.id, "tree-1")
					inside <- s
				}
				return nil
			}))
			_, err := sp.load(ctx, a)
			require.NoError(t, err)

			closed := goErr(func() error { return tc.close(ctx, a, sp.id) })
			s := recv(t, inside, "the calls inside the attachment's Close")
			assert.ErrorIs(t, s.getErr, ErrSpaceClosing)
			assert.ErrorIs(t, s.treeErr, ErrSpaceClosing)
			assert.False(t, s.picked)
			require.NoError(t, recv(t, closed, "the close"))
			_, err = a.GetSpace(ctx, sp.id)
			require.NoError(t, err, "the space loads again once closed")
		})
	}
}

// readStorage of a loaded space reads the runtime's storage and holds the
// runtime: an EvictSpace waits for fn.
func TestReadStorage_LoadedSpaceHoldsTheRuntime(t *testing.T) {
	ctx := context.Background()
	a := newOfflineApp(t)
	newTestHooks(a, nil)
	sp := deriveTestSpace(t, a, "test.sections.read.loaded", true)
	h, err := sp.load(ctx, a)
	require.NoError(t, err)
	rt := a.sync.runtime(sp.id)
	require.NotNil(t, rt)

	var evicted <-chan error
	err = a.readStorage(ctx, sp.id, func(st spacestorage.SpaceStorage) error {
		assert.Same(t, h.Inner().Storage(), st)
		evicted = goErr(func() error { return a.EvictSpace(ctx, sp.id) })
		recv(t, rt.ctx.Done(), "the close starting")
		requireBlocked(t, evicted, "the evict with fn reading")
		return nil
	})
	require.NoError(t, err)
	require.NoError(t, recv(t, evicted, "the evict"))
	requireGone(t, a, sp.id)
}

// readStorage of a stored space that is not loaded reads the file while
// it holds the id: a GetSpace waits for fn, then loads.
func TestReadStorage_AbsentSpaceHoldsTheId(t *testing.T) {
	ctx := context.Background()
	a := newOfflineApp(t)
	hooks := &switchHooks{}
	a.SetSpaceHooks(hooks)
	sp := deriveTestSpace(t, a, "test.sections.read.absent", true)
	sp.store(t, a)

	var got <-chan handleResult
	err := a.readStorage(ctx, sp.id, func(st spacestorage.SpaceStorage) error {
		state, err := st.StateStorage().GetState(ctx)
		require.NoError(t, err)
		assert.Equal(t, sp.id, state.SpaceId)
		waiting := newJoinCtx(ctx)
		got = goGet(waiting, a, sp.id)
		recv(t, waiting.joined, "the Get waiting")
		requireBlocked(t, got, "a Get while fn reads")
		assert.Zero(t, hooks.calls.Load(), "a load ran while fn reads")
		return nil
	})
	require.NoError(t, err)
	require.NoError(t, recv(t, got, "the Get").err)
	requireLoaded(t, a, sp.id)
	refs, _ := storeRefs(a, sp.id)
	assert.Equal(t, 2, refs, "the reader's reference outlived fn")
}

// readStorage waits for a load in flight without cancelling it, then
// reads through the loaded runtime; a caller whose ctx ends first gets
// the ctx error.
func TestReadStorage_WaitsForALoadInFlight(t *testing.T) {
	ctx := context.Background()
	a := newOfflineApp(t)
	sp := deriveTestSpace(t, a, "test.sections.read.loading", true)
	sp.store(t, a)
	asked := make(chan context.Context, 1)
	release := make(chan struct{})
	a.SetSpaceHooks(admitFunc(func(ctx context.Context, _ string) error {
		asked <- ctx
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}))

	got := goGet(ctx, a, sp.id)
	load := recv(t, asked, "the load")

	short, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	err := a.readStorage(short, sp.id, func(spacestorage.SpaceStorage) error { return nil })
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NoError(t, load.Err(), "readStorage cancelled the load")

	var read spacestorage.SpaceStorage
	done := goErr(func() error {
		return a.readStorage(ctx, sp.id, func(st spacestorage.SpaceStorage) error {
			read = st
			return nil
		})
	})
	requireBlocked(t, done, "a read during the load")
	require.NoError(t, load.Err(), "readStorage cancelled the load")

	close(release)
	r := recv(t, got, "the Get")
	require.NoError(t, r.err)
	require.NoError(t, recv(t, done, "the read"))
	assert.Same(t, r.h.Inner().Storage(), read, "the read goes through the loaded runtime")
}

// readStorage of a space with no storage fails with
// ErrSpaceStorageMissing and creates nothing.
func TestReadStorage_MissingStorage(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	a := newOfflineApp(t)
	sp := deriveTestSpace(t, a, "test.sections.read.missing", true)
	ran := false
	err := a.readStorage(ctx, sp.id, func(spacestorage.SpaceStorage) error {
		ran = true
		return nil
	})
	require.ErrorIs(t, err, spacestorage.ErrSpaceStorageMissing)
	assert.False(t, ran)
	requireNotLoaded(t, a, sp.id)
	assert.Zero(t, a.spaceCache.Len())
}

// The discovery-key derivation does not wait for a section: one asked
// while a section deletes the storage fails at once as busy, and the
// delete is not refused.
func TestDiscoveryKeys_DeriveDoesNotWaitForASection(t *testing.T) {
	ctx := context.Background()
	a := newOfflineApp(t)
	sp := deriveTestSpace(t, a, "test.sections.derive", false)
	sp.store(t, a)
	key, err := a.discoveryKeys.derive(ctx, sp.id)
	require.NoError(t, err)
	require.NotEmpty(t, key)

	err = a.WithSpaceClosed(ctx, sp.id, func(ctx context.Context) error {
		_, err := a.discoveryKeys.derive(ctx, sp.id)
		require.ErrorIs(t, err, errSpaceBusy)
		return a.DeleteSpaceStorage(ctx, sp.id)
	})
	require.NoError(t, err)
	assert.False(t, a.SpaceExists(sp.id))
	_, err = a.discoveryKeys.derive(ctx, sp.id)
	require.ErrorIs(t, err, spacestorage.ErrSpaceStorageMissing)
}

// SpaceRegister reads the header through readStorage: a register that
// starts while a section deletes the storage waits for the section and
// finds no storage, and the delete is not refused.
func TestSpaceRegister_WaitsForASection(t *testing.T) {
	ctx := context.Background()
	a := newOfflineApp(t)
	sp := deriveTestSpace(t, a, "test.sections.register", false)
	sp.store(t, a)

	registered := make(chan error, 1)
	err := a.WithSpaceClosed(ctx, sp.id, func(ctx context.Context) error {
		waiting := newJoinCtx(context.Background())
		go func() { registered <- a.SpaceRegister(waiting, sp.id) }()
		recv(t, waiting.joined, "the register waiting")
		requireBlocked(t, registered, "a register during the section")
		return a.DeleteSpaceStorage(ctx, sp.id)
	})
	require.NoError(t, err)
	require.ErrorIs(t, recv(t, registered, "the register"), spacestorage.ErrSpaceStorageMissing)
	assert.False(t, a.SpaceExists(sp.id))
}

// A push of an admitted space a peer advertised builds the storage from
// the payload and loads it, also over a pull of the space in flight,
// which it cancels; a push of a loaded space changes nothing. The push
// and the load it runs each ask admission.
func TestSpacePush_SeededLoad(t *testing.T) {
	const peerId = "peer.pusher"
	// push sends sp's payload as peerId, which advertises sp.
	push := func(t *testing.T, a *App, sp testSpace) error {
		t.Helper()
		a.PeerStore().UpdateLocalPeer(peerId, []string{sp.id})
		ctx, cancel := context.WithTimeout(peer.CtxWithPeerId(context.Background(), peerId), waitTimeout)
		defer cancel()
		_, err := a.sync.SpacePush(ctx, sp.pushRequest())
		return err
	}

	t.Run("stored nothing", func(t *testing.T) {
		a := newOfflineApp(t)
		hooks := newRecordingHooks(a)
		sp := deriveTestSpace(t, a, "test.sections.push.new", false)

		require.NoError(t, push(t, a, sp))
		requireLoaded(t, a, sp.id)
		h, ok := a.PeekSpace(sp.id)
		require.True(t, ok)
		requireSpace(t, h.Inner().Storage(), idsOf(sp.create))
		assert.Equal(t, []string{sp.id, sp.id, sp.id}, hooks.askedIds(), "the push, its section, its load")
	})

	t.Run("pull in flight", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
		defer cancel()
		a := newOfflineApp(t)
		hooks := newRecordingHooks(a)
		sp := deriveTestSpace(t, a, "test.sections.push.pull", false)

		got := goGet(ctx, a, sp.id)
		pull := recv(t, hooks.asks, "the pull")
		requireBlocked(t, got, "a Get of a space no node serves")

		require.NoError(t, push(t, a, sp))
		assert.ErrorIs(t, pull.Err(), context.Canceled, "the pull outlived the push")
		requireLoaded(t, a, sp.id)
		r := recv(t, got, "the Get")
		require.NoError(t, r.err)
		h, ok := a.PeekSpace(sp.id)
		require.True(t, ok)
		assert.Same(t, h, r.h)
		assert.Equal(t, []string{sp.id, sp.id, sp.id, sp.id}, hooks.askedIds(), "the pull, the push, its section, its load")
	})

	t.Run("loaded", func(t *testing.T) {
		a := newOfflineApp(t)
		hooks := newRecordingHooks(a)
		sp := deriveTestSpace(t, a, "test.sections.push.loaded", false)
		first, err := sp.load(context.Background(), a)
		require.NoError(t, err)

		require.NoError(t, push(t, a, sp))
		h, ok := a.PeekSpace(sp.id)
		require.True(t, ok)
		assert.Same(t, first, h)
		atts := hooks.attachments(sp.id)
		require.Len(t, atts, 1)
		assert.Zero(t, atts[0].closeCount())
		assert.Equal(t, []string{sp.id, sp.id}, hooks.askedIds(), "the first load, then the push alone")
	})
}

// handleResult is what a GetSpace on its own goroutine returned.
type handleResult struct {
	h   SpaceHandle
	err error
}

// goGet runs GetSpace on its own goroutine and delivers its result.
func goGet(ctx context.Context, a *App, id string) <-chan handleResult {
	ch := make(chan handleResult, 1)
	go func() {
		h, err := a.GetSpace(ctx, id)
		ch <- handleResult{h, err}
	}()
	return ch
}

// TestLoadSeeded_SpaceClosingAtEveryPick checks that a seeded load never
// loads its space without the seed: a space found loaded by every
// section and closed before every pick ends the load with
// ErrSpaceClosing after the bounded rounds, Prepare unrun and no load of
// its own.
func TestLoadSeeded_SpaceClosingAtEveryPick(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	a := newOfflineApp(t)
	hooks := newTestHooks(a, nil)
	sections, reloads := 0, 0
	a.spaceCache = hookedCache{
		spaceCache: a.spaceCache,
		// The space closes after the section saw it loaded...
		afterLoaded: func(id string) {
			sections++
			require.NoError(t, a.EvictSpace(ctx, id))
		},
		// ...and loads again before the next section.
		afterMiss: func(id string) {
			_, err := a.GetSpace(ctx, id)
			require.NoError(t, err)
			reloads++
		},
	}
	sp := deriveTestSpace(t, a, "test.sections.seeded.closing", true)
	_, err := sp.load(ctx, a)
	require.NoError(t, err)

	prepares := 0
	h, prepared, err := a.LoadSeeded(ctx, SpaceSeed{Payload: sp.create, Prepare: func(_ context.Context, build func() (bool, error)) error {
		prepares++
		_, err := build()
		return err
	}})
	require.ErrorIs(t, err, ErrSpaceClosing)
	assert.Nil(t, h)
	assert.False(t, prepared)
	assert.Zero(t, prepares)
	assert.Equal(t, seededLoadRounds, sections)
	assert.Len(t, hooks.attachments(sp.id), 1+reloads, "a load other than the test's")
}

// hookedCache is a space cache that calls the test after a section that
// found the space loaded and after a pick that found nothing.
type hookedCache struct {
	spaceCache
	afterLoaded func(id string)
	afterMiss   func(id string)
}

func (c hookedCache) ExclusiveIfAbsent(ctx context.Context, id string, fn func(ctx context.Context) error) error {
	err := c.spaceCache.ExclusiveIfAbsent(ctx, id, fn)
	if errors.Is(err, ocache.ErrExists) {
		c.afterLoaded(id)
	}
	return err
}

func (c hookedCache) Pick(ctx context.Context, id string) (ocache.Object, error) {
	v, err := c.spaceCache.Pick(ctx, id)
	if err != nil {
		c.afterMiss(id)
	}
	return v, err
}
