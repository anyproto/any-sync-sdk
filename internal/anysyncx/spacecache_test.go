package anysyncx

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anyproto/any-sync/app/ocache"
	"github.com/anyproto/any-sync/commonspace"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/syncstatus"
)

type stubCommonSpace struct {
	commonspace.Space
}

func (stubCommonSpace) Close() error { return nil }

type fakeSpace struct{ id string }

func (f *fakeSpace) Id() string                           { return f.id }
func (f *fakeSpace) Inner() commonspace.Space             { return nil }
func (f *fakeSpace) SyncHeads(context.Context) error      { return nil }
func (f *fakeSpace) Attachment() SpaceAttachment          { return nil }
func (f *fakeSpace) Close() error                         { return nil }
func (f *fakeSpace) TryClose(time.Duration) (bool, error) { return true, nil }

// stubRuntime is a published runtime over a stub commonspace with ts as
// its tree syncer, in a's tables the way a finished load leaves it.
func stubRuntime(a *App, id string, ts *treeSyncerAdapter) *spaceRuntime {
	rt := newSpaceRuntime(a, id)
	rt.cs = stubCommonSpace{}
	rt.ts = ts
	a.sync.put(rt)
	a.registerTreeSyncer(id, ts)
	close(rt.ready)
	return rt
}

// PeekSpace answers at once in every cache state: absent, loading,
// loaded and removed. A load in flight is a miss, not a wait.
func TestPeekSpace_NeverWaits(t *testing.T) {
	ctx := context.Background()
	release := make(chan struct{})
	loading := make(chan struct{})
	var once sync.Once
	a := &App{}
	a.spaceCache = ocache.New(func(ctx context.Context, id string) (ocache.Object, error) {
		once.Do(func() { close(loading) })
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return &fakeSpace{id: id}, nil
	}, ocache.WithTTL(spaceLoaderTTL), ocache.WithGCPeriod(spaceLoaderGC)).(spaceCache)
	t.Cleanup(func() { _ = a.spaceCache.Close() })

	_, ok := a.PeekSpace("sp")
	require.False(t, ok, "absent")

	loaded := make(chan error, 1)
	go func() {
		_, err := a.GetSpace(ctx, "sp")
		loaded <- err
	}()
	select {
	case <-loading:
	case <-time.After(5 * time.Second):
		t.Fatal("the load never started")
	}
	peeked := make(chan bool, 1)
	go func() {
		_, ok := a.PeekSpace("sp")
		peeked <- ok
	}()
	select {
	case ok := <-peeked:
		require.False(t, ok, "loading")
	case <-time.After(5 * time.Second):
		t.Fatal("PeekSpace waited on the load in flight")
	}

	close(release)
	require.NoError(t, <-loaded)
	h, ok := a.PeekSpace("sp")
	require.True(t, ok, "loaded")
	require.Equal(t, "sp", h.Id())

	require.NoError(t, a.EvictSpace(ctx, "sp"))
	_, ok = a.PeekSpace("sp")
	require.False(t, ok, "removed")
}

// EvictSpace cancels a load in flight and returns once it has ended: the
// cancelled load's tree syncer is never registered, and the Get that
// waited on it loads again and publishes.
func TestEvictSpace_CancelsLoadInFlight(t *testing.T) {
	ctx := context.Background()
	reg := &scriptedRegistry{}
	a := stubApp(reg)
	loads := make(chan context.Context, 2)
	built := make(chan *treeSyncerAdapter, 2)
	var n atomic.Int32
	a.spaceCache = newStubCache(t, func(ctx context.Context, id string) (ocache.Object, error) {
		ts := a.buildTreeSyncerForSpace(id)
		built <- ts
		loads <- ctx
		if n.Add(1) == 1 {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		a.registerTreeSyncer(id, ts)
		return &fakeSpace{id: id}, nil
	})

	loadDone := make(chan error, 1)
	go func() {
		_, err := a.GetSpace(ctx, "sp")
		loadDone <- err
	}()
	first := recv(t, loads, "the first load")
	cancelled := recv(t, built, "the first load's syncer")

	require.NoError(t, recv(t, goErr(func() error { return a.EvictSpace(ctx, "sp") }), "the evict"))
	require.ErrorIs(t, first.Err(), context.Canceled, "the evict left the load running")
	recv(t, loads, "the Get loading again")
	require.NoError(t, recv(t, loadDone, "the Get"))
	reloaded := recv(t, built, "the reload's syncer")
	_, ok := a.PeekSpace("sp")
	require.True(t, ok, "the reload publishes")
	assert.NotSame(t, cancelled, syncerOf(a, "sp"), "the cancelled load's syncer is registered")
	require.Same(t, reloaded, syncerOf(a, "sp"))

	require.NoError(t, reloaded.SyncAll(ctx, fakePeer{id: "peer1"}, nil, []string{"payloads-1"}))
	assert.Equal(t, []string{"payloads-1"}, reg.got())
}

// EvictSpace waits out a cancelled load that ignores the cancel and
// returns nil when it fails: the cache holds nothing for the id. A ctx
// that has ended takes nothing, also for an absent id.
func TestEvictSpace_ReturnsNilWhenInFlightLoadFails(t *testing.T) {
	ctx := context.Background()
	errLoad := errors.New("test: load failed")
	loading := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	a := &App{}
	a.spaceCache = newStubCache(t, func(_ context.Context, _ string) (ocache.Object, error) {
		once.Do(func() { close(loading) })
		<-release
		return nil, errLoad
	})

	got := make(chan error, 1)
	go func() {
		_, err := a.GetSpace(ctx, "sp")
		got <- err
	}()
	recv(t, loading, "the load")

	evictDone := goErr(func() error { return a.EvictSpace(ctx, "sp") })
	requireBlocked(t, evictDone, "the evict with the load running")
	close(release)
	require.NoError(t, recv(t, evictDone, "the evict"), "a failed load leaves no cached entry behind")
	require.ErrorIs(t, recv(t, got, "the Get"), errLoad, "the Get's own load fails")
	assert.Zero(t, a.spaceCache.Len())

	cancelledCtx, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, a.EvictSpace(cancelledCtx, "absent"), context.Canceled)
}

// A round of a space being evicted that calls back into GetSpace for the
// space fails fast with ErrSpaceClosing instead of waiting for the close
// that waits for the round.
func TestEvictSpace_InlineRoundReenteringGetSpaceFailsFast(t *testing.T) {
	ctx := context.Background()
	inRound := make(chan struct{})
	releaseRound := make(chan struct{})
	var reenterErr error
	var a *App
	reg := &scriptedRegistry{
		onGet: func(_ context.Context, _ string) {
			close(inRound)
			<-releaseRound
			_, reenterErr = a.GetSpace(context.Background(), "sp")
		},
	}
	a = stubApp(reg)
	last := stubRuntimeCache(t, a, nil)
	_, err := a.GetSpace(ctx, "sp")
	require.NoError(t, err)
	rt := last()

	roundDone := goErr(func() error {
		return rt.ts.SyncAll(ctx, fakePeer{id: "peer1"}, nil, []string{"non-payload-tree"})
	})
	recv(t, inRound, "the round")
	evictDone := goErr(func() error { return a.EvictSpace(ctx, "sp") })
	requireClosing(t, rt)
	requireBlocked(t, evictDone, "the evict with a round in flight")

	close(releaseRound)
	require.NoError(t, recv(t, roundDone, "the round"))
	require.ErrorIs(t, reenterErr, ErrSpaceClosing)
	require.NoError(t, recv(t, evictDone, "the evict"))
	_, ok := a.PeekSpace("sp")
	assert.False(t, ok)
}

// An EvictSpace that has taken a loaded space closes it whatever its ctx:
// the close waits for the sync pass in flight, and every tree the pass
// did not materialize stays in the space's retry set.
func TestEvictSpace_CloseOutlivesItsCtxDuringSyncPass(t *testing.T) {
	ctx := context.Background()
	inFetch := make(chan struct{})
	releaseFetch := make(chan struct{})
	var fetchOnce sync.Once
	reg := &scriptedRegistry{firstTypes: []string{"type"}}
	fetcher := &scriptedFetcher{
		onFetch: func(_ context.Context, _ string) {
			fetchOnce.Do(func() {
				close(inFetch)
				<-releaseFetch
			})
		},
	}
	a := stubApp(reg)
	last := stubRuntimeCache(t, a, func(ts *treeSyncerAdapter) { ts.fetcher = fetcher })
	_, err := a.GetSpace(ctx, "sp")
	require.NoError(t, err)
	rt := last()

	roundDone := goErr(func() error {
		return rt.ts.SyncAll(ctx, fakePeer{id: "peer1"}, nil, []string{"m01", "m02"})
	})
	recv(t, inFetch, "the fetch")

	shortCtx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	defer cancel()
	evictDone := goErr(func() error { return a.EvictSpace(shortCtx, "sp") })
	requireClosing(t, rt)
	requireBlocked(t, evictDone, "the evict with a pass in flight")
	_, ok := a.PeekSpace("sp")
	assert.False(t, ok, "a closing space is peeked")

	close(releaseFetch)
	require.NoError(t, recv(t, evictDone, "the evict"))
	require.NoError(t, recv(t, roundDone, "the round"))
	assert.ElementsMatch(t, []string{"m01", "m02"}, slices.Concat(reg.got(), rt.ts.pendingIds()), "a tree neither materialized nor parked")
	assert.Equal(t, len(rt.ts.pendingIds()), a.ParkedTreeCount("sp"))
	assert.Zero(t, a.SyncingTreeCount("sp"))
}

// An EvictSpace that has taken a loaded space closes it whatever its ctx:
// the close waits for the inline round in flight, the tree the round was
// on stays parked, a tree it never reached is left to the next diff, and
// no syncing count is left behind.
func TestEvictSpace_CloseOutlivesItsCtxDuringInlineSync(t *testing.T) {
	ctx := context.Background()
	inGet := make(chan struct{})
	releaseGet := make(chan struct{})
	var getOnce sync.Once
	reg := &scriptedRegistry{
		fail: map[string]error{"m01": context.Canceled},
		onGet: func(_ context.Context, _ string) {
			getOnce.Do(func() {
				close(inGet)
				<-releaseGet
			})
		},
	}
	a := stubApp(reg)
	last := stubRuntimeCache(t, a, nil)
	_, err := a.GetSpace(ctx, "sp")
	require.NoError(t, err)
	rt := last()

	roundDone := goErr(func() error {
		return rt.ts.SyncAll(ctx, fakePeer{id: "peer1"}, nil, []string{"m01", "m02"})
	})
	recv(t, inGet, "the inline get")

	shortCtx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	defer cancel()
	evictDone := goErr(func() error { return a.EvictSpace(shortCtx, "sp") })
	requireClosing(t, rt)
	requireBlocked(t, evictDone, "the evict with an inline round in flight")

	close(releaseGet)
	require.NoError(t, recv(t, evictDone, "the evict"))
	require.NoError(t, recv(t, roundDone, "the round"))
	assert.Equal(t, []string{"m01"}, reg.got())
	assert.Equal(t, []string{"m01"}, rt.ts.pendingIds())
	assert.Equal(t, 1, a.ParkedTreeCount("sp"))
	assert.Zero(t, a.SyncingTreeCount("sp"), "a syncing count outlives the round")
}

// A round's outcome callback that calls back into GetSpace while the
// space is evicted fails fast with ErrSpaceClosing.
func TestEvictSpace_RoundCallbackReenteringGetSpaceFailsFast(t *testing.T) {
	ctx := context.Background()
	inRecord := make(chan struct{})
	releaseRecord := make(chan struct{})
	var reenterErr error
	a := stubApp(&scriptedRegistry{})
	var (
		mu sync.Mutex
		rt *spaceRuntime
	)
	a.spaceCache = newStubCache(t, func(_ context.Context, id string) (ocache.Object, error) {
		ts := newTreeSyncer(id, a.tree.registry, func(PeerRoundOutcome) {
			close(inRecord)
			<-releaseRecord
			_, reenterErr = a.GetSpace(context.Background(), id)
		})
		r := stubRuntime(a, id, ts)
		mu.Lock()
		rt = r
		mu.Unlock()
		return r, nil
	})
	_, err := a.GetSpace(ctx, "sp")
	require.NoError(t, err)
	mu.Lock()
	loaded := rt
	mu.Unlock()

	roundDone := goErr(func() error { return loaded.ts.SyncAll(ctx, fakePeer{id: "peer1"}, nil, nil) })
	recv(t, inRecord, "the outcome callback")
	evictDone := goErr(func() error { return a.EvictSpace(ctx, "sp") })
	requireClosing(t, loaded)

	close(releaseRecord)
	require.NoError(t, recv(t, roundDone, "the round"))
	require.ErrorIs(t, reenterErr, ErrSpaceClosing)
	require.NoError(t, recv(t, evictDone, "the evict"))
	_, ok := a.PeekSpace("sp")
	assert.False(t, ok)
}

// A second EvictSpace waiting for the first one's close honours its own
// ctx deadline.
func TestEvictSpace_ConcurrentCallerHonoursContextDeadline(t *testing.T) {
	ctx := context.Background()
	inFetch := make(chan struct{})
	releaseFetch := make(chan struct{})
	var fetchOnce sync.Once
	reg := &scriptedRegistry{firstTypes: []string{"type"}}
	fetcher := &scriptedFetcher{
		onFetch: func(_ context.Context, _ string) {
			fetchOnce.Do(func() {
				close(inFetch)
				<-releaseFetch
			})
		},
	}
	a := stubApp(reg)
	last := stubRuntimeCache(t, a, func(ts *treeSyncerAdapter) { ts.fetcher = fetcher })
	_, err := a.GetSpace(ctx, "sp")
	require.NoError(t, err)
	rt := last()

	roundDone := goErr(func() error { return rt.ts.SyncAll(ctx, fakePeer{id: "peer1"}, nil, []string{"m01"}) })
	recv(t, inFetch, "the fetch")
	firstEvict := goErr(func() error { return a.EvictSpace(ctx, "sp") })
	requireClosing(t, rt)

	shortCtx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	defer cancel()
	start := time.Now()
	require.ErrorIs(t, a.EvictSpace(shortCtx, "sp"), context.DeadlineExceeded)
	assert.Less(t, time.Since(start), time.Second)

	close(releaseFetch)
	require.NoError(t, recv(t, firstEvict, "the first evict"))
	require.NoError(t, recv(t, roundDone, "the round"))
}

// TestCloseSpaces_ClosesALoadAwaitingItsPublish checks that CloseSpaces
// closes a space whose load has left the load set and is not yet
// published by the cache: the runtime table names it, and the close
// waits for the publish.
func TestCloseSpaces_ClosesALoadAwaitingItsPublish(t *testing.T) {
	ctx := context.Background()
	a := stubApp(&scriptedRegistry{})
	a.loads = newLoadSet()
	built := make(chan *spaceRuntime, 1)
	release := make(chan struct{})
	a.spaceCache = newStubCache(t, func(loadCtx context.Context, id string) (ocache.Object, error) {
		rt := stubRuntime(a, id, a.buildTreeSyncerForSpace(id))
		built <- rt
		// The load is over; the cache publishes the runtime on return.
		select {
		case <-loadCtx.Done():
		case <-release:
		}
		return rt, nil
	})
	t.Cleanup(sync.OnceFunc(func() { close(release) }))

	got := goGet(ctx, a, "sp")
	rt := recv(t, built, "the load")
	require.Empty(t, a.loads.list())
	require.Empty(t, a.LoadedSpaces())

	require.NoError(t, recv(t, goErr(func() error { return a.CloseSpaces(ctx, "") }), "CloseSpaces"))
	assert.True(t, rt.closing.Load(), "the runtime is not closed")
	assert.Empty(t, a.sync.runtimeIds(), "a runtime is left in the table")
	_, ok := a.PeekSpace("sp")
	assert.False(t, ok, "the space is loaded")
	recv(t, got, "the Get")
}

// goErr runs fn on its own goroutine and delivers its error.
func goErr(fn func() error) <-chan error {
	ch := make(chan error, 1)
	go func() { ch <- fn() }()
	return ch
}

// stubApp is an App with the parts a stub runtime's tree syncer uses,
// over reg.
func stubApp(reg SpaceRegistry) *App {
	return &App{
		sync:       newSpaceSyncHandler(),
		tree:       &treeManagerAdapter{registry: reg},
		syncStatus: syncstatus.NewService(),
		treeLimits: newPeerLimits(),
		syncers:    map[string]*treeSyncerAdapter{},
		parked:     map[string]*parkedSet{},
	}
}

// newStubCache is the space cache over load, owning its loads like the
// App's.
func newStubCache(t *testing.T, load ocache.LoadFunc) spaceCache {
	t.Helper()
	c := ocache.New(load, ocache.WithTTL(spaceLoaderTTL), ocache.WithGCPeriod(spaceLoaderGC), ocache.WithCacheOwnedLoad()).(spaceCache)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// stubRuntimeCache is the space cache whose loads publish a stub runtime;
// prepare, when set, scripts the tree syncer first. rt is the runtime of
// the last load.
func stubRuntimeCache(t *testing.T, a *App, prepare func(ts *treeSyncerAdapter)) (rt func() *spaceRuntime) {
	t.Helper()
	var (
		mu   sync.Mutex
		last *spaceRuntime
	)
	a.spaceCache = newStubCache(t, func(_ context.Context, id string) (ocache.Object, error) {
		ts := a.buildTreeSyncerForSpace(id)
		if prepare != nil {
			prepare(ts)
		}
		r := stubRuntime(a, id, ts)
		mu.Lock()
		last = r
		mu.Unlock()
		return r, nil
	})
	return func() *spaceRuntime {
		mu.Lock()
		defer mu.Unlock()
		return last
	}
}

// requireClosing waits until rt's close has aborted its sync job.
func requireClosing(t *testing.T, rt *spaceRuntime) {
	t.Helper()
	recv(t, rt.ts.job.ctx.Done(), "the close aborting the sync job")
}
