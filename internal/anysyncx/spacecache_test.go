package anysyncx

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/anyproto/any-sync/app/ocache"
	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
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

// scriptedLoad is one answer of scriptedCache: the error, and whether
// the load ran on the caller's ctx or was another caller's, shared.
type scriptedLoad struct {
	err error
	own bool
}

// scriptedCache answers each Get with the next scripted load, then a
// space from a load of the caller's own.
type scriptedCache struct {
	spaceCache
	loads []scriptedLoad
	calls int
}

func (c *scriptedCache) Get(ctx context.Context, id string) (ocache.Object, error) {
	c.calls++
	own, err := true, error(nil)
	if c.calls <= len(c.loads) {
		own, err = c.loads[c.calls-1].own, c.loads[c.calls-1].err
	}
	if tok, ok := ctx.Value(loadTokenKey{}).(*loadToken); ok && own {
		tok.ran.Store(true)
	}
	if err != nil {
		return nil, err
	}
	return &fakeSpace{id: id}, nil
}

// GetSpaceCreating loads again after a failed load it shared with
// another caller, up to createLoadAttempts loads; a failure of a load it
// ran itself is final.
func TestGetSpaceCreating_ReloadsAfterAForeignFailure(t *testing.T) {
	ctx := context.Background()
	miss := fmt.Errorf("anysyncx: NewSpace sp: %w", spacesyncproto.ErrSpaceMissing)
	boom := errors.New("boom")
	foreign := func(err error) scriptedLoad { return scriptedLoad{err: err} }
	cases := []struct {
		name      string
		loads     []scriptedLoad
		wantErr   error
		wantCalls int
	}{
		{"foreign miss", []scriptedLoad{foreign(miss)}, nil, 2},
		{"foreign network error", []scriptedLoad{foreign(boom)}, nil, 2},
		{"bounded", []scriptedLoad{foreign(miss), foreign(miss), foreign(miss), foreign(miss)}, spacesyncproto.ErrSpaceMissing, createLoadAttempts},
		{"own failure", []scriptedLoad{{err: boom, own: true}}, boom, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cache := &scriptedCache{loads: tc.loads}
			a := &App{spaceCache: cache}
			h, err := a.GetSpaceCreating(ctx, "sp")
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
				require.Equal(t, "sp", h.Id())
			}
			require.Equal(t, tc.wantCalls, cache.calls)
		})
	}

	// GetSpace itself never reloads.
	cache := &scriptedCache{loads: []scriptedLoad{foreign(miss)}}
	_, err := (&App{spaceCache: cache}).GetSpace(ctx, "sp")
	require.ErrorIs(t, err, spacesyncproto.ErrSpaceMissing)
	require.Equal(t, 1, cache.calls)
}

func TestEvictSpace_TimeoutDuringLoadPreservesSpaceAndSyncer(t *testing.T) {
	ctx := context.Background()
	reg := &scriptedRegistry{}
	a := &App{
		tree:       &treeManagerAdapter{registry: reg},
		syncStatus: syncstatus.NewService(),
		treeLimits: newPeerLimits(),
		syncers:    map[string]*treeSyncerAdapter{},
		parked:     map[string]*parkedSet{},
	}

	loading := make(chan struct{})
	release := make(chan struct{})
	var built *treeSyncerAdapter
	a.spaceCache = ocache.New(func(ctx context.Context, id string) (ocache.Object, error) {
		built = a.buildTreeSyncerForSpace(id)
		close(loading)
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		a.registerTreeSyncer(id, built)
		return &fakeSpace{id: id}, nil
	}, ocache.WithTTL(spaceLoaderTTL), ocache.WithGCPeriod(spaceLoaderGC)).(spaceCache)
	t.Cleanup(func() { _ = a.spaceCache.Close() })

	loadDone := make(chan error, 1)
	go func() {
		_, err := a.GetSpace(ctx, "sp")
		loadDone <- err
	}()
	<-loading

	// A timed-out eviction returns DeadlineExceeded while the load stays live
	// and has not registered its syncer in a.syncers yet.
	evictCtx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, a.EvictSpace(evictCtx, "sp"), context.DeadlineExceeded)
	require.Empty(t, a.syncers, "in-flight load must not expose its syncer before Init succeeds")

	close(release)
	require.NoError(t, <-loadDone)
	_, ok := a.PeekSpace("sp")
	require.True(t, ok, "space publishes once the load finishes")

	// Selective-sync inline rounds on the published space still execute and materialize trees.
	require.NoError(t, built.SyncAll(ctx, fakePeer{id: "peer1"}, nil, []string{"payloads-1"}))
	require.Equal(t, []string{"payloads-1"}, reg.got())
}

func TestEvictSpace_ReturnsNilWhenInFlightLoadFails(t *testing.T) {
	ctx := context.Background()
	loading := make(chan struct{})
	release := make(chan struct{})
	a := &App{}
	a.spaceCache = ocache.New(func(_ context.Context, _ string) (ocache.Object, error) {
		close(loading)
		<-release
		return nil, errStorageDeleting
	}, ocache.WithTTL(spaceLoaderTTL), ocache.WithGCPeriod(spaceLoaderGC)).(spaceCache)
	t.Cleanup(func() { _ = a.spaceCache.Close() })

	go func() { _, _ = a.GetSpace(ctx, "sp") }()
	<-loading

	evictDone := make(chan error, 1)
	go func() { evictDone <- a.EvictSpace(ctx, "sp") }()
	close(release)
	require.NoError(t, <-evictDone, "a failed load leaves no cached entry behind")

	cancelledCtx, cancel := context.WithCancel(ctx)
	cancel()
	require.NoError(t, a.EvictSpace(cancelledCtx, "absent"), "absent entry must return nil even with a cancelled ctx")
}

func TestEvictSpace_DrainsInlineRoundReenteringGetSpaceWithoutDeadlock(t *testing.T) {
	ctx := context.Background()
	inRound := make(chan struct{})
	releaseRound := make(chan struct{})
	var reenterErr error

	var a *App
	reg := &scriptedRegistry{
		onGet: func(_ context.Context, _ string) {
			close(inRound)
			<-releaseRound
			// Selective-sync validator and park callbacks re-enter GetSpace with
			// context.Background() while EvictSpace is draining this round.
			_, reenterErr = a.GetSpace(context.Background(), "sp")
		},
	}
	a = &App{
		sync:       newSpaceSyncHandler(),
		tree:       &treeManagerAdapter{registry: reg},
		syncStatus: syncstatus.NewService(),
		treeLimits: newPeerLimits(),
		syncers:    map[string]*treeSyncerAdapter{},
		parked:     map[string]*parkedSet{},
	}
	var rt *spaceRuntime
	a.spaceCache = ocache.New(func(_ context.Context, id string) (ocache.Object, error) {
		ts := a.buildTreeSyncerForSpace(id)
		rt = stubRuntime(a, id, ts)
		return rt, nil
	}, ocache.WithTTL(spaceLoaderTTL), ocache.WithGCPeriod(spaceLoaderGC)).(spaceCache)
	t.Cleanup(func() { _ = a.spaceCache.Close() })

	_, err := a.GetSpace(ctx, "sp")
	require.NoError(t, err)
	require.NotNil(t, rt)

	roundDone := make(chan error, 1)
	go func() {
		roundDone <- rt.ts.SyncAll(ctx, fakePeer{id: "peer1"}, nil, []string{"non-payload-tree"})
	}()
	<-inRound

	evictDone := make(chan error, 1)
	go func() {
		evictDone <- a.EvictSpace(ctx, "sp")
	}()

	// Wait until EvictSpace enters drainForEvict before ocache.RemoveSame so
	// the cached space stays PeekHit while the round re-enters GetSpace.
	require.Eventually(t, func() bool {
		rt.ts.job.mu.Lock()
		paused := rt.ts.job.paused
		rt.ts.job.mu.Unlock()
		return paused
	}, 2*time.Second, 5*time.Millisecond)

	close(releaseRound)

	select {
	case err := <-roundDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "inline round deadlocked re-entering GetSpace")
	}
	require.NoError(t, reenterErr, "GetSpace succeeds while drainForEvict waits ahead of ocache removal")

	select {
	case err := <-evictDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "EvictSpace did not complete after inline round drained")
	}
	_, ok := a.PeekSpace("sp")
	assert.False(t, ok)
}

func TestEvictSpace_TimeoutDuringSyncPassResumesJob(t *testing.T) {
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
	a := &App{
		sync:       newSpaceSyncHandler(),
		tree:       &treeManagerAdapter{registry: reg},
		syncStatus: syncstatus.NewService(),
		treeLimits: newPeerLimits(),
		syncers:    map[string]*treeSyncerAdapter{},
		parked:     map[string]*parkedSet{},
	}
	var rt *spaceRuntime
	a.spaceCache = ocache.New(func(_ context.Context, id string) (ocache.Object, error) {
		ts := a.buildTreeSyncerForSpace(id)
		ts.fetcher = fetcher
		rt = stubRuntime(a, id, ts)
		return rt, nil
	}, ocache.WithTTL(spaceLoaderTTL), ocache.WithGCPeriod(spaceLoaderGC)).(spaceCache)
	t.Cleanup(func() { _ = a.spaceCache.Close() })

	_, err := a.GetSpace(ctx, "sp")
	require.NoError(t, err)

	roundDone := make(chan error, 1)
	go func() {
		roundDone <- rt.ts.SyncAll(ctx, fakePeer{id: "peer1"}, nil, []string{"m01", "m02"})
	}()
	<-inFetch

	shortCtx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, a.EvictSpace(shortCtx, "sp"), context.DeadlineExceeded)
	_, ok := a.PeekSpace("sp")
	assert.True(t, ok, "timed-out EvictSpace must leave the cached space resident")

	close(releaseFetch)
	require.NoError(t, <-roundDone)
	assert.ElementsMatch(t, []string{"m01", "m02"}, reg.got(), "sync job must resume and finish queued items after timed-out eviction")
}

func TestEvictSpace_TimeoutDuringInlineSyncParksAndClearsSyncingCount(t *testing.T) {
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
	a := &App{
		sync:       newSpaceSyncHandler(),
		tree:       &treeManagerAdapter{registry: reg},
		syncStatus: syncstatus.NewService(),
		treeLimits: newPeerLimits(),
		syncers:    map[string]*treeSyncerAdapter{},
		parked:     map[string]*parkedSet{},
	}
	var rt *spaceRuntime
	a.spaceCache = ocache.New(func(_ context.Context, id string) (ocache.Object, error) {
		ts := a.buildTreeSyncerForSpace(id)
		rt = stubRuntime(a, id, ts)
		return rt, nil
	}, ocache.WithTTL(spaceLoaderTTL), ocache.WithGCPeriod(spaceLoaderGC)).(spaceCache)
	t.Cleanup(func() { _ = a.spaceCache.Close() })

	_, err := a.GetSpace(ctx, "sp")
	require.NoError(t, err)

	roundDone := make(chan error, 1)
	go func() {
		roundDone <- rt.ts.SyncAll(ctx, fakePeer{id: "peer1"}, nil, []string{"m01", "m02"})
	}()
	<-inGet

	shortCtx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, a.EvictSpace(shortCtx, "sp"), context.DeadlineExceeded)

	close(releaseGet)
	require.NoError(t, <-roundDone)
	assert.Equal(t, 0, a.SyncingTreeCount("sp"), "timed-out eviction on inline sync must not leak syncing tree count")
	assert.ElementsMatch(t, []string{"m01", "m02"}, rt.ts.pendingIds(), "interrupted and remaining inline trees must be parked for retry")
}

func TestEvictSpace_DrainsOnRoundCallbackReenteringGetSpace(t *testing.T) {
	ctx := context.Background()
	inRecord := make(chan struct{})
	releaseRecord := make(chan struct{})
	var reenterErr error

	var a *App
	a = &App{
		sync:       newSpaceSyncHandler(),
		tree:       &treeManagerAdapter{registry: &scriptedRegistry{}},
		syncStatus: syncstatus.NewService(),
		treeLimits: newPeerLimits(),
		syncers:    map[string]*treeSyncerAdapter{},
		parked:     map[string]*parkedSet{},
	}
	var rt *spaceRuntime
	a.spaceCache = ocache.New(func(_ context.Context, id string) (ocache.Object, error) {
		ts := newTreeSyncer(id, a.tree.registry, func(PeerRoundOutcome) {
			close(inRecord)
			<-releaseRecord
			_, reenterErr = a.GetSpace(context.Background(), id)
		})
		rt = stubRuntime(a, id, ts)
		return rt, nil
	}, ocache.WithTTL(spaceLoaderTTL), ocache.WithGCPeriod(spaceLoaderGC)).(spaceCache)
	t.Cleanup(func() { _ = a.spaceCache.Close() })

	_, err := a.GetSpace(ctx, "sp")
	require.NoError(t, err)

	roundDone := make(chan error, 1)
	go func() {
		roundDone <- rt.ts.SyncAll(ctx, fakePeer{id: "peer1"}, nil, nil)
	}()
	<-inRecord

	evictDone := make(chan error, 1)
	go func() {
		evictDone <- a.EvictSpace(ctx, "sp")
	}()
	require.Eventually(t, func() bool {
		rt.ts.job.mu.Lock()
		paused := rt.ts.job.paused
		rt.ts.job.mu.Unlock()
		return paused
	}, 2*time.Second, 5*time.Millisecond)

	close(releaseRecord)
	require.NoError(t, <-roundDone)
	require.NoError(t, reenterErr)
	require.NoError(t, <-evictDone)
	_, ok := a.PeekSpace("sp")
	assert.False(t, ok)
}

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
	a := &App{
		sync:       newSpaceSyncHandler(),
		tree:       &treeManagerAdapter{registry: reg},
		syncStatus: syncstatus.NewService(),
		treeLimits: newPeerLimits(),
		syncers:    map[string]*treeSyncerAdapter{},
		parked:     map[string]*parkedSet{},
	}
	var rt *spaceRuntime
	a.spaceCache = ocache.New(func(_ context.Context, id string) (ocache.Object, error) {
		ts := a.buildTreeSyncerForSpace(id)
		ts.fetcher = fetcher
		rt = stubRuntime(a, id, ts)
		return rt, nil
	}, ocache.WithTTL(spaceLoaderTTL), ocache.WithGCPeriod(spaceLoaderGC)).(spaceCache)
	t.Cleanup(func() { _ = a.spaceCache.Close() })

	_, err := a.GetSpace(ctx, "sp")
	require.NoError(t, err)

	roundDone := make(chan error, 1)
	go func() {
		roundDone <- rt.ts.SyncAll(ctx, fakePeer{id: "peer1"}, nil, []string{"m01"})
	}()
	<-inFetch

	firstEvict := make(chan error, 1)
	go func() {
		firstEvict <- a.EvictSpace(ctx, "sp")
	}()
	require.Eventually(t, func() bool {
		return len(rt.ts.job.drainSem) == 1
	}, 2*time.Second, 5*time.Millisecond)

	// A second concurrent EvictSpace with a short deadline must time out promptly
	// on drainSem rather than blocking until firstEvict finishes.
	shortCtx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	defer cancel()
	start := time.Now()
	require.ErrorIs(t, a.EvictSpace(shortCtx, "sp"), context.DeadlineExceeded)
	assert.Less(t, time.Since(start), time.Second)

	close(releaseFetch)
	require.NoError(t, <-firstEvict)
	require.NoError(t, <-roundDone)
}
