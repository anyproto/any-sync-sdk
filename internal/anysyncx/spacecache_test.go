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

type fakeSpace struct{ id string }

func (f *fakeSpace) Id() string                           { return f.id }
func (f *fakeSpace) Inner() commonspace.Space             { return nil }
func (f *fakeSpace) SyncHeads(context.Context) error      { return nil }
func (f *fakeSpace) Close() error                         { return nil }
func (f *fakeSpace) TryClose(time.Duration) (bool, error) { return true, nil }

type stubCommonSpace struct {
	commonspace.Space
	ts *treeSyncerAdapter
}

func (s stubCommonSpace) Close() error {
	if s.ts != nil {
		_ = s.ts.Close(context.Background())
	}
	return nil
}

func (stubCommonSpace) TryClose(time.Duration) (bool, error) { return true, nil }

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
			// context.Background() while an eviction is already waiting to drain
			// this round.
			_, reenterErr = a.GetSpace(context.Background(), "sp")
		},
	}
	a = &App{
		sync:       newSpaceSyncHandler(),
		tree:       &treeManagerAdapter{registry: reg},
		syncStatus: syncstatus.NewService(),
		treeLimits: newPeerLimits(),
		syncers:    map[string]*treeSyncerAdapter{},
	}
	var sw *spaceWrapper
	a.spaceCache = ocache.New(func(_ context.Context, id string) (ocache.Object, error) {
		ts := a.buildTreeSyncerForSpace(id)
		a.registerTreeSyncer(id, ts)
		sw = &spaceWrapper{id: id, cs: stubCommonSpace{ts: ts}, ts: ts, app: a}
		return sw, nil
	}, ocache.WithTTL(spaceLoaderTTL), ocache.WithGCPeriod(spaceLoaderGC)).(spaceCache)
	t.Cleanup(func() { _ = a.spaceCache.Close() })

	_, err := a.GetSpace(ctx, "sp")
	require.NoError(t, err)
	require.NotNil(t, sw)

	roundDone := make(chan error, 1)
	go func() {
		roundDone <- sw.ts.SyncAll(ctx, fakePeer{id: "peer1"}, nil, []string{"non-payload-tree"})
	}()
	<-inRound

	// Idle TTL TryClose must refuse immediately while an inline round is active.
	closed, err := sw.TryClose(0)
	require.NoError(t, err)
	assert.False(t, closed, "TryClose must decline while an inline sync round is active")

	evictDone := make(chan error, 1)
	go func() {
		evictDone <- a.EvictSpace(ctx, "sp")
	}()

	// Wait until EvictSpace has cancelled sw.ts.job and is waiting for the round
	// to drain BEFORE ocache marks the entry closing.
	require.Eventually(t, func() bool {
		return sw.ts.job.ctx.Err() != nil
	}, 2*time.Second, 5*time.Millisecond)
	_, stillActive := a.PeekSpace("sp")
	assert.True(t, stillActive, "entry must remain active while draining the sync job")

	close(releaseRound)

	select {
	case err := <-roundDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "inline round deadlocked re-entering GetSpace")
	}
	require.NoError(t, reenterErr, "re-entrant GetSpace during job drain must succeed")

	select {
	case err := <-evictDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "EvictSpace did not complete after inline round drained")
	}
	_, ok := a.PeekSpace("sp")
	assert.False(t, ok)
}

func TestEvictSpace_ClosedCacheAndCloseSyncJobsInFlight(t *testing.T) {
	ctx := context.Background()
	reg := &scriptedRegistry{}
	a := &App{
		sync:       newSpaceSyncHandler(),
		tree:       &treeManagerAdapter{registry: reg},
		syncStatus: syncstatus.NewService(),
		treeLimits: newPeerLimits(),
		syncers:    map[string]*treeSyncerAdapter{},
	}
	a.spaceCache = ocache.New(func(_ context.Context, id string) (ocache.Object, error) {
		return &fakeSpace{id: id}, nil
	}, ocache.WithTTL(spaceLoaderTTL), ocache.WithGCPeriod(spaceLoaderGC)).(spaceCache)

	inFlight := a.buildTreeSyncerForSpace("sp-inflight")
	a.CloseSyncJobs()
	assert.False(t, inFlight.job.enterInline(), "CloseSyncJobs must close syncers still mid-Init")

	late := a.buildTreeSyncerForSpace("sp-late")
	assert.False(t, late.job.enterInline(), "syncers built after CloseSyncJobs must start closed")

	require.NoError(t, a.spaceCache.Close())
	require.ErrorIs(t, a.EvictSpace(ctx, "sp"), ocache.ErrClosed)
}

func TestLoadedGuestKeyMatches_FalseWhilePeekBusy(t *testing.T) {
	ctx := context.Background()
	loading := make(chan struct{})
	release := make(chan struct{})
	a := &App{}
	a.spaceCache = ocache.New(func(_ context.Context, id string) (ocache.Object, error) {
		close(loading)
		<-release
		return &fakeSpace{id: id}, nil
	}, ocache.WithTTL(spaceLoaderTTL), ocache.WithGCPeriod(spaceLoaderGC)).(spaceCache)
	t.Cleanup(func() { _ = a.spaceCache.Close() })

	assert.True(t, a.LoadedGuestKeyMatches("sp", nil), "absent entry matches")

	loadDone := make(chan error, 1)
	go func() {
		_, err := a.GetSpace(ctx, "sp")
		loadDone <- err
	}()
	<-loading

	assert.False(t, a.LoadedGuestKeyMatches("sp", nil), "in-flight load must report false so JoinGuest waits/evicts")

	close(release)
	require.NoError(t, <-loadDone)
}
