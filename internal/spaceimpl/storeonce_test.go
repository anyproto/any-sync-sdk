package spaceimpl

import (
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-sync/app/ocache"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/spaceobjects"
)

type storeBuild = func(spaceId string, closing bool) *spaceobjects.Store

func newStoreOnceService(t *testing.T) (*Service, func(spaceId string) *spaceobjects.Store) {
	t.Helper()
	db, err := anystore.Open(t.Context(), filepath.Join(t.TempDir(), "sdk.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	s := &Service{db: db, stores: map[string]*spaceobjects.Store{}, building: map[string]chan struct{}{}}
	bare := func(spaceId string) *spaceobjects.Store {
		st := spaceobjects.NewStore(spaceobjects.StoreConfig{
			DB: db, SpaceId: spaceId, Alloc: object.NewVersionAllocator(""), DisableHistory: true,
		})
		t.Cleanup(func() { _ = st.Close() })
		return st
	}
	return s, bare
}

// blockingBuild returns a build that signals started and parks on
// release before it returns bare(spaceId).
func blockingBuild(bare func(string) *spaceobjects.Store) (build storeBuild, started, release chan struct{}) {
	started, release = make(chan struct{}), make(chan struct{})
	return func(spaceId string, _ bool) *spaceobjects.Store {
		close(started)
		<-release
		return bare(spaceId)
	}, started, release
}

// requireClosed: a closed store's object cache refuses loads. An open
// bare store (no app) panics in its loader instead; that reads as the
// failure it is.
func requireClosed(t *testing.T, st *spaceobjects.Store) {
	t.Helper()
	err := func() (err error) {
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("the store is open: load panicked: %v", r)
			}
		}()
		_, err = st.Get(t.Context(), "obj")
		return err
	}()
	require.ErrorIs(t, err, ocache.ErrClosed)
}

// requireBlocked: returned has not fired after a grace period.
func requireBlocked(t *testing.T, returned <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-returned:
		t.Fatalf("%s returned while the build was in flight", what)
	case <-time.After(50 * time.Millisecond):
	}
}

func requireReturned(t *testing.T, returned <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Fatalf("%s did not return", what)
	}
}

func TestStoreOnce_OneBuildPerSpace(t *testing.T) {
	s, bare := newStoreOnceService(t)
	release := make(chan struct{})
	var builds atomic.Int32
	build := func(spaceId string, _ bool) *spaceobjects.Store {
		builds.Add(1)
		<-release
		return bare(spaceId)
	}
	const callers = 8
	results := make(chan *spaceobjects.Store, callers)
	for range callers {
		go func() { results <- s.storeOnce("a", build) }()
	}
	require.Eventually(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return builds.Load() == 1 && s.building["a"] != nil
	}, 5*time.Second, time.Millisecond)
	close(release)
	first := <-results
	for i := 1; i < callers; i++ {
		require.Same(t, first, <-results)
	}
	require.Equal(t, int32(1), builds.Load())
	require.Same(t, first, s.storeOnce("a", build), "cached after publish")
	s.mu.Lock()
	require.Empty(t, s.building)
	s.mu.Unlock()
}

func TestStoreOnce_SpacesBuildIndependently(t *testing.T) {
	s, bare := newStoreOnceService(t)
	buildA, started, release := blockingBuild(bare)
	aDone := make(chan struct{})
	go func() {
		s.storeOnce("a", buildA)
		close(aDone)
	}()
	<-started
	b := make(chan *spaceobjects.Store, 1)
	go func() { b <- s.storeOnce("b", func(id string, _ bool) *spaceobjects.Store { return bare(id) }) }()
	select {
	case st := <-b:
		require.NotNil(t, st)
	case <-time.After(5 * time.Second):
		t.Fatal("storeOnce(b) waited on a's build")
	}
	close(release)
	<-aDone
}

func TestStoreOnce_PanickingBuildReleasesWaiters(t *testing.T) {
	s, bare := newStoreOnceService(t)
	started, release := make(chan struct{}), make(chan struct{})
	var builds atomic.Int32
	build := func(spaceId string, _ bool) *spaceobjects.Store {
		if builds.Add(1) == 1 {
			close(started)
			<-release
			panic("build failed")
		}
		return bare(spaceId)
	}
	panicked := make(chan any, 1)
	go func() {
		defer func() { panicked <- recover() }()
		s.storeOnce("a", build)
	}()
	<-started
	// Parked state is not observable; several waiters and a grace
	// period make it near-certain that some are parked at the release.
	const waiters = 8
	results := make(chan *spaceobjects.Store, waiters)
	for range waiters {
		go func() { results <- s.storeOnce("a", build) }()
	}
	time.Sleep(50 * time.Millisecond)
	close(release)
	require.Equal(t, "build failed", <-panicked, "the panic reaches the builder's caller")
	for range waiters {
		select {
		case st := <-results:
			require.NotNil(t, st, "the waiter rebuilt")
		case <-time.After(5 * time.Second):
			t.Fatal("a waiter stayed parked on the panicked build")
		}
	}
	require.Equal(t, int32(2), builds.Load(), "one waiter rebuilt, the rest got its store")
}

func TestCloseStores_WaitsForTheBuildAndClosesIt(t *testing.T) {
	s, bare := newStoreOnceService(t)
	var sawClosing atomic.Bool
	started, release := make(chan struct{}), make(chan struct{})
	build := func(spaceId string, closing bool) *spaceobjects.Store {
		sawClosing.Store(closing)
		close(started)
		<-release
		return bare(spaceId)
	}
	published := make(chan *spaceobjects.Store, 1)
	go func() { published <- s.storeOnce("a", build) }()
	<-started
	require.False(t, sawClosing.Load(), "the build started before closing")

	// Close's head, then its store pass; a same-space waiter arrives in between.
	s.mu.Lock()
	s.closing = true
	s.mu.Unlock()
	waiter := make(chan *spaceobjects.Store, 1)
	go func() { waiter <- s.storeOnce("a", build) }()
	closed := make(chan struct{})
	go func() {
		s.closeStores()
		close(closed)
	}()
	requireBlocked(t, closed, "closeStores")
	close(release)
	requireReturned(t, closed, "closeStores")
	st := <-published
	s.mu.Lock()
	require.Same(t, st, s.stores["a"])
	s.mu.Unlock()
	requireClosed(t, st)
	require.Same(t, st, <-waiter, "the waiter gets the store closed")

	// A build after Close: the store is published closed.
	late := s.storeOnce("b", func(_ string, closing bool) *spaceobjects.Store {
		sawClosing.Store(closing)
		return bare("b")
	})
	require.True(t, sawClosing.Load())
	requireClosed(t, late)
	noRebuild := func(id string, _ bool) *spaceobjects.Store { t.Error("rebuilt a published store"); return bare(id) }
	require.Same(t, late, s.storeOnce("b", noRebuild), "a closed store stays published")
}

func TestTakeSpaceRuntime_WaitsForTheBuildAndTakesIt(t *testing.T) {
	s, bare := newStoreOnceService(t)
	build, started, release := blockingBuild(bare)
	published := make(chan *spaceobjects.Store, 1)
	go func() { published <- s.storeOnce("a", build) }()
	<-started

	taken := make(chan *spaceobjects.Store, 1)
	returned := make(chan struct{})
	go func() {
		taken <- s.takeSpaceRuntime("a")
		close(returned)
	}()
	requireBlocked(t, returned, "takeSpaceRuntime")
	close(release)
	requireReturned(t, returned, "takeSpaceRuntime")
	require.Same(t, <-published, <-taken, "the offload takes the store the build published")
	s.mu.Lock()
	_, present := s.stores["a"]
	require.Empty(t, s.building)
	s.mu.Unlock()
	require.False(t, present)
}

func TestBeginOffloadRuntime_BlocksStoreOnceAcrossCollectionSweep(t *testing.T) {
	ctx := t.Context()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "sdk.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	s := &Service{
		db:         db,
		stores:     map[string]*spaceobjects.Store{},
		building:   map[string]chan struct{}{},
		offloading: map[string]chan struct{}{},
	}
	build := func(spaceId string, _ bool) *spaceobjects.Store {
		st := spaceobjects.NewStore(spaceobjects.StoreConfig{
			DB: db, SpaceId: spaceId, Alloc: object.NewVersionAllocator(""), DisableHistory: true,
		})
		t.Cleanup(func() { _ = st.Close() })
		return st
	}

	first := s.storeOnce("a", build)
	firstObjs, err := first.SharedObjects(ctx)
	require.NoError(t, err)
	seedDoc(t, ctx, firstObjs, "obj1")

	taken, endOffload := s.beginOffloadRuntime("a")
	require.Same(t, first, taken)
	require.NoError(t, taken.Close())

	// A concurrent load on the offloading space must wait until the sweep
	// finishes instead of opening <spaceId>_objects mid-drop.
	rebuilt := make(chan *spaceobjects.Store, 1)
	rebuiltDone := make(chan struct{})
	go func() {
		rebuilt <- s.storeOnce("a", build)
		close(rebuiltDone)
	}()
	requireBlocked(t, rebuiltDone, "storeOnce during offload")

	// Sibling spaces continue building freely while "a" offloads.
	siblingDone := make(chan struct{})
	go func() {
		_ = s.storeOnce("b", build)
		close(siblingDone)
	}()
	requireReturned(t, siblingDone, "storeOnce(b)")

	require.NoError(t, s.dropSpaceCollections(ctx, "a"))
	endOffload()

	requireReturned(t, rebuiltDone, "storeOnce after offload")
	second := <-rebuilt
	require.NotSame(t, first, second)

	// The rebuilt store opens a fresh live <spaceId>_objects handle rather
	// than holding a dropped handle from before the sweep.
	secondObjs, err := second.SharedObjects(ctx)
	require.NoError(t, err)
	seedDoc(t, ctx, secondObjs, "obj2")
}

func TestCloseStores_WaitsForActiveOffloadAndPublishesClosedStore(t *testing.T) {
	s, bare := newStoreOnceService(t)
	_, endOffload := s.beginOffloadRuntime("a")

	s.mu.Lock()
	s.closing = true
	s.mu.Unlock()

	waiterDone := make(chan struct{})
	var got *spaceobjects.Store
	go func() {
		got = s.storeOnce("a", func(id string, _ bool) *spaceobjects.Store { return bare(id) })
		close(waiterDone)
	}()
	closeDone := make(chan struct{})
	go func() {
		s.closeStores()
		close(closeDone)
	}()

	requireBlocked(t, waiterDone, "storeOnce during active offload while closing")
	requireBlocked(t, closeDone, "closeStores during active offload")

	endOffload()
	requireReturned(t, closeDone, "closeStores after offload ends")
	requireReturned(t, waiterDone, "storeOnce after offload ends")
	requireClosed(t, got)
	s.mu.Lock()
	require.Same(t, got, s.stores["a"])
	s.mu.Unlock()
}

func TestBeginOffloadRuntime_SerializesConcurrentOffloadsAndTakes(t *testing.T) {
	s, bare := newStoreOnceService(t)
	first := s.storeOnce("a", func(id string, _ bool) *spaceobjects.Store { return bare(id) })

	taken1, end1 := s.beginOffloadRuntime("a")
	require.Same(t, first, taken1)

	secondOffloadDone := make(chan struct{})
	go func() {
		taken2, end2 := s.beginOffloadRuntime("a")
		require.Nil(t, taken2)
		end2()
		close(secondOffloadDone)
	}()
	takeDone := make(chan struct{})
	go func() {
		require.Nil(t, s.takeSpaceRuntime("a"))
		close(takeDone)
	}()
	requireBlocked(t, secondOffloadDone, "concurrent beginOffloadRuntime")
	requireBlocked(t, takeDone, "concurrent takeSpaceRuntime")

	end1()
	requireReturned(t, secondOffloadDone, "concurrent beginOffloadRuntime")
	requireReturned(t, takeDone, "concurrent takeSpaceRuntime")
}

func TestBeginOffloadRuntime_TwoOffloadsBehindOneBuildDoNotClobberBarrier(t *testing.T) {
	s, bare := newStoreOnceService(t)
	build, started, releaseBuild := blockingBuild(bare)

	built := make(chan *spaceobjects.Store, 1)
	go func() { built <- s.storeOnce("a", build) }()
	<-started

	// Queue two offloads behind the in-flight build so both enter awaitBuildLocked.
	off1Ready := make(chan func(), 1)
	off2Ready := make(chan func(), 1)
	var taken1, taken2 *spaceobjects.Store
	go func() {
		st, end := s.beginOffloadRuntime("a")
		taken1 = st
		off1Ready <- end
	}()
	go func() {
		st, end := s.beginOffloadRuntime("a")
		taken2 = st
		off2Ready <- end
	}()
	time.Sleep(30 * time.Millisecond)

	// Release the build: exactly one offload acquires the barrier first while
	// the second stays parked behind that barrier instead of overwriting it.
	close(releaseBuild)
	published := <-built

	var (
		firstEnd   func()
		secondChan <-chan func()
	)
	select {
	case firstEnd = <-off1Ready:
		require.Same(t, published, taken1)
		secondChan = off2Ready
	case firstEnd = <-off2Ready:
		require.Same(t, published, taken2)
		secondChan = off1Ready
	case <-time.After(5 * time.Second):
		require.FailNow(t, "neither offload acquired the barrier after build completed")
	}

	select {
	case <-secondChan:
		require.FailNow(t, "second offload entered concurrently with the first offload")
	case <-time.After(30 * time.Millisecond):
	}

	// End the first offload so the second offload acquires its own barrier.
	firstEnd()
	var secondEnd func()
	select {
	case secondEnd = <-secondChan:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "second offload did not acquire the barrier after first finished")
	}

	// A storeOnce caller arriving while the second offload holds the barrier
	// must block (would have bypassed immediately if firstEnd deleted second's barrier).
	rebuiltDone := make(chan struct{})
	go func() {
		_ = s.storeOnce("a", func(id string, _ bool) *spaceobjects.Store { return bare(id) })
		close(rebuiltDone)
	}()
	requireBlocked(t, rebuiltDone, "storeOnce during second offload")

	secondEnd()
	requireReturned(t, rebuiltDone, "storeOnce after both offloads finished")
}
