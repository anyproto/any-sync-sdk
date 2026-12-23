package spaceimpl

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anyproto/any-sync/app/ocache2"
	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/anysyncx"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/files/status"
	"github.com/anyproto/any-sync-sdk/internal/properties"
	"github.com/anyproto/any-sync-sdk/internal/spaceobjects"
	"github.com/anyproto/any-sync-sdk/internal/techspace"
	"github.com/anyproto/any-sync-sdk/space"
)

// lifecycleTimeout bounds every wait of the lifecycle tests: a call that
// outlives it is taken as a deadlock.
const lifecycleTimeout = 30 * time.Second

// testHooks wraps the Service's space hooks with blocking points and
// records every attachment the Service builds.
type testHooks struct {
	*Service

	mu sync.Mutex
	// beforeAdmit runs before the Service's admission of a load,
	// admitted after an admission that passed, beforeAttach before the
	// Service builds an attachment.
	beforeAdmit  func(spaceId string)
	admitted     func(spaceId string)
	beforeAttach func(spaceId string)
	built        []*spaceAttachment
}

func (h *testHooks) set(fn func(h *testHooks)) {
	h.mu.Lock()
	fn(h)
	h.mu.Unlock()
}

func (h *testHooks) Admit(ctx context.Context, spaceId string) error {
	h.mu.Lock()
	before, after := h.beforeAdmit, h.admitted
	h.mu.Unlock()
	if before != nil {
		before(spaceId)
	}
	err := h.Service.Admit(ctx, spaceId)
	if err == nil && after != nil {
		after(spaceId)
	}
	return err
}

func (h *testHooks) Attach(ctx context.Context, sp commonspace.Space) (anysyncx.SpaceAttachment, error) {
	h.mu.Lock()
	before := h.beforeAttach
	h.mu.Unlock()
	if before != nil {
		before(sp.Id())
	}
	att, err := h.Service.Attach(ctx, sp)
	if a, ok := att.(*spaceAttachment); ok && a != nil {
		h.mu.Lock()
		h.built = append(h.built, a)
		h.mu.Unlock()
	}
	return att, err
}

// builtFor returns the attachments built for spaceId, oldest first.
func (h *testHooks) builtFor(spaceId string) []*spaceAttachment {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(h.built), func(a *spaceAttachment) bool { return a.id != spaceId })
}

// lifecycleEnv is a Service over a real App and tech space, offline,
// with testHooks installed as the App's space hooks.
type lifecycleEnv struct {
	ctx          context.Context
	s            *Service
	hooks        *testHooks
	closeService func() error
}

func newLifecycleEnv(t *testing.T, label string) *lifecycleEnv {
	t.Helper()
	s, ctx, closeService := newAdmissionService(t, label)
	h := &testHooks{Service: s}
	s.app.SetSpaceHooks(h)
	return &lifecycleEnv{ctx: ctx, s: s, hooks: h, closeService: closeService}
}

// addSpace stores a new local-only space under an active row built
// from rec. The space is not loaded.
func (e *lifecycleEnv) addSpace(t *testing.T, rec techspace.SpaceIndexRecord) string {
	t.Helper()
	id := storedSpace(t, e.ctx, e.s.app)
	e.s.app.MarkSpaceLocalOnly(id)
	rec.Id = id
	if rec.RemoteStatus == "" {
		rec.RemoteStatus = techspace.StatusActive
	}
	_, err := e.s.tsp.Add(e.ctx, rec)
	require.NoError(t, err)
	_, err = e.s.tsp.SetLocalStatus(e.ctx, id, techspace.StatusActive)
	require.NoError(t, err)
	return id
}

// load gets spaceId through the Service and returns the handle and the
// loaded space's attachment.
func (e *lifecycleEnv) load(t *testing.T, spaceId string) (*spaceImpl, *spaceAttachment) {
	t.Helper()
	sp, err := e.s.Get(e.ctx, spaceId)
	require.NoError(t, err)
	impl, ok := sp.(*spaceImpl)
	require.True(t, ok)
	a := e.s.attached(spaceId)
	require.NotNil(t, a)
	return impl, a
}

// requireNotLoaded checks that spaceId has no runtime in the space
// cache.
func (e *lifecycleEnv) requireNotLoaded(t *testing.T, spaceId string) {
	t.Helper()
	_, resident := e.s.app.PeekSpace(spaceId)
	require.False(t, resident, "space %s is loaded", spaceId)
	require.Nil(t, e.s.attached(spaceId))
}

// row reads spaceId's tech-space row.
func (e *lifecycleEnv) row(t *testing.T, spaceId string) techspace.SpaceIndexRecord {
	t.Helper()
	rec, ok, err := e.s.tsp.Lookup(e.ctx, spaceId)
	require.NoError(t, err)
	require.True(t, ok)
	return rec
}

// evictedFixture stores a space with a type and an object, then evicts
// it, so the next Get loads it.
func (e *lifecycleEnv) evictedFixture(t *testing.T) spaceFixture {
	t.Helper()
	id := e.addSpace(t, techspace.SpaceIndexRecord{})
	sp, a := e.load(t, id)
	typeId, objectId := seedObject(t, e.ctx, sp)
	f := spaceFixture{id: id, typeId: typeId, objectId: objectId, indexId: a.indexId}
	require.NotEmpty(t, e.collections(t, f), "the space has collections to sweep")
	require.NoError(t, e.s.Evict(e.ctx, id))
	e.requireNotLoaded(t, id)
	return f
}

// collections lists the SDK db collections of f's space.
func (e *lifecycleEnv) collections(t *testing.T, f spaceFixture) []string {
	t.Helper()
	names, err := e.s.db.GetCollectionNames(e.ctx)
	require.NoError(t, err)
	prefixes := f.prefixes()
	return slices.DeleteFunc(names, func(n string) bool {
		return !slices.ContainsFunc(prefixes, func(p string) bool { return strings.HasPrefix(n, p) })
	})
}

// collectionNames lists the collections of the SDK db.
func (e *lifecycleEnv) collectionNames(t *testing.T) []string {
	t.Helper()
	names, err := e.s.db.GetCollectionNames(e.ctx)
	require.NoError(t, err)
	return names
}

// deleteAndOffload marks spaceId deleted and offloads it, as Delete
// does.
func (e *lifecycleEnv) deleteAndOffload(spaceId string) error {
	if _, err := e.s.tsp.SetRemoteStatus(e.ctx, spaceId, techspace.StatusDeleted); err != nil {
		return err
	}
	return e.s.OffloadDeleted(e.ctx, spaceId)
}

// requireSwept checks that nothing of f's space is open or stored after
// its offload, and that a later Get is refused and builds nothing.
func (e *lifecycleEnv) requireSwept(t *testing.T, f spaceFixture) {
	t.Helper()
	e.requireNotLoaded(t, f.id)
	for _, a := range e.hooks.builtFor(f.id) {
		assert.True(t, attachmentClosed(a), "an attachment of the space is open")
		assert.True(t, storeClosed(e.ctx, a.store, f.objectId), "a Store of the space is open")
	}
	assert.Empty(t, e.collections(t, f), "collections of the offloaded space")
	assert.False(t, e.s.app.SpaceExists(f.id), "the storage file is gone")

	built := len(e.hooks.builtFor(f.id))
	_, err := e.s.Get(e.ctx, f.id)
	require.ErrorIs(t, err, space.ErrSpaceDeleted)
	_, err = e.s.StoreFor(e.ctx, f.id)
	require.ErrorIs(t, err, space.ErrSpaceDeleted)
	assert.Len(t, e.hooks.builtFor(f.id), built, "a refused load builds no Store")
	e.requireNotLoaded(t, f.id)
}

// requireDeadHandle calls a handle of f's space taken before its
// offload: object reads and writes fail, and no collection of the
// space comes back.
func (e *lifecycleEnv) requireDeadHandle(t *testing.T, sp space.Space, f spaceFixture) {
	t.Helper()
	_, err := sp.Objects().Get(e.ctx, f.objectId)
	assert.Error(t, err, "Objects().Get on an offloaded space")
	_, err = sp.Objects().Create(e.ctx, space.CreateObjectOpts{Type: f.typeId})
	assert.Error(t, err, "Objects().Create on an offloaded space")
	_, err = sp.Types().Create(e.ctx, space.TypeCreateParams{Name: "Late"})
	assert.Error(t, err, "Types().Create on an offloaded space")
	_, _ = sp.QueryObjects().All(e.ctx)
	_, _ = sp.Query(f.objectId, properties.Dataset).All(e.ctx)
	_, _ = sp.Health(e.ctx)
	_, _ = sp.Changes().ChangedSince(e.ctx, 0, 10)
	assert.Empty(t, e.collections(t, f), "a handle taken before the offload recreates collections")
}

// spaceFixture is a stored space holding a type and an object of it.
type spaceFixture struct {
	id, typeId, objectId, indexId string
}

// prefixes lists the name prefixes of the fixture's SDK collections.
func (f spaceFixture) prefixes() []string {
	return []string{f.id + "_", f.typeId + "_", f.objectId + "_", f.indexId + "_"}
}

// seedObject creates a type and an object of it.
func seedObject(t *testing.T, ctx context.Context, sp space.Space) (typeId, objectId string) {
	t.Helper()
	typeId, err := sp.Types().Create(ctx, space.TypeCreateParams{Name: "Note"})
	require.NoError(t, err)
	objectId, err = sp.Objects().Create(ctx, space.CreateObjectOpts{Type: typeId})
	require.NoError(t, err)
	return typeId, objectId
}

func attachmentClosed(a *spaceAttachment) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.closed
}

// storeClosed reports whether st refuses object loads: its object cache
// is closed.
func storeClosed(ctx context.Context, st *spaceobjects.Store, objectId string) bool {
	_, err := st.Get(ctx, objectId)
	return errors.Is(err, ocache2.ErrClosed)
}

// holdOnce returns a hook that, on its first call for spaceId, closes
// entered and waits for release.
func holdOnce(spaceId string, entered, release chan struct{}) func(string) {
	var once sync.Once
	return func(id string) {
		if id != spaceId {
			return
		}
		once.Do(func() {
			close(entered)
			<-release
		})
	}
}

// recv takes a value from ch within lifecycleTimeout.
func recv[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(lifecycleTimeout):
		require.FailNow(t, what+" did not return")
		var zero T
		return zero
	}
}

// watcherLoops are the goroutines a loaded space's watchers run.
var watcherLoops = []string{
	"spaceimpl.(*spaceIndexWatcher).loop",
	"spaceimpl.(*accountMirror).carrierLoop",
	"spaceimpl.(*accountMirror).rowLoop",
	"spaceimpl.(*accountMirror).tickLoop",
	"spaceimpl.(*aclMirrorWatcher).loop",
	"spaceimpl.(*memberWatcher).loop",
	"spaceimpl.(*memberWatcher).profileLoop",
	"spaceimpl.(*oneToOneKeysWatcher).loop",
}

// watcherGoroutines counts the running goroutines of each watcher loop.
func watcherGoroutines() map[string]int {
	out := make(map[string]int)
	for _, g := range goroutineStacks() {
		for _, fn := range watcherLoops {
			if strings.Contains(g, fn+"(") {
				out[fn]++
			}
		}
	}
	return out
}

// requireWatchers waits until the watcher goroutines are base plus
// extra.
func requireWatchers(t *testing.T, base, extra map[string]int) {
	t.Helper()
	want := make(map[string]int)
	for _, fn := range watcherLoops {
		if n := base[fn] + extra[fn]; n > 0 {
			want[fn] = n
		}
	}
	var got map[string]int
	ok := assert.Eventually(t, func() bool {
		got = watcherGoroutines()
		return assert.ObjectsAreEqual(want, got)
	}, lifecycleTimeout, 5*time.Millisecond)
	require.True(t, ok, "watcher goroutines: want %v, got %v", want, got)
}

// spaceWatchers are the goroutines one loaded space runs with its
// members watcher started.
var spaceWatchers = map[string]int{
	"spaceimpl.(*spaceIndexWatcher).loop":    1,
	"spaceimpl.(*accountMirror).carrierLoop": 1,
	"spaceimpl.(*accountMirror).rowLoop":     1,
	"spaceimpl.(*accountMirror).tickLoop":    1,
	"spaceimpl.(*aclMirrorWatcher).loop":     1,
	"spaceimpl.(*memberWatcher).loop":        1,
	"spaceimpl.(*memberWatcher).profileLoop": 1,
	"spaceimpl.(*oneToOneKeysWatcher).loop":  1,
}

// A Get racing a delete and its offload ends with no Store over the
// space and none of its collections in the SDK db. A Get that got a
// handle before the offload holds a handle whose calls fail and
// recreate nothing; a Get after it is refused and builds nothing.
func TestLifecycle_GetRacingOffloadLeavesNoStore(t *testing.T) {
	e := newLifecycleEnv(t, "get-offload")
	type got struct {
		sp  space.Space
		err error
	}
	getAsync := func(spaceId string) <-chan got {
		ch := make(chan got, 1)
		go func() {
			sp, err := e.s.Get(e.ctx, spaceId)
			ch <- got{sp, err}
		}()
		return ch
	}

	t.Run("load held in attach", func(t *testing.T) {
		f := e.evictedFixture(t)
		entered, release := make(chan struct{}), make(chan struct{})
		e.hooks.set(func(h *testHooks) { h.beforeAttach = holdOnce(f.id, entered, release) })
		t.Cleanup(func() { e.hooks.set(func(h *testHooks) { h.beforeAttach = nil }) })
		res := getAsync(f.id)
		recv(t, entered, "the load")

		// The delete lands after the load passed admission.
		_, err := e.s.tsp.SetRemoteStatus(e.ctx, f.id, techspace.StatusDeleted)
		require.NoError(t, err)
		close(release)
		r := recv(t, res, "Get")
		require.NoError(t, r.err)
		require.NoError(t, e.s.OffloadDeleted(e.ctx, f.id))

		e.requireSwept(t, f)
		e.requireDeadHandle(t, r.sp, f)
	})

	t.Run("load held before admission", func(t *testing.T) {
		f := e.evictedFixture(t)
		built := len(e.hooks.builtFor(f.id))
		entered, release := make(chan struct{}), make(chan struct{})
		e.hooks.set(func(h *testHooks) { h.beforeAdmit = holdOnce(f.id, entered, release) })
		t.Cleanup(func() { e.hooks.set(func(h *testHooks) { h.beforeAdmit = nil }) })
		res := getAsync(f.id)
		recv(t, entered, "the load")

		// Get read the row before the delete; the load reads it after.
		_, err := e.s.tsp.SetRemoteStatus(e.ctx, f.id, techspace.StatusDeleted)
		require.NoError(t, err)
		offloaded := make(chan error, 1)
		go func() { offloaded <- e.s.OffloadDeleted(e.ctx, f.id) }()
		close(release)
		r := recv(t, res, "Get")
		require.ErrorIs(t, r.err, space.ErrSpaceDeleted)
		require.NoError(t, recv(t, offloaded, "the offload"))
		assert.Len(t, e.hooks.builtFor(f.id), built, "a refused load builds no Store")

		e.requireSwept(t, f)
	})

	t.Run("load held after admission", func(t *testing.T) {
		f := e.evictedFixture(t)
		entered, release := make(chan struct{}), make(chan struct{})
		e.hooks.set(func(h *testHooks) { h.admitted = holdOnce(f.id, entered, release) })
		t.Cleanup(func() { e.hooks.set(func(h *testHooks) { h.admitted = nil }) })
		res := getAsync(f.id)
		recv(t, entered, "the load")

		_, err := e.s.tsp.SetRemoteStatus(e.ctx, f.id, techspace.StatusDeleted)
		require.NoError(t, err)
		offloaded := make(chan error, 1)
		go func() { offloaded <- e.s.OffloadDeleted(e.ctx, f.id) }()
		close(release)
		// The offload's section cancels the load: the Get loads again
		// after the section and is refused as deleted, or the load ended
		// first and its Store is closed before the sweep.
		r := recv(t, res, "Get")
		require.NoError(t, recv(t, offloaded, "the offload"))

		e.requireSwept(t, f)
		if r.err != nil {
			require.ErrorIs(t, r.err, space.ErrSpaceDeleted)
			return
		}
		e.requireDeadHandle(t, r.sp, f)
	})

	t.Run("free race", func(t *testing.T) {
		const rounds, getsPerRacer = 8, 5
		for round := range rounds {
			f := e.evictedFixture(t)
			start := make(chan struct{})
			handles := make(chan space.Space, 2*getsPerRacer)
			var wg sync.WaitGroup
			for racer := range 3 {
				wg.Go(func() {
					<-start
					for range getsPerRacer {
						if racer == 0 {
							_, _ = e.s.StoreFor(e.ctx, f.id)
							continue
						}
						if sp, err := e.s.Get(e.ctx, f.id); err == nil {
							handles <- sp
						}
					}
				})
			}
			offloaded := make(chan error, 1)
			go func() {
				<-start
				offloaded <- e.deleteAndOffload(f.id)
			}()
			close(start)
			require.NoError(t, recv(t, offloaded, "the offload"), "round %d", round)
			racers := make(chan struct{})
			go func() {
				wg.Wait()
				close(racers)
			}()
			recv(t, racers, "the racing Gets")
			close(handles)

			e.requireSwept(t, f)
			for sp := range handles {
				e.requireDeadHandle(t, sp, f)
			}
		}
	})
}

// Evict racing loads of the same space never leaves two Stores open
// over it: each new attachment is built only after the previous one and
// its Store closed. A Store taken after the last evict is a new one, and
// open.
func TestLifecycle_EvictRacingLoadsKeepsOneStore(t *testing.T) {
	e := newLifecycleEnv(t, "evict-race")
	id := e.addSpace(t, techspace.SpaceIndexRecord{})
	sp, _ := e.load(t, id)
	_, objectId := seedObject(t, e.ctx, sp)

	var (
		mu         sync.Mutex
		overlaps   []string
		unexpected []error
	)
	e.hooks.set(func(h *testHooks) {
		h.beforeAttach = func(spaceId string) {
			if spaceId != id {
				return
			}
			for i, prev := range e.hooks.builtFor(id) {
				if !attachmentClosed(prev) || !storeClosed(e.ctx, prev.store, objectId) {
					mu.Lock()
					overlaps = append(overlaps, fmt.Sprintf("attachment %d is open while another is built", i))
					mu.Unlock()
				}
			}
		}
	})

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for racer := range 4 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				var err error
				if racer%2 == 0 {
					_, err = e.s.StoreFor(e.ctx, id)
				} else {
					_, err = e.s.Get(e.ctx, id)
				}
				if err != nil && !errors.Is(err, anysyncx.ErrSpaceClosing) {
					mu.Lock()
					unexpected = append(unexpected, err)
					mu.Unlock()
				}
			}
		})
	}
	const evicts = 30
	for range evicts {
		require.NoError(t, e.s.Evict(e.ctx, id))
	}
	close(stop)
	racers := make(chan struct{})
	go func() {
		wg.Wait()
		close(racers)
	}()
	recv(t, racers, "the racing loads")

	mu.Lock()
	assert.Empty(t, overlaps)
	assert.Empty(t, unexpected, "a load racing Evict fails only as closing")
	mu.Unlock()

	require.NoError(t, e.s.Evict(e.ctx, id))
	e.requireNotLoaded(t, id)
	built := e.hooks.builtFor(id)
	require.NotEmpty(t, built)
	for i, a := range built {
		assert.True(t, attachmentClosed(a), "attachment %d", i)
		assert.True(t, storeClosed(e.ctx, a.store, objectId), "store %d", i)
	}

	st, err := e.s.StoreFor(e.ctx, id)
	require.NoError(t, err)
	assert.False(t, slices.ContainsFunc(built, func(a *spaceAttachment) bool { return a.store == st }), "a new Store")
	_, err = st.Get(e.ctx, objectId)
	require.NoError(t, err, "the new Store is open")
	assert.Len(t, e.hooks.builtFor(id), len(built)+1)
}

// A pass inside the Store that calls back into the Service for its own
// space while the space closes does not deadlock: the call is refused as
// closing, or served by the closing runtime, and the close ends.
func TestLifecycle_StorePassCallingBackDoesNotDeadlock(t *testing.T) {
	for _, tc := range []struct {
		name  string
		close func(e *lifecycleEnv, spaceId string) error
	}{
		{"evict", func(e *lifecycleEnv, spaceId string) error { return e.s.Evict(e.ctx, spaceId) }},
		{"offload", func(e *lifecycleEnv, spaceId string) error { return e.s.OffloadSpace(e.ctx, spaceId) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newLifecycleEnv(t, "reentry-"+tc.name)
			id := e.addSpace(t, techspace.SpaceIndexRecord{})
			sp, _ := e.load(t, id)
			typeId, _ := seedObject(t, e.ctx, sp)
			defer e.s.fileStatusSubs.add(id, func(space.FileStatus) {})()

			type reentry struct {
				sp                  space.Space
				getErr, storeForErr error
			}
			entered, release := make(chan struct{}), make(chan struct{})
			reentered := make(chan reentry, 1)
			var once sync.Once
			defer sp.Changes().Subscribe(func(space.ObjectChange) {
				once.Do(func() {
					close(entered)
					<-release
					var r reentry
					r.sp, r.getErr = e.s.Get(e.ctx, id)
					_, r.storeForErr = e.s.StoreFor(e.ctx, id)
					e.s.OnFileJobChange(status.Job{SpaceId: id, FileId: "file"}, false)
					reentered <- r
				})
			})()

			wrote := make(chan error, 1)
			go func() {
				_, err := sp.Objects().Create(e.ctx, space.CreateObjectOpts{Type: typeId})
				wrote <- err
			}()
			recv(t, entered, "the change callback")
			closed := make(chan error, 1)
			go func() { closed <- tc.close(e, id) }()
			require.Eventually(t, func() bool { return e.s.attached(id) == nil },
				lifecycleTimeout, time.Millisecond, "the close did not start")
			close(release)

			r := recv(t, reentered, "the callback's calls into the Service")
			if r.getErr != nil {
				assert.ErrorIs(t, r.getErr, anysyncx.ErrSpaceClosing)
			} else {
				assert.NotNil(t, r.sp)
			}
			if r.storeForErr != nil {
				assert.ErrorIs(t, r.storeForErr, anysyncx.ErrSpaceClosing)
			}
			require.NoError(t, recv(t, closed, tc.name))
			recv(t, wrote, "the write")
			e.requireNotLoaded(t, id)
		})
	}
}

// Evict stops every watcher of the space and joins its goroutines; a
// reload starts each once. A members subscription on a handle taken
// after the reload runs on the reloaded space's watcher.
func TestLifecycle_EvictStopsEveryWatcherAndReloadStartsEachOnce(t *testing.T) {
	e := newLifecycleEnv(t, "watchers")
	base := watcherGoroutines()
	_, peer, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	id := e.addSpace(t, techspace.SpaceIndexRecord{OneToOnePeer: peer.Account()})

	sp, a := e.load(t, id)
	defer sp.Members().Subscribe(func(space.MemberEvent) {})()
	requireWatchers(t, base, spaceWatchers)
	a.mu.Lock()
	mirror, members, oneToOne, account := a.aclMirror, a.members, a.oneToOneKeys, a.accountMirror
	a.mu.Unlock()
	require.NotNil(t, mirror)
	require.NotNil(t, members)
	require.NotNil(t, oneToOne)
	require.NotNil(t, account)

	require.NoError(t, e.s.Evict(e.ctx, id))
	e.requireNotLoaded(t, id)
	requireWatchers(t, base, nil)
	assert.True(t, attachmentClosed(a))
	assert.True(t, storeClosed(e.ctx, a.store, a.indexId))
	require.Error(t, a.ctx.Err(), "the runtime's life ended")
	assert.Error(t, mirror.ctx.Err())
	assert.Error(t, members.ctx.Err())
	assert.Error(t, oneToOne.ctx.Err())
	select {
	case <-account.stopCh:
	default:
		assert.Fail(t, "the account mirror runs")
	}
	a.mu.Lock()
	assert.Empty(t, a.watchers)
	a.mu.Unlock()

	sp2, a2 := e.load(t, id)
	require.NotSame(t, a, a2)
	events := make(chan space.MemberEvent, 1)
	defer sp2.Members().Subscribe(func(ev space.MemberEvent) {
		select {
		case events <- ev:
		default:
		}
	})()
	sp3, _ := e.load(t, id)
	defer sp3.Members().Subscribe(func(space.MemberEvent) {})()
	requireWatchers(t, base, spaceWatchers)
	a2.mu.Lock()
	members2 := a2.members
	a2.mu.Unlock()
	require.NotNil(t, members2)
	assert.NotSame(t, members, members2)
	assert.Same(t, members2, sp2.members.runningWatcher(), "the handle reaches the reloaded space's watcher")
	me, err := sp2.Members().Me(e.ctx)
	require.NoError(t, err)
	assert.Equal(t, e.s.app.AccountKeys().SignKey.GetPublic().Account(), me.Identity)
}

// KickProfiles, WakePlanRequiredRotations, nodeRound, the sync-status
// Total source and accountMirror reach the watchers of loaded spaces
// only, and never load a space.
func TestLifecycle_PeekersSeeLoadedSpacesOnly(t *testing.T) {
	e := newLifecycleEnv(t, "peekers")
	loaded := e.addSpace(t, techspace.SpaceIndexRecord{})
	sp, a := e.load(t, loaded)
	seedObject(t, e.ctx, sp)
	evicted := e.addSpace(t, techspace.SpaceIndexRecord{})
	spEvicted, b := e.load(t, evicted)
	seedObject(t, e.ctx, spEvicted)
	require.NoError(t, e.s.Evict(e.ctx, evicted))

	mirror := standInAclMirror(a)
	members := &memberWatcher{fetchIds: map[string]struct{}{}, fetchCh: make(chan struct{}, 1)}
	a.mu.Lock()
	a.members = members
	account := a.accountMirror
	a.mu.Unlock()

	e.s.KickProfiles()
	assert.Len(t, members.fetchCh, 1)
	assert.True(t, members.fetchAll)

	mirror.awaitsNetwork.Store(true)
	e.s.nodeRound(evicted)
	assert.False(t, kicked(mirror))
	e.s.nodeRound(loaded)
	assert.True(t, kicked(mirror))

	mirror.awaitsPlan.Store(true)
	e.s.WakePlanRequiredRotations()
	assert.True(t, kicked(mirror))
	assert.Equal(t, uint64(1), mirror.planWakeSeq.Load())

	ss := e.s.app.SyncStatus()
	require.NotNil(t, ss)
	assert.Positive(t, ss.Status(loaded).Total)
	assert.Zero(t, ss.Status(evicted).Total)

	require.NotNil(t, account)
	assert.Same(t, account, e.s.accountMirror(loaded))
	assert.Nil(t, e.s.accountMirror(evicted))
	assert.False(t, e.s.hasLiveTree(evicted, b.indexId))

	e.requireNotLoaded(t, evicted)
	assert.Len(t, e.hooks.builtFor(evicted), 1, "nothing loaded the evicted space")
	assert.Len(t, e.hooks.builtFor(loaded), 1)
}

// Service.Close closes every loaded space but the tech space, each with
// its Store and watchers. A load during and after Close is refused.
func TestLifecycle_CloseClosesUserSpacesOnly(t *testing.T) {
	e := newLifecycleEnv(t, "close")
	base := watcherGoroutines()
	sp1, a1 := e.load(t, e.addSpace(t, techspace.SpaceIndexRecord{}))
	defer sp1.Members().Subscribe(func(space.MemberEvent) {})()
	_, a2 := e.load(t, e.addSpace(t, techspace.SpaceIndexRecord{}))
	stored := e.addSpace(t, techspace.SpaceIndexRecord{})

	// An account-level goroutine holds Close after it marks the Service
	// closing.
	e.s.seedWG.Add(1)
	closed := make(chan error, 1)
	go func() { closed <- e.closeService() }()
	require.Eventually(t, e.s.isClosing, lifecycleTimeout, time.Millisecond)

	_, err := e.s.Get(e.ctx, stored)
	require.ErrorIs(t, err, anysyncx.ErrSpaceClosing, "a load during Close")
	e.requireNotLoaded(t, stored)
	e.s.seedWG.Done()
	require.NoError(t, recv(t, closed, "Close"))

	for _, a := range []*spaceAttachment{a1, a2} {
		assert.True(t, attachmentClosed(a))
		assert.True(t, storeClosed(e.ctx, a.store, a.indexId))
		e.requireNotLoaded(t, a.id)
	}
	requireWatchers(t, base, nil)
	techId := e.s.tsp.SpaceId()
	_, resident := e.s.app.PeekSpace(techId)
	assert.True(t, resident, "the tech space stays loaded")
	assert.Equal(t, []string{techId}, loadedIds(e.s.app))

	for _, id := range []string{a1.id, a2.id, stored} {
		_, err := e.s.Get(e.ctx, id)
		require.ErrorIs(t, err, anysyncx.ErrSpaceClosing, "a load after Close")
		_, err = e.s.StoreFor(e.ctx, id)
		require.ErrorIs(t, err, anysyncx.ErrSpaceClosing)
		e.requireNotLoaded(t, id)
	}
	assert.Empty(t, e.hooks.builtFor(stored))
	assert.Len(t, e.hooks.builtFor(a1.id), 1)
}

func loadedIds(app *anysyncx.App) []string {
	var ids []string
	for _, h := range app.LoadedSpaces() {
		ids = append(ids, h.Id())
	}
	return ids
}

// The parked trees and the apply gaps of a space outlive an evict and
// go with its offload.
func TestLifecycle_OffloadDropsParkedTreesAndGaps(t *testing.T) {
	e := newLifecycleEnv(t, "offload-parked")
	id := e.addSpace(t, techspace.SpaceIndexRecord{})
	_, a := e.load(t, id)
	e.s.gapSetFor(id).Set("object", true)

	// A round offers a tree no peer serves: it is parked.
	ctx, cancel := context.WithTimeout(e.ctx, 5*time.Second)
	_ = a.cs.TreeSyncer().SyncAll(ctx, (&recordNode{}).dial(t), nil, []string{"bafyreimissingtreeoftheparkedtest"})
	cancel()
	require.NoError(t, e.s.Evict(e.ctx, id))
	require.Equal(t, 1, e.s.app.ParkedTreeCount(id), "the parked set outlives the runtime")
	require.Positive(t, e.s.ApplyGapCount(id), "the gap set outlives the runtime")

	require.NoError(t, e.s.OffloadSpace(e.ctx, id))
	assert.Zero(t, e.s.app.ParkedTreeCount(id))
	assert.Zero(t, e.s.ApplyGapCount(id))
}

// At boot a row whose space stores no upgrade mark loses its flag; a row
// whose space stores marks keeps it for the ACL mirror of its load. No
// space loads.
func TestReconcileUpgradeFlags_ClearsRowsWithoutStoredMarks(t *testing.T) {
	e := newLifecycleEnv(t, "reconcile-uv")
	bare := e.addSpace(t, techspace.SpaceIndexRecord{})
	marked := e.addSpace(t, techspace.SpaceIndexRecord{})
	for _, id := range []string{bare, marked} {
		_, err := e.s.tsp.SetUpgradeRequired(e.ctx, id, true)
		require.NoError(t, err)
	}
	meta, err := e.s.db.Collection(e.ctx, crdt.MetaCollectionName)
	require.NoError(t, err)
	require.NoError(t, crdt.RecordSpaceUpgradeMarks(e.ctx, meta, marked, map[string]int{"future.dataset": 1}))

	e.s.ReconcileUpgradeFlags(e.ctx)
	assert.False(t, e.row(t, bare).UpgradeRequired)
	assert.True(t, e.row(t, marked).UpgradeRequired)
	for _, id := range []string{bare, marked} {
		e.requireNotLoaded(t, id)
		assert.Empty(t, e.hooks.builtFor(id))
	}
}

// A space whose stored upgrade marks this SDK satisfies has its row flag
// cleared by the ACL mirror pass of its load, and the marks pruned.
func TestLifecycle_LoadClearsASatisfiedUpgradeFlag(t *testing.T) {
	e := newLifecycleEnv(t, "load-uv")
	id := e.addSpace(t, techspace.SpaceIndexRecord{})
	_, err := e.s.tsp.SetUpgradeRequired(e.ctx, id, true)
	require.NoError(t, err)
	meta, err := e.s.db.Collection(e.ctx, crdt.MetaCollectionName)
	require.NoError(t, err)
	require.NoError(t, crdt.RecordSpaceUpgradeMarks(e.ctx, meta, id, map[string]int{properties.Dataset: properties.FormatVersion - 1}))
	e.s.ReconcileUpgradeFlags(e.ctx)
	require.True(t, e.row(t, id).UpgradeRequired, "stored marks are left to the load")

	_, a := e.load(t, id)
	assert.False(t, a.store.UpgradeRequired())
	require.Eventually(t, func() bool { return !e.row(t, id).UpgradeRequired }, lifecycleTimeout, 5*time.Millisecond)
	marks, err := crdt.LoadSpaceUpgradeMarks(e.ctx, meta, id)
	require.NoError(t, err)
	assert.Empty(t, marks)
}

// A caller inside a read transaction on the SDK db loads a space. A
// cancelled caller gets its own cancellation and leaves nothing loaded.
func TestStoreFor_CallerContextDoesNotReachTheLoad(t *testing.T) {
	e := newLifecycleEnv(t, "storefor-ctx")
	id := e.addSpace(t, techspace.SpaceIndexRecord{})

	cancelled, cancel := context.WithCancel(e.ctx)
	cancel()
	_, err := e.s.StoreFor(cancelled, id)
	require.ErrorIs(t, err, context.Canceled)
	e.requireNotLoaded(t, id)

	rtx, err := e.s.db.ReadTx(e.ctx)
	require.NoError(t, err)
	defer func() { _ = rtx.Commit() }()
	st, err := e.s.StoreFor(rtx.Context(), id)
	require.NoError(t, err)
	gen, err := st.Generation(e.ctx)
	require.NoError(t, err)
	assert.NotEmpty(t, gen)
}

// TestLifecycle_KeptHandleMembersRefused checks that the members of a
// handle kept across an evict or an offload fail with ErrStoreClosed and
// create no members collection.
func TestLifecycle_KeptHandleMembersRefused(t *testing.T) {
	e := newLifecycleEnv(t, "kept-members")
	for _, tc := range []struct {
		name  string
		close func(spaceId string) error
	}{
		{name: "evict", close: func(spaceId string) error { return e.s.Evict(e.ctx, spaceId) }},
		{name: "offload", close: e.deleteAndOffload},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := e.addSpace(t, techspace.SpaceIndexRecord{})
			sp, _ := e.load(t, id)
			members := id + "_" + MembersCollection
			require.NotContains(t, e.collectionNames(t), members)
			require.NoError(t, tc.close(id))

			_, err := sp.Members().Query().All(e.ctx)
			assert.ErrorIs(t, err, spaceobjects.ErrStoreClosed)
			assert.NotContains(t, e.collectionNames(t), members)
		})
	}
}

// TestLifecycle_KeptHandleWaitIndexSyncedAfterEvict checks that
// WaitIndexSynced on a handle kept across an evict returns
// ErrStoreClosed instead of waiting for its ctx.
func TestLifecycle_KeptHandleWaitIndexSyncedAfterEvict(t *testing.T) {
	e := newLifecycleEnv(t, "kept-wait-index")
	id := e.addSpace(t, techspace.SpaceIndexRecord{})
	sp, a := e.load(t, id)
	require.NoError(t, e.s.seedSpaceIndexOnCreate(e.ctx, a.store, id, space.CreateRequest{Name: "Kept"}, space.SpaceTypeAny))
	require.NoError(t, sp.WaitIndexSynced(e.ctx), "the live handle")
	require.NoError(t, e.s.Evict(e.ctx, id))

	ctx, cancel := context.WithTimeout(e.ctx, 10*time.Second)
	defer cancel()
	assert.ErrorIs(t, sp.WaitIndexSynced(ctx), spaceobjects.ErrStoreClosed)
	assert.NoError(t, ctx.Err(), "the kept handle waited for its ctx")
}

// TestLifecycle_WaitIndexSyncedStoreClosesInARound checks that
// WaitIndexSynced whose Store closes during a round of the wait returns
// ErrStoreClosed without sleeping its backoff. The handle's Store holds
// no space, so the index never arrives, and the round's load of the
// space waits until the Store closed.
func TestLifecycle_WaitIndexSyncedStoreClosesInARound(t *testing.T) {
	e := newLifecycleEnv(t, "wait-index-closing")
	id := e.addSpace(t, techspace.SpaceIndexRecord{})
	st := spaceobjects.NewStore(spaceobjects.StoreConfig{DB: e.s.db, SpaceId: id})
	t.Cleanup(func() { _ = st.Close() })
	sp := newSpace(id, e.s.app, e.s.tsp, st, e.s)
	entered, admit := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(admit) })
	t.Cleanup(release)
	e.hooks.set(func(h *testHooks) { h.beforeAdmit = holdOnce(id, entered, admit) })
	ctx, cancel := context.WithTimeout(e.ctx, lifecycleTimeout)
	defer cancel()

	waited := goErr(func() error { return sp.WaitIndexSynced(ctx) })
	recv(t, entered, "the round's load of the space")
	require.NoError(t, st.Close())
	release()
	var (
		err   error
		slept bool
	)
	require.Eventually(t, func() bool {
		slept = slept || inWaitBackoff()
		select {
		case err = <-waited:
			return true
		default:
			return false
		}
	}, lifecycleTimeout, time.Millisecond, "the wait did not return")
	assert.ErrorIs(t, err, spaceobjects.ErrStoreClosed)
	assert.False(t, slept, "the wait slept its backoff")
}

// waitBackoff matches a goroutine parked in WaitIndexSynced's own select,
// the backoff between rounds; runtime frames, when shown, precede it.
var waitBackoff = regexp.MustCompile(`^goroutine \d+ \[select[^\]]*\]:\n(?:runtime\.[^\n]*\n[^\n]*\n)*[^\n]*\(\*spaceImpl\)\.WaitIndexSynced\(`)

// inWaitBackoff reports whether a WaitIndexSynced sleeps its backoff.
func inWaitBackoff() bool {
	return slices.ContainsFunc(goroutineStacks(), waitBackoff.MatchString)
}
