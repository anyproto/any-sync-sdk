package gc

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"maps"
	mrand "math/rand"
	"path/filepath"
	"sync"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-sync/commonfile/fileservice"
	"github.com/ipfs/go-cid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/files/carfile"
	"github.com/anyproto/any-sync-sdk/internal/files/crypt"
	"github.com/anyproto/any-sync-sdk/internal/files/store"
)

const spaceId = "space.test"

type rowFact struct{ durable, exists bool }

type fakeRows struct {
	m            map[string]rowFact
	intents      map[string][]string // ownerId/rootCid → resolvable fileIds
	onResolve    func()              // runs inside ResolveIntent when set
	onSpaceFiles func()              // runs inside SpaceFiles when set
	st           *store.Store
	byRoot       map[string]RootRows
}

func (f *fakeRows) SpaceFiles(_ context.Context, spId string) (map[string]RootRows, error) {
	if f.onSpaceFiles != nil {
		f.onSpaceFiles()
	}
	rows := map[string]bool{}
	for id, e := range f.m {
		if e.exists {
			rows[id] = e.durable
		}
	}
	out := map[string]RootRows{}
	if f.st != nil {
		out = rootsOf(f.st, spId, rows)
	}
	maps.Copy(out, f.byRoot)
	return out, nil
}

func (f *fakeRows) ResolveIntent(_ context.Context, _ string, ownerId string, root cid.Cid) ([]string, error) {
	if f.onResolve != nil {
		f.onResolve()
	}
	return f.intents[ownerId+"/"+root.String()], nil
}

func rootsOf(st *store.Store, spId string, rows map[string]bool) map[string]RootRows {
	out := map[string]RootRows{}
	infos, err := st.ListSpace(context.Background(), spId)
	if err != nil {
		panic(err)
	}
	for _, info := range infos {
		r, ok := RootRows{Durable: true}, false
		for _, ref := range info.Refs {
			if durable, live := rows[ref]; live {
				r.FileIds = append(r.FileIds, ref)
				r.Durable = r.Durable && durable
				ok = true
			}
		}
		if ok {
			out[info.Root.String()] = r
		}
	}
	return out
}

func intentsOf(t *testing.T, st *store.Store, root cid.Cid) []store.Intent {
	t.Helper()
	intents, err := st.Intents(context.Background(), spaceId, root)
	require.NoError(t, err)
	return intents
}

func newStore(t *testing.T) *store.Store {
	t.Helper()
	dir := t.TempDir()
	db, err := anystore.Open(context.Background(), filepath.Join(dir, "meta.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	st, err := store.New(context.Background(), filepath.Join(dir, "files"), db)
	require.NoError(t, err)
	return st
}

// addFile lands one complete CAR referenced by ref.
func addFile(t *testing.T, st *store.Store, size int, ref string) store.Info {
	t.Helper()
	ctx := context.Background()
	plain := make([]byte, size)
	mrand.New(mrand.NewSource(int64(size))).Read(plain)
	key := make([]byte, 32)
	_, err := rand.Read(key)
	require.NoError(t, err)
	b, err := st.NewBuild(ctx, spaceId)
	require.NoError(t, err)
	ct, err := crypt.NewEncryptReader(key, bytes.NewReader(plain))
	require.NoError(t, err)
	node, err := fileservice.NewFileHandler(b.Blockstore()).AddFile(ctx, ct)
	require.NoError(t, err)
	info, err := b.Finalize(ctx, node.Cid(), ref)
	require.NoError(t, err)
	return info
}

// addPartial lands a sparse skeleton (no data sections) for a file
// built in a scratch store.
func addPartial(t *testing.T, st *store.Store, size int, ref string) store.Info {
	t.Helper()
	return addPartialInSpace(t, st, spaceId, size, ref)
}

func addPartialInSpace(t *testing.T, st *store.Store, spId string, size int, ref string) store.Info {
	t.Helper()
	ctx := context.Background()
	scratch := newStore(t)
	src := addFile(t, scratch, size, ref)
	h, err := scratch.Open(ctx, spaceId, src.Root)
	require.NoError(t, err)
	car, err := io.ReadAll(io.NewSectionReader(h, 0, src.Size))
	require.NoError(t, err)
	require.NoError(t, h.Close())

	hdr, err := carfile.ParseHeader(car[:4096])
	require.NoError(t, err)
	info, err := st.CreateSparse(ctx, spId, car[:4096], car[hdr.IndexOffset:], ref)
	require.NoError(t, err)
	require.Equal(t, store.StatePartial, info.State)
	return info
}

func setClocks(t *testing.T, grace, ttl time.Duration) {
	t.Helper()
	og, ot := UnreferencedGrace, StalePartialTTL
	UnreferencedGrace, StalePartialTTL = grace, ttl
	t.Cleanup(func() { UnreferencedGrace, StalePartialTTL = og, ot })
}

func stateOf(t *testing.T, st *store.Store, root cid.Cid) string {
	t.Helper()
	info, err := st.Info(context.Background(), spaceId, root)
	if err != nil {
		return "gone"
	}
	return info.State
}

func TestCacheSize(t *testing.T) {
	ctx := context.Background()
	st := newStore(t)
	a := addFile(t, st, 100_000, "fa")
	b := addFile(t, st, 200_000, "fb")
	svc := New(st, &fakeRows{st: st, m: map[string]rowFact{}}, nil)

	total, err := svc.CacheSize(ctx)
	require.NoError(t, err)
	assert.Equal(t, a.Size+b.Size, total)

	require.NoError(t, st.Offload(ctx, spaceId, a.Root))
	total, err = svc.CacheSize(ctx)
	require.NoError(t, err)
	assert.Equal(t, b.Size, total, "offloaded bytes leave the accounting")
}

func TestFreeUpLRUOrder(t *testing.T) {
	ctx := context.Background()
	st := newStore(t)
	old := addFile(t, st, 120_000, "fold")
	time.Sleep(1100 * time.Millisecond) // last-access granularity is seconds
	fresh := addFile(t, st, 120_000, "ffresh")
	rows := &fakeRows{st: st, m: map[string]rowFact{
		"fold":   {durable: true, exists: true},
		"ffresh": {durable: true, exists: true},
	}}
	svc := New(st, rows, nil)

	freed, err := svc.FreeUp(ctx, 1) // any positive budget evicts exactly the LRU head
	require.NoError(t, err)
	assert.Equal(t, old.Size, freed)
	assert.Equal(t, store.StateOffload, stateOf(t, st, old.Root), "oldest goes first")
	assert.Equal(t, store.StateComplete, stateOf(t, st, fresh.Root))
}

func TestFreeUpRetainsNotDurable(t *testing.T) {
	ctx := context.Background()
	st := newStore(t)
	info := addFile(t, st, 90_000, "f1")
	svc := New(st, &fakeRows{st: st, m: map[string]rowFact{"f1": {durable: false, exists: true}}}, nil)

	freed, err := svc.FreeUp(ctx, 1<<30)
	require.NoError(t, err)
	assert.Zero(t, freed, "the only copy of a not-backed-up file is never dropped")
	assert.Equal(t, store.StateComplete, stateOf(t, st, info.Root))
}

func TestFreeUpUnreferenced(t *testing.T) {
	ctx := context.Background()
	st := newStore(t)
	info := addFile(t, st, 80_000, "fgone")
	rows := &fakeRows{st: st, m: map[string]rowFact{}} // row deleted

	// Fresh unreferenced CARs survive (an Attach may be mid-flight).
	setClocks(t, time.Hour, StalePartialTTL)
	svc := New(st, rows, nil)
	freed, err := svc.FreeUp(ctx, 1<<30)
	require.NoError(t, err)
	assert.Zero(t, freed)

	// Past grace they are deleted outright (row and bytes).
	setClocks(t, -time.Second, StalePartialTTL)
	freed, err = svc.FreeUp(ctx, 1<<30)
	require.NoError(t, err)
	assert.Equal(t, info.Size, freed)
	assert.Equal(t, "gone", stateOf(t, st, info.Root))
}

// addOrphanCar lands a complete CAR with NO refs — the state a crash
// between Finalize and RegisterFile/AddRefs leaves behind.
func addOrphanCar(t *testing.T, st *store.Store, size int) store.Info {
	t.Helper()
	ctx := context.Background()
	info := addFile(t, st, size, "tmp-ref")
	_, err := st.RemoveRef(ctx, spaceId, info.Root, "tmp-ref")
	require.NoError(t, err)
	out, err := st.Info(ctx, spaceId, info.Root)
	require.NoError(t, err)
	require.Empty(t, out.Refs)
	return out
}

func TestSweepIntentHealsCrashOrphan(t *testing.T) {
	ctx := context.Background()
	st := newStore(t)
	info := addOrphanCar(t, st, 90_000)
	// The attach died between RegisterFile and AddRefs/Enqueue: intent
	// marker present, row exists but unreferenced and unqueued.
	require.NoError(t, st.SetKV(ctx, store.IntentKey(spaceId, info.Root, "a1"), "owner1"))
	rows := &fakeRows{
		st:      st,
		byRoot:  map[string]RootRows{info.Root.String(): {FileIds: []string{"fhealed"}}},
		intents: map[string][]string{"owner1/" + info.Root.String(): {"fhealed"}},
	}
	var enqueued []string
	setClocks(t, -time.Second, StalePartialTTL)
	svc := New(st, rows, func(_ context.Context, _ string, fileId string) error {
		enqueued = append(enqueued, fileId)
		return nil
	})
	require.NoError(t, svc.Sweep(ctx))

	healed, err := st.Info(ctx, spaceId, info.Root)
	require.NoError(t, err, "the CAR must survive — it is the only copy")
	assert.Equal(t, []string{"fhealed"}, healed.Refs, "row re-linked")
	assert.Equal(t, []string{"fhealed"}, enqueued, "backup re-queued")
	assert.Empty(t, intentsOf(t, st, info.Root), "marker cleared after heal")

	// Idempotent: a second sweep leaves the healed state alone.
	require.NoError(t, svc.Sweep(ctx))
	healed, err = st.Info(ctx, spaceId, info.Root)
	require.NoError(t, err)
	assert.Equal(t, []string{"fhealed"}, healed.Refs)
}

func TestSweepIntentWithoutRowDeletes(t *testing.T) {
	ctx := context.Background()
	st := newStore(t)
	info := addOrphanCar(t, st, 90_000)
	// The crash preceded the row write: marker with nothing to heal.
	require.NoError(t, st.SetKV(ctx, store.IntentKey(spaceId, info.Root, "a1"), "owner1"))
	setClocks(t, -time.Second, StalePartialTTL)
	svc := New(st, &fakeRows{st: st, m: map[string]rowFact{}}, nil)
	require.NoError(t, svc.Sweep(ctx))

	assert.Equal(t, "gone", stateOf(t, st, info.Root))
	assert.Empty(t, intentsOf(t, st, info.Root))
}

// An attach that marks the root while the sweep heals it keeps the CAR:
// the stale marker goes, the new one pins.
func TestSweepIntentKeepsRootMarkedMeanwhile(t *testing.T) {
	ctx := context.Background()
	st := newStore(t)
	info := addOrphanCar(t, st, 90_000)
	require.NoError(t, st.SetKV(ctx, store.IntentKey(spaceId, info.Root, "stale"), "gone"))
	fresh := store.IntentKey(spaceId, info.Root, "fresh")
	rows := &fakeRows{st: st, m: map[string]rowFact{}, onResolve: func() {
		require.NoError(t, st.SetKV(ctx, fresh, "owner2"))
	}}
	setClocks(t, -time.Second, StalePartialTTL)
	require.NoError(t, New(st, rows, nil).Sweep(ctx))

	assert.Equal(t, store.StateComplete, stateOf(t, st, info.Root), "the CAR an attach marked meanwhile stays")
	intents := intentsOf(t, st, info.Root)
	require.Len(t, intents, 1)
	assert.Equal(t, fresh, intents[0].Key)
}

// Two attaches of the same bytes each leave a marker: owner L crashed
// after its row write, owner B's registration failed. The sweep heals
// through L, so the CAR L's row needs survives.
func TestSweepIntentsHealEveryOwner(t *testing.T) {
	ctx := context.Background()
	st := newStore(t)
	info := addOrphanCar(t, st, 90_000)
	require.NoError(t, st.SetKV(ctx, store.IntentKey(spaceId, info.Root, "aL"), "ownerL"))
	require.NoError(t, st.SetKV(ctx, store.IntentKey(spaceId, info.Root, "aB"), "ownerB"))
	rows := &fakeRows{
		st:      st,
		byRoot:  map[string]RootRows{info.Root.String(): {FileIds: []string{"fL"}}},
		intents: map[string][]string{"ownerL/" + info.Root.String(): {"fL"}},
	}
	setClocks(t, -time.Second, StalePartialTTL)
	var enqueued []string
	svc := New(st, rows, func(_ context.Context, _ string, fileId string) error {
		enqueued = append(enqueued, fileId)
		return nil
	})
	require.NoError(t, svc.Sweep(ctx))

	healed, err := st.Info(ctx, spaceId, info.Root)
	require.NoError(t, err, "the CAR owner L's row needs must survive")
	assert.Equal(t, []string{"fL"}, healed.Refs)
	assert.Equal(t, []string{"fL"}, enqueued)
	assert.Empty(t, intentsOf(t, st, info.Root))
}

// One owner can hold several rows of the same bytes; the heal re-links
// all of them.
func TestSweepIntentRelinksEveryRowOfOwner(t *testing.T) {
	ctx := context.Background()
	st := newStore(t)
	info := addOrphanCar(t, st, 90_000)
	require.NoError(t, st.SetKV(ctx, store.IntentKey(spaceId, info.Root, "a1"), "owner1"))
	require.NoError(t, st.SetKV(ctx, store.IntentKey(spaceId, info.Root, "a2"), "owner1"))
	rows := &fakeRows{
		st:      st,
		byRoot:  map[string]RootRows{info.Root.String(): {FileIds: []string{"f1", "f2"}}},
		intents: map[string][]string{"owner1/" + info.Root.String(): {"f1", "f2"}},
	}
	setClocks(t, -time.Second, StalePartialTTL)
	require.NoError(t, New(st, rows, nil).Sweep(ctx))

	healed, err := st.Info(ctx, spaceId, info.Root)
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"f1", "f2"}, healed.Refs)
	assert.Empty(t, intentsOf(t, st, info.Root))
}

// A marker at the bare root key pins and heals like a per-attach one.
func TestSweepIntentHealsBareRootMarker(t *testing.T) {
	ctx := context.Background()
	st := newStore(t)
	info := addOrphanCar(t, st, 90_000)
	bare := "intent/" + spaceId + "/" + info.Root.String()
	require.NoError(t, st.SetKV(ctx, bare, "owner1"))
	rows := &fakeRows{
		st:      st,
		byRoot:  map[string]RootRows{info.Root.String(): {FileIds: []string{"f1"}}},
		intents: map[string][]string{"owner1/" + info.Root.String(): {"f1"}},
	}
	setClocks(t, -time.Second, StalePartialTTL)
	require.NoError(t, New(st, rows, nil).Sweep(ctx))

	healed, err := st.Info(ctx, spaceId, info.Root)
	require.NoError(t, err)
	assert.Equal(t, []string{"f1"}, healed.Refs)
	_, marked, err := st.GetKV(ctx, bare)
	require.NoError(t, err)
	assert.False(t, marked)
}

func TestFreeUpRetainsIntentMarked(t *testing.T) {
	ctx := context.Background()
	st := newStore(t)
	info := addOrphanCar(t, st, 90_000)
	require.NoError(t, st.SetKV(ctx, store.IntentKey(spaceId, info.Root, "a1"), "owner1"))
	setClocks(t, -time.Second, StalePartialTTL) // even past grace
	svc := New(st, &fakeRows{st: st, m: map[string]rowFact{}}, nil)

	freed, err := svc.FreeUp(ctx, 1<<30)
	require.NoError(t, err)
	assert.Zero(t, freed, "an intent-marked root is pinned; Sweep owns healing it")
	assert.Equal(t, store.StateComplete, stateOf(t, st, info.Root))
}

func TestSweepStalePartialRequiresAllRefsDurable(t *testing.T) {
	ctx := context.Background()
	st := newStore(t)
	part := addPartial(t, st, 130_000, "fsigned")
	require.NoError(t, st.AddRefs(ctx, spaceId, part.Root, "funsigned"))
	rows := &fakeRows{st: st, m: map[string]rowFact{
		"fsigned":   {durable: true, exists: true},
		"funsigned": {durable: false, exists: true}, // e.g. a BIND row not yet driven
	}}
	setClocks(t, UnreferencedGrace, -time.Second) // partial is "stale"
	svc := New(st, rows, nil)
	require.NoError(t, svc.Sweep(ctx))
	assert.Equal(t, store.StatePartial, stateOf(t, st, part.Root),
		"one unsigned live ref must pin the bytes")
}

func TestSweep(t *testing.T) {
	ctx := context.Background()
	st := newStore(t)

	// shared: one dead ref to prune, one live durable ref keeps it.
	shared := addFile(t, st, 60_000, "fdead")
	require.NoError(t, st.AddRefs(ctx, spaceId, shared.Root, "flive"))
	// orphan: row gone, past grace → delete.
	orphan := addFile(t, st, 70_000, "forphan")
	// stalePart: durable partial past TTL → offload.
	stalePart := addPartial(t, st, 130_000, "fstale")
	// pinnedPart: NOT durable partial — retained whatever its age.
	pinnedPart := addPartial(t, st, 140_000, "fpinned")

	rows := &fakeRows{st: st, m: map[string]rowFact{
		"flive":   {durable: true, exists: true},
		"fstale":  {durable: true, exists: true},
		"fpinned": {durable: false, exists: true},
	}}
	setClocks(t, -time.Second, -time.Second) // everything is "old"
	svc := New(st, rows, nil)
	require.NoError(t, svc.Sweep(ctx))

	sharedInfo, err := st.Info(ctx, spaceId, shared.Root)
	require.NoError(t, err)
	assert.Equal(t, []string{"flive"}, sharedInfo.Refs, "dead ref pruned, live ref kept")
	assert.Equal(t, store.StateComplete, sharedInfo.State)

	assert.Equal(t, "gone", stateOf(t, st, orphan.Root), "unreferenced past grace deleted")
	assert.Equal(t, store.StateOffload, stateOf(t, st, stalePart.Root), "stale durable partial swept")
	assert.Equal(t, store.StatePartial, stateOf(t, st, pinnedPart.Root), "not-durable bytes retained")

	// Idempotent second pass.
	require.NoError(t, svc.Sweep(ctx))
	assert.Equal(t, store.StatePartial, stateOf(t, st, pinnedPart.Root))
}

func TestFreeUpAndSweep_SingleReadSlotAndConcurrentSweeps(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := anystore.Open(ctx, filepath.Join(dir, "meta.db"), &anystore.Config{ReadConcurrency: 1})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	st, err := store.New(ctx, filepath.Join(dir, "files"), db)
	require.NoError(t, err)

	info := addOrphanCar(t, st, 80_000)
	require.NoError(t, st.SetKV(ctx, store.IntentKey(spaceId, info.Root, "a1"), "owner1"))
	setClocks(t, -time.Second, StalePartialTTL)

	rows := &fakeRows{
		st:      st,
		byRoot:  map[string]RootRows{info.Root.String(): {FileIds: []string{"f1"}}},
		intents: map[string][]string{"owner1/" + info.Root.String(): {"f1"}},
	}
	svc := New(st, rows, nil)

	done := make(chan struct{})
	go func() {
		defer close(done)
		freed, ferr := svc.FreeUp(ctx, 1<<20)
		assert.NoError(t, ferr)
		assert.Zero(t, freed)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "FreeUp deadlocked with ReadConcurrency: 1")
	}

	errCh := make(chan error, 2)
	for range 2 {
		go func() { errCh <- svc.Sweep(ctx) }()
	}
	require.NoError(t, <-errCh)
	require.NoError(t, <-errCh)

	healed, err := st.Info(ctx, spaceId, info.Root)
	require.NoError(t, err, "concurrent sweeps must not delete a healed file")
	assert.Equal(t, []string{"f1"}, healed.Refs)
}

func TestSweep_HealEnqueueCallbackCanReenterFreeUp(t *testing.T) {
	ctx := context.Background()
	st := newStore(t)
	info := addOrphanCar(t, st, 80_000)
	require.NoError(t, st.SetKV(ctx, store.IntentKey(spaceId, info.Root, "a1"), "owner1"))
	setClocks(t, -time.Second, StalePartialTTL)

	rows := &fakeRows{
		st:      st,
		byRoot:  map[string]RootRows{info.Root.String(): {FileIds: []string{"f1"}}},
		intents: map[string][]string{"owner1/" + info.Root.String(): {"f1"}},
	}
	var svc *Service
	svc = New(st, rows, func(eCtx context.Context, _, _ string) error {
		_, err := svc.FreeUp(eCtx, 1024)
		return err
	})
	done := make(chan error, 1)
	go func() { done <- svc.Sweep(ctx) }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "Sweep deadlocked when heal enqueue callback called FreeUp")
	}
}

func TestSweep_SpaceFilesCallbackCanReenterFreeUp(t *testing.T) {
	ctx := context.Background()
	st := newStore(t)
	_ = addFile(t, st, 32_000, "f1")

	var svc *Service
	var reentered bool
	rows := &fakeRows{
		st: st,
		m:  map[string]rowFact{"f1": {durable: true, exists: true}},
	}
	rows.onSpaceFiles = func() {
		if !reentered {
			reentered = true
			_, err := svc.FreeUp(ctx, 16_000)
			assert.NoError(t, err)
		}
	}
	svc = New(st, rows, nil)

	done := make(chan error, 1)
	go func() { done <- svc.Sweep(ctx) }()
	select {
	case err := <-done:
		require.NoError(t, err)
		assert.True(t, reentered)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "Sweep deadlocked when SpaceFiles triggered re-entrant FreeUp")
	}
}

type multiSpaceRows struct {
	mu      sync.Mutex
	calls   map[string]int
	errBySp map[string]error
	files   map[string]map[string]bool
	roots   map[string]map[string]RootRows // returned as is when set
	onCall  func(spId string)
	st      *store.Store
}

func (r *multiSpaceRows) SpaceFiles(_ context.Context, spId string) (map[string]RootRows, error) {
	r.mu.Lock()
	r.calls[spId]++
	err := r.errBySp[spId]
	files := r.files[spId]
	roots := r.roots[spId]
	onCall := r.onCall
	r.mu.Unlock()
	if onCall != nil {
		onCall(spId)
	}
	if err != nil {
		return nil, err
	}
	if roots != nil {
		return roots, nil
	}
	return rootsOf(r.st, spId, files), nil
}

func (r *multiSpaceRows) ResolveIntent(context.Context, string, string, cid.Cid) ([]string, error) {
	return nil, nil
}

func addFileInSpace(t *testing.T, st *store.Store, spId string, size int, seed int64, ref string) store.Info {
	t.Helper()
	ctx := context.Background()
	plain := make([]byte, size)
	mrand.New(mrand.NewSource(seed)).Read(plain)
	key := make([]byte, 32)
	_, err := rand.Read(key)
	require.NoError(t, err)
	b, err := st.NewBuild(ctx, spId)
	require.NoError(t, err)
	ct, err := crypt.NewEncryptReader(key, bytes.NewReader(plain))
	require.NoError(t, err)
	node, err := fileservice.NewFileHandler(b.Blockstore()).AddFile(ctx, ct)
	require.NoError(t, err)
	info, err := b.Finalize(ctx, node.Cid(), ref)
	require.NoError(t, err)
	return info
}

func TestSweepAndFreeUp_FailingSpaceMemoizedAndBlockedError(t *testing.T) {
	ctx := context.Background()
	st := newStore(t)
	setClocks(t, -time.Second, -time.Second)

	const (
		badSpace  = "space.failing"
		goodSpace = "space.healthy"
	)
	badCars := make([]store.Info, 0, 20)
	for i := range 20 {
		ref := fmt.Sprintf("bad-file-%d", i)
		badCars = append(badCars, addFileInSpace(t, st, badSpace, 4096+i*17, int64(100+i), ref))
	}
	goodA := addFileInSpace(t, st, goodSpace, 16_384, 5001, "good-a")
	goodB := addFileInSpace(t, st, goodSpace, 20_480, 5002, "good-b")

	rows := &multiSpaceRows{
		st:      st,
		calls:   make(map[string]int),
		errBySp: map[string]error{badSpace: errors.New("indeterminate space state")},
		files: map[string]map[string]bool{
			goodSpace: {"good-a": true, "good-b": true},
		},
	}
	svc := New(st, rows, nil)

	require.NoError(t, svc.Sweep(ctx))
	assert.Equal(t, 1, rows.calls[badSpace], "Sweep must call SpaceFiles once per failing space per pass")
	for i, car := range badCars {
		cur, err := st.Info(ctx, badSpace, car.Root)
		require.NoError(t, err, "failing space CAR %d must be retained", i)
		assert.Equal(t, store.StateComplete, cur.State)
		assert.Equal(t, []string{fmt.Sprintf("bad-file-%d", i)}, cur.Refs, "failing space refs must not be pruned")
	}

	clear(rows.calls)
	freed, err := svc.FreeUp(ctx, 1<<30)
	var blocked *BlockedSpacesError
	require.ErrorAs(t, err, &blocked)
	assert.Equal(t, []string{badSpace}, blocked.SpaceIds)
	assert.Equal(t, goodA.Size+goodB.Size, freed, "healthy space bytes must still be reclaimed and reported")
	assert.Equal(t, 1, rows.calls[badSpace], "FreeUp must call SpaceFiles once per failing space per pass")

	for i, car := range badCars {
		cur, gerr := st.Info(ctx, badSpace, car.Root)
		require.NoError(t, gerr, "failing space CAR %d must survive FreeUp", i)
		assert.Equal(t, store.StateComplete, cur.State)
	}
	for _, car := range []store.Info{goodA, goodB} {
		cur, gerr := st.Info(ctx, goodSpace, car.Root)
		require.NoError(t, gerr)
		assert.Equal(t, store.StateOffload, cur.State)
	}
}

func TestSweep_CanceledContextDuringSpaceFilesFailsClosed(t *testing.T) {
	st := newStore(t)
	setClocks(t, -time.Second, -time.Second)

	const (
		firstSpace  = "space.first"
		secondSpace = "space.second"
	)
	firstCar := addFileInSpace(t, st, firstSpace, 8192, 7001, "dead-ref")
	secondCar := addFileInSpace(t, st, secondSpace, 8192, 7002, "live-ref")

	// Direct rowsCache.space check: when ctx cancels concurrently with SpaceFiles
	// returning (files, nil), rowsCache must return (nil, ctx.Err()) and never (nil, nil).
	cancelCtx, cancelDirect := context.WithCancel(context.Background())
	directRows := &fakeRows{
		st: st,
		m:  map[string]rowFact{"live-ref": {durable: false, exists: true}},
		onSpaceFiles: func() {
			cancelDirect()
		},
	}
	files, cerr := newRowsCache(directRows).space(cancelCtx, secondSpace)
	assert.Nil(t, files)
	require.ErrorIs(t, cerr, context.Canceled, "rowsCache.space must fail closed when ctx cancels during SpaceFiles")

	// Multi-space Sweep check: space 1 queues a dead-ref prune action, then space 2
	// cancels ctx inside SpaceFiles returning (files, nil); Sweep must abort with
	// ctx.Err() without treating space 2 as empty or deleting/pruning space 2's CAR.
	ctx, cancel := context.WithCancel(context.Background())
	rows := &multiSpaceRows{
		st:    st,
		calls: make(map[string]int),
		files: map[string]map[string]bool{
			firstSpace:  {},
			secondSpace: {"live-ref": false},
		},
		onCall: func(spId string) {
			if spId == secondSpace {
				cancel()
			}
		},
	}
	svc := New(st, rows, nil)
	err := svc.Sweep(ctx)
	require.ErrorIs(t, err, context.Canceled, "Sweep must return ctx.Err() when cancelled during SpaceFiles")

	cur2, gerr := st.Info(context.Background(), secondCar.SpaceId, secondCar.Root)
	require.NoError(t, gerr, "second space CAR must be retained on ctx cancel")
	assert.Equal(t, store.StateComplete, cur2.State)
	assert.Equal(t, []string{"live-ref"}, cur2.Refs, "refs must not be pruned on ctx cancel")
	_, gerr = st.Info(context.Background(), firstCar.SpaceId, firstCar.Root)
	require.NoError(t, gerr)
}

// A contact's avatar lives in the contact's own space, which has no rows here.
func TestFreeUp_ForeignSpaceAvatars(t *testing.T) {
	ctx := context.Background()
	st := newStore(t)
	setClocks(t, -time.Second, -time.Second)

	const (
		foreign = "space.foreign"
		filed   = "space.foreignfile"
		mixed   = "space.foreignmixed"
		failing = "space.failing"
		own     = "space.own"
		// Spelled out: caches on disk already hold refs with this prefix.
		contact = "identity/contact"
		former  = "identity/former"
	)
	avatar := addFileInSpace(t, st, foreign, 4096, 1, contact)
	unheld := addFileInSpace(t, st, foreign, 5000, 2, former)
	_, err := st.RemoveRef(ctx, foreign, unheld.Root, former)
	require.NoError(t, err)
	file := addFileInSpace(t, st, filed, 6000, 3, "file-1")
	both := addFileInSpace(t, st, mixed, 6500, 6, contact)
	require.NoError(t, st.AddRefs(ctx, mixed, both.Root, "file-2"))
	unread := addFileInSpace(t, st, failing, 7000, 4, contact)
	// A profile may name a space of this account: its row decides.
	pending := addFileInSpace(t, st, own, 8000, 5, contact)

	rows := &multiSpaceRows{
		st:    st,
		calls: make(map[string]int),
		errBySp: map[string]error{
			foreign: fmt.Errorf("wrapped: %w", ErrForeignSpace),
			filed:   ErrForeignSpace,
			mixed:   ErrForeignSpace,
			failing: errors.New("read failed"),
		},
		roots: map[string]map[string]RootRows{
			own: {pending.Root.String(): {FileIds: []string{"file-3"}}},
		},
	}
	svc := New(st, rows, nil)

	freed, err := svc.FreeUp(ctx, 1<<30)
	var blocked *BlockedSpacesError
	require.ErrorAs(t, err, &blocked)
	assert.Equal(t, []string{failing, filed, mixed}, blocked.SpaceIds, "a space with avatars only is not blocked")
	assert.Equal(t, avatar.Size+unheld.Size, freed)

	cur, err := st.Info(ctx, foreign, avatar.Root)
	require.NoError(t, err)
	assert.Equal(t, store.StateOffload, cur.State)
	assert.Equal(t, []string{contact}, cur.Refs, "the ref outlives the bytes")
	_, err = st.Info(ctx, foreign, unheld.Root)
	assert.ErrorIs(t, err, store.ErrNotFound)
	for _, kept := range []store.Info{file, both, unread, pending} {
		cur, err = st.Info(ctx, kept.SpaceId, kept.Root)
		require.NoError(t, err)
		assert.Equal(t, store.StateComplete, cur.State, kept.SpaceId)
	}
}

// Sweep keeps a held avatar, drops a stale partial one and deletes an unheld one.
func TestSweep_ForeignSpaceAvatars(t *testing.T) {
	ctx := context.Background()
	st := newStore(t)
	setClocks(t, -time.Second, -time.Second)
	const foreign = "space.foreign"
	avatar := addFileInSpace(t, st, foreign, 4096, 1, "identity/contact")
	partial := addPartialInSpace(t, st, foreign, 3_000_000, "identity/slow")
	unheld := addFileInSpace(t, st, foreign, 5000, 2, "identity/former")
	_, err := st.RemoveRef(ctx, foreign, unheld.Root, "identity/former")
	require.NoError(t, err)
	rows := &multiSpaceRows{
		st:      st,
		calls:   make(map[string]int),
		errBySp: map[string]error{foreign: ErrForeignSpace},
	}
	require.NoError(t, New(st, rows, nil).Sweep(ctx))

	cur, err := st.Info(ctx, foreign, avatar.Root)
	require.NoError(t, err)
	assert.Equal(t, store.StateComplete, cur.State)
	assert.Equal(t, avatar.Refs, cur.Refs)
	cur, err = st.Info(ctx, foreign, partial.Root)
	require.NoError(t, err)
	assert.Equal(t, store.StateOffload, cur.State)
	assert.Equal(t, partial.Refs, cur.Refs)
	_, err = st.Info(ctx, foreign, unheld.Root)
	assert.ErrorIs(t, err, store.ErrNotFound)
}
