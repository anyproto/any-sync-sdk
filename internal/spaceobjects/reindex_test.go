package spaceobjects

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"
	"github.com/anyproto/any-sync/commonspace/object/tree/treestorage"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/handler"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/fanout"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/properties"
	"github.com/anyproto/any-sync-sdk/internal/readstate"
	"github.com/anyproto/any-sync-sdk/internal/schema"
	"github.com/anyproto/any-sync-sdk/internal/types"
	anytype "github.com/anyproto/any-sync-sdk/internal/types/any"
	collectiontype "github.com/anyproto/any-sync-sdk/internal/types/collection"
	typetype "github.com/anyproto/any-sync-sdk/internal/types/type"
)

const reindexNotes = "notes"

// reindexStore builds a Store around a real DB with the two dataset
// shapes the capture path has to tell apart: the shared per-space
// `objects` collection (one row per object, per-PROPERTY scopes resolved
// through the type registry) and a per-object dataset with a declared
// local field.
func reindexStore(t *testing.T) (context.Context, *Store, *crdt.Controller) {
	t.Helper()
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "reindex.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	s := &Store{
		db:         db,
		spaceId:    "spaceA",
		changeSubs: fanout.New[ObjectChange](),
		rowEvents:  fanout.New[RowEvent](),
		reg: types.NewLiveRegistry(db, map[string]map[string]types.PropInfo{
			"typeA": {
				"pSynced": {Id: "pSynced", Name: "Title", Kind: schema.KindString, Scope: schema.ScopeSynced},
				"pLocal":  {Id: "pLocal", Name: "Device state", Kind: schema.KindNumber, Scope: schema.ScopeLocal},
			},
		}),
	}
	s.applySeqs = crdt.NewApplySeqAllocator(func(c context.Context) (uint64, error) {
		coll, err := s.applySeqMeta(c)
		if err != nil {
			return 0, err
		}
		return crdt.MaxObjectApplySeq(c, coll, s.spaceId)
	})
	s.cache = stubCache(func(_ context.Context, id string) (*object.Object, error) {
		return nil, fmt.Errorf("unexpected load %s", id)
	})
	t.Cleanup(func() {
		s.stopSweep()
		_ = s.cache.Close(context.Background())
	})

	shared, err := s.SharedObjects(ctx)
	require.NoError(t, err)
	ctrl, err := crdt.NewControllerWithShared(ctx, "obj1", db,
		crdt.SharedCollections{properties.Dataset: shared},
		crdt.HandlerReg{
			Name: properties.Dataset, Handler: crdt.DefaultHandler{},
			Schema: schema.Dataset{Dynamic: true}, DynamicScopeByKey: true,
		},
		crdt.HandlerReg{
			Name: reindexNotes, Handler: crdt.DefaultHandler{},
			Schema: schema.Dataset{Fields: []schema.Field{
				{Id: "text", Schema: schema.Leaf(schema.KindString), Scope: schema.ScopeSynced},
				{Id: "unread", Schema: schema.Leaf(schema.KindBoolean), Scope: schema.ScopeLocal},
			}},
		},
	)
	require.NoError(t, err)
	ctrl.SetSpaceId("spaceA")
	return ctx, s, ctrl
}

func upsert(t *testing.T, ctx context.Context, coll anystore.Collection, id string, set func(a *anyenc.Arena, v *anyenc.Value)) {
	t.Helper()
	_, err := coll.UpsertId(ctx, id, query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		set(a, v)
		return v, true, nil
	}))
	require.NoError(t, err)
}

func TestReindex_CaptureLocalLeaves(t *testing.T) {
	ctx, s, ctrl := reindexStore(t)

	shared, err := s.SharedObjects(ctx)
	require.NoError(t, err)
	upsert(t, ctx, shared, "obj1", func(a *anyenc.Arena, v *anyenc.Value) {
		typed := a.NewObject()
		typed.Set("pSynced", a.NewString("from the DAG"))
		typed.Set("pLocal", a.NewNumberInt(7))
		v.Set("typeA", typed)
	})
	// A second object's row must not be captured — the shared collection
	// holds every object in the space.
	upsert(t, ctx, shared, "obj2", func(a *anyenc.Arena, v *anyenc.Value) {
		typed := a.NewObject()
		typed.Set("pLocal", a.NewNumberInt(99))
		v.Set("typeA", typed)
	})

	notes, err := s.db.Collection(ctx, "obj1_"+reindexNotes)
	require.NoError(t, err)
	upsert(t, ctx, notes, "rec1", func(a *anyenc.Arena, v *anyenc.Value) {
		v.Set("text", a.NewString("hello"))
		v.Set("unread", a.NewTrue())
	})
	upsert(t, ctx, notes, "rec2", func(a *anyenc.Arena, v *anyenc.Value) {
		v.Set("text", a.NewString("read already"))
	})

	leaves, err := s.captureLocalLeaves(ctx, "obj1", ctrl)
	require.NoError(t, err)
	require.Len(t, leaves, 2, "one per-property local value, one record flag")

	i := slices.IndexFunc(leaves, func(l localLeaf) bool { return l.Dataset == properties.Dataset })
	require.GreaterOrEqual(t, i, 0, "the objects row's local property must be captured")
	assert.Equal(t, "obj1", leaves[i].RecordId)
	assert.Equal(t, []string{"typeA", "pLocal"}, leaves[i].Path)
	got, err := anyenc.Parse(leaves[i].Value)
	require.NoError(t, err)
	assert.Equal(t, 7, got.GetInt())

	j := slices.IndexFunc(leaves, func(l localLeaf) bool { return l.Dataset == reindexNotes })
	require.GreaterOrEqual(t, j, 0)
	assert.Equal(t, "rec1", leaves[j].RecordId, "only the record carrying the flag")
	assert.Equal(t, []string{"unread"}, leaves[j].Path)
}

// The captured leaves must outlive the wipe on disk: a replay cut short
// (a crash, or the sweep cancelled at shutdown) has nothing else to
// restore them from, and the next load must both see the rebuild as
// in flight and get the same leaves back — without re-capturing from
// rows that are gone.
func TestReindex_PrepareKeepsLeavesOnDisk(t *testing.T) {
	ctx, s, ctrl := reindexStore(t)

	notes, err := s.db.Collection(ctx, "obj1_"+reindexNotes)
	require.NoError(t, err)
	upsert(t, ctx, notes, "rec1", func(a *anyenc.Arena, v *anyenc.Value) {
		v.Set("text", a.NewString("hello"))
		v.Set("unread", a.NewTrue())
	})

	leaves, err := s.reindexPrepare(ctx, "obj1", ctrl, []string{reindexNotes})
	require.NoError(t, err)
	require.Len(t, leaves, 1)
	_, err = s.db.OpenCollection(ctx, "obj1_"+reindexNotes)
	require.ErrorIs(t, err, anystore.ErrCollectionNotFound, "the wipe ran")

	// A fresh controller — the next load after an interruption — reads
	// the mark and the leaves off the _meta row.
	shared, err := s.SharedObjects(ctx)
	require.NoError(t, err)
	again, err := crdt.NewControllerWithShared(ctx, "obj1", s.db,
		crdt.SharedCollections{properties.Dataset: shared},
		crdt.HandlerReg{Name: reindexNotes, Handler: crdt.DefaultHandler{}, Schema: schema.Dataset{Fields: []schema.Field{
			{Id: "unread", Schema: schema.Leaf(schema.KindBoolean), Scope: schema.ScopeLocal},
		}}})
	require.NoError(t, err)
	again.SetSpaceId("spaceA")
	require.True(t, again.ReindexPending())
	require.Equal(t, leaves, again.ReindexLocalLeaves())

	// Preparing again (the stale verdict still armed, rows gone) keeps
	// the persisted leaves instead of capturing an empty set.
	leaves2, err := s.reindexPrepare(ctx, "obj1", again, []string{reindexNotes})
	require.NoError(t, err)
	assert.Equal(t, leaves, leaves2)

	// The sweep's work list includes the in-flight object even once its
	// versions read current.
	metaColl, err := s.metaCollection(ctx)
	require.NoError(t, err)
	require.NoError(t, again.PersistMeta(ctx, metaColl))
	ids, err := crdt.StaleObjects(ctx, metaColl, "spaceA", again.HandlerVersions())
	require.NoError(t, err)
	assert.Equal(t, []string{"obj1"}, ids)

	// Finishing clears both.
	require.NoError(t, again.PersistVersions(ctx))
	ids, err = crdt.StaleObjects(ctx, metaColl, "spaceA", again.HandlerVersions())
	require.NoError(t, err)
	assert.Empty(t, ids)
	done, err := crdt.NewControllerWithShared(ctx, "obj1", s.db,
		crdt.SharedCollections{properties.Dataset: shared},
		crdt.HandlerReg{Name: reindexNotes, Handler: crdt.DefaultHandler{}, Schema: schema.Dataset{Dynamic: true}})
	require.NoError(t, err)
	assert.False(t, done.ReindexPending())
	assert.Nil(t, done.ReindexLocalLeaves())
}

func TestReindex_WipeClearsOnlyThisObject(t *testing.T) {
	ctx, s, ctrl := reindexStore(t)

	shared, err := s.SharedObjects(ctx)
	require.NoError(t, err)
	upsert(t, ctx, shared, "obj1", func(a *anyenc.Arena, v *anyenc.Value) { v.Set("name", a.NewString("rebuilt")) })
	upsert(t, ctx, shared, "obj2", func(a *anyenc.Arena, v *anyenc.Value) { v.Set("name", a.NewString("untouched")) })
	notes, err := s.db.Collection(ctx, "obj1_"+reindexNotes)
	require.NoError(t, err)
	upsert(t, ctx, notes, "rec1", func(a *anyenc.Arena, v *anyenc.Value) { v.Set("text", a.NewString("hello")) })

	err = s.wipeForReindex(ctx, "obj1", ctrl)
	require.NoError(t, err)

	_, err = shared.FindId(ctx, "obj1")
	assert.ErrorIs(t, err, anystore.ErrDocNotFound, "the rebuilt object's row is gone")
	_, err = shared.FindId(ctx, "obj2")
	assert.NoError(t, err, "other objects in the space are untouched")

	names, err := s.db.GetCollectionNames(ctx)
	require.NoError(t, err)
	assert.NotContains(t, names, "obj1_"+reindexNotes, "per-object collections are dropped whole")

	// Deletion semantics must NOT apply: a `del` stamp is sticky and would
	// evict the object from every consumer index permanently.
	metaColl, err := s.metaCollection(ctx)
	require.NoError(t, err)
	if doc, ferr := metaColl.FindId(ctx, "obj1"); ferr == nil {
		_, deleted := crdt.MetaOwnership(doc.Value())
		assert.False(t, deleted, "a rebuild must not stamp the object deleted")
	}
}

func TestReindex_WipeIsIdempotent(t *testing.T) {
	ctx, s, ctrl := reindexStore(t)
	for range 2 {
		err := s.wipeForReindex(ctx, "obj1", ctrl)
		require.NoError(t, err)
	}
}

// TestReindex_SweepLoadsStaleObjectsOnly: the sweep picks its work list
// from the _meta rows and drives each stale object through the normal
// load path (loading IS the rebuild). Objects already on the current
// version, purged objects and other spaces' rows stay untouched.
func TestReindex_SweepLoadsStaleObjectsOnly(t *testing.T) {
	ctx, s, _ := reindexStore(t)

	metaColl, err := s.metaCollection(ctx)
	require.NoError(t, err)
	require.NoError(t, crdt.WriteMetaRow(ctx, metaColl, crdt.MetaWrite{ObjectId: "stale-1", SpaceId: "spaceA", MaxAddSeq: 1, MaxApplySeq: 1, HandlerVersions: map[string]int{reindexNotes: 1}}))
	require.NoError(t, crdt.WriteMetaRow(ctx, metaColl, crdt.MetaWrite{ObjectId: "stale-2", SpaceId: "spaceA", MaxAddSeq: 1, MaxApplySeq: 1, HandlerVersions: map[string]int{reindexNotes: 1}}))
	require.NoError(t, crdt.WriteMetaRow(ctx, metaColl, crdt.MetaWrite{ObjectId: "current", SpaceId: "spaceA", MaxAddSeq: 1, MaxApplySeq: 1, HandlerVersions: map[string]int{reindexNotes: 2}}))
	require.NoError(t, crdt.WriteMetaRow(ctx, metaColl, crdt.MetaWrite{ObjectId: "elsewhere", SpaceId: "spaceB", MaxAddSeq: 1, MaxApplySeq: 1, HandlerVersions: map[string]int{reindexNotes: 1}}))

	// The store's registered version for the dataset; the sweep
	// compares the stored version against this system reg.
	s.systemRegs = []crdt.HandlerReg{{
		Name: reindexNotes, Version: 2, Handler: crdt.DefaultHandler{},
		Schema: schema.Dataset{Dynamic: true},
	}}

	var mu sync.Mutex
	var loaded []string
	s.cache.Close(context.Background())
	s.cache = stubCache(func(_ context.Context, id string) (*object.Object, error) {
		mu.Lock()
		loaded = append(loaded, id)
		mu.Unlock()
		return nil, fmt.Errorf("load stub %s", id)
	})
	t.Cleanup(func() {
		s.stopSweep()
		_ = s.cache.Close(context.Background())
	})

	defer swapSweepPacing(time.Millisecond)()
	s.StartReindexSweep()

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(loaded) >= 2
	}, 5*time.Second, 10*time.Millisecond, "the sweep must load both stale objects")

	mu.Lock()
	got := slices.Clone(loaded)
	mu.Unlock()
	slices.Sort(got)
	assert.Equal(t, []string{"stale-1", "stale-2"}, got,
		"only this space's live objects whose handler version moved")
}

// swapSweepPacing shortens the sweep's timers for the duration of a test
// and returns the restore func.
func swapSweepPacing(start time.Duration) func() {
	oldStart := reindexSweepStartDelay
	reindexSweepStartDelay = start
	return func() { reindexSweepStartDelay = oldStart }
}

// A wipe that cannot even enumerate the object's collections must fail
// the rebuild, not press on: the replay would land on top of rows the
// old handler wrote, and stamping the current versions over that would
// disarm the trigger for good.
func TestReindex_WipeFailureAbortsRebuild(t *testing.T) {
	ctx, s, ctrl := reindexStore(t)
	require.NoError(t, s.db.Close())

	err := s.wipeForReindex(ctx, "obj1", ctrl)
	require.Error(t, err, "a failed wipe must surface")

	_, err = s.reindexPrepare(ctx, "obj1", ctrl, []string{reindexNotes})
	require.Error(t, err, "prepare propagates it, so loadObject never stamps versions")
}

// Close must not return while a rebuild is still writing: an offload
// drops the space's collections immediately after, and a sweep's load
// that outlived Close would re-create them behind it.
func TestReindex_CloseWaitsForSweep(t *testing.T) {
	ctx, s, _ := reindexStore(t)

	metaColl, err := s.metaCollection(ctx)
	require.NoError(t, err)
	require.NoError(t, crdt.WriteMetaRow(ctx, metaColl, crdt.MetaWrite{ObjectId: "stale-1", SpaceId: "spaceA", MaxAddSeq: 1, MaxApplySeq: 1, HandlerVersions: map[string]int{reindexNotes: 1}}))
	s.systemRegs = []crdt.HandlerReg{{
		Name: reindexNotes, Version: 2, Handler: crdt.DefaultHandler{},
		Schema: schema.Dataset{Dynamic: true},
	}}

	inLoad := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	s.cache.Close(context.Background())
	s.cache = stubCache(func(_ context.Context, id string) (*object.Object, error) {
		once.Do(func() { close(inLoad) })
		<-release
		return nil, fmt.Errorf("load stub %s", id)
	})
	releaseLoad := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseLoad)

	defer swapSweepPacing(time.Millisecond)()
	s.StartReindexSweep()

	select {
	case <-inLoad:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "sweep never reached a load")
	}

	stopped := make(chan struct{})
	go func() {
		// As Close does: the sweep stops, then the cache drains its loads.
		s.stopSweep()
		s.closeCache()
		close(stopped)
	}()
	select {
	case <-stopped:
		require.FailNow(t, "Close returned while a rebuild was still in flight")
	case <-time.After(50 * time.Millisecond):
	}

	releaseLoad()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "Close did not return after the rebuild finished")
	}

	// Documented "safe to call multiple times" — and two shutdown paths
	// (offload, SDK teardown) can reach the same store.
	s.stopSweep()
}

// A store whose sweep never started still closes cleanly.
func TestReindex_StopSweepWithoutStart(t *testing.T) {
	_, s, _ := reindexStore(t)
	s.stopSweep()
	s.stopSweep()
}

// A properties.LocalVersion bump marks the objects dataset stale on
// every object built under the previous version; the rebuild's wipe
// and replay land the current row shape (the modifiedBy stamp) and
// re-stamp the handler version.
func TestReindex_PropertiesVersionBumpRebuildsRow(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "reindex.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	s := &Store{db: db, spaceId: "spaceA"}
	shared, err := s.SharedObjects(ctx)
	require.NoError(t, err)
	open := func(version int) *crdt.Controller {
		ctrl, err := crdt.NewControllerWithShared(ctx, "obj1", db,
			crdt.SharedCollections{properties.Dataset: shared},
			crdt.HandlerReg{
				Name: properties.Dataset, Handler: properties.New(nil),
				Schema: schema.Dataset{Dynamic: true}, DynamicScopeByKey: true, Version: version,
			},
		)
		require.NoError(t, err)
		ctrl.SetSpaceId("spaceA")
		return ctrl
	}
	a := &anyenc.Arena{}
	create := crdt.Change{
		SpaceId: "spaceA", ObjectId: "obj1", Dataset: properties.Dataset, ChangeId: "c1", VersionId: "v1",
		Timestamp: 100, Creator: "acct-a", DataVersion: properties.HandlerVersion,
		Records: []crdt.RecordChange{{Id: "obj1", Upsert: true, Ops: []crdt.Op{
			{Type: crdt.OpSet, Path: []string{"any", "name"}, Payload: a.NewString("n")},
		}}},
	}

	previous := open(properties.LocalVersion - 1)
	require.NoError(t, previous.ApplyChange(ctx, create))
	assert.Empty(t, previous.StaleDatasets())
	// A row built under the previous version predates the stamp.
	upsert(t, ctx, shared, "obj1", func(_ *anyenc.Arena, v *anyenc.Value) { v.Del("modifiedBy") })

	current := open(properties.LocalVersion)
	assert.Equal(t, []string{properties.Dataset}, current.StaleDatasets(), "rows built under the previous version are rebuilt")
	require.NoError(t, current.ResetForReindex(ctx, nil))
	err = s.wipeForReindex(ctx, "obj1", current)
	require.NoError(t, err)
	require.NoError(t, current.ApplyChange(ctx, create))

	row := current.Get(ctx, properties.Dataset, "obj1")
	require.NotNil(t, row)
	assert.Equal(t, "acct-a", row.GetString("modifiedBy"), "the replay lands the stamp")
	assert.Empty(t, open(properties.LocalVersion).StaleDatasets(), "the replay re-stamps the handler version")
}

func TestReindex_SharedSweeperSurvivesSingleStoreClose(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "shared_sweeper.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	sweeper := NewReindexSweeperWithWorkers(4)
	t.Cleanup(func() { _ = sweeper.Close() })

	sys := func(ver int) []SystemDataset {
		return []SystemDataset{{
			DataVersion: "notes-v1",
			Reg: crdt.HandlerReg{
				Name: reindexNotes, Version: ver, Handler: crdt.DefaultHandler{},
				Schema: schema.Dataset{Dynamic: true},
			},
		}}
	}
	storeA := NewStore(StoreConfig{DB: db, SpaceId: "spaceA", Sweeper: sweeper, SystemDatasets: sys(2)})
	storeB := NewStore(StoreConfig{DB: db, SpaceId: "spaceB", Sweeper: sweeper, SystemDatasets: sys(2)})
	t.Cleanup(func() { _ = storeB.Close() })

	require.NoError(t, storeA.Close(), "closing one store must not shut down a shared sweeper")

	metaColl, err := storeB.metaCollection(ctx)
	require.NoError(t, err)
	require.NoError(t, crdt.WriteMetaRow(ctx, metaColl, crdt.MetaWrite{
		ObjectId: "stale-b", SpaceId: "spaceB", MaxAddSeq: 1, MaxApplySeq: 1,
		HandlerVersions: map[string]int{reindexNotes: 1},
	}))

	loaded := make(chan string, 1)
	_ = storeB.cache.Close(context.Background())
	storeB.cache = stubCache(func(_ context.Context, id string) (*object.Object, error) {
		loaded <- id
		return nil, fmt.Errorf("load stub %s", id)
	})

	defer swapSweepPacing(time.Millisecond)()
	storeB.StartReindexSweep()

	select {
	case id := <-loaded:
		assert.Equal(t, "stale-b", id)
	case <-time.After(5 * time.Second):
		t.Fatal("shared sweeper stopped dispatching after storeA closed")
	}
}

func TestReindex_StaleObjectsIncludesActiveReplayWindow(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "win_stale.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	metaColl, err := db.Collection(ctx, crdt.MetaCollectionName)
	require.NoError(t, err)
	require.NoError(t, crdt.WriteMetaRow(ctx, metaColl, crdt.MetaWrite{
		ObjectId: "win-obj", SpaceId: "spaceA", MaxAddSeq: 5, MaxApplySeq: 2,
		Window:          &crdt.ReplayWindow{Target: 10, OrderId: "0002"},
		HandlerVersions: map[string]int{reindexNotes: 2},
	}))
	require.NoError(t, crdt.WriteMetaRow(ctx, metaColl, crdt.MetaWrite{
		ObjectId: "clean-obj", SpaceId: "spaceA", MaxAddSeq: 10, MaxApplySeq: 2,
		HandlerVersions: map[string]int{reindexNotes: 2},
	}))

	stale, err := crdt.StaleObjects(ctx, metaColl, "spaceA", map[string]int{reindexNotes: 2})
	require.NoError(t, err)
	assert.Equal(t, []string{"win-obj"}, stale, "active replay window must stay sweep-eligible")
}

func TestReindex_DeferredLocalLeafSurvivesParkedRecordCreateAndSecondRebuild(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "deferred_local.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	shortIdsColl, err := db.Collection(ctx, "typeT_shortIds")
	require.NoError(t, err)
	putShortId := func() {
		a := &anyenc.Arena{}
		doc := a.NewObject()
		doc.Set("id", a.NewString("shortS"))
		require.NoError(t, shortIdsColl.UpsertOne(ctx, doc))
	}
	putShortId()

	sp := newScriptSpace()
	a := &anyenc.Arena{}
	sp.tree("obj1").add(t, crdt.Change{
		ChangeId: "c-create", Dataset: reindexNotes, DataVersion: "typeT:shortS",
		Records: []crdt.RecordChange{{
			Id: "rec-1", Upsert: true,
			Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"title"}, Payload: a.NewString("hello")}},
		}},
	})

	openStore := func(ver int, gaps *GapSet) *Store {
		dsSchema := schema.Dataset{
			IdRule: schema.IdUser,
			Fields: []schema.Field{
				{Id: "title", Schema: schema.Leaf(schema.KindString)},
				{Id: "localPin", Scope: schema.ScopeLocal, Schema: schema.Leaf(schema.KindString)},
			},
		}
		sh, shErr := crdt.NewSchemaHandler(dsSchema)
		require.NoError(t, shErr)
		st := NewStore(StoreConfig{
			DB: db, SpaceId: "spaceA",
			SystemDatasets: []SystemDataset{{
				DataVersion: "notes-v1",
				Reg: crdt.HandlerReg{
					Name: reindexNotes, Version: ver,
					Handler: sh,
					Schema:  dsSchema,
				},
			}},
		})
		st.SetGapSet(gaps)
		sp.serve(t, st)
		return st
	}

	stV1 := openStore(1, NewGapSet())
	objV1, err := stV1.Get(ctx, "obj1")
	require.NoError(t, err)
	_, err = objV1.LocalSet(ctx, crdt.Change{
		Dataset: reindexNotes, DataVersion: "notes-v1",
		Records: []crdt.RecordChange{{
			Id:  "rec-1",
			Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"localPin"}, Payload: a.NewString("pinned")}},
		}},
	})
	require.NoError(t, err)
	require.NoError(t, stV1.Close())

	// Simulate typeT wiping its shortIds concurrently while obj1 rebuilds under v2:
	// c-create parks in _detached, so rec-1's local leaf must stay deferred in _reindex_local.
	require.NoError(t, shortIdsColl.DeleteId(ctx, "shortS"))

	gapsV2 := NewGapSet()
	stV2 := openStore(2, gapsV2)
	objV2, err := stV2.Get(ctx, "obj1")
	require.NoError(t, err)
	assert.False(t, objV2.Controller().ReindexPending())
	assert.Zero(t, gapsV2.Count(), "completed load-path rebuild must clear GapSet")
	assert.Nil(t, objV2.Controller().Get(ctx, reindexNotes, "rec-1"))

	// A second rebuild (both Store.Reindex and version bump to v3) before Drain must preserve deferred leaves.
	require.NoError(t, stV2.Reindex(ctx, "obj1"))
	require.NoError(t, stV2.Close())

	gapsV3 := NewGapSet()
	stV3 := openStore(3, gapsV3)
	t.Cleanup(func() { _ = stV3.Close() })
	objV3, err := stV3.Get(ctx, "obj1")
	require.NoError(t, err)
	assert.Zero(t, gapsV3.Count())

	deferred, err := crdt.ReadReindexLocalLeaves(ctx, db, "obj1")
	require.NoError(t, err)
	require.Len(t, deferred, 1, "deferred leaf preserved across Store.Reindex and version-bump rebuilds")

	// Once shortS is restored and Drain replays c-create, deferred localPin lands automatically.
	putShortId()
	require.NoError(t, stV3.Drain(ctx))

	rec := objV3.Controller().Get(ctx, reindexNotes, "rec-1")
	require.NotNil(t, rec)
	assert.Equal(t, "hello", rec.GetString("title"))
	assert.Equal(t, "pinned", rec.GetString("localPin"))

	remaining, err := crdt.ReadReindexLocalLeaves(ctx, db, "obj1")
	require.NoError(t, err)
	assert.Empty(t, remaining, "_reindex_local cleared after Drain restores deferred leaf")
}

func TestReindexSweep_ReleasesRebuiltObject(t *testing.T) {
	ctx, s, _ := reindexStore(t)

	metaColl, err := s.metaCollection(ctx)
	require.NoError(t, err)
	require.NoError(t, crdt.WriteMetaRow(ctx, metaColl, crdt.MetaWrite{
		ObjectId: "stale-rel", SpaceId: "spaceA", MaxAddSeq: 1, MaxApplySeq: 1,
		HandlerVersions: map[string]int{reindexNotes: 1},
	}))
	s.systemRegs = []crdt.HandlerReg{{
		Name: reindexNotes, Version: 2, Handler: crdt.DefaultHandler{},
		Schema: schema.Dataset{Dynamic: true},
	}}

	_ = s.cache.Close(context.Background())
	s.cache = stubCache(func(_ context.Context, _ string) (*object.Object, error) {
		return &object.Object{}, nil
	})

	defer swapSweepPacing(time.Millisecond)()
	s.StartReindexSweep()

	require.Eventually(t, func() bool {
		return slices.Contains(releasedIds(s), "stale-rel")
	}, 5*time.Second, 10*time.Millisecond, "sweep must mark rebuilt objects for fast Release eviction")
}

func TestReindexSweep_SkipsReleaseForAlreadyResidentObject(t *testing.T) {
	ctx, s, _ := reindexStore(t)

	_ = s.cache.Close(context.Background())
	s.cache = stubCache(func(_ context.Context, _ string) (*object.Object, error) {
		return &object.Object{}, nil
	})
	_, err := s.Get(ctx, "resident-obj")
	require.NoError(t, err)
	require.Empty(t, releasedIds(s))

	sweeper := NewReindexSweeperWithWorkers(1)
	defer func() { _ = sweeper.Close() }()
	s.sweeper = sweeper
	s.enqueueObjectForSweep("resident-obj")

	require.Eventually(t, func() bool {
		sweeper.mu.Lock()
		defer sweeper.mu.Unlock()
		return sweeper.stores[s] == nil
	}, 5*time.Second, 10*time.Millisecond)
	assert.Empty(t, releasedIds(s), "sweep visit on an already-resident object must not mark it for Release")
}

func TestReindex_InterruptedRebuildPreservesUnregisteredDatasetLocalLeaves(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "reindex-preserved.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	sp := newScriptSpace()
	a := &anyenc.Arena{}
	const (
		runtimeDs = "typeT_items"
		sysDs     = "sys_notes"
		objId     = "obj-preserved"
	)

	runtimeSchema := schema.Dataset{
		IdRule: schema.IdUser,
		Fields: []schema.Field{
			{Id: "title", Schema: schema.Leaf(schema.KindString)},
			{Id: "pin", Schema: schema.Leaf(schema.KindNumber), Scope: schema.ScopeLocal},
		},
	}
	sysSchema := schema.Dataset{
		IdRule: schema.IdUser,
		Fields: []schema.Field{
			{Id: "note", Schema: schema.Leaf(schema.KindString)},
		},
	}

	tree := sp.tree(objId)
	itemPayload := a.NewObject()
	itemPayload.Set("title", a.NewString("hello"))
	tree.add(t, crdt.Change{
		ChangeId: "c-item", Dataset: runtimeDs, DataVersion: "items-v1",
		Records: []crdt.RecordChange{{Id: "r1", Upsert: true, Ops: []crdt.Op{{Type: crdt.OpSet, Payload: itemPayload}}}},
	})
	notePayload := a.NewObject()
	notePayload.Set("note", a.NewString("n1"))
	tree.add(t, crdt.Change{
		ChangeId: "c-note", Dataset: sysDs, DataVersion: "sys-v1",
		Records: []crdt.RecordChange{{Id: "n1", Upsert: true, Ops: []crdt.Op{{Type: crdt.OpSet, Payload: notePayload}}}},
	})

	openStore := func(sysVer int, withRuntime bool, beforeSysApply func()) *Store {
		shSys, err := crdt.NewSchemaHandler(sysSchema)
		require.NoError(t, err)
		var sysHandler crdt.Handler = shSys
		if beforeSysApply != nil {
			sysHandler = hookBeforeCreateHandler{Handler: shSys, fn: beforeSysApply}
		}
		datasets := []SystemDataset{{
			DataVersion: "sys-v1",
			Reg:         crdt.HandlerReg{Name: sysDs, Version: sysVer, Handler: sysHandler, Schema: sysSchema},
		}}
		if withRuntime {
			shRt, err := crdt.NewSchemaHandler(runtimeSchema)
			require.NoError(t, err)
			datasets = append(datasets, SystemDataset{
				DataVersion: "items-v1",
				Reg:         crdt.HandlerReg{Name: runtimeDs, Version: 1, Handler: shRt, Schema: runtimeSchema},
			})
		}
		closedSweeper := NewReindexSweeperWithWorkers(1)
		_ = closedSweeper.Close()
		st := NewStore(StoreConfig{
			DB: db, SpaceId: "spaceA",
			SystemDatasets: datasets,
			Sweeper:        closedSweeper,
		})
		sp.serve(t, st)
		return st
	}

	// Boot 1: materialize both datasets and write a local value on runtimeDs.
	st1 := openStore(1, true, nil)
	obj1, err := st1.Get(ctx, objId)
	require.NoError(t, err)
	_, err = obj1.LocalSet(ctx, crdt.Change{
		Dataset: runtimeDs, DataVersion: "items-v1",
		Records: []crdt.RecordChange{{
			Id:  "r1",
			Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"pin"}, Payload: a.NewNumberInt(5)}},
		}},
	})
	require.NoError(t, err)
	require.NoError(t, st1.Close())

	// Boot 2: runtimeDs temporarily unregistered while sysDs bumps 1 -> 2; cancel mid-replay after wipe.
	cctx, cancel := context.WithCancel(ctx)
	st2 := openStore(2, false, cancel)
	_, err = st2.Get(cctx, objId)
	require.ErrorIs(t, err, context.Canceled)
	cancel()
	require.NoError(t, st2.Close())

	// Boot 3: runtimeDs registered again; resuming the interrupted rebuild must capture and restore pin=5.
	st3 := openStore(2, true, nil)
	t.Cleanup(func() { _ = st3.Close() })
	obj3, err := st3.Get(ctx, objId)
	require.NoError(t, err)
	rec := obj3.Controller().Get(ctx, runtimeDs, "r1")
	require.NotNil(t, rec)
	assert.Equal(t, "hello", rec.GetString("title"))
	assert.Equal(t, 5, rec.GetInt("pin"))
}

type hookBeforeCreateHandler struct {
	crdt.Handler
	fn func()
}

func (h hookBeforeCreateHandler) BeforeCreate(ctx *crdt.ChangeCtx, rec *crdt.RecordChange, sink *crdt.Sink) error {
	if h.fn != nil {
		h.fn()
	}
	return h.Handler.BeforeCreate(ctx, rec, sink)
}

func TestReindex_KeyedDatasetPreservesDeferredLocalLeafWhileCreateParked(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "keyed-local.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	sp := newScriptSpace()
	const (
		objId   = "obj-keyed-local"
		typeId  = "type-keyed-local"
		keyedDs = "keyed_notes"
		shortId = "s-keyed"
	)

	keyedSchema := schema.Dataset{
		IdRule: schema.IdUser,
		Fields: []schema.Field{
			{Id: "title", Schema: schema.Leaf(schema.KindString)},
			{Id: "pin", Schema: schema.Leaf(schema.KindNumber), Scope: schema.ScopeLocal},
		},
	}
	sh, err := crdt.NewSchemaHandler(keyedSchema)
	require.NoError(t, err)

	gaps := NewGapSet()
	st := NewStore(StoreConfig{
		DB:      db,
		SpaceId: "spaceA",
		SystemDatasets: []SystemDataset{{
			DataVersion: "keyed-v1",
			Reg:         crdt.HandlerReg{Name: keyedDs, Version: 1, Handler: sh, Schema: keyedSchema, Keyed: true},
		}},
	})
	st.SetGapSet(gaps)
	sp.serve(t, st)
	t.Cleanup(func() { _ = st.Close() })

	// Materialize r1 via a known DataVersion, write local pin=9, then replace the DAG change's DataVersion so Reindex parks the create.
	a := &anyenc.Arena{}
	p := a.NewObject()
	p.Set("title", a.NewString("note-1"))
	dv := types.EncodeDataVersion([]types.DataVersionPair{{TypeId: typeId, ShortId: shortId}})
	shortColl, err := db.Collection(ctx, typeId+"_"+typetype.ShortIdsDataset)
	require.NoError(t, err)
	require.NoError(t, shortColl.UpsertOne(ctx, anyenc.MustParseJson(fmt.Sprintf(`{"id":%q,"_ver":{"id":"v1"}}`, shortId))))

	tree := sp.tree(objId)
	tree.add(t, crdt.Change{
		ChangeId: "c-keyed-1", Dataset: keyedDs, DataVersion: dv,
		Records: []crdt.RecordChange{{Id: "r1", Upsert: true, Ops: []crdt.Op{{Type: crdt.OpSet, Payload: p}}}},
	})

	obj, err := st.Get(ctx, objId)
	require.NoError(t, err)
	_, err = obj.LocalSet(ctx, crdt.Change{
		Dataset: keyedDs, DataVersion: "keyed-v1",
		Records: []crdt.RecordChange{{
			Id:  "r1",
			Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"pin"}, Payload: a.NewNumberInt(9)}},
		}},
	})
	require.NoError(t, err)

	// Drop shortId so Reindex parks c-keyed-1 and defers pin=9 as ErrStrictSkipAbsent.
	require.NoError(t, shortColl.DeleteId(ctx, shortId))
	require.NoError(t, st.Reindex(ctx, objId))
	require.Len(t, countDetached(t, ctx, st), 1)
	deferred, err := crdt.ReadReindexLocalLeaves(ctx, db, objId)
	require.NoError(t, err)
	require.Len(t, deferred, 1, "keyed dataset local leaf must stay deferred while create is parked")
	assert.Equal(t, "r1", deferred[0].RecordId)

	// Restore shortId and Drain: both the parked create and deferred local pin=9 land.
	require.NoError(t, shortColl.UpsertOne(ctx, anyenc.MustParseJson(fmt.Sprintf(`{"id":%q,"_ver":{"id":"v1"}}`, shortId))))
	require.NoError(t, st.Drain(ctx))

	objAfter, err := st.Get(ctx, objId)
	require.NoError(t, err)
	rec := objAfter.Controller().Get(ctx, keyedDs, "r1")
	require.NotNil(t, rec)
	assert.Equal(t, "note-1", rec.GetString("title"))
	assert.Equal(t, 9, rec.GetInt("pin"))
	deferred, err = crdt.ReadReindexLocalLeaves(ctx, db, objId)
	require.NoError(t, err)
	assert.Empty(t, deferred)
}

type failOnceWriteTxDB struct {
	anystore.DB
	failErr error
}

func (f *failOnceWriteTxDB) WriteTx(ctx context.Context) (anystore.WriteTx, error) {
	if f.failErr != nil {
		err := f.failErr
		f.failErr = nil
		return nil, err
	}
	return f.DB.WriteTx(ctx)
}

func TestReindex_FailedPrepareDoesNotStickApplyGap(t *testing.T) {
	env := newLoadEnv(t, "devA")
	s1 := env.open(t, "sdk", 1)
	objectId, _ := s1.createWithHistory(1)
	require.False(t, s1.st.gaps.Has(objectId))
	s1.close()

	rawDB, err := anystore.Open(env.ctx, filepath.Join(env.dir, "sdk.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = rawDB.Close() })

	fdb := &failOnceWriteTxDB{DB: rawDB}
	closedSweeper := NewReindexSweeperWithWorkers(1)
	_ = closedSweeper.Close()
	st := NewStore(StoreConfig{
		Space: env.space(t), DB: fdb, SignKey: env.signKey, SpaceId: env.spaceId,
		Alloc: object.NewVersionAllocator(""), ExtTypes: ltTypes(2, env.probe),
		Sweeper: closedSweeper,
	})
	t.Cleanup(func() { _ = st.Close() })
	require.NoError(t, st.EnsureApplySeq(env.ctx))

	gaps := NewGapSet()
	st.SetGapSet(gaps)
	fdb.failErr = fmt.Errorf("simulated ResetForReindexWith write tx failure")

	_, err = st.Get(env.ctx, objectId)
	require.Error(t, err)
	assert.False(t, gaps.Has(objectId), "failed pre-rewind loadObject must restore clean GapSet state")
}

type failOpenCollectionDB struct {
	anystore.DB
	targetName string
	failErr    error
}

func (f *failOpenCollectionDB) OpenCollection(ctx context.Context, name string) (anystore.Collection, error) {
	if f.failErr != nil && name == f.targetName {
		return nil, f.failErr
	}
	return f.DB.OpenCollection(ctx, name)
}

func TestReindex_CaptureErrorAbortsPrepareAndReindex(t *testing.T) {
	ctx, s, ctrl := reindexStore(t)

	shared, err := s.SharedObjects(ctx)
	require.NoError(t, err)
	upsert(t, ctx, shared, "obj1", func(a *anyenc.Arena, v *anyenc.Value) {
		typed := a.NewObject()
		typed.Set("pLocal", a.NewNumberInt(42))
		v.Set("typeA", typed)
	})
	notes, err := s.db.Collection(ctx, "obj1_"+reindexNotes)
	require.NoError(t, err)
	upsert(t, ctx, notes, "rec1", func(a *anyenc.Arena, v *anyenc.Value) {
		v.Set("text", a.NewString("keep"))
		v.Set("unread", a.NewTrue())
	})

	// Fail OpenCollection on the per-object dataset during reindexPrepare.
	rawDB := s.db
	s.db = &failOpenCollectionDB{
		DB:         rawDB,
		targetName: "obj1_" + reindexNotes,
		failErr:    errors.New("simulated open failure"),
	}
	_, err = s.reindexPrepare(ctx, "obj1", ctrl, []string{reindexNotes})
	require.Error(t, err)
	assert.False(t, ctrl.ReindexPending(), "failed capture must abort before ResetForReindexWith")

	// Device-local values must remain intact on disk.
	s.db = rawDB
	notesAfter, err := rawDB.OpenCollection(ctx, "obj1_"+reindexNotes)
	require.NoError(t, err)
	doc, err := notesAfter.FindId(ctx, "rec1")
	require.NoError(t, err)
	assert.True(t, doc.Value().GetBool("unread"), "per-object local field must survive aborted reindexPrepare")
	sharedDoc, err := shared.FindId(ctx, "obj1")
	require.NoError(t, err)
	assert.Equal(t, 42, sharedDoc.Value().GetInt("typeA", "pLocal"), "shared local field must survive aborted reindexPrepare")

	// Now verify Store.Reindex aborts cleanly on capture error while preserving local values.
	env := newLoadEnv(t, "devCapture")
	s1 := env.open(t, "sdk", 1)
	objId, _ := s1.createWithHistory(1)
	obj, err := s1.st.Get(env.ctx, objId)
	require.NoError(t, err)
	a := &anyenc.Arena{}
	_, err = obj.LocalSet(env.ctx, crdt.Change{
		Dataset: ltDataset, DataVersion: ltDataVersion,
		Records: []crdt.RecordChange{{
			Id:     "r1",
			Upsert: true,
			Ops:    []crdt.Op{{Type: crdt.OpSet, Path: []string{ltPin}, Payload: a.NewNumberInt(77)}},
		}},
	})
	require.NoError(t, err)

	origDB := s1.st.db
	s1.st.db = &failOpenCollectionDB{
		DB:         origDB,
		targetName: objId + "_" + ltDataset,
		failErr:    errors.New("simulated capture open error"),
	}
	err = s1.st.Reindex(env.ctx, objId)
	require.Error(t, err)
	s1.st.db = origDB

	assert.False(t, obj.Controller().ReindexPending(), "Reindex must abort before ResetForReindexWith")
	rec := obj.Controller().Get(env.ctx, ltDataset, "r1")
	require.NotNil(t, rec)
	assert.Equal(t, 77, rec.GetInt(ltPin), "device-local value must remain intact after aborted Reindex")
}

type failReadCollection struct {
	anystore.Collection
	findIdErr error
	iterErr   error
}

func (c *failReadCollection) FindId(ctx context.Context, id any) (anystore.Doc, error) {
	if c.findIdErr != nil {
		return nil, c.findIdErr
	}
	return c.Collection.FindId(ctx, id)
}

func (c *failReadCollection) Find(q any) anystore.Query {
	return &failReadQuery{Query: c.Collection.Find(q), iterErr: c.iterErr}
}

type failReadQuery struct {
	anystore.Query
	iterErr error
}

func (q *failReadQuery) Iter(ctx context.Context) (anystore.Iterator, error) {
	if q.iterErr != nil {
		return nil, q.iterErr
	}
	return q.Query.Iter(ctx)
}

type wrapOpenCollectionDB struct {
	anystore.DB
	wrap func(name string, coll anystore.Collection) (anystore.Collection, error)
}

func (w *wrapOpenCollectionDB) OpenCollection(ctx context.Context, name string) (anystore.Collection, error) {
	coll, err := w.DB.OpenCollection(ctx, name)
	if err != nil {
		return nil, err
	}
	return w.wrap(name, coll)
}

func TestReindex_CaptureAllBranchesAndDeferredReadErrors(t *testing.T) {
	ctx, s, ctrl := reindexStore(t)
	rawDB := s.db

	// 1. ReadReindexLocalLeaves error in captureLocalLeaves.
	s.db = &failOpenCollectionDB{
		DB:         rawDB,
		targetName: "_reindex_local",
		failErr:    errors.New("simulated _reindex_local open error"),
	}
	_, err := s.captureLocalLeaves(ctx, "obj1", ctrl)
	require.ErrorContains(t, err, "simulated _reindex_local open error")
	s.db = rawDB

	// 2. Per-object read error (OpenCollection succeeds, Iter fails).
	notes, err := rawDB.Collection(ctx, "obj1_"+reindexNotes)
	require.NoError(t, err)
	upsert(t, ctx, notes, "rec1", func(a *anyenc.Arena, v *anyenc.Value) {
		v.Set("unread", a.NewTrue())
	})
	s.db = &wrapOpenCollectionDB{
		DB: rawDB,
		wrap: func(name string, coll anystore.Collection) (anystore.Collection, error) {
			if name == "obj1_"+reindexNotes {
				return &failReadCollection{Collection: coll, iterErr: errors.New("per-object read error")}, nil
			}
			return coll, nil
		},
	}
	_, err = s.captureMaterializedLocalLeaves(ctx, "obj1", ctrl)
	require.ErrorContains(t, err, "per-object read error")
	s.db = rawDB

	// 3. Shared dataset read error (FindId fails on shared collection).
	sharedColl, err := s.SharedObjects(ctx)
	require.NoError(t, err)
	sharedFailCtrl, err := crdt.NewControllerWithShared(ctx, "obj1", rawDB,
		crdt.SharedCollections{
			properties.Dataset: &failReadCollection{Collection: sharedColl, findIdErr: errors.New("shared read error")},
		},
		crdt.HandlerReg{
			Name: properties.Dataset, Handler: crdt.DefaultHandler{},
			Schema: schema.Dataset{Dynamic: true}, DynamicScopeByKey: true,
		},
	)
	require.NoError(t, err)
	_, err = s.captureMaterializedLocalLeaves(ctx, "obj1", sharedFailCtrl)
	require.ErrorContains(t, err, "shared read error")

	// 4. Keyed dataset read error (Iter fails on keyed shared collection).
	keyedColl, err := rawDB.Collection(ctx, "spaceA_keyed_local")
	require.NoError(t, err)
	keyedFailCtrl, err := crdt.NewControllerWithShared(ctx, "obj1", rawDB,
		crdt.SharedCollections{
			"klocal": &failReadCollection{Collection: keyedColl, iterErr: errors.New("keyed read error")},
		},
		crdt.HandlerReg{
			Name: "klocal", Keyed: true, Handler: crdt.DefaultHandler{},
			Schema: schema.Dataset{Fields: []schema.Field{
				{Id: "pin", Schema: schema.Leaf(schema.KindBoolean), Scope: schema.ScopeLocal},
			}},
		},
	)
	require.NoError(t, err)
	_, err = s.captureMaterializedLocalLeaves(ctx, "obj1", keyedFailCtrl)
	require.ErrorContains(t, err, "keyed read error")
}

// dropFaultDB returns the queued errors from successive opens and drops
// of one collection, then behaves as the wrapped DB.
type dropFaultDB struct {
	anystore.DB
	name     string
	openErrs []error
	dropErrs []error
}

func (d *dropFaultDB) OpenCollection(ctx context.Context, name string) (anystore.Collection, error) {
	if name != d.name {
		return d.DB.OpenCollection(ctx, name)
	}
	if len(d.openErrs) > 0 {
		err := d.openErrs[0]
		d.openErrs = d.openErrs[1:]
		return nil, err
	}
	c, err := d.DB.OpenCollection(ctx, name)
	if err != nil {
		return nil, err
	}
	return &dropFaultColl{Collection: c, db: d}, nil
}

type dropFaultColl struct {
	anystore.Collection
	db *dropFaultDB
}

func (c *dropFaultColl) Drop(ctx context.Context) error {
	if len(c.db.dropErrs) > 0 {
		err := c.db.dropErrs[0]
		c.db.dropErrs = c.db.dropErrs[1:]
		return err
	}
	return c.Collection.Drop(ctx)
}

func counterTypes(version int) []handler.Type {
	return []handler.Type{{Id: "counter-type", Name: "Counter", Datasets: []handler.Dataset{{
		Name: "counts", HandlerVersion: version, Handler: &crdt.DefaultHandler{},
		Schema: schema.Dataset{Fields: []schema.Field{{Id: "n", Schema: schema.Leaf(schema.KindNumber)}}},
	}}}}
}

// counterObject creates an object whose record "r" was incremented three
// times, and closes the session.
func counterObject(t *testing.T, env *loadEnv) string {
	t.Helper()
	s := env.openTypes(t, "sdk", counterTypes(1))
	obj, err := s.st.Create(env.ctx, CreateOpts{ChangeType: ltChangeType})
	require.NoError(t, err)
	a := &anyenc.Arena{}
	for range 3 {
		_, err = obj.LocalWrite(env.ctx, crdt.Change{Dataset: "counts", Records: []crdt.RecordChange{{Id: "r", Upsert: true,
			Ops: []crdt.Op{{Type: crdt.OpInc, Path: []string{"n"}, Payload: a.NewNumberInt(1)}}}}})
		require.NoError(t, err)
	}
	s.close()
	return obj.Id()
}

// A rebuild whose collection drop fails must not replay onto the rows it
// could not wipe: an increment would count twice.
func TestReindex_FailedDropAbortsRebuildAndTheNextLoadRetries(t *testing.T) {
	notClosed := errors.New("disk I/O error")
	for name, fault := range map[string]dropFaultDB{
		"drop fails":          {dropErrs: []error{notClosed}},
		"open fails":          {openErrs: []error{notClosed}},
		"handle closed twice": {dropErrs: []error{anystore.ErrCollectionClosed, anystore.ErrCollectionClosed}},
	} {
		t.Run(name, func(t *testing.T) {
			env := newLoadEnv(t, "d")
			id := counterObject(t, env)

			s := env.openTypes(t, "sdk", counterTypes(2))
			fault.DB, fault.name = s.st.db, id+"_counts"
			s.st.db = &fault
			// The sweep would run the failed rebuild again at once.
			s.st.stopSweep()
			_, err := s.st.Get(env.ctx, id)
			require.Error(t, err, "the rebuild stops at the failed drop")
			st := s.state(id)
			assert.True(t, st.pendingLeaves, "the rebuild stays pending")
			assert.Equal(t, map[string]int{"counts": 1}, st.versions, "the new handler version is not stamped")

			obj, err := s.st.Get(env.ctx, id)
			require.NoError(t, err)
			assert.Equal(t, 3, obj.Controller().Get(env.ctx, "counts", "r").GetInt("n"))
			assert.False(t, obj.Controller().ReindexPending())
		})
	}
}

// The wipe drops an object's collections and sets the wiped mark in one
// transaction: when one drop fails the other collections keep their rows
// and the mark is not set, so the next load wipes again.
func TestReindex_FailedDropLeavesTheOtherCollectionsAndNoWipedMark(t *testing.T) {
	datasets := []string{"counts", "tallies"}
	twoDatasets := func(version int) []handler.Type {
		types := counterTypes(version)
		tallies := types[0].Datasets[0]
		tallies.Name = datasets[1]
		types[0].Datasets = append(types[0].Datasets, tallies)
		return types
	}
	for failing, kept := range map[string]string{datasets[0]: datasets[1], datasets[1]: datasets[0]} {
		t.Run(failing+" fails", func(t *testing.T) {
			env := newLoadEnv(t, "d")
			s := env.openTypes(t, "sdk", twoDatasets(1))
			obj, err := s.st.Create(env.ctx, CreateOpts{ChangeType: ltChangeType})
			require.NoError(t, err)
			id := obj.Id()
			a := &anyenc.Arena{}
			for _, ds := range datasets {
				_, err = obj.LocalWrite(env.ctx, crdt.Change{Dataset: ds, Records: []crdt.RecordChange{{Id: "r", Upsert: true,
					Ops: []crdt.Op{{Type: crdt.OpInc, Path: []string{"n"}, Payload: a.NewNumberInt(1)}}}}})
				require.NoError(t, err)
			}
			s.close()

			s = env.openTypes(t, "sdk", twoDatasets(2))
			s.st.db = &dropFaultDB{DB: s.st.db, name: id + "_" + failing, dropErrs: []error{errors.New("disk I/O error")}}
			s.st.stopSweep()
			_, err = s.st.Get(env.ctx, id)
			require.Error(t, err)

			coll, err := s.db.OpenCollection(env.ctx, id+"_"+kept)
			require.NoError(t, err, "the collection dropped before the failure is back")
			assert.Len(t, s.docs(coll), 1)
			meta, err := s.db.OpenCollection(env.ctx, crdt.MetaCollectionName)
			require.NoError(t, err)
			row, _, err := crdt.ReadMetaRow(env.ctx, meta, id)
			require.NoError(t, err)
			assert.True(t, row.ReindexPending)
			assert.False(t, row.ReindexWiped)

			reloaded, err := s.st.Get(env.ctx, id)
			require.NoError(t, err)
			for _, ds := range datasets {
				assert.Equal(t, 1, reloaded.Controller().Get(env.ctx, ds, "r").GetInt("n"), ds)
			}
		})
	}
}

func TestDropCollectionByName(t *testing.T) {
	ctx, s, _ := reindexStore(t)
	const name = "obj1_scratch"
	exists := func() bool {
		_, err := s.db.OpenCollection(ctx, name)
		return err == nil
	}
	create := func(fault dropFaultDB) *dropFaultDB {
		_, err := s.db.Collection(ctx, name)
		require.NoError(t, err)
		fault.DB, fault.name = s.db, name
		return &fault
	}
	real := s.db
	t.Cleanup(func() { s.db = real })

	s.db = create(dropFaultDB{dropErrs: []error{anystore.ErrCollectionClosed}})
	require.NoError(t, s.dropCollectionByName(ctx, name), "a handle closed once is reopened")
	s.db = real
	assert.False(t, exists())

	s.db = create(dropFaultDB{openErrs: []error{anystore.ErrCollectionClosedDuringOpen}})
	require.NoError(t, s.dropCollectionByName(ctx, name), "an open that lost a race is repeated")
	s.db = real
	assert.False(t, exists())

	s.db = create(dropFaultDB{dropErrs: []error{anystore.ErrCollectionClosed, anystore.ErrCollectionClosed}})
	require.ErrorIs(t, s.dropCollectionByName(ctx, name), anystore.ErrCollectionClosed)
	s.db = real
	assert.True(t, exists(), "a handle closed twice leaves the collection on disk")

	s.db = &dropFaultDB{DB: real, name: name, openErrs: []error{anystore.ErrCollectionClosed, anystore.ErrCollectionClosed}}
	require.ErrorIs(t, s.dropCollectionByName(ctx, name), anystore.ErrCollectionClosed)

	s.db = &dropFaultDB{DB: real, name: name, dropErrs: []error{anystore.ErrCollectionNotFound}}
	require.NoError(t, s.dropCollectionByName(ctx, name), "reclaimed by another path")
	s.db = real
	require.NoError(t, s.dropCollectionByName(ctx, name))
	require.NoError(t, s.dropCollectionByName(ctx, name), "an absent collection is a success")
}

// wipeProbeDB reports the moments around a rebuild's wipe: the onOpen hook
// runs ahead of every collection open, the onWrite hook ahead of every
// write transaction, the onWipe hook once a write transaction that dropped
// collections has committed, with their names. A write error set by
// failWrites fails every write transaction that has not begun.
type wipeProbeDB struct {
	anystore.DB

	mu          sync.Mutex
	beforeOpen  func(name string)
	beforeWrite func()
	afterWipe   func(dropped []string)
	failColl    func(name string) error
	failOpen    func(name string) error
	dropped     []string
	writeErr    error
}

func (p *wipeProbeDB) onOpen(fn func(name string)) {
	p.mu.Lock()
	p.beforeOpen = fn
	p.mu.Unlock()
}

func (p *wipeProbeDB) onWrite(fn func()) {
	p.mu.Lock()
	p.beforeWrite = fn
	p.mu.Unlock()
}

func (p *wipeProbeDB) onWipe(fn func(dropped []string)) {
	p.mu.Lock()
	p.afterWipe = fn
	p.mu.Unlock()
}

func (p *wipeProbeDB) failCollections(fn func(name string) error) {
	p.mu.Lock()
	p.failColl = fn
	p.mu.Unlock()
}

func (p *wipeProbeDB) failOpens(fn func(name string) error) {
	p.mu.Lock()
	p.failOpen = fn
	p.mu.Unlock()
}

func (p *wipeProbeDB) Collection(ctx context.Context, name string, opts ...anystore.CollectionOptions) (anystore.Collection, error) {
	p.mu.Lock()
	fail := p.failColl
	p.mu.Unlock()
	if fail != nil {
		if err := fail(name); err != nil {
			return nil, err
		}
	}
	return p.DB.Collection(ctx, name, opts...)
}

func (p *wipeProbeDB) OpenCollection(ctx context.Context, name string) (anystore.Collection, error) {
	p.mu.Lock()
	beforeOpen, fail := p.beforeOpen, p.failOpen
	p.mu.Unlock()
	if beforeOpen != nil {
		beforeOpen(name)
	}
	if fail != nil {
		if err := fail(name); err != nil {
			return nil, err
		}
	}
	coll, err := p.DB.OpenCollection(ctx, name)
	if err != nil {
		return nil, err
	}
	return &wipeProbeColl{Collection: coll, name: name, db: p}, nil
}

func (p *wipeProbeDB) WriteTx(ctx context.Context) (anystore.WriteTx, error) {
	p.mu.Lock()
	beforeWrite := p.beforeWrite
	p.mu.Unlock()
	if beforeWrite != nil {
		beforeWrite()
	}
	p.mu.Lock()
	err := p.writeErr
	p.mu.Unlock()
	if err != nil {
		return nil, err
	}
	tx, err := p.DB.WriteTx(ctx)
	if err != nil {
		return nil, err
	}
	return &wipeProbeTx{WriteTx: tx, db: p}, nil
}

func (p *wipeProbeDB) failWrites(err error) {
	p.mu.Lock()
	p.writeErr = err
	p.mu.Unlock()
}

func (p *wipeProbeDB) takeDropped() (dropped []string, afterWipe func([]string)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	dropped, p.dropped = p.dropped, nil
	return dropped, p.afterWipe
}

type wipeProbeColl struct {
	anystore.Collection
	name string
	db   *wipeProbeDB
}

func (c *wipeProbeColl) Drop(ctx context.Context) error {
	err := c.Collection.Drop(ctx)
	if err == nil {
		c.db.mu.Lock()
		c.db.dropped = append(c.db.dropped, c.name)
		c.db.mu.Unlock()
	}
	return err
}

type wipeProbeTx struct {
	anystore.WriteTx
	db *wipeProbeDB
}

func (tx *wipeProbeTx) Commit() error {
	err := tx.WriteTx.Commit()
	dropped, afterWipe := tx.db.takeDropped()
	if err == nil && len(dropped) > 0 && afterWipe != nil {
		afterWipe(dropped)
	}
	return err
}

func (tx *wipeProbeTx) Rollback() error {
	tx.db.takeDropped()
	return tx.WriteTx.Rollback()
}

// defRebuild is a device with the changes of a type holding one synced
// property, and of an object of that type carrying a value for it.
type defRebuild struct {
	t                *testing.T
	d                *ucDev
	obj              string
	typ, def, create ucStep
}

func newDefRebuild(t *testing.T) *defRebuild {
	f := &defRebuild{t: t, d: newUCDev(t, "d", nil), obj: ucObjs[0]}
	f.typ = defRebuildStep(ucTypeId, "type", 1, ucTypeRow(ucTypeId))
	f.def = defRebuildStep(ucTypeId, "def", 2, ucPropDef(ucPropS, "ps", ""))
	f.create = f.createOf(f.obj)
	return f
}

func defRebuildStep(tree, id string, seq int64, ch crdt.Change) ucStep {
	ch.ChangeId, ch.Timestamp = tree+"/"+id, 1_700_000_000+seq
	return ucStep{tree: tree, label: id, ch: ch}
}

// createOf is the change creating obj with the type's property set to "t".
func (f *defRebuild) createOf(obj string) ucStep {
	a := &anyenc.Arena{}
	return defRebuildStep(obj, "create", 3, ucRow(obj, ucPair(ucTypeId, f.def.ch.ChangeId), true, crdt.Op{Type: crdt.OpSet, Payload: ucMulti(a,
		anytype.TypeId+"."+anytype.FieldType, a.NewString(ucTypeId), ucTypeId+"."+ucPropS, a.NewString("t"))}))
}

func (f *defRebuild) value(obj string) string {
	return f.d.rawRow(obj).GetString(ucTypeId, ucPropS)
}

// probe puts a wipe probe over the database of a store that has not
// started any work yet.
func (f *defRebuild) probe() *wipeProbeDB {
	p := &wipeProbeDB{DB: f.d.st.db}
	f.d.st.db = p
	return p
}

// typeWiped reports the wipe of the type's collections among dropped.
func typeWiped(dropped []string) bool {
	return slices.Contains(dropped, ucTypeId+"_"+typetype.ShortIdsDataset)
}

func (f *defRebuild) markStale(ids ...string) {
	require.NoError(f.t, crdt.MarkSnapshotRowsStale(f.d.ctx, f.d.db, ucSpaceId, ids))
}

// listed returns the definition rebuilds the space row holds in flight.
func (f *defRebuild) listed() []string {
	meta, err := f.d.db.Collection(f.d.ctx, crdt.MetaCollectionName)
	require.NoError(f.t, err)
	ids, err := crdt.LoadRebuildingDefinitions(f.d.ctx, meta, ucSpaceId)
	require.NoError(f.t, err)
	return ids
}

// checkFrozenView checks that readers of the type see the definitions it
// held before the wipe. It never stops the test: it runs inside a load.
func (f *defRebuild) checkFrozenView() {
	f.t.Helper()
	reg := f.d.st.reg
	assert.True(f.t, reg.IsFrozen(ucTypeId))
	props, ok := reg.PropsOf(ucTypeId)
	assert.True(f.t, ok)
	assert.Len(f.t, props, 1)
	known, err := reg.KnownShortId(f.d.ctx, ucTypeId, crdt.DeriveRecordId(f.def.ch.ChangeId))
	assert.NoError(f.t, err)
	assert.True(f.t, known)
	latest, err := reg.LatestShortId(f.d.ctx, ucTypeId)
	assert.NoError(f.t, err)
	assert.Equal(f.t, crdt.DeriveRecordId(f.def.ch.ChangeId), latest)
}

// A stale type rebuilds on its load. What reaches an object of that type
// while the type's collections are wiped keeps the object's value: a change
// arriving, or the object's own rebuild.
func TestDefinitionRebuild_ObjectKeepsItsValueAcrossTheWipe(t *testing.T) {
	for name, rebuildObject := range map[string]bool{"inbound change": false, "rebuild of the object": true} {
		t.Run(name, func(t *testing.T) {
			f := newDefRebuild(t)
			d := f.d
			d.deliver(f.typ)
			d.deliver(f.def)
			stale := []string{ucTypeId}
			if rebuildObject {
				d.deliver(f.create)
				stale = append(stale, f.obj)
			}
			d.restart()
			f.markStale(stale...)
			fired := false
			f.probe().onWipe(func(dropped []string) {
				if fired || !typeWiped(dropped) {
					return
				}
				fired = true
				f.checkFrozenView()
				if rebuildObject {
					d.get(f.obj)
				} else {
					d.deliver(f.create)
				}
				assert.Empty(t, countDetached(t, d.ctx, d.st), "nothing parks for a rebuilding type")
				assert.Equal(t, "t", f.value(f.obj))
			})
			d.get(ucTypeId)
			require.True(t, fired)
			assert.False(t, d.st.reg.IsFrozen(ucTypeId))
			assert.Empty(t, f.listed())
			d.drain()
			assert.Equal(t, "t", f.value(f.obj))
			assert.Empty(t, d.rejKeys(f.obj))

			d.restart()
			d.get(f.obj)
			assert.Equal(t, "t", f.value(f.obj))
		})
	}
}

// A change that arrives right before the wipe applies against the type's
// collections.
func TestDefinitionRebuild_ChangeArrivingBeforeTheWipeApplies(t *testing.T) {
	f := newDefRebuild(t)
	d := f.d
	d.deliver(f.typ)
	d.deliver(f.def)
	d.restart()
	f.markStale(ucTypeId)
	fired := false
	f.probe().onOpen(func(name string) {
		if fired || name != ucTypeId+"_"+typetype.DatasetPropertyDefs || !d.st.gaps.Has(ucTypeId) {
			return
		}
		fired = true
		d.deliver(f.create)
	})
	d.get(ucTypeId)
	require.True(t, fired)
	d.drain()
	assert.Equal(t, "t", f.value(f.obj))
}

// An upgrade makes every row stale: a sweep loads the types and then the
// objects while a user opens the objects in another order.
func TestDefinitionRebuild_SweepMeetsUserOpens(t *testing.T) {
	const nTypes, perType, rounds = 20, 10, 4
	a := &anyenc.Arena{}
	d := newUCDev(t, "d", nil)
	var typeIds, objs []string
	objType := map[string]string{}
	for i := range nTypes {
		tid := fmt.Sprintf("swT%02d", i)
		tr, df := ucTypeRow(tid), ucPropDef(ucPropS, "ps", "")
		tr.ChangeId, tr.Timestamp = tid+"/type", 1_700_000_001
		df.ChangeId, df.Timestamp = tid+"/def", 1_700_000_002
		d.deliver(ucStep{tree: tid, ch: tr})
		d.deliver(ucStep{tree: tid, ch: df})
		typeIds = append(typeIds, tid)
		for k := range perType {
			o := fmt.Sprintf("swO%02d_%02d", i, k)
			c := ucRow(o, ucPair(tid, df.ChangeId), true, crdt.Op{Type: crdt.OpSet, Payload: ucMulti(a,
				anytype.TypeId+"."+anytype.FieldType, a.NewString(tid), tid+"."+ucPropS, a.NewString("t"))})
			c.ChangeId, c.Timestamp = o+"/create", 1_700_000_003
			d.deliver(ucStep{tree: o, ch: c})
			require.Equal(t, "t", d.rawRow(o).GetString(tid, ucPropS))
			objs = append(objs, o)
			objType[o] = tid
		}
	}
	for r := range rounds {
		d.restart()
		require.NoError(t, crdt.MarkSnapshotRowsStale(d.ctx, d.db, ucSpaceId, slices.Concat(typeIds, objs)))
		func() {
			done := make(chan struct{})
			go func() {
				defer close(done)
				for _, id := range slices.Concat(typeIds, objs) {
					_, _ = d.st.Get(d.ctx, id)
				}
			}()
			defer func() { <-done }()
			order := slices.Clone(objs)
			rand.New(rand.NewPCG(uint64(r), 0)).Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
			for _, id := range order {
				d.get(id)
			}
		}()
		d.drain()
		lost := 0
		for _, o := range objs {
			if d.rawRow(o).GetString(objType[o], ucPropS) != "t" {
				lost++
			}
		}
		assert.Zerof(t, lost, "round %d: objects that lost the value", r)
	}
}

// A local write is validated against the type's properties and stamped
// with its latest shortId: at no moment of a rebuild does the registry know
// the properties without a shortId.
func TestDefinitionRebuild_PropertiesAreNeverKnownWithoutAShortId(t *testing.T) {
	f := newDefRebuild(t)
	d := f.d
	p := f.probe()
	d.deliver(f.typ)
	d.deliver(f.def)
	var seen, bad atomic.Int32
	p.onOpen(func(name string) {
		if !d.st.gaps.Has(ucTypeId) || !strings.HasPrefix(name, ucTypeId+"_") {
			return
		}
		seen.Add(1)
		_, known := d.st.reg.PropsOf(ucTypeId)
		short, _ := d.st.reg.LatestShortId(context.Background(), ucTypeId)
		if known && short == "" {
			bad.Add(1)
		}
	})
	d.reindex(ucTypeId)
	require.NotZero(t, seen.Load())
	assert.Zero(t, bad.Load())
}

// A drain pass holds a parked create whose definition has landed and waits
// for the object's tree lock. The type rebuilds meanwhile, and the pass
// goes on once the type's collections are wiped.
func TestDefinitionRebuild_DrainPassRunningAcrossTheWipeApplies(t *testing.T) {
	for name, rebuild := range map[string]bool{"no rebuild": false, "type wiped": true} {
		t.Run(name, func(t *testing.T) {
			f := newDefRebuild(t)
			d := f.d
			p := f.probe()
			d.deliver(f.typ)
			d.deliver(f.create)
			require.Len(t, countDetached(t, d.ctx, d.st), 1)
			tree := d.sp.tree(f.obj)
			tree.Lock()
			locked := true
			unlock := func() {
				if locked {
					locked = false
					tree.Unlock()
				}
			}
			defer unlock()
			d.deliver(f.def) // wakes the drainer, whose pass stops at the tree lock
			require.Eventually(t, func() bool {
				if d.st.drainMu.TryLock() {
					d.st.drainMu.Unlock()
					return false
				}
				return true
			}, 10*time.Second, time.Millisecond)
			require.Len(t, countDetached(t, d.ctx, d.st), 1)
			if rebuild {
				fired := false
				p.onWipe(func(dropped []string) {
					if fired || !typeWiped(dropped) {
						return
					}
					fired = true
					f.checkFrozenView()
					unlock()
					assert.Eventually(t, func() bool {
						n, err := parkedCount(d.ctx, d.st)
						return err == nil && n == 0
					}, 10*time.Second, 10*time.Millisecond)
				})
				d.reindex(ucTypeId)
				require.True(t, fired)
			} else {
				unlock()
			}
			d.drain()
			assert.Equal(t, "t", f.value(f.obj))
			assert.Empty(t, countDetached(t, d.ctx, d.st))
			assert.Empty(t, d.rejKeys(f.obj))
		})
	}
}

// Store.Reindex rewinds a definition twice: once itself and once on the
// load that rebuilds it. A change arriving after the wipe applies.
func TestDefinitionRebuild_ForcedReindexServesTheFrozenView(t *testing.T) {
	f := newDefRebuild(t)
	d := f.d
	p := f.probe()
	d.deliver(f.typ)
	d.deliver(f.def)
	fired := false
	p.onWipe(func(dropped []string) {
		if fired || !typeWiped(dropped) {
			return
		}
		fired = true
		f.checkFrozenView()
		assert.Equal(t, []string{ucTypeId}, f.listed())
		d.deliver(f.create)
		assert.Empty(t, countDetached(t, d.ctx, d.st))
	})
	d.reindex(ucTypeId)
	require.True(t, fired)
	assert.False(t, d.st.reg.IsFrozen(ucTypeId))
	assert.Empty(t, f.listed())
	d.drain()
	assert.Equal(t, "t", f.value(f.obj))
	assert.Empty(t, d.rejKeys(f.obj))
}

// A rebuild that fails after the wipe leaves the type frozen: its readers
// keep the definitions it held until a later load finishes the rebuild.
func TestDefinitionRebuild_FailedRebuildStaysFrozenUntilItFinishes(t *testing.T) {
	f := newDefRebuild(t)
	d := f.d
	d.deliver(f.typ)
	d.deliver(f.def)
	d.deliver(f.create)
	d.restart()
	f.markStale(ucTypeId)
	p := f.probe()
	p.onWipe(func(dropped []string) {
		if typeWiped(dropped) {
			p.failWrites(errors.New("disk full"))
		}
	})
	_, err := d.st.Get(d.ctx, ucTypeId)
	require.ErrorContains(t, err, "disk full")
	p.failWrites(nil)

	f.checkFrozenView()
	assert.Equal(t, []string{ucTypeId}, f.listed())
	other := f.createOf(ucObjs[1])
	d.deliver(other)
	assert.Equal(t, "t", f.value(ucObjs[1]))
	assert.Empty(t, countDetached(t, d.ctx, d.st))

	d.get(ucTypeId)
	assert.False(t, d.st.reg.IsFrozen(ucTypeId))
	assert.Empty(t, f.listed())
	props, ok := d.st.reg.PropsOf(ucTypeId)
	require.True(t, ok)
	assert.Len(t, props, 1)
	assert.Equal(t, "t", f.value(f.obj))
}

// A rebuild cut by a restart after the wipe has no frozen view. The next
// open holds the index worker off the type, orders it first in the sweep,
// and finishes it before anything else loads.
func TestDefinitionRebuild_ResumesAfterARestart(t *testing.T) {
	f := newDefRebuild(t)
	d := f.d
	d.deliver(f.typ)
	d.deliver(f.def)
	d.deliver(f.create)
	d.restart()
	f.markStale(ucTypeId)
	p := f.probe()
	p.onWipe(func(dropped []string) {
		if typeWiped(dropped) {
			p.failWrites(errors.New("power cut"))
		}
	})
	_, err := d.st.Get(d.ctx, ucTypeId)
	require.Error(t, err)

	d.restart()
	require.Equal(t, []string{ucTypeId}, f.listed())
	assert.True(t, d.st.definitionRebuilding(ucTypeId))
	assert.True(t, d.st.indexSyncHeld(ucTypeId))
	assert.Equal(t, []string{ucTypeId, f.obj}, d.st.orderDefinitionsFirst(d.ctx, []string{f.obj, ucTypeId}))

	d.st.ResumePendingDefinitions(d.ctx)
	assert.Empty(t, f.listed())
	assert.False(t, d.st.definitionRebuilding(ucTypeId))
	assert.False(t, d.st.indexSyncHeld(ucTypeId))
	props, ok := d.st.reg.PropsOf(ucTypeId)
	require.True(t, ok)
	assert.Len(t, props, 1)

	d.deliver(f.createOf(ucObjs[1]))
	assert.Equal(t, "t", f.value(ucObjs[1]))
	assert.Equal(t, "t", f.value(f.obj))
	assert.Empty(t, countDetached(t, d.ctx, d.st))
}

// What the next open does with a listed rebuild that needs no replay, and
// with one it cannot finish.
func TestResumePendingDefinitions(t *testing.T) {
	list := func(t *testing.T, f *defRebuild, id string) {
		t.Helper()
		meta, err := f.d.db.Collection(f.d.ctx, crdt.MetaCollectionName)
		require.NoError(t, err)
		require.NoError(t, crdt.AddRebuildingDefinition(f.d.ctx, meta, ucSpaceId, id))
	}

	t.Run("finished by another run", func(t *testing.T) {
		f := newDefRebuild(t)
		d := f.d
		d.deliver(f.typ)
		d.deliver(f.def)
		list(t, f, ucTypeId)
		d.restart()
		require.True(t, d.st.indexSyncHeld(ucTypeId))
		d.st.ResumePendingDefinitions(d.ctx)
		assert.Empty(t, f.listed())
		assert.False(t, d.st.definitionRebuilding(ucTypeId))
		assert.False(t, d.st.indexSyncHeld(ucTypeId))
	})

	t.Run("deleted object", func(t *testing.T) {
		f := newDefRebuild(t)
		d := f.d
		d.deliver(f.typ)
		list(t, f, ucTypeId)
		d.sp.mu.Lock()
		d.sp.deleted[ucTypeId] = true
		d.sp.mu.Unlock()
		d.restart()
		d.st.ResumePendingDefinitions(d.ctx)
		assert.Empty(t, f.listed())
		assert.False(t, d.st.indexSyncHeld(ucTypeId))
	})

	t.Run("load fails", func(t *testing.T) {
		f := newDefRebuild(t)
		d := f.d
		d.deliver(f.typ)
		list(t, f, "absentTree")
		d.restart()
		d.st.ResumePendingDefinitions(d.ctx)
		assert.Equal(t, []string{"absentTree"}, f.listed())
		assert.True(t, d.st.definitionRebuilding("absentTree"))
		assert.True(t, d.st.indexSyncHeld("absentTree"))
		assert.Equal(t, []string{"absentTree", f.obj},
			d.st.orderDefinitionsFirst(d.ctx, []string{f.obj, "absentTree"}))
	})

	t.Run("purged object", func(t *testing.T) {
		f := newDefRebuild(t)
		d := f.d
		d.deliver(f.typ)
		d.deliver(f.def)
		list(t, f, ucTypeId)
		d.restart()
		require.NoError(t, d.st.PurgeObjects(d.ctx, []string{ucTypeId}))
		assert.Empty(t, f.listed())
		assert.False(t, d.st.definitionRebuilding(ucTypeId))
	})
}

// A purge of a frozen type ends the frozen view before the catalog and the
// drainer read the type again.
func TestDefinitionRebuild_PurgeEndsTheFrozenView(t *testing.T) {
	f := newDefRebuild(t)
	d := f.d
	d.deliver(f.typ)
	d.deliver(f.def)
	require.NoError(t, d.st.freezeDefinition(d.ctx, ucTypeId))
	d.st.setDefinitionRebuilding(ucTypeId)
	_, err := d.st.purgeAndDrop(d.ctx, ucTypeId)
	require.NoError(t, err)
	assert.False(t, d.st.reg.IsFrozen(ucTypeId))
	_, frozen := d.st.frozenPartsOf(ucTypeId)
	assert.False(t, frozen)
	assert.False(t, d.st.definitionRebuilding(ucTypeId))
	_, known := d.st.reg.PropsOf(ucTypeId)
	assert.False(t, known)
}

// An object rebuilt while its type is wiped keeps a local-scope value: the
// capture resolves the property's scope through the frozen view.
func TestDefinitionRebuild_ObjectRebuiltDuringTheWipeKeepsLocalValues(t *testing.T) {
	f := newDefRebuild(t)
	d := f.d
	d.deliver(f.typ)
	d.deliver(f.def)
	d.deliver(defRebuildStep(ucTypeId, "defLocal", 4, ucPropDef(ucPropL, "pl", "local")))
	d.deliver(f.create)
	d.localSet(f.obj, ucTypeId, ucPropL, "mine")
	require.Equal(t, "mine", d.rawRow(f.obj).GetString(ucTypeId, ucPropL))
	d.restart()
	f.markStale(ucTypeId, f.obj)
	fired := false
	f.probe().onWipe(func(dropped []string) {
		if fired || !typeWiped(dropped) {
			return
		}
		fired = true
		d.get(f.obj)
	})
	d.get(ucTypeId)
	require.True(t, fired)
	assert.Equal(t, "mine", d.rawRow(f.obj).GetString(ucTypeId, ucPropL))
	assert.Equal(t, "t", f.value(f.obj))
}

// A type's own row holds a value of a property the type defines. Its
// rebuild validates the value against the definitions it replays, so the
// value lands without parking.
func TestDefinitionRebuild_TypeKeepsItsOwnPropertyValue(t *testing.T) {
	f := newDefRebuild(t)
	d := f.d
	a := &anyenc.Arena{}
	d.deliver(f.typ)
	d.deliver(f.def)
	d.deliver(defRebuildStep(ucTypeId, "self", 4, ucRow(ucTypeId, ucPair(ucTypeId, f.def.ch.ChangeId), false,
		crdt.Op{Type: crdt.OpSet, Payload: ucMulti(a, ucTypeId+"."+ucPropS, a.NewString("own"))})))
	require.Equal(t, "own", f.value(ucTypeId))
	d.restart()
	f.markStale(ucTypeId)
	wiped := false
	f.probe().onWipe(func(dropped []string) {
		if typeWiped(dropped) {
			wiped = true
			f.checkFrozenView()
			// The rebuilding type reads its own collections, wiped now.
			_, ok := d.st.reg.Own(ucTypeId).PropsOf(ucTypeId)
			assert.False(t, ok)
		}
	})
	d.get(ucTypeId)
	require.True(t, wiped)
	assert.Equal(t, "own", f.value(ucTypeId))
	assert.Empty(t, countDetached(t, d.ctx, d.st))
	assert.Empty(t, d.rejKeys(ucTypeId))
}

// A frozen type keeps its compiled datasets: other objects go on applying
// to them, while the type's changes to its own datasets are held against
// the definitions its rebuild has replayed.
func TestDefinitionRebuild_FrozenTypeKeepsItsDatasets(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "defs.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	seedTypeObject(t, ctx, db, "spaceA", catTypeId)
	seedDatasetDefs(t, ctx, db, catTypeId, "notes", "a")
	store := NewStore(StoreConfig{DB: db, SpaceId: "spaceA"})
	t.Cleanup(func() { _ = store.Close() })
	notes := types.CollectionName(catTypeId, "notes")

	gateOf := func(objectId string) object.ApplyGate {
		regs, _, err := store.buildRegsFor(objectId)
		require.NoError(t, err)
		ctrl, err := crdt.NewController(ctx, objectId, db, regs...)
		require.NoError(t, err)
		return store.gateFor(objectId, ctrl)
	}
	parks := func(gate object.ApplyGate, objectId string) bool {
		ch := gateChange("notes-v1")
		ch.ObjectId, ch.Dataset = objectId, notes
		verdict, err := gate(ctx, ch, []byte("payload"))
		require.NoError(t, err)
		return verdict.Park
	}
	own, other := gateOf(catTypeId), gateOf("obj-X")
	require.False(t, parks(own, catTypeId))

	require.NoError(t, store.freezeDefinition(ctx, catTypeId))
	assert.True(t, parks(own, catTypeId), "the rebuild has replayed no definition yet")
	assert.False(t, parks(other, "obj-X"), "another object applies against the kept definitions")
	store.refreshType(ctx, catTypeId)
	assert.False(t, parks(own, catTypeId), "the replayed definitions are those the controller was built with")

	// The rebuild has wiped the definitions; the replay has not landed them.
	require.NoError(t, store.dropCollectionByName(ctx, catTypeId+"_"+typetype.DatasetDefs))
	store.refreshType(ctx, catTypeId)
	assert.True(t, parks(own, catTypeId))
	assert.False(t, parks(other, "obj-X"))
	_, known := store.RuntimeDataset(notes)
	assert.True(t, known, "the catalog keeps a frozen type")
	defs, err := store.DatasetDefs(ctx, catTypeId)
	require.NoError(t, err)
	assert.Len(t, defs, 1)
	parts, err := store.TypeParts(ctx, catTypeId)
	require.NoError(t, err)
	require.NotNil(t, parts)
	assert.Len(t, parts.Datasets, 1)

	store.setDefinitionRebuilding(catTypeId)
	store.finishDefinitionRebuild(ctx, catTypeId)
	assert.False(t, store.reg.IsFrozen(catTypeId))
	_, known = store.RuntimeDataset(notes)
	assert.False(t, known, "the catalog follows the collections once the rebuild ends")
	defs, err = store.DatasetDefs(ctx, catTypeId)
	require.NoError(t, err)
	assert.Empty(t, defs)
}

// A collection cut mid-rebuild has no row at the next open. It keeps the
// parent its members were finalized with, so they are not rewritten.
func TestDefinitionRebuild_CutCollectionKeepsItsParentAtTheNextOpen(t *testing.T) {
	const parent, coll, member = "cpParent", "cpChild", "cpMember"
	d := newUCDev(t, "d", nil)
	d.deliver(ucStep{tree: parent, ch: cpCollectionCreateChange(parent, "")})
	d.deliver(ucStep{tree: coll, ch: cpCollectionCreateChange(coll, parent)})
	d.deliver(ucStep{tree: member, ch: cpMemberCreateChange(member, coll)})
	memberOf := func() []string {
		got := cpRowStrings(d.rawRow(member), anytype.TypeId, anytype.FieldCollections)
		slices.Sort(got)
		return got
	}
	require.Equal(t, []string{coll, parent}, memberOf())

	// The rebuild stops after its wipe.
	obj, err := d.st.Get(d.ctx, coll)
	require.NoError(t, err)
	def, err := d.st.rewindForReindex(d.ctx, obj.Controller(), nil)
	require.NoError(t, err)
	require.True(t, def.listed)
	err = d.st.wipeForReindex(d.ctx, coll, obj.Controller())
	require.NoError(t, err)
	require.Nil(t, d.rawRow(coll))

	d.restart()
	assert.Equal(t, parent, d.st.CollectionParent(coll))
	assert.Equal(t, []string{coll, parent}, memberOf())

	d.st.ResumePendingDefinitions(d.ctx)
	require.NotNil(t, d.rawRow(coll))
	assert.Equal(t, parent, d.st.CollectionParent(coll))
	assert.Equal(t, []string{coll, parent}, memberOf())
	assert.False(t, d.st.definitionRebuilding(coll))
}

// A tree deleted while Reindex rewinds its object leaves nothing for the
// sweep to try again.
func TestReindex_DeletedTreeIsNotQueuedForTheSweep(t *testing.T) {
	f := newDefRebuild(t)
	d := f.d
	d.deliver(f.typ)
	d.deliver(f.def)
	d.deliver(f.create)
	d.restart()
	p := f.probe()
	d.get(f.obj)
	sweepStarted := func() bool {
		d.st.sweepMu.Lock()
		defer d.st.sweepMu.Unlock()
		return d.st.sweepCtx != nil
	}
	require.False(t, sweepStarted())
	p.onWrite(func() {
		d.sp.mu.Lock()
		d.sp.deleted[f.obj] = true
		d.sp.mu.Unlock()
	})
	err := d.st.Reindex(d.ctx, f.obj)
	require.ErrorIs(t, err, spacestorage.ErrTreeStorageAlreadyDeleted)
	assert.False(t, sweepStarted())
}

// A task that ends with no failure reported keeps a retry that waits for
// its delay: the rebuild it retries can still be pending.
func TestSweep_EndedTaskKeepsAWaitingRetry(t *testing.T) {
	setSweepRetry(t, time.Hour, time.Hour)
	d := newUCDev(t, "d", nil)
	d.st.sweepMu.Lock()
	started := d.st.ensureSweepContextLocked()
	d.st.sweepMu.Unlock()
	require.True(t, started)
	d.st.sweepTaskEnded("obj", true, 0)
	d.st.sweepTaskEnded("obj", false, 0)
	d.st.sweepMu.Lock()
	_, waiting := d.st.sweepRetries["obj"]
	d.st.sweepMu.Unlock()
	assert.True(t, waiting)
}

// setSweepRetry shortens the sweep's retry delays for a test.
func setSweepRetry(t *testing.T, base, limit time.Duration) {
	oldBase, oldMax := reindexSweepRetryBase, reindexSweepRetryMax
	reindexSweepRetryBase, reindexSweepRetryMax = base, limit
	t.Cleanup(func() { reindexSweepRetryBase, reindexSweepRetryMax = oldBase, oldMax })
}

// realType writes a type object with one property definition through a
// real space and returns its id.
func realType(t *testing.T, env *loadEnv) string {
	t.Helper()
	s := env.openTypes(t, "sdk", nil)
	obj, err := s.st.Create(env.ctx, CreateOpts{ChangeType: ltChangeType})
	require.NoError(t, err)
	for _, ch := range []crdt.Change{ucTypeRow(obj.Id()), ucPropDef(ucPropS, "ps", "")} {
		res, err := obj.LocalWrite(env.ctx, ch)
		require.NoError(t, err)
		require.Empty(t, res.Rejections)
	}
	props, ok := s.st.reg.PropsOf(obj.Id())
	require.True(t, ok)
	require.Len(t, props, 1)
	s.close()
	return obj.Id()
}

// failAfterTypeWipe makes every write fail once typeId's collections are
// wiped.
func failAfterTypeWipe(s *loadSession, typeId string) *wipeProbeDB {
	p := &wipeProbeDB{DB: s.st.db}
	p.onWipe(func(dropped []string) {
		if slices.Contains(dropped, typeId+"_"+typetype.ShortIdsDataset) {
			p.failWrites(errors.New("disk full"))
		}
	})
	s.st.db = p
	return p
}

// A retry that fails before it reaches the tree is retried as well.
func TestDefinitionRebuild_SweepRetriesAFailedControllerOpen(t *testing.T) {
	setSweepRetry(t, 10*time.Millisecond, 40*time.Millisecond)
	env := newLoadEnv(t, "d")
	typeId := realType(t, env)

	s := env.openTypes(t, "sdk", nil)
	require.NoError(t, crdt.MarkSnapshotRowsStale(env.ctx, s.db, env.spaceId, []string{typeId}))
	p := failAfterTypeWipe(s, typeId)
	// Armed before the first load fails: its retry can start at once.
	var opens atomic.Int32
	p.failCollections(func(name string) error {
		if name == crdt.MetaCollectionName && s.st.reg.IsFrozen(typeId) && opens.Add(1) <= 3 {
			return errors.New("storage busy")
		}
		return nil
	})
	_, err := s.st.Get(env.ctx, typeId)
	require.ErrorContains(t, err, "disk full")
	require.True(t, s.st.reg.IsFrozen(typeId))
	p.failWrites(nil)
	require.Eventually(t, func() bool { return !s.st.reg.IsFrozen(typeId) }, 10*time.Second, 5*time.Millisecond)
	assert.Greater(t, opens.Load(), int32(3), "the controller opens failed first")
	assert.Empty(t, listedRebuilds(t, s))
}

// RetrySweepNow runs a rebuild that waits for its delay at once.
func TestSweep_RetrySweepNowEndsTheDelay(t *testing.T) {
	setSweepRetry(t, time.Hour, time.Hour)
	env := newLoadEnv(t, "d")
	typeId := realType(t, env)

	s := env.openTypes(t, "sdk", nil)
	require.NoError(t, crdt.MarkSnapshotRowsStale(env.ctx, s.db, env.spaceId, []string{typeId}))
	p := failAfterTypeWipe(s, typeId)
	var busy atomic.Bool
	busy.Store(true)
	p.failCollections(func(name string) error {
		if name == crdt.MetaCollectionName && s.st.reg.IsFrozen(typeId) && busy.Load() {
			return errors.New("storage busy")
		}
		return nil
	})
	_, err := s.st.Get(env.ctx, typeId)
	require.ErrorContains(t, err, "disk full")
	p.failWrites(nil)
	waiting := func() bool {
		s.st.sweepMu.Lock()
		defer s.st.sweepMu.Unlock()
		r := s.st.sweepRetries[typeId]
		return r != nil && r.timer != nil
	}
	require.Eventually(t, waiting, 10*time.Second, 5*time.Millisecond, "the failed rebuild waits for its delay")
	busy.Store(false)
	require.True(t, s.st.reg.IsFrozen(typeId))

	s.st.RetrySweepNow()
	require.Eventually(t, func() bool { return !s.st.reg.IsFrozen(typeId) }, 10*time.Second, 5*time.Millisecond)
}

// A rebuild that was running when RetrySweepNow came and then failed
// waits the first delay, not the one its earlier failures earned.
func TestSweep_RetrySweepNowOvertakesARunningRebuild(t *testing.T) {
	setSweepRetry(t, time.Hour, time.Hour)
	d := newUCDev(t, "d", nil)
	d.st.sweepMu.Lock()
	require.True(t, d.st.ensureSweepContextLocked())
	d.st.sweepRetries = map[string]*sweepRetry{"obj": {failures: 9}}
	d.st.sweepMu.Unlock()

	kick := d.st.sweepKick()
	d.st.RetrySweepNow()
	d.st.sweepTaskEnded("obj", true, kick)
	d.st.sweepMu.Lock()
	assert.Equal(t, 1, d.st.sweepRetries["obj"].failures)
	d.st.sweepMu.Unlock()

	d.st.sweepTaskEnded("obj", true, d.st.sweepKick())
	d.st.sweepMu.Lock()
	assert.Equal(t, 2, d.st.sweepRetries["obj"].failures)
	d.st.sweepRetries["obj"].timer.Stop()
	d.st.sweepMu.Unlock()
}

func listedRebuilds(t *testing.T, s *loadSession) []string {
	t.Helper()
	meta, err := s.db.Collection(s.env.ctx, crdt.MetaCollectionName)
	require.NoError(t, err)
	ids, err := crdt.LoadRebuildingDefinitions(s.env.ctx, meta, s.env.spaceId)
	require.NoError(t, err)
	return ids
}

// The sweep runs a failed rebuild again, with a growing delay, until it
// finishes: a type does not stay frozen for want of a load.
func TestDefinitionRebuild_SweepRetriesAFailedRebuild(t *testing.T) {
	setSweepRetry(t, 10*time.Millisecond, 40*time.Millisecond)
	env := newLoadEnv(t, "d")
	typeId := realType(t, env)

	s := env.openTypes(t, "sdk", nil)
	require.NoError(t, crdt.MarkSnapshotRowsStale(env.ctx, s.db, env.spaceId, []string{typeId}))
	p := failAfterTypeWipe(s, typeId)
	_, err := s.st.Get(env.ctx, typeId)
	require.ErrorContains(t, err, "disk full")
	require.True(t, s.st.reg.IsFrozen(typeId))
	require.Equal(t, []string{typeId}, listedRebuilds(t, s))

	failures := func() int {
		s.st.sweepMu.Lock()
		defer s.st.sweepMu.Unlock()
		if r := s.st.sweepRetries[typeId]; r != nil {
			return r.failures
		}
		return 0
	}
	require.Eventually(t, func() bool { return failures() >= 3 }, 10*time.Second, 5*time.Millisecond,
		"the sweep retries while the rebuild fails")
	props, ok := s.st.reg.PropsOf(typeId)
	assert.True(t, ok, "readers keep the frozen view meanwhile")
	assert.Len(t, props, 1)

	p.failWrites(nil)
	require.Eventually(t, func() bool { return !s.st.reg.IsFrozen(typeId) }, 10*time.Second, 5*time.Millisecond)
	assert.Empty(t, listedRebuilds(t, s))
	props, ok = s.st.reg.PropsOf(typeId)
	assert.True(t, ok)
	assert.Len(t, props, 1)
	require.Eventually(t, func() bool { return failures() == 0 }, 10*time.Second, 5*time.Millisecond)
}

// A store that closes drops its frozen views and pending retries; the next
// open finishes the rebuild through a real load.
func TestDefinitionRebuild_NextOpenFinishesACutRebuild(t *testing.T) {
	setSweepRetry(t, time.Hour, time.Hour)
	env := newLoadEnv(t, "d")
	typeId := realType(t, env)

	s := env.openTypes(t, "sdk", nil)
	require.NoError(t, crdt.MarkSnapshotRowsStale(env.ctx, s.db, env.spaceId, []string{typeId}))
	failAfterTypeWipe(s, typeId)
	_, err := s.st.Get(env.ctx, typeId)
	require.ErrorContains(t, err, "disk full")
	reg := s.st.reg
	s.close()
	assert.False(t, reg.IsFrozen(typeId))

	s = env.openTypes(t, "sdk", nil)
	require.Equal(t, []string{typeId}, listedRebuilds(t, s))
	_, known := s.st.reg.PropsOf(typeId)
	require.False(t, known, "the wiped collections are all the next open has")
	s.st.ResumePendingDefinitions(env.ctx)
	assert.Empty(t, listedRebuilds(t, s))
	props, ok := s.st.reg.PropsOf(typeId)
	require.True(t, ok)
	assert.Len(t, props, 1)
	obj, err := s.st.Get(env.ctx, typeId)
	require.NoError(t, err)
	assert.False(t, obj.Controller().ReindexPending())
}

// Another run finished a listed definition, and its load at the resume
// fails. The next load of it finds nothing to rebuild and unlists it.
func TestDefinitionRebuild_ListedDefinitionSettlesAtItsNextLoad(t *testing.T) {
	setSweepRetry(t, time.Hour, time.Hour)
	env := newLoadEnv(t, "d")
	typeId := realType(t, env)

	s := env.openTypes(t, "sdk", nil)
	meta, err := s.db.Collection(env.ctx, crdt.MetaCollectionName)
	require.NoError(t, err)
	require.NoError(t, crdt.AddRebuildingDefinition(env.ctx, meta, env.spaceId, typeId))
	s.close()

	s = env.openTypes(t, "sdk", nil)
	fail := errors.New("storage busy")
	failTreeOpens(s, func() error { return fail })
	s.st.ResumePendingDefinitions(env.ctx)
	require.Equal(t, []string{typeId}, listedRebuilds(t, s))
	require.True(t, s.st.indexSyncHeld(typeId))

	fail = nil
	_, err = s.st.Get(env.ctx, typeId)
	require.NoError(t, err)
	assert.Empty(t, listedRebuilds(t, s))
	assert.False(t, s.st.definitionRebuilding(typeId))
	assert.False(t, s.st.indexSyncHeld(typeId))
}

// failTreeOpens makes the store's tree opens fail with what fail returns,
// and run when it returns nil.
func failTreeOpens(s *loadSession, fail func() error) {
	s.st.cs = failingTreeSpace{Space: s.st.cs, fail: fail}
}

// A retry that cannot open the tree is retried like one that fails later:
// the type does not stay frozen.
func TestDefinitionRebuild_SweepRetriesAFailedTreeOpen(t *testing.T) {
	setSweepRetry(t, 10*time.Millisecond, 40*time.Millisecond)
	env := newLoadEnv(t, "d")
	typeId := realType(t, env)

	s := env.openTypes(t, "sdk", nil)
	require.NoError(t, crdt.MarkSnapshotRowsStale(env.ctx, s.db, env.spaceId, []string{typeId}))
	// The first open is the load the wipe fails; the next three are retries.
	var opens atomic.Int32
	failTreeOpens(s, func() error {
		if n := opens.Add(1); n > 1 && n <= 4 {
			return errors.New("storage busy")
		}
		return nil
	})
	p := failAfterTypeWipe(s, typeId)
	_, err := s.st.Get(env.ctx, typeId)
	require.ErrorContains(t, err, "disk full")
	require.True(t, s.st.reg.IsFrozen(typeId))

	p.failWrites(nil)
	require.Eventually(t, func() bool { return !s.st.reg.IsFrozen(typeId) }, 10*time.Second, 5*time.Millisecond)
	assert.Greater(t, opens.Load(), int32(4), "the tree opens failed first")
	assert.Empty(t, listedRebuilds(t, s))
}

// A frozen type whose tree turns out deleted has no rebuild to wait for:
// the load that finds it so ends the frozen view.
func TestDefinitionRebuild_DeletedTreeEndsTheFrozenView(t *testing.T) {
	setSweepRetry(t, time.Hour, time.Hour)
	env := newLoadEnv(t, "d")
	typeId := realType(t, env)

	s := env.openTypes(t, "sdk", nil)
	require.NoError(t, crdt.MarkSnapshotRowsStale(env.ctx, s.db, env.spaceId, []string{typeId}))
	var deleted atomic.Bool
	failTreeOpens(s, func() error {
		if deleted.Load() {
			return spacestorage.ErrTreeStorageAlreadyDeleted
		}
		return nil
	})
	failAfterTypeWipe(s, typeId)
	_, err := s.st.Get(env.ctx, typeId)
	require.ErrorContains(t, err, "disk full")
	require.True(t, s.st.reg.IsFrozen(typeId))
	_, frozen := s.st.frozenPartsOf(typeId)
	require.True(t, frozen)

	deleted.Store(true)
	_, err = s.st.Get(env.ctx, typeId)
	require.ErrorIs(t, err, spacestorage.ErrTreeStorageAlreadyDeleted)
	assert.False(t, s.st.reg.IsFrozen(typeId))
	_, frozen = s.st.frozenPartsOf(typeId)
	assert.False(t, frozen, "the captured parts go with the view")
}

func datasetDef(id string, kv ...string) crdt.Change {
	a := &anyenc.Arena{}
	rec := a.NewObject()
	for i := 0; i < len(kv); i += 2 {
		rec.Set(kv[i], a.NewString(kv[i+1]))
	}
	return crdt.Change{
		Dataset: typetype.DatasetDefs, DataVersion: typetype.DatasetDefsHandlerVersion,
		Records: []crdt.RecordChange{{Id: id, Upsert: true, Ops: []crdt.Op{{Type: crdt.OpSet, Payload: rec}}}},
	}
}

func datasetDefStep(id string, seq int64, kv ...string) ucStep {
	return defRebuildStep(ucTypeId, id, seq, datasetDef(id, kv...))
}

// deliverNotes creates the type with a records dataset `notes` of its own,
// holding one string field `title`.
func (f *defRebuild) deliverNotes() {
	f.d.deliver(f.typ)
	f.d.deliver(datasetDefStep("part-notes", 20, "def", "part", "key", "notes"))
	f.d.deliver(datasetDefStep("head-notes", 21, "def", "dataset", "key", "notes", "part", "part-notes",
		"module", types.RecordsModule, "idRule", "user"))
	f.d.deliver(datasetDefStep("field-title", 22, "def", "field", "key", "title", "dataset", "head-notes",
		"kind", "string", "mutableBy", "any"))
}

// note is one field of a record in the type's own dataset `notes`.
type note struct{ rec, field, value string }

// noteStep is a change of the type object setting a field of one of its
// own notes. The title "first" creates the note.
func noteStep(id string, seq int64, n note) ucStep {
	a := &anyenc.Arena{}
	return defRebuildStep(ucTypeId, id, seq, crdt.Change{
		Dataset: types.CollectionName(ucTypeId, "notes"), DataVersion: "notes-v1",
		Records: []crdt.RecordChange{{Id: n.rec, Upsert: n == note{n.rec, "title", "first"},
			Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{n.field}, Payload: a.NewString(n.value)}}}},
	})
}

func (f *defRebuild) noteField(rec, field string) (value string) {
	d := f.d
	_, err := d.st.ReadObjectCollection(d.ctx, ucTypeId, types.CollectionName(ucTypeId, "notes"), func(coll anystore.Collection) error {
		doc, err := coll.FindId(d.ctx, rec)
		if err == nil {
			value = doc.Value().GetString(field)
		}
		return err
	})
	if err != nil {
		return "error: " + err.Error()
	}
	return value
}

// A type hosts records of its own dataset. Its rebuild applies them as it
// replays them, so an edit arriving before the drainer runs lands.
func TestDefinitionRebuild_TypeAppliesItsOwnRecordsInline(t *testing.T) {
	for name, rebuild := range map[string]bool{"no rebuild": false, "rebuild": true} {
		t.Run(name, func(t *testing.T) {
			f := newDefRebuild(t)
			d := f.d
			f.deliverNotes()
			d.deliver(noteStep("n0", 30, note{"rec0", "title", "first"}))
			d.deliver(noteStep("n1", 31, note{"rec1", "title", "first"}))
			d.drain()
			require.Equal(t, "first", f.noteField("rec1", "title"))
			d.restart()
			if rebuild {
				f.markStale(ucTypeId)
			}
			var parked []DetachedRow
			d.drainHeld(func() {
				d.get(ucTypeId)
				parked = countDetached(t, d.ctx, d.st)
				d.deliver(noteStep("edit", 40, note{"rec1", "title", "second"}))
			})
			assert.Empty(t, parked, "the load parks none of the type's own records")
			d.drain()
			assert.Equal(t, "first", f.noteField("rec0", "title"))
			assert.Equal(t, "second", f.noteField("rec1", "title"))
			assert.Empty(t, d.rejKeys(ucTypeId))
			d.restart()
			d.get(ucTypeId)
			assert.Equal(t, "second", f.noteField("rec1", "title"), "after a restart")
		})
	}
}

// A part that declares no dataset is in no catalog entry. A type that is
// being rebuilt still answers with it.
func TestDefinitionRebuild_FrozenTypeKeepsAPartWithoutDatasets(t *testing.T) {
	f := newDefRebuild(t)
	d := f.d
	d.deliver(f.typ)
	d.deliver(datasetDefStep("part-view", 20, "def", "part", "key", "view"))
	parts, err := d.st.TypeParts(d.ctx, ucTypeId)
	require.NoError(t, err)
	require.Len(t, parts.Parts, 1)

	require.NoError(t, d.st.freezeDefinition(d.ctx, ucTypeId))
	require.NoError(t, d.st.dropCollectionByName(d.ctx, ucTypeId+"_"+typetype.DatasetDefs))
	parts, err = d.st.TypeParts(d.ctx, ucTypeId)
	require.NoError(t, err)
	require.NotNil(t, parts)
	assert.Len(t, parts.Parts, 1)

	d.st.forgetDefinitionRebuild(ucTypeId)
	parts, err = d.st.TypeParts(d.ctx, ucTypeId)
	require.NoError(t, err)
	assert.Nil(t, parts)
}

// The load that rebuilds a type also brings a new field of its dataset. A
// record written after the field parks, as it does without a rebuild: the
// controller was built without the field. The edits that arrive before
// the drainer runs follow it in order.
func TestDefinitionRebuild_TypeParksOwnRecordsOfChangedDefinitions(t *testing.T) {
	for name, rebuild := range map[string]bool{"no rebuild": false, "rebuild": true} {
		t.Run(name, func(t *testing.T) {
			f := newDefRebuild(t)
			d := f.d
			f.deliverNotes()
			d.deliver(noteStep("n0", 30, note{"rec0", "title", "first"}))
			d.drain()
			require.Equal(t, "first", f.noteField("rec0", "title"))
			d.restart()
			if rebuild {
				f.markStale(ucTypeId)
			}
			d.put(datasetDefStep("field-extra", 31, "def", "field", "key", "extra", "dataset", "head-notes",
				"kind", "string", "mutableBy", "any"))
			d.put(noteStep("n1", 32, note{"rec1", "title", "first"}))
			d.put(noteStep("x1", 33, note{"rec1", "extra", "new"}))
			d.drainHeld(func() {
				d.get(ucTypeId)
				d.deliver(noteStep("e0", 40, note{"rec0", "title", "second"}))
				d.deliver(noteStep("e1", 41, note{"rec1", "title", "second"}))
			})
			d.drain()
			d.drain()
			assert.Equal(t, "second", f.noteField("rec0", "title"))
			assert.Equal(t, "second", f.noteField("rec1", "title"))
			assert.Equal(t, "new", f.noteField("rec1", "extra"))
			assert.Empty(t, countDetached(t, d.ctx, d.st))
			assert.Empty(t, d.rejKeys(ucTypeId))
		})
	}
}

// A new definition and the type's own value for it arrive with the load
// that rebuilds the type. Only the type's own view of the registry knows
// the definition while the rebuild runs.
func TestDefinitionRebuild_TypeAppliesItsOwnValueOfANewDefinition(t *testing.T) {
	f := newDefRebuild(t)
	d := f.d
	a := &anyenc.Arena{}
	d.deliver(f.typ)
	d.deliver(f.def)
	d.restart()
	f.markStale(ucTypeId)
	def2 := defRebuildStep(ucTypeId, "def2", 5, ucPropDef(ucPropS2, "ps2", ""))
	d.put(def2)
	d.put(defRebuildStep(ucTypeId, "self2", 6, ucRow(ucTypeId, ucPair(ucTypeId, def2.ch.ChangeId), false,
		crdt.Op{Type: crdt.OpSet, Payload: ucMulti(a, ucTypeId+"."+ucPropS2, a.NewString("own"))})))
	var (
		own    string
		parked []DetachedRow
	)
	d.drainHeld(func() {
		d.get(ucTypeId)
		own, parked = d.rawRow(ucTypeId).GetString(ucTypeId, ucPropS2), countDetached(t, d.ctx, d.st)
	})
	assert.Equal(t, "own", own)
	assert.Empty(t, parked)
	assert.Empty(t, d.rejKeys(ucTypeId))
}

// drainHeld runs fn while no drain pass can run.
func (d *ucDev) drainHeld(fn func()) {
	d.st.drainMu.Lock()
	defer d.st.drainMu.Unlock()
	fn()
}

// deliverLocalValue creates the type with a synced and a local property,
// and the object with a value for each.
func (f *defRebuild) deliverLocalValue() {
	d := f.d
	d.deliver(f.typ)
	d.deliver(f.def)
	d.deliver(defRebuildStep(ucTypeId, "defLocal", 4, ucPropDef(ucPropL, "pl", "local")))
	d.deliver(f.create)
	d.localSet(f.obj, ucTypeId, ucPropL, "mine")
	require.Equal(f.t, "mine", f.localValue())
}

func (f *defRebuild) localValue() string {
	return f.d.rawRow(f.obj).GetString(ucTypeId, ucPropL)
}

// cutAfterWipe marks the definitions stale, fails the rebuild of each once
// its collections are wiped, and restarts: the state a process that stops
// there leaves. The sweep of the new store is off.
func (f *defRebuild) cutAfterWipe(ids ...string) {
	d := f.d
	f.markStale(ids...)
	d.st.stopSweep()
	p := f.probe()
	p.onWipe(func([]string) { p.failWrites(errors.New("power cut")) })
	for _, id := range ids {
		_, err := d.st.Get(d.ctx, id)
		require.Error(f.t, err)
		p.failWrites(nil)
	}
	d.restart()
	d.st.stopSweep()
	require.ElementsMatch(f.t, ids, f.listed())
}

const defRebuildOtherType = "typeUCU"

// otherTypeSteps are the changes creating a second type and its one
// property, local-scope when local is set.
func otherTypeSteps(local bool) (typ, def ucStep) {
	scope := ""
	if local {
		scope = "local"
	}
	return defRebuildStep(defRebuildOtherType, "type", 10, ucTypeRow(defRebuildOtherType)),
		defRebuildStep(defRebuildOtherType, "def", 11, ucPropDef("propU", "pu", scope))
}

// A restart cut the rebuild of a type after its wipe, and nothing has
// finished it since. An object that rebuilds reads the type's properties to
// find its local values, so it finishes the type first.
func TestDefinitionRebuild_ObjectRebuildFinishesACutDefinition(t *testing.T) {
	t.Run("never resumed", func(t *testing.T) {
		f := newDefRebuild(t)
		d := f.d
		f.deliverLocalValue()
		d.restart()
		f.markStale(f.obj)
		f.cutAfterWipe(ucTypeId)
		require.False(t, d.st.reg.IsFrozen(ucTypeId))
		d.get(f.obj)
		assert.Equal(t, "mine", f.localValue())
		assert.Empty(t, f.listed())
	})

	t.Run("the resume failed", func(t *testing.T) {
		f := newDefRebuild(t)
		d := f.d
		f.deliverLocalValue()
		d.restart()
		f.markStale(f.obj)
		f.cutAfterWipe(ucTypeId)
		p := f.probe()
		p.failWrites(errors.New("disk full"))
		d.st.ResumePendingDefinitions(d.ctx)
		p.failWrites(nil)
		require.Equal(t, []string{ucTypeId}, f.listed())
		d.get(f.obj)
		assert.Equal(t, "mine", f.localValue())
	})

	t.Run("two definitions", func(t *testing.T) {
		f := newDefRebuild(t)
		d := f.d
		f.deliverLocalValue()
		typ, def := otherTypeSteps(true)
		d.deliver(typ)
		d.deliver(def)
		d.localSet(f.obj, defRebuildOtherType, "propU", "also mine")
		d.restart()
		f.markStale(f.obj)
		f.cutAfterWipe(ucTypeId, defRebuildOtherType)
		d.get(f.obj)
		assert.Equal(t, "mine", f.localValue())
		assert.Equal(t, "also mine", d.rawRow(f.obj).GetString(defRebuildOtherType, "propU"))
	})

	t.Run("the definition cannot finish", func(t *testing.T) {
		f := newDefRebuild(t)
		d := f.d
		f.deliverLocalValue()
		d.restart()
		f.markStale(f.obj)
		f.cutAfterWipe(ucTypeId)
		d.sp.mu.Lock()
		tree := d.sp.trees[ucTypeId]
		delete(d.sp.trees, ucTypeId)
		d.sp.mu.Unlock()
		_, err := d.st.Get(d.ctx, f.obj)
		require.ErrorContains(t, err, "definitions of "+ucTypeId)
		assert.Equal(t, "mine", f.localValue(), "the object is not rebuilt without its definitions")

		d.sp.mu.Lock()
		d.sp.trees[ucTypeId] = tree
		d.sp.mu.Unlock()
		d.get(f.obj)
		assert.Equal(t, "mine", f.localValue())
	})
}

// A previous run stopped while it replayed a wiped type: the collections
// hold what it had replayed, which is nothing to freeze. A second wipe
// leaves the type without a frozen view, so objects go on waiting for it.
func TestDefinitionRebuild_CutDefinitionIsNotFrozen(t *testing.T) {
	f := newDefRebuild(t)
	d := f.d
	f.deliverLocalValue()
	d.restart()
	f.markStale(ucTypeId)
	d.st.stopSweep()
	p := f.probe()
	wiped := false
	p.onWipe(func(dropped []string) { wiped = wiped || typeWiped(dropped) })
	p.onWrite(func() {
		if props, _ := d.st.reg.Own(ucTypeId).PropsOf(ucTypeId); wiped && len(props) > 0 {
			p.failWrites(errors.New("power cut"))
		}
	})
	_, err := d.st.Get(d.ctx, ucTypeId)
	require.Error(t, err)
	d.restart()
	d.st.stopSweep()
	props, _ := d.st.reg.PropsOf(ucTypeId)
	require.NotEmpty(t, props)

	ctrl, err := d.st.newController(d.ctx, ucTypeId)
	require.NoError(t, err)
	require.True(t, ctrl.ReindexWiped())
	_, err = d.st.reindexPrepare(d.ctx, ucTypeId, ctrl, []string{typetype.DatasetPropertyDefs})
	require.NoError(t, err)
	require.NoError(t, ctrl.CloseOwnedCollections())
	assert.False(t, d.st.reg.IsFrozen(ucTypeId))

	d.get(ucTypeId)
	assert.Empty(t, f.listed())
	props, _ = d.st.reg.PropsOf(ucTypeId)
	assert.Len(t, props, 2)
}

// failWipe makes the next rebuild's rewind commit and its wipe fail.
func (f *defRebuild) failWipe() *wipeProbeDB {
	p := f.probe()
	writes := 0
	p.onWrite(func() {
		if writes++; writes == 2 {
			p.failWrites(errors.New("disk full"))
		}
	})
	return p
}

// prepare runs the rewind and wipe of objectId's rebuild on a controller
// of its own, as a load does before it replays.
func (f *defRebuild) prepare(objectId string) (wiped bool, err error) {
	d := f.d
	ctrl, err := d.st.newController(d.ctx, objectId)
	require.NoError(f.t, err)
	wiped = ctrl.ReindexWiped()
	_, err = d.st.reindexPrepare(d.ctx, objectId, ctrl, []string{typetype.DatasetPropertyDefs})
	require.NoError(f.t, ctrl.CloseOwnedCollections())
	return wiped, err
}

// A cut rebuild left the type's collections half replayed. The next
// attempt rewinds and fails to wipe them. The attempt after that still
// knows they are no view to keep.
func TestDefinitionRebuild_CutDefinitionStaysUnfrozenAfterAFailedWipe(t *testing.T) {
	f := newDefRebuild(t)
	d := f.d
	f.deliverLocalValue()
	d.restart()
	f.markStale(ucTypeId)
	d.st.stopSweep()
	p := f.probe()
	wiped := false
	p.onWipe(func(dropped []string) { wiped = wiped || typeWiped(dropped) })
	p.onWrite(func() {
		if props, _ := d.st.reg.Own(ucTypeId).PropsOf(ucTypeId); wiped && len(props) > 0 {
			p.failWrites(errors.New("power cut"))
		}
	})
	_, err := d.st.Get(d.ctx, ucTypeId)
	require.Error(t, err)
	d.restart()
	d.st.stopSweep()
	props, _ := d.st.reg.PropsOf(ucTypeId)
	require.Len(t, props, 1, "half of the definitions are replayed")

	p = f.failWipe()
	was, err := f.prepare(ucTypeId)
	require.True(t, was)
	require.ErrorContains(t, err, "disk full")
	require.False(t, d.st.reg.IsFrozen(ucTypeId))
	p.onWrite(nil)
	p.failWrites(nil)

	was, err = f.prepare(ucTypeId)
	require.NoError(t, err)
	require.False(t, was, "the failed attempt's rewind cleared the wipe mark")
	assert.False(t, d.st.reg.IsFrozen(ucTypeId))

	d.get(ucTypeId)
	assert.Empty(t, f.listed())
	props, _ = d.st.reg.PropsOf(ucTypeId)
	assert.Len(t, props, 2)
}

// A rebuild cut between its rewind and its wipe left the type's
// collections whole: the next attempt serves them as the frozen view.
func TestDefinitionRebuild_CutBeforeTheWipeFreezesTheWholeDefinitions(t *testing.T) {
	f := newDefRebuild(t)
	d := f.d
	d.deliver(f.typ)
	d.deliver(f.def)
	d.restart()
	f.markStale(ucTypeId)
	d.st.stopSweep()
	f.failWipe()
	_, err := d.st.Get(d.ctx, ucTypeId)
	require.ErrorContains(t, err, "disk full")

	d.restart()
	d.st.stopSweep()
	require.Equal(t, []string{ucTypeId}, f.listed())
	was, err := f.prepare(ucTypeId)
	require.NoError(t, err)
	require.False(t, was)
	f.checkFrozenView()

	d.get(ucTypeId)
	assert.Empty(t, f.listed())
	assert.False(t, d.st.reg.IsFrozen(ucTypeId))
}

// A listed type loads with nothing to rebuild and its unlist write fails:
// it stays listed with no rebuild running. A definition it receives then
// wakes the drainer like any other.
func TestDefinitionRebuild_ListedTypeWithNoRebuildRunningWakesTheDrainer(t *testing.T) {
	f := newDefRebuild(t)
	d := f.d
	d.deliver(f.typ)
	d.deliver(f.def)
	d.deliver(f.create)
	typ, def := otherTypeSteps(false)
	a := &anyenc.Arena{}
	d.deliver(typ)
	d.deliver(defRebuildStep(f.obj, "setU", 12, ucRow(f.obj, ucPair(defRebuildOtherType, def.ch.ChangeId), false,
		crdt.Op{Type: crdt.OpSet, Payload: ucMulti(a, defRebuildOtherType+".propU", a.NewString("u"))})))
	require.Len(t, countDetached(t, d.ctx, d.st), 1)
	meta, err := d.db.Collection(d.ctx, crdt.MetaCollectionName)
	require.NoError(t, err)
	require.NoError(t, crdt.AddRebuildingDefinition(d.ctx, meta, ucSpaceId, defRebuildOtherType))
	d.restart()
	d.st.stopSweep()
	p := f.probe()
	p.failWrites(errors.New("disk full"))
	_, err = d.st.Get(d.ctx, defRebuildOtherType)
	require.NoError(t, err)
	p.failWrites(nil)
	require.Equal(t, []string{defRebuildOtherType}, f.listed())
	require.False(t, d.st.reg.IsFrozen(defRebuildOtherType))

	d.deliver(def)
	assert.Eventually(t, func() bool {
		n, err := parkedCount(d.ctx, d.st)
		return err == nil && n == 0
	}, 2*time.Second, 5*time.Millisecond, "the definition woke no drain pass")
}

// An object that rebuilds waits for the cut rebuild of a definition its
// row names. A listed definition waits for none, and none for itself.
func TestDefinitionRebuild_ListedDefinitionWaitsForNoOther(t *testing.T) {
	const cutType, listed = "absentType", "listedDefinition"
	f := newDefRebuild(t)
	d := f.d
	d.deliver(f.typ)
	meta, err := d.db.Collection(d.ctx, crdt.MetaCollectionName)
	require.NoError(t, err)
	for _, id := range []string{cutType, listed} {
		require.NoError(t, crdt.AddRebuildingDefinition(d.ctx, meta, ucSpaceId, id))
	}
	d.restart()
	d.st.stopSweep()

	// The cut type has no tree here: waiting for it fails.
	require.ErrorIs(t, d.st.finishCutDefinition(d.ctx, f.obj, cutType), treestorage.ErrUnknownTreeId)
	require.NoError(t, d.st.finishCutDefinition(d.ctx, listed, cutType))
	require.NoError(t, d.st.finishCutDefinition(d.ctx, cutType, cutType))
	require.NoError(t, d.st.finishCutDefinition(d.ctx, f.obj, ucTypeId), "a definition that is not listed")
}

// The boot resume replays a cut type's definitions with the drainer
// running. They wake no drain pass: a change ready to drain stays parked
// until the type is whole.
func TestDefinitionRebuild_ResumeOfACutTypeWakesNoDrainPass(t *testing.T) {
	f := newDefRebuild(t)
	d := f.d
	d.deliver(f.typ)
	d.deliver(f.def)
	d.deliver(f.create)
	typ, def := otherTypeSteps(false)
	a := &anyenc.Arena{}
	d.deliver(typ)
	d.deliver(defRebuildStep(f.obj, "setU", 12, ucRow(f.obj, ucPair(defRebuildOtherType, def.ch.ChangeId), false,
		crdt.Op{Type: crdt.OpSet, Payload: ucMulti(a, defRebuildOtherType+".propU", a.NewString("u"))})))
	_ = d.st.drainer.Close()
	d.deliver(def)
	require.Len(t, countDetached(t, d.ctx, d.st), 1)
	d.restart()
	f.cutAfterWipe(ucTypeId)

	var fired atomic.Bool
	parked := make(chan int, 1)
	p := f.probe()
	p.onWrite(func() {
		// The type's property is back: its definition has replayed.
		if props, _ := d.st.reg.PropsOf(ucTypeId); len(props) == 0 || !fired.CompareAndSwap(false, true) {
			return
		}
		// An absence: a drain pass woken by the definition ends within
		// milliseconds.
		time.Sleep(50 * time.Millisecond)
		n, _ := parkedCount(d.ctx, d.st)
		parked <- n
	})
	d.st.ResumePendingDefinitions(d.ctx)
	require.True(t, fired.Load())
	assert.Equal(t, 1, <-parked, "a drain pass ran on the half-replayed type")
	d.drain()
	assert.Empty(t, countDetached(t, d.ctx, d.st))
	assert.Equal(t, "u", d.rawRow(f.obj).GetString(defRebuildOtherType, "propU"))
}

// The boot resume replays a cut type one definition at a time, and a drain
// pass that runs meanwhile rebuilds an object of that type. The object
// waits for the type instead of reading its half-replayed properties.
func TestDefinitionRebuild_ObjectRebuiltDuringTheResumeKeepsLocalValues(t *testing.T) {
	f := newDefRebuild(t)
	d := f.d
	f.deliverLocalValue()
	// A change of the object parks on a second type and is ready to drain.
	typ, def := otherTypeSteps(false)
	a := &anyenc.Arena{}
	d.deliver(typ)
	d.deliver(defRebuildStep(f.obj, "setU", 12, ucRow(f.obj, ucPair(defRebuildOtherType, def.ch.ChangeId), false,
		crdt.Op{Type: crdt.OpSet, Payload: ucMulti(a, defRebuildOtherType+".propU", a.NewString("u"))})))
	_ = d.st.drainer.Close()
	d.deliver(def)
	require.Len(t, countDetached(t, d.ctx, d.st), 1)
	d.restart()
	f.markStale(f.obj)
	f.cutAfterWipe(ucTypeId)

	var fired atomic.Bool
	drained := make(chan error, 1)
	p := f.probe()
	p.onWrite(func() {
		// One of the type's two properties is back.
		if props, _ := d.st.reg.PropsOf(ucTypeId); len(props) != 1 || !fired.CompareAndSwap(false, true) {
			return
		}
		done := make(chan error, 1)
		go func() { done <- d.st.Drain(d.ctx) }()
		select {
		case err := <-done:
			drained <- err
		// An absence: a drain that does not wait for the type ends within
		// milliseconds, one that waits cannot end before this hook returns.
		case <-time.After(50 * time.Millisecond):
			go func() { drained <- <-done }()
		}
	})
	d.st.ResumePendingDefinitions(d.ctx)
	require.True(t, fired.Load())
	require.NoError(t, <-drained)
	d.get(f.obj)
	assert.Equal(t, "mine", f.localValue())
	assert.Equal(t, "u", d.rawRow(f.obj).GetString(defRebuildOtherType, "propU"))
}

// A change written against two types parks for the one that is missing.
// By the time that one arrives a restart has cut the rebuild of the other:
// the change stays parked until both are here.
func TestDefinitionRebuild_DrainHoldsAChangeOfACutDefinition(t *testing.T) {
	for name, changes := range map[string]int{"one parked change": 1, "two parked changes": 2} {
		t.Run(name, func(t *testing.T) {
			f := newDefRebuild(t)
			d := f.d
			a := &anyenc.Arena{}
			d.deliver(f.typ)
			d.deliver(f.def)
			d.deliver(f.create)
			typ, def := otherTypeSteps(false)
			dataVersion := types.EncodeDataVersion([]types.DataVersionPair{
				{TypeId: ucTypeId, ShortId: crdt.DeriveRecordId(f.def.ch.ChangeId)},
				{TypeId: defRebuildOtherType, ShortId: crdt.DeriveRecordId(def.ch.ChangeId)},
			})
			d.deliver(typ)
			var last string
			for i := range changes {
				last = fmt.Sprintf("value %d", i)
				d.deliver(defRebuildStep(f.obj, fmt.Sprintf("set%d", i), int64(12+i), ucRow(f.obj, dataVersion, false, crdt.Op{Type: crdt.OpSet,
					Payload: ucMulti(a, defRebuildOtherType+".propU", a.NewString(last), ucTypeId+"."+ucPropS, a.NewString(last))})))
			}
			_ = d.st.drainer.Close()
			d.deliver(def)
			require.Len(t, countDetached(t, d.ctx, d.st), changes)
			d.restart()
			f.cutAfterWipe(ucTypeId)

			_ = d.st.drainer.Close()
			d.drain()
			assert.Len(t, countDetached(t, d.ctx, d.st), changes, "the cut type's definitions are not here")
			d.st.ResumePendingDefinitions(d.ctx)
			d.drain()
			assert.Empty(t, countDetached(t, d.ctx, d.st))
			assert.Equal(t, last, d.rawRow(f.obj).GetString(defRebuildOtherType, "propU"))
			assert.Equal(t, last, f.value(f.obj))
			assert.Empty(t, d.rejKeys(f.obj))
		})
	}
}

// cpMemberOf lists the collections member's row is filed in, sorted.
// cpStoredParent reads the parent coll's row names, from any goroutine.
func cpStoredParent(d *ucDev, coll string) string {
	rows, err := d.st.SharedObjects(d.ctx)
	if err != nil {
		return ""
	}
	doc, err := rows.FindId(d.ctx, coll)
	if err != nil {
		return ""
	}
	return doc.Value().GetString(collectiontype.TypeId, collectiontype.FieldParentIdProp)
}

func cpMemberOf(d *ucDev, member string) []string {
	got := cpRowStrings(d.rawRow(member), anytype.TypeId, anytype.FieldCollections)
	slices.Sort(got)
	return got
}

// A collection's rebuild replays a new parent and the process stops before
// the member pass commits. The resumed rebuild finishes the pass.
func TestDefinitionRebuild_CutMemberPassIsFinishedAtTheNextOpen(t *testing.T) {
	const first, second, coll, member = "cpFirst", "cpSecond", "cpChild", "cpMember"
	for name, parent := range map[string]string{"from a parent": first, "from no parent": ""} {
		t.Run(name, func(t *testing.T) {
			d := newUCDev(t, "d", nil)
			f := &defRebuild{t: t, d: d}
			d.deliver(ucStep{tree: first, ch: cpCollectionCreateChange(first, "")})
			d.deliver(ucStep{tree: second, ch: cpCollectionCreateChange(second, "")})
			d.deliver(ucStep{tree: coll, ch: cpCollectionCreateChange(coll, parent)})
			d.deliver(ucStep{tree: member, ch: cpMemberCreateChange(member, coll)})
			// A collection without a parent is listed for its definitions.
			def := ucPropDef(ucPropS, "ps", "")
			def.ChangeId, def.Timestamp = coll+"/def", 1_700_000_005
			d.deliver(ucStep{tree: coll, ch: def})
			before := []string{coll}
			if parent != "" {
				before = append(before, parent)
			}
			require.Equal(t, before, cpMemberOf(d, member))
			d.restart()
			f.markStale(coll)
			d.put(ucStep{tree: coll, ch: cpSetParentChange(coll, "coll-second", second)})
			d.st.stopSweep()
			p := f.probe()
			p.onOpen(func(string) {
				if d.st.CollectionParent(coll) == second {
					p.failWrites(errors.New("power cut"))
				}
			})
			_, err := d.st.Get(d.ctx, coll)
			require.Error(t, err)
			require.Equal(t, before, cpMemberOf(d, member))

			d.restart()
			require.Equal(t, []string{coll}, f.listed())
			assert.Equal(t, parent, d.st.CollectionParent(coll))
			assert.Equal(t, before, cpMemberOf(d, member))
			d.st.ResumePendingDefinitions(d.ctx)
			assert.Empty(t, f.listed())
			assert.Equal(t, second, d.st.CollectionParent(coll))
			assert.Equal(t, []string{coll, second}, cpMemberOf(d, member))
		})
	}
}

// A collection moved from one parent to another, and its rebuild is cut
// after it replayed the first: the row names the first parent, the members
// hold the second. The next open leaves the members as they are, and so
// does the resumed rebuild.
func TestDefinitionRebuild_CutCollectionKeepsTheParentOfItsMembers(t *testing.T) {
	const first, second, coll, member = "cpFirst", "cpSecond", "cpChild", "cpMember"
	d := newUCDev(t, "d", nil)
	f := &defRebuild{t: t, d: d}
	d.deliver(ucStep{tree: first, ch: cpCollectionCreateChange(first, "")})
	d.deliver(ucStep{tree: second, ch: cpCollectionCreateChange(second, "")})
	d.deliver(ucStep{tree: coll, ch: cpCollectionCreateChange(coll, first)})
	d.deliver(ucStep{tree: member, ch: cpMemberCreateChange(member, coll)})
	// A property definition ends the replay's write transaction.
	def := ucPropDef(ucPropS, "ps", "")
	def.ChangeId, def.Timestamp = coll+"/def", 1_700_000_005
	d.deliver(ucStep{tree: coll, ch: def})
	d.deliver(ucStep{tree: coll, ch: cpSetParentChange(coll, "coll-second", second)})
	require.Equal(t, []string{coll, second}, cpMemberOf(d, member))
	written := func() int { return d.rawRow(member).GetInt(crdt.ApplySeqField) }
	seq := written()
	d.restart()
	f.markStale(coll)
	d.st.stopSweep()
	p := f.probe()
	p.onWrite(func() {
		if cpStoredParent(d, coll) == first {
			p.failWrites(errors.New("power cut"))
		}
	})
	_, err := d.st.Get(d.ctx, coll)
	require.Error(t, err)

	d.restart()
	d.st.stopSweep()
	require.Equal(t, []string{coll}, f.listed())
	assert.Equal(t, second, d.st.CollectionParent(coll))
	assert.Equal(t, []string{coll, second}, cpMemberOf(d, member))
	d.get(coll)
	assert.Empty(t, f.listed())
	assert.Equal(t, second, d.st.CollectionParent(coll))
	assert.Equal(t, []string{coll, second}, cpMemberOf(d, member))
	assert.Equal(t, seq, written(), "no pass rewrites the member")
}

// The scan of the collection rows fails after it read the row of a
// collection cut mid-rebuild. The open still gives that collection the
// parent its members were finalized with, not the one its row names.
func TestDefinitionRebuild_CutCollectionKeepsItsParentWhenTheRowScanFails(t *testing.T) {
	const first, second, coll, member = "cpFirst", "cpSecond", "cpChild", "cpMember"
	d := newUCDev(t, "d", nil)
	f := &defRebuild{t: t, d: d}
	d.deliver(ucStep{tree: first, ch: cpCollectionCreateChange(first, "")})
	d.deliver(ucStep{tree: second, ch: cpCollectionCreateChange(second, "")})
	d.deliver(ucStep{tree: coll, ch: cpCollectionCreateChange(coll, first)})
	d.deliver(ucStep{tree: member, ch: cpMemberCreateChange(member, coll)})
	def := ucPropDef(ucPropS, "ps", "")
	def.ChangeId, def.Timestamp = coll+"/def", 1_700_000_005
	d.deliver(ucStep{tree: coll, ch: def})
	d.deliver(ucStep{tree: coll, ch: cpSetParentChange(coll, "coll-second", second)})
	d.restart()
	f.markStale(coll)
	d.st.stopSweep()
	p := f.probe()
	p.onWrite(func() {
		if cpStoredParent(d, coll) == first {
			p.failWrites(errors.New("power cut"))
		}
	})
	_, err := d.st.Get(d.ctx, coll)
	require.Error(t, err)
	d.close()

	db, err := anystore.Open(d.ctx, d.path, nil)
	require.NoError(t, err)
	d.db, d.st = db, nil
	fdb := &cpInitReadFailDB{DB: db, mode: "lateerr"}
	st := NewStore(StoreConfig{DB: fdb, SpaceId: ucSpaceId, ExtTypes: d.ext})
	defer func() { _ = st.Close() }()
	require.True(t, fdb.fired.Load())
	assert.Equal(t, second, st.CollectionParent(coll))
}

// The space row lists a collection whose rebuild another run finished.
// The resume unlists it and gives it the parent its row names, whatever
// parent its members were last finalized with.
func TestDefinitionRebuild_CollectionFinishedElsewhereTakesItsRowParent(t *testing.T) {
	const first, second, coll, member = "cpFirst", "cpSecond", "cpChild", "cpMember"
	for name, acked := range map[string]string{"acked with the row's parent": second, "acked with an older parent": first, "not acked": ""} {
		t.Run(name, func(t *testing.T) {
			d := newUCDev(t, "d", nil)
			f := &defRebuild{t: t, d: d}
			d.deliver(ucStep{tree: first, ch: cpCollectionCreateChange(first, "")})
			d.deliver(ucStep{tree: second, ch: cpCollectionCreateChange(second, "")})
			d.deliver(ucStep{tree: coll, ch: cpCollectionCreateChange(coll, second)})
			d.deliver(ucStep{tree: member, ch: cpMemberCreateChange(member, coll)})
			require.Equal(t, []string{coll, second}, cpMemberOf(d, member))
			meta, err := d.db.Collection(d.ctx, crdt.MetaCollectionName)
			require.NoError(t, err)
			_, err = crdt.AckCollectionParent(d.ctx, meta, crdt.CollectionParentAck{SpaceId: ucSpaceId, CollectionId: coll, ParentId: acked})
			require.NoError(t, err)
			require.NoError(t, crdt.AddRebuildingDefinition(d.ctx, meta, ucSpaceId, coll))

			d.restart()
			d.st.ResumePendingDefinitions(d.ctx)
			assert.Empty(t, f.listed())
			assert.Equal(t, second, d.st.CollectionParent(coll))
			assert.Equal(t, []string{coll, second}, cpMemberOf(d, member))
			d.deliver(ucStep{tree: "cpLate", ch: cpMemberCreateChange("cpLate", coll)})
			assert.Equal(t, []string{coll, second}, cpMemberOf(d, "cpLate"), "a member filed after the resume")

			d.restart()
			assert.Equal(t, second, d.st.CollectionParent(coll))
			assert.Equal(t, []string{coll, second}, cpMemberOf(d, member))
		})
	}
}

// The caller that loads a stale type leaves while the finished rebuild
// compiles the type's datasets. No later load compiles them again, so the
// refresh does not stop with the caller.
func TestDefinitionRebuild_CatalogRefreshOutlivesTheCaller(t *testing.T) {
	f := newDefRebuild(t)
	d := f.d
	f.deliverNotes()
	d.restart()
	notes, tasks := types.CollectionName(ucTypeId, "notes"), types.CollectionName(ucTypeId, "tasks")
	require.True(t, d.st.DatasetRegistered(notes))
	// Another dataset of the type arrives with the load that rebuilds it.
	f.markStale(ucTypeId)
	d.put(datasetDefStep("part-tasks", 23, "def", "part", "key", "tasks"))
	d.put(datasetDefStep("head-tasks", 24, "def", "dataset", "key", "tasks", "part", "part-tasks",
		"module", types.RecordsModule, "idRule", "user"))
	d.put(datasetDefStep("field-done", 25, "def", "field", "key", "done", "dataset", "head-tasks",
		"kind", "string", "mutableBy", "any"))
	ctx, cancel := context.WithCancel(d.ctx)
	defer cancel()
	var left atomic.Bool
	f.probe().onOpen(func(name string) {
		if name == ucTypeId+"_"+typetype.DatasetDefs && cpCalledFrom("finishDefinitionRebuild") && left.CompareAndSwap(false, true) {
			cancel()
		}
	})
	_, _ = d.st.Get(ctx, ucTypeId)
	require.True(t, left.Load())
	d.get(ucTypeId)
	assert.Empty(t, f.listed())
	assert.False(t, d.st.reg.IsFrozen(ucTypeId))
	assert.True(t, d.st.DatasetRegistered(notes))
	assert.True(t, d.st.DatasetRegistered(tasks), "the dataset the rebuild replayed is registered")
}

// The space's index object feeds the catalog its bundle rows. Its rebuild
// is listed like a type's, so the next open finishes a cut one first.
func TestDefinitionRebuild_ListsTheSpaceIndexObject(t *testing.T) {
	const index = "ucIndex"
	f := newDefRebuild(t)
	d := f.d
	a := &anyenc.Arena{}
	d.deliver(defRebuildStep(index, "create", 1, ucRow(index, "", true,
		crdt.Op{Type: crdt.OpSet, Payload: ucMulti(a, anytype.TypeId+"."+anytype.FieldType, a.NewString("index"))})))
	d.restart()
	d.st.bundleIndexId = index
	f.cutAfterWipe(index)
	require.Nil(t, d.rawRow(index))

	d.st.ResumePendingDefinitions(d.ctx)
	assert.Empty(t, f.listed())
	assert.NotNil(t, d.rawRow(index))
}

// A type whose rebuild fails after its replay stays listed, and the index
// worker stays off its datasets until a later load finishes the rebuild.
func TestDefinitionRebuild_FailedRebuildKeepsTheIndexWorkerOff(t *testing.T) {
	f := newDefRebuild(t)
	d := f.d
	f.deliverNotes()
	d.restart()
	f.markStale(ucTypeId)
	d.st.stopSweep()
	p := f.probe()
	p.onOpen(func(string) {
		if cpCalledFrom("reindexFinish") {
			p.failWrites(errors.New("disk full"))
		}
	})
	_, err := d.st.Get(d.ctx, ucTypeId)
	require.ErrorContains(t, err, "disk full")
	require.Equal(t, []string{ucTypeId}, f.listed())
	assert.True(t, d.st.indexSyncHeld(ucTypeId))

	p.onOpen(nil)
	p.failWrites(nil)
	d.get(ucTypeId)
	assert.Empty(t, f.listed())
	assert.False(t, d.st.indexSyncHeld(ucTypeId))
}

// keyedNotes is a module whose changes are all unread under one key, so a
// dataset of it holds one unread entry: its latest change's.
func keyedNotes() handler.Module {
	return handler.Module{
		Name: "keyednotes", DataVersion: "notes-v1",
		New: func(handler.ModuleInstance) handler.Dataset {
			return handler.Dataset{
				Schema: handler.Schema{Dynamic: true},
				ReadTracking: &handler.ReadTracking{
					Seed: handler.ReadSeedAtFirstSight,
					Classify: func(*crdt.ChangeCtx, *crdt.RecordChange) crdt.ReadClassification {
						return crdt.ReadClassification{Track: true, TrackSelfAuthored: true, Tags: []string{"note"}, Key: "latest"}
					},
				},
			}
		},
	}
}

// A type hosts a read-tracked dataset of its own. Its rebuild applies the
// dataset's changes as it replays them, where they are not classified
// again: the unread entry stays where it is in the unread feed.
func TestDefinitionRebuild_TypeKeepsTheUnreadEntryOfItsOwnDataset(t *testing.T) {
	env := newLoadEnv(t, "d")
	env.modules = []handler.Module{keyedNotes()}
	w := env.openTypes(t, "writer", nil)
	obj, err := w.st.Create(env.ctx, CreateOpts{ChangeType: ltChangeType})
	require.NoError(t, err)
	typeId := obj.Id()
	dataset := types.CollectionName(typeId, "notes")
	write := func(ch crdt.Change) string {
		t.Helper()
		res, err := w.get(typeId).LocalWrite(env.ctx, ch)
		require.NoError(t, err)
		require.Empty(t, res.Rejections)
		return res.ChangeId
	}
	write(ucTypeRow(typeId))
	write(datasetDef("part-notes", "def", "part", "key", "notes"))
	write(datasetDef("head-notes", "def", "dataset", "key", "notes", "part", "part-notes", "module", "keyednotes"))
	w.close()
	r := env.openTypes(t, "reader", nil)
	r.get(typeId)
	r.close()
	// A store opened now builds the type's controller with the dataset.
	w = env.openTypes(t, "writer", nil)
	note := func(title string) crdt.Change {
		a := &anyenc.Arena{}
		return crdt.Change{Dataset: dataset, DataVersion: "notes-v1", Records: []crdt.RecordChange{{Upsert: true,
			Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"title"}, Payload: a.NewString(title)}}}}}
	}
	write(note("first"))
	latest := write(note("second"))
	w.close()

	unread := func(s *loadSession) (entries []readstate.Entry, stateSeq uint64) {
		t.Helper()
		s.get(typeId)
		require.NoError(t, s.st.Drain(env.ctx))
		entries, stateSeq, err := s.st.ReadState().UnreadEntries(env.ctx, typeId)
		require.NoError(t, err)
		return entries, stateSeq
	}
	r = env.openTypes(t, "reader", nil)
	before, seq := unread(r)
	require.Len(t, before, 1)
	require.Equal(t, latest, before[0].ChangeId)
	r.close()

	r = env.openTypes(t, "reader", nil)
	r.st.stopSweep()
	require.NoError(t, crdt.MarkSnapshotRowsStale(env.ctx, r.db, env.spaceId, []string{typeId}))
	p := &wipeProbeDB{DB: r.st.db}
	var rebuilt atomic.Bool
	p.onWipe(func(dropped []string) {
		if slices.Contains(dropped, typeId+"_"+typetype.ShortIdsDataset) {
			rebuilt.Store(true)
		}
	})
	r.st.db = p
	after, seqAfter := unread(r)
	require.True(t, rebuilt.Load())
	assert.Equal(t, before, after)
	assert.Equal(t, seq, seqAfter)
}

// shortIdsDownDB fails the opens of a type's shortIds collection once
// down is set.
type shortIdsDownDB struct {
	anystore.DB
	down bool
}

func (d *shortIdsDownDB) OpenCollection(ctx context.Context, name string) (anystore.Collection, error) {
	if d.down && name == types.CollectionName(catTypeId, typetype.ShortIdsDataset) {
		return nil, errors.New("shortIds are down")
	}
	return d.DB.OpenCollection(ctx, name)
}

// A local value reaches no peer: restoring one on a runtime dataset
// names no definition and reads none.
func TestReindex_LocalLeafRestoreNamesNoDefinition(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "local-leaf.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	seedTypeObject(t, ctx, db, "spaceA", catTypeId)
	seedDatasetDefs(t, ctx, db, catTypeId, "notes", "a")
	dataset := types.CollectionName(catTypeId, "notes")

	sp := newScriptSpace()
	failing := &shortIdsDownDB{DB: db}
	st := NewStore(StoreConfig{DB: failing, SpaceId: "spaceA"})
	t.Cleanup(func() { _ = st.Close() })
	sp.serve(t, st)
	sp.tree("obj-local-leaf")
	obj, err := st.Get(ctx, "obj-local-leaf")
	require.NoError(t, err)
	require.True(t, obj.Controller().HasDataset(dataset))
	failing.down = true
	_, err = st.DataVersionForChange(ctx, &crdt.Change{Dataset: dataset})
	require.Error(t, err, "a stamp of the dataset reads the shortIds")

	var restored []crdt.Change
	localSet := func(_ context.Context, ch crdt.Change) (object.WriteResult, error) {
		restored = append(restored, ch)
		return object.WriteResult{}, nil
	}
	leaf := localLeaf{Dataset: dataset, RecordId: "r1", Path: []string{"pin"}, Value: anyenc.MustParseJson(`5`).MarshalTo(nil)}
	absent, retryable := st.restoreLocalLeavesWith(ctx, obj, []localLeaf{leaf}, localSet)

	assert.Empty(t, absent)
	assert.Empty(t, retryable)
	require.Len(t, restored, 1)
	assert.Equal(t, dataset, restored[0].Dataset)
	assert.Empty(t, restored[0].DataVersion)
}
