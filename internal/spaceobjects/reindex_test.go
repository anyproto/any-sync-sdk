package spaceobjects

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/handler"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/fanout"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/properties"
	"github.com/anyproto/any-sync-sdk/internal/schema"
	"github.com/anyproto/any-sync-sdk/internal/types"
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

	s.wipeMaterialized(ctx, "obj1", ctrl)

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
	s.wipeMaterialized(ctx, "obj1", ctrl)
	s.wipeMaterialized(ctx, "obj1", ctrl)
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

	err := s.wipeMaterialized(ctx, "obj1", ctrl)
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
	require.NoError(t, s.wipeMaterialized(ctx, "obj1", current))
	require.NoError(t, current.ResetForReindex(ctx, nil))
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
