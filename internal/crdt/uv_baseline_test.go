package crdt

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/schema"
)

func TestUpgradeMarks_LifecycleIntermediateUpdateAndRogueStamp(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "uv.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	a := &anyenc.Arena{}
	openAtFV := func(fv int, norm ChangeNormalizer) *Controller {
		ctrl, oerr := NewController(ctx, "obj1", db, HandlerReg{
			Name:            testDS,
			FormatVersion:   fv,
			NormalizeChange: norm,
			Handler:         DefaultHandler{},
			Schema:          schema.Dataset{Dynamic: true},
		})
		require.NoError(t, oerr)
		ctrl.SetSpaceId("spaceA")
		return ctrl
	}

	chFV1 := Change{
		ObjectId: "obj1", Dataset: testDS, VersionId: "v1", AddSeq: 1, FormatVersion: 1,
		Records: []RecordChange{{Id: "r1", Upsert: true, Ops: []Op{
			{Type: OpSet, Path: []string{"legacy"}, Payload: a.NewString("one")},
		}}},
	}
	chFV2 := Change{
		ObjectId: "obj1", Dataset: testDS, VersionId: "v2", AddSeq: 2, FormatVersion: 2,
		Records: []RecordChange{{Id: "r1", Ops: []Op{
			{Type: OpSet, Path: []string{"modern"}, Payload: a.NewString("two")},
		}}},
	}
	chFV3 := Change{
		ObjectId: "obj1", Dataset: testDS, VersionId: "v3", AddSeq: 3, FormatVersion: 3,
		Records: []RecordChange{{Id: "r1", Ops: []Op{
			{Type: OpSet, Path: []string{"future"}, Payload: a.NewString("three")},
		}}},
	}

	// Outdated fv=1 peer applies fv=1, fv=2, fv=3 -> records uv[testDS] = 1 (what this build supported).
	c1 := openAtFV(1, nil)
	require.NoError(t, c1.ApplyChange(ctx, chFV1))
	assert.Empty(t, c1.UpgradeVersions())
	require.NoError(t, c1.ApplyChange(ctx, chFV2))
	require.NoError(t, c1.ApplyChange(ctx, chFV3))
	assert.Equal(t, map[string]int{testDS: 1}, c1.UpgradeVersions())
	assert.Equal(t, map[string]int{testDS: 1}, c1.UnsatisfiedUpgradeMarks())

	// Same-build restart (fv=1 == uv[testDS]): NOT stale, no boot-loop rebuild!
	c1Restart := openAtFV(1, nil)
	assert.Empty(t, c1Restart.StaleDatasets())
	metaColl, err := db.OpenCollection(ctx, MetaCollectionName)
	require.NoError(t, err)
	staleAt1, err := StaleObjectsWithSpec(ctx, metaColl, "spaceA", StaleSpec{
		HandlerVersions: map[string]int{testDS: 1},
		FormatVersions:  map[string]int{testDS: 1},
		ProtoVersion:    SupportedProtoVersion,
	})
	require.NoError(t, err)
	assert.Empty(t, staleAt1)

	// Intermediate update to fv=2: 2 > uv[testDS]=1 triggers rebuild!
	normV2 := func(ch *Change) (Change, bool) {
		if ch.OriginalFormatVersion >= 2 {
			return *ch, false
		}
		out := *ch
		out.Records = append([]RecordChange(nil), out.Records...)
		for ri := range out.Records {
			out.Records[ri].Ops = append([]Op(nil), out.Records[ri].Ops...)
			for oi := range out.Records[ri].Ops {
				if len(out.Records[ri].Ops[oi].Path) == 1 && out.Records[ri].Ops[oi].Path[0] == "legacy" {
					out.Records[ri].Ops[oi].Path = []string{"modernFromV1"}
				}
			}
		}
		return out, true
	}
	c2 := openAtFV(2, normV2)
	assert.Equal(t, []string{testDS}, c2.StaleDatasets())
	staleAt2, err := StaleObjectsWithSpec(ctx, metaColl, "spaceA", StaleSpec{
		HandlerVersions: map[string]int{testDS: 1},
		FormatVersions:  map[string]int{testDS: 2},
		ProtoVersion:    SupportedProtoVersion,
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"obj1"}, staleAt2)

	// ResetForReindexWith clears uv at the START of rebuild; replaying [fv1, fv2, fv3] repairs fv1/fv2 and re-marks uv[testDS]=2 for fv3.
	require.NoError(t, c2.ResetForReindexWith(ctx, nil, nil))
	assert.Empty(t, c2.UpgradeVersions())
	coll, err := db.OpenCollection(ctx, "obj1_"+testDS)
	require.NoError(t, err)
	require.NoError(t, coll.Drop(ctx))
	require.NoError(t, c2.MarkReindexWiped(ctx))

	_, err = c2.RunBatch(ctx, func(step func(BatchStepFn) error) error {
		for _, ch := range []Change{chFV1, chFV2, chFV3} {
			ch := ch
			if err := step(func(stepCtx context.Context) error {
				_, _, aerr := c2.ApplyChangeWithOptions(stepCtx, ch, ApplyOptions{
					Cursor: &CursorPos{MaxAddSeq: ch.AddSeq},
				})
				return aerr
			}); err != nil {
				return err
			}
		}
		return nil
	})
	require.NoError(t, err)
	require.NoError(t, c2.PersistVersionsWithDeferred(ctx, nil))

	rec := c2.Get(ctx, testDS, "r1")
	require.NotNil(t, rec)
	assert.Equal(t, "one", rec.GetString("modernFromV1"))
	assert.Equal(t, "two", rec.GetString("modern"))
	assert.Equal(t, map[string]int{testDS: 2}, c2.UpgradeVersions())
	assert.Equal(t, map[string]int{testDS: 2}, c2.UnsatisfiedUpgradeMarks())

	// Restart at fv=2 still does NOT loop even if a rogue fv=999 change was applied.
	require.NoError(t, c2.ApplyChange(ctx, Change{
		ObjectId: "obj1", Dataset: testDS, VersionId: "v4", AddSeq: 4, FormatVersion: 999,
		Records: []RecordChange{{Id: "r1", Ops: []Op{{Type: OpSet, Path: []string{"rogue"}, Payload: a.NewString("ok")}}}},
	}))
	assert.Equal(t, map[string]int{testDS: 2}, c2.UpgradeVersions(), "monotonic-min keeps supported=2")
	c2Restart := openAtFV(2, normV2)
	assert.Empty(t, c2Restart.StaleDatasets())

	// Final update to fv=3 rebuilds once more and clears all unsatisfied marks.
	c3 := openAtFV(3, normV2)
	assert.Equal(t, []string{testDS}, c3.StaleDatasets())
}

func TestIndexes_SharedObjectsSkipsApplySeq_AndLegacyIndexesDropped(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "idx.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	// Pre-create legacy idx__meta_sp_q on _meta and idx__addSeq on obj1_blocks.
	metaColl, err := db.Collection(ctx, MetaCollectionName)
	require.NoError(t, err)
	require.NoError(t, metaColl.EnsureIndex(ctx, anystore.IndexInfo{
		Name: "idx__meta_sp_q", Fields: []string{"sp", "q"}, Sparse: true,
	}))
	blocksColl, err := db.Collection(ctx, "obj1_blocks")
	require.NoError(t, err)
	require.NoError(t, blocksColl.EnsureIndex(ctx, anystore.IndexInfo{
		Name: "idx__addSeq", Fields: []string{"_addSeq"}, Sparse: true,
	}))

	sharedObjects, err := db.Collection(ctx, "spaceA_objects")
	require.NoError(t, err)
	keyedRecords, err := db.Collection(ctx, "spaceA_records")
	require.NoError(t, err)

	ctrl, err := NewControllerWithShared(ctx, "obj1", db,
		SharedCollections{"objects": sharedObjects, "records": keyedRecords},
		HandlerReg{Name: "objects", Handler: DefaultHandler{}, Schema: schema.Dataset{Dynamic: true}},
		HandlerReg{Name: "records", Keyed: true, Handler: DefaultHandler{}, Schema: schema.Dataset{Dynamic: true}},
		HandlerReg{Name: "blocks", Handler: DefaultHandler{}, Schema: schema.Dataset{Dynamic: true}},
	)
	require.NoError(t, err)

	a := &anyenc.Arena{}
	for _, ds := range []string{"objects", "records", "blocks"} {
		require.NoError(t, ctrl.ApplyChange(ctx, Change{
			ObjectId: "obj1", Dataset: ds, VersionId: "v1",
			Records: []RecordChange{{Id: "r1", Upsert: true, Ops: []Op{
				{Type: OpSet, Path: []string{"k"}, Payload: a.NewString("v")},
			}}},
		}))
	}

	assert.NotContains(t, indexNames(metaColl.GetIndexes()), "idx__meta_sp_q")
	assert.Contains(t, indexNames(blocksColl.GetIndexes()), "idx__applySeq")
	assert.NotContains(t, indexNames(blocksColl.GetIndexes()), "idx__addSeq")
	assert.Contains(t, indexNames(keyedRecords.GetIndexes()), "idx__applySeq")
	assert.NotContains(t, indexNames(sharedObjects.GetIndexes()), "idx__applySeq")
	for _, coll := range []anystore.Collection{blocksColl, keyedRecords} {
		foundSparse := false
		for _, idx := range coll.GetIndexes() {
			if idx.Info().Name == "idx__applySeq" {
				foundSparse = idx.Info().Sparse
			}
		}
		assert.True(t, foundSparse, "idx__applySeq must be sparse")
	}
}

func TestUpgradeBaseline_IdempotentPreservesLocalTablesAndMarksLiveObjects(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "base.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	// Create derived collections that must be dropped alongside local/system collections that must survive.
	mustDrop := []string{"spaceA__detached", "_history_traces", "_history_meta"}
	mustKeep := []string{"l_custom_cache", "files_queue", "files_local", "spaceA__read_unread", "spaceA__read_frontier", "_reindex_local"}
	a := &anyenc.Arena{}
	seedDoc := func(collName, id string) {
		coll, cerr := db.Collection(ctx, collName)
		require.NoError(t, cerr)
		doc := a.NewObject()
		doc.Set("id", a.NewString(id))
		require.NoError(t, coll.UpsertOne(ctx, doc))
	}
	for _, name := range append(append([]string(nil), mustDrop...), mustKeep...) {
		seedDoc(name, "row1")
	}

	// Seed _meta with: one live object row, one deleted object row, and one space:<id> row.
	metaColl, err := db.Collection(ctx, MetaCollectionName)
	require.NoError(t, err)
	require.NoError(t, EnsureMetaIndexes(ctx, metaColl))
	require.NoError(t, WriteMetaRow(ctx, metaColl, MetaWrite{
		ObjectId:        "obj-live",
		SpaceId:         "spaceA",
		MaxAddSeq:       5,
		MaxApplySeq:     10,
		HandlerVersions: map[string]int{"payloads": 1},
	}))
	require.NoError(t, PersistDeletionMark(ctx, metaColl, DeletionMark{
		ObjectId: "obj-del",
		SpaceId:  "spaceA",
		ApplySeq: 12,
	}))
	_, err = LoadOrInitGeneration(ctx, metaColl, "spaceA")
	require.NoError(t, err)

	upgraded, err := UpgradeBaseline(ctx, db)
	require.NoError(t, err)
	assert.True(t, upgraded)

	names, err := db.GetCollectionNames(ctx)
	require.NoError(t, err)
	for _, dropped := range mustDrop {
		assert.NotContains(t, names, dropped)
	}
	for _, kept := range mustKeep {
		assert.Contains(t, names, kept)
	}

	liveRow, ok, err := ReadMetaRow(ctx, metaColl, "obj-live")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, map[string]int{ProtoUpgradeKey: 0}, liveRow.UpgradeVersions)

	delRow, ok, err := ReadMetaRow(ctx, metaColl, "obj-del")
	require.NoError(t, err)
	require.True(t, ok)
	assert.True(t, delRow.Deleted)
	assert.Empty(t, delRow.UpgradeVersions)

	// SupportedProtoVersion (1) > uv["*"] (0) marks obj-live stale even though payloads hv=1 did not bump!
	stale, err := StaleObjects(ctx, metaColl, "spaceA", map[string]int{"payloads": 1})
	require.NoError(t, err)
	assert.Equal(t, []string{"obj-live"}, stale)

	// Second call is a fast no-op and does not re-stamp rebuilt objects!
	require.NoError(t, WriteMetaRow(ctx, metaColl, MetaWrite{
		ObjectId:             "obj-live",
		SpaceId:              "spaceA",
		ClearUpgradeVersions: true,
	}))
	upgradedAgain, err := UpgradeBaseline(ctx, db)
	require.NoError(t, err)
	assert.False(t, upgradedAgain)
	liveAfter, _, err := ReadMetaRow(ctx, metaColl, "obj-live")
	require.NoError(t, err)
	assert.Empty(t, liveAfter.UpgradeVersions)
}

func TestUpgradeMarks_MergeByMinimum_RollbackAndLocalRoute(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "uv-mutants.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	metaColl, err := db.Collection(ctx, MetaCollectionName)
	require.NoError(t, err)
	for _, v := range []int{3, 2, 5} {
		require.NoError(t, WriteMetaRow(ctx, metaColl, MetaWrite{
			ObjectId:     "o-min",
			SpaceId:      "spaceA",
			UpgradeMarks: map[string]int{"d": v, ProtoUpgradeKey: v - 1},
		}))
	}
	minRow, ok, err := ReadMetaRow(ctx, metaColl, "o-min")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, map[string]int{"d": 2, ProtoUpgradeKey: 1}, minRow.UpgradeVersions)

	mkCtrl := func(objectId string) *Controller {
		c, cerr := NewController(ctx, objectId, db, HandlerReg{
			Name:          testDS,
			FormatVersion: 1,
			Handler:       DefaultHandler{},
			Schema: schema.Dataset{Fields: []schema.Field{
				{Id: "pin", Schema: schema.Leaf(schema.KindString), Scope: schema.ScopeLocal},
				{Id: "name", Schema: schema.Leaf(schema.KindString), Scope: schema.ScopeSynced},
			}},
		})
		require.NoError(t, cerr)
		c.SetSpaceId("spaceA")
		return c
	}
	mkCh := func(objectId, ver string, addSeq uint64, fv int) Change {
		a := &anyenc.Arena{}
		return Change{
			ObjectId: objectId, Dataset: testDS, VersionId: VersionId(ver), AddSeq: addSeq, FormatVersion: fv,
			Records: []RecordChange{{Id: "r1", Upsert: true, Ops: []Op{
				{Type: OpSet, Path: []string{"name"}, Payload: a.NewString(ver)},
			}}},
		}
	}

	// Step rollback, step panic, and AdvanceCursorWithUpgradeMark error leave zero marks in memory or on disk.
	c := mkCtrl("o-rb")
	boom := errors.New("boom")
	n, err := c.RunBatch(ctx, func(step func(BatchStepFn) error) error {
		if serr := step(func(sctx context.Context) error {
			_, _, aerr := c.ApplyChangeWithOptions(sctx, mkCh("o-rb", "v1", 1, 1), ApplyOptions{Cursor: &CursorPos{MaxAddSeq: 1}})
			return aerr
		}); serr != nil {
			return serr
		}
		return step(func(sctx context.Context) error {
			if _, _, aerr := c.ApplyChangeWithOptions(sctx, mkCh("o-rb", "v2", 2, 3), ApplyOptions{Cursor: &CursorPos{MaxAddSeq: 2}}); aerr != nil {
				return aerr
			}
			return boom
		})
	})
	require.ErrorIs(t, err, boom)
	assert.Equal(t, 1, n)
	assert.Empty(t, c.UpgradeVersions())
	rbRow, ok, err := ReadMetaRow(ctx, metaColl, "o-rb")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Empty(t, rbRow.UpgradeVersions)
	assert.Equal(t, uint64(1), rbRow.MaxAddSeq)

	func() {
		defer func() { _ = recover() }()
		_, _ = c.RunBatch(ctx, func(step func(BatchStepFn) error) error {
			return step(func(sctx context.Context) error {
				if _, _, aerr := c.ApplyChangeWithOptions(sctx, mkCh("o-rb", "v3", 3, 4), ApplyOptions{Cursor: &CursorPos{MaxAddSeq: 3}}); aerr != nil {
					return aerr
				}
				panic("injected panic")
			})
		})
	}()
	assert.Empty(t, c.UpgradeVersions())

	cAdv := mkCtrl("o-adv")
	require.ErrorIs(t, cAdv.AdvanceCursorWithUpgradeMark(ctx, CursorPos{MaxAddSeq: 5}, UpgradeMark{Key: ProtoUpgradeKey, Version: 1}, func(context.Context) error {
		return boom
	}), boom)
	assert.Empty(t, cAdv.UpgradeVersions())
	assert.Zero(t, cAdv.MaxAddSeq())
	_, ok, err = ReadMetaRow(ctx, metaColl, "o-adv")
	require.NoError(t, err)
	assert.False(t, ok)

	// RouteLocal apply never records an upgrade mark even if FormatVersion > registered.
	cLoc := mkCtrl("o-loc")
	require.NoError(t, cLoc.ApplyChange(ctx, mkCh("o-loc", "v1", 1, 1)))
	a := &anyenc.Arena{}
	_, _, err = cLoc.ApplyChangeWithOptions(ctx, Change{
		ObjectId: "o-loc", Dataset: testDS, VersionId: " local/v2", FormatVersion: 5, Route: RouteLocal,
		Records: []RecordChange{{Id: "r1", Ops: []Op{{Type: OpSet, Path: []string{"pin"}, Payload: a.NewString("p")}}}},
	}, ApplyOptions{PreserveCursor: true})
	require.NoError(t, err)
	assert.Empty(t, cLoc.UpgradeVersions())

	// ErrUnsupportedProtoVersion leaves zero side effects on records, cursor, and _meta.
	cProto := mkCtrl("o-proto")
	badProto := mkCh("o-proto", "v1", 1, 1)
	badProto.ProtoVersion = SupportedProtoVersion + 1
	require.ErrorIs(t, cProto.ValidateChange(badProto), ErrUnsupportedProtoVersion)
	require.ErrorIs(t, cProto.ApplyChange(ctx, badProto), ErrUnsupportedProtoVersion)
	assert.Zero(t, cProto.MaxAddSeq())
	assert.Empty(t, cProto.UpgradeVersions())
	rec, err := cProto.Lookup(ctx, testDS, "r1")
	require.NoError(t, err)
	assert.Nil(t, rec)
	_, ok, err = ReadMetaRow(ctx, metaColl, "o-proto")
	require.NoError(t, err)
	assert.False(t, ok)

	// ValidateChange keeps unstamped local writes (FormatVersion == 0) at current FormatVersion=2,
	// while normalizing explicit FormatVersion == 1 wire changes.
	cNorm, err := NewController(ctx, "o-norm", db, HandlerReg{
		Name:          testDS,
		FormatVersion: 2,
		Handler:       DefaultHandler{},
		NormalizeChange: func(ch *Change) (Change, bool) {
			out := *ch
			out.Records = []RecordChange{{Id: "r1", Upsert: true, Ops: []Op{
				{Type: OpSet, Path: []string{"direct"}, Payload: a.NewString("ok")},
			}}}
			return out, true
		},
		Schema: schema.Dataset{Fields: []schema.Field{
			{Id: "derived", Schema: schema.Leaf(schema.KindString), Scope: schema.ScopeDerived},
			{Id: "direct", Schema: schema.Leaf(schema.KindString), Scope: schema.ScopeSynced},
		}},
	})
	require.NoError(t, err)
	unstampedDerived := Change{
		ObjectId: "o-norm", Dataset: testDS, VersionId: "v1",
		Records: []RecordChange{{Id: "r1", Upsert: true, Ops: []Op{
			{Type: OpSet, Path: []string{"derived"}, Payload: a.NewString("bad")},
		}}},
	}
	assert.ErrorIs(t, cNorm.ValidateChange(unstampedDerived), ErrValidation)
	fv1Legacy := unstampedDerived
	fv1Legacy.FormatVersion = 1
	assert.NoError(t, cNorm.ValidateChange(fv1Legacy))

	// Non-synced routes (RouteLocal / RouteInjected) skip wire-format normalization.
	normCalled := false
	cLocal, err := NewController(ctx, "o-local-norm", db, HandlerReg{
		Name:          testDS,
		FormatVersion: 2,
		Handler:       DefaultHandler{},
		Schema: schema.Dataset{
			Fields: []schema.Field{
				{Id: "pinned", Schema: schema.Leaf(schema.KindString), Scope: schema.ScopeLocal},
				{Id: "acct", Schema: schema.Leaf(schema.KindString), Scope: schema.ScopeAccount},
			},
			Dynamic: true,
		},
		NormalizeChange: func(ch *Change) (Change, bool) {
			normCalled = true
			return *ch, true
		},
		FinalizeRecord: func(a *anyenc.Arena, doc *anyenc.Value) []LandedOp {
			if doc.GetString("src") == "x" && doc.GetString("derivedSum") != "X" {
				doc.Set("derivedSum", a.NewString("X"))
				return []LandedOp{{Type: OpSet, Path: []string{"derivedSum"}}}
			}
			return nil
		},
	})
	require.NoError(t, err)
	require.NoError(t, cLocal.ApplyChange(ctx, Change{
		ObjectId: "o-local-norm", Dataset: testDS, VersionId: "local:1", Route: RouteLocal,
		Records: []RecordChange{{Id: "r1", Upsert: true, Ops: []Op{
			{Type: OpSet, Path: []string{"pinned"}, Payload: a.NewString("yes")},
		}}},
	}))
	require.NoError(t, cLocal.ApplyChange(ctx, Change{
		ObjectId: "o-local-norm", Dataset: testDS, VersionId: "acct:1", Route: RouteInjected,
		Records: []RecordChange{{Id: "r1", Upsert: true, Ops: []Op{
			{Type: OpSet, Path: []string{"acct"}, Payload: a.NewString("ok")},
		}}},
	}))
	assert.False(t, normCalled)

	resFin, err := cLocal.ApplyChangeWithResult(ctx, Change{
		ObjectId: "o-local-norm", Dataset: testDS, VersionId: "v2", FormatVersion: 2, AddSeq: 1,
		Records: []RecordChange{{Id: "r1", Upsert: true, Ops: []Op{
			{Type: OpSet, Path: []string{"src"}, Payload: a.NewString("x")},
		}}},
	})
	require.NoError(t, err)
	require.Len(t, resFin.Records, 1)
	vFin, err := cLocal.LookupStored(ctx, testDS, "r1")
	require.NoError(t, err)
	assert.Equal(t, "X", vFin.GetString("derivedSum"))
}

func TestUpgradeMarks_ConcurrentRaiseDuringBatch(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "uv-race.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	c, err := NewController(ctx, "o1", db, HandlerReg{
		Name: testDS, FormatVersion: 1, Handler: DefaultHandler{}, Schema: schema.Dataset{Dynamic: true},
	})
	require.NoError(t, err)
	c.SetSpaceId("spaceA")
	c.SetApplySeqAllocator(NewApplySeqAllocator(nil))

	done := make(chan struct{})
	go func() {
		for i := uint64(1); i <= 300; i++ {
			c.RaiseMaxApplySeq(1000 + i)
		}
		close(done)
	}()
	a := &anyenc.Arena{}
	for i := range 20 {
		ch := Change{
			ObjectId: "o1", Dataset: testDS, VersionId: VersionId(fmt.Sprintf("v%03d", i)), AddSeq: uint64(i + 1),
			Records: []RecordChange{{Id: "r1", Upsert: true, Ops: []Op{
				{Type: OpSet, Path: []string{"a"}, Payload: a.NewString("x")},
			}}},
		}
		_, err = c.RunBatch(ctx, func(step func(BatchStepFn) error) error {
			return step(func(sctx context.Context) error {
				_, _, aerr := c.ApplyChangeWithOptions(sctx, ch, ApplyOptions{Cursor: &CursorPos{MaxAddSeq: ch.AddSeq}})
				return aerr
			})
		})
		require.NoError(t, err)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("RaiseMaxApplySeq goroutine timed out")
	}
	require.NoError(t, c.ApplyChange(ctx, Change{
		ObjectId: "o1", Dataset: testDS, VersionId: "v999", AddSeq: 99,
		Records: []RecordChange{{Id: "r1", Upsert: true, Ops: []Op{
			{Type: OpSet, Path: []string{"a"}, Payload: a.NewString("z")},
		}}},
	}))
	metaColl, err := db.OpenCollection(ctx, MetaCollectionName)
	require.NoError(t, err)
	row, ok, err := ReadMetaRow(ctx, metaColl, "o1")
	require.NoError(t, err)
	require.True(t, ok)
	assert.GreaterOrEqual(t, row.MaxApplySeq, uint64(1300))
}

type uvHookCountHandler struct {
	DefaultHandler
	creates int
}

func (h *uvHookCountHandler) BeforeCreate(*ChangeCtx, *RecordChange, *Sink) error {
	h.creates++
	return nil
}

func TestUpgradeMarks_NormalizerScopeRouteAndPersistence(t *testing.T) {
	ctx := context.Background()

	t.Run("normalizer_scope_and_route_preserved", func(t *testing.T) {
		db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "ns.db"), nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		h := &uvHookCountHandler{}
		calls := 0
		ctrl, err := NewController(ctx, "obj1", db, HandlerReg{
			Name: testDS, FormatVersion: 2, Handler: h, Schema: schema.Dataset{
				Fields:  []schema.Field{{Id: "loc", Schema: schema.Leaf(schema.KindString), Scope: schema.ScopeLocal}},
				Dynamic: true,
			},
			NormalizeChange: func(ch *Change) (Change, bool) {
				calls++
				out := *ch
				out.Route = RouteLocal
				return out, true
			},
		})
		require.NoError(t, err)
		a := &anyenc.Arena{}
		mk := func(v string, fv int, field string) Change {
			return Change{
				ObjectId: "obj1", Dataset: testDS, VersionId: VersionId(v), AddSeq: 1, FormatVersion: fv,
				Records: []RecordChange{{Id: "r-" + v, Upsert: true, Ops: []Op{{Type: OpSet, Path: []string{field}, Payload: a.NewString(v)}}}},
			}
		}
		require.NoError(t, ctrl.ApplyChange(ctx, mk("v1", 2, "k")))
		assert.Equal(t, 0, calls)
		require.NoError(t, ctrl.ApplyChange(ctx, mk("v2", 1, "k")))
		assert.Equal(t, 1, calls)
		assert.Equal(t, 2, h.creates)

		// Normalizer attempting to switch Route to RouteLocal cannot bypass synced scope checks.
		locCh := mk("v3", 1, "loc")
		assert.ErrorIs(t, ctrl.ValidateChange(locCh), ErrValidation)
		resLoc, err := ctrl.ApplyChangeWithResult(ctx, locCh)
		require.NoError(t, err)
		assert.Len(t, resLoc.Rejections, 1)
	})

	t.Run("marks_persist_on_every_path", func(t *testing.T) {
		db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "persist.db"), nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		mk := func(id string) *Controller {
			c, cerr := NewController(ctx, id, db, HandlerReg{Name: testDS, FormatVersion: 2, Handler: DefaultHandler{}, Schema: schema.Dataset{Dynamic: true}})
			require.NoError(t, cerr)
			c.SetSpaceId("spaceA")
			return c
		}
		proto := UpgradeMark{Key: ProtoUpgradeKey, Version: SupportedProtoVersion}
		a := &anyenc.Arena{}
		newer := Change{
			ObjectId: "o-apply", Dataset: testDS, VersionId: "v1", AddSeq: 1, FormatVersion: 3,
			Records: []RecordChange{{Id: "r1", Upsert: true, Ops: []Op{{Type: OpSet, Path: []string{"k"}, Payload: a.NewString("x")}}}},
		}
		paths := map[string]func(c *Controller) error{
			"cursor": func(c *Controller) error {
				return c.AdvanceCursorWithUpgradeMark(ctx, CursorPos{MaxAddSeq: 1}, proto, nil)
			},
			"in_tx": func(c *Controller) error {
				tx, terr := db.WriteTx(ctx)
				require.NoError(t, terr)
				if merr := c.MarkUpgradeInTx(tx.Context(), proto); merr != nil {
					_ = tx.Rollback()
					return merr
				}
				return tx.Commit()
			},
			"in_batch": func(c *Controller) error {
				_, berr := c.RunBatch(ctx, func(step func(BatchStepFn) error) error {
					return step(func(sctx context.Context) error { return c.MarkUpgradeInTx(sctx, proto) })
				})
				return berr
			},
		}
		want := map[string]int{ProtoUpgradeKey: SupportedProtoVersion}
		for name, run := range paths {
			id := "o-" + name
			require.NoError(t, run(mk(id)), name)
			assert.Equal(t, want, mk(id).UpgradeVersions(), name)
		}
		c := mk("o-apply")
		_, err = c.RunBatch(ctx, func(step func(BatchStepFn) error) error {
			return step(func(sctx context.Context) error {
				_, _, aerr := c.ApplyChangeWithOptions(sctx, newer, ApplyOptions{Cursor: &CursorPos{MaxAddSeq: 1}})
				return aerr
			})
		})
		require.NoError(t, err)
		assert.Equal(t, map[string]int{testDS: 2}, mk("o-apply").UpgradeVersions())
	})

	t.Run("mark_semantics_and_fresh_db_baseline", func(t *testing.T) {
		same := map[string]int{ProtoUpgradeKey: SupportedProtoVersion}
		assert.Empty(t, StaleUpgradeMarks(same, SupportedProtoVersion, nil))
		assert.Equal(t, same, UnsatisfiedUpgradeMarks(same, SupportedProtoVersion, nil))
		gone := map[string]int{"gone": 1}
		assert.Equal(t, gone, UnsatisfiedUpgradeMarks(gone, SupportedProtoVersion, map[string]int{testDS: 1}))

		db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "fresh.db"), nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		upgraded, err := UpgradeBaseline(ctx, db)
		require.NoError(t, err)
		assert.False(t, upgraded)
		metaColl, err := db.OpenCollection(ctx, MetaCollectionName)
		require.NoError(t, err)
		require.NoError(t, WriteMetaRow(ctx, metaColl, MetaWrite{
			ObjectId: "obj-new", SpaceId: "spaceA", MaxAddSeq: 3, HandlerVersions: map[string]int{"blocks": 1},
		}))
		upgraded, err = UpgradeBaseline(ctx, db)
		require.NoError(t, err)
		assert.False(t, upgraded)
		row, ok, err := ReadMetaRow(ctx, metaColl, "obj-new")
		require.NoError(t, err)
		require.True(t, ok)
		assert.Empty(t, row.UpgradeVersions)
	})
}
