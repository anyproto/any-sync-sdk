package crdt

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"
	"github.com/anyproto/lexid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestBatch_ManyChangesOneTransaction applies 200 changes inside a single
// WriteTx and verifies all records land atomically.
func TestBatch_ManyChangesOneTransaction(t *testing.T) {
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "batch.db"), nil)
	require.NoError(t, err)
	defer db.Close()
	metaColl, err := db.Collection(ctx, MetaCollectionName)
	require.NoError(t, err)

	ctrl, err := NewController(ctx, "obj1", db, HandlerReg{Name: testDS, Handler: DefaultHandler{}, Schema: dynSchema})
	require.NoError(t, err)

	lx := lexid.Must(lexid.CharsAllNoEscape, 4, 100)
	var prev string
	arena := &anyenc.Arena{}

	// Batch: one outer WriteTx, 200 changes.
	tx, err := db.WriteTx(ctx)
	require.NoError(t, err)
	txCtx := tx.Context()

	const N = 200
	for i := 0; i < N; i++ {
		prev = lx.Next(prev)
		ch := Change{
			ObjectId:    "obj1",
			Dataset:     testDS,
			ChangeId:    fmt.Sprintf("ch%d", i),
			VersionId:   VersionId(prev),
			DataVersion: testDataVersion,
			AddSeq:      uint64(i + 1),
			Records: []RecordChange{{
				Id:     fmt.Sprintf("r%d", i),
				Upsert: true,
				Ops: []Op{{
					Type:    OpSet,
					Payload: recordPayload(arena, map[string]any{"idx": i}),
				}},
			}},
		}
		require.NoError(t, ctrl.ApplyChange(txCtx, ch))
	}

	// Persist meta inside the same tx.
	require.NoError(t, ctrl.PersistMeta(txCtx, metaColl))
	require.NoError(t, tx.Commit())

	// Verify all records exist.
	for i := 0; i < N; i++ {
		rec := ctrl.Get(ctx, testDS, fmt.Sprintf("r%d", i))
		require.NotNilf(t, rec, "r%d missing", i)
		assert.Equal(t, i, rec.GetInt("idx"))
	}
	assert.Equal(t, uint64(N), ctrl.MaxAddSeq())

	// Verify meta persisted.
	metaRow, _, err := ReadMetaRow(ctx, metaColl, "obj1")
	require.NoError(t, err)
	assert.Equal(t, uint64(N), metaRow.MaxAddSeq)
}

// TestBatch_RollbackLeavesDBClean verifies that a rolled-back batch
// leaves zero trace in the database.
func TestBatch_RollbackLeavesDBClean(t *testing.T) {
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "rollback.db"), nil)
	require.NoError(t, err)
	defer db.Close()

	ctrl, err := NewController(ctx, "obj1", db, HandlerReg{Name: testDS, Handler: DefaultHandler{}, Schema: dynSchema})
	require.NoError(t, err)
	arena := &anyenc.Arena{}

	// Begin a tx, apply some changes, then rollback.
	tx, err := db.WriteTx(ctx)
	require.NoError(t, err)
	txCtx := tx.Context()

	require.NoError(t, ctrl.ApplyChange(txCtx, Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion,
		ChangeId: "ch1", VersionId: "v1", AddSeq: 1,
		Records: []RecordChange{{
			Id: "r1", Upsert: true,
			Ops: []Op{{Type: OpSet, Payload: recordPayload(arena, map[string]any{"name": "ghost"})}},
		}},
	}))
	require.NoError(t, tx.Rollback())

	// Record should NOT exist after rollback.
	assert.Nil(t, ctrl.Get(ctx, testDS, "r1"))
}

// TestBatch_ReopenPersistsState verifies that records and metadata survive
// a DB close + reopen cycle.
func TestBatch_ReopenPersistsState(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "reopen.db")
	arena := &anyenc.Arena{}

	// Phase 1: write data.
	{
		db, err := anystore.Open(ctx, dbPath, nil)
		require.NoError(t, err)
		metaColl, err := db.Collection(ctx, MetaCollectionName)
		require.NoError(t, err)

		ctrl, err := NewController(ctx, "obj1", db, HandlerReg{Name: testDS, Handler: DefaultHandler{}, Schema: dynSchema})
		require.NoError(t, err)

		ch := Change{
			ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion,
			ChangeId: "ch1", VersionId: "v1", AddSeq: 42,
			Records: []RecordChange{{
				Id: "r1", Upsert: true,
				Ops: []Op{{Type: OpSet, Payload: recordPayload(arena, map[string]any{"name": "persistent"})}},
			}},
		}
		require.NoError(t, ctrl.ApplyChange(ctx, ch))
		require.NoError(t, ctrl.PersistMeta(ctx, metaColl))
		require.NoError(t, db.Close())
	}

	// Phase 2: reopen and verify.
	{
		db, err := anystore.Open(ctx, dbPath, nil)
		require.NoError(t, err)
		defer db.Close()
		metaColl, err := db.Collection(ctx, MetaCollectionName)
		require.NoError(t, err)

		ctrl, err := NewController(ctx, "obj1", db, HandlerReg{Name: testDS, Handler: DefaultHandler{}, Schema: dynSchema})
		require.NoError(t, err)

		// Load metadata.
		_, err = ctrl.LoadAndSeedMeta(ctx, metaColl)
		require.NoError(t, err)
		assert.Equal(t, uint64(42), ctrl.MaxAddSeq())

		// Record survives.
		rec := ctrl.Get(ctx, testDS, "r1")
		require.NotNil(t, rec)
		assert.Equal(t, "persistent", rec.GetString("name"))
		assert.Equal(t, VersionId("v1"), GetRecordVersion(rec, "name"))
	}
}

type batchTestStamper struct{ DefaultHandler }

func (batchTestStamper) StampObject(ctx *ChangeCtx, sink *Sink) {
	a := &anyenc.Arena{}
	sink.DeriveOnce(Op{Type: OpSet, Path: []string{"modifiedAt"}, Payload: a.NewNumberInt(int(ctx.Change.Timestamp))})
	sink.DeriveOnce(Op{Type: OpSet, Path: []string{"modifiedBy"}, Payload: a.NewString(ctx.Change.Creator)})
}

type batchRejectBadHandler struct{ DefaultHandler }

func (batchRejectBadHandler) BeforeCreate(_ *ChangeCtx, rec *RecordChange, sink *Sink) error {
	kept := make([]Op, 0, len(rec.Ops))
	for i, op := range rec.Ops {
		if len(op.Path) == 1 && op.Path[0] == "bad" {
			sink.RejectOp(i, errors.New("bad field"))
			continue
		}
		kept = append(kept, op)
	}
	rec.Ops = kept
	return nil
}

func (batchRejectBadHandler) BeforeModify(_ *ChangeCtx, _ *RecordChange, op *Op, _ *Sink) error {
	if len(op.Path) == 1 && op.Path[0] == "bad" {
		return errors.New("bad field")
	}
	return nil
}

func TestObjectStamper_ZeroIncUpsertRaceAndCreationMarkerLandedOps(t *testing.T) {
	a := &anyenc.Arena{}
	runOrder := func(order []Change) string {
		db, err := anystore.Open(ctx, ":memory:", &anystore.Config{InMemory: true})
		require.NoError(t, err)
		defer db.Close()
		shared, err := db.Collection(ctx, "space_objects")
		require.NoError(t, err)
		c, err := NewControllerWithShared(ctx, "obj1", db, SharedCollections{"objects": shared},
			HandlerReg{Name: "objects", Handler: batchTestStamper{}, Schema: dynSchema},
			HandlerReg{Name: testDS, Handler: DefaultHandler{}, Schema: dynSchema},
		)
		require.NoError(t, err)
		c.SetApplySeqAllocator(NewApplySeqAllocator(nil))

		_, err = c.ApplyChangeWithResult(ctx, Change{
			ObjectId: "obj1", Dataset: "objects", DataVersion: testDataVersion,
			ChangeId: "c0", VersionId: "v0", Timestamp: 100, Creator: "acct-0",
			Records: []RecordChange{{Id: "obj1", Upsert: true, Ops: []Op{{Type: OpSet, Path: []string{"name"}, Payload: a.NewString("n")}}}},
		})
		require.NoError(t, err)

		for _, ch := range order {
			res, aerr := c.ApplyChangeWithResult(ctx, ch)
			require.NoError(t, aerr)
			for _, ar := range res.Records {
				for _, lop := range ar.LandedOps {
					assert.False(t, len(lop.Path) > 0 && lop.Path[0] == VersionsKey, "internal _ver path leaked in LandedOps: %+v", lop)
				}
			}
		}
		objRow := c.Get(ctx, "objects", "obj1")
		require.NotNil(t, objRow)
		return fmt.Sprintf("%d:%s", objRow.GetInt("modifiedAt"), objRow.GetString("modifiedBy"))
	}

	ch1 := Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion,
		ChangeId: "c1", VersionId: "v1", Timestamp: 200, Creator: "acct-1",
		Records: []RecordChange{{Id: "r1", Upsert: true, Ops: []Op{{Type: OpInc, Path: []string{"n"}, Payload: a.NewNumberFloat64(0)}}}},
	}
	ch2 := Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion,
		ChangeId: "c2", VersionId: "v2", Timestamp: 300, Creator: "acct-2",
		Records: []RecordChange{{Id: "r1", Upsert: true, Ops: []Op{{Type: OpInc, Path: []string{"n"}, Payload: a.NewNumberFloat64(0)}}}},
	}
	assert.Equal(t, "300:acct-2", runOrder([]Change{ch1, ch2}))
	assert.Equal(t, "300:acct-2", runOrder([]Change{ch2, ch1}))
}

func TestRejectionIndexMappingAfterFilterOp(t *testing.T) {
	db, err := anystore.Open(ctx, ":memory:", &anystore.Config{InMemory: true})
	require.NoError(t, err)
	defer db.Close()
	c, err := NewController(ctx, "obj1", db, HandlerReg{Name: testDS, Handler: batchRejectBadHandler{}, Schema: dynSchema})
	require.NoError(t, err)
	a := &anyenc.Arena{}
	ops := func() []Op {
		return []Op{
			{Type: "$push", Path: []string{"x"}, Payload: a.NewString("p")},
			{Type: OpSet, Path: []string{"bad"}, Payload: a.NewString("b")},
			{Type: OpSet, Path: []string{"good"}, Payload: a.NewString("g")},
		}
	}
	for _, tc := range []struct {
		ver    VersionId
		upsert bool
	}{{"v1", true}, {"v2", false}} {
		res, aerr := c.ApplyChangeWithResult(ctx, Change{
			ObjectId: "obj1", Dataset: testDS, VersionId: tc.ver, DataVersion: testDataVersion,
			Records: []RecordChange{{Id: "r1", Upsert: tc.upsert, Ops: ops()}},
		})
		require.NoError(t, aerr)
		require.Len(t, res.Rejections, 2)
		assert.Equal(t, 0, res.Rejections[0].OpIndex)
		assert.Equal(t, 1, res.Rejections[1].OpIndex)
		assert.Equal(t, "g", c.Get(ctx, testDS, "r1").GetString("good"))
	}
}

func TestRunBatch_RetainsPostDocsRestoresAbsentAndCleansUpOnPanic(t *testing.T) {
	db, err := anystore.Open(ctx, ":memory:", &anystore.Config{InMemory: true})
	require.NoError(t, err)
	defer db.Close()
	shared, err := db.Collection(ctx, "space_objects")
	require.NoError(t, err)
	c, err := NewControllerWithShared(ctx, "obj1", db, SharedCollections{"objects": shared},
		HandlerReg{Name: "objects", Handler: batchTestStamper{}, Schema: dynSchema},
		HandlerReg{Name: testDS, Handler: DefaultHandler{}, Schema: dynSchema},
	)
	require.NoError(t, err)
	c.SetApplySeqAllocator(NewApplySeqAllocator(nil))
	c.SetPostDocFilter(func(string, string) bool { return true })

	a := &anyenc.Arena{}
	// First data apply before `objects` row exists sets st.absent=true; rolling back the step restores absent=false.
	_, _ = c.RunBatch(ctx, func(step func(BatchStepFn) error) error {
		_ = step(func(stepCtx context.Context) error {
			_, _, aerr := c.ApplyChangeWithOptions(stepCtx, Change{
				ObjectId: "obj1", Dataset: testDS, VersionId: "v1", Timestamp: 100, Creator: "a1", DataVersion: testDataVersion,
				Records: []RecordChange{{Id: "r1", Upsert: true, Ops: []Op{{Type: OpSet, Path: []string{"k"}, Payload: a.NewString("x")}}}},
			}, ApplyOptions{PreserveCursor: true})
			require.NoError(t, aerr)
			return errors.New("abort step")
		})
		return errors.New("abort batch")
	})
	assert.False(t, c.objectStampers[0].absent, "rolled-back step must restore objectStamper.absent")

	// Panic after a succeeded step inside RunBatch rolls back writes and restores watermarks/batch state.
	seqBeforePanic := c.maxApplySeq.Load()
	addBeforePanic := c.MaxAddSeq()
	assert.Panics(t, func() {
		_, _ = c.RunBatch(ctx, func(step func(BatchStepFn) error) error {
			require.NoError(t, step(func(stepCtx context.Context) error {
				pos := CursorPos{MaxAddSeq: 42}
				_, _, aerr := c.ApplyChangeWithOptions(stepCtx, Change{
					ObjectId: "obj1", Dataset: testDS, VersionId: "vp1", Timestamp: 110, Creator: "a1", DataVersion: testDataVersion,
					Records: []RecordChange{{Id: "r_panic", Upsert: true, Ops: []Op{{Type: OpSet, Path: []string{"k"}, Payload: a.NewString("gone")}}}},
				}, ApplyOptions{Cursor: &pos})
				return aerr
			}))
			panic("boom")
		})
	})
	assert.False(t, c.InBatch())
	assert.Equal(t, seqBeforePanic, c.maxApplySeq.Load())
	assert.Equal(t, addBeforePanic, c.MaxAddSeq())
	assert.Empty(t, c.batchColls)
	assert.Empty(t, c.batchOpened)
	assert.Nil(t, c.Get(ctx, testDS, "r_panic"))

	// Seed objects row, then verify PostDoc clones and lazy EnsureStateSeq inside RunBatch survive pool reuse.
	require.NoError(t, c.ApplyChange(ctx, Change{
		ObjectId: "obj1", Dataset: "objects", VersionId: "v0", Timestamp: 50, Creator: "a0", DataVersion: testDataVersion,
		Records: []RecordChange{{Id: "obj1", Upsert: true, Ops: []Op{{Type: OpSet, Path: []string{"name"}, Payload: a.NewString("n")}}}},
	}))

	side, err := db.Collection(ctx, "side")
	require.NoError(t, err)
	c.SetApplyHook(func(txCtx context.Context, ch *Change, _ []string, res *ApplyResult) error {
		if ch.Dataset != testDS {
			return nil
		}
		seq := res.EnsureStateSeq()
		doc := (&anyenc.Arena{}).NewObject()
		doc.Set("id", (&anyenc.Arena{}).NewString(string(ch.VersionId)))
		doc.Set("ss", (&anyenc.Arena{}).NewNumberInt(int(seq)))
		return side.UpsertOne(txCtx, doc)
	})

	var snapDoc string
	var stampDoc string
	committed, err := c.RunBatch(ctx, func(step func(BatchStepFn) error) error {
		return step(func(stepCtx context.Context) error {
			res, _, aerr := c.ApplyChangeWithOptions(stepCtx, Change{
				ObjectId: "obj1", Dataset: testDS, VersionId: "v2", Timestamp: 200, Creator: "a2", DataVersion: testDataVersion,
				Records: []RecordChange{{Id: "r1", Upsert: true, Ops: []Op{{Type: OpSet, Path: []string{"k"}, Payload: a.NewString(strings.Repeat("v", 256))}}}},
			}, ApplyOptions{PreserveCursor: true})
			require.NoError(t, aerr)
			require.NotNil(t, res.Records[0].PostDoc)
			require.Len(t, res.ObjectStamps, 1)
			require.NotNil(t, res.ObjectStamps[0].PostDoc)
			snapDoc = res.Records[0].PostDoc.String()
			stampDoc = res.ObjectStamps[0].PostDoc.String()
			// Reuse arenas heavily afterwards and check retained PostDocs did not alias pooled buffers.
			res2, _, aerr2 := c.ApplyChangeWithOptions(stepCtx, Change{
				ObjectId: "obj1", Dataset: testDS, VersionId: "v3", Timestamp: 300, Creator: "a3", DataVersion: testDataVersion,
				Records: []RecordChange{{Id: "r1", Ops: []Op{{Type: OpSet, Path: []string{"k"}, Payload: a.NewString("later")}}}},
			}, ApplyOptions{PreserveCursor: true})
			require.NoError(t, aerr2)
			assert.Equal(t, snapDoc, res.Records[0].PostDoc.String())
			assert.Equal(t, stampDoc, res.ObjectStamps[0].PostDoc.String())
			assert.NotEqual(t, snapDoc, res2.Records[0].PostDoc.String())
			return nil
		})
	})
	require.NoError(t, err)
	assert.Equal(t, 1, committed)

	cnt, err := side.Find(query.Key{Path: []string{"ss"}, Filter: query.NewComp(query.CompOpGt, 0)}).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 2, cnt)
}
