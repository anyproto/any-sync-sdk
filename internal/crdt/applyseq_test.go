package crdt

import (
	"context"
	"path/filepath"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newApplySeqController builds a Controller wired with an allocator
// seeded at `seed`, the standard DefaultHandler dataset, and a _meta
// collection — the minimal applySeq-enabled apply environment.
func newApplySeqController(t *testing.T, seed uint64) (*Controller, anystore.Collection) {
	t.Helper()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "applyseq.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	ctrl, err := NewController(ctx, "obj1", db, HandlerReg{Name: testDS, Handler: DefaultHandler{}, Schema: dynSchema})
	require.NoError(t, err)
	ctrl.SetSpaceId("s")
	ctrl.SetApplySeqAllocator(NewApplySeqAllocator(func(context.Context) (uint64, error) {
		return seed, nil
	}))
	metaColl, err := db.Collection(ctx, MetaCollectionName)
	require.NoError(t, err)
	require.NoError(t, EnsureMetaIndexes(ctx, metaColl))
	return ctrl, metaColl
}

func applySeqChange(versionId VersionId, recId string, ops ...Op) Change {
	return Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion,
		ChangeId: "ch-" + string(versionId), VersionId: versionId,
		Records: []RecordChange{{Id: recId, Upsert: true, Ops: ops}},
	}
}

// Every apply — DAG-borne or Local — allocates an ascending applySeq,
// stamps it on the written records, and persists the per-object max in
// the same tx. The allocator seeds past the supplied max.
func TestApplySeq_StampsAndPersists(t *testing.T) {
	ctrl, metaColl := newApplySeqController(t, 100)
	arena := &anyenc.Arena{}

	// DAG-style change.
	res, err := ctrl.ApplyChangeWithResult(ctx, applySeqChange("v1", "r1",
		Op{Type: OpSet, Path: []string{"name"}, Payload: arena.NewString("a")}))
	require.NoError(t, err)
	assert.Equal(t, uint64(101), res.ApplySeq, "first allocation past the seed")

	rec := ctrl.Get(ctx, testDS, "r1")
	require.NotNil(t, rec)
	assert.Equal(t, 101, rec.GetInt(ApplySeqField))

	// Local change (no DAG, no AddSeq) — the axis still advances. The
	// dataset schema must declare the field local for the class check.
	res2, err := ctrl.ApplyChangeWithResult(ctx, applySeqChange("v2", "r1",
		Op{Type: OpSet, Path: []string{"name"}, Payload: arena.NewString("b")}))
	require.NoError(t, err)
	assert.Equal(t, uint64(102), res2.ApplySeq)

	rec = ctrl.Get(ctx, testDS, "r1")
	assert.Equal(t, 102, rec.GetInt(ApplySeqField), "record stamp advanced")

	// Per-object meta watermark persisted; feed sees the object.
	metaRow, _, err := ReadMetaRow(ctx, metaColl, "obj1")
	require.NoError(t, err)
	assert.Equal(t, uint64(102), metaRow.MaxApplySeq)

	rows, err := QueryChangedObjects(ctx, metaColl, ChangedObjectsQuery{SpaceId: "s", Since: 101})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	assert.Equal(t, ObjectSeq{ObjectId: "obj1", ApplySeq: 102}, rows[0])
}

// A tombstoning change carries the applySeq onto the tombstone so
// deletion streaming surfaces it past a cursor.
func TestApplySeq_OnTombstone(t *testing.T) {
	ctrl, _ := newApplySeqController(t, 0)
	arena := &anyenc.Arena{}

	_, err := ctrl.ApplyChangeWithResult(ctx, applySeqChange("v1", "r1",
		Op{Type: OpSet, Path: []string{"name"}, Payload: arena.NewString("a")}))
	require.NoError(t, err)

	res, err := ctrl.ApplyChangeWithResult(ctx, applySeqChange("v2", "r1", Op{Type: OpDelete}))
	require.NoError(t, err)
	assert.Equal(t, uint64(2), res.ApplySeq)

	tomb := ctrl.Get(ctx, testDS, "r1")
	require.NotNil(t, tomb)
	require.NotNil(t, tomb.Get(DeletedAtField), "tombstoned")
	assert.Equal(t, 2, tomb.GetInt(ApplySeqField))
}

// Without an allocator (unit-test / no-feed mode) nothing is stamped
// and the result carries zero — fully backward compatible.
func TestApplySeq_NoAllocatorIsNoop(t *testing.T) {
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "noalloc.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	ctrl, err := NewController(ctx, "obj1", db, HandlerReg{Name: testDS, Handler: DefaultHandler{}, Schema: dynSchema})
	require.NoError(t, err)
	arena := &anyenc.Arena{}

	res, err := ctrl.ApplyChangeWithResult(ctx, applySeqChange("v1", "r1",
		Op{Type: OpSet, Path: []string{"name"}, Payload: arena.NewString("a")}))
	require.NoError(t, err)
	assert.Zero(t, res.ApplySeq)
	rec := ctrl.Get(ctx, testDS, "r1")
	require.NotNil(t, rec)
	assert.Nil(t, rec.Get(ApplySeqField))
}

// The allocator seeds lazily exactly once and hands out strictly
// ascending values afterwards.
func TestApplySeqAllocator_SeedOnce(t *testing.T) {
	calls := 0
	a := NewApplySeqAllocator(func(context.Context) (uint64, error) {
		calls++
		return 41, nil
	})
	n1, err := a.Next(ctx)
	require.NoError(t, err)
	n2, err := a.Next(ctx)
	require.NoError(t, err)
	assert.Equal(t, uint64(42), n1)
	assert.Equal(t, uint64(43), n2)
	assert.Equal(t, 1, calls, "seedFn runs once")
}

func TestApplySeq_UntouchedWhenNothingLands(t *testing.T) {
	ctrl, metaColl := newApplySeqController(t, 10)
	arena := &anyenc.Arena{}

	seed := applySeqChange("v5", "r1",
		Op{Type: OpSet, Path: []string{"name"}, Payload: arena.NewString("live")},
		Op{Type: OpSet, Path: []string{"tags"}, Payload: recordPayload(arena, map[string]any{})},
	)
	seed.Records[0].Ops[1] = Op{Type: OpAddToSet, Path: []string{"tags"}, Payload: arena.NewString("t1")}
	seed.AddSeq = 5
	res, err := ctrl.ApplyChangeWithResult(ctx, seed)
	require.NoError(t, err)
	require.Equal(t, uint64(11), res.ApplySeq)

	// Gated-out older $set, duplicate $addToSet, absent $pull, and zero $inc on existing number.
	_, err = ctrl.ApplyChangeWithResult(ctx, applySeqChange("v6", "r1",
		Op{Type: OpSet, Path: []string{"count"}, Payload: arena.NewNumberInt(3)},
	))
	require.NoError(t, err)

	for _, noop := range []Change{
		{
			ObjectId: "obj1", Dataset: testDS, VersionId: "v2", AddSeq: 9, DataVersion: testDataVersion,
			Records: []RecordChange{{Id: "r1", Ops: []Op{{Type: OpSet, Path: []string{"name"}, Payload: arena.NewString("stale")}}}},
		},
		{
			ObjectId: "obj1", Dataset: testDS, VersionId: "v7", AddSeq: 10, DataVersion: testDataVersion,
			Records: []RecordChange{{Id: "r1", Ops: []Op{
				{Type: OpAddToSet, Path: []string{"tags"}, Payload: arena.NewString("t1")},
				{Type: OpPull, Path: []string{"tags"}, Payload: arena.NewString("absent")},
				{Type: OpInc, Path: []string{"count"}, Payload: arena.NewNumberInt(0)},
			}}},
		},
		{
			ObjectId: "obj1", Dataset: testDS, VersionId: "v8", AddSeq: 11, DataVersion: testDataVersion,
			Records: []RecordChange{{Id: "missing", Ops: []Op{{Type: OpSet, Path: []string{"name"}, Payload: arena.NewString("x")}}}},
		},
	} {
		nres, nerr := ctrl.ApplyChangeWithResult(ctx, noop)
		require.NoError(t, nerr)
		assert.Zero(t, nres.ApplySeq)
		assert.Empty(t, nres.Records[0].LandedOps)
		assert.False(t, nres.Records[0].Wrote)
	}

	rec := ctrl.Get(ctx, testDS, "r1")
	require.NotNil(t, rec)
	assert.Equal(t, 12, rec.GetInt(ApplySeqField))
	assert.Equal(t, 5, rec.GetInt(AddSeqField))

	metaRow, _, err := ReadMetaRow(ctx, metaColl, "obj1")
	require.NoError(t, err)
	assert.Equal(t, uint64(12), metaRow.MaxApplySeq)
	assert.Equal(t, uint64(11), metaRow.MaxAddSeq, "replay cursor still advances on synced no-op changes")

	changed, err := ctrl.ChangedSince(ctx, testDS, 12)
	require.NoError(t, err)
	assert.False(t, changed)
}

func TestApplyHook_LazyStateSeqSkipsZeroLanded(t *testing.T) {
	ctrl, _ := newApplySeqController(t, 20)
	arena := &anyenc.Arena{}

	var forceStateAlloc bool
	ctrl.SetApplyHook(func(_ context.Context, _ *Change, _ []string, res *ApplyResult) error {
		if forceStateAlloc {
			res.EnsureStateSeq()
		}
		return nil
	})

	seed, err := ctrl.ApplyChangeWithResult(ctx, applySeqChange("v5", "r1",
		Op{Type: OpSet, Path: []string{"name"}, Payload: arena.NewString("live")},
	))
	require.NoError(t, err)
	assert.Equal(t, uint64(21), seed.ApplySeq)
	assert.Equal(t, uint64(21), seed.StateSeq)

	// Zero-landed change with hook installed does not burn a sequence number unless EnsureStateSeq is requested.
	noop := Change{
		ObjectId: "obj1", Dataset: testDS, VersionId: "v2", AddSeq: 2, DataVersion: testDataVersion,
		Records: []RecordChange{{Id: "r1", Ops: []Op{{Type: OpSet, Path: []string{"name"}, Payload: arena.NewString("stale")}}}},
	}
	resNoop, err := ctrl.ApplyChangeWithResult(ctx, noop)
	require.NoError(t, err)
	assert.Zero(t, resNoop.ApplySeq)
	assert.Zero(t, resNoop.StateSeq)

	nextSeq, err := ctrl.applySeqs.Next(ctx)
	require.NoError(t, err)
	assert.Equal(t, uint64(22), nextSeq, "zero-landed apply must not burn allocator sequence")

	forceStateAlloc = true
	noop.AddSeq = 3
	resForced, err := ctrl.ApplyChangeWithResult(ctx, noop)
	require.NoError(t, err)
	assert.Zero(t, resForced.ApplySeq, "no CRDT record mutated")
	assert.Equal(t, uint64(23), resForced.StateSeq, "hook-requested StateSeq allocated lazily")
}
