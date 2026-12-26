package crdt

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/schema"
)

func TestStaleDatasets(t *testing.T) {
	tests := []struct {
		name       string
		stored     map[string]int
		registered map[string]int
		want       []string
	}{
		{
			name:       "nothing stored — a fresh object is never stale",
			registered: map[string]int{"blocks": 2},
		},
		{
			name:       "same version",
			stored:     map[string]int{"blocks": 2},
			registered: map[string]int{"blocks": 2},
		},
		{
			name:       "bumped version",
			stored:     map[string]int{"blocks": 1},
			registered: map[string]int{"blocks": 2},
			want:       []string{"blocks"},
		},
		{
			name:       "rolled back version still counts as a mismatch",
			stored:     map[string]int{"blocks": 3},
			registered: map[string]int{"blocks": 2},
			want:       []string{"blocks"},
		},
		{
			name:       "unregistered dataset is ignored — its handler isn't loaded",
			stored:     map[string]int{"gone": 1},
			registered: map[string]int{"blocks": 2},
		},
		{
			name:       "registered but never written is not stale",
			stored:     map[string]int{"blocks": 2},
			registered: map[string]int{"blocks": 2, "chat": 5},
		},
		{
			name:       "sorted for deterministic logs",
			stored:     map[string]int{"chat": 1, "blocks": 1},
			registered: map[string]int{"chat": 2, "blocks": 2},
			want:       []string{"blocks", "chat"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, staleDatasets(tc.stored, tc.registered))
		})
	}
}

// reindexDB opens a DB carrying one object's _meta row stamped with the
// given handler version.
func reindexDB(t *testing.T, storedVersion int) anystore.DB {
	t.Helper()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "reindex.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	coll, err := db.Collection(ctx, MetaCollectionName)
	require.NoError(t, err)
	require.NoError(t, WriteMetaRow(ctx, coll, MetaWrite{
		ObjectId:        "obj1",
		SpaceId:         "spaceA",
		MaxAddSeq:       55,
		MaxApplySeq:     55,
		HandlerVersions: map[string]int{"blocks": storedVersion},
	}))
	return db
}

func reindexCtrl(t *testing.T, db anystore.DB, version int) *Controller {
	t.Helper()
	ctrl, err := NewController(ctx, "obj1", db, HandlerReg{
		Name: "blocks", Version: version, Handler: DefaultHandler{}, Schema: dynSchema,
	})
	require.NoError(t, err)
	ctrl.SetSpaceId("spaceA")
	return ctrl
}

func TestReindex_ControllerReportsStaleAtConstruction(t *testing.T) {
	db := reindexDB(t, 1)

	assert.Equal(t, []string{"blocks"}, reindexCtrl(t, db, 2).StaleDatasets(),
		"a bumped handler version must surface at construction")
	assert.Empty(t, reindexCtrl(t, db, 1).StaleDatasets(),
		"an unchanged version must not trigger a rebuild")
}

func TestReindex_ResetRewindsAndKeepsTriggerArmed(t *testing.T) {
	db := reindexDB(t, 1)
	ctrl := reindexCtrl(t, db, 2)
	require.Equal(t, uint64(55), ctrl.MaxAddSeq())

	require.NoError(t, ctrl.ResetForReindex(ctx, nil))
	assert.Zero(t, ctrl.MaxAddSeq(), "the replay must start from the beginning of the tree")
	assert.Empty(t, ctrl.StaleDatasets(), "the verdict is consumed once acted on")

	// The rewind is durable BEFORE the wipe, so a crash mid-wipe replays.
	coll, err := db.Collection(ctx, MetaCollectionName)
	require.NoError(t, err)
	row, _, err := ReadMetaRow(ctx, coll, "obj1")
	require.NoError(t, err)
	assert.Zero(t, row.MaxAddSeq)
	assert.Equal(t, map[string]int{"blocks": 1}, row.HandlerVersions,
		"stored versions stay stale until a replay re-applies something")

	// A fresh controller on the same DB — the crash-restart case — still
	// sees the object as stale and rebuilds again.
	assert.Equal(t, []string{"blocks"}, reindexCtrl(t, db, 2).StaleDatasets())
}

func TestReindex_LeavesRideTheMetaRow(t *testing.T) {
	db := reindexDB(t, 1)
	ctrl := reindexCtrl(t, db, 2)
	a := &anyenc.Arena{}
	leaves := []LocalLeaf{
		{Dataset: "blocks", RecordId: "r1", Path: []string{"pinned"}, Value: a.NewTrue().MarshalTo(nil)},
		{Dataset: "objects", RecordId: "obj1", Path: []string{"typeA", "pLocal"}, Value: a.NewNumberInt(7).MarshalTo(nil)},
		{Dataset: "blocks", RecordId: "bad", Path: []string{"x"}, Value: []byte{0xff}},
	}
	require.NoError(t, ctrl.ResetForReindex(ctx, leaves))
	assert.True(t, ctrl.ReindexPending())

	// The crash-restart case: a fresh controller finds the rebuild in
	// flight and the readable leaves intact; the unreadable one is gone.
	next := reindexCtrl(t, db, 2)
	require.True(t, next.ReindexPending())
	assert.Equal(t, leaves[:2], next.ReindexLocalLeaves())
	assert.Equal(t, []string{"blocks"}, next.StaleDatasets(), "versions stay stale until a replay stamps them")

	// The replay's own stamp does not end the rebuild — only the finish does.
	coll, err := db.Collection(ctx, MetaCollectionName)
	require.NoError(t, err)
	require.NoError(t, next.PersistMeta(ctx, coll))
	assert.True(t, reindexCtrl(t, db, 2).ReindexPending())
	ids, err := StaleObjects(ctx, coll, "spaceA", map[string]int{"blocks": 2})
	require.NoError(t, err)
	assert.Equal(t, []string{"obj1"}, ids, "the sweep still visits an in-flight rebuild")

	require.NoError(t, next.PersistVersions(ctx))
	assert.False(t, next.ReindexPending())
	last := reindexCtrl(t, db, 2)
	assert.False(t, last.ReindexPending())
	assert.Nil(t, last.ReindexLocalLeaves())
	assert.Empty(t, last.StaleDatasets())
}

func TestReindex_PersistVersionsDisarmsTrigger(t *testing.T) {
	db := reindexDB(t, 1)
	ctrl := reindexCtrl(t, db, 2)
	require.NoError(t, ctrl.ResetForReindex(ctx, nil))
	require.NoError(t, ctrl.PersistVersions(ctx))

	assert.Empty(t, reindexCtrl(t, db, 2).StaleDatasets(),
		"an object whose replay re-applied nothing must not rebuild on every load")
}

func TestReindex_LocalFields(t *testing.T) {
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "fields.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	ctrl, err := NewController(ctx, "obj1", db, HandlerReg{
		Name: "notes", Handler: DefaultHandler{}, Schema: schema.Dataset{Fields: []schema.Field{
			{Id: "text", Schema: schema.Leaf(schema.KindString), Scope: schema.ScopeSynced},
			{Id: "unread", Schema: schema.Leaf(schema.KindBoolean), Scope: schema.ScopeLocal},
			{Id: "pinned", Schema: schema.Leaf(schema.KindBoolean), Scope: schema.ScopeLocal},
			{Id: "createdAt", Schema: schema.Leaf(schema.KindNumber), Scope: schema.ScopeDerived},
		}},
	})
	require.NoError(t, err)

	assert.Equal(t, []string{"pinned", "unread"}, ctrl.LocalFields("notes"),
		"only local-scope leaves need capturing — the DAG reproduces the rest")
	assert.Nil(t, ctrl.LocalFields("unknown"))
	assert.Equal(t, []string{"notes"}, ctrl.RegisteredDatasets())
}

func TestReindex_StaleObjectsScan(t *testing.T) {
	db, coll := openMetaColl(t)
	_ = db

	require.NoError(t, WriteMetaRow(ctx, coll, MetaWrite{ObjectId: "fresh", SpaceId: "spaceA", MaxAddSeq: 1, MaxApplySeq: 1, HandlerVersions: map[string]int{"blocks": 2}}))
	require.NoError(t, WriteMetaRow(ctx, coll, MetaWrite{ObjectId: "stale", SpaceId: "spaceA", MaxAddSeq: 1, MaxApplySeq: 1, HandlerVersions: map[string]int{"blocks": 1}}))
	require.NoError(t, WriteMetaRow(ctx, coll, MetaWrite{ObjectId: "otherSpace", SpaceId: "spaceB", MaxAddSeq: 1, MaxApplySeq: 1, HandlerVersions: map[string]int{"blocks": 1}}))
	require.NoError(t, WriteMetaRow(ctx, coll, MetaWrite{ObjectId: "unwritten", SpaceId: "spaceA", MaxAddSeq: 1, MaxApplySeq: 1}))
	require.NoError(t, WriteMetaRow(ctx, coll, MetaWrite{ObjectId: "purged", SpaceId: "spaceA", MaxAddSeq: 1, MaxApplySeq: 1, HandlerVersions: map[string]int{"blocks": 1}}))
	require.NoError(t, PersistDeletionMark(ctx, coll, DeletionMark{ObjectId: "purged", SpaceId: "spaceA", ApplySeq: 9}))

	ids, err := StaleObjects(ctx, coll, "spaceA", map[string]int{"blocks": 2})
	require.NoError(t, err)
	assert.Equal(t, []string{"stale"}, ids,
		"only this space's live objects with a version mismatch")
}

func TestIsMetaRowStale(t *testing.T) {
	spec := StaleSpec{
		HandlerVersions: map[string]int{"blocks": 2},
		FormatVersions:  map[string]int{"blocks": 3},
		ProtoVersion:    SupportedProtoVersion,
	}
	tests := []struct {
		name string
		row  MetaRow
		want bool
	}{
		{name: "nothing stored"},
		{name: "current handler version", row: MetaRow{HandlerVersions: map[string]int{"blocks": 2}}},
		{name: "older handler version", row: MetaRow{HandlerVersions: map[string]int{"blocks": 1}}, want: true},
		{name: "unregistered dataset", row: MetaRow{HandlerVersions: map[string]int{"chat": 1}}},
		{name: "format mark now satisfied", row: MetaRow{UpgradeVersions: map[string]int{"blocks": 2}}, want: true},
		{name: "format mark still unsatisfied", row: MetaRow{UpgradeVersions: map[string]int{"blocks": 3}}},
		{name: "proto mark now satisfied", row: MetaRow{UpgradeVersions: map[string]int{ProtoUpgradeKey: SupportedProtoVersion - 1}}, want: true},
		{name: "proto mark still unsatisfied", row: MetaRow{UpgradeVersions: map[string]int{ProtoUpgradeKey: SupportedProtoVersion}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, IsMetaRowStale(tt.row, spec))
		})
	}

	t.Run("zero proto version means the supported one", func(t *testing.T) {
		row := MetaRow{UpgradeVersions: map[string]int{ProtoUpgradeKey: SupportedProtoVersion - 1}}
		assert.True(t, IsMetaRowStale(row, StaleSpec{}))
	})

	t.Run("agrees with the scan over stored rows", func(t *testing.T) {
		_, coll := openMetaColl(t)
		require.NoError(t, WriteMetaRow(ctx, coll, MetaWrite{ObjectId: "fresh", SpaceId: "spaceA", MaxAddSeq: 1, HandlerVersions: map[string]int{"blocks": 2}}))
		require.NoError(t, WriteMetaRow(ctx, coll, MetaWrite{ObjectId: "stale", SpaceId: "spaceA", MaxAddSeq: 1, HandlerVersions: map[string]int{"blocks": 1}}))
		require.NoError(t, WriteMetaRow(ctx, coll, MetaWrite{ObjectId: "marked", SpaceId: "spaceA", MaxAddSeq: 1, UpgradeMarks: map[string]int{"blocks": 2}}))

		ids, err := StaleObjectsWithSpec(ctx, coll, "spaceA", spec)
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{"stale", "marked"}, ids)
		for _, id := range []string{"fresh", "stale", "marked"} {
			row, found, err := ReadMetaRow(ctx, coll, id)
			require.NoError(t, err)
			require.True(t, found)
			assert.Equal(t, slices.Contains(ids, id), IsMetaRowStale(row, spec), id)
		}
	})
}

// stampSecs reads a derived timestamp leaf as unix seconds, asserting it
// really is a datetime instant — a stamp that regressed to a plain
// number would otherwise read as a silent zero.
func stampSecs(t *testing.T, rec *anyenc.Value, field string) int64 {
	t.Helper()
	leaf := rec.Get(field)
	require.NotNil(t, leaf, "stamp %q present", field)
	ms, err := leaf.DateTimeMillis()
	require.NoError(t, err, "stamp %q is a datetime", field)
	return ms / 1000
}

// The composed version has to be injective in both halves: a sum lets a
// consumer's bump cancel an SDK bump, so neither logic change rebuilds.
func TestComposeVersion(t *testing.T) {
	seen := map[int][2]int{}
	for sdk := 1; sdk <= 4; sdk++ {
		for consumer := 0; consumer <= 4; consumer++ {
			got := ComposeVersion(sdk, consumer)
			if prev, dup := seen[got]; dup {
				t.Fatalf("ComposeVersion(%d,%d) collides with (%d,%d) at %d",
					sdk, consumer, prev[0], prev[1], got)
			}
			seen[got] = [2]int{sdk, consumer}
		}
	}
	// A plain unversioned handler must not land on the value a composed
	// pair produces.
	assert.NotEqual(t, NormalizedVersion(0), ComposeVersion(1, 0))
}

// A reindex rewinds only the AddSeq watermark. The applySeq watermark
// seeds the per-space allocator on the next load and stays at or above
// every stamp on disk.
func TestReindex_ResetKeepsApplySeqWatermark(t *testing.T) {
	db := reindexDB(t, 1)
	ctrl := reindexCtrl(t, db, 2)
	require.NoError(t, ctrl.ResetForReindex(ctx, nil))

	coll, err := db.Collection(ctx, MetaCollectionName)
	require.NoError(t, err)
	row, _, err := ReadMetaRow(ctx, coll, "obj1")
	require.NoError(t, err)
	assert.Equal(t, uint64(55), row.MaxApplySeq, "the stored applySeq watermark survives the rewind")
	seed, err := MaxObjectApplySeq(ctx, coll, "spaceA")
	require.NoError(t, err)
	assert.Equal(t, uint64(55), seed, "the allocator seeds at or above every stamp on disk")

	// The crash-restart case: the reloaded controller carries it too, so
	// a precondition at the watermark still answers "unchanged".
	next := reindexCtrl(t, db, 2)
	require.True(t, next.ReindexPending())
	changed, err := next.ChangedSince(ctx, "blocks", 55)
	require.NoError(t, err)
	assert.False(t, changed)

	// A replay that re-applied nothing ends with the watermark intact.
	require.NoError(t, next.PersistVersions(ctx))
	row, _, err = ReadMetaRow(ctx, coll, "obj1")
	require.NoError(t, err)
	assert.Equal(t, uint64(55), row.MaxApplySeq)
}

// A purge stamps the row from outside the controller; a rebuild that
// loaded the row before that stamp must not write its older value back.
func TestReindex_ResetNeverLowersApplySeqWatermark(t *testing.T) {
	db := reindexDB(t, 1)
	ctrl := reindexCtrl(t, db, 2)
	coll, err := db.Collection(ctx, MetaCollectionName)
	require.NoError(t, err)
	require.NoError(t, PersistDeletionMark(ctx, coll, DeletionMark{ObjectId: "obj1", SpaceId: "spaceA", ApplySeq: 99}))

	require.NoError(t, ctrl.ResetForReindex(ctx, nil))
	row, _, err := ReadMetaRow(ctx, coll, "obj1")
	require.NoError(t, err)
	assert.Equal(t, uint64(99), row.MaxApplySeq)

	require.NoError(t, ctrl.PersistVersions(ctx))
	row, _, err = ReadMetaRow(ctx, coll, "obj1")
	require.NoError(t, err)
	assert.Equal(t, uint64(99), row.MaxApplySeq)
}

type siblingEmitHandler struct {
	DefaultHandler
}

func (siblingEmitHandler) BeforeCreate(_ *ChangeCtx, rec *RecordChange, sink *Sink) error {
	a := &anyenc.Arena{}
	sink.Project("shortIds", RecordChange{
		Id: "sid-" + rec.Id, Upsert: true,
		Ops: []Op{{Type: OpSet, Path: []string{"target"}, Payload: a.NewString(rec.Id)}},
	})
	return nil
}

type testObjectStamper struct {
	DefaultHandler
}

func (testObjectStamper) StampObject(_ *ChangeCtx, sink *Sink) {
	a := &anyenc.Arena{}
	sink.Derive(Op{Type: OpSet, Path: []string{"modifiedBy"}, Payload: a.NewString("acct")})
}

func TestReindex_TouchScopedHandlerVersions(t *testing.T) {
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "touch.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	shared, err := db.Collection(ctx, "spaceA_objects")
	require.NoError(t, err)
	require.NoError(t, shared.UpsertOne(ctx, anyenc.MustParseJson(`{"id":"obj1","_ver":{"id":"v0"}}`)))

	open := func(unusedVer, defsVer int) *Controller {
		ctrl, err := NewControllerWithShared(ctx, "obj1", db,
			SharedCollections{"objects": shared},
			HandlerReg{Name: "objects", Version: 1, Handler: testObjectStamper{}, Schema: dynSchema},
			HandlerReg{Name: "defs", Version: defsVer, Handler: siblingEmitHandler{}, Schema: dynSchema},
			HandlerReg{Name: "shortIds", Version: 3, Handler: DefaultHandler{}, Schema: dynSchema},
			HandlerReg{Name: "unused", Version: unusedVer, Handler: DefaultHandler{}, Schema: dynSchema},
		)
		require.NoError(t, err)
		ctrl.SetSpaceId("spaceA")
		return ctrl
	}

	ctrl := open(1, 2)
	a := &anyenc.Arena{}
	ch := Change{
		SpaceId: "spaceA", ObjectId: "obj1", Dataset: "defs", DataVersion: "defs-v1",
		ChangeId: "c1", VersionId: "v1", AddSeq: 1,
		Records: []RecordChange{{Id: "p1", Upsert: true, Ops: []Op{
			{Type: OpSet, Path: []string{"name"}, Payload: a.NewString("Title")},
		}}},
	}
	require.NoError(t, ctrl.ApplyChange(ctx, ch))

	metaColl, err := db.OpenCollection(ctx, MetaCollectionName)
	require.NoError(t, err)
	row, ok, err := ReadMetaRow(ctx, metaColl, "obj1")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, map[string]int{"objects": 1, "defs": 2, "shortIds": 3}, row.HandlerVersions,
		"only touched dataset, emitted sibling dataset, and landed ObjectStamper dataset enter hv")

	assert.Empty(t, open(99, 2).StaleDatasets(), "bumping an untouched dataset must not mark the object stale")
	assert.Equal(t, []string{"defs"}, open(99, 5).StaleDatasets(), "bumping a touched dataset marks the object stale")

	rebuilding := open(99, 5)
	require.NoError(t, rebuilding.ResetForReindex(ctx, nil))
	require.NoError(t, rebuilding.MarkReindexWiped(ctx))
	resumed := open(99, 5)
	require.True(t, resumed.ReindexPending())
	require.True(t, resumed.ReindexWiped())
	assert.Empty(t, resumed.StaleDatasets(), "crash after wipe clears pre-wipe stale hv")
	require.NoError(t, resumed.PersistVersions(ctx))
	assert.Empty(t, open(99, 5).StaleDatasets(), "empty replay after crash-after-wipe disarms trigger")
}

func TestReindex_MultiChunkLocalLeavesAndPurge(t *testing.T) {
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "chunks.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	const total = 20_600
	a := &anyenc.Arena{}
	leaves := make([]LocalLeaf, total)
	for i := 0; i < total; i++ {
		leaves[i] = LocalLeaf{
			Dataset:  "contacts",
			RecordId: fmt.Sprintf("rec-%06d", i),
			Path:     []string{"spaceIds"},
			Value:    a.NewNumberInt(i).MarshalTo(nil),
			Upsert:   i%2 == 0,
		}
	}

	ctrl := reindexCtrl(t, db, 1)
	require.NoError(t, ctrl.ResetForReindex(ctx, leaves))

	reloaded := reindexCtrl(t, db, 1)
	got := reloaded.ReindexLocalLeaves()
	require.Len(t, got, total, "uncapped multi-chunk _reindex_local round-trips >20k leaves")
	assert.Equal(t, leaves[0], got[0])
	assert.Equal(t, leaves[total-1], got[total-1])

	ctrl2, err := NewController(context.Background(), "obj2", db, HandlerReg{
		Name: "blocks", Version: 1, Handler: DefaultHandler{}, Schema: dynSchema,
	})
	require.NoError(t, err)
	ctrl2.SetSpaceId("spaceB")
	require.NoError(t, ctrl2.ResetForReindex(ctx, leaves[:10]))

	require.NoError(t, PurgeSpaceReindexLocal(ctx, db, "spaceA", nil))
	afterA, err := ReadReindexLocalLeaves(ctx, db, "obj1")
	require.NoError(t, err)
	assert.Empty(t, afterA)
	afterB, err := ReadReindexLocalLeaves(ctx, db, "obj2")
	require.NoError(t, err)
	assert.Len(t, afterB, 10)

	require.NoError(t, PurgeObjectReindexLocal(ctx, db, "obj2"))
	afterB, err = ReadReindexLocalLeaves(ctx, db, "obj2")
	require.NoError(t, err)
	assert.Empty(t, afterB)
}

func TestReindexBaseline_NeverApplied(t *testing.T) {
	change := func(addSeq uint64, version string) *Change {
		return &Change{ChangeId: fmt.Sprintf("c%d", addSeq), AddSeq: addSeq, VersionId: VersionId(version), ProtoVersion: 1}
	}
	proto := func(addSeq uint64, protoVersion int) *Change {
		ch := change(addSeq, "v")
		ch.ProtoVersion = protoVersion
		return ch
	}
	window := &ReplayWindow{Target: 20, OrderId: "m"}
	tests := []struct {
		name string
		base ReindexBaseline
		ch   *Change
		want bool
	}{
		{"at the cursor", ReindexBaseline{MaxAddSeq: 10}, change(10, "z"), false},
		{"past the cursor", ReindexBaseline{MaxAddSeq: 10}, change(11, "a"), true},
		{"an empty window is no window", ReindexBaseline{MaxAddSeq: 10, Window: &ReplayWindow{}}, change(11, "a"), true},
		{"nothing applied", ReindexBaseline{}, change(1, "a"), true},
		{"window: at the cursor, later in order", ReindexBaseline{MaxAddSeq: 10, Window: window}, change(10, "z"), false},
		{"window: inside, applied", ReindexBaseline{MaxAddSeq: 10, Window: window}, change(15, "m"), false},
		{"window: inside, not reached", ReindexBaseline{MaxAddSeq: 10, Window: window}, change(15, "n"), true},
		{"window: past the target, earlier in order", ReindexBaseline{MaxAddSeq: 10, Window: window}, change(21, "a"), true},
		{"proto above the mark", ReindexBaseline{MaxAddSeq: 10, ProtoMark: 2}, proto(5, 3), true},
		{"proto at the mark", ReindexBaseline{MaxAddSeq: 10, ProtoMark: 2}, proto(5, 2), false},
		{"a zero mark skipped nothing", ReindexBaseline{MaxAddSeq: 10}, proto(5, 3), false},
		{"parked", ReindexBaseline{MaxAddSeq: 10, Parked: map[string]struct{}{"c5": {}}}, change(5, "a"), true},
		{"another change parked", ReindexBaseline{MaxAddSeq: 10, Parked: map[string]struct{}{"c6": {}}}, change(5, "a"), false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, tc.base.NeverApplied(tc.ch))
		})
	}
}

func parkedIds(n int) []string {
	ids := make([]string, n)
	for i := range ids {
		ids[i] = fmt.Sprintf("change-%05d", i)
	}
	return ids
}

func unparkOf(ids []string) func(context.Context) ([]string, error) {
	return func(context.Context) ([]string, error) { return ids, nil }
}

func storedBaseline(t *testing.T, db anystore.DB) *ReindexBaseline {
	t.Helper()
	coll, err := db.Collection(ctx, MetaCollectionName)
	require.NoError(t, err)
	row, ok, err := ReadMetaRow(ctx, coll, "obj1")
	require.NoError(t, err)
	require.True(t, ok)
	return row.ReindexBaseline
}

func TestReindex_RewindRecordsTheBaseline(t *testing.T) {
	db := reindexDB(t, 1)
	coll, err := db.Collection(ctx, MetaCollectionName)
	require.NoError(t, err)
	require.NoError(t, WriteMetaRow(ctx, coll, MetaWrite{
		ObjectId: "obj1", SpaceId: "spaceA", MaxAddSeq: 55, MaxApplySeq: 55,
		Window:       &ReplayWindow{Target: 60, OrderId: "ord"},
		UpgradeMarks: map[string]int{ProtoUpgradeKey: 2, "blocks": 1},
	}))
	ids := parkedIds(reindexLocalChunkSize + 3)
	want := &ReindexBaseline{MaxAddSeq: 55, Window: &ReplayWindow{Target: 60, OrderId: "ord"}, ProtoMark: 2}

	ctrl := reindexCtrl(t, db, 2)
	require.NoError(t, ctrl.ResetForReindexWith(ctx, nil, ReindexRewind{Baseline: true, Unpark: unparkOf(ids)}))
	assert.JSONEq(t, `{"q":55,"w":{"t":60,"ord":"ord"},"p":2}`, storedMetaRow(t, coll, "obj1").Get("rb").String(),
		"the row holds no change ids")
	assert.Equal(t, want, storedBaseline(t, db))
	got := ctrl.ReindexBaseline()
	require.NotNil(t, got)
	assert.Len(t, got.Parked, len(ids))

	t.Run("a new controller reads it back", func(t *testing.T) {
		got := reindexCtrl(t, db, 2).ReindexBaseline()
		require.NotNil(t, got)
		assert.Equal(t, want.MaxAddSeq, got.MaxAddSeq)
		assert.Equal(t, want.Window, got.Window)
		assert.Equal(t, want.ProtoMark, got.ProtoMark)
		assert.Len(t, got.Parked, len(ids))
		assert.Contains(t, got.Parked, ids[len(ids)-1])
	})

	t.Run("a rewind of the pending rebuild keeps it", func(t *testing.T) {
		again := reindexCtrl(t, db, 2)
		require.Zero(t, again.MaxAddSeq())
		unparked := false
		require.NoError(t, again.ResetForReindexWith(ctx, nil, ReindexRewind{
			Baseline: true,
			Unpark: func(context.Context) ([]string, error) {
				unparked = true
				return []string{"later"}, nil
			},
		}))
		assert.True(t, unparked, "parked changes still go")
		assert.Equal(t, want, storedBaseline(t, db))
		got := reindexCtrl(t, db, 2).ReindexBaseline()
		require.NotNil(t, got)
		assert.Len(t, got.Parked, len(ids))
		assert.NotContains(t, got.Parked, "later")
	})

	t.Run("the finished rebuild drops it", func(t *testing.T) {
		done := reindexCtrl(t, db, 2)
		require.NoError(t, done.PersistVersions(ctx))
		assert.Nil(t, done.ReindexBaseline())
		assert.Nil(t, storedBaseline(t, db))
		owners, err := ReindexParkedOwners(ctx, db)
		require.NoError(t, err)
		assert.Empty(t, owners)
		assert.Nil(t, reindexCtrl(t, db, 2).ReindexBaseline())
	})
}

func TestReindex_BaselineOfAnObjectThatAppliedNothing(t *testing.T) {
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "zero.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	require.NoError(t, reindexCtrl(t, db, 1).ResetForReindexWith(ctx, nil, ReindexRewind{Baseline: true}))
	assert.Equal(t, &ReindexBaseline{}, storedBaseline(t, db))
	got := reindexCtrl(t, db, 1).ReindexBaseline()
	require.NotNil(t, got, "a zero cursor is a baseline, not a missing one")
	assert.True(t, got.NeverApplied(&Change{AddSeq: 1}))
	names, err := db.GetCollectionNames(ctx)
	require.NoError(t, err)
	assert.NotContains(t, names, ReindexParkedCollectionName, "nothing parked, nothing created")
}

func TestReindex_RewindWithoutABaselineWritesNone(t *testing.T) {
	db := reindexDB(t, 1)
	ctrl := reindexCtrl(t, db, 2)
	require.NoError(t, ctrl.ResetForReindexWith(ctx, nil, ReindexRewind{Unpark: unparkOf(parkedIds(2))}))
	assert.Nil(t, ctrl.ReindexBaseline())
	assert.Nil(t, storedBaseline(t, db))
	assert.Nil(t, reindexCtrl(t, db, 2).ReindexBaseline())
	names, err := db.GetCollectionNames(ctx)
	require.NoError(t, err)
	assert.NotContains(t, names, ReindexParkedCollectionName)
}

// A build without the baseline finishes a rebuild and leaves the key behind.
func TestReindex_LeftoverBaselineIsNotABaseline(t *testing.T) {
	const leftover = `"rb":{"q":3}`
	seed := func(t *testing.T) metaFixture {
		return openMetaFixture(t, `{"id":"obj1","q":9,"as":9,"sp":"spaceA","hv":{"blocks":2},`+leftover+`}`)
	}

	t.Run("a load ignores it", func(t *testing.T) {
		f := seed(t)
		ctrl := newMetaController(t, f.db, "obj1", "spaceA")
		assert.False(t, ctrl.ReindexPending())
		assert.Nil(t, ctrl.ReindexBaseline())
	})

	t.Run("the next write removes it", func(t *testing.T) {
		f := seed(t)
		persistObjectMeta(t, f.coll, "obj1", objectMeta{10, 10, nil, "spaceA"})
		assertMetaRow(t, f.coll, "obj1", `{"id":"obj1","q":10,"as":10,"sp":"spaceA","hv":{"blocks":2}}`)
	})

	t.Run("a rewind replaces it", func(t *testing.T) {
		f := seed(t)
		ctrl := newMetaController(t, f.db, "obj1", "spaceA")
		require.NoError(t, ctrl.ResetForReindexWith(ctx, nil, ReindexRewind{Baseline: true}))
		assertMetaRow(t, f.coll, "obj1", `{"id":"obj1","q":0,"as":9,"sp":"spaceA","hv":{"blocks":2},"rp":true,"rb":{"q":9}}`)
	})

	t.Run("a pending rebuild without the key has none", func(t *testing.T) {
		f := openMetaFixture(t, `{"id":"obj1","q":4,"as":9,"sp":"spaceA","hv":{"blocks":2},"rp":true,"rw":true}`)
		ctrl := newMetaController(t, f.db, "obj1", "spaceA")
		require.True(t, ctrl.ReindexPending())
		assert.Nil(t, ctrl.ReindexBaseline())
		require.NoError(t, ctrl.ResetForReindexWith(ctx, nil, ReindexRewind{Baseline: true}))
		assert.Nil(t, ctrl.ReindexBaseline(), "what the cut rebuild had applied is unknown")
		assertMetaRow(t, f.coll, "obj1", `{"id":"obj1","q":0,"as":9,"sp":"spaceA","hv":{"blocks":2},"rp":true,"rr":true}`)
	})

	t.Run("a pending rebuild keeps its own through a write", func(t *testing.T) {
		f := openMetaFixture(t, `{"id":"obj1","q":4,"as":9,"sp":"spaceA","hv":{"blocks":2},"rp":true,"rw":true,`+leftover+`}`)
		persistObjectMeta(t, f.coll, "obj1", objectMeta{5, 10, nil, "spaceA"})
		assertMetaRow(t, f.coll, "obj1", `{"id":"obj1","q":5,"as":10,"sp":"spaceA","hv":{"blocks":2},"rp":true,"rw":true,`+leftover+`}`)
	})
}

// A build without the replay mark finishes a rebuild and leaves the key
// behind: it says nothing about a later rebuild.
func TestReindex_LeftoverReplayMarkIsDropped(t *testing.T) {
	const row = `{"id":"obj1","q":9,"as":9,"sp":"spaceA","hv":{"blocks":2}`
	seed := func(t *testing.T) metaFixture {
		return openMetaFixture(t, row+`,"rr":true}`)
	}

	t.Run("a load ignores it", func(t *testing.T) {
		f := seed(t)
		stored, ok, err := ReadMetaRow(ctx, f.coll, "obj1")
		require.NoError(t, err)
		require.True(t, ok)
		assert.False(t, stored.ReindexReplayed)
		assert.False(t, newMetaController(t, f.db, "obj1", "spaceA").ReindexReplayed())
	})

	t.Run("the next write removes it", func(t *testing.T) {
		f := seed(t)
		persistObjectMeta(t, f.coll, "obj1", objectMeta{10, 10, nil, "spaceA"})
		assertMetaRow(t, f.coll, "obj1", `{"id":"obj1","q":10,"as":10,"sp":"spaceA","hv":{"blocks":2}}`)
	})

	t.Run("a rewind removes it", func(t *testing.T) {
		f := seed(t)
		ctrl := newMetaController(t, f.db, "obj1", "spaceA")
		require.NoError(t, ctrl.ResetForReindexWith(ctx, nil, ReindexRewind{}))
		assert.False(t, ctrl.ReindexReplayed())
		assertMetaRow(t, f.coll, "obj1", `{"id":"obj1","q":0,"as":9,"sp":"spaceA","hv":{"blocks":2},"rp":true}`)
	})

	t.Run("a wipe recorded without it gets it at the rewind", func(t *testing.T) {
		f := openMetaFixture(t, `{"id":"obj1","q":4,"as":9,"sp":"spaceA","hv":{"blocks":2},"rp":true,"rw":true}`)
		ctrl := newMetaController(t, f.db, "obj1", "spaceA")
		require.True(t, ctrl.ReindexReplayed())
		require.NoError(t, ctrl.ResetForReindexWith(ctx, nil, ReindexRewind{}))
		assertMetaRow(t, f.coll, "obj1", `{"id":"obj1","q":0,"as":9,"sp":"spaceA","hv":{"blocks":2},"rp":true,"rr":true}`)
		assert.True(t, newMetaController(t, f.db, "obj1", "spaceA").ReindexReplayed())
	})

	t.Run("a pending rebuild keeps its own through a rewind", func(t *testing.T) {
		f := openMetaFixture(t, `{"id":"obj1","q":4,"as":9,"sp":"spaceA","hv":{"blocks":2},"rp":true,"rw":true,"rr":true}`)
		ctrl := newMetaController(t, f.db, "obj1", "spaceA")
		require.NoError(t, ctrl.ResetForReindexWith(ctx, nil, ReindexRewind{}))
		assert.True(t, ctrl.ReindexReplayed())
		assertMetaRow(t, f.coll, "obj1", `{"id":"obj1","q":0,"as":9,"sp":"spaceA","hv":{"blocks":2},"rp":true,"rr":true}`)
	})
}

func TestReindex_PurgesClearParkedRows(t *testing.T) {
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "parked.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	rewind := func(objectId, spaceId string) {
		ctrl, err := NewController(ctx, objectId, db, HandlerReg{
			Name: "blocks", Version: 1, Handler: DefaultHandler{}, Schema: dynSchema,
		})
		require.NoError(t, err)
		ctrl.SetSpaceId(spaceId)
		require.NoError(t, ctrl.ResetForReindexWith(ctx, nil, ReindexRewind{Baseline: true, Unpark: unparkOf(parkedIds(3))}))
	}
	owners := func() []string {
		ids, err := ReindexParkedOwners(ctx, db)
		require.NoError(t, err)
		return ids
	}
	for _, id := range []string{"a1", "a2", "a3"} {
		rewind(id, "spaceA")
	}
	rewind("b1", "spaceB")
	require.Equal(t, []string{"a1", "a2", "a3", "b1"}, owners())

	require.NoError(t, PurgeObjectReindexLocal(ctx, db, "a1"))
	assert.Equal(t, []string{"a2", "a3", "b1"}, owners())

	tx, err := db.WriteTx(ctx)
	require.NoError(t, err)
	require.NoError(t, PurgeObjectReindexLocalInTx(tx.Context(), db, "a2"))
	require.NoError(t, tx.Commit())
	assert.Equal(t, []string{"a3", "b1"}, owners())

	require.NoError(t, PurgeSpaceReindexLocal(ctx, db, "spaceA", nil))
	assert.Equal(t, []string{"b1"}, owners())
	require.NoError(t, PurgeSpaceReindexLocal(ctx, db, "", []string{"b1"}))
	assert.Empty(t, owners())
}
