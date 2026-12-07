package spaceobjects

import (
	"cmp"
	"context"
	"fmt"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-sync/app/ocache"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/properties"
	"github.com/anyproto/any-sync-sdk/internal/types"
	anytype "github.com/anyproto/any-sync-sdk/internal/types/any"
	typetype "github.com/anyproto/any-sync-sdk/internal/types/type"
)

type orderedChange struct {
	ch      crdt.Change
	addSeq  uint64
	orderId string
}

func putOrderedChange(t *testing.T, tree *scriptTree, oc orderedChange) {
	t.Helper()
	ch := oc.ch
	if ch.Timestamp == 0 {
		ch.Timestamp = int64(1000 + oc.addSeq)
	}
	raw, err := object.NewCodec().Encode(&ch)
	require.NoError(t, err)
	tree.changesMu.Lock()
	defer tree.changesMu.Unlock()
	tree.changes = append(tree.changes, objecttree.Change{
		Id: ch.ChangeId, AddSeq: oc.addSeq, OrderId: oc.orderId, Timestamp: ch.Timestamp, Data: raw,
	})
	slices.SortFunc(tree.changes, func(a, b objecttree.Change) int { return cmp.Compare(a.OrderId, b.OrderId) })
}

func makeTypeRowChange(typeId, changeId string) crdt.Change {
	a := &anyenc.Arena{}
	row := a.NewObject()
	row.Set(anytype.TypeId+"."+anytype.FieldType, a.NewString(typetype.MetaTypeMarker))
	row.Set(anytype.TypeId+".name", a.NewString("Ticket"))
	return crdt.Change{
		ChangeId: changeId, Dataset: properties.Dataset, DataVersion: properties.HandlerVersion,
		Records: []crdt.RecordChange{{Id: typeId, Upsert: true, Ops: []crdt.Op{{Type: crdt.OpSet, Payload: row}}}},
	}
}

func makePropCreateChange(propId, changeId string) crdt.Change {
	a := &anyenc.Arena{}
	prop := a.NewObject()
	prop.Set(typetype.FieldKey, a.NewString("status"))
	prop.Set(typetype.FieldKind, a.NewString("string"))
	prop.Set(typetype.FieldName, a.NewString("Status"))
	return crdt.Change{
		ChangeId: changeId, Dataset: typetype.DatasetPropertyDefs, DataVersion: typetype.HandlerVersion,
		Records: []crdt.RecordChange{{Id: propId, Upsert: true, Ops: []crdt.Op{{Type: crdt.OpSet, Payload: prop}}}},
	}
}

func makePropDeleteChange(propId, changeId string) crdt.Change {
	return crdt.Change{
		ChangeId: changeId, Dataset: typetype.DatasetPropertyDefs, DataVersion: typetype.HandlerVersion,
		Records: []crdt.RecordChange{{Id: propId, Ops: []crdt.Op{{Type: crdt.OpDelete}}}},
	}
}

func makeTicketChange(contentId string, idx int, typeId, dataVersion string) crdt.Change {
	a := &anyenc.Arena{}
	row := a.NewObject()
	if idx == 0 {
		row.Set(anytype.TypeId+"."+anytype.FieldType, a.NewString(typeId))
	}
	row.Set(anytype.TypeId+".name", a.NewString(fmt.Sprintf("Ticket %d", idx)))
	return crdt.Change{
		ChangeId: fmt.Sprintf("c-content-%d", idx), Dataset: properties.Dataset, DataVersion: dataVersion,
		Records: []crdt.RecordChange{{Id: contentId, Upsert: idx == 0, Ops: []crdt.Op{{Type: crdt.OpSet, Payload: row}}}},
	}
}

func openShortIdStore(t *testing.T, sp *scriptSpace, dbPath string) (*Store, anystore.DB) {
	t.Helper()
	ctx := context.Background()
	db, err := anystore.Open(ctx, dbPath, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	st := NewStore(StoreConfig{DB: db, SpaceId: "spaceA"})
	sp.serve(t, st)
	t.Cleanup(func() { _ = st.Close() })
	return st, db
}

func readShortIds(t *testing.T, db anystore.DB, typeId string) []string {
	t.Helper()
	coll, err := db.OpenCollection(context.Background(), typeId+"_"+typetype.ShortIdsDataset)
	if err != nil {
		return nil
	}
	iter, err := coll.Find(nil).Iter(context.Background())
	require.NoError(t, err)
	defer iter.Close()
	var out []string
	for iter.Next() {
		doc, err := iter.Doc()
		require.NoError(t, err)
		v := doc.Value()
		out = append(out, fmt.Sprintf("%s:%s:%v",
			v.GetString(typetype.ShortIdFieldChangeId),
			v.GetString("_ver", "id"),
			v.GetBool(typetype.ShortIdFieldRemoved)))
	}
	require.NoError(t, iter.Err())
	slices.Sort(out)
	return out
}

func TestShortIdConvergence_ConcurrentDeletesAndRebuild(t *testing.T) {
	ctx := context.Background()
	sp := newScriptSpace()
	const (
		typeId    = "type-sid"
		contentId = "obj-sid"
		propId    = "pStatus"
	)

	o1 := scriptOrderIds.Next("")
	o2 := scriptOrderIds.Next(o1)
	o3 := scriptOrderIds.Next(o2) // D1 (lower orderId, arrives second on A)
	o4 := scriptOrderIds.Next(o3) // D2 (higher orderId, arrives first on A)

	typeTree := sp.tree(typeId)
	putOrderedChange(t, typeTree, orderedChange{ch: makeTypeRowChange(typeId, "c-type-row"), addSeq: 1, orderId: o1})
	putOrderedChange(t, typeTree, orderedChange{ch: makePropCreateChange(propId, "c-prop-create"), addSeq: 2, orderId: o2})
	putOrderedChange(t, typeTree, orderedChange{ch: makePropDeleteChange(propId, "c-prop-del-2"), addSeq: 3, orderId: o4})

	stA, dbA := openShortIdStore(t, sp, filepath.Join(t.TempDir(), "A.db"))
	typeObjA, err := stA.Get(ctx, typeId)
	require.NoError(t, err)

	putOrderedChange(t, typeTree, orderedChange{ch: makePropDeleteChange(propId, "c-prop-del-1"), addSeq: 4, orderId: o3})
	typeTree.Lock()
	require.NoError(t, typeObjA.Update(typeTree))
	typeTree.Unlock()

	latest, err := stA.reg.LatestShortId(ctx, typeId)
	require.NoError(t, err)
	dv := types.EncodeDataVersion([]types.DataVersionPair{{TypeId: typeId, ShortId: latest}})

	contentTree := sp.tree(contentId)
	for i := 0; i < 5; i++ {
		contentTree.add(t, makeTicketChange(contentId, i, typeId, dv))
	}
	_, err = stA.Get(ctx, contentId)
	require.NoError(t, err)
	assert.Empty(t, countDetached(t, ctx, stA))

	// Canonical-replay peer B learns the same shortIds and drains all content.
	stB, dbB := openShortIdStore(t, sp, filepath.Join(t.TempDir(), "B.db"))
	_, err = stB.Get(ctx, typeId)
	require.NoError(t, err)
	_, err = stB.Get(ctx, contentId)
	require.NoError(t, err)
	require.NoError(t, stB.Drain(ctx))
	assert.Equal(t, readShortIds(t, dbA, typeId), readShortIds(t, dbB, typeId))
	assert.Empty(t, countDetached(t, ctx, stB))

	// Rebuilding type + content on A preserves shortIds and leaves nothing parked.
	require.NoError(t, stA.Reindex(ctx, typeId))
	require.NoError(t, stA.Reindex(ctx, contentId))
	require.NoError(t, stA.Drain(ctx))
	assert.Equal(t, readShortIds(t, dbB, typeId), readShortIds(t, dbA, typeId))
	assert.Empty(t, countDetached(t, ctx, stA))
}

func TestShortIdConvergence_VersionBumpHealsPreUpgradeParkedContent(t *testing.T) {
	ctx := context.Background()
	sp := newScriptSpace()
	const (
		typeId    = "type-heal"
		contentId = "obj-heal"
		propId    = "pStatus"
	)

	o1 := scriptOrderIds.Next("")
	o2 := scriptOrderIds.Next(o1)
	o3 := scriptOrderIds.Next(o2) // D1
	o4 := scriptOrderIds.Next(o3) // D2

	typeTree := sp.tree(typeId)
	putOrderedChange(t, typeTree, orderedChange{ch: makeTypeRowChange(typeId, "c-type-row"), addSeq: 1, orderId: o1})
	putOrderedChange(t, typeTree, orderedChange{ch: makePropCreateChange(propId, "c-prop-create"), addSeq: 2, orderId: o2})
	putOrderedChange(t, typeTree, orderedChange{ch: makePropDeleteChange(propId, "c-prop-del-1"), addSeq: 3, orderId: o3})
	putOrderedChange(t, typeTree, orderedChange{ch: makePropDeleteChange(propId, "c-prop-del-2"), addSeq: 4, orderId: o4})

	d2ShortId := crdt.DeriveRecordId("c-prop-del-2")
	dv := types.EncodeDataVersion([]types.DataVersionPair{{TypeId: typeId, ShortId: d2ShortId}})
	contentTree := sp.tree(contentId)
	for i := 0; i < 3; i++ {
		contentTree.add(t, makeTicketChange(contentId, i, typeId, dv))
	}

	dbPath := filepath.Join(t.TempDir(), "heal.db")
	func() {
		st, db := openShortIdStore(t, sp, dbPath)
		_, err := st.Get(ctx, typeId)
		require.NoError(t, err)

		// Simulate pre-v4 materialized state: D2's shortId was dropped when
		// absorbed by D1's tombstone, hv["properties"] = 3, and content sits parked.
		shortColl, err := db.OpenCollection(ctx, typeId+"_"+typetype.ShortIdsDataset)
		require.NoError(t, err)
		require.NoError(t, shortColl.DeleteId(ctx, d2ShortId))

		metaColl, err := db.OpenCollection(ctx, crdt.MetaCollectionName)
		require.NoError(t, err)
		row, ok, err := crdt.ReadMetaRow(ctx, metaColl, typeId)
		require.NoError(t, err)
		require.True(t, ok)
		row.HandlerVersions[typetype.DatasetPropertyDefs] = 3
		require.NoError(t, crdt.WriteMetaRow(ctx, metaColl, crdt.MetaWrite{
			ObjectId:        typeId,
			SpaceId:         row.SpaceId,
			MaxAddSeq:       row.MaxAddSeq,
			MaxApplySeq:     row.MaxApplySeq,
			Window:          row.Window,
			HandlerVersions: row.HandlerVersions,
		}))

		_, err = st.Get(ctx, contentId)
		require.NoError(t, err)
		require.Len(t, countDetached(t, ctx, st), 3)
		require.NoError(t, st.Close())
		require.NoError(t, db.Close())
	}()

	// Upgrade restart: StartReindexSweep rebuilds typeId (hv 3 -> 4), mints
	// D2's shortId, wakes the drainer, and drains the parked content changes.
	oldDelay := reindexSweepStartDelay
	reindexSweepStartDelay = 0
	t.Cleanup(func() { reindexSweepStartDelay = oldDelay })

	db, err := anystore.Open(ctx, dbPath, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	sweeper := NewReindexSweeperWithWorkers(1)
	t.Cleanup(func() { _ = sweeper.Close() })
	st := NewStore(StoreConfig{DB: db, SpaceId: "spaceA", Sweeper: sweeper})
	sp.serve(t, st)
	t.Cleanup(func() { _ = st.Close() })
	st.StartReindexSweep()

	require.Eventually(t, func() bool {
		return len(countDetached(t, ctx, st)) == 0
	}, 5*time.Second, 20*time.Millisecond)

	objsColl, err := st.SharedObjects(ctx)
	require.NoError(t, err)
	doc, err := objsColl.FindId(ctx, contentId)
	require.NoError(t, err)
	assert.Equal(t, "Ticket 2", doc.Value().GetString(anytype.TypeId, "name"))
}

func makePartDefChange(changeId string) crdt.Change {
	a := &anyenc.Arena{}
	p := a.NewObject()
	p.Set(typetype.DefFieldDef, a.NewString(typetype.DefKindPart))
	p.Set(typetype.FieldKey, a.NewString("body"))
	return crdt.Change{
		ChangeId: changeId, Dataset: typetype.DatasetDefs, DataVersion: typetype.DatasetDefsHandlerVersion,
		Records: []crdt.RecordChange{{Id: "part-1", Upsert: true, Ops: []crdt.Op{{Type: crdt.OpSet, Payload: p}}}},
	}
}

func makeHeadDefChange(changeId string) crdt.Change {
	a := &anyenc.Arena{}
	h := a.NewObject()
	h.Set(typetype.DefFieldDef, a.NewString(typetype.DefKindDataset))
	h.Set(typetype.FieldKey, a.NewString("items"))
	h.Set(typetype.DefFieldModule, a.NewString(types.RecordsModule))
	h.Set(typetype.DefFieldPart, a.NewString("part-1"))
	return crdt.Change{
		ChangeId: changeId, Dataset: typetype.DatasetDefs, DataVersion: typetype.DatasetDefsHandlerVersion,
		Records: []crdt.RecordChange{{Id: "head-1", Upsert: true, Ops: []crdt.Op{{Type: crdt.OpSet, Payload: h}}}},
	}
}

func makeHeadDeleteChange(changeId string) crdt.Change {
	return crdt.Change{
		ChangeId: changeId, Dataset: typetype.DatasetDefs, DataVersion: typetype.DatasetDefsHandlerVersion,
		Records: []crdt.RecordChange{{Id: "head-1", Ops: []crdt.Op{{Type: crdt.OpDelete}}}},
	}
}

func TestShortIdConvergence_DatasetDefsVersionBumpHealsPreUpgradeParkedContent(t *testing.T) {
	ctx := context.Background()
	sp := newScriptSpace()
	const (
		typeId    = "type-heal-defs"
		contentId = "obj-heal-defs"
	)

	o1 := scriptOrderIds.Next("")
	o2 := scriptOrderIds.Next(o1)
	o3 := scriptOrderIds.Next(o2)
	o4 := scriptOrderIds.Next(o3)
	o5 := scriptOrderIds.Next(o4)

	typeTree := sp.tree(typeId)
	putOrderedChange(t, typeTree, orderedChange{ch: makeTypeRowChange(typeId, "c-type-row"), addSeq: 1, orderId: o1})
	putOrderedChange(t, typeTree, orderedChange{ch: makePartDefChange("c-part"), addSeq: 2, orderId: o2})
	putOrderedChange(t, typeTree, orderedChange{ch: makeHeadDefChange("c-head"), addSeq: 3, orderId: o3})
	putOrderedChange(t, typeTree, orderedChange{ch: makeHeadDeleteChange("c-head-del-1"), addSeq: 4, orderId: o4})
	putOrderedChange(t, typeTree, orderedChange{ch: makeHeadDeleteChange("c-head-del-2"), addSeq: 5, orderId: o5})

	d2ShortId := crdt.DeriveRecordId("c-head-del-2")
	dv := types.EncodeDataVersion([]types.DataVersionPair{{TypeId: typeId, ShortId: d2ShortId}})
	contentTree := sp.tree(contentId)
	for i := 0; i < 3; i++ {
		contentTree.add(t, makeTicketChange(contentId, i, typeId, dv))
	}

	dbPath := filepath.Join(t.TempDir(), "heal-defs.db")
	func() {
		st, db := openShortIdStore(t, sp, dbPath)
		_, err := st.Get(ctx, typeId)
		require.NoError(t, err)

		// Simulate pre-v5 materialized state: hv["datasets"] = 4 and D2's shortId missing.
		shortColl, err := db.OpenCollection(ctx, typeId+"_"+typetype.ShortIdsDataset)
		require.NoError(t, err)
		require.NoError(t, shortColl.DeleteId(ctx, d2ShortId))

		metaColl, err := db.OpenCollection(ctx, crdt.MetaCollectionName)
		require.NoError(t, err)
		row, ok, err := crdt.ReadMetaRow(ctx, metaColl, typeId)
		require.NoError(t, err)
		require.True(t, ok)
		row.HandlerVersions[typetype.DatasetDefs] = 4
		require.NoError(t, crdt.WriteMetaRow(ctx, metaColl, crdt.MetaWrite{
			ObjectId:        typeId,
			SpaceId:         row.SpaceId,
			MaxAddSeq:       row.MaxAddSeq,
			MaxApplySeq:     row.MaxApplySeq,
			Window:          row.Window,
			HandlerVersions: row.HandlerVersions,
		}))

		_, err = st.Get(ctx, contentId)
		require.NoError(t, err)
		require.Len(t, countDetached(t, ctx, st), 3)
		require.NoError(t, st.Close())
		require.NoError(t, db.Close())
	}()

	oldDelay := reindexSweepStartDelay
	reindexSweepStartDelay = 0
	t.Cleanup(func() { reindexSweepStartDelay = oldDelay })

	db, err := anystore.Open(ctx, dbPath, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	sweeper := NewReindexSweeperWithWorkers(1)
	t.Cleanup(func() { _ = sweeper.Close() })
	st := NewStore(StoreConfig{DB: db, SpaceId: "spaceA", Sweeper: sweeper})
	sp.serve(t, st)
	t.Cleanup(func() { _ = st.Close() })
	st.StartReindexSweep()

	require.Eventually(t, func() bool {
		return len(countDetached(t, ctx, st)) == 0
	}, 5*time.Second, 20*time.Millisecond)

	objsColl, err := st.SharedObjects(ctx)
	require.NoError(t, err)
	doc, err := objsColl.FindId(ctx, contentId)
	require.NoError(t, err)
	assert.Equal(t, "Ticket 2", doc.Value().GetString(anytype.TypeId, "name"))
}

type openHookDB struct {
	anystore.DB
	target string
	after  func()
}

func (h *openHookDB) OpenCollection(ctx context.Context, name string) (anystore.Collection, error) {
	coll, err := h.DB.OpenCollection(ctx, name)
	if name == h.target && h.after != nil {
		fn := h.after
		h.after = nil
		fn()
	}
	return coll, err
}

func TestDrain_PerPassMemoPreventsMidScanSplitAndUnreadyPayloadsNotRetained(t *testing.T) {
	ctx := context.Background()
	sp := newScriptSpace()
	const (
		typeId    = "type-memo"
		contentId = "obj-memo"
		shortId   = "s-late"
	)

	dv := types.EncodeDataVersion([]types.DataVersionPair{{TypeId: typeId, ShortId: shortId}})
	contentTree := sp.tree(contentId)
	for i := 0; i < 2; i++ {
		contentTree.add(t, makeTicketChange(contentId, i, typeId, dv))
	}

	rawDB, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "memo.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = rawDB.Close() })

	hdb := &openHookDB{DB: rawDB}
	st := NewStore(StoreConfig{DB: hdb, SpaceId: "spaceA"})
	sp.serve(t, st)
	t.Cleanup(func() { _ = st.Close() })

	_, err = st.Get(ctx, contentId)
	require.NoError(t, err)
	require.Len(t, countDetached(t, ctx, st), 2)

	// Simulate shortId committing right after Drain probes row 0 during IterDetached.
	hdb.target = typeId + "_" + typetype.ShortIdsDataset
	hdb.after = func() {
		coll, cerr := rawDB.Collection(ctx, typeId+"_"+typetype.ShortIdsDataset)
		require.NoError(t, cerr)
		require.NoError(t, coll.UpsertOne(ctx, anyenc.MustParseJson(fmt.Sprintf(`{"id":%q,"_ver":{"id":"v1"}}`, shortId))))
	}

	require.NoError(t, st.Drain(ctx))
	require.Len(t, countDetached(t, ctx, st), 2, "per-pass memo keeps c-content-1 from draining ahead of c-content-0")

	require.NoError(t, st.Drain(ctx))
	require.Empty(t, countDetached(t, ctx, st))
	objsColl, err := st.SharedObjects(ctx)
	require.NoError(t, err)
	doc, err := objsColl.FindId(ctx, contentId)
	require.NoError(t, err)
	assert.Equal(t, "Ticket 1", doc.Value().GetString(anytype.TypeId, "name"))

	// Park 160 unready 256 KiB rows (40 MiB) plus 1 ready row, and measure live
	// retained heap inside the ready row's replay callback while Drain is active.
	payload := make([]byte, 256<<10)
	for i := 0; i < 160; i++ {
		require.NoError(t, st.Park(ctx, DetachedRow{
			ChangeId: fmt.Sprintf("u-%04d", i),
			SpaceId:  "spaceA",
			ObjectId: fmt.Sprintf("o-%02d", i%5),
			OrderId:  fmt.Sprintf("v-%04d", i),
			Payload:  payload,
			Pending:  []types.DataVersionPair{{TypeId: "type-missing", ShortId: "s-missing"}},
		}))
	}
	payload = nil

	const probeObjId = "obj-mem-probe"
	probeCh := makeTicketChange(probeObjId, 0, typeId, dv)
	probeRaw, err := object.NewCodec().Encode(&probeCh)
	require.NoError(t, err)
	probeOrder := scriptOrderIds.Next("")
	putOrderedChange(t, sp.tree(probeObjId), orderedChange{ch: probeCh, addSeq: 1, orderId: probeOrder})
	require.NoError(t, st.Park(ctx, DetachedRow{
		ChangeId: probeCh.ChangeId,
		SpaceId:  "spaceA",
		ObjectId: probeObjId,
		AddSeq:   1,
		OrderId:  probeOrder,
		Payload:  probeRaw,
		Pending:  []types.DataVersionPair{{TypeId: typeId, ShortId: shortId}},
	}))

	runtime.GC()
	var before, during runtime.MemStats
	runtime.ReadMemStats(&before)
	prevCache := st.cache
	st.cache = ocache.New(func(ctx context.Context, id string) (ocache.Object, error) {
		if id == probeObjId {
			runtime.GC()
			runtime.ReadMemStats(&during)
		}
		return sp.load(ctx, st, id)
	})
	_ = prevCache.Close()

	require.NoError(t, st.Drain(ctx))
	require.NotZero(t, during.HeapAlloc)
	retained := int64(during.HeapAlloc) - int64(before.HeapAlloc)
	assert.Less(t, retained, int64(10<<20), "unready row payloads must not be retained during Drain replay")
}
