package spaceobjects

import (
	"context"
	"fmt"
	"path/filepath"
	"sort"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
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
	sort.Slice(tree.changes, func(i, j int) bool { return tree.changes[i].OrderId < tree.changes[j].OrderId })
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
	sort.Strings(out)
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
		row.HandlerVersions[typetype.DatasetPropertyDefs] = typetype.PropertyHandlerLocalVersion - 1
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
