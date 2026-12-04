package crdt

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Pins the key order the writers produce today; delete on purpose when a codec reorders keys (hv's inner order is Go map order, so one entry).
func TestMetaRow_KeyOrderWrittenToday(t *testing.T) {
	db, coll := openMetaColl(t)

	persistObjectMeta(t, coll, "obj1", objectMeta{5, 9, map[string]int{"blocks": 1}, "spaceA"})
	assert.Equal(t, []string{"id", "q", "as", "sp", "hv"}, metaRowKeys(t, coll, "obj1"))

	ctrl := newMetaController(t, db, "obj1", "spaceA")
	leaf := LocalLeaf{Dataset: testDS, RecordId: "r1", Path: []string{"pinned"}, Value: leafValue(t, "true")}
	require.NoError(t, ctrl.ResetForReindex(ctx, []LocalLeaf{leaf}))
	assert.Equal(t, []string{"id", "q", "as", "sp", "hv", "rp"}, metaRowKeys(t, coll, "obj1"))
	localColl, err := db.OpenCollection(ctx, ReindexLocalCollectionName)
	require.NoError(t, err)
	chunkDoc, err := localColl.FindId(ctx, "obj1 00000000")
	require.NoError(t, err)
	assert.Equal(t, []string{"id", "sp", "l"}, objectKeys(t, chunkDoc.Value()))
	items := chunkDoc.Value().GetArray("l")
	require.Len(t, items, 1)
	assert.Equal(t, []string{"d", "r", "p", "v"}, objectKeys(t, items[0]))

	require.NoError(t, PersistDeletionMark(ctx, coll, DeletionMark{ObjectId: "obj1", SpaceId: "spaceA", ApplySeq: 10}))
	assert.Equal(t, []string{"id", "q", "as", "sp", "hv", "rp", "del"}, metaRowKeys(t, coll, "obj1"))

	require.NoError(t, ctrl.PersistVersions(ctx))
	assert.Equal(t, []string{"id", "q", "as", "sp", "del"}, metaRowKeys(t, coll, "obj1"))

	require.NoError(t, PersistDeletionMark(ctx, coll, DeletionMark{ObjectId: "o2", SpaceId: "spaceA", ApplySeq: 3}))
	assert.Equal(t, []string{"id", "del", "as", "sp"}, metaRowKeys(t, coll, "o2"))
	persistObjectMeta(t, coll, "o2", objectMeta{1, 4, map[string]int{"blocks": 1}, "spaceA"})
	assert.Equal(t, []string{"id", "del", "as", "sp", "q", "hv"}, metaRowKeys(t, coll, "o2"))

	_, err = LoadOrInitGeneration(ctx, coll, "sA")
	require.NoError(t, err)
	require.NoError(t, PersistSpaceMaxAddSeq(ctx, coll, "sA", 100))
	require.NoError(t, PersistSpaceDeletedGate(ctx, coll, "sA", SpaceDeletedGate{Head: "h1", Version: 2}))
	require.NoError(t, BackfillApplySeq(ctx, coll, "sA"))
	assert.Equal(t, []string{"id", "gen", "q", "dh", "dv", "asbf"}, metaRowKeys(t, coll, SpaceMetaKey("sA")))

	require.NoError(t, PersistSpaceDeletedGate(ctx, coll, "sB", SpaceDeletedGate{Head: "h1", Version: 2}))
	require.NoError(t, BackfillApplySeq(ctx, coll, "sB"))
	require.NoError(t, PersistSpaceMaxAddSeq(ctx, coll, "sB", 100))
	_, err = LoadOrInitGeneration(ctx, coll, "sB")
	require.NoError(t, err)
	assert.Equal(t, []string{"id", "dh", "dv", "asbf", "q", "gen"}, metaRowKeys(t, coll, SpaceMetaKey("sB")))

	insertMetaRows(t, coll, `{"id":"legacy","sp":"sC","q":4}`)
	require.NoError(t, BackfillApplySeq(ctx, coll, "sC"))
	assert.Equal(t, []string{"id", "sp", "q", "as"}, metaRowKeys(t, coll, "legacy"))
}
