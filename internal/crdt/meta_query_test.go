package crdt

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestQueryChangedObjects_FiltersBySpaceAndSince(t *testing.T) {
	_, coll := openMetaColl(t)
	require.NoError(t, EnsureMetaIndexes(ctx, coll))

	// Space A objects at various AddSeqs.
	require.NoError(t, WriteMetaRow(ctx, coll, MetaWrite{ObjectId: "a1", SpaceId: "spaceA", MaxAddSeq: 5, MaxApplySeq: 5}))
	require.NoError(t, WriteMetaRow(ctx, coll, MetaWrite{ObjectId: "a2", SpaceId: "spaceA", MaxAddSeq: 12, MaxApplySeq: 12}))
	require.NoError(t, WriteMetaRow(ctx, coll, MetaWrite{ObjectId: "a3", SpaceId: "spaceA", MaxAddSeq: 20, MaxApplySeq: 20}))
	// A different space — must never leak into spaceA results.
	require.NoError(t, WriteMetaRow(ctx, coll, MetaWrite{ObjectId: "b1", SpaceId: "spaceB", MaxAddSeq: 99, MaxApplySeq: 99}))
	// The per-space watermark row (keyed space:<id>, no `sp`) — excluded.
	require.NoError(t, PersistSpaceMaxAddSeq(ctx, coll, "spaceA", 1000))

	got, err := QueryChangedObjects(ctx, coll, ChangedObjectsQuery{SpaceId: "spaceA", Since: 10})
	require.NoError(t, err)
	require.Len(t, got, 2)
	// Ordered ascending by ApplySeq.
	assert.Equal(t, ObjectSeq{ObjectId: "a2", ApplySeq: 12}, got[0])
	assert.Equal(t, ObjectSeq{ObjectId: "a3", ApplySeq: 20}, got[1])
}

func TestQueryChangedObjects_PaginatesByAddSeq(t *testing.T) {
	_, coll := openMetaColl(t)
	require.NoError(t, EnsureMetaIndexes(ctx, coll))

	for i, id := range []string{"o1", "o2", "o3", "o4"} {
		require.NoError(t, WriteMetaRow(ctx, coll, MetaWrite{ObjectId: id, SpaceId: "s", MaxAddSeq: uint64((i + 1) * 10), MaxApplySeq: uint64((i + 1) * 10)}))
	}

	page1, err := QueryChangedObjects(ctx, coll, ChangedObjectsQuery{SpaceId: "s", Limit: 2})
	require.NoError(t, err)
	require.Len(t, page1, 2)
	assert.Equal(t, "o1", page1[0].ObjectId)
	assert.Equal(t, "o2", page1[1].ObjectId)

	// Resume from the last ApplySeq of page1.
	page2, err := QueryChangedObjects(ctx, coll, ChangedObjectsQuery{SpaceId: "s", Since: page1[1].ApplySeq, Limit: 2})
	require.NoError(t, err)
	require.Len(t, page2, 2)
	assert.Equal(t, "o3", page2[0].ObjectId)
	assert.Equal(t, "o4", page2[1].ObjectId)
}

func TestQueryChangedObjects_SkipsUnscopedRows(t *testing.T) {
	_, coll := openMetaColl(t)
	require.NoError(t, EnsureMetaIndexes(ctx, coll))

	// A row written before space-scoping (no `sp`) — invisible until its
	// next change backfills the field (lazy "index from now on").
	require.NoError(t, WriteMetaRow(ctx, coll, MetaWrite{ObjectId: "legacy", MaxAddSeq: 50, MaxApplySeq: 50}))
	require.NoError(t, WriteMetaRow(ctx, coll, MetaWrite{ObjectId: "scoped", SpaceId: "s", MaxAddSeq: 60, MaxApplySeq: 60}))

	got, err := QueryChangedObjects(ctx, coll, ChangedObjectsQuery{SpaceId: "s"})
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, "scoped", got[0].ObjectId)
}

func TestMaxObjectApplySeq(t *testing.T) {
	_, coll := openMetaColl(t)
	require.NoError(t, EnsureMetaIndexes(ctx, coll))

	got, err := MaxObjectApplySeq(ctx, coll, "s")
	require.NoError(t, err)
	assert.Equal(t, uint64(0), got, "empty space")

	require.NoError(t, WriteMetaRow(ctx, coll, MetaWrite{ObjectId: "o1", SpaceId: "s", MaxAddSeq: 10, MaxApplySeq: 10}))
	require.NoError(t, WriteMetaRow(ctx, coll, MetaWrite{ObjectId: "o2", SpaceId: "s", MaxAddSeq: 35, MaxApplySeq: 35}))
	require.NoError(t, WriteMetaRow(ctx, coll, MetaWrite{ObjectId: "other", SpaceId: "otherSpace", MaxAddSeq: 99, MaxApplySeq: 99}))

	got, err = MaxObjectApplySeq(ctx, coll, "s")
	require.NoError(t, err)
	assert.Equal(t, uint64(35), got, "max within space, ignores other spaces")
}

func TestMaxObjectApplySeq_SeeksSparseIndex(t *testing.T) {
	_, coll := openMetaColl(t)
	require.NoError(t, EnsureMetaIndexes(ctx, coll))
	for i := 1; i <= 200; i++ {
		require.NoError(t, WriteMetaRow(ctx, coll, MetaWrite{ObjectId: fmt.Sprintf("o%03d", i), SpaceId: "s", MaxAddSeq: uint64(i), MaxApplySeq: uint64(i)}))
	}
	require.NoError(t, WriteMetaRow(ctx, coll, MetaWrite{ObjectId: "legacy", SpaceId: "s", MaxAddSeq: 500}))

	explain, err := maxApplySeqQuery(coll, "s").Explain(ctx)
	require.NoError(t, err)
	assert.Contains(t, explain.Plan, "IndexSeek  Index: idx__meta_sp_as", explain.Plan)

	got, err := MaxObjectApplySeq(ctx, coll, "s")
	require.NoError(t, err)
	assert.Equal(t, uint64(200), got)
}

// TestBackfillApplySeq seeds applySeq := addSeq on legacy rows exactly
// once, leaving rows that already carry an applySeq untouched.
func TestBackfillApplySeq(t *testing.T) {
	_, coll := openMetaColl(t)
	require.NoError(t, EnsureMetaIndexes(ctx, coll))

	// Legacy rows: addSeq only (pre-applySeq schema).
	require.NoError(t, WriteMetaRow(ctx, coll, MetaWrite{ObjectId: "old1", SpaceId: "s", MaxAddSeq: 5}))
	require.NoError(t, WriteMetaRow(ctx, coll, MetaWrite{ObjectId: "old2", SpaceId: "s", MaxAddSeq: 9}))
	// A post-applySeq row — backfill must not touch it.
	require.NoError(t, WriteMetaRow(ctx, coll, MetaWrite{ObjectId: "new1", SpaceId: "s", MaxAddSeq: 3, MaxApplySeq: 12}))
	// Another space's legacy row — out of scope.
	require.NoError(t, WriteMetaRow(ctx, coll, MetaWrite{ObjectId: "other", SpaceId: "other", MaxAddSeq: 50}))

	require.NoError(t, BackfillApplySeq(ctx, coll, "s"))

	got, err := QueryChangedObjects(ctx, coll, ChangedObjectsQuery{SpaceId: "s"})
	require.NoError(t, err)
	require.Len(t, got, 3)
	assert.Equal(t, ObjectSeq{ObjectId: "old1", ApplySeq: 5}, got[0])
	assert.Equal(t, ObjectSeq{ObjectId: "old2", ApplySeq: 9}, got[1])
	assert.Equal(t, ObjectSeq{ObjectId: "new1", ApplySeq: 12}, got[2])

	maxSeq, err := MaxObjectApplySeq(ctx, coll, "s")
	require.NoError(t, err)
	assert.Equal(t, uint64(12), maxSeq)

	// Idempotent — the flag short-circuits, values unchanged.
	require.NoError(t, BackfillApplySeq(ctx, coll, "s"))
	again, err := QueryChangedObjects(ctx, coll, ChangedObjectsQuery{SpaceId: "s"})
	require.NoError(t, err)
	assert.Equal(t, got, again)

	// The other space stays unbackfilled until its own call.
	other, err := QueryChangedObjects(ctx, coll, ChangedObjectsQuery{SpaceId: "other"})
	require.NoError(t, err)
	assert.Empty(t, other)
}
