package spaceobjects

import (
	"context"
	"path/filepath"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/fanout"
)

// feedStore builds a minimal Store wired only with what the change feed
// needs: a temp DB, a spaceId, and the registry. The query methods touch
// nothing else.
func feedStore(t *testing.T) (context.Context, *Store) {
	t.Helper()
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "feed.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return ctx, &Store{db: db, spaceId: "spaceA", changeSubs: fanout.New[ObjectChange]()}
}

func TestChangeRegistry_DispatchAndCancel(t *testing.T) {
	_, s := feedStore(t)

	var got []ObjectChange
	cancel := s.SubscribeChanges(func(ev ObjectChange) { got = append(got, ev) })
	assert.True(t, s.changeSubs.HasSubscribers())

	s.changeSubs.Dispatch(ObjectChange{ObjectId: "o1", ApplySeq: 7})
	s.changeSubs.Dispatch(ObjectChange{ObjectId: "o2", ApplySeq: 8})
	require.Equal(t, []ObjectChange{{ObjectId: "o1", ApplySeq: 7}, {ObjectId: "o2", ApplySeq: 8}}, got)

	cancel()
	assert.False(t, s.changeSubs.HasSubscribers())
	s.changeSubs.Dispatch(ObjectChange{ObjectId: "o3", ApplySeq: 9})
	assert.Len(t, got, 2, "no delivery after cancel")

	cancel() // idempotent
}

func TestChangeRegistry_NilCallbackNoOp(t *testing.T) {
	_, s := feedStore(t)
	cancel := s.SubscribeChanges(nil)
	assert.False(t, s.changeSubs.HasSubscribers())
	cancel() // safe
}

func TestStoreChangedObjects_DelegatesToMeta(t *testing.T) {
	ctx, s := feedStore(t)
	coll, err := s.metaCollection(ctx)
	require.NoError(t, err)
	require.NoError(t, crdt.WriteMetaRow(ctx, coll, crdt.MetaWrite{ObjectId: "o1", SpaceId: "spaceA", MaxAddSeq: 5, MaxApplySeq: 5}))
	require.NoError(t, crdt.WriteMetaRow(ctx, coll, crdt.MetaWrite{ObjectId: "o2", SpaceId: "spaceA", MaxAddSeq: 15, MaxApplySeq: 15}))
	require.NoError(t, crdt.WriteMetaRow(ctx, coll, crdt.MetaWrite{ObjectId: "other", SpaceId: "spaceB", MaxAddSeq: 99, MaxApplySeq: 99}))

	changed, err := s.ChangedObjects(ctx, 0, 0)
	require.NoError(t, err)
	require.Equal(t, []ObjectChange{{ObjectId: "o1", ApplySeq: 5}, {ObjectId: "o2", ApplySeq: 15}}, changed)

	max, err := s.MaxApplySeq(ctx)
	require.NoError(t, err)
	assert.Equal(t, uint64(15), max)

	since, err := s.ChangedObjects(ctx, 5, 0)
	require.NoError(t, err)
	require.Equal(t, []ObjectChange{{ObjectId: "o2", ApplySeq: 15}}, since)
}

func TestEnsureApplySeq_EagerlyBackfillsSeedsAndMintsGeneration(t *testing.T) {
	ctx, s := feedStore(t)
	s.applySeqs = crdt.NewApplySeqAllocator(s.seedApplySeq)

	coll, err := s.metaCollection(ctx)
	require.NoError(t, err)

	// Seed legacy pre-applySeq _meta rows (q set, as absent) and no space generation row.
	a := &anyenc.Arena{}
	for id, q := range map[string]int{"o1": 7, "o2": 42} {
		doc := a.NewObject()
		doc.Set("id", a.NewString(id))
		doc.Set("sp", a.NewString(s.spaceId))
		doc.Set("q", a.NewNumberInt(q))
		require.NoError(t, coll.UpsertOne(ctx, doc))
		a.Reset()
	}

	// EnsureApplySeq alone (no ChangedObjects, MaxApplySeq, or Generation calls)
	// must backfill raw _meta rows, seed the allocator, and mint the generation.
	require.NoError(t, s.EnsureApplySeq(ctx))

	for id, want := range map[string]int{"o1": 7, "o2": 42} {
		doc, derr := coll.FindId(ctx, id)
		require.NoError(t, derr)
		assert.Equal(t, want, doc.Value().GetInt("as"), "legacy _meta row %s must be backfilled eagerly", id)
	}

	cachedEpoch := s.CachedStoreEpoch()
	require.NotEmpty(t, cachedEpoch, "EnsureApplySeq must cache minted generation")
	persistedGen, err := crdt.ReadGeneration(ctx, coll, s.spaceId)
	require.NoError(t, err)
	assert.Equal(t, cachedEpoch, persistedGen)

	// Inside a ReadTx, CommittedWatermark sees the backfilled watermark and generation,
	// and applySeqs.Next allocates past 42 without needing a WriteTx seed.
	rtx, err := s.ReadTx(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, rtx.Commit()) }()

	epoch, seq, err := s.CommittedWatermark(rtx.Context())
	require.NoError(t, err)
	assert.Equal(t, cachedEpoch, epoch)
	assert.Equal(t, uint64(42), seq)

	next, err := s.applySeqs.Next(rtx.Context())
	require.NoError(t, err)
	assert.Equal(t, uint64(43), next)
}
