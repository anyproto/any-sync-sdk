package spaceobjects

import (
	"context"
	"path/filepath"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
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
