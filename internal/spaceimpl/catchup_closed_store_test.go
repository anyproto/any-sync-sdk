package spaceimpl

import (
	"context"
	"testing"
	"time"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/properties"
	"github.com/anyproto/any-sync-sdk/internal/spaceobjects"
	"github.com/anyproto/any-sync-sdk/internal/spacesync"
	"github.com/anyproto/any-sync-sdk/internal/techspace"
)

// TestCatchUp_ClosedStoreKeepsTheWatermark checks that a catch-up pass
// on a Store closed by an evict fails with ErrStoreClosed and persists
// no space watermark, so the pass on the live Store applies the change
// stored meanwhile.
func TestCatchUp_ClosedStoreKeepsTheWatermark(t *testing.T) {
	e := newLifecycleEnv(t, "catchup-closed-store")
	id := e.addSpace(t, techspace.SpaceIndexRecord{})
	sp, a := e.load(t, id)
	closed := a.store
	_, objectId := seedObject(t, e.ctx, sp)
	closed.Drop(objectId)
	stored := storeUnappliedChange(t, e.ctx, a, objectId)
	require.Less(t, objectWatermark(t, e, objectId), stored)
	before := spaceWatermark(t, e, id)

	require.NoError(t, e.s.Evict(e.ctx, id))
	err := spacesync.Run(e.ctx, e.s.app, e.s.db, closed)
	assert.ErrorIs(t, err, spaceobjects.ErrStoreClosed)
	assert.Equal(t, before, spaceWatermark(t, e, id), "the space watermark")

	live, err := e.s.StoreFor(e.ctx, id)
	require.NoError(t, err)
	require.NotSame(t, closed, live)
	require.NoError(t, spacesync.Run(e.ctx, e.s.app, e.s.db, live))
	assert.GreaterOrEqual(t, objectWatermark(t, e, objectId), stored, "the pass on the live Store applies the change")
}

// storeUnappliedChange appends a change to objectId's tree through a
// tree of its own, so no Object applies it, and returns its AddSeq.
func storeUnappliedChange(t *testing.T, ctx context.Context, a *spaceAttachment, objectId string) uint64 {
	t.Helper()
	ar := &anyenc.Arena{}
	ch := crdt.Change{
		Dataset: properties.Dataset,
		Records: []crdt.RecordChange{{
			Id:  objectId,
			Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"name"}, Payload: ar.NewString("unapplied")}},
		}},
	}
	data, err := object.NewCodec().Encode(&ch)
	require.NoError(t, err)
	ts, err := a.cs.Storage().TreeStorage(ctx, objectId)
	require.NoError(t, err)
	tree, err := objecttree.BuildObjectTree(ts, a.cs.Acl())
	require.NoError(t, err)
	tree.Lock()
	res, err := tree.AddContent(ctx, objecttree.SignableChangeContent{
		Data:              data,
		Key:               a.s.app.AccountKeys().SignKey,
		ShouldBeEncrypted: true,
		DataType:          properties.Dataset,
		Timestamp:         time.Now().Unix(),
	})
	tree.Unlock()
	require.NoError(t, err)
	raw := res.RawChanges()
	require.Len(t, raw, 1)
	sc, err := ts.Get(ctx, raw[0].Id)
	require.NoError(t, err)
	return sc.AddSeq
}

// objectWatermark reads the AddSeq objectId's projection has applied.
func objectWatermark(t *testing.T, e *lifecycleEnv, objectId string) uint64 {
	t.Helper()
	coll, err := e.s.db.Collection(e.ctx, crdt.MetaCollectionName)
	require.NoError(t, err)
	row, ok, err := crdt.ReadMetaRow(e.ctx, coll, objectId)
	require.NoError(t, err)
	require.True(t, ok)
	return row.MaxAddSeq
}

// spaceWatermark reads spaceId's persisted catch-up watermark.
func spaceWatermark(t *testing.T, e *lifecycleEnv, spaceId string) uint64 {
	t.Helper()
	coll, err := e.s.db.Collection(e.ctx, crdt.MetaCollectionName)
	require.NoError(t, err)
	v, err := crdt.LoadSpaceMaxAddSeq(e.ctx, coll, spaceId)
	require.NoError(t, err)
	return v
}
