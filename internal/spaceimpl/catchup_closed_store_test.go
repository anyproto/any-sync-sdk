package spaceimpl

import (
	"context"
	"sync"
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
	"github.com/anyproto/any-sync-sdk/space"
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

// TestCatchUp_ClosedStoreRefusedAtEntry checks that a catch-up pass on a
// Store closed by an evict fails with ErrStoreClosed while the space is
// loaded again with nothing above its watermark.
func TestCatchUp_ClosedStoreRefusedAtEntry(t *testing.T) {
	e := newLifecycleEnv(t, "catchup-closed-entry")
	id := e.addSpace(t, techspace.SpaceIndexRecord{})
	_, a := e.load(t, id)
	closed := a.store
	require.NoError(t, e.s.Evict(e.ctx, id))
	live, err := e.s.StoreFor(e.ctx, id)
	require.NoError(t, err)
	require.NoError(t, spacesync.Run(e.ctx, e.s.app, e.s.db, live), "the pass on the live Store")
	require.LessOrEqual(t, headsTop(t, e, id), spaceWatermark(t, e, id), "nothing above the watermark")

	err = spacesync.Run(e.ctx, e.s.app, e.s.db, closed)
	assert.ErrorIs(t, err, spaceobjects.ErrStoreClosed)
}

// TestReconcileDeletions_ClosedStoreRefused checks that a deletion
// reconcile on a Store closed by an evict fails with ErrStoreClosed and
// stores no gate while the space is loaded again, before and after the
// reconcile on the live Store.
func TestReconcileDeletions_ClosedStoreRefused(t *testing.T) {
	e := newLifecycleEnv(t, "reconcile-closed-store")
	id := e.addSpace(t, techspace.SpaceIndexRecord{})
	_, a := e.load(t, id)
	closed := a.store
	require.NoError(t, e.s.Evict(e.ctx, id))
	live, err := e.s.StoreFor(e.ctx, id)
	require.NoError(t, err)
	meta, err := e.s.db.Collection(e.ctx, crdt.MetaCollectionName)
	require.NoError(t, err)
	gateVersion := func() int {
		t.Helper()
		_, ver, err := crdt.LoadSpaceDeletedGate(e.ctx, meta, id)
		require.NoError(t, err)
		return ver
	}

	err = spacesync.ReconcileDeletions(e.ctx, e.s.app, e.s.db, closed)
	assert.ErrorIs(t, err, spaceobjects.ErrStoreClosed)
	assert.Zero(t, gateVersion(), "the closed Store's pass stores no gate")

	require.NoError(t, spacesync.ReconcileDeletions(e.ctx, e.s.app, e.s.db, live))
	require.NotZero(t, gateVersion(), "the live Store's pass stores the gate")
	err = spacesync.ReconcileDeletions(e.ctx, e.s.app, e.s.db, closed)
	assert.ErrorIs(t, err, spaceobjects.ErrStoreClosed)
}

// TestCatchUp_LoadsNoSpace checks that a catch-up pass over a space that
// is not loaded fails with ErrStoreClosed and leaves the space unloaded.
func TestCatchUp_LoadsNoSpace(t *testing.T) {
	e := newLifecycleEnv(t, "catchup-loads-no-space")
	id := e.addSpace(t, techspace.SpaceIndexRecord{})
	st := spaceobjects.NewStore(spaceobjects.StoreConfig{DB: e.s.db, SpaceId: id})
	t.Cleanup(func() { _ = st.Close() })

	err := spacesync.Run(e.ctx, e.s.app, e.s.db, st)
	assert.ErrorIs(t, err, spaceobjects.ErrStoreClosed)
	e.requireNotLoaded(t, id)
}

// TestCatchUp_ClosingRuntimeKeepsTheWatermark checks that a catch-up pass
// over a space whose runtime starts to close under it, while its Store is
// still open, fails with ErrStoreClosed and persists no space watermark.
func TestCatchUp_ClosingRuntimeKeepsTheWatermark(t *testing.T) {
	e := newLifecycleEnv(t, "catchup-closing-runtime")
	id := e.addSpace(t, techspace.SpaceIndexRecord{})
	sp, a := e.load(t, id)
	typeId, objectId := seedObject(t, e.ctx, sp)
	a.store.Drop(objectId)
	unappliedSet{objectId: objectId, path: titlePath(t, e.ctx, sp, typeId)}.store(t, e.ctx, a)
	before := spaceWatermark(t, e, id)

	// The pass's restore of objectId waits in its change callback; the
	// runtime's close waits in a watcher stop, before the Store closes.
	restoring, restored := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(restored) })
	t.Cleanup(release)
	var once sync.Once
	defer a.store.SubscribeChanges(func(oc spaceobjects.ObjectChange) {
		if oc.ObjectId == objectId {
			once.Do(func() {
				close(restoring)
				<-restored
			})
		}
	})()
	stopping, stopped := make(chan struct{}), make(chan struct{})
	unstop := sync.OnceFunc(func() { close(stopped) })
	t.Cleanup(unstop)
	require.True(t, a.watch(stopFunc(func() {
		close(stopping)
		<-stopped
	})))

	pass := goErr(func() error { return spacesync.Run(e.ctx, e.s.app, e.s.db, a.store) })
	recv(t, restoring, "the pass's restore")
	evicted := goErr(func() error { return e.s.Evict(e.ctx, id) })
	recv(t, stopping, "the attachment's close")
	require.False(t, a.store.Closed(), "the Store is open while the runtime closes")
	release()
	assert.ErrorIs(t, recv(t, pass, "the pass"), spaceobjects.ErrStoreClosed)
	assert.Equal(t, before, spaceWatermark(t, e, id), "the space watermark")
	unstop()
	require.NoError(t, recv(t, evicted, "the evict"))
}

// storeUnappliedChange appends a change to objectId's tree through a
// tree of its own, so no Object applies it, and returns its AddSeq.
func storeUnappliedChange(t *testing.T, ctx context.Context, a *spaceAttachment, objectId string) uint64 {
	t.Helper()
	ar := &anyenc.Arena{}
	return appendChange(t, ctx, a, crdt.Change{
		Dataset: properties.Dataset,
		Records: []crdt.RecordChange{{
			Id:  objectId,
			Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"name"}, Payload: ar.NewString("unapplied")}},
		}},
	})
}

// unappliedSet is a change that sets path, a field of the properties
// dataset, on objectId's own record, creating the record if needed.
type unappliedSet struct {
	objectId, path string
}

// store appends the change to objectId's tree through a tree of its own,
// so no Object applies it. Its restore writes the record and reaches
// the change subscribers.
func (u unappliedSet) store(t *testing.T, ctx context.Context, a *spaceAttachment) {
	t.Helper()
	ar := &anyenc.Arena{}
	fields := ar.NewObject()
	fields.Set(u.path, ar.NewString("unapplied"))
	appendChange(t, ctx, a, crdt.Change{
		Dataset: properties.Dataset,
		Records: []crdt.RecordChange{{
			Id:     u.objectId,
			Upsert: true,
			Ops:    []crdt.Op{{Type: crdt.OpSet, Payload: fields}},
		}},
	})
}

// titlePath adds a synced string property to typeId and returns its
// path in the properties dataset.
func titlePath(t *testing.T, ctx context.Context, sp space.Space, typeId string) string {
	t.Helper()
	propId, err := sp.Types().AddProperty(ctx, typeId, space.PropertyDraft{Name: "Title", Kind: space.PropertyKindString})
	require.NoError(t, err)
	return typeId + "." + propId
}

// appendChange appends ch to the tree of its first record's object
// through a tree of its own, so no Object applies it, and returns its
// AddSeq.
func appendChange(t *testing.T, ctx context.Context, a *spaceAttachment, ch crdt.Change) uint64 {
	t.Helper()
	objectId := ch.Records[0].Id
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

// headsTop reads the highest AddSeq in the head store of the loaded space
// spaceId.
func headsTop(t *testing.T, e *lifecycleEnv, spaceId string) uint64 {
	t.Helper()
	h, ok := e.s.app.PickSpace(e.ctx, spaceId)
	require.True(t, ok, "the space is loaded")
	top, err := h.Inner().Storage().HeadStorage().MaxLastAddSeq(e.ctx)
	require.NoError(t, err)
	return top
}
