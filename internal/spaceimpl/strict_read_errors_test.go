package spaceimpl

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	anyencv1 "github.com/anyproto/any-store/anyenc"
	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/files/gc"
	"github.com/anyproto/any-sync-sdk/internal/files/store"
	"github.com/anyproto/any-sync-sdk/internal/payloads"
	"github.com/anyproto/any-sync-sdk/internal/spaceobjects"
	"github.com/anyproto/any-sync-sdk/internal/subscribe"
	"github.com/anyproto/any-sync-sdk/space"
)

func TestQuery_EvictionReopenAndRefillRebuilding(t *testing.T) {
	ctx := context.Background()
	s, objId, hdb := newOfflineSpaceHooked(t)

	_, err := s.Modify(ctx, space.ModifyBatch{
		ObjectId: objId,
		Dataset:  "wt_notes",
		Records: []space.RecordModify{
			{Id: "r1", Upsert: true, Ops: []space.Op{{Type: space.OpSet, Path: "title", Value: "alpha"}}},
			{Id: "r2", Upsert: true, Ops: []space.Op{{Type: space.OpSet, Path: "title", Value: "beta"}}},
		},
	})
	require.NoError(t, err)

	obj, err := s.store.Get(ctx, objId)
	require.NoError(t, err)
	ctrl := obj.Controller()

	// Warm cached handle, then evict handles right between resolveTarget and page read inside Snapshot.
	coll, err := ctrl.OpenForRead(ctx, "wt_notes")
	require.NoError(t, err)
	require.NotNil(t, coll)

	hdb.setOnReadTx(func() {
		require.NoError(t, ctrl.CloseOwnedCollections())
	})
	snap, err := s.Query(objId, "wt_notes").Sort("title").Snapshot(ctx, space.QueryOpts{IncludeTotal: true})
	require.NoError(t, err)
	require.Len(t, snap.Initial, 2)
	assert.Equal(t, 2, snap.Total)

	// On a fresh space, close the cached handle directly (leaving it in ctrl's cache)
	// so Subscribe, All, Count, and Upsert all hit ErrCollectionClosed and recover via ReopenCollection.
	s2, objId2, _ := newOfflineSpaceHooked(t)
	_, err = s2.Modify(ctx, space.ModifyBatch{
		ObjectId: objId2,
		Dataset:  "wt_notes",
		Records: []space.RecordModify{
			{Id: "r1", Upsert: true, Ops: []space.Op{{Type: space.OpSet, Path: "title", Value: "one"}}},
			{Id: "r2", Upsert: true, Ops: []space.Op{{Type: space.OpSet, Path: "title", Value: "two"}}},
		},
	})
	require.NoError(t, err)

	obj2, err := s2.store.Get(ctx, objId2)
	require.NoError(t, err)
	ctrl2 := obj2.Controller()
	coll2, err := ctrl2.OpenForRead(ctx, "wt_notes")
	require.NoError(t, err)
	require.NotNil(t, coll2)
	require.NoError(t, coll2.Close())

	subRes, err := s2.Query(objId2, "wt_notes").Sort("title").Subscribe(ctx, space.QueryOpts{IncludeTotal: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = subRes.Sub.Close() })
	require.Len(t, subRes.Initial, 2)
	assert.Equal(t, 2, subRes.Total)

	require.NoError(t, coll2.Close())
	allRows, err := s2.Query(objId2, "wt_notes").Sort("title").All(ctx)
	require.NoError(t, err)
	assert.Len(t, allRows, 2)

	cnt, err := s2.Query(objId2, "wt_notes").Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 2, cnt)

	// upsertReadPage must also reopen on a closed cached handle instead of treating it as empty.
	stored, err := s2.upsertReadPage(ctx, objId2, "wt_notes", []space.UpsertRecord{{Id: "r1"}, {Id: "r2"}})
	require.NoError(t, err)
	assert.Len(t, stored, 2)

	// newRefill: reopening on ErrCollectionClosed returns rows when not rebuilding,
	// and defers (ErrRefillDeferred) instead of drifting when rebuilding is active.
	closedColl, err := ctrl2.ReopenCollection(ctx, "wt_notes")
	require.NoError(t, err)
	require.NotNil(t, closedColl)
	require.NoError(t, closedColl.Close())

	rebuilding := false
	refill := newRefill(refillSpec{
		ctx:   ctx,
		store: s2.store,
		source: func(context.Context, any) (refillTarget, error) {
			return refillTarget{
				coll:       closedColl,
				filter:     withoutTombstones(nil),
				stored:     withoutTombstones(nil),
				rebuilding: func() bool { return rebuilding },
				reopen:     func(c context.Context) (anystore.Collection, error) { return ctrl2.ReopenCollection(c, "wt_notes") },
			}, nil
		},
	})

	read, err := refill(obj2)
	require.NoError(t, err)
	var seen []string
	require.NoError(t, read.Rows(func(id string, _ *anyenc.Value) { seen = append(seen, id) }))
	assert.ElementsMatch(t, []string{"r1", "r2"}, seen)
	got, err := read.Lookup("r1")
	require.NoError(t, err)
	require.NotNil(t, got)
	read.Close()

	rebuilding = true
	readRebuild, err := refill(obj2)
	require.NoError(t, err)
	defer readRebuild.Close()
	err = readRebuild.Rows(func(string, *anyenc.Value) {})
	require.ErrorIs(t, err, subscribe.ErrRefillDeferred)
	_, err = readRebuild.Lookup("r1")
	require.ErrorIs(t, err, subscribe.ErrRefillDeferred)

	// Verify rebuilding=true on a live/open collection also defers Rows (0 yielded) and Lookup.
	openColl, err := ctrl2.ReopenCollection(ctx, "wt_notes")
	require.NoError(t, err)
	require.NotNil(t, openColl)
	_, err = openColl.FindId(ctx, "r1")
	require.NoError(t, err, "handle must be live/open before testing rebuild deferral")
	liveRebuildRefill := newRefill(refillSpec{
		ctx:   ctx,
		store: s2.store,
		source: func(context.Context, any) (refillTarget, error) {
			return refillTarget{
				coll:       openColl,
				filter:     withoutTombstones(nil),
				stored:     withoutTombstones(nil),
				rebuilding: func() bool { return true },
			}, nil
		},
	})
	liveRead, err := liveRebuildRefill(obj2)
	require.NoError(t, err)
	defer liveRead.Close()
	var liveYielded int
	err = liveRead.Rows(func(string, *anyenc.Value) { liveYielded++ })
	require.ErrorIs(t, err, subscribe.ErrRefillDeferred)
	assert.Zero(t, liveYielded)
	_, err = liveRead.Lookup("r1")
	require.ErrorIs(t, err, subscribe.ErrRefillDeferred)

	// Also verify nil collection while rebuilding defers rather than returning empty.
	nilRebuildRefill := newRefill(refillSpec{
		ctx:   ctx,
		store: s2.store,
		source: func(context.Context, any) (refillTarget, error) {
			return refillTarget{
				coll:       nil,
				rebuilding: func() bool { return true },
			}, nil
		},
	})
	_, err = nilRebuildRefill(obj2)
	require.ErrorIs(t, err, subscribe.ErrRefillDeferred)
}

func TestPayloads_InspectFindRowAndSpaceFilesStrictErrors(t *testing.T) {
	ctx := context.Background()
	s, ownerId := newOfflineSpace(t)
	s.parent = &Service{}

	pa := s.PayloadsInternal()
	fileId, payloadsObjId, err := pa.RegisterFile(ctx, ownerId, RegisterFileOpts{
		RootCid: "bafybeigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi",
		Size:    128,
		Enc:     payloads.EncPayload{Name: "doc.bin"},
	})
	require.NoError(t, err)
	require.NotEmpty(t, fileId)
	require.NotEmpty(t, payloadsObjId)

	// Fresh healthy space InspectObjects must have zero unresolved entries.
	inspector, ok := s.Payloads().(space.PayloadsInspector)
	require.True(t, ok, "PayloadsView must implement optional PayloadsInspector")
	insp, err := inspector.InspectObjects(ctx)
	require.NoError(t, err)
	assert.Empty(t, insp.Unresolved)
	require.Len(t, insp.Materialized, 1)
	assert.Equal(t, payloadsObjId, insp.Materialized[0].TreeId)
	assert.NotEmpty(t, insp.Materialized[0].Heads)

	// spaceFilesFromImpl succeeds on healthy space and reports the registered row.
	files, err := spaceFilesFromImpl(ctx, s)
	require.NoError(t, err)
	require.Len(t, files, 1)
	for _, r := range files {
		assert.Equal(t, gc.RootRows{FileIds: []string{fileId}}, r)
	}

	// spaceFilesFromImpl returns an indeterminate error when an object apply gap is present.
	gaps := spaceobjects.NewGapSet()
	s.store.SetGapSet(gaps)
	gaps.Set(payloadsObjId, true)
	_, err = spaceFilesFromImpl(ctx, s)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unapplied change gap")
	gaps.Set(payloadsObjId, false)

	// Corrupt payloads tree root so InspectTreeIdsByChangeType reports it Unresolved.
	handle, err := s.app.GetSpace(ctx, s.id)
	require.NoError(t, err)
	changesColl, err := handle.Inner().Storage().AnyStore().OpenCollection(ctx, "changes")
	require.NoError(t, err)
	rootDoc, err := changesColl.FindId(ctx, payloadsObjId)
	require.NoError(t, err)
	origBytes := rootDoc.Value().MarshalTo(nil)
	arena := &anyencv1.Arena{}
	corruptDoc, err := anyencv1.Parse(origBytes)
	require.NoError(t, err)
	corruptDoc.Set("r", arena.NewBinary([]byte("damaged-payloads-root")))
	require.NoError(t, changesColl.UpsertOne(ctx, corruptDoc))

	// With no KV index entry (filesStore == nil), FindRow falls back to scanning and
	// must return a non-ErrNotFound error so RunFileJob retains pending upload jobs.
	_, err = pa.FindRow(ctx, fileId)
	require.Error(t, err)
	assert.False(t, errors.Is(err, space.ErrNotFound), "unresolved payloads tree must not collapse to ErrNotFound")

	// spaceFilesFromImpl also fails closed when any tree is unresolved.
	_, err = spaceFilesFromImpl(ctx, s)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unresolved")
}

func TestAggregateAndPayloads_ReopenClosedHandleAndKVFallback(t *testing.T) {
	ctx := context.Background()
	s, ownerId := newOfflineSpace(t)
	kvDB, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "files.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = kvDB.Close() })
	fst, err := store.New(ctx, t.TempDir(), kvDB)
	require.NoError(t, err)
	s.parent = &Service{fstore: fst}

	// 1. Aggregate All/Count/Explain recover from closed cached collection handle instead of ErrBadPipeline.
	_, err = s.Modify(ctx, space.ModifyBatch{
		ObjectId: ownerId,
		Dataset:  "wt_notes",
		Records: []space.RecordModify{
			{Id: "a1", Upsert: true, Ops: []space.Op{{Type: space.OpSet, Path: "title", Value: "alpha"}}},
			{Id: "a2", Upsert: true, Ops: []space.Op{{Type: space.OpSet, Path: "title", Value: "beta"}}},
		},
	})
	require.NoError(t, err)
	obj, err := s.store.Get(ctx, ownerId)
	require.NoError(t, err)
	ctrl := obj.Controller()
	cached, err := ctrl.OpenForRead(ctx, "wt_notes")
	require.NoError(t, err)
	require.NoError(t, cached.Close())

	docs, err := s.Aggregate(ownerId, "wt_notes", nil).All(ctx)
	require.NoError(t, err, "Aggregate.All must reopen a closed handle")
	assert.Len(t, docs, 2)

	cached, err = ctrl.OpenForRead(ctx, "wt_notes")
	require.NoError(t, err)
	require.NoError(t, cached.Close())
	n, err := s.Aggregate(ownerId, "wt_notes", nil).Count(ctx)
	require.NoError(t, err, "Aggregate.Count must reopen a closed handle")
	assert.Equal(t, 2, n)

	cached, err = ctrl.OpenForRead(ctx, "wt_notes")
	require.NoError(t, err)
	require.NoError(t, cached.Close())
	plan, err := s.Aggregate(ownerId, "wt_notes", nil).Explain(ctx)
	require.NoError(t, err, "Aggregate.Explain must reopen a closed handle")
	assert.NotEmpty(t, plan)

	// 2. getRowIn reopens a closed payloads collection handle, and findRow falls
	// through to the strict scan when the local filesStore KV index handle is closed.
	pa := s.PayloadsInternal()
	fileId, payloadsObjId, err := pa.RegisterFile(ctx, ownerId, RegisterFileOpts{
		RootCid: "bafybeigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi",
		Size:    256,
		Enc:     payloads.EncPayload{Name: "a.bin"},
	})
	require.NoError(t, err)
	pObj, err := s.store.Get(ctx, payloadsObjId)
	require.NoError(t, err)
	pColl, err := pObj.Controller().OpenForRead(ctx, payloads.Dataset)
	require.NoError(t, err)
	require.NoError(t, pColl.Close())

	gotRow, err := pa.getRowIn(ctx, payloadsObjId, fileId)
	require.NoError(t, err, "getRowIn must reopen closed payloads collection handle")
	assert.Equal(t, fileId, gotRow.Id)

	// Close kvDB so kv.GetKV returns an error; findRow must fall through
	// to the strict payloads scan and still return the intact row.
	require.NoError(t, kvDB.Close())
	gotRow, err = pa.FindRow(ctx, fileId)
	require.NoError(t, err, "findRow must fall through KV cache error to strict scan")
	assert.Equal(t, fileId, gotRow.Id)
}

func TestSpaceFilesFromImpl_InlineAndMultiRowDurability(t *testing.T) {
	ctx := context.Background()
	s, ownerId := newOfflineSpace(t)
	s.parent = &Service{}
	pa := s.PayloadsInternal()

	// Inline row has no RootCid and must be excluded from SpaceFiles.
	_, _, err := pa.RegisterFile(ctx, ownerId, RegisterFileOpts{
		Size: 4,
		Enc:  payloads.EncPayload{Name: "inline.txt", Inline: []byte("tiny")},
	})
	require.NoError(t, err)

	const sharedRoot = "bafybeigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi"
	f1, _, err := pa.RegisterFile(ctx, ownerId, RegisterFileOpts{
		RootCid:     sharedRoot,
		Size:        128,
		NetworkSign: "sig-1",
		Enc:         payloads.EncPayload{Name: "a.bin"},
	})
	require.NoError(t, err)
	f2, _, err := pa.RegisterFile(ctx, ownerId, RegisterFileOpts{
		RootCid:     sharedRoot,
		Size:        128,
		NetworkSign: "sig-2",
		Enc:         payloads.EncPayload{Name: "b.bin"},
	})
	require.NoError(t, err)

	files, err := spaceFilesFromImpl(ctx, s)
	require.NoError(t, err)
	require.Len(t, files, 1)
	assert.True(t, files[sharedRoot].Durable)
	assert.ElementsMatch(t, []string{f1, f2}, files[sharedRoot].FileIds)

	// One unsigned row sharing the same rootCid makes the root non-durable.
	f3, _, err := pa.RegisterFile(ctx, ownerId, RegisterFileOpts{
		RootCid: sharedRoot,
		Size:    128,
		Enc:     payloads.EncPayload{Name: "c.bin"},
	})
	require.NoError(t, err)

	files, err = spaceFilesFromImpl(ctx, s)
	require.NoError(t, err)
	require.Len(t, files, 1)
	assert.False(t, files[sharedRoot].Durable)
	assert.ElementsMatch(t, []string{f1, f2, f3}, files[sharedRoot].FileIds)
}
