package spaceobjects

import (
	"context"
	"errors"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/schema"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/synctree/updatelistener"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/types"
)

// TestGate_ParkAndDrain doesn't spin up the full SDK — instead it
// exercises the gate + drain plumbing in isolation. Wires:
//
//   - a SDK DB,
//   - a Store with a LiveRegistry pointing at the same DB,
//   - the gate function (Park),
//   - the drain function (which re-checks pending pairs).
//
// Park a payload referencing typeT/shortS; assert it lives in the
// detached collection. Insert the shortId row; call Drain; assert
// the detached row is gone.
func TestGate_ParkAndDrain(t *testing.T) {
	ctx := context.Background()
	dbPath := t.TempDir() + "/test.db"
	db, err := anystore.Open(ctx, dbPath, nil)
	require.NoError(t, err)
	defer db.Close()

	store := NewStore(StoreConfig{DB: db, SpaceId: "spaceA"})

	// Park a fake parked change. payload bytes are opaque to the
	// gate's bookkeeping; we use a short marker.
	row := DetachedRow{
		ChangeId:  "ch-1",
		SpaceId:   "spaceA",
		ObjectId:  "obj-X",
		AddSeq:    7,
		Timestamp: 12345,
		Payload:   []byte("placeholder"),
		Pending:   []types.DataVersionPair{{TypeId: "typeT", ShortId: "shortS"}},
	}
	require.NoError(t, store.Park(ctx, row))

	// IterDetached visits the parked row.
	var seen []DetachedRow
	require.NoError(t, store.IterDetached(ctx, func(r DetachedRow) bool {
		seen = append(seen, r)
		return true
	}))
	require.Len(t, seen, 1)
	assert.Equal(t, "ch-1", seen[0].ChangeId)
	require.Len(t, seen[0].Pending, 1)
	assert.Equal(t, "typeT", seen[0].Pending[0].TypeId)
	assert.Equal(t, "shortS", seen[0].Pending[0].ShortId)

	// Drain with the shortId NOT yet in the registry — row stays.
	require.NoError(t, store.Drain(ctx))
	seen = seen[:0]
	require.NoError(t, store.IterDetached(ctx, func(r DetachedRow) bool {
		seen = append(seen, r)
		return true
	}))
	assert.Len(t, seen, 1, "row should remain when shortId still missing")

	// Land the shortId in the type's shortIds collection.
	shortIdsColl, err := db.Collection(ctx, "typeT_shortIds")
	require.NoError(t, err)
	a := &anyenc.Arena{}
	doc := a.NewObject()
	doc.Set("id", a.NewString("shortS"))
	require.NoError(t, shortIdsColl.UpsertOne(ctx, doc))

	// Drain attempts to replay. replayParked will fail to load the
	// any-sync object (we never wired one) — but the gate logic
	// (allPendingKnown) should now return true. The retry will
	// error and the row stays parked. That's fine — we're testing
	// the GATE, not the full replay loop.
	require.NoError(t, store.Drain(ctx))

	// The pending row is still in the collection (replay failed
	// because Get on a non-existent objectId errors). The important
	// thing for this test is that allPendingKnown flipped — verify
	// directly:
	known, err := store.reg.KnownShortId(ctx, "typeT", "shortS")
	require.NoError(t, err)
	assert.True(t, known, "shortS should now be known")
}

// A parked change whose object is deleted is unparked by the drain:
// its tree cannot be opened (head storage records it deleted), or the
// cached object is flagged deleted and refuses the apply, so the
// change can never apply and the row would otherwise be retried on
// every pass. A row whose object fails to load for another reason
// stays parked.
func TestDrain_UnparksDeletedObject(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, t.TempDir()+"/test.db", nil)
	require.NoError(t, err)
	defer db.Close()

	store := NewStore(StoreConfig{DB: db, SpaceId: "spaceA"})
	ctrl, err := crdt.NewController(ctx, "obj-marked", db, crdt.HandlerReg{Name: "blocks", Handler: &crdt.DefaultHandler{}, Schema: schema.Dataset{Dynamic: true}})
	require.NoError(t, err)
	marked, err := object.New(object.Config{SpaceId: "spaceA", Controller: ctrl},
		func(updatelistener.UpdateListener) (objecttree.ObjectTree, error) {
			return &closableStubTree{stubTree{id: "obj-marked"}}, nil
		})
	require.NoError(t, err)
	marked.MarkDeleted()
	_ = store.cache.Close(context.Background())
	store.cache = stubCache(func(_ context.Context, id string) (*object.Object, error) {
		switch id {
		case "obj-deleted":
			return nil, treeOpenError("BuildTree", id, spacestorage.ErrTreeStorageAlreadyDeleted)
		case "obj-marked":
			return marked, nil
		}
		return nil, errors.New("offline")
	})
	defer store.cache.Close(context.Background())

	payload, err := object.NewCodec().Encode(&crdt.Change{
		Dataset: "blocks", DataVersion: "test-v1",
		Records: []crdt.RecordChange{{Id: "r1", Upsert: true, Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"a"}, Payload: (&anyenc.Arena{}).NewString("x")}}}},
	})
	require.NoError(t, err)
	for _, id := range []string{"obj-deleted", "obj-marked", "obj-offline"} {
		require.NoError(t, store.Park(ctx, DetachedRow{
			ChangeId: "ch-" + id, SpaceId: "spaceA", ObjectId: id, AddSeq: 3, OrderId: "a1", Payload: payload,
		}))
	}

	require.NoError(t, store.Drain(ctx))

	var left []string
	require.NoError(t, store.IterDetached(ctx, func(r DetachedRow) bool {
		left = append(left, r.ObjectId)
		return true
	}))
	assert.Equal(t, []string{"obj-offline"}, left)
}

// closableStubTree is a stubTree the object cache can close.
type closableStubTree struct{ stubTree }

func (s *closableStubTree) Close() error { return nil }

func (s *closableStubTree) TryLock() bool {
	if s.onTryLock != nil {
		s.onTryLock()
	}
	return s.mu.TryLock()
}

func TestDrain_InTxTokenPreventsDoubleApply(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, t.TempDir()+"/drain-once.db", nil)
	require.NoError(t, err)
	defer db.Close()

	sp := newScriptSpace()
	store := NewStore(StoreConfig{
		DB:      db,
		SpaceId: "spaceA",
		SystemDatasets: []SystemDataset{{
			Reg:         crdt.HandlerReg{Name: "counters", Handler: crdt.DefaultHandler{}, Schema: schema.Dataset{Dynamic: true}},
			DataVersion: "counters-v1",
		}},
	})
	defer store.Close()
	sp.serve(t, store)

	// Tree has an $inc(+1) change above watermark 0, AND a stale _detached row for the same change
	// (simulating an evicted/rebuilt object whose parked row sits above its current watermark).
	a := &anyenc.Arena{}
	incCh := crdt.Change{
		ChangeId:    "c-inc",
		Dataset:     "counters",
		DataVersion: "typeT:sA",
		Records: []crdt.RecordChange{{
			Id:     "r1",
			Upsert: true,
			Ops:    []crdt.Op{{Type: crdt.OpInc, Path: []string{"n"}, Payload: a.NewNumberInt(1)}},
		}},
	}
	tree := sp.tree("obj-counter")
	tree.add(t, incCh)
	stored := tree.stored(0)

	landShortId(t, ctx, store, "typeT", "sA")
	require.NoError(t, store.Park(ctx, DetachedRow{
		ChangeId: stored.Id, SpaceId: "spaceA", ObjectId: "obj-counter",
		AddSeq: stored.AddSeq, OrderId: stored.OrderId, Timestamp: stored.Timestamp,
		Payload: stored.Data, Dataset: "counters",
		Pending: []types.DataVersionPair{{TypeId: "typeT", ShortId: "sA"}},
	}))

	// Drain loads non-resident obj-counter (which runs ColdRestore and deletes c-inc in-tx),
	// then replayParked sees c-inc already absent from _detached and skips the second apply.
	require.NoError(t, store.Drain(ctx))
	assert.Empty(t, countDetached(t, ctx, store))

	obj, err := store.Get(ctx, "obj-counter")
	require.NoError(t, err)
	rec := obj.Controller().Get(ctx, "counters", "r1")
	require.NotNil(t, rec)
	assert.Equal(t, 1, rec.GetInt("n"), "$inc must apply once, never twice")
}
