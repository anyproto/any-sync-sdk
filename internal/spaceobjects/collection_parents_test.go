package spaceobjects

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/properties"
	"github.com/anyproto/any-sync-sdk/internal/types"
	anytype "github.com/anyproto/any-sync-sdk/internal/types/any"
	collectiontype "github.com/anyproto/any-sync-sdk/internal/types/collection"
	typetype "github.com/anyproto/any-sync-sdk/internal/types/type"
)

type collPassFailDB struct {
	anystore.DB
	failOpenObjects atomic.Bool
	failWriteTx     atomic.Bool
	failCommit      atomic.Bool
}

func (d *collPassFailDB) OpenCollection(ctx context.Context, name string) (anystore.Collection, error) {
	if d.failOpenObjects.Load() && strings.HasSuffix(name, "_"+SpaceObjectsCollection) {
		return nil, errors.New("injected OpenCollection failure")
	}
	return d.DB.OpenCollection(ctx, name)
}

func (d *collPassFailDB) WriteTx(ctx context.Context) (anystore.WriteTx, error) {
	if d.failWriteTx.Load() {
		return nil, errors.New("injected WriteTx failure")
	}
	tx, err := d.DB.WriteTx(ctx)
	if err != nil {
		return nil, err
	}
	if d.failCommit.Load() {
		return &collPassFailTx{WriteTx: tx}, nil
	}
	return tx, nil
}

type collPassFailTx struct{ anystore.WriteTx }

func (t *collPassFailTx) Commit() error {
	_ = t.WriteTx.Rollback()
	return errors.New("injected commit failure")
}

// collPassCoordDB coordinates deterministic overlap between syncCollectionParentFromRow's FindId
// and a concurrent member join's WriteTx.
type collPassCoordDB struct {
	anystore.DB
	armed         atomic.Bool
	slowRow       string
	findEntered   chan struct{}
	releaseFindId chan struct{}
	findOnce      sync.Once
	txEntered     chan struct{}
	txOnce        sync.Once
}

func (d *collPassCoordDB) OpenCollection(ctx context.Context, name string) (anystore.Collection, error) {
	c, err := d.DB.OpenCollection(ctx, name)
	if err != nil {
		return nil, err
	}
	return &collPassCoordColl{Collection: c, db: d}, nil
}

func (d *collPassCoordDB) WriteTx(ctx context.Context) (anystore.WriteTx, error) {
	tx, err := d.DB.WriteTx(ctx)
	if err != nil {
		return nil, err
	}
	if d.armed.Load() {
		select {
		case <-d.findEntered:
			d.txOnce.Do(func() { close(d.txEntered) })
		default:
		}
	}
	return tx, nil
}

type collPassCoordColl struct {
	anystore.Collection
	db *collPassCoordDB
}

func (c *collPassCoordColl) FindId(ctx context.Context, id any) (anystore.Doc, error) {
	if c.db.armed.Load() && id == c.db.slowRow {
		c.db.findOnce.Do(func() {
			close(c.db.findEntered)
			select {
			case <-c.db.releaseFindId:
			case <-time.After(10 * time.Second):
			}
		})
	}
	return c.Collection.FindId(ctx, id)
}

func cpCollectionCreateChange(id, parent string) crdt.Change {
	a := &anyenc.Arena{}
	obj := a.NewObject()
	obj.Set(anytype.TypeId+"."+anytype.FieldType, a.NewString(collectiontype.MetaMarker))
	obj.Set(anytype.TypeId+".name", a.NewString("C "+id))
	if parent != "" {
		obj.Set(collectiontype.TypeId+"."+collectiontype.FieldParentIdProp, a.NewString(parent))
	}
	return crdt.Change{
		ChangeId:      id + "-create",
		Dataset:       properties.Dataset,
		FormatVersion: properties.FormatVersion,
		Timestamp:     1_700_000_001,
		Records:       []crdt.RecordChange{{Id: id, Upsert: true, Ops: []crdt.Op{{Type: crdt.OpSet, Payload: obj}}}},
	}
}

func cpSetParentChange(id, changeId, parent string) crdt.Change {
	a := &anyenc.Arena{}
	var op crdt.Op
	if parent == "" {
		op = crdt.Op{Type: crdt.OpUnset, Path: []string{collectiontype.TypeId, collectiontype.FieldParentIdProp}}
	} else {
		op = crdt.Op{Type: crdt.OpSet, Path: []string{collectiontype.TypeId, collectiontype.FieldParentIdProp}, Payload: a.NewString(parent)}
	}
	return crdt.Change{
		ChangeId:      changeId,
		Dataset:       properties.Dataset,
		FormatVersion: properties.FormatVersion,
		Timestamp:     1_700_000_010,
		Records:       []crdt.RecordChange{{Id: id, Ops: []crdt.Op{op}}},
	}
}

func cpMemberCreateChange(id string, direct ...string) crdt.Change {
	a := &anyenc.Arena{}
	obj := a.NewObject()
	obj.Set(anytype.TypeId+".name", a.NewString("O "+id))
	if len(direct) > 0 {
		arr := a.NewArray()
		for i, c := range direct {
			arr.SetArrayItem(i, a.NewString(c))
		}
		obj.Set(anytype.TypeId+"."+anytype.FieldDirectCollections, arr)
	}
	return crdt.Change{
		ChangeId:      id + "-create",
		Dataset:       properties.Dataset,
		FormatVersion: properties.FormatVersion,
		Timestamp:     1_700_000_002,
		Records:       []crdt.RecordChange{{Id: id, Upsert: true, Ops: []crdt.Op{{Type: crdt.OpSet, Payload: obj}}}},
	}
}

func cpStageAndApply(t *testing.T, sp *scriptSpace, st *Store, id string, seq uint64, orderId string, ch crdt.Change) func() error {
	t.Helper()
	tr := sp.tree(id)
	putOrderedChange(t, tr, orderedChange{ch: ch, addSeq: seq, orderId: orderId})
	return func() error {
		if obj := st.PeekLoaded(id); obj != nil {
			tr.Lock()
			defer tr.Unlock()
			return obj.Update(tr)
		}
		_, err := st.Get(context.Background(), id)
		return err
	}
}

func cpDeliver(t *testing.T, sp *scriptSpace, st *Store, id string, seq uint64, orderId string, ch crdt.Change) {
	t.Helper()
	require.NoError(t, cpStageAndApply(t, sp, st, id, seq, orderId, ch)())
}

func cpRowStrings(v *anyenc.Value, path ...string) []string {
	if v == nil {
		return nil
	}
	var out []string
	for _, e := range v.GetArray(path...) {
		out = append(out, string(e.GetStringBytes()))
	}
	return out
}

func TestCollectionParents_RecoverCrashAndFailedChunksAndCloseMidPass(t *testing.T) {
	const memberCount = 1200
	ord1 := scriptOrderIds.Next("")
	ord2 := scriptOrderIds.Next(ord1)

	setupEnv := func(t *testing.T) (string, *scriptSpace, *collPassFailDB, *Store) {
		ctx := context.Background()
		path := filepath.Join(t.TempDir(), "cp.db")
		raw, err := anystore.Open(ctx, path, nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = raw.Close() })
		fdb := &collPassFailDB{DB: raw}
		sp := newScriptSpace()
		st := NewStore(StoreConfig{DB: fdb, SpaceId: "spaceA"})
		require.NoError(t, st.EnsureApplySeq(ctx))
		sp.serve(t, st)
		for _, cid := range []string{"colA", "colB"} {
			cpDeliver(t, sp, st, cid, 1, ord1, cpCollectionCreateChange(cid, ""))
		}
		for i := range memberCount {
			mid := fmt.Sprintf("m%04d", i)
			cpDeliver(t, sp, st, mid, 1, ord1, cpMemberCreateChange(mid, "colA"))
		}
		return path, sp, fdb, st
	}

	countByCollection := func(t *testing.T, st *Store, cid string) int {
		coll, err := st.SharedObjects(context.Background())
		require.NoError(t, err)
		n, err := coll.Find(query.Key{
			Path:   []string{anytype.TypeId, anytype.FieldCollections},
			Filter: query.NewComp(query.CompOpEq, cid),
		}).Count(context.Background())
		require.NoError(t, err)
		return n
	}

	t.Run("crash_before_member_pass", func(t *testing.T) {
		path, sp, fdb, st := setupEnv(t)
		st.collectionParentsMu.Lock()
		st.collectionParents["colA"] = "colB"
		st.collectionParentsMu.Unlock()
		cpDeliver(t, sp, st, "colA", 2, ord2, cpSetParentChange("colA", "colA-p1", "colB"))
		require.Zero(t, countByCollection(t, st, "colB"))

		require.NoError(t, st.Close())
		require.NoError(t, fdb.DB.Close())

		// Reopen after acks exist with OpenCollection failing: initCollectionParents seeds from acked without stripping members.
		raw2, err := anystore.Open(context.Background(), path, nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = raw2.Close() })
		st2 := NewStore(StoreConfig{DB: raw2, SpaceId: "spaceA"})
		require.NoError(t, st2.EnsureApplySeq(context.Background()))
		sp.serve(t, st2)

		assert.Equal(t, memberCount, countByCollection(t, st2, "colB"))
		require.NoError(t, st2.Close())
		require.NoError(t, raw2.Close())

		rawFail, err := anystore.Open(context.Background(), path, nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = rawFail.Close() })
		fdbFail := &collPassFailDB{DB: rawFail}
		fdbFail.failOpenObjects.Store(true)
		stFail := NewStore(StoreConfig{DB: fdbFail, SpaceId: "spaceA"})
		assert.Equal(t, "colB", stFail.CollectionParent("colA"))
		fdbFail.failOpenObjects.Store(false)
		assert.Equal(t, memberCount, countByCollection(t, stFail, "colB"))
		require.NoError(t, stFail.Close())
		require.NoError(t, rawFail.Close())
	})

	for _, mode := range []string{"writetx", "commit"} {
		t.Run("failed_second_chunk_"+mode, func(t *testing.T) {
			path, sp, fdb, st := setupEnv(t)
			var once sync.Once
			cancel := st.SubscribeChanges(func(oc ObjectChange) {
				if strings.HasPrefix(oc.ObjectId, "m") {
					once.Do(func() {
						if mode == "writetx" {
							fdb.failWriteTx.Store(true)
						} else {
							fdb.failCommit.Store(true)
						}
					})
				}
			})
			cpDeliver(t, sp, st, "colA", 2, ord2, cpSetParentChange("colA", "colA-p1", "colB"))
			fdb.failWriteTx.Store(false)
			fdb.failCommit.Store(false)
			cancel()

			assert.Equal(t, 500, countByCollection(t, st, "colB"))

			require.NoError(t, st.Close())
			require.NoError(t, fdb.DB.Close())

			raw2, err := anystore.Open(context.Background(), path, nil)
			require.NoError(t, err)
			t.Cleanup(func() { _ = raw2.Close() })
			st2 := NewStore(StoreConfig{DB: raw2, SpaceId: "spaceA"})
			t.Cleanup(func() { _ = st2.Close() })
			require.NoError(t, st2.EnsureApplySeq(context.Background()))
			sp.serve(t, st2)

			assert.Equal(t, memberCount, countByCollection(t, st2, "colB"))
		})
	}

	t.Run("close_mid_pass", func(t *testing.T) {
		_, sp, _, st := setupEnv(t)
		var once sync.Once
		closed := make(chan error, 1)
		cancel := st.SubscribeChanges(func(oc ObjectChange) {
			if strings.HasPrefix(oc.ObjectId, "m") {
				once.Do(func() { go func() { closed <- st.Close() }() })
			}
		})
		defer cancel()

		runReparent := cpStageAndApply(t, sp, st, "colA", 2, ord2, cpSetParentChange("colA", "colA-p1", "colB"))
		deliverErr := make(chan error, 1)
		go func() {
			deliverErr <- runReparent()
		}()
		select {
		case err := <-deliverErr:
			require.NoError(t, err)
		case <-time.After(10 * time.Second):
			t.Fatal("reparent delivery timed out")
		}
		select {
		case err := <-closed:
			require.NoError(t, err)
		case <-time.After(10 * time.Second):
			t.Fatal("Store.Close timed out")
		}
		assert.Equal(t, memberCount, countByCollection(t, st, "colB"))
	})
}

func TestCollectionParents_ConcurrentJoinAndPreflightAndLegacyRows(t *testing.T) {
	ctx := context.Background()
	ord1 := scriptOrderIds.Next("")
	ord2 := scriptOrderIds.Next(ord1)

	t.Run("concurrent_join_inside_parent_window", func(t *testing.T) {
		raw, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "coord.db"), nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = raw.Close() })
		cdb := &collPassCoordDB{
			DB:            raw,
			slowRow:       "colA",
			findEntered:   make(chan struct{}),
			releaseFindId: make(chan struct{}),
			txEntered:     make(chan struct{}),
		}
		sp := newScriptSpace()
		st := NewStore(StoreConfig{DB: cdb, SpaceId: "spaceA"})
		t.Cleanup(func() { _ = st.Close() })
		require.NoError(t, st.EnsureApplySeq(ctx))
		sp.serve(t, st)

		cpDeliver(t, sp, st, "colB", 1, ord1, cpCollectionCreateChange("colB", ""))
		cpDeliver(t, sp, st, "colC", 1, ord1, cpCollectionCreateChange("colC", ""))
		cpDeliver(t, sp, st, "colA", 1, ord1, cpCollectionCreateChange("colA", "colB"))
		cpDeliver(t, sp, st, "j1", 1, ord1, cpMemberCreateChange("j1"))

		a := &anyenc.Arena{}
		joinCh := crdt.Change{
			ChangeId: "j1-join", Dataset: properties.Dataset, FormatVersion: properties.FormatVersion, Timestamp: 1_700_000_020,
			Records: []crdt.RecordChange{{Id: "j1", Ops: []crdt.Op{{
				Type: crdt.OpAddToSet, Path: []string{anytype.TypeId, anytype.FieldDirectCollections}, Payload: a.NewString("colA"),
			}}}},
		}
		runReparent := cpStageAndApply(t, sp, st, "colA", 2, ord2, cpSetParentChange("colA", "colA-pC", "colC"))
		runJoin := cpStageAndApply(t, sp, st, "j1", 2, ord2, joinCh)

		cdb.armed.Store(true)
		reparentErr := make(chan error, 1)
		joinErr := make(chan error, 1)
		go func() {
			reparentErr <- runReparent()
		}()
		select {
		case <-cdb.findEntered:
		case <-time.After(10 * time.Second):
			t.Fatal("syncCollectionParentFromRow did not enter FindId")
		}
		go func() {
			joinErr <- runJoin()
		}()
		select {
		case <-cdb.txEntered:
		case <-time.After(10 * time.Second):
			t.Fatal("join did not enter WriteTx")
		}
		close(cdb.releaseFindId)

		select {
		case err := <-reparentErr:
			require.NoError(t, err)
		case <-time.After(10 * time.Second):
			t.Fatal("reparent timed out")
		}
		select {
		case err := <-joinErr:
			require.NoError(t, err)
		case <-time.After(10 * time.Second):
			t.Fatal("join timed out")
		}
		cdb.armed.Store(false)

		coll, cerr := st.SharedObjects(ctx)
		require.NoError(t, cerr)
		doc, ferr := coll.FindId(ctx, "j1")
		require.NoError(t, ferr)
		assert.Equal(t, []string{"colA", "colC"}, cpRowStrings(doc.Value(), anytype.TypeId, anytype.FieldCollections))
	})

	t.Run("preflight_expands_live_parents_and_legacy_rows_preserved", func(t *testing.T) {
		raw, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "pf.db"), nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = raw.Close() })
		sp := newScriptSpace()
		st := NewStore(StoreConfig{DB: raw, SpaceId: "spaceA"})
		t.Cleanup(func() { _ = st.Close() })
		require.NoError(t, st.EnsureApplySeq(ctx))
		sp.serve(t, st)

		cpDeliver(t, sp, st, "colB", 1, ord1, cpCollectionCreateChange("colB", ""))
		a := &anyenc.Arena{}
		propObj := a.NewObject()
		propObj.Set(typetype.FieldKey, a.NewString("status"))
		propObj.Set(typetype.FieldKind, a.NewString("string"))
		propObj.Set(typetype.FieldName, a.NewString("Status"))
		cpDeliver(t, sp, st, "colB", 2, ord2, crdt.Change{
			ChangeId: "colB-prop", Dataset: typetype.DatasetPropertyDefs, Timestamp: 1_700_000_005,
			Records: []crdt.RecordChange{{Id: "pStatus", Upsert: true, Ops: []crdt.Op{{Type: crdt.OpSet, Payload: propObj}}}},
		})
		sid, err := st.reg.LatestShortId(ctx, "colB")
		require.NoError(t, err)
		dv := types.EncodeDataVersion([]types.DataVersionPair{{TypeId: "colB", ShortId: sid}})

		cpDeliver(t, sp, st, "obj1", 1, ord1, cpMemberCreateChange("obj1", "colA"))
		coll, err := st.SharedObjects(ctx)
		require.NoError(t, err)
		legDoc := a.NewObject()
		legDoc.Set("id", a.NewString("legacy1"))
		legAny := a.NewObject()
		legAny.Set(anytype.FieldType, a.NewString("note"))
		legArr := a.NewArray()
		legArr.SetArrayItem(0, a.NewString("colA"))
		legAny.Set(anytype.FieldCollections, legArr)
		legDoc.Set(anytype.TypeId, legAny)
		require.NoError(t, coll.Insert(ctx, legDoc))

		st.collectionParentsMu.Lock()
		st.collectionParents["colA"] = "colB"
		st.collectionParentsMu.Unlock()
		cpDeliver(t, sp, st, "colA", 1, ord1, cpCollectionCreateChange("colA", "colB"))

		obj1, err := st.Get(ctx, "obj1")
		require.NoError(t, err)
		writeCh := crdt.Change{
			ObjectId: "obj1", Dataset: properties.Dataset, FormatVersion: properties.FormatVersion, DataVersion: dv,
			Records: []crdt.RecordChange{{Id: "obj1", Ops: []crdt.Op{{
				Type: crdt.OpSet, Path: []string{"colB", "pStatus"}, Payload: a.NewString("ok"),
			}}}},
		}
		require.NoError(t, obj1.Controller().PreValidateLocal(ctx, &writeCh))

		st.refinalizeCollectionMembers(ctx, "colA")
		obj1After, err := coll.FindId(ctx, "obj1")
		require.NoError(t, err)
		assert.Equal(t, []string{"colA", "colB"}, cpRowStrings(obj1After.Value(), anytype.TypeId, anytype.FieldCollections))

		legAfter, err := coll.FindId(ctx, "legacy1")
		require.NoError(t, err)
		assert.Equal(t, []string{"colA"}, cpRowStrings(legAfter.Value(), anytype.TypeId, anytype.FieldCollections))

		sp.markDeleted("colA")
		require.NoError(t, st.PurgeObjects(ctx, []string{"colA"}))
		assert.Empty(t, st.CollectionParent("colA"))
		obj1PostPurge, err := coll.FindId(ctx, "obj1")
		require.NoError(t, err)
		assert.Equal(t, []string{"colA"}, cpRowStrings(obj1PostPurge.Value(), anytype.TypeId, anytype.FieldCollections))
	})
}
