package spaceobjects

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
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

	"github.com/anyproto/any-sync-sdk/internal/anyencx"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/properties"
	"github.com/anyproto/any-sync-sdk/internal/subscribe"
	"github.com/anyproto/any-sync-sdk/internal/types"
	anytype "github.com/anyproto/any-sync-sdk/internal/types/any"
	collectiontype "github.com/anyproto/any-sync-sdk/internal/types/collection"
	typetype "github.com/anyproto/any-sync-sdk/internal/types/type"
)

type cpTestEnv struct {
	t     *testing.T
	path  string
	sp    *scriptSpace
	fdb   *collPassFailDB
	st    *Store
	ords  []string
	inner func(anystore.DB) anystore.DB
}

func newCPTestEnv(t *testing.T) *cpTestEnv {
	e := &cpTestEnv{t: t, path: filepath.Join(t.TempDir(), "cp.db"), sp: newScriptSpace()}
	prev := ""
	for range 8 {
		prev = scriptOrderIds.Next(prev)
		e.ords = append(e.ords, prev)
	}
	e.open()
	return e
}

func (e *cpTestEnv) open() {
	raw, err := anystore.Open(context.Background(), e.path, nil)
	require.NoError(e.t, err)
	var db anystore.DB = raw
	if e.inner != nil {
		db = e.inner(raw)
	}
	e.fdb = &collPassFailDB{DB: db}
	e.st = NewStore(StoreConfig{DB: e.fdb, SpaceId: "spaceA"})
	require.NoError(e.t, e.st.EnsureApplySeq(context.Background()))
	e.sp.serve(e.t, e.st)
}

func (e *cpTestEnv) restart() {
	require.NoError(e.t, e.st.Close())
	require.NoError(e.t, e.fdb.DB.Close())
	e.open()
}

func (e *cpTestEnv) close() {
	_ = e.st.Close()
	_ = e.fdb.DB.Close()
}

func (e *cpTestEnv) deliver(id string, seq int, ch crdt.Change) {
	cpDeliver(e.t, e.sp, e.st, id, uint64(seq), e.ords[seq-1], ch)
}

func (e *cpTestEnv) members(n int, direct string) {
	for i := range n {
		mid := fmt.Sprintf("m%04d", i)
		e.deliver(mid, 1, cpMemberCreateChange(mid, direct))
	}
}

func (e *cpTestEnv) byCollection(cid string) int {
	coll, err := e.st.SharedObjects(context.Background())
	require.NoError(e.t, err)
	n, err := coll.Find(query.Key{
		Path:   []string{anytype.TypeId, anytype.FieldCollections},
		Filter: query.NewComp(query.CompOpEq, cid),
	}).Count(context.Background())
	require.NoError(e.t, err)
	return n
}

func (e *cpTestEnv) rawByCollection(cid string) (int, error) {
	ctx := context.Background()
	coll, err := e.fdb.DB.OpenCollection(ctx, "spaceA_"+SpaceObjectsCollection)
	if err != nil {
		return 0, err
	}
	return coll.Find(query.Key{
		Path:   []string{anytype.TypeId, anytype.FieldCollections},
		Filter: query.NewComp(query.CompOpEq, cid),
	}).Count(ctx)
}

func (e *cpTestEnv) setParentFailingAfterFirstChunk(seq int, parent string) {
	var once sync.Once
	cancel := e.st.SubscribeChanges(func(oc ObjectChange) {
		if strings.HasPrefix(oc.ObjectId, "m") {
			once.Do(func() { e.fdb.failWriteTx.Store(true) })
		}
	})
	e.deliver("colA", seq, cpSetParentChange("colA", fmt.Sprintf("colA-p%d", seq), parent))
	e.fdb.failWriteTx.Store(false)
	cancel()
}

func (e *cpTestEnv) setParentWithoutPass(seq int, parent string) {
	e.st.collectionParentsMu.Lock()
	if parent == "" {
		delete(e.st.collectionParents, "colA")
	} else {
		e.st.collectionParents["colA"] = parent
	}
	e.st.collectionParentsMu.Unlock()
	e.deliver("colA", seq, cpSetParentChange("colA", fmt.Sprintf("colA-p%d", seq), parent))
}

func cpCalledFrom(fn string) bool {
	pcs := make([]uintptr, 64)
	frames := runtime.CallersFrames(pcs[:runtime.Callers(0, pcs)])
	for {
		f, more := frames.Next()
		if strings.HasSuffix(f.Function, "."+fn) || strings.Contains(f.Function, "."+fn+".") {
			return true
		}
		if !more {
			return false
		}
	}
}

func TestCollectionParents_GrandchildMembersFollowAncestorReparent(t *testing.T) {
	e := newCPTestEnv(t)
	defer e.close()
	e.deliver("colB", 1, cpCollectionCreateChange("colB", ""))
	e.deliver("colC", 1, cpCollectionCreateChange("colC", ""))
	e.deliver("colA", 1, cpCollectionCreateChange("colA", "colB"))
	e.deliver("colX", 1, cpCollectionCreateChange("colX", "colA"))
	e.deliver("o1", 1, cpMemberCreateChange("o1", "colX"))

	e.deliver("colA", 2, cpSetParentChange("colA", "colA-p2", "colC"))

	coll, err := e.st.SharedObjects(context.Background())
	require.NoError(t, err)
	doc, err := coll.FindId(context.Background(), "o1")
	require.NoError(t, err)
	assert.Equal(t, []string{"colX", "colA", "colC"}, cpRowStrings(doc.Value(), anytype.TypeId, anytype.FieldCollections))
}

func TestCollectionParents_DirtyPassAndParentRemovalHealAtRestart(t *testing.T) {
	t.Run("dirty_pass_reruns_when_parent_returns_to_ack", func(t *testing.T) {
		const n = 1200
		e := newCPTestEnv(t)
		defer e.close()
		e.deliver("colB", 1, cpCollectionCreateChange("colB", ""))
		e.deliver("colC", 1, cpCollectionCreateChange("colC", ""))
		e.deliver("colA", 1, cpCollectionCreateChange("colA", "colB"))
		e.members(n, "colA")
		require.Equal(t, n, e.byCollection("colB"))

		e.setParentFailingAfterFirstChunk(2, "colC")
		require.Equal(t, 500, e.byCollection("colC"))
		e.setParentWithoutPass(3, "colB")
		require.Equal(t, 500, e.byCollection("colC"))

		e.restart()
		assert.Zero(t, e.byCollection("colC"))
		assert.Equal(t, n, e.byCollection("colB"))
	})

	t.Run("dirty_flags_of_two_collections_coexist", func(t *testing.T) {
		const n = 1200
		e := newCPTestEnv(t)
		defer e.close()
		for _, id := range []string{"colB", "colC", "colY"} {
			e.deliver(id, 1, cpCollectionCreateChange(id, ""))
		}
		e.deliver("colA", 1, cpCollectionCreateChange("colA", "colB"))
		e.members(n, "colA")
		for i := range n {
			yid := fmt.Sprintf("y%04d", i)
			e.deliver(yid, 1, cpMemberCreateChange(yid, "colY"))
		}

		e.setParentFailingAfterFirstChunk(2, "colC")
		e.setParentWithoutPass(3, "colB")
		require.Equal(t, 500, e.byCollection("colC"))

		e.deliver("colY", 2, cpSetParentChange("colY", "colY-p2", "colB"))
		require.Equal(t, 2*n-500, e.byCollection("colB"))

		e.restart()
		assert.Zero(t, e.byCollection("colC"))
		assert.Equal(t, 2*n, e.byCollection("colB"))
	})

	t.Run("parent_removal_crash_before_pass_and_failed_second_chunk", func(t *testing.T) {
		const n = 1200
		e := newCPTestEnv(t)
		defer e.close()
		e.deliver("colB", 1, cpCollectionCreateChange("colB", ""))
		e.deliver("colA", 1, cpCollectionCreateChange("colA", "colB"))
		e.members(n, "colA")

		// Crash before pass runs on parent removal: restart heals.
		e.setParentWithoutPass(2, "")
		require.Equal(t, n, e.byCollection("colB"))
		e.restart()
		assert.Zero(t, e.byCollection("colB"))
		assert.Equal(t, n, e.byCollection("colA"))

		// Re-attach colB, then fail second chunk of parent removal: restart heals.
		e.deliver("colA", 3, cpSetParentChange("colA", "colA-p3", "colB"))
		require.Equal(t, n, e.byCollection("colB"))
		e.setParentFailingAfterFirstChunk(4, "")
		require.Equal(t, n-500, e.byCollection("colB"))

		e.restart()
		assert.Zero(t, e.byCollection("colB"))
		assert.Equal(t, n, e.byCollection("colA"))
	})
}

func TestCollectionParents_ChunkAtomicityAndApplySeqAndRestartFeed(t *testing.T) {
	t.Run("no_member_event_for_failed_chunk_commit", func(t *testing.T) {
		e := newCPTestEnv(t)
		defer e.close()
		e.deliver("colB", 1, cpCollectionCreateChange("colB", ""))
		e.deliver("colC", 1, cpCollectionCreateChange("colC", ""))
		e.deliver("colA", 1, cpCollectionCreateChange("colA", "colB"))
		e.members(3, "colA")

		var memberEvents []string
		var mu sync.Mutex
		cancel := e.st.SubscribeChanges(func(oc ObjectChange) {
			mu.Lock()
			defer mu.Unlock()
			if oc.ObjectId == "colA" {
				e.fdb.failCommit.Store(true)
				return
			}
			memberEvents = append(memberEvents, oc.ObjectId)
		})
		e.deliver("colA", 2, cpSetParentChange("colA", "colA-p2", "colC"))
		e.fdb.failCommit.Store(false)
		cancel()

		require.Equal(t, 3, e.byCollection("colB"))
		assert.Empty(t, memberEvents)
	})

	t.Run("row_apply_seq_matches_change_feed_and_restart_feeds_changed_objects", func(t *testing.T) {
		ctx := context.Background()
		e := newCPTestEnv(t)
		defer e.close()
		e.deliver("colB", 1, cpCollectionCreateChange("colB", ""))
		e.deliver("colC", 1, cpCollectionCreateChange("colC", ""))
		e.deliver("colA", 1, cpCollectionCreateChange("colA", "colB"))
		e.members(2, "colA")

		fed := map[string]uint64{}
		var mu sync.Mutex
		cancel := e.st.SubscribeChanges(func(oc ObjectChange) {
			mu.Lock()
			fed[oc.ObjectId] = oc.ApplySeq
			mu.Unlock()
		})
		e.deliver("colA", 2, cpSetParentChange("colA", "colA-p2", "colC"))
		cancel()

		coll, err := e.st.SharedObjects(ctx)
		require.NoError(t, err)
		for _, mid := range []string{"m0000", "m0001"} {
			doc, ferr := coll.FindId(ctx, mid)
			require.NoError(t, ferr)
			require.NotZero(t, fed[mid], mid)
			assert.Equal(t, int(fed[mid]), doc.Value().GetInt(crdt.ApplySeqField), mid)
		}

		e.setParentWithoutPass(3, "colB")
		cursor, err := e.st.MaxApplySeq(ctx)
		require.NoError(t, err)
		e.restart()
		require.Equal(t, 2, e.byCollection("colB"))
		changed, err := e.st.ChangedObjects(ctx, cursor, 100)
		require.NoError(t, err)
		var ids []string
		for _, c := range changed {
			ids = append(ids, c.ObjectId)
		}
		assert.Subset(t, ids, []string{"m0000", "m0001"})
	})
}

func TestCollectionParents_PreflightDirectFieldAndClosePurgeAndCancel(t *testing.T) {
	t.Run("preflight_reads_direct_field_then_legacy_field", func(t *testing.T) {
		ctx := context.Background()
		e := newCPTestEnv(t)
		defer e.close()
		e.deliver("colB", 1, cpCollectionCreateChange("colB", ""))
		a := &anyenc.Arena{}
		propObj := a.NewObject()
		propObj.Set(typetype.FieldKey, a.NewString("status"))
		propObj.Set(typetype.FieldKind, a.NewString("string"))
		propObj.Set(typetype.FieldName, a.NewString("Status"))
		e.deliver("colB", 2, crdt.Change{
			ChangeId: "colB-prop", Dataset: typetype.DatasetPropertyDefs, Timestamp: 1_700_000_005,
			Records: []crdt.RecordChange{{Id: "pStatus", Upsert: true, Ops: []crdt.Op{{Type: crdt.OpSet, Payload: propObj}}}},
		})
		sid, err := e.st.reg.LatestShortId(ctx, "colB")
		require.NoError(t, err)
		dv := types.EncodeDataVersion([]types.DataVersionPair{{TypeId: "colB", ShortId: sid}})
		e.deliver("colA", 1, cpCollectionCreateChange("colA", "colB"))
		e.deliver("obj1", 1, cpMemberCreateChange("obj1", "colA"))
		e.deliver("legacy1", 1, cpMemberCreateChange("legacy1", "colA"))

		coll, err := e.st.SharedObjects(ctx)
		require.NoError(t, err)
		_, err = coll.UpdateId(ctx, "legacy1", query.ModifyFunc(func(_ *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
			v.Get(anytype.TypeId).Del(anytype.FieldDirectCollections)
			return v, true, nil
		}))
		require.NoError(t, err)

		writeB := func(id string) error {
			obj, gerr := e.st.Get(ctx, id)
			require.NoError(t, gerr)
			ch := crdt.Change{
				ObjectId: id, Dataset: properties.Dataset, FormatVersion: properties.FormatVersion, DataVersion: dv,
				Records: []crdt.RecordChange{{Id: id, Ops: []crdt.Op{{
					Type: crdt.OpSet, Path: []string{"colB", "pStatus"}, Payload: a.NewString("ok"),
				}}}},
			}
			return obj.Controller().PreValidateLocal(ctx, &ch)
		}
		require.NoError(t, writeB("obj1"))
		assert.NoError(t, writeB("legacy1"))

		e.setParentWithoutPass(2, "")
		assert.Error(t, writeB("obj1"))
	})

	t.Run("close_returns_after_purge_pass", func(t *testing.T) {
		const n = 1200
		e := newCPTestEnv(t)
		defer func() { _ = e.fdb.DB.Close() }()
		e.deliver("colB", 1, cpCollectionCreateChange("colB", ""))
		e.deliver("colA", 1, cpCollectionCreateChange("colA", "colB"))
		e.members(n, "colA")

		type count struct {
			n   int
			err error
		}
		atClose := make(chan count, 1)
		var once sync.Once
		cancel := e.st.SubscribeChanges(func(oc ObjectChange) {
			if strings.HasPrefix(oc.ObjectId, "m") {
				once.Do(func() {
					go func() {
						_ = e.st.Close()
						c, err := e.rawByCollection("colB")
						atClose <- count{c, err}
					}()
				})
			}
		})
		defer cancel()
		e.sp.markDeleted("colA")
		require.NoError(t, e.st.PurgeObjects(context.Background(), []string{"colA"}))
		select {
		case got := <-atClose:
			require.NoError(t, got.err)
			assert.Zero(t, got.n)
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for Close after purge pass")
		}
	})

	t.Run("pass_ignores_caller_cancel_and_purge_cancelled_after_commit", func(t *testing.T) {
		cdb := &cpCancelOnCommitDB{}
		e := &cpTestEnv{t: t, path: filepath.Join(t.TempDir(), "cp-cancel.db"), sp: newScriptSpace()}
		prev := ""
		for range 4 {
			prev = scriptOrderIds.Next(prev)
			e.ords = append(e.ords, prev)
		}
		e.inner = func(raw anystore.DB) anystore.DB { cdb.DB = raw; return cdb }
		e.open()
		defer e.close()
		e.deliver("colB", 1, cpCollectionCreateChange("colB", ""))
		e.deliver("colC", 1, cpCollectionCreateChange("colC", ""))
		e.deliver("colA", 1, cpCollectionCreateChange("colA", "colB"))
		e.members(5, "colA")
		e.setParentWithoutPass(2, "colC")

		cctx, ccancel := context.WithCancel(context.Background())
		ccancel()
		e.st.refinalizeCollectionMembers(cctx, "colA")
		assert.Equal(t, 5, e.byCollection("colC"))

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		cdb.cancel.Store(&cancel)
		e.sp.markDeleted("colA")
		require.NoError(t, e.st.MarkTreeDeleted(ctx, "colA"))
		require.Error(t, ctx.Err())
		assert.Empty(t, e.st.CollectionParent("colA"))
		assert.Zero(t, e.byCollection("colC"))
	})
}

type cpCancelOnCommitDB struct {
	anystore.DB
	cancel atomic.Pointer[context.CancelFunc]
}

func (d *cpCancelOnCommitDB) WriteTx(ctx context.Context) (anystore.WriteTx, error) {
	tx, err := d.DB.WriteTx(ctx)
	if err != nil {
		return nil, err
	}
	return &cpCancelOnCommitTx{WriteTx: tx, d: d}, nil
}

type cpCancelOnCommitTx struct {
	anystore.WriteTx
	d *cpCancelOnCommitDB
}

func (t *cpCancelOnCommitTx) Commit() error {
	err := t.WriteTx.Commit()
	if c := t.d.cancel.Swap(nil); c != nil {
		(*c)()
	}
	return err
}

type cpInitReadFailDB struct {
	anystore.DB
	mode  string
	fired atomic.Bool
}

func (d *cpInitReadFailDB) fire(mode string) bool {
	return d.mode == mode && cpCalledFrom("initCollectionParents") && d.fired.CompareAndSwap(false, true)
}

func (d *cpInitReadFailDB) OpenCollection(ctx context.Context, name string) (anystore.Collection, error) {
	if !strings.HasSuffix(name, "_"+SpaceObjectsCollection) {
		return d.DB.OpenCollection(ctx, name)
	}
	if d.fire("open") {
		return nil, errors.New("injected open failure")
	}
	c, err := d.DB.OpenCollection(ctx, name)
	if err != nil {
		return nil, err
	}
	return &cpInitReadFailColl{Collection: c, d: d}, nil
}

type cpInitReadFailColl struct {
	anystore.Collection
	d *cpInitReadFailDB
}

func (c *cpInitReadFailColl) Find(filter any) anystore.Query {
	return &cpInitReadFailQuery{Query: c.Collection.Find(filter), d: c.d}
}

type cpInitReadFailQuery struct {
	anystore.Query
	d *cpInitReadFailDB
}

func (q *cpInitReadFailQuery) Iter(ctx context.Context) (anystore.Iterator, error) {
	if q.d.fire("iter") {
		return nil, errors.New("injected iter failure")
	}
	it, err := q.Query.Iter(ctx)
	if err != nil {
		return nil, err
	}
	if q.d.fire("doc") {
		return &cpFailIter{Iterator: it, docErr: true}, nil
	}
	if q.d.fire("itererr") {
		return &cpFailIter{Iterator: it, endErr: true}, nil
	}
	if q.d.fire("lateerr") {
		return &cpFailIter{Iterator: it, lateErr: true}, nil
	}
	return it, nil
}

// cpFailIter fails at the first document (docErr), before it (endErr),
// or after the last one (lateErr).
type cpFailIter struct {
	anystore.Iterator
	docErr, endErr, lateErr bool
}

func (i *cpFailIter) Next() bool {
	if i.endErr {
		return false
	}
	return i.Iterator.Next()
}

func (i *cpFailIter) Doc() (anystore.Doc, error) {
	if i.docErr {
		return nil, errors.New("injected doc failure")
	}
	return i.Iterator.Doc()
}

func (i *cpFailIter) Err() error {
	if i.endErr || i.lateErr {
		return errors.New("injected iterator error")
	}
	return i.Iterator.Err()
}

func TestCollectionParents_InitReadErrorAndRetypeAndMetaAcks(t *testing.T) {
	for _, mode := range []string{"open", "iter", "doc", "itererr"} {
		t.Run("init_read_error_"+mode, func(t *testing.T) {
			e := newCPTestEnv(t)
			defer e.close()
			e.deliver("colB", 1, cpCollectionCreateChange("colB", ""))
			e.deliver("colA", 1, cpCollectionCreateChange("colA", ""))
			e.members(3, "colA")
			e.deliver("colA", 2, cpSetParentChange("colA", "colA-p2", "colB"))
			require.Equal(t, 3, e.byCollection("colB"))

			fdb := &cpInitReadFailDB{mode: mode}
			e.inner = func(raw anystore.DB) anystore.DB { fdb.DB = raw; return fdb }
			e.restart()
			require.True(t, fdb.fired.Load())
			assert.Equal(t, "colB", e.st.CollectionParent("colA"))
			assert.Equal(t, 3, e.byCollection("colB"))

			// Subsequent member write in the same run keeps the acked ancestor.
			a := &anyenc.Arena{}
			e.deliver("m0000", 2, crdt.Change{
				ChangeId: "m0-ren", Dataset: properties.Dataset, FormatVersion: properties.FormatVersion, Timestamp: 1_700_000_050,
				Records: []crdt.RecordChange{{Id: "m0000", Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{anytype.TypeId, "name"}, Payload: a.NewString("after")}}}},
			})
			assert.Equal(t, 3, e.byCollection("colB"))
		})
	}

	for _, form := range []string{"path", "root"} {
		t.Run("retype_"+form, func(t *testing.T) {
			e := newCPTestEnv(t)
			defer e.close()
			e.deliver("colB", 1, cpCollectionCreateChange("colB", ""))
			e.deliver("colA", 1, cpCollectionCreateChange("colA", "colB"))
			e.members(3, "colA")

			mkTypeCh := func(cid, typ string) crdt.Change {
				a := &anyenc.Arena{}
				op := crdt.Op{Type: crdt.OpSet, Path: []string{anytype.TypeId, anytype.FieldType}, Payload: a.NewString(typ)}
				if form == "root" {
					obj := a.NewObject()
					obj.Set(anytype.TypeId+"."+anytype.FieldType, a.NewString(typ))
					op = crdt.Op{Type: crdt.OpSet, Payload: obj}
				}
				return crdt.Change{
					ChangeId: cid, Dataset: properties.Dataset, FormatVersion: properties.FormatVersion, Timestamp: 1_700_000_020,
					Records: []crdt.RecordChange{{Id: "colA", Ops: []crdt.Op{op}}},
				}
			}

			e.deliver("colA", 2, mkTypeCh("colA-t2", "noteType"))
			assert.Empty(t, e.st.CollectionParent("colA"))
			assert.Zero(t, e.byCollection("colB"))

			e.deliver("colA", 3, mkTypeCh("colA-t3", collectiontype.MetaMarker))
			assert.Equal(t, "colB", e.st.CollectionParent("colA"))
			assert.Equal(t, 3, e.byCollection("colB"))
		})
	}

	t.Run("per_collection_meta_acks_keep_space_row_compact_and_purge", func(t *testing.T) {
		ctx := context.Background()
		e := newCPTestEnv(t)
		defer e.close()
		e.deliver("colP", 1, cpCollectionCreateChange("colP", ""))
		for i := range 20 {
			id := fmt.Sprintf("colChild%02d", i)
			e.deliver(id, 1, cpCollectionCreateChange(id, "colP"))
		}
		metaColl, err := e.fdb.DB.OpenCollection(ctx, crdt.MetaCollectionName)
		require.NoError(t, err)
		_, err = crdt.LoadOrInitGeneration(ctx, metaColl, "spaceA")
		require.NoError(t, err)
		spDoc, err := metaColl.FindId(ctx, crdt.SpaceMetaKey("spaceA"))
		require.NoError(t, err)
		assert.Less(t, len(spDoc.Value().MarshalTo(nil)), 200)

		acked, _, err := crdt.ReadAckedCollectionParents(ctx, metaColl, "spaceA")
		require.NoError(t, err)
		assert.Len(t, acked, 20)

		require.NoError(t, crdt.PurgeSpaceMeta(ctx, metaColl, "spaceA", nil))
		ackedAfter, dirtyAfter, err := crdt.ReadAckedCollectionParents(ctx, metaColl, "spaceA")
		require.NoError(t, err)
		assert.Empty(t, ackedAfter)
		assert.Empty(t, dirtyAfter)
	})
}

type cpHookDB struct {
	anystore.DB
	commitHook atomic.Pointer[func(stack string)]
	findHook   atomic.Pointer[func(id any)]
}

func (d *cpHookDB) OpenCollection(ctx context.Context, name string) (anystore.Collection, error) {
	c, err := d.DB.OpenCollection(ctx, name)
	if err != nil {
		return nil, err
	}
	return &cpHookColl{Collection: c, d: d}, nil
}

type cpHookColl struct {
	anystore.Collection
	d *cpHookDB
}

func (c *cpHookColl) FindId(ctx context.Context, id any) (anystore.Doc, error) {
	if h := c.d.findHook.Load(); h != nil {
		(*h)(id)
	}
	return c.Collection.FindId(ctx, id)
}

func (d *cpHookDB) WriteTx(ctx context.Context) (anystore.WriteTx, error) {
	tx, err := d.DB.WriteTx(ctx)
	if err != nil {
		return nil, err
	}
	return &cpHookTx{WriteTx: tx, d: d}, nil
}

type cpHookTx struct {
	anystore.WriteTx
	d *cpHookDB
}

func (t *cpHookTx) Commit() error {
	err := t.WriteTx.Commit()
	if err == nil {
		if h := t.d.commitHook.Load(); h != nil {
			buf := make([]byte, 32<<10)
			(*h)(string(buf[:runtime.Stack(buf, false)]))
		}
	}
	return err
}

func TestCollectionParents_OpsMirrorBatchEventsAndFeedCallback(t *testing.T) {
	ctx := context.Background()

	t.Run("ops_mirror_receives_pass_event_after_member_write", func(t *testing.T) {
		hdb := &cpHookDB{}
		e := &cpTestEnv{t: t, path: filepath.Join(t.TempDir(), "ops.db"), sp: newScriptSpace()}
		prev := ""
		for range 4 {
			prev = scriptOrderIds.Next(prev)
			e.ords = append(e.ords, prev)
		}
		e.inner = func(raw anystore.DB) anystore.DB { hdb.DB = raw; return hdb }
		e.open()
		defer e.close()

		e.deliver("P1", 1, cpCollectionCreateChange("P1", ""))
		e.deliver("P2", 1, cpCollectionCreateChange("P2", ""))
		e.deliver("C", 1, cpCollectionCreateChange("C", "P1"))
		e.deliver("M", 1, cpMemberCreateChange("M", "C"))

		coll, err := e.st.SharedObjects(ctx)
		require.NoError(t, err)
		sub, err := e.st.engine.Subscribe(subscribe.SubConfig{Scope: subscribe.Scope{Shared: true}, MailboxCap: 1024}, func(yield func(string, *anyenc.Value)) error {
			doc, ferr := coll.FindId(ctx, "M")
			if ferr == nil {
				yield("M", anyencx.Clone(doc.Value()))
			}
			return nil
		})
		require.NoError(t, err)
		defer sub.Close()

		committed, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
		var timedOut atomic.Bool
		var once, releaseOnce sync.Once
		closeRelease := func() { releaseOnce.Do(func() { close(release) }) }
		defer closeRelease()
		fn := func(stack string) {
			if strings.Contains(stack, "refinalizeCollectionMembers") {
				once.Do(func() {
					close(committed)
					select {
					case <-release:
					case <-time.After(10 * time.Second):
						timedOut.Store(true)
					}
				})
			}
		}
		hdb.commitHook.Store(&fn)
		runReparent := cpStageAndApply(t, e.sp, e.st, "C", 2, e.ords[1], cpSetParentChange("C", "C-p2", "P2"))
		go func() {
			defer close(done)
			_ = runReparent()
		}()
		select {
		case <-committed:
		case <-time.After(10 * time.Second):
			t.Fatal("pass commit hook timed out")
		}
		hdb.commitHook.Store(nil)

		a := &anyenc.Arena{}
		e.deliver("M", 2, crdt.Change{
			ChangeId: "M-ren", Dataset: properties.Dataset, FormatVersion: properties.FormatVersion, Timestamp: 1_700_000_050,
			Records: []crdt.RecordChange{{Id: "M", Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{anytype.TypeId, "name"}, Payload: a.NewString("after")}}}},
		})
		closeRelease()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("reparent goroutine timed out")
		}
		require.False(t, timedOut.Load(), "commit hook timed out waiting for release")

		var opsColls []string
		for range 3 {
			wctx, wcancel := context.WithTimeout(ctx, 2*time.Second)
			ev, werr := sub.Events().WaitOne(wctx)
			wcancel()
			require.NoError(t, werr)
			for _, u := range ev.Updated {
				if u.Id != "M" {
					continue
				}
				for _, op := range u.Ops {
					if len(op.Path) == 2 && op.Path[0] == anytype.TypeId && op.Path[1] == anytype.FieldCollections && op.Payload != nil {
						opsColls = nil
						for _, elem := range op.Payload.GetArray() {
							opsColls = append(opsColls, string(elem.GetStringBytes()))
						}
						slices.Sort(opsColls)
					}
				}
			}
		}
		assert.Equal(t, []string{"C", "P2"}, opsColls)
	})

	t.Run("batch_events_on_collection_member_stay_before_pass_event", func(t *testing.T) {
		hdb := &cpHookDB{}
		e := &cpTestEnv{t: t, path: filepath.Join(t.TempDir(), "batch.db"), sp: newScriptSpace()}
		prev := ""
		for range 6 {
			prev = scriptOrderIds.Next(prev)
			e.ords = append(e.ords, prev)
		}
		e.inner = func(raw anystore.DB) anystore.DB { hdb.DB = raw; return hdb }
		e.open()
		defer e.close()

		for _, id := range []string{"P1", "P2", "Q"} {
			e.deliver(id, 1, cpCollectionCreateChange(id, ""))
		}
		e.deliver("C", 1, cpCollectionCreateChange("C", "P1"))
		a := &anyenc.Arena{}
		cmDoc := a.NewObject()
		cmDoc.Set(anytype.TypeId+"."+anytype.FieldType, a.NewString(collectiontype.MetaMarker))
		cmDoc.Set(anytype.TypeId+".name", a.NewString("CM"))
		cmDoc.Set(collectiontype.TypeId+"."+collectiontype.FieldParentIdProp, a.NewString("Q"))
		cmArr := a.NewArray()
		cmArr.SetArrayItem(0, a.NewString("C"))
		cmDoc.Set(anytype.TypeId+"."+anytype.FieldDirectCollections, cmArr)
		e.deliver("CM", 1, crdt.Change{
			ChangeId: "CM-create", Dataset: properties.Dataset, FormatVersion: properties.FormatVersion, Timestamp: 1_700_000_010,
			Records: []crdt.RecordChange{{Id: "CM", Upsert: true, Ops: []crdt.Op{{Type: crdt.OpSet, Payload: cmDoc}}}},
		})

		coll, err := e.st.SharedObjects(ctx)
		require.NoError(t, err)
		sub, err := e.st.engine.Subscribe(subscribe.SubConfig{Scope: subscribe.Scope{ObjectId: "CM", Dataset: properties.Dataset}, MailboxCap: 1024}, func(yield func(string, *anyenc.Value)) error {
			doc, ferr := coll.FindId(ctx, "CM")
			if ferr == nil {
				yield("CM", anyencx.Clone(doc.Value()))
			}
			return nil
		})
		require.NoError(t, err)
		defer sub.Close()

		reading, release, passDone, batchDone := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
		var timedOut atomic.Bool
		var once, releaseOnce sync.Once
		closeRelease := func() { releaseOnce.Do(func() { close(release) }) }
		defer closeRelease()
		fhook := func(id any) {
			if id == "C" && cpCalledFrom("syncCollectionParentFromRow") {
				once.Do(func() {
					close(reading)
					select {
					case <-release:
					case <-time.After(10 * time.Second):
						timedOut.Store(true)
					}
				})
			}
		}
		hdb.findHook.Store(&fhook)
		runReparent := cpStageAndApply(t, e.sp, e.st, "C", 2, e.ords[1], cpSetParentChange("C", "C-p2", "P2"))
		go func() {
			defer close(passDone)
			_ = runReparent()
		}()
		select {
		case <-reading:
		case <-time.After(10 * time.Second):
			t.Fatal("FindId hook timed out")
		}
		hdb.findHook.Store(nil)

		tr := e.sp.tree("CM")
		for i, nm := range []string{"one", "two"} {
			ch := crdt.Change{
				ChangeId: "CM-" + nm, Dataset: properties.Dataset, FormatVersion: properties.FormatVersion, Timestamp: int64(1_700_000_020 + i),
				Records: []crdt.RecordChange{{Id: "CM", Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{anytype.TypeId, "name"}, Payload: a.NewString(nm)}}}},
			}
			putOrderedChange(t, tr, orderedChange{ch: ch, addSeq: uint64(2 + i), orderId: e.ords[1+i]})
		}
		cmObj := e.st.PeekLoaded("CM")
		require.NotNil(t, cmObj)
		batchErrCh := make(chan error, 1)
		go func() {
			defer close(batchDone)
			tr.Lock()
			uerr := cmObj.Update(tr)
			tr.Unlock()
			batchErrCh <- uerr
		}()

		// Both batch events arrive before release even while CM's parent sync waits on collectionPassMu.
		for _, wantName := range []string{"one", "two"} {
			wctx, wcancel := context.WithTimeout(ctx, 5*time.Second)
			ev, werr := sub.Events().WaitOne(wctx)
			wcancel()
			require.NoError(t, werr)
			require.Len(t, ev.Updated, 1)
			assert.Equal(t, wantName, ev.Updated[0].Doc.GetString(anytype.TypeId, "name"))
		}
		closeRelease()
		select {
		case <-passDone:
		case <-time.After(10 * time.Second):
			t.Fatal("pass timed out")
		}
		select {
		case <-batchDone:
		case <-time.After(10 * time.Second):
			t.Fatal("batch update timed out")
		}
		require.False(t, timedOut.Load(), "FindId hook timed out waiting for release")
		require.NoError(t, <-batchErrCh)

		wctx, wcancel := context.WithTimeout(ctx, 5*time.Second)
		passEv, werr := sub.Events().WaitOne(wctx)
		wcancel()
		require.NoError(t, werr)
		require.Len(t, passEv.Updated, 1)
		assert.Equal(t, []string{"C", "P2"}, cpRowStrings(passEv.Updated[0].Doc, anytype.TypeId, anytype.FieldCollections))
	})

	t.Run("feed_callback_writing_collection_with_parent_does_not_deadlock", func(t *testing.T) {
		dir, err := os.MkdirTemp("", "cp-deadlock-*")
		require.NoError(t, err)
		e := &cpTestEnv{t: t, path: filepath.Join(dir, "cp.db"), sp: newScriptSpace()}
		prev := ""
		for range 8 {
			prev = scriptOrderIds.Next(prev)
			e.ords = append(e.ords, prev)
		}
		raw, err := anystore.Open(ctx, e.path, nil)
		require.NoError(t, err)
		e.fdb = &collPassFailDB{DB: raw}
		e.st = NewStore(StoreConfig{DB: e.fdb, SpaceId: "spaceA"})
		require.NoError(t, e.st.EnsureApplySeq(ctx))
		e.sp.attach(e.st)
		timedOut := false
		defer func() {
			if !timedOut {
				e.close()
				_ = os.RemoveAll(dir)
			}
		}()
		e.deliver("P1", 1, cpCollectionCreateChange("P1", ""))
		e.deliver("P2", 1, cpCollectionCreateChange("P2", ""))
		e.deliver("C", 1, cpCollectionCreateChange("C", "P1"))
		e.deliver("Other", 1, cpCollectionCreateChange("Other", "P1"))
		e.deliver("M", 1, cpMemberCreateChange("M", "C"))

		var once sync.Once
		var cbErr error
		a := &anyenc.Arena{}
		runOther := cpStageAndApply(t, e.sp, e.st, "Other", 2, e.ords[1], crdt.Change{
			ChangeId: "Other-ren", Dataset: properties.Dataset, FormatVersion: properties.FormatVersion, Timestamp: 1_700_000_040,
			Records: []crdt.RecordChange{{Id: "Other", Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{anytype.TypeId, "name"}, Payload: a.NewString("from-callback")}}}},
		})
		cancel := e.st.SubscribeChanges(func(oc ObjectChange) {
			if oc.ObjectId == "M" && cpCalledFrom("dispatchRefinalizedMembersLocked") {
				once.Do(func() {
					cbErr = runOther()
				})
			}
		})
		defer cancel()

		done := make(chan error, 1)
		runReparent := cpStageAndApply(t, e.sp, e.st, "C", 2, e.ords[1], cpSetParentChange("C", "C-p2", "P2"))
		go func() { done <- runReparent() }()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(10 * time.Second):
			timedOut = true
			t.Fatal("SubscribeChanges callback write deadlocked")
		}
		require.NoError(t, cbErr)
		coll, err := e.st.SharedObjects(ctx)
		require.NoError(t, err)
		otherDoc, err := coll.FindId(ctx, "Other")
		require.NoError(t, err)
		assert.Equal(t, "from-callback", otherDoc.Value().GetString(anytype.TypeId, "name"))
	})

	t.Run("purged_member_after_pass_commit_is_not_resurrected", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			sharedScope bool
		}{{"object_scope", false}, {"shared_scope", true}} {
			t.Run(tc.name, func(t *testing.T) {
				hdb := &cpHookDB{}
				e := &cpTestEnv{t: t, path: filepath.Join(t.TempDir(), "purge.db"), sp: newScriptSpace()}
				prev := ""
				for range 4 {
					prev = scriptOrderIds.Next(prev)
					e.ords = append(e.ords, prev)
				}
				e.inner = func(raw anystore.DB) anystore.DB { hdb.DB = raw; return hdb }
				e.open()
				defer e.close()

				e.deliver("P1", 1, cpCollectionCreateChange("P1", ""))
				e.deliver("P2", 1, cpCollectionCreateChange("P2", ""))
				e.deliver("C", 1, cpCollectionCreateChange("C", "P1"))
				e.deliver("M", 1, cpMemberCreateChange("M", "C"))

				coll, err := e.st.SharedObjects(ctx)
				require.NoError(t, err)
				subCfg := subscribe.SubConfig{Scope: subscribe.Scope{ObjectId: "M", Dataset: properties.Dataset}, MailboxCap: 1024}
				if tc.sharedScope {
					subCfg = subscribe.SubConfig{
						Scope:      subscribe.Scope{Shared: true},
						Filter:     query.Key{Path: []string{anytype.TypeId, anytype.FieldCollections}, Filter: query.NewComp(query.CompOpEq, "C")},
						MailboxCap: 1024,
					}
				}
				sub, err := e.st.engine.Subscribe(subCfg, func(yield func(string, *anyenc.Value)) error {
					doc, ferr := coll.FindId(ctx, "M")
					if ferr == nil {
						yield("M", anyencx.Clone(doc.Value()))
					}
					return nil
				})
				require.NoError(t, err)
				defer sub.Close()

				committed, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
				var timedOut atomic.Bool
				var once, releaseOnce sync.Once
				closeRelease := func() { releaseOnce.Do(func() { close(release) }) }
				defer closeRelease()
				fn := func(stack string) {
					if strings.Contains(stack, "refinalizeCollectionMembers") {
						once.Do(func() {
							close(committed)
							select {
							case <-release:
							case <-time.After(10 * time.Second):
								timedOut.Store(true)
							}
						})
					}
				}
				hdb.commitHook.Store(&fn)
				runReparent := cpStageAndApply(t, e.sp, e.st, "C", 2, e.ords[1], cpSetParentChange("C", "C-p2", "P2"))
				go func() {
					defer close(done)
					_ = runReparent()
				}()
				select {
				case <-committed:
				case <-time.After(10 * time.Second):
					t.Fatal("pass commit hook timed out")
				}
				hdb.commitHook.Store(nil)

				var feedEvents []ObjectChange
				var feedMu sync.Mutex
				cancelFeed := e.st.SubscribeChanges(func(oc ObjectChange) {
					if oc.ObjectId == "M" {
						feedMu.Lock()
						feedEvents = append(feedEvents, oc)
						feedMu.Unlock()
					}
				})
				defer cancelFeed()

				require.NoError(t, coll.DeleteId(ctx, "M"))
				e.st.fireDeletionEvents(ctx, "M", purgeResult{removed: true, stamped: true, seq: 100})

				wctx, wcancel := context.WithTimeout(ctx, 5*time.Second)
				delEv, werr := sub.Events().WaitOne(wctx)
				wcancel()
				require.NoError(t, werr)
				require.Len(t, delEv.Removed, 1)
				assert.Equal(t, "M", delEv.Removed[0].Id)

				closeRelease()
				select {
				case <-done:
				case <-time.After(10 * time.Second):
					t.Fatal("reparent goroutine timed out")
				}
				require.False(t, timedOut.Load(), "commit hook timed out waiting for release")
				assert.Zero(t, sub.Events().Len(), "purged row must not be resurrected by stale pass postDoc")
				feedMu.Lock()
				require.Len(t, feedEvents, 1, "no pass content entry may follow Deleted in changeSubs")
				assert.True(t, feedEvents[0].Deleted)
				feedMu.Unlock()
			})
		}
	})

	t.Run("multi_subscriber_feed_drops_pass_entry_after_purge_or_tombstone", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			tombstone bool
		}{{"purge", false}, {"tombstone", true}} {
			t.Run(tc.name, func(t *testing.T) {
				e := newCPTestEnv(t)
				defer e.close()
				e.deliver("P1", 1, cpCollectionCreateChange("P1", ""))
				e.deliver("P2", 1, cpCollectionCreateChange("P2", ""))
				e.deliver("C", 1, cpCollectionCreateChange("C", "P1"))
				e.deliver("M", 1, cpMemberCreateChange("M", "C"))

				var blockedFirst, timedOut atomic.Bool
				var releaseOnce sync.Once
				entered, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
				closeRelease := func() { releaseOnce.Do(func() { close(release) }) }
				defer closeRelease()

				type tag struct {
					deleted bool
					pass    bool
				}
				var mu sync.Mutex
				seen := [2][]tag{}
				mkSub := func(idx int) func(ObjectChange) {
					return func(oc ObjectChange) {
						if oc.ObjectId != "M" {
							return
						}
						isPass := cpCalledFrom("dispatchPassChangesUnlocked")
						mu.Lock()
						seen[idx] = append(seen[idx], tag{deleted: oc.Deleted, pass: isPass})
						mu.Unlock()
						if isPass && blockedFirst.CompareAndSwap(false, true) {
							close(entered)
							select {
							case <-release:
							case <-time.After(10 * time.Second):
								timedOut.Store(true)
							}
						}
					}
				}
				c1 := e.st.SubscribeChanges(mkSub(0))
				c2 := e.st.SubscribeChanges(mkSub(1))
				defer c1()
				defer c2()

				runReparent := cpStageAndApply(t, e.sp, e.st, "C", 2, e.ords[1], cpSetParentChange("C", "C-p2", "P2"))
				go func() {
					defer close(done)
					_ = runReparent()
				}()
				select {
				case <-entered:
				case <-time.After(10 * time.Second):
					t.Fatal("first subscriber did not enter pass callback")
				}

				if tc.tombstone {
					e.deliver("M", 2, crdt.Change{
						ChangeId: "M-del", Dataset: properties.Dataset, FormatVersion: properties.FormatVersion, Timestamp: 1_700_000_090,
						Records: []crdt.RecordChange{{Id: "M", Ops: []crdt.Op{{Type: crdt.OpDelete}}}},
					})
				} else {
					e.sp.markDeleted("M")
					require.NoError(t, e.st.PurgeObjects(ctx, []string{"M"}))
				}

				closeRelease()
				select {
				case <-done:
				case <-time.After(10 * time.Second):
					t.Fatal("reparent pass did not finish")
				}
				require.False(t, timedOut.Load(), "pass callback timed out waiting for release")

				mu.Lock()
				snapshot := seen
				mu.Unlock()
				for idx, evs := range snapshot {
					ended := false
					for _, ev := range evs {
						if ev.deleted || (tc.tombstone && !ev.pass) {
							ended = true
							continue
						}
						assert.False(t, ended, "subscriber %d saw pass entry after end: %+v", idx, evs)
					}
					assert.True(t, ended, "subscriber %d must observe end event: %+v", idx, evs)
				}
			})
		}
	})

	t.Run("panic_in_pass_feed_and_batch_notify_leave_locks_and_flags_clean", func(t *testing.T) {
		e := newCPTestEnv(t)
		defer e.close()
		e.deliver("P1", 1, cpCollectionCreateChange("P1", ""))
		e.deliver("P2", 1, cpCollectionCreateChange("P2", ""))
		e.deliver("C", 1, cpCollectionCreateChange("C", "P1"))
		e.deliver("Other", 1, cpCollectionCreateChange("Other", ""))
		e.deliver("M", 1, cpMemberCreateChange("M", "C"))
		e.deliver("MO", 1, cpMemberCreateChange("MO", "Other"))

		var armedPass atomic.Bool
		armedPass.Store(true)
		cancel1 := e.st.SubscribeChanges(func(oc ObjectChange) {
			if oc.ObjectId == "M" && cpCalledFrom("refinalizeCollectionMembersLocked") && armedPass.CompareAndSwap(true, false) {
				panic("injected pass feed panic")
			}
		})
		var recovered any
		func() {
			defer func() { recovered = recover() }()
			e.deliver("C", 2, cpSetParentChange("C", "C-p2", "P2"))
		}()
		cancel1()
		assert.Equal(t, "injected pass feed panic", recovered)

		// Subsequent pass on Other completes cleanly (collectionPassMu was relocked on unwind).
		e.deliver("Other", 2, cpSetParentChange("Other", "O-p2", "P2"))
		assert.Equal(t, "P2", e.st.CollectionParent("Other"))
		assert.Equal(t, 2, e.byCollection("P2"))

		// Panic during first notification of a multi-change batch resets batchNotifyMore so next single parent change syncs.
		var armedBatch atomic.Bool
		armedBatch.Store(true)
		cancel2 := e.st.SubscribeChanges(func(oc ObjectChange) {
			if oc.ObjectId == "Other" && armedBatch.CompareAndSwap(true, false) {
				panic("injected batch notify panic")
			}
		})
		a := &anyenc.Arena{}
		tr := e.sp.tree("Other")
		putOrderedChange(t, tr, orderedChange{ch: cpSetParentChange("Other", "O-p1", "P1"), addSeq: 3, orderId: e.ords[2]})
		putOrderedChange(t, tr, orderedChange{ch: crdt.Change{
			ChangeId: "O-ren", Dataset: properties.Dataset, FormatVersion: properties.FormatVersion, Timestamp: 1_700_000_060,
			Records: []crdt.RecordChange{{Id: "Other", Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{anytype.TypeId, "name"}, Payload: a.NewString("x")}}}},
		}, addSeq: 4, orderId: e.ords[3]})
		otherObj := e.st.PeekLoaded("Other")
		require.NotNil(t, otherObj)
		var recoveredBatch any
		func() {
			defer func() { recoveredBatch = recover() }()
			tr.Lock()
			defer tr.Unlock()
			_ = otherObj.Update(tr)
		}()
		cancel2()
		assert.Equal(t, "injected batch notify panic", recoveredBatch)

		e.deliver("Other", 5, cpSetParentChange("Other", "O-clear", ""))
		assert.Empty(t, e.st.CollectionParent("Other"))
		assert.Equal(t, 1, e.byCollection("P2"))
	})

	t.Run("join_committed_while_pass_waits_for_tx", func(t *testing.T) {
		jdb := &cpJoinWindowDB{
			findEntered: make(chan struct{}), releaseFindId: make(chan struct{}),
			joinCommit: make(chan struct{}), passTx: make(chan struct{}),
		}
		e := &cpTestEnv{t: t, path: filepath.Join(t.TempDir(), "jwin.db"), sp: newScriptSpace()}
		prev := ""
		for range 4 {
			prev = scriptOrderIds.Next(prev)
			e.ords = append(e.ords, prev)
		}
		e.inner = func(raw anystore.DB) anystore.DB { jdb.DB = raw; return jdb }
		e.open()
		defer e.close()

		e.deliver("colB", 1, cpCollectionCreateChange("colB", ""))
		e.deliver("colC", 1, cpCollectionCreateChange("colC", ""))
		e.deliver("colA", 1, cpCollectionCreateChange("colA", "colB"))
		e.deliver("j1", 1, cpMemberCreateChange("j1"))

		a := &anyenc.Arena{}
		join := crdt.Change{
			ChangeId: "j1-join", Dataset: properties.Dataset, FormatVersion: properties.FormatVersion, Timestamp: 1_700_000_020,
			Records: []crdt.RecordChange{{Id: "j1", Ops: []crdt.Op{{
				Type: crdt.OpAddToSet, Path: []string{anytype.TypeId, anytype.FieldDirectCollections}, Payload: a.NewString("colA"),
			}}}},
		}
		runReparent := cpStageAndApply(t, e.sp, e.st, "colA", 2, e.ords[1], cpSetParentChange("colA", "colA-pC", "colC"))
		runJoin := cpStageAndApply(t, e.sp, e.st, "j1", 2, e.ords[1], join)

		jdb.armed.Store(true)
		reparentErr := make(chan error, 1)
		joinErr := make(chan error, 1)
		go func() { reparentErr <- runReparent() }()
		select {
		case <-jdb.findEntered:
		case <-time.After(10 * time.Second):
			t.Fatal("parent sync never read colA")
		}
		go func() { joinErr <- runJoin() }()
		select {
		case <-jdb.joinCommit:
		case <-time.After(10 * time.Second):
			t.Fatal("join never reached commit")
		}
		close(jdb.releaseFindId)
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
		jdb.armed.Store(false)

		coll, err := e.st.SharedObjects(ctx)
		require.NoError(t, err)
		doc, err := coll.FindId(ctx, "j1")
		require.NoError(t, err)
		assert.Equal(t, []string{"colA", "colC"}, cpRowStrings(doc.Value(), anytype.TypeId, anytype.FieldCollections))
	})
}

type cpJoinWindowDB struct {
	anystore.DB
	armed         atomic.Bool
	findEntered   chan struct{}
	releaseFindId chan struct{}
	joinCommit    chan struct{}
	passTx        chan struct{}
	findOnce      sync.Once
	joinOnce      sync.Once
	passOnce      sync.Once
}

func (d *cpJoinWindowDB) OpenCollection(ctx context.Context, name string) (anystore.Collection, error) {
	c, err := d.DB.OpenCollection(ctx, name)
	if err != nil {
		return nil, err
	}
	return &cpJoinWindowColl{Collection: c, d: d}, nil
}

type cpJoinWindowColl struct {
	anystore.Collection
	d *cpJoinWindowDB
}

func (c *cpJoinWindowColl) FindId(ctx context.Context, id any) (anystore.Doc, error) {
	if c.d.armed.Load() && id == "colA" && cpCalledFrom("syncCollectionParentFromRow") {
		c.d.findOnce.Do(func() {
			close(c.d.findEntered)
			select {
			case <-c.d.releaseFindId:
			case <-time.After(10 * time.Second):
			}
		})
	}
	return c.Collection.FindId(ctx, id)
}

func (d *cpJoinWindowDB) WriteTx(ctx context.Context) (anystore.WriteTx, error) {
	if d.armed.Load() && cpCalledFrom("refinalizeCollectionMembersLocked") {
		d.passOnce.Do(func() { close(d.passTx) })
	}
	tx, err := d.DB.WriteTx(ctx)
	if err != nil || !d.armed.Load() || cpCalledFrom("refinalizeCollectionMembersLocked") {
		return tx, err
	}
	select {
	case <-d.findEntered:
		return &cpJoinWindowTx{WriteTx: tx, d: d}, nil
	default:
		return tx, nil
	}
}

type cpJoinWindowTx struct {
	anystore.WriteTx
	d *cpJoinWindowDB
}

func (t *cpJoinWindowTx) Commit() error {
	t.d.joinOnce.Do(func() { close(t.d.joinCommit) })
	select {
	case <-t.d.passTx:
	case <-time.After(2 * time.Second):
	}
	return t.WriteTx.Commit()
}

func cpRenameChange(id, changeId, name string, ts int64) crdt.Change {
	a := &anyenc.Arena{}
	return crdt.Change{
		ChangeId: changeId, Dataset: properties.Dataset, FormatVersion: properties.FormatVersion, Timestamp: ts,
		Records: []crdt.RecordChange{{Id: id, Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{anytype.TypeId, "name"}, Payload: a.NewString(name)}}}},
	}
}

func (e *cpTestEnv) parkChange(objectId string, seq int, ch crdt.Change) {
	payload, err := object.NewCodec().Encode(&ch)
	require.NoError(e.t, err)
	require.NoError(e.t, e.st.Park(context.Background(), DetachedRow{
		ChangeId: ch.ChangeId, SpaceId: "spaceA", ObjectId: objectId, AddSeq: uint64(seq),
		OrderId: e.ords[seq-1], Timestamp: ch.Timestamp, Payload: payload, Dataset: ch.Dataset,
	}))
}

func TestCollectionParents_DrainBatchTombstoneAndClose(t *testing.T) {
	ctx := context.Background()

	t.Run("replay_batch_parent_set_then_rename_syncs", func(t *testing.T) {
		e := newCPTestEnv(t)
		defer e.close()
		e.deliver("colB", 1, cpCollectionCreateChange("colB", ""))
		e.deliver("colA", 1, cpCollectionCreateChange("colA", ""))
		e.members(3, "colA")
		require.Zero(t, e.byCollection("colB"))

		var feedMu sync.Mutex
		var feedIds []string
		cancelFeed := e.st.SubscribeChanges(func(oc ObjectChange) {
			feedMu.Lock()
			feedIds = append(feedIds, oc.ObjectId)
			feedMu.Unlock()
		})
		defer cancelFeed()

		tr := e.sp.tree("colA")
		putOrderedChange(t, tr, orderedChange{ch: cpSetParentChange("colA", "colA-p2", "colB"), addSeq: 2, orderId: e.ords[1]})
		putOrderedChange(t, tr, orderedChange{ch: cpRenameChange("colA", "colA-ren1", "renamed-1", 1_700_000_030), addSeq: 3, orderId: e.ords[2]})
		putOrderedChange(t, tr, orderedChange{ch: cpRenameChange("colA", "colA-ren2", "renamed-2", 1_700_000_031), addSeq: 4, orderId: e.ords[3]})
		obj := e.st.PeekLoaded("colA")
		require.NotNil(t, obj)
		tr.Lock()
		err := obj.Update(tr)
		tr.Unlock()
		require.NoError(t, err)

		assert.Equal(t, "colB", e.st.CollectionParent("colA"))
		assert.Equal(t, 3, e.byCollection("colB"))
		feedMu.Lock()
		gotFeed := append([]string(nil), feedIds...)
		feedMu.Unlock()
		require.Len(t, gotFeed, 6)
		assert.Equal(t, []string{"colA", "colA", "colA"}, gotFeed[:3])
	})

	t.Run("drained_parent_change_in_batch_syncs", func(t *testing.T) {
		e := newCPTestEnv(t)
		defer e.close()
		e.deliver("colB", 1, cpCollectionCreateChange("colB", ""))
		e.deliver("colC", 1, cpCollectionCreateChange("colC", ""))
		e.deliver("colA", 1, cpCollectionCreateChange("colA", "colB"))
		e.members(3, "colA")
		require.Equal(t, 3, e.byCollection("colB"))

		var feedMu sync.Mutex
		var feedIds []string
		cancelFeed := e.st.SubscribeChanges(func(oc ObjectChange) {
			feedMu.Lock()
			feedIds = append(feedIds, oc.ObjectId)
			feedMu.Unlock()
		})
		defer cancelFeed()

		e.parkChange("colA", 2, cpSetParentChange("colA", "colA-p2", "colC"))
		e.parkChange("colA", 3, cpRenameChange("colA", "colA-ren1", "renamed-1", 1_700_000_030))
		e.parkChange("colA", 4, cpRenameChange("colA", "colA-ren2", "renamed-2", 1_700_000_031))
		require.NoError(t, e.st.Drain(ctx))

		assert.Equal(t, "colC", e.st.CollectionParent("colA"))
		assert.Equal(t, 3, e.byCollection("colC"))
		assert.Zero(t, e.byCollection("colB"))
		feedMu.Lock()
		gotFeed := append([]string(nil), feedIds...)
		feedMu.Unlock()
		require.Len(t, gotFeed, 6)
		assert.Equal(t, []string{"colA", "colA", "colA"}, gotFeed[:3])
	})

	t.Run("drained_batch_events_not_blocked_by_sync", func(t *testing.T) {
		hdb := &cpHookDB{}
		e := &cpTestEnv{t: t, path: filepath.Join(t.TempDir(), "drain.db"), sp: newScriptSpace()}
		prev := ""
		for range 6 {
			prev = scriptOrderIds.Next(prev)
			e.ords = append(e.ords, prev)
		}
		e.inner = func(raw anystore.DB) anystore.DB { hdb.DB = raw; return hdb }
		e.open()
		defer e.close()

		for _, id := range []string{"P1", "P2", "Q"} {
			e.deliver(id, 1, cpCollectionCreateChange(id, ""))
		}
		e.deliver("C", 1, cpCollectionCreateChange("C", "P1"))
		a := &anyenc.Arena{}
		cmDoc := a.NewObject()
		cmDoc.Set(anytype.TypeId+"."+anytype.FieldType, a.NewString(collectiontype.MetaMarker))
		cmDoc.Set(anytype.TypeId+".name", a.NewString("CM"))
		cmDoc.Set(collectiontype.TypeId+"."+collectiontype.FieldParentIdProp, a.NewString("Q"))
		cmArr := a.NewArray()
		cmArr.SetArrayItem(0, a.NewString("C"))
		cmDoc.Set(anytype.TypeId+"."+anytype.FieldDirectCollections, cmArr)
		e.deliver("CM", 1, crdt.Change{
			ChangeId: "CM-create", Dataset: properties.Dataset, FormatVersion: properties.FormatVersion, Timestamp: 1_700_000_010,
			Records: []crdt.RecordChange{{Id: "CM", Upsert: true, Ops: []crdt.Op{{Type: crdt.OpSet, Payload: cmDoc}}}},
		})

		coll, err := e.st.SharedObjects(ctx)
		require.NoError(t, err)
		sub, err := e.st.engine.Subscribe(subscribe.SubConfig{Scope: subscribe.Scope{ObjectId: "CM", Dataset: properties.Dataset}, MailboxCap: 1024}, func(yield func(string, *anyenc.Value)) error {
			doc, ferr := coll.FindId(ctx, "CM")
			if ferr == nil {
				yield("CM", anyencx.Clone(doc.Value()))
			}
			return nil
		})
		require.NoError(t, err)
		defer sub.Close()

		reading, release, passDone, drainDone := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
		var timedOut atomic.Bool
		var once, releaseOnce sync.Once
		closeRelease := func() { releaseOnce.Do(func() { close(release) }) }
		defer closeRelease()
		fhook := func(id any) {
			if id == "C" && cpCalledFrom("syncCollectionParentFromRow") {
				once.Do(func() {
					close(reading)
					select {
					case <-release:
					case <-time.After(10 * time.Second):
						timedOut.Store(true)
					}
				})
			}
		}
		hdb.findHook.Store(&fhook)
		runReparent := cpStageAndApply(t, e.sp, e.st, "C", 2, e.ords[1], cpSetParentChange("C", "C-p2", "P2"))
		go func() {
			defer close(passDone)
			_ = runReparent()
		}()
		select {
		case <-reading:
		case <-time.After(10 * time.Second):
			t.Fatal("FindId hook timed out")
		}
		hdb.findHook.Store(nil)

		e.parkChange("CM", 2, cpRenameChange("CM", "CM-one", "one", 1_700_000_020))
		e.parkChange("CM", 3, cpRenameChange("CM", "CM-two", "two", 1_700_000_021))
		go func() {
			defer close(drainDone)
			_ = e.st.Drain(ctx)
		}()

		for _, want := range []string{"one", "two"} {
			wctx, wcancel := context.WithTimeout(ctx, 5*time.Second)
			ev, werr := sub.Events().WaitOne(wctx)
			wcancel()
			require.NoError(t, werr, want)
			require.Len(t, ev.Updated, 1)
			assert.Equal(t, want, ev.Updated[0].Doc.GetString(anytype.TypeId, "name"))
		}
		closeRelease()
		for _, ch := range []chan struct{}{passDone, drainDone} {
			select {
			case <-ch:
			case <-time.After(10 * time.Second):
				t.Fatal("pass or drain timed out")
			}
		}
		require.False(t, timedOut.Load(), "FindId hook timed out waiting for release")
	})

	t.Run("tombstoned_member_after_pass_commit_gets_no_event_or_feed_entry", func(t *testing.T) {
		hdb := &cpHookDB{}
		e := &cpTestEnv{t: t, path: filepath.Join(t.TempDir(), "tomb.db"), sp: newScriptSpace()}
		prev := ""
		for range 4 {
			prev = scriptOrderIds.Next(prev)
			e.ords = append(e.ords, prev)
		}
		e.inner = func(raw anystore.DB) anystore.DB { hdb.DB = raw; return hdb }
		e.open()
		defer e.close()

		e.deliver("P1", 1, cpCollectionCreateChange("P1", ""))
		e.deliver("P2", 1, cpCollectionCreateChange("P2", ""))
		e.deliver("C", 1, cpCollectionCreateChange("C", "P1"))
		e.deliver("M", 1, cpMemberCreateChange("M", "C"))

		coll, err := e.st.SharedObjects(ctx)
		require.NoError(t, err)
		sub, err := e.st.engine.Subscribe(subscribe.SubConfig{Scope: subscribe.Scope{ObjectId: "M", Dataset: properties.Dataset}, MailboxCap: 1024}, func(yield func(string, *anyenc.Value)) error {
			doc, ferr := coll.FindId(ctx, "M")
			if ferr == nil {
				yield("M", anyencx.Clone(doc.Value()))
			}
			return nil
		})
		require.NoError(t, err)
		defer sub.Close()

		committed, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
		var timedOut atomic.Bool
		var once, releaseOnce sync.Once
		closeRelease := func() { releaseOnce.Do(func() { close(release) }) }
		defer closeRelease()
		fn := func(stack string) {
			if strings.Contains(stack, "refinalizeCollectionMembers") {
				once.Do(func() {
					close(committed)
					select {
					case <-release:
					case <-time.After(10 * time.Second):
						timedOut.Store(true)
					}
				})
			}
		}
		hdb.commitHook.Store(&fn)
		runReparent := cpStageAndApply(t, e.sp, e.st, "C", 2, e.ords[1], cpSetParentChange("C", "C-p2", "P2"))
		go func() {
			defer close(done)
			_ = runReparent()
		}()
		select {
		case <-committed:
		case <-time.After(10 * time.Second):
			t.Fatal("pass commit hook timed out")
		}
		hdb.commitHook.Store(nil)

		var feedCount atomic.Int32
		cancelFeed := e.st.SubscribeChanges(func(oc ObjectChange) {
			if oc.ObjectId == "M" {
				feedCount.Add(1)
			}
		})
		defer cancelFeed()

		_, err = coll.UpdateId(ctx, "M", query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
			v.Set(crdt.DeletedAtField, a.NewDateTimeMillis(1_700_000_100_000))
			return v, true, nil
		}))
		require.NoError(t, err)
		e.st.engine.NotifyDelete(subscribe.DeleteNotice{SpaceId: e.st.spaceId, Dataset: properties.Dataset, ObjectId: "M", ApplySeq: 100})
		wctx, wcancel := context.WithTimeout(ctx, 5*time.Second)
		delEv, werr := sub.Events().WaitOne(wctx)
		wcancel()
		require.NoError(t, werr)
		require.Len(t, delEv.Removed, 1)

		closeRelease()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("reparent goroutine timed out")
		}
		require.False(t, timedOut.Load(), "commit hook timed out waiting for release")
		assert.Zero(t, sub.Events().Len())
		assert.Zero(t, feedCount.Load())
	})

	t.Run("purge_after_close_runs_no_pass_and_restart_heals", func(t *testing.T) {
		e := newCPTestEnv(t)
		defer e.close()
		e.deliver("colB", 1, cpCollectionCreateChange("colB", ""))
		e.deliver("colA", 1, cpCollectionCreateChange("colA", "colB"))
		e.members(3, "colA")
		require.Equal(t, 3, e.byCollection("colB"))

		require.NoError(t, e.st.Close())
		e.sp.markDeleted("colA")
		_ = e.st.PurgeObjects(ctx, []string{"colA"})
		n, err := e.rawByCollection("colB")
		require.NoError(t, err)
		assert.Equal(t, 3, n)

		require.NoError(t, e.fdb.DB.Close())
		e.open()
		assert.Zero(t, e.byCollection("colB"))
	})

	t.Run("pass_event_carries_newer_member_write", func(t *testing.T) {
		hdb := &cpHookDB{}
		e := &cpTestEnv{t: t, path: filepath.Join(t.TempDir(), "newer.db"), sp: newScriptSpace()}
		prev := ""
		for range 4 {
			prev = scriptOrderIds.Next(prev)
			e.ords = append(e.ords, prev)
		}
		e.inner = func(raw anystore.DB) anystore.DB { hdb.DB = raw; return hdb }
		e.open()
		defer e.close()

		e.deliver("P1", 1, cpCollectionCreateChange("P1", ""))
		e.deliver("P2", 1, cpCollectionCreateChange("P2", ""))
		e.deliver("C", 1, cpCollectionCreateChange("C", "P1"))
		e.deliver("M", 1, cpMemberCreateChange("M", "C"))

		coll, err := e.st.SharedObjects(ctx)
		require.NoError(t, err)
		sub, err := e.st.engine.Subscribe(subscribe.SubConfig{Scope: subscribe.Scope{ObjectId: "M", Dataset: properties.Dataset}, MailboxCap: 1024}, func(yield func(string, *anyenc.Value)) error {
			doc, ferr := coll.FindId(ctx, "M")
			if ferr == nil {
				yield("M", anyencx.Clone(doc.Value()))
			}
			return nil
		})
		require.NoError(t, err)
		defer sub.Close()

		committed, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
		var timedOut atomic.Bool
		var once, releaseOnce sync.Once
		closeRelease := func() { releaseOnce.Do(func() { close(release) }) }
		defer closeRelease()
		fn := func(stack string) {
			if strings.Contains(stack, "refinalizeCollectionMembers") {
				once.Do(func() {
					close(committed)
					select {
					case <-release:
					case <-time.After(10 * time.Second):
						timedOut.Store(true)
					}
				})
			}
		}
		hdb.commitHook.Store(&fn)
		runReparent := cpStageAndApply(t, e.sp, e.st, "C", 2, e.ords[1], cpSetParentChange("C", "C-p2", "P2"))
		go func() {
			defer close(done)
			_ = runReparent()
		}()
		select {
		case <-committed:
		case <-time.After(10 * time.Second):
			t.Fatal("pass commit hook timed out")
		}
		hdb.commitHook.Store(nil)

		e.deliver("M", 2, cpRenameChange("M", "M-ren", "after", 1_700_000_100))
		wctx, wcancel := context.WithTimeout(ctx, 5*time.Second)
		wEv, werr := sub.Events().WaitOne(wctx)
		wcancel()
		require.NoError(t, werr)
		require.Len(t, wEv.Updated, 1)
		assert.Equal(t, "after", wEv.Updated[0].Doc.GetString(anytype.TypeId, "name"))

		closeRelease()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("reparent goroutine timed out")
		}
		require.False(t, timedOut.Load(), "commit hook timed out waiting for release")
		pctx, pcancel := context.WithTimeout(ctx, 5*time.Second)
		pEv, perr := sub.Events().WaitOne(pctx)
		pcancel()
		require.NoError(t, perr)
		require.Len(t, pEv.Updated, 1)
		assert.Equal(t, "after", pEv.Updated[0].Doc.GetString(anytype.TypeId, "name"))
	})

	t.Run("feed_memo_filter_second_member_and_read_error_survivors", func(t *testing.T) {
		e := newCPTestEnv(t)
		defer e.close()
		cancelNil := e.st.SubscribeChanges(nil)
		assert.False(t, e.st.changeSubs.HasSubscribers())
		cancelNil()

		e.deliver("P1", 1, cpCollectionCreateChange("P1", ""))
		e.deliver("P2", 1, cpCollectionCreateChange("P2", ""))
		e.deliver("C", 1, cpCollectionCreateChange("C", "P1"))
		e.deliver("M0", 1, cpMemberCreateChange("M0", "C"))
		e.deliver("M1", 1, cpMemberCreateChange("M1", "C"))

		// Memoized purged ID receives no non-Deleted feed events even if re-delivered, while sibling members do.
		require.NoError(t, e.st.PurgeObjects(ctx, []string{"Ghost"}))
		var seenIds []string
		var mu sync.Mutex
		cancel := e.st.SubscribeChanges(func(oc ObjectChange) {
			mu.Lock()
			seenIds = append(seenIds, fmt.Sprintf("%s:%v", oc.ObjectId, oc.Deleted))
			mu.Unlock()
		})
		defer cancel()
		e.deliver("Ghost", 1, cpMemberCreateChange("Ghost", "C"))

		// Transient FindId read error (not ErrDocNotFound) on M1 must still dispatch M1's pass entry,
		// whereas a deleted M1 row (ErrDocNotFound) after M0 is dropped on the second member too.
		coll, err := e.st.SharedObjects(ctx)
		require.NoError(t, err)
		errColl := &cpFindErrColl{Collection: coll, failId: "M1", err: errors.New("transient read error")}
		e.st.collectionPassMu.Lock()
		e.st.dispatchPassChangesUnlocked(ctx, errColl, []refinalizedMember{
			{objectId: "M0", seq: 201},
			{objectId: "M1", seq: 202},
			{objectId: "Ghost", seq: 203},
		})
		e.st.collectionPassMu.Unlock()

		require.NoError(t, coll.DeleteId(ctx, "M1"))
		e.st.collectionPassMu.Lock()
		e.st.dispatchPassChangesUnlocked(ctx, coll, []refinalizedMember{
			{objectId: "M0", seq: 204},
			{objectId: "M1", seq: 205},
		})
		e.st.collectionPassMu.Unlock()

		mu.Lock()
		got := append([]string(nil), seenIds...)
		mu.Unlock()
		assert.Equal(t, []string{"M0:false", "M1:false", "M0:false"}, got)
	})
}

type cpFindErrColl struct {
	anystore.Collection
	failId string
	err    error
}

func (c *cpFindErrColl) FindId(ctx context.Context, id any) (anystore.Doc, error) {
	if id == c.failId {
		return nil, c.err
	}
	return c.Collection.FindId(ctx, id)
}
