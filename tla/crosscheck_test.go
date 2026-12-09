package tla_test

import (
	"context"
	"maps"
	"path/filepath"
	"slices"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/properties"
	"github.com/anyproto/any-sync-sdk/internal/schema"
	anytype "github.com/anyproto/any-sync-sdk/internal/types/any"
	collectiontype "github.com/anyproto/any-sync-sdk/internal/types/collection"
)

const (
	testDS          = "blocks"
	testDataVersion = "test-v1"
)

func newController(t *testing.T) *crdt.Controller {
	t.Helper()
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "test.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	c, err := crdt.NewController(ctx, "obj1", db, crdt.HandlerReg{
		Name:    testDS,
		Handler: crdt.DefaultHandler{},
		Schema:  schema.Dataset{Dynamic: true},
	})
	require.NoError(t, err)
	return c
}

func makeChange(v crdt.VersionId, upsert bool, ts int64, traces []string, ops ...crdt.Op) crdt.Change {
	return crdt.Change{
		Dataset:     testDS,
		DataVersion: testDataVersion,
		VersionId:   v,
		Timestamp:   ts,
		TraceIds:    traces,
		Records: []crdt.RecordChange{
			{Id: "r1", Upsert: upsert, Ops: ops},
		},
	}
}

func applyAll(t *testing.T, changes ...crdt.Change) *anyenc.Value {
	t.Helper()
	ctx := context.Background()
	c := newController(t)
	for _, ch := range changes {
		require.NoError(t, c.ApplyChange(ctx, ch))
	}
	return c.Get(ctx, testDS, "r1")
}

// anyencToGo converts an anyenc tree into order-independent Go values so
// full records (including _ver) can be compared across delivery orders.
func anyencToGo(v *anyenc.Value) any {
	if v == nil {
		return nil
	}
	switch v.Type() {
	case anyenc.TypeObject:
		obj, _ := v.Object()
		m := make(map[string]any, obj.Len())
		obj.Visit(func(k []byte, val *anyenc.Value) {
			m[string(k)] = anyencToGo(val)
		})
		return m
	case anyenc.TypeArray:
		items, _ := v.Array()
		out := make([]any, len(items))
		for i, it := range items {
			out[i] = anyencToGo(it)
		}
		return out
	case anyenc.TypeString:
		return string(v.GetStringBytes())
	case anyenc.TypeNumber:
		return v.GetFloat64()
	case anyenc.TypeTrue:
		return true
	case anyenc.TypeFalse:
		return false
	case anyenc.TypeNull:
		return nil
	default:
		return v.String()
	}
}

// assertAllOrdersConverge applies prefix and then every permutation of
// concurrent on fresh controllers, asserts that the full record (content
// and _ver) is identical in every order, and returns the converged record.
func assertAllOrdersConverge(t *testing.T, prefix []crdt.Change, concurrent ...crdt.Change) *anyenc.Value {
	t.Helper()
	var (
		refVal  *anyenc.Value
		refGo   any
		refPerm []int
	)
	var permute func(perm, rest []int)
	permute = func(perm, rest []int) {
		if len(rest) > 0 {
			for i := range rest {
				next := append(append([]int{}, rest[:i]...), rest[i+1:]...)
				permute(append(append([]int{}, perm...), rest[i]), next)
			}
			return
		}
		seq := make([]crdt.Change, 0, len(prefix)+len(perm))
		seq = append(seq, prefix...)
		for _, idx := range perm {
			seq = append(seq, concurrent[idx])
		}
		rec := applyAll(t, seq...)
		got := anyencToGo(rec)
		if refGo == nil {
			refVal, refGo, refPerm = rec, got, perm
			return
		}
		require.Equalf(t, refGo, got, "order %v diverged from order %v", perm, refPerm)
	}
	all := make([]int, len(concurrent))
	for i := range all {
		all[i] = i
	}
	permute(nil, all)
	return refVal
}

func assertEmptyObj(t *testing.T, v *anyenc.Value, msg string) {
	t.Helper()
	require.NotNil(t, v, msg)
	assert.Equal(t, anyenc.TypeObject, v.Type(), msg)
	assert.Equal(t, "{}", v.String(), msg)
}

// Nested $unset materializes ancestor objects: broad $unset a racing
// newer leaf $unset a.y (and the 3-op race with $set a.y) converges to
// the same full record (content and _ver) with `a: {}` in every order.
func TestTLC_BroadUnsetVsNewerLeafUnset(t *testing.T) {
	arena := &anyenc.Arena{}
	create := makeChange("v0", true, 1, nil, crdt.Op{
		Type: crdt.OpSet, Path: []string{"other"}, Payload: arena.NewString("init"),
	})
	unsetA := makeChange("v1", false, 2, nil, crdt.Op{
		Type: crdt.OpUnset, Path: []string{"a"},
	})
	setAY := makeChange("v2", false, 3, nil, crdt.Op{
		Type: crdt.OpSet, Path: []string{"a", "y"}, Payload: arena.NewNumberInt(7),
	})
	unsetAY := makeChange("v3", false, 4, nil, crdt.Op{
		Type: crdt.OpUnset, Path: []string{"a", "y"},
	})

	rec2 := assertAllOrdersConverge(t, []crdt.Change{create}, unsetA, unsetAY)
	assertEmptyObj(t, rec2.Get("a"), "2-op broad unset vs leaf unset")

	rec3 := assertAllOrdersConverge(t, []crdt.Change{create}, unsetA, setAY, unsetAY)
	assertEmptyObj(t, rec3.Get("a"), "3-op broad unset + leaf set + leaf unset")
}

// Nested $unset materializes ancestor objects: broad scalar $set a="s1"
// racing newer leaf $unset a.y (and the 3-op race with $set a.y) converges
// to the same full record (content and _ver) with `a: {}` in every order.
func TestTLC_BroadScalarSetVsNewerLeafUnset(t *testing.T) {
	arena := &anyenc.Arena{}
	create := makeChange("v0", true, 1, nil, crdt.Op{
		Type: crdt.OpSet, Path: []string{"other"}, Payload: arena.NewString("init"),
	})
	setA := makeChange("v1", false, 2, nil, crdt.Op{
		Type: crdt.OpSet, Path: []string{"a"}, Payload: arena.NewString("s1"),
	})
	setAY := makeChange("v2", false, 3, nil, crdt.Op{
		Type: crdt.OpSet, Path: []string{"a", "y"}, Payload: arena.NewNumberInt(7),
	})
	unsetAY := makeChange("v3", false, 4, nil, crdt.Op{
		Type: crdt.OpUnset, Path: []string{"a", "y"},
	})

	rec2 := assertAllOrdersConverge(t, []crdt.Change{create}, setA, unsetAY)
	assertEmptyObj(t, rec2.Get("a"), "2-op broad scalar set vs leaf unset")

	rec3 := assertAllOrdersConverge(t, []crdt.Change{create}, setA, setAY, unsetAY)
	assertEmptyObj(t, rec3.Get("a"), "3-op broad scalar set + leaf set + leaf unset")
}

// Tombstone creation marker follows the min rule: an older delete (with or
// without upsert) landing on a newer live record sets _ver.id = min(existing,
// delete version), matching the reverse delivery order and keeping replay
// idempotent.
func TestTLC_OlderDeleteCreationMarkerAndReplayIdempotent(t *testing.T) {
	arena := &anyenc.Arena{}
	ctx := context.Background()

	upsertSet := makeChange("v3", true, 300, []string{"t3"}, crdt.Op{
		Type: crdt.OpSet, Path: []string{"a"}, Payload: arena.NewString("s2"),
	})

	for _, tc := range []struct {
		name   string
		upsert bool
	}{
		{name: "wire_upsert_delete", upsert: true},
		{name: "blind_non_upsert_delete", upsert: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			del := makeChange("v2", tc.upsert, 200, nil, crdt.Op{Type: crdt.OpDelete})

			c := newController(t)
			require.NoError(t, c.ApplyChange(ctx, upsertSet))
			require.NoError(t, c.ApplyChange(ctx, del))
			afterFirst := anyencToGo(c.Get(ctx, testDS, "r1"))
			assert.Equal(t, "v2", string(c.Get(ctx, testDS, "r1").Get("_ver", "id").GetStringBytes()))

			require.NoError(t, c.ApplyChange(ctx, del))
			afterReplay := anyencToGo(c.Get(ctx, testDS, "r1"))
			assert.Equal(t, afterFirst, afterReplay, "replay must be idempotent")

			rev := applyAll(t, del, upsertSet)
			assert.Equal(t, afterFirst, anyencToGo(rev), "reverse delivery order must converge")
		})
	}
}

// Concurrent deletes on an absent record: the first delivered delete wins
// tombstone metadata (_ver.*, _deletedAt, _traces, and _ver.id when the
// lower delete has no upsert and sits below every upsert).
func TestTLC_ConcurrentDeletesDivergeMetadata(t *testing.T) {
	del1 := makeChange("v1", false, 100, []string{"t1"}, crdt.Op{Type: crdt.OpDelete})
	del2 := makeChange("v2", false, 200, []string{"t2"}, crdt.Op{Type: crdt.OpDelete})

	rec12 := applyAll(t, del1, del2)
	rec21 := applyAll(t, del2, del1)

	assert.Equal(t, crdt.VersionId("v1"), crdt.GetRecordVersion(rec12, "a"))
	assert.Equal(t, crdt.VersionId("v2"), crdt.GetRecordVersion(rec21, "a"))
	assert.Equal(t, "v1", string(rec12.Get("_ver", "id").GetStringBytes()))
	assert.Equal(t, "v2", string(rec21.Get("_ver", "id").GetStringBytes()))
	assert.NotEqual(t, rec12.Get("_deletedAt").String(), rec21.Get("_deletedAt").String())
	assert.Equal(t, map[string]any{"v1": []any{"t1"}}, anyencToGo(rec12.Get("_traces")))
	assert.Equal(t, map[string]any{"v2": []any{"t2"}}, anyencToGo(rec21.Get("_traces")))
}

// Concurrent $set (v3) and higher-version $addToSet (v4) on an undeclared
// Dynamic field diverge; declared KindArray fields converge (see TestTLC_DeclaredSetAllPermutationsAndReplay).
func TestTLC_AddToSetHigherVersionVsConcurrentSet(t *testing.T) {
	arena := &anyenc.Arena{}
	create := makeChange("v1", true, 1, nil, crdt.Op{
		Type: crdt.OpSet, Path: []string{"tags"}, Payload: arena.NewArray(),
	})
	setArr := arena.NewArray()
	setArr.SetArrayItem(0, arena.NewString("t1"))
	setTags := makeChange("v3", false, 3, nil, crdt.Op{
		Type: crdt.OpSet, Path: []string{"tags"}, Payload: setArr,
	})
	addTag := makeChange("v4", false, 4, nil, crdt.Op{
		Type: crdt.OpAddToSet, Path: []string{"tags"}, Payload: arena.NewString("t2"),
	})

	rec34 := applyAll(t, create, setTags, addTag)
	rec43 := applyAll(t, create, addTag, setTags)

	arr34, _ := rec34.Get("tags").Array()
	arr43, _ := rec43.Get("tags").Array()
	assert.Len(t, arr34, 2)
	assert.Len(t, arr43, 1)
}

func openDeclaredSetController(t *testing.T) (*crdt.Controller, func()) {
	t.Helper()
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "set.db"), nil)
	require.NoError(t, err)
	c, err := crdt.NewController(ctx, "obj1", db, crdt.HandlerReg{
		Name:    testDS,
		Handler: crdt.DefaultHandler{},
		Schema: schema.Dataset{
			Fields: []schema.Field{
				{Id: "tags", Schema: schema.Leaf(schema.KindArray)},
				{Id: "meta", Schema: &schema.Schema{
					Kind: schema.KindObject,
					Properties: map[string]*schema.Schema{
						"tags": schema.Leaf(schema.KindArray),
						"note": schema.Leaf(schema.KindString),
					},
				}},
			},
		},
	})
	require.NoError(t, err)
	return c, func() { _ = db.Close() }
}

func assertDeclaredSetConverges(t *testing.T, changes ...crdt.Change) (refVal *anyenc.Value) {
	t.Helper()
	ctx := context.Background()
	var (
		refGo   any
		refPerm []int
	)
	var permute func(perm, rest []int)
	permute = func(perm, rest []int) {
		if len(rest) > 0 {
			for i := range rest {
				next := append(append([]int{}, rest[:i]...), rest[i+1:]...)
				permute(append(append([]int{}, perm...), rest[i]), next)
			}
			return
		}
		c, closeDB := openDeclaredSetController(t)
		defer closeDB()
		for _, idx := range perm {
			require.NoError(t, c.ApplyChange(ctx, changes[idx]))
		}
		rec := c.Get(ctx, testDS, "r1")
		got := anyencToGo(rec)
		if refGo == nil {
			refVal, refGo, refPerm = rec, got, perm
		} else {
			require.Equalf(t, refGo, got, "order %v diverged from order %v", perm, refPerm)
		}
		for _, ch := range changes {
			require.NoError(t, c.ApplyChange(ctx, ch))
			require.Equalf(t, refGo, anyencToGo(c.Get(ctx, testDS, "r1")), "replay of %s not idempotent after %v", ch.VersionId, perm)
		}
	}
	all := make([]int, len(changes))
	for i := range all {
		all[i] = i
	}
	permute(nil, all)
	return refVal
}

// Exercises three 4-change declared-set histories modeled after OrderedSetCheck4.tla across all 24 delivery permutations and replay idempotence.
func TestTLC_DeclaredSetAllPermutationsAndReplay(t *testing.T) {
	a := &anyenc.Arena{}
	strArr := func(vals ...string) *anyenc.Value {
		arr := a.NewArray()
		for i, s := range vals {
			arr.SetArrayItem(i, a.NewString(s))
		}
		return arr
	}
	chg := func(v crdt.VersionId, traces []string, ops ...crdt.Op) crdt.Change {
		return makeChange(v, true, int64(len(v)), traces, ops...)
	}

	t.Run("set_duplicates_vs_add_and_pull", func(t *testing.T) {
		rec := assertDeclaredSetConverges(t,
			chg("v1", []string{"t1"}, crdt.Op{Type: crdt.OpAddToSet, Path: []string{"tags"}, Payload: a.NewString("c")}),
			chg("v2", []string{"t2"}, crdt.Op{Type: crdt.OpSet, Path: []string{"tags"}, Payload: strArr("b", "a", "b")}),
			chg("v3", []string{"t3"}, crdt.Op{Type: crdt.OpAddToSet, Path: []string{"tags"}, Payload: a.NewString("c")}),
			chg("v4", []string{"t4"}, crdt.Op{Type: crdt.OpPull, Path: []string{"tags"}, Payload: a.NewString("a")}),
		)
		assert.Equal(t, []any{"b", "b", "c"}, anyencToGo(rec.Get("tags")))
	})

	t.Run("intra_change_mixes_and_unset_vs_pull", func(t *testing.T) {
		rec := assertDeclaredSetConverges(t,
			chg("v1", []string{"t1"},
				crdt.Op{Type: crdt.OpPull, Path: []string{"tags"}, Payload: a.NewString("a")},
				crdt.Op{Type: crdt.OpAddToSet, Path: []string{"tags"}, Payload: a.NewString("a")},
			),
			chg("v2", []string{"t2"}, crdt.Op{Type: crdt.OpUnset, Path: []string{"tags"}}),
			chg("v3", []string{"t3"}, crdt.Op{Type: crdt.OpPull, Path: []string{"tags"}, Payload: a.NewString("b")}),
			chg("v4", []string{"t4"},
				crdt.Op{Type: crdt.OpAddToSet, Path: []string{"tags"}, Payload: a.NewString("b")},
				crdt.Op{Type: crdt.OpAddToSet, Path: []string{"tags"}, Payload: a.NewString("a")},
			),
		)
		assert.Equal(t, []any{"b", "a"}, anyencToGo(rec.Get("tags")))
	})

	t.Run("ancestor_replace_and_unset_over_set", func(t *testing.T) {
		metaObj := a.NewObject()
		metaObj.Set("tags", strArr("b", "a"))
		metaObj.Set("note", a.NewString("kept"))

		rec := assertDeclaredSetConverges(t,
			chg("v1", []string{"t1"}, crdt.Op{Type: crdt.OpAddToSet, Path: []string{"meta", "tags"}, Payload: a.NewString("old")}),
			chg("v2", []string{"t2"}, crdt.Op{Type: crdt.OpSet, Path: []string{"meta"}, Payload: metaObj}),
			chg("v3", []string{"t3"}, crdt.Op{Type: crdt.OpUnset, Path: []string{"meta"}}),
			chg("v4", []string{"t4"}, crdt.Op{Type: crdt.OpAddToSet, Path: []string{"meta", "tags"}, Payload: a.NewString("surv")}),
		)
		assert.Equal(t, map[string]any{"tags": []any{"surv"}}, anyencToGo(rec.Get("meta")))
	})
}

// $inc does not stamp _ver, so replaying an already-applied $inc change
// increments the counter again.
func TestTLC_IncReplayDoubleCounts(t *testing.T) {
	arena := &anyenc.Arena{}
	ctx := context.Background()
	c := newController(t)

	create := makeChange("v1", true, 1, nil, crdt.Op{
		Type: crdt.OpSet, Path: []string{"c"}, Payload: arena.NewNumberInt(0),
	})
	inc := makeChange("v2", false, 2, nil, crdt.Op{
		Type: crdt.OpInc, Path: []string{"c"}, Payload: arena.NewNumberInt(1),
	})

	require.NoError(t, c.ApplyChange(ctx, create))
	require.NoError(t, c.ApplyChange(ctx, inc))
	first := c.Get(ctx, testDS, "r1").Get("c").GetFloat64()

	require.NoError(t, c.ApplyChange(ctx, inc))
	second := c.Get(ctx, testDS, "r1").Get("c").GetFloat64()

	assert.Equal(t, float64(1), first)
	assert.Equal(t, float64(2), second)
}

// Cross-checks NestedCollections3Peer.tla and NestedCollectionsChunkedCrash.tla against
// real crdt.Controller instances, properties.FinalizeCollections, any.collections index
// scans, and _meta cp:<space>:<col> dirty/acked crash recovery across all 24 permutations.
func TestTLC_NestedCollectionsMultiPeerConvergenceAndCrash(t *testing.T) {
	const spaceId = "sp1"
	const sharedCollName = spaceId + "_objects"

	type ncHarness struct {
		db      anystore.DB
		coll    anystore.Collection
		meta    anystore.Collection
		ctrls   map[string]*crdt.Controller
		parents map[string]string
	}

	openHarness := func(t *testing.T) *ncHarness {
		t.Helper()
		ctx := context.Background()
		db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "nc.db"), nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })

		coll, err := db.Collection(ctx, sharedCollName)
		require.NoError(t, err)
		meta, err := db.Collection(ctx, crdt.MetaCollectionName)
		require.NoError(t, err)

		h := &ncHarness{
			db:      db,
			coll:    coll,
			meta:    meta,
			ctrls:   make(map[string]*crdt.Controller),
			parents: make(map[string]string),
		}
		parentOf := func(cid string) string { return h.parents[cid] }
		dsSchema := schema.Dataset{
			Dynamic: true,
			Fields: []schema.Field{
				{Id: anytype.TypeId, Schema: &schema.Schema{
					Kind: schema.KindObject,
					Properties: map[string]*schema.Schema{
						anytype.FieldDirectCollections: schema.Leaf(schema.KindArray),
					},
				}},
			},
		}
		sysHandler := &properties.SystemPropertiesHandler{ParentCollection: parentOf}
		shared := crdt.SharedCollections{properties.Dataset: coll}
		for _, id := range []string{"c1", "c2", "c3", "m1", "m2"} {
			c, cErr := crdt.NewControllerWithShared(ctx, id, db, shared, crdt.HandlerReg{
				Name:              properties.Dataset,
				Handler:           sysHandler,
				Schema:            dsSchema,
				DynamicScopeByKey: true,
				Version:           properties.LocalVersion,
				FormatVersion:     properties.FormatVersion,
				NormalizeChange:   properties.NormalizeChange,
				FinalizeRecord:    sysHandler.FinalizeRecord,
			})
			require.NoError(t, cErr)
			h.ctrls[id] = c
		}

		a := &anyenc.Arena{}
		for _, cid := range []string{"c1", "c2", "c3"} {
			doc := a.NewObject()
			doc.Set(anytype.TypeId+"."+anytype.FieldType, a.NewString(collectiontype.MetaMarker))
			require.NoError(t, h.ctrls[cid].ApplyChange(ctx, crdt.Change{
				SpaceId: spaceId, ObjectId: cid, Dataset: properties.Dataset,
				FormatVersion: properties.FormatVersion, VersionId: "v0", Timestamp: 1,
				Records: []crdt.RecordChange{{Id: cid, Upsert: true, Ops: []crdt.Op{{Type: crdt.OpSet, Payload: doc}}}},
			}))
		}
		mkMember := func(mid string, direct ...string) {
			arr := a.NewArray()
			for i, d := range direct {
				arr.SetArrayItem(i, a.NewString(d))
			}
			doc := a.NewObject()
			doc.Set(anytype.TypeId+"."+anytype.FieldDirectCollections, arr)
			require.NoError(t, h.ctrls[mid].ApplyChange(ctx, crdt.Change{
				SpaceId: spaceId, ObjectId: mid, Dataset: properties.Dataset,
				FormatVersion: properties.FormatVersion, VersionId: "v0", Timestamp: 1,
				Records: []crdt.RecordChange{{Id: mid, Upsert: true, Ops: []crdt.Op{{Type: crdt.OpSet, Payload: doc}}}},
			}))
		}
		mkMember("m1", "c1")
		mkMember("m2", "c1", "c2")
		return h
	}

	scanMembers := func(ctx context.Context, coll anystore.Collection, cid string) []string {
		iter, err := coll.Find(query.Key{
			Path:   []string{anytype.TypeId, anytype.FieldCollections},
			Filter: query.NewComp(query.CompOpEq, cid),
		}).Iter(ctx)
		require.NoError(t, err)
		defer iter.Close()
		var ids []string
		for iter.Next() {
			doc, dErr := iter.Doc()
			require.NoError(t, dErr)
			if doc.Value().Get(crdt.DeletedAtField) == nil {
				ids = append(ids, doc.Value().GetString(crdt.IdField))
			}
		}
		require.NoError(t, iter.Err())
		slices.Sort(ids)
		return ids
	}

	refinalize := func(ctx context.Context, h *ncHarness, cid string) {
		parentOf := func(id string) string { return h.parents[id] }
		ids := scanMembers(ctx, h.coll, cid)
		for _, mid := range ids {
			_, err := h.coll.UpdateId(ctx, mid, query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
				lops := properties.FinalizeCollections(a, v, parentOf)
				return v, len(lops) > 0, nil
			}))
			require.NoError(t, err)
		}
		_, err := crdt.AckCollectionParent(ctx, h.meta, crdt.CollectionParentAck{
			SpaceId: spaceId, CollectionId: cid, ParentId: h.parents[cid],
		})
		require.NoError(t, err)
	}

	syncParent := func(ctx context.Context, h *ncHarness, cid string) {
		var next string
		if doc, err := h.coll.FindId(ctx, cid); err == nil {
			v := doc.Value()
			if v != nil && v.Get(crdt.DeletedAtField) == nil &&
				v.GetString(anytype.TypeId, anytype.FieldType) == collectiontype.MetaMarker {
				next = v.GetString(collectiontype.TypeId, collectiontype.FieldParentIdProp)
			}
		}
		prev := h.parents[cid]
		if next == "" {
			delete(h.parents, cid)
		} else {
			h.parents[cid] = next
		}
		if prev != next {
			refinalize(ctx, h, cid)
		}
	}

	readMemberCols := func(ctx context.Context, h *ncHarness, mid string) []any {
		doc, err := h.coll.FindId(ctx, mid)
		require.NoError(t, err)
		got, _ := anyencToGo(doc.Value().Get(anytype.TypeId, anytype.FieldCollections)).([]any)
		return got
	}

	type peerEvent struct {
		obj string
		ch  crdt.Change
		col bool
	}

	assertAll24Converge := func(t *testing.T, events [4]peerEvent, wantM1, wantM2 []any) {
		t.Helper()
		ctx := context.Background()
		var permute func(perm, rest []int)
		permute = func(perm, rest []int) {
			if len(rest) > 0 {
				for i := range rest {
					next := slices.Concat(rest[:i], rest[i+1:])
					permute(append(slices.Clone(perm), rest[i]), next)
				}
				return
			}
			h := openHarness(t)
			for _, idx := range perm {
				ev := events[idx]
				require.NoError(t, h.ctrls[ev.obj].ApplyChange(ctx, ev.ch))
				if ev.col {
					syncParent(ctx, h, ev.obj)
				}
			}
			assert.Equalf(t, wantM1, readMemberCols(ctx, h, "m1"), "m1 diverged for order %v", perm)
			assert.Equalf(t, wantM2, readMemberCols(ctx, h, "m2"), "m2 diverged for order %v", perm)
		}
		permute(nil, []int{0, 1, 2, 3})
	}

	a := &anyenc.Arena{}
	colSet := func(v crdt.VersionId, cid, parent string) peerEvent {
		return peerEvent{
			obj: cid,
			col: true,
			ch: crdt.Change{
				SpaceId: spaceId, ObjectId: cid, Dataset: properties.Dataset,
				FormatVersion: properties.FormatVersion, VersionId: v, Timestamp: 10,
				Records: []crdt.RecordChange{{Id: cid, Ops: []crdt.Op{{
					Type: crdt.OpSet, Path: []string{collectiontype.TypeId, collectiontype.FieldParentIdProp}, Payload: a.NewString(parent),
				}}}},
			},
		}
	}
	colDel := func(v crdt.VersionId, cid string) peerEvent {
		return peerEvent{
			obj: cid,
			col: true,
			ch: crdt.Change{
				SpaceId: spaceId, ObjectId: cid, Dataset: properties.Dataset,
				FormatVersion: properties.FormatVersion, VersionId: v, Timestamp: 10,
				Records: []crdt.RecordChange{{Id: cid, Ops: []crdt.Op{{Type: crdt.OpDelete}}}},
			},
		}
	}

	t.Run("offline_3_cycle_and_multi_direct_member_24_perms", func(t *testing.T) {
		arr := a.NewArray()
		arr.SetArrayItem(0, a.NewString("c3"))
		arr.SetArrayItem(1, a.NewString("c1"))
		memEv := peerEvent{
			obj: "m1",
			ch: crdt.Change{
				SpaceId: spaceId, ObjectId: "m1", Dataset: properties.Dataset,
				FormatVersion: properties.FormatVersion, VersionId: "v4", Timestamp: 14,
				Records: []crdt.RecordChange{{Id: "m1", Ops: []crdt.Op{{
					Type: crdt.OpSet, Path: []string{anytype.TypeId, anytype.FieldDirectCollections}, Payload: arr,
				}}}},
			},
		}
		assertAll24Converge(t,
			[4]peerEvent{
				colSet("v1", "c1", "c2"),
				colSet("v2", "c2", "c3"),
				colSet("v3", "c3", "c1"),
				memEv,
			},
			[]any{"c3", "c1", "c2"},
			[]any{"c1", "c2", "c3"},
		)
	})

	t.Run("conflicting_reparent_and_sticky_collection_tombstone_24_perms", func(t *testing.T) {
		assertAll24Converge(t,
			[4]peerEvent{
				colSet("v1", "c1", "c2"),
				colSet("v2", "c2", "c3"),
				colDel("v3", "c2"),
				colSet("v4", "c2", "c1"),
			},
			[]any{"c1", "c2"},
			[]any{"c1", "c2"},
		)
	})

	t.Run("mid_chunk_dirty_A_to_B_to_A_crash_recovery", func(t *testing.T) {
		ctx := context.Background()
		h := openHarness(t)

		// Establish c1 -> c2 (A), acked on both m1 and m2.
		evA := colSet("v1", "c1", "c2")
		require.NoError(t, h.ctrls["c1"].ApplyChange(ctx, evA.ch))
		syncParent(ctx, h, "c1")
		require.Equal(t, []any{"c1", "c2"}, readMemberCols(ctx, h, "m1"))
		require.Equal(t, []any{"c1", "c2"}, readMemberCols(ctx, h, "m2"))

		// Start reparent c1 -> c3 (B): chunk 1 updates m1 and marks dirty["c1"] = true, then crashes before chunk 2 (m2).
		evB := colSet("v2", "c1", "c3")
		require.NoError(t, h.ctrls["c1"].ApplyChange(ctx, evB.ch))
		h.parents["c1"] = "c3"
		_, err := h.coll.UpdateId(ctx, "m1", query.ModifyFunc(func(ar *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
			lops := properties.FinalizeCollections(ar, v, func(id string) string { return h.parents[id] })
			return v, len(lops) > 0, nil
		}))
		require.NoError(t, err)
		require.NoError(t, crdt.MarkCollectionParentDirty(ctx, h.meta, crdt.CollectionParentAck{
			SpaceId: spaceId, CollectionId: "c1", ParentId: "c3",
		}))

		// Before initCollectionParents runs, c1 reverts on disk back to c2 (A), matching acked["c1"] == "c2".
		evRevert := colSet("v3", "c1", "c2")
		require.NoError(t, h.ctrls["c1"].ApplyChange(ctx, evRevert.ch))

		// Simulate initCollectionParents recovery from _meta (acked + dirty) + live collection rows.
		acked, dirty, err := crdt.ReadAckedCollectionParents(ctx, h.meta, spaceId)
		require.NoError(t, err)
		require.Equal(t, "c2", acked["c1"])
		require.True(t, dirty["c1"])

		live := map[string]string{"c1": "c2"}
		h.parents = maps.Clone(live)
		needSet := make(map[string]struct{})
		for cid, lp := range live {
			if acked[cid] != lp {
				needSet[cid] = struct{}{}
			}
		}
		for cid, ap := range acked {
			if live[cid] != ap {
				needSet[cid] = struct{}{}
			}
		}
		for cid := range dirty {
			needSet[cid] = struct{}{}
		}
		for _, cid := range slices.Sorted(maps.Keys(needSet)) {
			refinalize(ctx, h, cid)
		}

		assert.Equal(t, []any{"c1", "c2"}, readMemberCols(ctx, h, "m1"))
		assert.Equal(t, []any{"c1", "c2"}, readMemberCols(ctx, h, "m2"))
		ackedAfter, dirtyAfter, err := crdt.ReadAckedCollectionParents(ctx, h.meta, spaceId)
		require.NoError(t, err)
		assert.Equal(t, "c2", ackedAfter["c1"])
		assert.Empty(t, dirtyAfter)
	})
}
