package tla_test

import (
	"context"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/schema"
)

const (
	testDS          = "blocks"
	testDataVersion = "test-v1"
)

func newController(t *testing.T) *crdt.Controller {
	t.Helper()
	ctx := context.Background()
	db, err := anystore.Open(ctx, ":memory:", &anystore.Config{InMemory: true})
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

	assert.Equal(t, []any{"t1", "t2"}, anyencToGo(rec34.Get("tags")))
	assert.Equal(t, []any{"t1"}, anyencToGo(rec43.Get("tags")))
}

func openDeclaredSetController(t *testing.T) (*crdt.Controller, func()) {
	t.Helper()
	ctx := context.Background()
	db, err := anystore.Open(ctx, ":memory:", &anystore.Config{InMemory: true})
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

// Declared-set histories on the shape of OrderedSetCheck4.tla and NestedSetCheck.tla,
// in every delivery order and with replays.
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
		assert.Equal(t, map[string]any{"v1": []any{"t1"}, "v2": []any{"t2"}, "v3": []any{"t3"}, "v4": []any{"t4"}}, anyencToGo(rec.Get("_traces")))
	})

	t.Run("intra_change_mixes_and_unset_vs_pull", func(t *testing.T) {
		rec := assertDeclaredSetConverges(t,
			chg("v1", []string{"t1"}, crdt.Op{Type: crdt.OpUnset, Path: []string{"tags"}}),
			chg("v2", []string{"t2"},
				crdt.Op{Type: crdt.OpPull, Path: []string{"tags"}, Payload: a.NewString("a")},
				crdt.Op{Type: crdt.OpAddToSet, Path: []string{"tags"}, Payload: a.NewString("a")},
			),
			chg("v3", []string{"t3"}, crdt.Op{Type: crdt.OpPull, Path: []string{"tags"}, Payload: a.NewString("b")}),
			chg("v4", []string{"t4"}, crdt.Op{Type: crdt.OpAddToSet, Path: []string{"tags"}, Payload: a.NewString("b")}),
		)
		assert.Equal(t, []any{"a", "b"}, anyencToGo(rec.Get("tags")))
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

	t.Run("own_change_set_wins_and_out_of_order_adds_sort", func(t *testing.T) {
		rec := assertDeclaredSetConverges(t,
			chg("v1", nil,
				crdt.Op{Type: crdt.OpAddToSet, Path: []string{"tags"}, Payload: a.NewString("c")},
				crdt.Op{Type: crdt.OpSet, Path: []string{"tags"}, Payload: strArr("c")},
				crdt.Op{Type: crdt.OpSet, Path: []string{"tags"}, Payload: strArr("b", "a")},
			),
			chg("v2", nil, crdt.Op{Type: crdt.OpAddToSet, Path: []string{"tags"}, Payload: a.NewString("e")}),
			chg("v3", nil, crdt.Op{Type: crdt.OpAddToSet, Path: []string{"tags"}, Payload: a.NewString("d")}),
		)
		assert.Equal(t, []any{"b", "a", "e", "d"}, anyencToGo(rec.Get("tags")))
	})

	t.Run("ancestor_replace_after_set_in_one_change", func(t *testing.T) {
		rec := assertDeclaredSetConverges(t,
			chg("v1", nil,
				crdt.Op{Type: crdt.OpSet, Path: []string{"meta", "tags"}, Payload: strArr("b", "a")},
				crdt.Op{Type: crdt.OpSet, Path: []string{"meta"}, Payload: a.NewObject()},
			),
			chg("v2", nil, crdt.Op{Type: crdt.OpAddToSet, Path: []string{"meta", "tags"}, Payload: a.NewString("a")}),
		)
		assert.Equal(t, map[string]any{"tags": []any{"a"}}, anyencToGo(rec.Get("meta")))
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

// InvAckSettled of NestedCollectionsChunkedCrash on the real _meta row: the ack that ends a
// pass clears the dirty mark, also when the acked parent stays the same.
func TestTLC_CollectionParentAckClearsDirty(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, ":memory:", &anystore.Config{InMemory: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	meta, err := db.Collection(ctx, crdt.MetaCollectionName)
	require.NoError(t, err)
	ack := crdt.CollectionParentAck{SpaceId: "sp1", CollectionId: "c1", ParentId: "c2"}

	_, err = crdt.AckCollectionParent(ctx, meta, ack)
	require.NoError(t, err)
	require.NoError(t, crdt.MarkCollectionParentDirty(ctx, meta, crdt.CollectionParentAck{SpaceId: "sp1", CollectionId: "c1", ParentId: "c3"}))
	acked, dirty, err := crdt.ReadAckedCollectionParents(ctx, meta, "sp1")
	require.NoError(t, err)
	require.Equal(t, "c2", acked["c1"], "a dirty mark must keep the last acked parent")
	require.True(t, dirty["c1"])

	_, err = crdt.AckCollectionParent(ctx, meta, ack)
	require.NoError(t, err)
	acked, dirty, err = crdt.ReadAckedCollectionParents(ctx, meta, "sp1")
	require.NoError(t, err)
	assert.Equal(t, "c2", acked["c1"])
	assert.Empty(t, dirty)
}
