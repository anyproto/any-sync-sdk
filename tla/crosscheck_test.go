package tla_test

import (
	"context"
	"path/filepath"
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

// Reproduces TLC counterexample #1 (NestedLWW / DeepNestedLWW):
// v1: $unset a  vs  v3: $unset a.y
// Order [v0, v1, v3] leaves `a` absent; order [v0, v3, v1] materializes `a: {}`.
func TestTLC_BroadUnsetVsNewerLeafUnset(t *testing.T) {
	arena := &anyenc.Arena{}
	create := makeChange("v0", true, 1, nil, crdt.Op{
		Type: crdt.OpSet, Path: []string{"other"}, Payload: arena.NewString("init"),
	})
	unsetA := makeChange("v1", false, 2, nil, crdt.Op{
		Type: crdt.OpUnset, Path: []string{"a"},
	})
	unsetAY := makeChange("v3", false, 3, nil, crdt.Op{
		Type: crdt.OpUnset, Path: []string{"a", "y"},
	})

	rec13 := applyAll(t, create, unsetA, unsetAY)
	rec31 := applyAll(t, create, unsetAY, unsetA)

	t.Logf("order [v1,v3] a = %v", rec13.Get("a"))
	t.Logf("order [v3,v1] a = %v", rec31.Get("a"))
	assert.Nil(t, rec13.Get("a"), "order [v1,v3] leaves a absent")
	assert.NotNil(t, rec31.Get("a"), "order [v3,v1] materializes empty object {}")
	assert.Equal(t, anyenc.TypeObject, rec31.Get("a").Type())
}

// Reproduces TLC counterexample #2 (NestedLWW NoBroadUnset):
// v1: $set a = "s1" (scalar)  vs  v3: $unset a.y
// Order [v0, v1, v3] keeps `a = "s1"`; order [v0, v3, v1] produces `a = {}`.
func TestTLC_BroadScalarSetVsNewerLeafUnset(t *testing.T) {
	arena := &anyenc.Arena{}
	create := makeChange("v0", true, 1, nil, crdt.Op{
		Type: crdt.OpSet, Path: []string{"other"}, Payload: arena.NewString("init"),
	})
	setA := makeChange("v1", false, 2, nil, crdt.Op{
		Type: crdt.OpSet, Path: []string{"a"}, Payload: arena.NewString("s1"),
	})
	unsetAY := makeChange("v3", false, 3, nil, crdt.Op{
		Type: crdt.OpUnset, Path: []string{"a", "y"},
	})

	rec13 := applyAll(t, create, setA, unsetAY)
	rec31 := applyAll(t, create, unsetAY, setA)

	t.Logf("order [v1,v3] a = %v", rec13.Get("a"))
	t.Logf("order [v3,v1] a = %v", rec31.Get("a"))
	assert.Equal(t, anyenc.TypeString, rec13.Get("a").Type())
	assert.Equal(t, "s1", string(rec13.Get("a").GetStringBytes()))
	assert.Equal(t, anyenc.TypeObject, rec31.Get("a").Type())
}

// Reproduces TLC counterexample #3 (Lifecycle):
// Concurrent deletes at v1 and v2 produce different _ver.id, _ver.*, _deletedAt, _traces.
func TestTLC_ConcurrentDeletesDivergeMetadata(t *testing.T) {
	del1 := makeChange("v1", false, 100, []string{"t1"}, crdt.Op{Type: crdt.OpDelete})
	del2 := makeChange("v2", false, 200, []string{"t2"}, crdt.Op{Type: crdt.OpDelete})

	rec12 := applyAll(t, del1, del2)
	rec21 := applyAll(t, del2, del1)

	t.Logf("order [v1,v2] _ver = %s", rec12.Get("_ver").String())
	t.Logf("order [v2,v1] _ver = %s", rec21.Get("_ver").String())
	assert.Equal(t, crdt.VersionId("v1"), crdt.GetRecordVersion(rec12, "a"))
	assert.Equal(t, crdt.VersionId("v2"), crdt.GetRecordVersion(rec21, "a"))
	assert.Equal(t, "v1", string(rec12.Get("_ver", "id").GetStringBytes()))
	assert.Equal(t, "v2", string(rec21.Get("_ver", "id").GetStringBytes()))
}

// Reproduces TLC counterexample #4 (Lifecycle InvIdempotent):
// Applying an older upsert-delete onto a live record, then replaying that same delete,
// mutates _ver.id on the second apply (not idempotent).
func TestTLC_UpsertDeleteReplayNotIdempotent(t *testing.T) {
	arena := &anyenc.Arena{}
	ctx := context.Background()
	c := newController(t)

	upsertSet := makeChange("v3", true, 300, []string{"t3"}, crdt.Op{
		Type: crdt.OpSet, Path: []string{"a"}, Payload: arena.NewString("s2"),
	})
	upsertDel := makeChange("v2", true, 200, nil, crdt.Op{Type: crdt.OpDelete})

	require.NoError(t, c.ApplyChange(ctx, upsertSet))
	require.NoError(t, c.ApplyChange(ctx, upsertDel))
	afterFirst := string(c.Get(ctx, testDS, "r1").Get("_ver", "id").GetStringBytes())

	// Replay the exact same delete change.
	require.NoError(t, c.ApplyChange(ctx, upsertDel))
	afterReplay := string(c.Get(ctx, testDS, "r1").Get("_ver", "id").GetStringBytes())

	t.Logf("_ver.id after first apply = %q, after replay = %q", afterFirst, afterReplay)
	assert.Equal(t, "v3", afterFirst)
	assert.Equal(t, "v2", afterReplay)
}

// Reproduces TLC counterexample #5 (CRDTDAG):
// Concurrent $set (v3) and $addToSet (v4 > v3) on the same field diverge.
// Order [v1, v3, v4] -> ["t1", "t2"]; order [v1, v4, v3] -> ["t1"].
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

	t.Logf("order [v1,v3,v4] tags = %s", rec34.Get("tags").String())
	t.Logf("order [v1,v4,v3] tags = %s", rec43.Get("tags").String())
	arr34, _ := rec34.Get("tags").Array()
	arr43, _ := rec43.Get("tags").Array()
	assert.Len(t, arr34, 2)
	assert.Len(t, arr43, 1)
}

// Reproduces TLC counterexample #6 (CRDTDAG InvIdempotent):
// Replaying an already-applied $inc change double-counts because $inc does not update _ver.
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

	// Replay the exact same $inc change (as in restore/re-apply).
	require.NoError(t, c.ApplyChange(ctx, inc))
	second := c.Get(ctx, testDS, "r1").Get("c").GetFloat64()

	t.Logf("c after first apply = %v, after replay = %v", first, second)
	assert.Equal(t, float64(1), first)
	assert.Equal(t, float64(2), second)
}
