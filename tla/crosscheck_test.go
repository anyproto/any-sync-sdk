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

func assertEmptyObj(t *testing.T, v *anyenc.Value, msg string) {
	t.Helper()
	require.NotNil(t, v, msg)
	assert.Equal(t, anyenc.TypeObject, v.Type(), msg)
	assert.Equal(t, "{}", v.String(), msg)
}

// Finding #1 (FIXED — materialize rule):
// v1: $unset a  vs  v3: $unset a.y (plus 3-op variant with v2: $set a.y = 7).
// Every delivery order converges to `a: {}`.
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

	rec13 := applyAll(t, create, unsetA, unsetAY)
	rec31 := applyAll(t, create, unsetAY, unsetA)
	assertEmptyObj(t, rec13.Get("a"), "order [v1,v3]")
	assertEmptyObj(t, rec31.Get("a"), "order [v3,v1]")

	rec123 := applyAll(t, create, unsetA, setAY, unsetAY)
	rec132 := applyAll(t, create, unsetA, unsetAY, setAY)
	assertEmptyObj(t, rec123.Get("a"), "order [v1,v2,v3]")
	assertEmptyObj(t, rec132.Get("a"), "order [v1,v3,v2]")
}

// Finding #2 (FIXED — materialize rule):
// v1: $set a = "s1" (scalar)  vs  v3: $unset a.y (plus 3-op variant with v2: $set a.y = 7).
// Every delivery order converges to `a: {}`.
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

	rec13 := applyAll(t, create, setA, unsetAY)
	rec31 := applyAll(t, create, unsetAY, setA)
	assertEmptyObj(t, rec13.Get("a"), "order [v1,v3]")
	assertEmptyObj(t, rec31.Get("a"), "order [v3,v1]")

	rec123 := applyAll(t, create, setA, setAY, unsetAY)
	rec132 := applyAll(t, create, setA, unsetAY, setAY)
	assertEmptyObj(t, rec123.Get("a"), "order [v1,v2,v3]")
	assertEmptyObj(t, rec132.Get("a"), "order [v1,v3,v2]")
}

// Finding #4 + blind-delete-vs-create (FIXED — newTombstone _ver.id min-rule):
// An older delete (upsert or non-upsert) landing on a newer live record sets
// _ver.id = min(existing _ver.id, delete version), matching the reverse order
// and keeping replay idempotent.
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
			afterFirst := string(c.Get(ctx, testDS, "r1").Get("_ver", "id").GetStringBytes())

			// Replay the exact same delete change.
			require.NoError(t, c.ApplyChange(ctx, del))
			afterReplay := string(c.Get(ctx, testDS, "r1").Get("_ver", "id").GetStringBytes())

			// Reverse delivery order: delete first, upsert second.
			rev := applyAll(t, del, upsertSet)
			revId := string(rev.Get("_ver", "id").GetStringBytes())

			assert.Equal(t, "v2", afterFirst, "first apply must lower _ver.id via min rule")
			assert.Equal(t, "v2", afterReplay, "replay must be idempotent")
			assert.Equal(t, "v2", revId, "reverse delivery order must converge to the same _ver.id")
		})
	}
}

// Finding #3 (DOCUMENTED, not fixed):
// Concurrent deletes at v1 and v2: first delivered delete wins tombstone metadata
// (_ver.*, _deletedAt, _traces, and _ver.id when both delete an absent record).
func TestTLC_ConcurrentDeletesDivergeMetadata(t *testing.T) {
	del1 := makeChange("v1", false, 100, []string{"t1"}, crdt.Op{Type: crdt.OpDelete})
	del2 := makeChange("v2", false, 200, []string{"t2"}, crdt.Op{Type: crdt.OpDelete})

	rec12 := applyAll(t, del1, del2)
	rec21 := applyAll(t, del2, del1)

	assert.Equal(t, crdt.VersionId("v1"), crdt.GetRecordVersion(rec12, "a"))
	assert.Equal(t, crdt.VersionId("v2"), crdt.GetRecordVersion(rec21, "a"))
	assert.Equal(t, "v1", string(rec12.Get("_ver", "id").GetStringBytes()))
	assert.Equal(t, "v2", string(rec21.Get("_ver", "id").GetStringBytes()))
}

// Finding #5 (DOCUMENTED, spec-only):
// Concurrent $set (v3) and $addToSet (v4 > v3) on the same field diverge:
// a field is either a set ($addToSet/$pull) or settable ($set), never both concurrently.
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

// Finding #6 (DOCUMENTED, ignored in this round):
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

	require.NoError(t, c.ApplyChange(ctx, inc))
	second := c.Get(ctx, testDS, "r1").Get("c").GetFloat64()

	assert.Equal(t, float64(1), first)
	assert.Equal(t, float64(2), second)
}
