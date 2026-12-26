package subscribe

import (
	"errors"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/schema"
	"github.com/anyproto/any-sync-sdk/space"
)

func newTestSubController(t *testing.T) *crdt.Controller {
	t.Helper()
	db, err := anystore.Open(t.Context(), ":memory:", &anystore.Config{InMemory: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	ctrl, err := crdt.NewController(t.Context(), "obj1", db, crdt.HandlerReg{
		Name:    "chat",
		Handler: crdt.DefaultHandler{},
		Schema:  schema.Dataset{Dynamic: true},
	})
	require.NoError(t, err)
	return ctrl
}

// A delete the handler refused leaves the record live: the event keeps
// its slot with no id, and a subscription keeps holding it. Later
// records still read their own post values, and a delete that landed in
// the same change still removes its record.
func TestBuildEvent_RejectedDeleteKeepsRecord(t *testing.T) {
	eng := New("test")
	defer eng.Close()
	arena := newArena()
	kept, edited, gone := makeRow(arena, "kept", 1, nil), makeRow(arena, "edited", 2, nil), makeRow(arena, "gone", 3, nil)
	sub := subscribeSorted(t, eng, Scope{ObjectId: "obj1", Dataset: "chat"}, nil, 5, []row{kept, edited, gone})

	del := []crdt.Op{{Type: crdt.OpDelete}}
	setTitle := arena.NewObject()
	setTitle.Set("title", arena.NewString("new"))
	ch := &crdt.Change{
		SpaceId: "test", ObjectId: "obj1", Dataset: "chat", VersionId: "v1",
		Records: []crdt.RecordChange{
			{Id: "kept", Ops: del},
			{Id: "edited", Ops: []crdt.Op{{Type: crdt.OpSet, Payload: setTitle}}},
			{Id: "gone", Ops: del},
		},
	}
	rejections := []crdt.OpRejection{{RecordIndex: 0, OpIndex: -1, RecordId: "kept", Err: errors.New("not the author")}}
	editedPost := makeRow(arena, "edited", 2, map[string]any{"title": "new"}).d
	post := []*anyenc.Value{kept.d, editedPost, nil}
	postValue := func(i int) (*anyenc.Value, error) { return post[i], nil }

	ev := BuildEvent(ch, []string{"kept", "edited", "gone"}, nil, rejections, postValue)
	require.Len(t, ev.Records, 3)
	assert.Empty(t, ev.Records[0].Id, "the refused delete keeps its slot without an id")
	assert.Equal(t, "edited", ev.Records[1].Id)
	assert.Equal(t, EventRecord{Id: "gone", Deleted: true}, ev.Records[2])

	eng.OnApply(ev, postValue)
	got, err := waitOne(t, sub)
	require.NoError(t, err)
	assert.Equal(t, []space.RemovedRecord{{Id: "gone", Reason: space.RemoveDeleted}}, got.Removed)
	require.Len(t, got.Updated, 1)
	assert.Equal(t, "edited", got.Updated[0].Id)
	assert.Equal(t, "new", got.Updated[0].Doc.GetString("title"), "the edited record carries its own post value")
}

func TestOnApplyLazy_SkipsUnmatchedScopesAndFencesConcurrentSubscribe(t *testing.T) {
	eng := New("test")
	defer eng.Close()
	arena := newArena()

	// Subscribe only to ("watcher-obj", "bundles"), matching the per-space index watcher.
	_ = subscribeSorted(t, eng, Scope{ObjectId: "watcher-obj", Dataset: "bundles"}, nil, 0, nil)
	require.True(t, eng.HasSubscribers())
	assert.False(t, eng.MayMatch("chat", "obj1"))
	assert.False(t, eng.MayMatch(ObjectsDataset, "obj1"))
	assert.True(t, eng.MayMatch("bundles", "watcher-obj"))

	buildCalls := 0
	eng.OnApplyLazy(EventScope{Dataset: "chat", ObjectId: "obj1"}, func() (Event, PostValueFn) {
		buildCalls++
		return Event{}, nil
	})
	assert.Equal(t, 0, buildCalls, "unmatched scope must never invoke lazy event builder")

	// During an active Subscribe snapshot, MayMatch returns true so concurrent writers capture PostDoc.
	sawMayMatch := false
	sub, err := eng.Subscribe(SubConfig{Scope: Scope{ObjectId: "obj1", Dataset: "chat"}}, func(yield func(string, *anyenc.Value)) error {
		sawMayMatch = eng.MayMatch("chat", "obj1")
		yield("r1", makeRow(arena, "r1", 1, map[string]any{"title": "init"}).d)
		return nil
	})
	require.NoError(t, err)
	assert.True(t, sawMayMatch)
	assert.True(t, eng.MayMatch("chat", "obj1"))

	post := makeRow(arena, "r1", 1, map[string]any{"title": "next"}).d
	eng.OnApplyLazy(EventScope{Dataset: "chat", ObjectId: "obj1"}, func() (Event, PostValueFn) {
		buildCalls++
		records := []crdt.AppliedRecord{{
			Id:        "r1",
			Wrote:     true,
			LandedOps: []crdt.LandedOp{{Type: crdt.OpSet, Path: []string{"title"}}},
			PostDoc:   post,
		}}
		ch := &crdt.Change{SpaceId: "test", ObjectId: "obj1", Dataset: "chat", VersionId: "v2"}
		return BuildAppliedEvent(ch, records, nil), func(int) (*anyenc.Value, error) { return post, nil }
	})
	assert.Equal(t, 1, buildCalls)
	got, err := waitOne(t, sub)
	require.NoError(t, err)
	require.Len(t, got.Updated, 1)
	assert.Equal(t, "next", got.Updated[0].Doc.GetString("title"))

	require.NoError(t, sub.Close())
	assert.False(t, eng.MayMatch("chat", "obj1"))
}

// The post value decides a record's ops even when the apply captured a row.
func TestBuildAppliedEvent_PostValueOverridesCapturedRow(t *testing.T) {
	arena := newArena()
	captured := makeRow(arena, "r1", 1, map[string]any{"title": "captured"}).d
	current := makeRow(arena, "r1", 1, map[string]any{"title": "current"}).d
	records := []crdt.AppliedRecord{
		{Id: "r1", Wrote: true, PostDoc: captured, LandedOps: []crdt.LandedOp{{Type: crdt.OpSet, Path: []string{"title"}}}},
		{Id: "r2", Wrote: true, PostDoc: captured, LandedOps: []crdt.LandedOp{{Type: crdt.OpSet, Path: []string{"title"}}}},
		{Id: "r3", Wrote: true, PostDoc: captured, LandedOps: []crdt.LandedOp{{Type: crdt.OpSet, Path: []string{"title"}}}},
	}
	ch := &crdt.Change{SpaceId: "test", ObjectId: "obj1", Dataset: "chat", VersionId: "v2"}

	ev := BuildAppliedEvent(ch, records, func(i int) (*anyenc.Value, error) {
		switch i {
		case 0:
			return current, nil
		case 1:
			return nil, errors.New("read failed")
		default:
			return nil, nil
		}
	})
	require.Len(t, ev.Records, 3)
	require.Len(t, ev.Records[0].Ops, 1)
	assert.Equal(t, "current", string(ev.Records[0].Ops[0].Payload.GetStringBytes()))
	assert.True(t, ev.Records[1].Unreadable)
	assert.Empty(t, ev.Records[1].Ops)
	require.Len(t, ev.Records[2].Ops, 1)
	assert.Equal(t, crdt.OpUnset, ev.Records[2].Ops[0].Type, "a row that is gone projects no value")

	ev = BuildAppliedEvent(ch, records[:1], nil)
	require.Len(t, ev.Records[0].Ops, 1)
	assert.Equal(t, "captured", string(ev.Records[0].Ops[0].Payload.GetStringBytes()), "no post value: the captured row")
}

func TestBuildAppliedEvent_ProjectsOnlyLandedAndSkipsStickyTombstoneLookup(t *testing.T) {
	ctx := t.Context()
	ctrl := newTestSubController(t)
	arena := newArena()

	// Seed r1 with meta.keep="v9" and r2 as a sticky tombstone.
	require.NoError(t, ctrl.ApplyChange(ctx, crdt.Change{
		ObjectId: "obj1", Dataset: "chat", VersionId: "v9", DataVersion: "v1",
		Records: []crdt.RecordChange{
			{Id: "r1", Upsert: true, Ops: []crdt.Op{
				{Type: crdt.OpSet, Path: []string{"meta", "keep"}, Payload: arena.NewString("survives")},
				{Type: crdt.OpSet, Path: []string{"meta", "old"}, Payload: arena.NewString("stale")},
			}},
			{Id: "r2", Ops: []crdt.Op{{Type: crdt.OpDelete}}},
		},
	}))
	// Lower meta.old to v1 on r3 to test partial mergeReplace on $unset and multi-field $set.
	require.NoError(t, ctrl.ApplyChange(ctx, crdt.Change{
		ObjectId: "obj1", Dataset: "chat", VersionId: "v1", DataVersion: "v1",
		Records: []crdt.RecordChange{{
			Id: "r3", Upsert: true, Ops: []crdt.Op{
				{Type: crdt.OpSet, Path: []string{"meta", "old"}, Payload: arena.NewString("drop")},
			},
		}},
	}))
	require.NoError(t, ctrl.ApplyChange(ctx, crdt.Change{
		ObjectId: "obj1", Dataset: "chat", VersionId: "v9", DataVersion: "v1",
		Records: []crdt.RecordChange{{
			Id: "r3", Ops: []crdt.Op{
				{Type: crdt.OpSet, Path: []string{"meta", "keep"}, Payload: arena.NewString("winner")},
			},
		}},
	}))

	ctrl.SetPostDocFilter(func(string, string) bool { return true })

	// Change at v5:
	// - r1: multi-field $set where meta.keep loses to v9 and title wins
	// - r2: upsert on sticky tombstone (must be absorbed with 0 postValue calls)
	// - r3: broad $unset ["meta"] at v5 (partial mergeReplace: meta.old removed, meta.keep="winner" survives)
	multi := arena.NewObject()
	multi.Set("meta.keep", arena.NewString("loser"))
	multi.Set("title", arena.NewString("landed"))
	ch := crdt.Change{
		SpaceId: "test", ObjectId: "obj1", Dataset: "chat", VersionId: "v5", DataVersion: "v1",
		Records: []crdt.RecordChange{
			{Id: "r1", Ops: []crdt.Op{{Type: crdt.OpSet, Payload: multi}}},
			{Id: "r2", Upsert: true, Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"title"}, Payload: arena.NewString("ghost")}}},
			{Id: "r3", Ops: []crdt.Op{{Type: crdt.OpUnset, Path: []string{"meta"}}}},
		},
	}
	res, err := ctrl.ApplyChangeWithResult(ctx, ch)
	require.NoError(t, err)

	var lookups []int
	ev := BuildAppliedEvent(&ch, res.Records, func(i int) (*anyenc.Value, error) {
		lookups = append(lookups, i)
		return res.Records[i].PostDoc, nil
	})
	assert.Equal(t, []int{0, 2}, lookups, "the sticky tombstone is not looked up")
	require.Len(t, ev.Records, 3)

	// r1: multi-field $set contains ONLY "title", NOT gated-out "meta.keep".
	require.Len(t, ev.Records[0].Ops, 1)
	assert.Empty(t, ev.Records[0].Ops[0].Path)
	assert.Equal(t, "landed", ev.Records[0].Ops[0].Payload.GetString("title"))
	assert.Nil(t, ev.Records[0].Ops[0].Payload.Get("meta.keep"))

	// r2: sticky tombstone slot stays empty.
	assert.Empty(t, ev.Records[1].Id)
	assert.False(t, ev.Records[1].Deleted)

	// r3: broad $unset ["meta"] partially merged -> projected as $set ["meta"] = {"keep": "winner"}.
	require.Len(t, ev.Records[2].Ops, 1)
	assert.Equal(t, crdt.OpSet, ev.Records[2].Ops[0].Type)
	assert.Equal(t, []string{"meta"}, ev.Records[2].Ops[0].Path)
	assert.Equal(t, "winner", ev.Records[2].Ops[0].Payload.GetString("keep"))
	assert.Nil(t, ev.Records[2].Ops[0].Payload.Get("old"))
}
