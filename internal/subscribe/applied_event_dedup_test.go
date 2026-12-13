package subscribe

import (
	"strings"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/schema"
	"github.com/anyproto/any-sync-sdk/space"
)

func newEventSetController(t *testing.T) *crdt.Controller {
	t.Helper()
	db, err := anystore.Open(t.Context(), ":memory:", &anystore.Config{InMemory: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	ctrl, err := crdt.NewController(t.Context(), "obj1", db, crdt.HandlerReg{
		Name:    "chat",
		Handler: crdt.DefaultHandler{},
		Schema: schema.Dataset{Dynamic: true, Fields: []schema.Field{
			{Id: "tags", Schema: schema.Leaf(schema.KindArray), MutableBy: schema.MutableByAnyone},
		}},
	})
	require.NoError(t, err)
	ctrl.SetPostDocFilter(func(string, string) bool { return true })
	return ctrl
}

func eventOpsString(ops []space.EventOp) string {
	var parts []string
	for _, op := range ops {
		p := string(op.Type) + " " + strings.Join(op.Path, ".")
		if op.Payload != nil {
			p += "=" + op.Payload.String()
		}
		parts = append(parts, p)
	}
	return strings.Join(parts, "; ")
}

func TestAppliedEvent_SamePathReportedOnce(t *testing.T) {
	a := &anyenc.Arena{}
	str := a.NewString
	multi := a.NewObject()
	multi.Set("tags", makeDedupArray(a, "a"))
	cases := []struct {
		name string
		recs [][]crdt.Op
		want []string
	}{
		{"two adds on one set", [][]crdt.Op{{
			{Type: crdt.OpAddToSet, Path: []string{"tags"}, Payload: str("a")},
			{Type: crdt.OpAddToSet, Path: []string{"tags"}, Payload: str("b")}}},
			[]string{`$set tags=["a","b"]`}},
		{"add then pull of one element", [][]crdt.Op{{
			{Type: crdt.OpAddToSet, Path: []string{"tags"}, Payload: str("a")},
			{Type: crdt.OpPull, Path: []string{"tags"}, Payload: str("a")}}},
			[]string{`$set tags=[]`}},
		{"two incs", [][]crdt.Op{{
			{Type: crdt.OpInc, Path: []string{"cnt"}, Payload: a.NewNumberInt(1)},
			{Type: crdt.OpInc, Path: []string{"cnt"}, Payload: a.NewNumberInt(2)}}},
			[]string{`$set cnt=3`}},
		{"two paths ending in one key", [][]crdt.Op{{
			{Type: crdt.OpSet, Path: []string{"m", "a"}, Payload: str("1")},
			{Type: crdt.OpSet, Path: []string{"n", "a"}, Payload: str("2")}}},
			[]string{`$set m.a="1"`, `$set n.a="2"`}},
		{"multi then element op on its key", [][]crdt.Op{{
			{Type: crdt.OpSet, Payload: multi},
			{Type: crdt.OpAddToSet, Path: []string{"tags"}, Payload: str("b")}}},
			[]string{`$set ={"tags":["a","b"]}`, `$set tags=["a","b"]`}},
		{"same path on two records", [][]crdt.Op{
			{{Type: crdt.OpAddToSet, Path: []string{"tags"}, Payload: str("a")}},
			{{Type: crdt.OpAddToSet, Path: []string{"tags"}, Payload: str("b")}}},
			nil},
	}
	for _, c := range cases {
		ev := applyForEvent(t, c.recs)
		if c.want == nil {
			require.Len(t, ev.Records, 2)
			require.Equal(t, `$set tags=["a"]`, eventOpsString(ev.Records[0].Ops), c.name)
			require.Equal(t, `$set tags=["b"]`, eventOpsString(ev.Records[1].Ops), c.name)
			continue
		}
		require.Len(t, ev.Records, 1)
		require.Equal(t, strings.Join(c.want, "; "), eventOpsString(ev.Records[0].Ops), c.name)
	}
}

func TestAppliedEvent_OpsMatchPostValue(t *testing.T) {
	a := &anyenc.Arena{}
	str := a.NewString
	for i, ops := range [][]crdt.Op{
		{{Type: crdt.OpSet, Path: []string{"m", "a"}, Payload: str("1")}, {Type: crdt.OpSet, Path: []string{"m"}, Payload: a.NewObject()}, {Type: crdt.OpSet, Path: []string{"m", "a"}, Payload: str("2")}},
		{{Type: crdt.OpSet, Path: []string{"title"}, Payload: str("x")}, {Type: crdt.OpUnset, Path: []string{"title"}}},
		{{Type: crdt.OpUnset, Path: []string{"tags"}}, {Type: crdt.OpAddToSet, Path: []string{"tags"}, Payload: str("a")}, {Type: crdt.OpPull, Path: []string{"tags"}, Payload: str("b")}},
		{{Type: crdt.OpAddToSet, Path: []string{"tags"}, Payload: str("a")}, {Type: crdt.OpUnset, Path: []string{"tags"}}, {Type: crdt.OpAddToSet, Path: []string{"tags"}, Payload: str("b")}},
	} {
		ctrl, ev := applyForEventCtrl(t, [][]crdt.Op{ops})
		post := ctrl.Get(t.Context(), "chat", "r1")
		seen := map[string]bool{}
		for _, op := range ev.Records[0].Ops {
			if len(op.Path) == 0 {
				continue
			}
			k := strings.Join(op.Path, ".")
			require.False(t, seen[k], "case %d: %s reported twice", i, k)
			seen[k] = true
			want := post.Get(op.Path...)
			if want == nil {
				require.Equal(t, crdt.OpUnset, op.Type, "case %d: %s", i, k)
				continue
			}
			require.Equal(t, crdt.OpSet, op.Type, "case %d: %s", i, k)
			require.Equal(t, want.String(), op.Payload.String(), "case %d: %s", i, k)
		}
	}
}

func applyForEvent(t *testing.T, recs [][]crdt.Op) Event {
	_, ev := applyForEventCtrl(t, recs)
	return ev
}

func applyForEventCtrl(t *testing.T, recs [][]crdt.Op) (*crdt.Controller, Event) {
	t.Helper()
	ctrl := newEventSetController(t)
	ch := crdt.Change{SpaceId: "s", ObjectId: "obj1", Dataset: "chat", VersionId: "v2", DataVersion: "v1"}
	for i, ops := range recs {
		ch.Records = append(ch.Records, crdt.RecordChange{Id: "r" + string(rune('1'+i)), Upsert: true, Ops: ops})
	}
	res, err := ctrl.ApplyChangeWithResult(t.Context(), ch)
	require.NoError(t, err)
	return ctrl, BuildAppliedEvent(&ch, res.Records, nil)
}

func makeDedupArray(a *anyenc.Arena, items ...string) *anyenc.Value {
	arr := a.NewArray()
	for i, it := range items {
		arr.SetArrayItem(i, a.NewString(it))
	}
	return arr
}

func TestAppliedEvent_EmptyPathOpsNotMerged(t *testing.T) {
	a := &anyenc.Arena{}
	post := a.NewObject()
	post.Set("title", a.NewString("t"))
	recs := []crdt.AppliedRecord{{Id: "r1", Wrote: true, PostDoc: post, LandedOps: []crdt.LandedOp{
		{Type: crdt.OpSet}, {Type: crdt.OpSet}, {Type: crdt.OpSet, Path: []string{"title"}}, {Type: crdt.OpSet, Path: []string{"title"}},
	}}}
	ev := BuildAppliedEvent(&crdt.Change{ObjectId: "obj1", Dataset: "chat", VersionId: "v1"}, recs, nil)
	require.Len(t, ev.Records, 1)
	require.Len(t, ev.Records[0].Ops, 3)
}

func TestAppliedEvent_MultiAfterElementOpKeepsKey(t *testing.T) {
	a := &anyenc.Arena{}
	multi := a.NewObject()
	multi.Set("tags", makeDedupArray(a, "a"))
	ev := applyForEvent(t, [][]crdt.Op{{
		{Type: crdt.OpAddToSet, Path: []string{"tags"}, Payload: a.NewString("b")},
		{Type: crdt.OpSet, Payload: multi},
	}})
	require.Len(t, ev.Records, 1)
	require.Equal(t, `$set tags=["a"]; $set ={"tags":["a"]}`, eventOpsString(ev.Records[0].Ops))
}

func TestEngine_SnapshotGate(t *testing.T) {
	openAt := func(t *testing.T, obj string, rowSeq, cfgSeq uint64) (*Engine, *Sub, *anyenc.Arena) {
		eng := New("test")
		t.Cleanup(func() { _ = eng.Close() })
		arena := newArena()
		r := makeRow(arena, obj, 1, map[string]any{"name": "init"})
		if rowSeq > 0 {
			r.d.Set("_applySeq", arena.NewNumberInt(int(rowSeq)))
		}
		cfg := SubConfig{
			Scope:      Scope{ObjectId: obj, Dataset: ObjectsDataset},
			MailboxCap: minMailboxCap, DriftBudget: defaultDriftBudgetPercent,
		}
		if cfgSeq > 0 {
			cfg.SnapshotSeq = &cfgSeq
		}
		sub, err := eng.Subscribe(cfg, snapshotFromRows([]row{r}))
		require.NoError(t, err)
		t.Cleanup(func() { _ = sub.Close() })
		return eng, sub, arena
	}

	sendPass := func(eng *Engine, arena *anyenc.Arena, obj string, seq uint64, name string) {
		doc := makeRow(arena, obj, 1, map[string]any{"name": name}).d
		eng.OnApplyLazy(EventScope{Dataset: ObjectsDataset, ObjectId: obj}, func() (Event, PostValueFn) {
			return Event{
				SpaceId: "test", ObjectId: obj, Dataset: ObjectsDataset, ApplySeq: seq,
				Records: []EventRecord{{Id: obj, Ops: []space.EventOp{{Type: crdt.OpSet, Path: []string{"name"}}}}},
			}, func(int) (*anyenc.Value, error) { return doc, nil }
		})
	}

	t.Run("row_seq_drops_older_and_equal_pass", func(t *testing.T) {
		eng, sub, arena := openAt(t, "o1", 10, 0)
		sendPass(eng, arena, "o1", 9, "stale")
		waitNone(t, sub)
		sendPass(eng, arena, "o1", 10, "at-snapshot")
		waitNone(t, sub)
		sendPass(eng, arena, "o1", 11, "fresh")
		ev, err := waitOne(t, sub)
		require.NoError(t, err)
		require.Len(t, ev.Updated, 1)
		require.Equal(t, "fresh", string(ev.Updated[0].Doc.GetStringBytes("name")))
	})

	t.Run("config_seq_drops_older_and_equal_pass", func(t *testing.T) {
		eng, sub, arena := openAt(t, "o1", 0, 10)
		sendPass(eng, arena, "o1", 9, "stale")
		waitNone(t, sub)
		sendPass(eng, arena, "o1", 10, "at-snapshot")
		waitNone(t, sub)
		sendPass(eng, arena, "o1", 11, "fresh")
		ev, err := waitOne(t, sub)
		require.NoError(t, err)
		require.Len(t, ev.Updated, 1)
		require.Equal(t, "fresh", string(ev.Updated[0].Doc.GetStringBytes("name")))
	})

	t.Run("delete_below_snapshot_delivered", func(t *testing.T) {
		eng, sub, _ := openAt(t, "o1", 0, 10)
		eng.NotifyDelete(DeleteNotice{SpaceId: "test", Dataset: ObjectsDataset, ObjectId: "o1", ApplySeq: 9})
		ev, err := waitOne(t, sub)
		require.NoError(t, err)
		require.Equal(t, []string{"o1"}, removedIdsOf(ev.Removed))
	})

	t.Run("pass_above_snapshot_delivered_after_newer_write", func(t *testing.T) {
		eng, sub, arena := openAt(t, "o1", 5, 0)
		docWrite := makeRow(arena, "o1", 1, map[string]any{"name": "after"}).d
		eng.OnApply(Event{
			SpaceId: "test", ObjectId: "o1", Dataset: ObjectsDataset, VersionId: "v2", ApplySeq: 12,
			Records: []EventRecord{{Id: "o1", Ops: []space.EventOp{{Type: crdt.OpSet, Path: []string{"name"}}}}},
		}, func(int) (*anyenc.Value, error) { return docWrite, nil })
		ev1, err := waitOne(t, sub)
		require.NoError(t, err)
		require.Equal(t, uint64(12), ev1.ApplySeq)

		// Pass event at seq=10 (> snapSeq=5) still delivers so ops-only mirrors receive any.collections.
		sendPass(eng, arena, "o1", 10, "after")
		ev2, err := waitOne(t, sub)
		require.NoError(t, err)
		require.Equal(t, uint64(10), ev2.ApplySeq)
	})
}
