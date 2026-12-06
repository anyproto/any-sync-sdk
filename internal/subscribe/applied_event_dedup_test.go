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

func TestEngine_OutOfOrderAndPreSnapshotSyntheticPassEventsIgnored(t *testing.T) {
	eng := New("spaceA")
	defer eng.Close()
	a := &anyenc.Arena{}
	mkDoc := func(name string, seq int) *anyenc.Value {
		d := a.NewObject()
		d.Set("id", a.NewString("o1"))
		d.Set("_applySeq", a.NewNumberInt(seq))
		anyObj := a.NewObject()
		anyObj.Set("name", a.NewString(name))
		d.Set("any", anyObj)
		return d
	}

	sub1, err := eng.Subscribe(SubConfig{Scope: Scope{ObjectId: "o1", Dataset: ObjectsDataset}}, func(yield func(string, *anyenc.Value)) error {
		yield("o1", mkDoc("init", 5))
		return nil
	})
	require.NoError(t, err)

	// Deliver newer real write (ApplySeq=12, VersionId="v2") first.
	docAfter := mkDoc("after", 12)
	eng.OnApply(Event{
		SpaceId: "spaceA", Dataset: ObjectsDataset, ObjectId: "o1",
		VersionId: "v2", ApplySeq: 12,
		Records: []EventRecord{{Id: "o1", Ops: []space.EventOp{{Type: crdt.OpSet, Path: []string{"any", "name"}, Payload: a.NewString("after")}}}},
	}, func(int) (*anyenc.Value, error) { return docAfter, nil })
	ev1, err := sub1.Events().WaitOne(t.Context())
	require.NoError(t, err)
	require.Equal(t, uint64(12), ev1.ApplySeq)

	// Close sub1 (leaving 0 live subs), open sub2 snapshotted at seq=12, then deliver late synthetic pass event at seq=10.
	require.NoError(t, sub1.Close())
	snapSeq := uint64(12)
	sub2, err := eng.Subscribe(SubConfig{
		Scope:       Scope{ObjectId: "o1", Dataset: ObjectsDataset},
		SnapshotSeq: &snapSeq,
	}, func(yield func(string, *anyenc.Value)) error {
		yield("o1", docAfter)
		return nil
	})
	require.NoError(t, err)
	defer sub2.Close()

	docStale := mkDoc("before", 10)
	eng.OnApplyLazy(EventScope{Dataset: ObjectsDataset, ObjectId: "o1"}, func() (Event, PostValueFn) {
		return Event{
			SpaceId: "spaceA", Dataset: ObjectsDataset, ObjectId: "o1",
			ApplySeq: 10, // VersionId == "" (synthetic member pass)
			Records:  []EventRecord{{Id: "o1", Ops: []space.EventOp{{Type: crdt.OpSet, Path: []string{"any", "collections"}, Payload: makeDedupArray(a, "c1")}}}},
		}, func(int) (*anyenc.Value, error) { return docStale, nil }
	})

	// Also verify a pre-snapshot synthetic pass event at seq=12 (<= snapSeq) on a fresh engine is skipped, while NotifyDelete at seq=13 delivers.
	eng2 := New("spaceA")
	defer eng2.Close()
	snap10 := uint64(10)
	sub3, err := eng2.Subscribe(SubConfig{
		Scope:       Scope{ObjectId: "o1", Dataset: ObjectsDataset},
		SnapshotSeq: &snap10,
	}, func(yield func(string, *anyenc.Value)) error {
		yield("o1", mkDoc("snap", 10))
		return nil
	})
	require.NoError(t, err)
	defer sub3.Close()

	eng2.OnApply(Event{
		SpaceId: "spaceA", Dataset: ObjectsDataset, ObjectId: "o1",
		ApplySeq: 10,
		Records:  []EventRecord{{Id: "o1", Ops: []space.EventOp{{Type: crdt.OpSet, Path: []string{"any", "collections"}, Payload: makeDedupArray(a, "c1")}}}},
	}, func(int) (*anyenc.Value, error) { return mkDoc("snap", 10), nil })
	eng2.NotifyDelete(DeleteNotice{SpaceId: "spaceA", Dataset: ObjectsDataset, ObjectId: "o1", ApplySeq: 13})

	delEv, err := sub3.Events().WaitOne(t.Context())
	require.NoError(t, err)
	require.Equal(t, uint64(13), delEv.ApplySeq)
	require.Len(t, delEv.Removed, 1)
	require.Zero(t, sub2.Events().Len())
}
