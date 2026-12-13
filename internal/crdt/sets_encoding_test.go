package crdt

import (
	"fmt"
	"math"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/schema"
)

func arenaSetVerNode(a *anyenc.Arena, base VersionId, em map[string]VersionId) *anyenc.Value {
	node := a.NewObject()
	node.Set(setBaseKey, a.NewString(string(base)))
	keys := make([]string, 0, len(em))
	for k := range em {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		node.Set(k, a.NewString(string(em[k])))
	}
	return node
}

func rawSetVerNode(entries ...[2]string) *anyenc.Value {
	raw := []byte{byte(anyenc.TypeObject)}
	for _, e := range entries {
		a := &anyenc.Arena{}
		o := a.NewObject()
		o.Set(e[0], a.NewString(e[1]))
		b := o.MarshalTo(nil)
		raw = append(raw, b[1:len(b)-1]...)
	}
	return anyenc.MustParse(append(raw, anyenc.EOS))
}

func hashStartingWith(t *testing.T, c byte) (elem string, h string) {
	t.Helper()
	a := &anyenc.Arena{}
	for i := 0; i < 100000; i++ {
		elem = fmt.Sprintf("e%d", i)
		h, _ = elemHash(a.NewString(elem))
		if h[0] == c {
			return elem, h
		}
	}
	t.Fatalf("no hash starting with %q", c)
	return "", ""
}

func TestSetVerNode_HandEncodingMatchesArena(t *testing.T) {
	a := &anyenc.Arena{}
	_, dash := hashStartingWith(t, '-')
	_, low := hashStartingWith(t, '0')
	_, high := hashStartingWith(t, 'z')
	var mids []string
	for i := 0; i < 7; i++ {
		h, _ := elemHash(a.NewString(fmt.Sprintf("m%d", i)))
		mids = append(mids, h)
	}
	versions := []VersionId{"", "v1", "v9", "a\x00b", "\xff\xfe", VersionId(strings.Repeat("v", 100))}
	for size := 0; size <= len(mids); size += 1 + size {
		keys := mids[:size]
		for _, h := range append([]string{dash, low, high}, keys...) {
			for _, base := range versions {
				for _, entryVer := range versions {
					for _, v := range []VersionId{base, "v5"} {
						em := map[string]VersionId{}
						for _, k := range keys {
							em[k] = entryVer
						}
						node := arenaSetVerNode(a, base, em)
						obj, _ := node.Object()
						want := map[string]VersionId{}
						for k, ev := range em {
							want[k] = ev
						}
						if base != v {
							want[h] = v
						}
						ref := arenaSetVerNode(a, base, want).MarshalTo(nil)
						require.Equal(t, ref, mergeSortedSetVerNode(obj, base, h, v).MarshalTo(nil), "merge size=%d h=%q base=%q v=%q", size, h, base, v)
						require.Equal(t, ref, buildSetVerNode(a, base, want).MarshalTo(nil), "build size=%d h=%q base=%q v=%q", size, h, base, v)
					}
				}
			}
		}
	}
}

func TestSetVerNode_UncleanOrUnsortedNodeNormalizes(t *testing.T) {
	a := &anyenc.Arena{}
	hx, _ := elemHash(a.NewString("x"))
	hy, _ := elemHash(a.NewString("y"))
	lo, hi := min(hx, hy), max(hx, hy)
	long := strings.Repeat("L", 33)
	cases := map[string]*anyenc.Value{
		"unsorted":       rawSetVerNode([2]string{".", "v1"}, [2]string{hi, "v2"}, [2]string{lo, "v3"}),
		"duplicate key":  rawSetVerNode([2]string{".", "v1"}, [2]string{lo, "v2"}, [2]string{lo, "v3"}, [2]string{hi, "v2"}),
		"long key":       rawSetVerNode([2]string{".", "v1"}, [2]string{lo, "v2"}, [2]string{long, "v3"}),
		"empty key":      rawSetVerNode([2]string{".", "v1"}, [2]string{"", "v2"}, [2]string{lo, "v3"}),
		"NUL in key":     rawSetVerNode([2]string{".", "v1"}, [2]string{lo, "v2"}, [2]string{"k\x00k", "v3"}),
		"0xFF first":     rawSetVerNode([2]string{".", "v1"}, [2]string{lo, "v2"}, [2]string{"\xffk", "v3"}),
		"base in middle": rawSetVerNode([2]string{lo, "v2"}, [2]string{".", "v1"}, [2]string{hi, "v3"}),
		"base twice":     rawSetVerNode([2]string{".", "v1"}, [2]string{lo, "v2"}, [2]string{".", "v0"}),
	}
	rules := newSetPathRules(defaultSetSchema(), DefaultHandler{}, true)
	for name, node := range cases {
		for _, isAdd := range []bool{true, false} {
			rec := a.NewObject()
			rec.Set(IdField, a.NewString("r"))
			rec.Set("tags", makeStringSetArray(a, "x", "y"))
			ver := a.NewObject()
			ver.Set(IdField, a.NewString("v0"))
			ver.Set("tags", node)
			rec.Set(VersionsKey, ver)

			stored := ver.Get("tags")
			obj, _ := stored.Object()
			want := map[string]VersionId{}
			obj.Visit(func(k []byte, v *anyenc.Value) {
				if string(k) != setBaseKey {
					want[string(k)] = VersionId(v.GetStringBytes())
				}
			})
			h, _ := elemHash(a.NewString("z"))
			want[h] = "v9"

			ac := &applyCtx{arena: a, rec: rec, preVer: a.Copy(ver), rules: rules, ch: Change{VersionId: "v9"}}
			require.True(t, applySetElemOp(ac, []string{"tags"}, a.NewString("z"), isAdd), name)
			got := rec.Get(VersionsKey, "tags")
			require.Equal(t, string(arenaSetVerNode(a, wrapVer(stored).setBase(), want).MarshalTo(nil)), string(got.MarshalTo(nil)), "%s add=%v", name, isAdd)
		}
	}
}

func TestSetVerNode_ElemOpCostGrowsLinearly(t *testing.T) {
	if testing.Short() {
		t.Skip("timing")
	}
	rules := newSetPathRules(defaultSetSchema(), DefaultHandler{}, true)
	verFor := func(k int, which VersionId) VersionId {
		if which == "mid" {
			return VersionId(fmt.Sprintf("a%07dz", k/2))
		}
		return VersionId(fmt.Sprintf("a%07dz", k+1))
	}
	measure := func(k int, which VersionId, isAdd bool, elem string) time.Duration {
		var best time.Duration
		for r := 0; r < 5; r++ {
			a := &anyenc.Arena{}
			items := make([]string, k)
			em := make(map[string]VersionId, k)
			for i := range items {
				items[i] = fmt.Sprintf("x%07d", i)
				h, _ := elemHash(a.NewString(items[i]))
				em[h] = VersionId(fmt.Sprintf("a%07d", i+1))
			}
			rec := a.NewObject()
			rec.Set(IdField, a.NewString("r"))
			rec.Set("tags", makeStringSetArray(a, items...))
			ver := a.NewObject()
			ver.Set(IdField, a.NewString("a0000000"))
			ver.Set("tags", buildSetVerNode(a, "a0000000", em))
			rec.Set(VersionsKey, ver)
			ac := &applyCtx{arena: a, rec: rec, preVer: a.Copy(ver), rules: rules, ch: Change{VersionId: verFor(k, which)}}
			runtime.GC()
			start := time.Now()
			require.True(t, applySetElemOp(ac, []string{"tags"}, a.NewString(elem), isAdd))
			if d := time.Since(start); r == 0 || d < best {
				best = d
			}
		}
		return best
	}
	for _, c := range []struct {
		name  string
		ver   VersionId
		isAdd bool
		elem  string
	}{
		{"in-order add", "top", true, "new"},
		{"add of a present element", "top", true, "x0000005"},
		{"pull of a present element", "top", false, "x0000005"},
		{"pull of an absent element", "top", false, "new"},
		{"out-of-order add", "mid", true, "new"},
	} {
		small, large := measure(1000, c.ver, c.isAdd, c.elem), measure(8000, c.ver, c.isAdd, c.elem)
		ratio := float64(large) / float64(max(small, time.Microsecond))
		require.Less(t, ratio, 24.0, "%s: K=1000 %v, K=8000 %v", c.name, small, large)
	}
}

func pvcTestTags(t *testing.T, rec *anyenc.Value) []string {
	t.Helper()
	var out []string
	for _, it := range rec.GetArray("tags") {
		out = append(out, string(it.GetStringBytes()))
	}
	return out
}

func pvcTestModify(t *testing.T, m *recordModifier, existing *anyenc.Value, ver VersionId, ops ...Op) *anyenc.Value {
	t.Helper()
	ch := &Change{ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: ver}
	rc := &RecordChange{Id: "r", Upsert: true, Ops: ops}
	m.set(recordApplyIn{
		handler:  DefaultHandler{},
		setRules: newSetPathRules(defaultSetSchema(), DefaultHandler{}, true),
		ch:       ch,
		id:       "r",
		rc:       rc,
	}, &Sink{})
	a := &anyenc.Arena{}
	out, _, err := m.Modify(a, a.Copy(existing))
	require.NoError(t, err)
	return anyenc.MustParse(out.MarshalTo(nil))
}

func TestPreVerCache_NilCacheIsPerChange(t *testing.T) {
	a := &anyenc.Arena{}
	x := a.NewString("x")
	tags := []string{"tags"}
	start := anyenc.MustParse(a.NewObject().MarshalTo(nil))
	start.Set(IdField, a.NewString("r"))
	m := &recordModifier{}

	rec := pvcTestModify(t, m, start, "v5", Op{Type: OpAddToSet, Path: tags, Payload: x})
	rec = pvcTestModify(t, m, rec, "v6",
		Op{Type: OpPull, Path: tags, Payload: x},
		Op{Type: OpAddToSet, Path: tags, Payload: x})
	require.Equal(t, []string{"x"}, pvcTestTags(t, rec))

	rec = pvcTestModify(t, m, rec, "v4", Op{Type: OpPull, Path: tags, Payload: x})
	require.Equal(t, []string{"x"}, pvcTestTags(t, rec))
}

func TestPreVerCache_PooledAcrossChanges(t *testing.T) {
	c := newSetTestController(t, defaultSetSchema(), nil)
	a := &anyenc.Arena{}
	tags := []string{"tags"}
	for _, id := range []string{"r0", "r1", "r2"} {
		apply := func(ver VersionId, ops ...Op) {
			require.NoError(t, c.ApplyChange(ctx, Change{ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion,
				VersionId: ver, Records: []RecordChange{{Id: id, Upsert: true, Ops: ops}}}))
		}
		apply("v2", Op{Type: OpSet, Path: []string{"note"}, Payload: a.NewString("n")})
		apply("v5", Op{Type: OpAddToSet, Path: tags, Payload: a.NewString("x")})
		apply("v3", Op{Type: OpPull, Path: tags, Payload: a.NewString("x")})
		require.Equal(t, []string{"x"}, pvcTestTags(t, c.Get(ctx, testDS, id)))
		apply("v7", Op{Type: OpPull, Path: tags, Payload: a.NewString("x")})
		apply("v6", Op{Type: OpAddToSet, Path: tags, Payload: a.NewString("x")})
		require.Empty(t, pvcTestTags(t, c.Get(ctx, testDS, id)))
	}
}

func TestPreVerCache_PerHeadRootStarAndParentSnapshot(t *testing.T) {
	a := &anyenc.Arena{}

	// 1. Snapshot cached per head (not per record): snapshotting "tags" first must not drop "meta.tags"'s pre-change gate.
	c1 := newSetTestController(t, defaultSetSchema(), nil)
	require.NoError(t, c1.ApplyChange(ctx, Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v5",
		Records: []RecordChange{{Id: "r1", Upsert: true, Ops: []Op{
			{Type: OpSet, Path: []string{"meta", "tags"}, Payload: makeStringSetArray(a, "keep")},
		}}},
	}))
	require.NoError(t, c1.ApplyChange(ctx, Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v3",
		Records: []RecordChange{{Id: "r1", Ops: []Op{
			{Type: OpAddToSet, Path: []string{"tags"}, Payload: a.NewString("top")},
			{Type: OpAddToSet, Path: []string{"meta", "tags"}, Payload: a.NewString("stale")},
		}}},
	}))
	rec1 := c1.Get(ctx, testDS, "r1")
	assert.Equal(t, `["top"]`, rec1.Get("tags").String())
	assert.Equal(t, `["keep"]`, rec1.Get("meta", "tags").String())

	// 2. Root "*" included in per-head snapshot: row with _ver={"id":"v0","*":"v5"} gates older set op at v3.
	db2, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "star.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db2.Close() })
	c2, err := NewController(ctx, "obj1", db2, HandlerReg{
		Name: testDS, Handler: DefaultHandler{}, Schema: defaultSetSchema(),
	})
	require.NoError(t, err)
	coll2, err := db2.Collection(ctx, "obj1_"+testDS)
	require.NoError(t, err)
	seedStar := anyenc.MustParseJson(`{"id":"r1","tags":["from-star"],"_ver":{"id":"v0","*":"v5"}}`)
	require.NoError(t, coll2.Insert(ctx, seedStar))
	require.NoError(t, c2.ApplyChange(ctx, Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v3",
		Records: []RecordChange{{Id: "r1", Ops: []Op{
			{Type: OpAddToSet, Path: []string{"tags"}, Payload: a.NewString("old")},
		}}},
	}))
	assert.Equal(t, `["from-star"]`, c2.Get(ctx, testDS, "r1").Get("tags").String())

	// 3. Parent $set on SetPathAbove snapshots preVer before overwriting _ver[head] even when no set node existed yet.
	metaEmpty := a.NewObject()
	chInit := Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v1",
		Records: []RecordChange{{Id: "r1", Upsert: true, Ops: []Op{
			{Type: OpSet, Path: []string{"meta"}, Payload: metaEmpty},
		}}},
	}
	chParentThenAdd := Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v3",
		Records: []RecordChange{{Id: "r1", Ops: []Op{
			{Type: OpSet, Path: []string{"meta"}, Payload: metaEmpty},
			{Type: OpAddToSet, Path: []string{"meta", "tags"}, Payload: a.NewString("x")},
		}}},
	}
	chConcurrentAdd := Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v2",
		Records: []RecordChange{{Id: "r1", Ops: []Op{
			{Type: OpAddToSet, Path: []string{"meta", "tags"}, Payload: a.NewString("y")},
		}}},
	}
	conv := runBothOrders(t, []Change{chInit}, chParentThenAdd, chConcurrentAdd)
	assert.Equal(t, `["x"]`, conv.Get("meta", "tags").String())
}

func TestSets_UndeclaredKeepsPlainEquality(t *testing.T) {
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "u.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	c, err := NewController(ctx, "obj1", db, HandlerReg{
		Name:    testDS,
		Handler: DefaultHandler{},
		Schema:  schema.Dataset{Dynamic: true, IdRule: schema.IdUser},
	})
	require.NoError(t, err)

	a := &anyenc.Arena{}
	negZero := float32(math.Copysign(0, -1))
	vecPos := a.NewVectorF32([]float32{0, 1})
	vecNeg := a.NewVectorF32([]float32{negZero, 1})
	vecNaN := a.NewVectorF32([]float32{math.Float32frombits(0x7fc00000)})
	dup := func() *anyenc.Value {
		o1 := a.NewObject()
		o1.Set("k", a.NewNumberInt(1))
		raw1 := o1.MarshalTo(nil)
		raw := append([]byte(nil), raw1[:len(raw1)-1]...)
		raw = append(raw, raw1[1:]...)
		return anyenc.MustParse(raw)
	}()

	run := func(id string, ops ...Op) *anyenc.Value {
		for i, op := range ops {
			require.NoError(t, c.ApplyChange(ctx, Change{
				ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion,
				VersionId: VersionId([]byte{'v', byte('1' + i)}),
				Records:   []RecordChange{{Id: id, Upsert: true, Ops: []Op{op}}},
			}))
		}
		return c.Get(ctx, testDS, id).Get("tags")
	}
	tags := []string{"tags"}
	for i, tc := range []struct {
		name    string
		ops     []Op
		wantLen int
	}{
		{"pull -0 vector leaves +0 vector", []Op{{Type: OpAddToSet, Path: tags, Payload: vecPos}, {Type: OpPull, Path: tags, Payload: vecNeg}}, 1},
		{"add -0 vector next to +0 vector", []Op{{Type: OpAddToSet, Path: tags, Payload: vecPos}, {Type: OpAddToSet, Path: tags, Payload: vecNeg}}, 2},
		{"add NaN vector twice dedups", []Op{{Type: OpAddToSet, Path: tags, Payload: vecNaN}, {Type: OpAddToSet, Path: tags, Payload: vecNaN}}, 1},
		{"pull NaN vector removes it", []Op{{Type: OpAddToSet, Path: tags, Payload: vecNaN}, {Type: OpPull, Path: tags, Payload: vecNaN}}, 0},
		{"add duplicate-key object twice dedups", []Op{{Type: OpAddToSet, Path: tags, Payload: dup}, {Type: OpAddToSet, Path: tags, Payload: dup}}, 1},
		{"pull duplicate-key object keeps stored copy", []Op{{Type: OpAddToSet, Path: tags, Payload: dup}, {Type: OpPull, Path: tags, Payload: dup}}, 1},
	} {
		got := run("u"+string(rune('a'+i)), tc.ops...)
		items, _ := got.Array()
		assert.Lenf(t, items, tc.wantLen, "%s: got %s", tc.name, got)
	}
}

func applyToR1(t *testing.T, c *Controller, ver VersionId, ops ...Op) {
	t.Helper()
	require.NoError(t, c.ApplyChange(ctx, Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion,
		VersionId: ver, Records: []RecordChange{{Id: "r1", Upsert: true, Ops: ops}},
	}))
}

func elemHashOf(t *testing.T, s string) string {
	t.Helper()
	h, err := elemHash((&anyenc.Arena{}).NewString(s))
	require.NoError(t, err)
	return h
}

func TestSets_TwoSetFieldsInOneChangeKeepOwnVerNodes(t *testing.T) {
	c := newSetTestController(t, defaultSetSchema(), nil)
	a := &anyenc.Arena{}
	tags, metaTags := []string{"tags"}, []string{"meta", "tags"}
	applyToR1(t, c, "v1", Op{Type: OpSet, Path: tags, Payload: makeStringSetArray(a, "a")},
		Op{Type: OpSet, Path: metaTags, Payload: makeStringSetArray(a, "a")})
	applyToR1(t, c, "v2", Op{Type: OpAddToSet, Path: tags, Payload: a.NewString("b")},
		Op{Type: OpAddToSet, Path: metaTags, Payload: a.NewString("m")})
	applyToR1(t, c, "v3", Op{Type: OpAddToSet, Path: tags, Payload: a.NewString("c")},
		Op{Type: OpAddToSet, Path: metaTags, Payload: a.NewString("n")})

	rec := c.Get(ctx, testDS, "r1")
	wantTags := arenaSetVerNode(a, "v1", map[string]VersionId{elemHashOf(t, "b"): "v2", elemHashOf(t, "c"): "v3"})
	wantMeta := arenaSetVerNode(a, "v1", map[string]VersionId{elemHashOf(t, "m"): "v2", elemHashOf(t, "n"): "v3"})
	assert.Equal(t, wantTags.String(), rec.Get(VersionsKey, "tags").String())
	assert.Equal(t, wantMeta.String(), rec.Get(VersionsKey, "meta", "tags").String())
}

func TestSets_NestedPullThenAddSharesPreChangeGate(t *testing.T) {
	c := newSetTestController(t, defaultSetSchema(), nil)
	a := &anyenc.Arena{}
	metaTags := []string{"meta", "tags"}
	applyToR1(t, c, "v1", Op{Type: OpSet, Path: metaTags, Payload: makeStringSetArray(a, "a")})
	applyToR1(t, c, "v2", Op{Type: OpAddToSet, Path: metaTags, Payload: a.NewString("x")})
	applyToR1(t, c, "v3", Op{Type: OpPull, Path: metaTags, Payload: a.NewString("x")},
		Op{Type: OpAddToSet, Path: metaTags, Payload: a.NewString("x")})
	assert.Equal(t, `["a","x"]`, c.Get(ctx, testDS, "r1").Get("meta", "tags").String())
}

func TestPreVerCache_SetOpSnapshotsOnlyItsHead(t *testing.T) {
	a := &anyenc.Arena{}
	rec := a.NewObject()
	rec.Set(IdField, a.NewString("r1"))
	rec.Set("tags", makeStringSetArray(a, "a"))
	ver := a.NewObject()
	ver.Set(IdField, a.NewString("v0"))
	ver.Set("tags", a.NewString("v1"))
	for i := range 50 {
		k := fmt.Sprintf("p%03d", i)
		rec.Set(k, a.NewString("v"))
		ver.Set(k, a.NewString("v1"))
	}
	rec.Set(VersionsKey, ver)
	existing := anyenc.MustParse(rec.MarshalTo(nil))

	pvc := &preVerCache{}
	m := &recordModifier{}
	m.set(recordApplyIn{
		handler:  DefaultHandler{},
		setRules: newSetPathRules(defaultSetSchema(), DefaultHandler{}, true),
		pvc:      pvc,
		ch:       &Change{ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v2"},
		id:       "r1",
		rc:       &RecordChange{Id: "r1", Ops: []Op{{Type: OpAddToSet, Path: []string{"tags"}, Payload: a.NewString("b")}}},
	}, &Sink{})
	_, changed, err := m.Modify(&anyenc.Arena{}, existing)
	require.NoError(t, err)
	require.True(t, changed)
	require.Len(t, pvc.byHead, 1)
	for k, snap := range pvc.byHead {
		assert.Equal(t, "tags", k.head)
		obj, oerr := snap.Object()
		require.NoError(t, oerr)
		assert.LessOrEqual(t, obj.Len(), 2, "snapshot %s", snap)
	}
}

func sortedSetRow(k int) *anyenc.Value {
	a := &anyenc.Arena{}
	items := make([]string, k)
	em := make(map[string]VersionId, k)
	for i := range items {
		items[i] = fmt.Sprintf("x%07d", i)
		h, _ := elemHash(a.NewString(items[i]))
		em[h] = VersionId(fmt.Sprintf("a%07d", i+1))
	}
	rec := a.NewObject()
	rec.Set(IdField, a.NewString("r"))
	rec.Set("tags", makeStringSetArray(a, items...))
	ver := a.NewObject()
	ver.Set(IdField, a.NewString("a0000000"))
	ver.Set("tags", buildSetVerNode(a, "a0000000", em))
	rec.Set(VersionsKey, ver)
	return anyenc.MustParse(rec.MarshalTo(nil))
}

func TestPreVerCache_HeadCopyAllocsPerEntry(t *testing.T) {
	const k = 1000
	curVer := sortedSetRow(k).Get(VersionsKey)
	n := testing.AllocsPerRun(5, func() {
		p := &preVerCache{}
		cloneHeadVer(p.allocArena, curVer, "tags")
	})
	assert.Less(t, n, 1.5*k)
}

func TestSetVerNode_OrderKeepingElemOpAllocs(t *testing.T) {
	const k = 1000
	rules := newSetPathRules(defaultSetSchema(), DefaultHandler{}, true)
	for _, c := range []struct {
		name  string
		ver   VersionId
		isAdd bool
		elem  string
	}{
		{"in-order add", "a0001001z", true, "new"},
		{"older pull of a present element", "a0000500z", false, "x0000005"},
		{"older pull of an absent element", "a0000500z", false, "new"},
	} {
		rec := sortedSetRow(k)
		a := &anyenc.Arena{}
		ac := &applyCtx{arena: a, rec: rec, preVer: a.Copy(rec.Get(VersionsKey)), rules: rules, ch: Change{VersionId: c.ver}}
		n := testing.AllocsPerRun(5, func() {
			if !applySetElemOp(ac, []string{"tags"}, a.NewString(c.elem), c.isAdd) {
				t.Fatal(c.name, "not applied")
			}
		})
		assert.Less(t, n, 4.0*k, c.name)
	}
}
