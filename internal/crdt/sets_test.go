package crdt

import (
	"fmt"
	"math"
	"path/filepath"
	"regexp"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/schema"
)

var hashPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{14}$`)

func newSetTestController(t *testing.T, ds schema.Dataset, h Handler) *Controller {
	t.Helper()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "sets.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	if h == nil {
		h = DefaultHandler{}
	}
	ctrl, err := NewController(ctx, "obj1", db, HandlerReg{
		Name:    testDS,
		Handler: h,
		Schema:  ds,
	})
	require.NoError(t, err)
	return ctrl
}

func defaultSetSchema() schema.Dataset {
	return schema.Dataset{
		IdRule: schema.IdUser,
		Fields: []schema.Field{
			{Id: "tags", Schema: schema.Leaf(schema.KindArray), MutableBy: schema.MutableByAnyone},
			{Id: "localTags", Schema: schema.Leaf(schema.KindArray), Scope: schema.ScopeLocal, MutableBy: schema.MutableByAnyone},
			{Id: "meta", Schema: &schema.Schema{
				Kind: schema.KindObject,
				Properties: map[string]*schema.Schema{
					"tags": schema.Leaf(schema.KindArray),
					"note": schema.Leaf(schema.KindString),
					"inner": {
						Kind: schema.KindObject,
						Properties: map[string]*schema.Schema{
							"tags": schema.Leaf(schema.KindArray),
						},
					},
				},
			}, MutableBy: schema.MutableByAnyone},
			{Id: "note", Schema: schema.Leaf(schema.KindString), MutableBy: schema.MutableByAnyone},
		},
	}
}

func makeSetArray(a *anyenc.Arena, vals ...*anyenc.Value) *anyenc.Value {
	arr := a.NewArray()
	for i, v := range vals {
		arr.SetArrayItem(i, v)
	}
	return arr
}

func makeStringSetArray(a *anyenc.Arena, vals ...string) *anyenc.Value {
	arr := a.NewArray()
	for i, s := range vals {
		arr.SetArrayItem(i, a.NewString(s))
	}
	return arr
}

func TestSets_CanonAndElemHashAllTypes(t *testing.T) {
	a := &anyenc.Arena{}
	oid := anyenc.NewObjectIDFromTimestamp(time.Unix(1700000000, 0))
	objAB := a.NewObject()
	objAB.Set("a", a.NewNumberInt(1))
	objAB.Set("b", a.NewString("two"))
	objBA := a.NewObject()
	objBA.Set("b", a.NewString("two"))
	objBA.Set("a", a.NewNumberInt(1))

	allTypes := []*anyenc.Value{
		a.NewNull(),
		a.NewFalse(),
		a.NewTrue(),
		a.NewString(""),
		a.NewString("alpha"),
		a.NewNumberFloat64(0),
		a.NewNumberFloat64(42.5),
		a.NewBinary([]byte{}),
		a.NewBinary([]byte{1, 2, 3}),
		a.NewObjectID(oid),
		a.NewDateTimeMillis(0),
		a.NewDateTimeMillis(1700000000123),
		a.NewVectorF32([]float32{0, 1.5, -2.25}),
		makeSetArray(a, a.NewString("x"), a.NewNumberInt(1)),
		objAB,
	}

	seen := make(map[string]int, len(allTypes))
	for i, v := range allTypes {
		require.NoError(t, ValidateSetElement(v), "type index %d", i)
		h, err := elemHash(v)
		require.NoError(t, err, "type index %d", i)
		assert.Regexp(t, hashPattern, h, "type index %d", i)
		assert.True(t, canonEqual(v, v), "reflexive at %d", i)
		if prev, dup := seen[h]; dup {
			t.Fatalf("hash collision between distinct values %d and %d: %s", prev, i, h)
		}
		seen[h] = i
		for j := 0; j < i; j++ {
			assert.False(t, canonEqual(v, allTypes[j]), "distinct values %d and %d compared equal", i, j)
		}
	}

	// Object key ordering is canonicalized.
	hAB, err := elemHash(objAB)
	require.NoError(t, err)
	hBA, err := elemHash(objBA)
	require.NoError(t, err)
	assert.Equal(t, hAB, hBA)
	assert.True(t, canonEqual(objAB, objBA))

	// -0.0 and +0.0 canonicalize identically in numbers and vectorF32.
	negZero := a.NewNumberFloat64(math.Copysign(0, -1))
	posZero := a.NewNumberFloat64(0)
	hNeg, err := elemHash(negZero)
	require.NoError(t, err)
	hPos, err := elemHash(posZero)
	require.NoError(t, err)
	assert.Equal(t, hPos, hNeg)
	assert.True(t, canonEqual(negZero, posZero))

	vecNeg := a.NewVectorF32([]float32{float32(math.Copysign(0, -1)), 1})
	vecPos := a.NewVectorF32([]float32{0, 1})
	hvNeg, err := elemHash(vecNeg)
	require.NoError(t, err)
	hvPos, err := elemHash(vecPos)
	require.NoError(t, err)
	assert.Equal(t, hvPos, hvNeg)
	assert.True(t, canonEqual(vecNeg, vecPos))
}

func TestSets_RejectsInvalidElements(t *testing.T) {
	a := &anyenc.Arena{}
	nanNum := a.NewNumberFloat64(math.NaN())
	nanVec := a.NewVectorF32([]float32{1, float32(math.NaN())})
	nanNested := makeSetArray(a, a.NewString("ok"), nanNum)

	oneKey := a.NewObject()
	oneKey.Set("a", a.NewNumberInt(1))
	rawOne := oneKey.MarshalTo(nil)
	// Splice a second "a" entry before the trailing EOS (0x00) byte.
	rawDup := append([]byte(nil), rawOne[:len(rawOne)-1]...)
	rawDup = append(rawDup, rawOne[1:]...)
	dupObj, err := anyenc.Parse(rawDup)
	require.NoError(t, err)

	for name, bad := range map[string]*anyenc.Value{
		"nil":            nil,
		"nan_number":     nanNum,
		"nan_vector":     nanVec,
		"nan_in_array":   nanNested,
		"duplicate_keys": dupObj,
	} {
		t.Run(name, func(t *testing.T) {
			err := ValidateSetElement(bad)
			require.ErrorIs(t, err, ErrInvalidSetElement)
			_, herr := elemHash(bad)
			require.ErrorIs(t, herr, ErrInvalidSetElement)
			assert.False(t, canonEqual(bad, bad))
		})
	}
}

func TestSets_WinningOpOwnsCanonEqualBytes(t *testing.T) {
	a := &anyenc.Arena{}
	objAB := a.NewObject()
	objAB.Set("a", a.NewNumberInt(1))
	objAB.Set("b", a.NewNumberInt(2))
	objBA := a.NewObject()
	objBA.Set("b", a.NewNumberInt(2))
	objBA.Set("a", a.NewNumberInt(1))

	ch1 := Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v1",
		Records: []RecordChange{{Id: "r1", Upsert: true, Ops: []Op{
			{Type: OpAddToSet, Path: []string{"tags"}, Payload: objAB},
		}}},
	}
	ch2 := Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v2",
		Records: []RecordChange{{Id: "r1", Upsert: true, Ops: []Op{
			{Type: OpAddToSet, Path: []string{"tags"}, Payload: objBA},
		}}},
	}

	c12 := newSetTestController(t, defaultSetSchema(), nil)
	require.NoError(t, c12.ApplyChange(ctx, ch1))
	require.NoError(t, c12.ApplyChange(ctx, ch2))

	c21 := newSetTestController(t, defaultSetSchema(), nil)
	require.NoError(t, c21.ApplyChange(ctx, ch2))
	require.NoError(t, c21.ApplyChange(ctx, ch1))

	r12 := c12.Get(ctx, testDS, "r1")
	r21 := c21.Get(ctx, testDS, "r1")
	assert.Equal(t, r12.Get("tags").MarshalTo(nil), r21.Get("tags").MarshalTo(nil))
	assert.Equal(t, `[{"b":2,"a":1}]`, r12.Get("tags").String())
}

func runBothOrders(t *testing.T, prefix []Change, cA, cB Change) *anyenc.Value {
	t.Helper()
	s1 := newSetTestController(t, defaultSetSchema(), nil)
	s2 := newSetTestController(t, defaultSetSchema(), nil)
	for _, p := range prefix {
		require.NoError(t, s1.ApplyChange(ctx, p))
		require.NoError(t, s2.ApplyChange(ctx, p))
	}
	require.NoError(t, s1.ApplyChange(ctx, cA))
	require.NoError(t, s1.ApplyChange(ctx, cB))
	require.NoError(t, s2.ApplyChange(ctx, cB))
	require.NoError(t, s2.ApplyChange(ctx, cA))

	r1 := s1.Get(ctx, testDS, "r1")
	r2 := s2.Get(ctx, testDS, "r1")
	require.Equal(t, anyencToGo(r1), anyencToGo(r2))
	return r1
}

func TestSets_FourCracksConverge(t *testing.T) {
	a := &anyenc.Arena{}

	seed := Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v0",
		TraceIds: []string{"tr-0"},
		Records: []RecordChange{{Id: "r1", Upsert: true, Ops: []Op{
			{Type: OpSet, Path: []string{"tags"}, Payload: makeStringSetArray(a, "init")},
		}}},
	}

	// 1. Concurrent $pull("init")@v1 vs $addToSet("init")@v2 -> present.
	rec := runBothOrders(t, []Change{seed},
		Change{ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v1", TraceIds: []string{"tr-1"},
			Records: []RecordChange{{Id: "r1", Ops: []Op{{Type: OpPull, Path: []string{"tags"}, Payload: a.NewString("init")}}}}},
		Change{ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v2", TraceIds: []string{"tr-2"},
			Records: []RecordChange{{Id: "r1", Ops: []Op{{Type: OpAddToSet, Path: []string{"tags"}, Payload: a.NewString("init")}}}}},
	)
	assert.Equal(t, `["init"]`, rec.Get("tags").String())
	assert.Equal(t, map[string]any{"v0": []any{"tr-0"}, "v2": []any{"tr-2"}}, anyencToGo(rec.Get(TracesKey)),
		"superseded pull trace v1 pruned when add v2 wins")

	// 2. Concurrent $addToSet("a")@v1 vs $addToSet("b")@v2 -> deterministic ["init","a","b"].
	rec = runBothOrders(t, []Change{seed},
		Change{ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v1",
			Records: []RecordChange{{Id: "r1", Ops: []Op{{Type: OpAddToSet, Path: []string{"tags"}, Payload: a.NewString("a")}}}}},
		Change{ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v2",
			Records: []RecordChange{{Id: "r1", Ops: []Op{{Type: OpAddToSet, Path: []string{"tags"}, Payload: a.NewString("b")}}}}},
	)
	assert.Equal(t, `["init","a","b"]`, rec.Get("tags").String())

	// 3. $set(["done"])@v20 racing $addToSet("urgent")@v21 -> ["done","urgent"].
	rec = runBothOrders(t, []Change{seed},
		Change{ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v20", TraceIds: []string{"tr-20"},
			Records: []RecordChange{{Id: "r1", Ops: []Op{{Type: OpSet, Path: []string{"tags"}, Payload: makeStringSetArray(a, "done")}}}}},
		Change{ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v21", TraceIds: []string{"tr-21"},
			Records: []RecordChange{{Id: "r1", Ops: []Op{{Type: OpAddToSet, Path: []string{"tags"}, Payload: a.NewString("urgent")}}}}},
	)
	assert.Equal(t, `["done","urgent"]`, rec.Get("tags").String())
	assert.Equal(t, map[string]any{"v0": []any{"tr-0"}, "v20": []any{"tr-20"}, "v21": []any{"tr-21"}}, anyencToGo(rec.Get(TracesKey)))

	// 4. Higher $set(["reset","reset"])@v30 collapses _ver.tags to scalar "v30" and preserves repeats in both orders.
	collapsed := runBothOrders(t, []Change{seed},
		Change{ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v21", TraceIds: []string{"tr-21"},
			Records: []RecordChange{{Id: "r1", Ops: []Op{{Type: OpAddToSet, Path: []string{"tags"}, Payload: a.NewString("urgent")}}}}},
		Change{ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v30", TraceIds: []string{"tr-30"},
			Records: []RecordChange{{Id: "r1", Ops: []Op{{Type: OpSet, Path: []string{"tags"}, Payload: makeStringSetArray(a, "reset", "reset")}}}}},
	)
	assert.Equal(t, `["reset","reset"]`, collapsed.Get("tags").String())
	assert.Equal(t, anyenc.TypeString, collapsed.Get(VersionsKey, "tags").Type())
	assert.Equal(t, "v30", collapsed.GetString(VersionsKey, "tags"))
	assert.Equal(t, map[string]any{"v0": []any{"tr-0"}, "v30": []any{"tr-30"}}, anyencToGo(collapsed.Get(TracesKey)))
}

func TestSets_PresentElementAddBumpsAndMovesTail(t *testing.T) {
	a := &anyenc.Arena{}
	seed := Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v1",
		Records: []RecordChange{{Id: "r1", Upsert: true, Ops: []Op{
			{Type: OpSet, Path: []string{"tags"}, Payload: makeStringSetArray(a, "b", "a", "b")},
		}}},
	}
	chAdd := Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v3",
		Records: []RecordChange{{Id: "r1", Ops: []Op{
			{Type: OpAddToSet, Path: []string{"tags"}, Payload: a.NewString("b")},
		}}},
	}
	chPull := Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v2",
		Records: []RecordChange{{Id: "r1", Ops: []Op{
			{Type: OpPull, Path: []string{"tags"}, Payload: a.NewString("b")},
		}}},
	}
	rec := runBothOrders(t, []Change{seed}, chAdd, chPull)
	assert.Equal(t, `["a","b"]`, rec.Get("tags").String())

	c := newSetTestController(t, defaultSetSchema(), nil)
	require.NoError(t, c.ApplyChange(ctx, seed))
	require.NoError(t, c.ApplyChange(ctx, chAdd))
	resPull, err := c.ApplyChangeWithResult(ctx, chPull)
	require.NoError(t, err)
	assert.False(t, resPull.Records[0].Wrote, "older pull gated out by bumped element version")
}

func TestSets_DuplicateRecordIdInSingleChange(t *testing.T) {
	a := &anyenc.Arena{}
	c := newSetTestController(t, defaultSetSchema(), nil)

	// New record duplicate IDs.
	chCreate := Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v1",
		Records: []RecordChange{
			{Id: "r1", Upsert: true, Ops: []Op{{Type: OpPull, Path: []string{"tags"}, Payload: a.NewString("x")}}},
			{Id: "r1", Upsert: true, Ops: []Op{{Type: OpAddToSet, Path: []string{"tags"}, Payload: a.NewString("x")}}},
		},
	}
	require.NoError(t, c.ApplyChange(ctx, chCreate))
	assert.Equal(t, `["x"]`, c.Get(ctx, testDS, "r1").Get("tags").String())

	// Replay is a complete no-op.
	res, err := c.ApplyChangeWithResult(ctx, chCreate)
	require.NoError(t, err)
	assert.False(t, res.Records[0].Wrote)
	assert.False(t, res.Records[1].Wrote)

	// Existing record duplicate IDs (exercises preVerCache snapshot across multiple RecordChanges).
	chUpdate := Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v2",
		Records: []RecordChange{
			{Id: "r1", Ops: []Op{{Type: OpAddToSet, Path: []string{"tags"}, Payload: a.NewString("y")}}},
			{Id: "r1", Ops: []Op{{Type: OpPull, Path: []string{"tags"}, Payload: a.NewString("y")}}},
		},
	}
	require.NoError(t, c.ApplyChange(ctx, chUpdate))
	assert.Equal(t, `["x"]`, c.Get(ctx, testDS, "r1").Get("tags").String())

	// Duplicate RecordChanges where multiple records are created with scalar ops only (overflowing createdOne into created map) and updated with set ops in the same Change.
	chScalarThenSetCreate := Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v3",
		Records: []RecordChange{
			{Id: "r2", Upsert: true, Ops: []Op{{Type: OpSet, Path: []string{"note"}, Payload: a.NewString("n2")}}},
			{Id: "r3", Upsert: true, Ops: []Op{{Type: OpSet, Path: []string{"note"}, Payload: a.NewString("n3")}}},
			{Id: "r4", Upsert: true, Ops: []Op{{Type: OpSet, Path: []string{"note"}, Payload: a.NewString("n4")}}},
			{Id: "r2", Ops: []Op{{Type: OpAddToSet, Path: []string{"tags"}, Payload: a.NewString("z2")}}},
			{Id: "r3", Ops: []Op{{Type: OpAddToSet, Path: []string{"tags"}, Payload: a.NewString("z3")}}},
			{Id: "r4", Ops: []Op{{Type: OpAddToSet, Path: []string{"tags"}, Payload: a.NewString("z4")}}},
		},
	}
	require.NoError(t, c.ApplyChange(ctx, chScalarThenSetCreate))
	assert.Equal(t, `["z2"]`, c.Get(ctx, testDS, "r2").Get("tags").String())
	assert.Equal(t, `["z3"]`, c.Get(ctx, testDS, "r3").Get("tags").String())
	assert.Equal(t, `["z4"]`, c.Get(ctx, testDS, "r4").Get("tags").String())

	// Existing record with collapsed scalar _ver["meta"] receiving [OpSet(["meta"], ...), OpAddToSet(["meta","tags"], ...)]
	// and [OpUnset(["meta"]), OpAddToSet(["meta","tags"], ...)] in single changes.
	emptyMeta := a.NewObject()
	require.NoError(t, c.ApplyChange(ctx, Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v4",
		Records: []RecordChange{{Id: "r2", Ops: []Op{{Type: OpSet, Path: []string{"meta"}, Payload: emptyMeta}}}},
	}))
	metaWithA := a.NewObject()
	metaWithA.Set("tags", makeStringSetArray(a, "a"))
	require.NoError(t, c.ApplyChange(ctx, Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v5",
		Records: []RecordChange{{Id: "r2", Ops: []Op{
			{Type: OpSet, Path: []string{"meta"}, Payload: metaWithA},
			{Type: OpAddToSet, Path: []string{"meta", "tags"}, Payload: a.NewString("b")},
		}}},
	}))
	assert.Equal(t, `["a","b"]`, c.Get(ctx, testDS, "r2").Get("meta", "tags").String())

	require.NoError(t, c.ApplyChange(ctx, Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v6",
		Records: []RecordChange{{Id: "r2", Ops: []Op{{Type: OpSet, Path: []string{"meta"}, Payload: emptyMeta}}}},
	}))
	require.NoError(t, c.ApplyChange(ctx, Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v7",
		Records: []RecordChange{{Id: "r2", Ops: []Op{
			{Type: OpUnset, Path: []string{"meta"}},
			{Type: OpAddToSet, Path: []string{"meta", "tags"}, Payload: a.NewString("c")},
		}}},
	}))
	assert.Equal(t, `["c"]`, c.Get(ctx, testDS, "r2").Get("meta", "tags").String())
}

func TestSets_WideRowScalarWriteSkipsPreVerSnapshot(t *testing.T) {
	a := &anyenc.Arena{}
	const width = 200
	rec := a.NewObject()
	rec.Set(IdField, a.NewString("r1"))
	ver := a.NewObject()
	ver.Set(IdField, a.NewString("v00000"))
	for i := 0; i < width; i++ {
		k := fmt.Sprintf("p%03d", i)
		rec.Set(k, a.NewString("v"))
		ver.Set(k, a.NewString(fmt.Sprintf("v0%04d", i+1)))
	}
	rec.Set(VersionsKey, ver)
	existing := anyenc.MustParse(rec.MarshalTo(nil))

	pvc := &preVerCache{}
	m := &recordModifier{}
	ch := &Change{ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "w00001"}
	rc := &RecordChange{Id: "r1", Ops: []Op{{
		Type: OpSet, Path: []string{"p042"}, Payload: a.NewString("w"),
	}}}
	m.set(recordApplyIn{
		handler:  DefaultHandler{},
		setRules: newSetPathRules(defaultSetSchema(), DefaultHandler{}, true),
		pvc:      pvc,
		ch:       ch,
		id:       "r1",
		rc:       rc,
	}, &Sink{})
	_, changed, err := m.Modify(&anyenc.Arena{}, existing)
	require.NoError(t, err)
	assert.True(t, changed)
	assert.Nil(t, pvc.arena, "scalar write on a wide row must never allocate a preVer snapshot")
	assert.Empty(t, pvc.byHead)

	// Controller-level sanity: width=200 vs width=4 on the same schema allocates identically per scalar write.
	measureAtWidth := func(n int) float64 {
		c := newSetTestController(t, defaultSetSchema(), DefaultHandler{})
		initOps := make([]Op, 0, n)
		for i := 0; i < n; i++ {
			initOps = append(initOps, Op{
				Type: OpSet, Path: []string{fmt.Sprintf("p%03d", i)}, Payload: a.NewString("v"),
			})
		}
		require.NoError(t, c.ApplyChange(ctx, Change{
			ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v00000",
			Records: []RecordChange{{Id: "r1", Upsert: true, Ops: initOps}},
		}))
		for i := 0; i < n; i++ {
			require.NoError(t, c.ApplyChange(ctx, Change{
				ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: VersionId(fmt.Sprintf("v0%04d", i+1)),
				Records: []RecordChange{{Id: "r1", Ops: []Op{{
					Type: OpSet, Path: []string{fmt.Sprintf("p%03d", i)}, Payload: a.NewString("v2"),
				}}}},
			}))
		}
		seq := 0
		return testing.AllocsPerRun(100, func() {
			seq++
			ch := Change{
				ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: VersionId(fmt.Sprintf("w%05d", seq)),
				Records: []RecordChange{{Id: "r1", Ops: []Op{{
					Type: OpSet, Path: []string{"p000"}, Payload: a.NewString("w"),
				}}}},
			}
			if err := c.ApplyChange(ctx, ch); err != nil {
				t.Fatal(err)
			}
		})
	}
	narrow := measureAtWidth(4)
	wide := measureAtWidth(200)
	assert.LessOrEqual(t, wide-narrow, 50.0, "narrow=%.1f wide=%.1f (eager clone adds ~200 allocs)", narrow, wide)
}

func TestSets_PersistedSetSubtreeWithoutSchema(t *testing.T) {
	a := &anyenc.Arena{}
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "persisted_set.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	cWith, err := NewController(ctx, "obj1", db, HandlerReg{
		Name: testDS, Handler: DefaultHandler{}, Schema: defaultSetSchema(),
	})
	require.NoError(t, err)
	require.NoError(t, cWith.ApplyChange(ctx, Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v3",
		Records: []RecordChange{{Id: "r1", Upsert: true, Ops: []Op{
			{Type: OpSet, Path: []string{"meta", "tags"}, Payload: makeStringSetArray(a, "early")},
		}}},
	}))
	require.NoError(t, cWith.ApplyChange(ctx, Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v4",
		Records: []RecordChange{{Id: "r1", Ops: []Op{
			{Type: OpAddToSet, Path: []string{"meta", "tags"}, Payload: a.NewString("late")},
		}}},
	}))

	cRaw, err := NewController(ctx, "obj1", db, HandlerReg{
		Name: testDS, Handler: DefaultHandler{}, Schema: schema.Dataset{Dynamic: true},
	})
	require.NoError(t, err)
	require.NoError(t, cRaw.ApplyChange(ctx, Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v2",
		Records: []RecordChange{{Id: "r1", Ops: []Op{
			{Type: OpUnset, Path: []string{"meta"}},
		}}},
	}))
	assert.Equal(t, `["early","late"]`, cRaw.Get(ctx, testDS, "r1").Get("meta", "tags").String())
	assert.Equal(t, "v3", cRaw.Get(ctx, testDS, "r1").GetString(VersionsKey, "meta", "tags", setBaseKey))
}

func TestSets_CrossKindAndInvalidElementValidation(t *testing.T) {
	a := &anyenc.Arena{}
	sh, err := NewSchemaHandler(defaultSetSchema())
	require.NoError(t, err)

	for _, handlerCase := range []struct {
		name string
		h    Handler
	}{
		{"default_handler", DefaultHandler{}},
		{"schema_handler", sh},
	} {
		t.Run(handlerCase.name, func(t *testing.T) {
			c := newSetTestController(t, defaultSetSchema(), handlerCase.h)
			require.NoError(t, c.ApplyChange(ctx, Change{
				ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v1",
				Records: []RecordChange{{Id: "r1", Upsert: true, Ops: []Op{
					{Type: OpSet, Path: []string{"tags"}, Payload: makeStringSetArray(a, "seed")},
				}}},
			}))

			badMeta := a.NewObject()
			badMeta.Set("tags", a.NewString("not-array"))

			nanArr := makeSetArray(a, a.NewNumberFloat64(math.NaN()))
			badMetaNaN := a.NewObject()
			badMetaNaN.Set("tags", nanArr)

			badInner := a.NewObject()
			badInner.Set("inner", a.NewString("not-obj"))

			badOps := []Op{
				{Type: OpInc, Path: []string{"tags"}, Payload: a.NewNumberInt(1)},
				{Type: OpIncGated, Path: []string{"tags"}, Payload: a.NewNumberInt(1)},
				{Type: OpSet, Path: []string{"tags"}, Payload: a.NewString("not-array")},
				{Type: OpSet, Path: []string{"tags", "0"}, Payload: a.NewString("deep")},
				{Type: OpUnset, Path: []string{"tags", "0"}},
				{Type: OpAddToSet, Path: []string{"tags", "0"}, Payload: a.NewString("deep")},
				{Type: OpPull, Path: []string{"tags", "0"}, Payload: a.NewString("deep")},
				{Type: OpAddToSet, Path: []string{"meta"}, Payload: a.NewString("above")},
				{Type: OpPull, Path: []string{"meta"}, Payload: a.NewString("above")},
				{Type: OpSet, Path: []string{"meta"}, Payload: a.NewString("not-obj")},
				{Type: OpSet, Path: []string{"meta"}, Payload: badInner},
				{Type: OpAddToSet, Path: []string{"tags"}, Payload: a.NewNumberFloat64(math.NaN())},
				{Type: OpPull, Path: []string{"tags"}, Payload: a.NewNumberFloat64(math.NaN())},
				{Type: OpSet, Path: []string{"tags"}, Payload: nanArr},
				{Type: OpSet, Path: []string{"meta"}, Payload: badMeta},
				{Type: OpSet, Path: []string{"meta"}, Payload: badMetaNaN},
			}
			for i, badOp := range badOps {
				ch := Change{
					ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion,
					VersionId: VersionId("v2" + string(rune('a'+i))),
					Records:   []RecordChange{{Id: "r1", Ops: []Op{badOp}}},
				}
				assert.ErrorIsf(t, c.PreValidateLocal(ctx, &ch), ErrValidation, "PreValidateLocal op %d (%s)", i, badOp.Type)
				res, err := c.ApplyChangeWithResult(ctx, ch)
				require.NoError(t, err)
				require.Lenf(t, res.Rejections, 1, "ApplyChange op %d (%s)", i, badOp.Type)
				assert.ErrorIs(t, res.Rejections[0].Err, ErrValidation)
				assert.False(t, res.Records[0].Wrote)
			}

			// Multi-field salvage keeps valid sibling keys while rejecting bad set keys.
			multi := a.NewObject()
			multi.Set("tags.0", a.NewString("bad"))
			multi.Set("note", a.NewString("good"))
			res, err := c.ApplyChangeWithResult(ctx, Change{
				ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v9",
				Records: []RecordChange{{Id: "r1", Ops: []Op{{Type: OpSet, Payload: multi}}}},
			})
			require.NoError(t, err)
			require.Len(t, res.Rejections, 1)
			assert.Equal(t, "good", c.Get(ctx, testDS, "r1").GetString("note"))
			assert.Equal(t, `["seed"]`, c.Get(ctx, testDS, "r1").Get("tags").String())
		})
	}
}

func TestSets_DynamicAdditiveRemainsFreeAtApply(t *testing.T) {
	a := &anyenc.Arena{}
	dynAdd := schema.Dataset{
		Dynamic: true,
		IdRule:  schema.IdUser,
		Fields: []schema.Field{
			{Id: "tags", Schema: schema.Leaf(schema.KindArray), Additive: true, MutableBy: schema.MutableByAnyone},
		},
	}
	sh, err := NewSchemaHandler(dynAdd)
	require.NoError(t, err)
	c := newSetTestController(t, dynAdd, sh)

	// Pre-declaration scalar write to an Additive field on a Dynamic dataset still applies cleanly.
	chScalar := Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v1",
		Records: []RecordChange{{Id: "r1", Upsert: true, Ops: []Op{
			{Type: OpSet, Path: []string{"tags"}, Payload: a.NewString("legacy-scalar")},
		}}},
	}
	// PreValidateLocal rejects non-array locally, while ApplyChange accepts it for replica convergence.
	assert.ErrorIs(t, c.PreValidateLocal(ctx, &chScalar), ErrValidation)
	res, err := c.ApplyChangeWithResult(ctx, chScalar)
	require.NoError(t, err)
	assert.Empty(t, res.Rejections)
	assert.Equal(t, "legacy-scalar", c.Get(ctx, testDS, "r1").GetString("tags"))
}

type deriveProjectSetHandler struct {
	DefaultHandler
	sibDS string
}

func (h deriveProjectSetHandler) BeforeModify(_ *ChangeCtx, _ *RecordChange, op *Op, sink *Sink) error {
	if len(op.Path) == 1 && op.Path[0] == "tags" {
		a := &anyenc.Arena{}
		// Derived add + mixed valid/invalid multi-field derived op.
		sink.Derive(Op{Type: OpAddToSet, Path: []string{"tags"}, Payload: a.NewString("derived")})
		badDerived := a.NewObject()
		badDerived.Set("tags.0", a.NewString("bad"))
		badDerived.Set("note", a.NewString("derived-ok"))
		sink.Derive(Op{Type: OpSet, Payload: badDerived})

		// Emit two Once:false sibling writes to the same sibling record + an invalid multi-field sibling key.
		sink.Project(h.sibDS, RecordChange{
			Id: "s1", Upsert: true,
			Ops: []Op{{Type: OpAddToSet, Path: []string{"tags"}, Payload: a.NewString("p1")}},
		})
		badSib := a.NewObject()
		badSib.Set("tags.0", a.NewString("bad"))
		badSib.Set("note", a.NewString("sib-ok"))
		sink.Project(h.sibDS, RecordChange{
			Id: "s1", Upsert: true,
			Ops: []Op{
				{Type: OpAddToSet, Path: []string{"tags"}, Payload: a.NewString("p2")},
				{Type: OpSet, Payload: badSib},
			},
		})
	}
	return nil
}

func TestSets_IntraChangeCreateAncestorUnsetAndDerivedSiblingEdges(t *testing.T) {
	a := &anyenc.Arena{}

	// 1. Creating upsert with [OpSet meta.tags ["x"], OpUnset meta] converges with concurrent creating upsert on another field.
	c0 := Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v0",
		Records: []RecordChange{{Id: "r1", Upsert: true, Ops: []Op{
			{Type: OpSet, Path: []string{"note"}, Payload: a.NewString("init")},
		}}},
	}
	c1 := Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v1",
		Records: []RecordChange{{Id: "r1", Upsert: true, Ops: []Op{
			{Type: OpSet, Path: []string{"meta", "tags"}, Payload: makeStringSetArray(a, "x")},
			{Type: OpUnset, Path: []string{"meta"}},
		}}},
	}
	rec := runBothOrders(t, nil, c0, c1)
	assert.Nil(t, rec.Get("meta"), "intra-change OpUnset meta must clear meta.tags whether creating or updating")

	// 2. Intra-change OpSet(tags) + OpAddToSet(tags) keeps scalar _ver.tags; localTags preserves explicit version.
	ctrl := newSetTestController(t, defaultSetSchema(), nil)
	require.NoError(t, ctrl.ApplyChange(ctx, Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v1",
		Records: []RecordChange{{Id: "r1", Upsert: true, Ops: []Op{
			{Type: OpSet, Path: []string{"tags"}, Payload: makeStringSetArray(a, "a")},
			{Type: OpAddToSet, Path: []string{"tags"}, Payload: a.NewString("b")},
		}}},
	}))
	require.NoError(t, ctrl.ApplyChange(ctx, Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "!0001", Route: RouteLocal,
		Records: []RecordChange{{Id: "r1", Ops: []Op{
			{Type: OpAddToSet, Path: []string{"localTags"}, Payload: a.NewString("loc1")},
		}}},
	}))
	got := ctrl.Get(ctx, testDS, "r1")
	assert.Equal(t, `["a","b"]`, got.Get("tags").String())
	assert.Equal(t, "v1", got.GetString(VersionsKey, "tags"))
	assert.Equal(t, `["loc1"]`, got.Get("localTags").String())
	assert.True(t, HasExplicitRecordVersion(got, "localTags"))
	assert.Equal(t, VersionId("!0001"), GetRecordVersion(got, "localTags"))

	// 3. SchemaHandler BeforeCreate rejects OpPull with NaN or non-array target by dropping the creating record.
	sh, err := NewSchemaHandler(defaultSetSchema())
	require.NoError(t, err)
	sc := newSetTestController(t, defaultSetSchema(), sh)
	for i, badCreateOp := range []Op{
		{Type: OpPull, Path: []string{"tags"}, Payload: a.NewNumberFloat64(math.NaN())},
		{Type: OpPull, Path: []string{"note"}, Payload: a.NewString("x")},
	} {
		chBadCreate := Change{
			ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: VersionId("vc" + string(rune('0'+i))),
			Records: []RecordChange{{Id: "bad", Upsert: true, Ops: []Op{badCreateOp}}},
		}
		assert.ErrorIs(t, sc.PreValidateLocal(ctx, &chBadCreate), ErrValidation)
		resCreate, aerr := sc.ApplyChangeWithResult(ctx, chBadCreate)
		require.NoError(t, aerr)
		assert.Nil(t, sc.Get(ctx, testDS, "bad"))
		require.Len(t, resCreate.Rejections, 1)
		assert.Equal(t, -1, resCreate.Rejections[0].OpIndex)
	}

	// 4. Sink.Derive and Sink.Project preserve preVer and filter invalid multi-field keys.
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "sib.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	ds := defaultSetSchema()
	dc, err := NewController(ctx, "obj1", db,
		HandlerReg{Name: testDS, Handler: deriveProjectSetHandler{sibDS: "sib"}, Schema: ds},
		HandlerReg{Name: "sib", Handler: DefaultHandler{}, Schema: ds},
	)
	require.NoError(t, err)
	require.NoError(t, dc.ApplyChange(ctx, Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v1",
		Records: []RecordChange{{Id: "r1", Upsert: true, Ops: []Op{
			{Type: OpSet, Path: []string{"tags"}, Payload: makeStringSetArray(a, "init")},
		}}},
	}))
	require.NoError(t, dc.ApplyChange(ctx, Change{
		ObjectId: "obj1", Dataset: testDS, DataVersion: testDataVersion, VersionId: "v2",
		Records: []RecordChange{{Id: "r1", Ops: []Op{
			{Type: OpSet, Path: []string{"tags"}, Payload: makeStringSetArray(a, "base")},
		}}},
	}))
	r1 := dc.Get(ctx, testDS, "r1")
	assert.Equal(t, `["base","derived"]`, r1.Get("tags").String())
	assert.Equal(t, "derived-ok", r1.GetString("note"))

	s1 := dc.Get(ctx, "sib", "s1")
	require.NotNil(t, s1)
	assert.Equal(t, `["p1","p2"]`, s1.Get("tags").String())
	assert.Equal(t, "sib-ok", s1.GetString("note"))
}
