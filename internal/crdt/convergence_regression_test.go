package crdt

// Cross-peer convergence regressions: each test applies the same change
// set in two delivery orders (concurrent DAG branches arrive in either
// order) and asserts the final user-visible state is identical. The
// guarded invariants:
//
//  1. Compaction never claims a version for never-written fields — a
//     concurrent lower-version write to a fresh field lands regardless
//     of when peers compact.
//  2. A broad subtree $set/$unset merges per-leaf instead of gating
//     against any aggregate of the leaf versions below the path.
//  3. Splitting a collapsed `_ver` ancestor propagates its version onto
//     created intermediates, preserving coverage of unenumerated deeper
//     siblings.
//  4. A landed leaf $unset leaves an object at every ancestor, like a
//     landed leaf $set, so the shape of a position is the same whichever
//     of them arrives first.
//  5. A tombstone's `_ver.id` is the lower of the creation marker and the
//     delete version, whichever of the create and the delete lands first.

import (
	"fmt"
	"testing"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// applyOrders runs the same changes in two orders on fresh controllers and
// requires both final records to be equal; returns the converged record.
func applyOrders(t *testing.T, orderA, orderB []Change) map[string]any {
	t.Helper()
	stA := newTestController(t)
	for _, ch := range orderA {
		require.NoError(t, stA.ApplyChange(ctx, ch))
	}
	recA := canonicalRecord(stA.Get(ctx, testDS, "r1"))

	stB := newTestController(t)
	for _, ch := range orderB {
		require.NoError(t, stB.ApplyChange(ctx, ch))
	}
	recB := canonicalRecord(stB.Get(ctx, testDS, "r1"))

	require.Equal(t, recA, recB, "delivery orders diverged")
	return recA
}

// applyAllOrders applies prefix and then every permutation of concurrent
// on fresh controllers, requires all final records to be equal, `_ver`
// included, and returns the converged record without `_ver`.
func applyAllOrders(t *testing.T, prefix []Change, concurrent ...Change) map[string]any {
	t.Helper()
	var (
		ref     map[string]any
		refVer  any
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
		st := newTestController(t)
		for _, ch := range prefix {
			require.NoError(t, st.ApplyChange(ctx, ch))
		}
		for _, i := range perm {
			require.NoError(t, st.ApplyChange(ctx, concurrent[i]))
		}
		rec := st.Get(ctx, testDS, "r1")
		got, gotVer := canonicalRecord(rec), anyencToGo(rec.Get(VersionsKey))
		if ref == nil {
			ref, refVer, refPerm = got, gotVer, perm
			return
		}
		require.Equalf(t, ref, got, "order %v diverged from order %v", perm, refPerm)
		require.Equalf(t, refVer, gotVer, "_ver: order %v diverged from order %v", perm, refPerm)
	}
	all := make([]int, len(concurrent))
	for i := range all {
		all[i] = i
	}
	permute(nil, all)
	return ref
}

// Regression #1: a multi-field $set whose fields share one version must not
// claim authority over fresh fields — a concurrent older write to a field
// nobody wrote must land regardless of delivery order.
func TestConvergence_FreshFieldNotGatedBySharedVersionSiblings(t *testing.T) {
	g := newVersionGen()
	v1 := g.Next() // create {a:1}
	v2 := g.Next() // concurrent: $set e=9
	v3 := g.Next() // multi-field $set {x,y} — two siblings share v3

	arena := &anyenc.Arena{}
	create := makeUpsert(v1, "r1", Op{Type: OpSet, Payload: recordPayload(arena, map[string]any{"a": 1})})
	setE := makeChange(v2, "r1", Op{Type: OpSet, Path: []string{"e"}, Payload: arena.NewNumberInt(9)})
	setXY := makeChange(v3, "r1", Op{Type: OpSet, Payload: recordPayload(arena, map[string]any{"x": 1, "y": 2})})

	rec := applyOrders(t,
		[]Change{create, setXY, setE},
		[]Change{create, setE, setXY},
	)
	assert.Equal(t, float64(9), rec["e"], "fresh-field write must land in both orders")
}

// Regression #2: broad subtree $set racing per-leaf $sets converges to the
// per-leaf merge in every delivery order.
func TestConvergence_BroadSubtreeSetVsLeafWrites(t *testing.T) {
	g := newVersionGen()
	v1 := g.Next() // create
	v2 := g.Next() // $set a.c = 1
	v3 := g.Next() // $set a = {z:9} (broad, version between the leaf writes)
	v4 := g.Next() // $set a.d = 2

	arena := &anyenc.Arena{}
	create := makeUpsert(v1, "r1", Op{Type: OpSet, Payload: recordPayload(arena, map[string]any{"other": 1})})
	setAC := makeChange(v2, "r1", Op{Type: OpSet, Path: []string{"a", "c"}, Payload: arena.NewNumberInt(1)})
	setA := makeChange(v3, "r1", Op{Type: OpSet, Path: []string{"a"}, Payload: recordPayload(arena, map[string]any{"z": 9})})
	setAD := makeChange(v4, "r1", Op{Type: OpSet, Path: []string{"a", "d"}, Payload: arena.NewNumberInt(2)})

	rec := applyOrders(t,
		[]Change{create, setAC, setAD, setA},
		[]Change{create, setA, setAC, setAD},
	)
	// c@v2 superseded by the broad v3 replace; d@v4 beats it; z lands.
	assert.Equal(t, map[string]any{"z": float64(9), "d": float64(2)}, rec["a"])
}

// Regression #2b: a broad scalar $set with a surviving newer leaf is
// superseded per-leaf — the survivors keep the position an object, in both
// orders.
func TestConvergence_BroadScalarSetVsNewerLeaf(t *testing.T) {
	g := newVersionGen()
	v1 := g.Next() // create
	v2 := g.Next() // $set a = 5 (scalar, older)
	v3 := g.Next() // $set a.c = 7 (leaf, newer)

	arena := &anyenc.Arena{}
	create := makeUpsert(v1, "r1", Op{Type: OpSet, Payload: recordPayload(arena, map[string]any{"other": 1})})
	setScalar := makeChange(v2, "r1", Op{Type: OpSet, Path: []string{"a"}, Payload: arena.NewNumberInt(5)})
	setLeaf := makeChange(v3, "r1", Op{Type: OpSet, Path: []string{"a", "c"}, Payload: arena.NewNumberInt(7)})

	rec := applyOrders(t,
		[]Change{create, setScalar, setLeaf},
		[]Change{create, setLeaf, setScalar},
	)
	assert.Equal(t, map[string]any{"c": float64(7)}, rec["a"])
}

// Regression #2c: broad $unset racing a newer leaf write keeps the
// surviving leaf and removes the rest, in both orders.
func TestConvergence_BroadUnsetVsNewerLeaf(t *testing.T) {
	g := newVersionGen()
	v1 := g.Next() // create with a = {c:1, d:2}
	v2 := g.Next() // $unset a (broad)
	v3 := g.Next() // $set a.c = 7 (newer leaf)

	arena := &anyenc.Arena{}
	create := makeUpsert(v1, "r1", Op{Type: OpSet, Payload: recordPayload(arena, map[string]any{
		"a.c": 1, "a.d": 2,
	})})
	unsetA := makeChange(v2, "r1", Op{Type: OpUnset, Path: []string{"a"}})
	setAC := makeChange(v3, "r1", Op{Type: OpSet, Path: []string{"a", "c"}, Payload: arena.NewNumberInt(7)})

	rec := applyOrders(t,
		[]Change{create, unsetA, setAC},
		[]Change{create, setAC, unsetA},
	)
	// d@v1 is removed by the unset@v2; c@v3 survives it.
	assert.Equal(t, map[string]any{"c": float64(7)}, rec["a"])
}

// Regression #3: splitting a collapsed ancestor must preserve the collapsed
// version's coverage of unenumerated deeper siblings — an older concurrent
// write below the split point stays gated in both orders.
func TestConvergence_ExpansionPreservesAncestorCoverage(t *testing.T) {
	g := newVersionGen()
	v1 := g.Next() // create
	v2 := g.Next() // concurrent older: $set a.b.y = 9
	v3 := g.Next() // broad $set a = {b:{y:1}} (collapses _ver.a to v3)
	v4 := g.Next() // finer: $set a.b.x = 5 (splits the collapsed a)

	arena := &anyenc.Arena{}
	create := makeUpsert(v1, "r1", Op{Type: OpSet, Payload: recordPayload(arena, map[string]any{"other": 1})})
	setY := makeChange(v2, "r1", Op{Type: OpSet, Path: []string{"a", "b", "y"}, Payload: arena.NewNumberInt(9)})
	setA := makeChange(v3, "r1", Op{Type: OpSet, Path: []string{"a"}, Payload: recordPayload(arena, map[string]any{"b": map[string]any{"y": 1}})})
	setX := makeChange(v4, "r1", Op{Type: OpSet, Path: []string{"a", "b", "x"}, Payload: arena.NewNumberInt(5)})

	rec := applyOrders(t,
		[]Change{create, setA, setX, setY}, // split first, old write last
		[]Change{create, setY, setA, setX}, // old write first
	)
	// y was authoritatively written by the broad set at v3; the concurrent
	// older y@v2 must stay gated even after x@v4 split the collapsed entry.
	assert.Equal(t, map[string]any{"b": map[string]any{"y": float64(1), "x": float64(5)}}, rec["a"])
}

// Regression #4a: a newer leaf $unset racing an older broad $unset leaves
// an empty object at the parent in both orders.
func TestConvergence_BroadUnsetVsNewerLeafUnset(t *testing.T) {
	g := newVersionGen()
	v1 := g.Next() // create with a = {y:1}
	v2 := g.Next() // $unset a (broad, older)
	v3 := g.Next() // $unset a.y (leaf, newer)

	arena := &anyenc.Arena{}
	create := makeUpsert(v1, "r1", Op{Type: OpSet, Payload: recordPayload(arena, map[string]any{"a.y": 1})})
	unsetA := makeChange(v2, "r1", Op{Type: OpUnset, Path: []string{"a"}})
	unsetAY := makeChange(v3, "r1", Op{Type: OpUnset, Path: []string{"a", "y"}})

	rec := applyAllOrders(t, []Change{create}, unsetA, unsetAY)
	assert.Equal(t, map[string]any{}, rec["a"])
}

// Regression #4b: a newer leaf $unset racing an older broad scalar $set
// supersedes the scalar, like a newer leaf $set does.
func TestConvergence_BroadScalarSetVsNewerLeafUnset(t *testing.T) {
	g := newVersionGen()
	v1 := g.Next() // create
	v2 := g.Next() // $set a = "s" (scalar, older)
	v3 := g.Next() // $unset a.y (leaf, newer)

	arena := &anyenc.Arena{}
	create := makeUpsert(v1, "r1", Op{Type: OpSet, Payload: recordPayload(arena, map[string]any{"other": 1})})
	setScalar := makeChange(v2, "r1", Op{Type: OpSet, Path: []string{"a"}, Payload: arena.NewString("s")})
	unsetAY := makeChange(v3, "r1", Op{Type: OpUnset, Path: []string{"a", "y"}})

	rec := applyAllOrders(t, []Change{create}, setScalar, unsetAY)
	assert.Equal(t, map[string]any{}, rec["a"])
}

// Regression #4c: a leaf $set and a newer leaf $unset of the same key over
// an older broad write converge whatever the broad write was. The record
// after the broad write and the leaf $set is the same for every base, so
// the leaf $unset cannot restore it.
func TestConvergence_LeafSetAndUnsetOverBroadWrite(t *testing.T) {
	arena := &anyenc.Arena{}
	bases := map[string]Op{
		"unset":  {Type: OpUnset, Path: []string{"a"}},
		"scalar": {Type: OpSet, Path: []string{"a"}, Payload: arena.NewString("s")},
		"empty":  {Type: OpSet, Path: []string{"a"}, Payload: arena.NewObject()},
		"object": {Type: OpSet, Path: []string{"a"}, Payload: recordPayload(arena, map[string]any{"y": 1})},
	}
	for name, base := range bases {
		t.Run(name, func(t *testing.T) {
			g := newVersionGen()
			v1 := g.Next() // create
			v2 := g.Next() // broad write on a
			v3 := g.Next() // $set a.y = 7
			v4 := g.Next() // $unset a.y

			create := makeUpsert(v1, "r1", Op{Type: OpSet, Payload: recordPayload(arena, map[string]any{"other": 1})})
			broad := makeChange(v2, "r1", base)
			setAY := makeChange(v3, "r1", Op{Type: OpSet, Path: []string{"a", "y"}, Payload: arena.NewNumberInt(7)})
			unsetAY := makeChange(v4, "r1", Op{Type: OpUnset, Path: []string{"a", "y"}})

			rec := applyAllOrders(t, []Change{create}, broad, setAY, unsetAY)
			assert.Equal(t, map[string]any{}, rec["a"])
		})
	}
}

// Regression #4d: every scenario of three concurrent $set/$unset ops on
// one subtree, down to depth 3, converges in all delivery orders — on the
// user content and on the version every path resolves to.
func TestConvergence_ExhaustiveNestedSetUnset(t *testing.T) {
	pa := &anyenc.Arena{}
	obj := func(k string, v *anyenc.Value) *anyenc.Value {
		o := pa.NewObject()
		o.Set(k, v)
		return o
	}
	set := func(v *anyenc.Value, path ...string) Op { return Op{Type: OpSet, Path: path, Payload: v} }
	unset := func(path ...string) Op { return Op{Type: OpUnset, Path: path} }
	ops := []Op{
		set(pa.NewString("s"), "a"), set(pa.NewObject(), "a"), set(obj("x", pa.NewNumberInt(1)), "a"),
		set(obj("b", obj("x", pa.NewNumberInt(1))), "a"), unset("a"),
		set(pa.NewNumberInt(2), "a", "x"), unset("a", "x"),
		set(pa.NewNumberInt(3), "a", "y"), unset("a", "y"),
		set(pa.NewString("m"), "a", "b"), set(pa.NewObject(), "a", "b"),
		set(obj("x", pa.NewNumberInt(4)), "a", "b"), unset("a", "b"),
		set(pa.NewNumberInt(5), "a", "b", "x"), unset("a", "b", "x"),
	}
	lookups := [][]string{{"a"}, {"a", "x"}, {"a", "y"}, {"a", "z"}, {"a", "b"}, {"a", "b", "x"}, {"a", "b", "y"}}
	versions := []VersionId{"v1", "v2", "v3"}
	orders := [][3]int{{0, 1, 2}, {0, 2, 1}, {1, 0, 2}, {1, 2, 0}, {2, 0, 1}, {2, 1, 0}}

	// apply runs scenario (one op per version) in the given order on a
	// bare record and renders the content and the version lookups.
	apply := func(scenario, order [3]int) string {
		a := &anyenc.Arena{}
		rec := newRecord(a, "r1", "v0")
		for _, i := range order {
			applyOp(a, rec, Change{VersionId: versions[i]}, ops[scenario[i]])
			compactVersions(a, rec)
		}
		out := fmt.Sprint(canonicalRecord(rec))
		for _, path := range lookups {
			out += "|" + string(GetRecordVersion(rec, path...))
		}
		return out
	}
	describe := func(scenario [3]int) string {
		var out string
		for i, o := range scenario {
			out += fmt.Sprintf(" %s:%s %v", versions[i], ops[o].Type, ops[o].Path)
			if ops[o].Payload != nil {
				out += "=" + ops[o].Payload.String()
			}
		}
		return out
	}
	for i := range ops {
		for j := range ops {
			for k := range ops {
				scenario := [3]int{i, j, k}
				ref := apply(scenario, orders[0])
				for _, order := range orders[1:] {
					require.Equalf(t, ref, apply(scenario, order), "scenario%s: order %v diverged from %v", describe(scenario), order, orders[0])
				}
			}
		}
	}
}

// Regression #5a: a delete below the creation marker, racing the create it
// never saw, leaves the same tombstone in both orders.
func TestConvergence_BlindDeleteVsCreate(t *testing.T) {
	g := newVersionGen()
	vDelete := g.Next()
	vCreate := g.Next()

	arena := &anyenc.Arena{}
	create := makeUpsert(vCreate, "r1", Op{Type: OpSet, Payload: recordPayload(arena, map[string]any{"name": "x"})})
	del := makeChange(vDelete, "r1", Op{Type: OpDelete})
	del.Timestamp = 100

	for _, order := range [][]Change{{create, del}, {del, create}} {
		st := newTestController(t)
		for _, ch := range order {
			require.NoError(t, st.ApplyChange(ctx, ch))
		}
		rec := st.Get(ctx, testDS, "r1")
		require.True(t, isTombstone(rec))
		assert.Equal(t, vDelete, GetRecordVersion(rec, IdField))
		assert.Equal(t, vDelete, GetRecordVersion(rec, "name"))
	}
}

// Regression #5b: an upsert delete below the creation marker lowers it on
// the first apply, so a replay of the same delete changes nothing.
func TestConvergence_UpsertDeleteReplayIsIdempotent(t *testing.T) {
	g := newVersionGen()
	vDelete := g.Next()
	vCreate := g.Next()

	arena := &anyenc.Arena{}
	create := makeUpsert(vCreate, "r1", Op{Type: OpSet, Payload: recordPayload(arena, map[string]any{"name": "x"})})
	del := makeUpsert(vDelete, "r1", Op{Type: OpDelete})

	st := newTestController(t)
	require.NoError(t, st.ApplyChange(ctx, create))
	require.NoError(t, st.ApplyChange(ctx, del))
	first := st.Get(ctx, testDS, "r1").String()
	assert.Equal(t, vDelete, GetRecordVersion(st.Get(ctx, testDS, "r1"), IdField))

	require.NoError(t, st.ApplyChange(ctx, del))
	assert.Equal(t, first, st.Get(ctx, testDS, "r1").String())
}
