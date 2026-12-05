package properties_test

import (
	"context"
	"fmt"
	"math"
	"testing"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/lexid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/properties"
	"github.com/anyproto/any-sync-sdk/internal/schema"
	"github.com/anyproto/any-sync-sdk/internal/types"
	anytype "github.com/anyproto/any-sync-sdk/internal/types/any"
)

// membershipRegistry is the shared schema for the convergence cases:
// the two membership fields plus a string property on the definition
// under test.
func membershipRegistry(ownerId string) *types.StubRegistry {
	reg := &types.StubRegistry{}
	reg.Set(typeAny, anytype.FieldType, schema.KindString)
	reg.Set(typeAny, anytype.FieldCollections, schema.KindArray)
	reg.Set(ownerId, "p1", schema.KindString)
	return reg
}

// lexIds yields an increasing VersionId sequence.
func lexIds() func() crdt.VersionId {
	lx := lexid.Must(lexid.CharsAllNoEscape, 4, 100)
	prev := ""
	return func() crdt.VersionId { prev = lx.Next(prev); return crdt.VersionId(prev) }
}

// TestProperties_DetachConcurrentWriteReattach_Converges is the
// end-to-end proof of the orphan-resurrection decision
// (docs/data-structure.md § Orphan values): one peer removes a collection while
// another concurrently writes a value under it; after both peers see
// both changes (in opposite orders) they converge, the value survives
// as orphan, and re-adding reveals the identical value on both.
//
// Nothing else tests this scenario; a future apply-side membership guard would break this test.
func TestProperties_DetachConcurrentWriteReattach_Converges(t *testing.T) {
	ctx := context.Background()

	const userC = "userC"
	reg := membershipRegistry(userC)

	next := lexIds()
	vCreate := next()
	vDetach := next()
	vWrite := next() // vWrite > vDetach > vCreate

	a := &anyenc.Arena{}
	collArr := a.NewArray()
	collArr.SetArrayItem(0, a.NewString(userC))

	// Causally-first create: object is in userC and holds userC.p1.
	create := makeChange(vCreate, testObjectId, true,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, anytype.FieldCollections}, Payload: collArr},
		crdt.Op{Type: crdt.OpSet, Path: []string{userC, "p1"}, Payload: a.NewString("old")},
	)
	// Bob removes userC. Alice writes a new value under userC — concurrent.
	detach := makeChange(vDetach, testObjectId, false,
		crdt.Op{Type: crdt.OpPull, Path: []string{typeAny, anytype.FieldCollections}, Payload: a.NewString(userC)},
	)
	write := makeChange(vWrite, testObjectId, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{userC, "p1"}, Payload: a.NewString("new")},
	)

	// Two peers receive the concurrent pair in opposite orders.
	peerA := newPropsController(t, reg) // write before learning of detach
	for _, ch := range []crdt.Change{create, write, detach} {
		require.NoError(t, peerA.ApplyChange(ctx, ch))
	}
	peerB := newPropsController(t, reg) // detach before learning of write
	for _, ch := range []crdt.Change{create, detach, write} {
		require.NoError(t, peerB.ApplyChange(ctx, ch))
	}

	inUserC := func(rec *anyenc.Value) bool {
		for _, v := range rec.GetArray(typeAny, anytype.FieldCollections) {
			if string(v.GetStringBytes()) == userC {
				return true
			}
		}
		return false
	}
	assertState := func(ctrl *crdt.Controller, who string, wantAttached bool) {
		rec := ctrl.Get(ctx, properties.Dataset, testObjectId)
		require.NotNil(t, rec, who)
		assert.Equal(t, "new", rec.GetString(userC, "p1"), who+": orphan value converged to LWW winner")
		assert.Equal(t, wantAttached, inUserC(rec), who+": userC membership")
	}

	// Removed on both, value survives as orphan, both identical.
	assertState(peerA, "peerA", false)
	assertState(peerB, "peerB", false)

	// Re-add userC on both peers — orphan resurfaces unchanged.
	reattach := makeChange(next(), testObjectId, false,
		crdt.Op{Type: crdt.OpAddToSet, Path: []string{typeAny, anytype.FieldCollections}, Payload: a.NewString(userC)},
	)
	require.NoError(t, peerA.ApplyChange(ctx, reattach))
	require.NoError(t, peerB.ApplyChange(ctx, reattach))
	assertState(peerA, "peerA after reattach", true)
	assertState(peerB, "peerB after reattach", true)
}

// TestProperties_RetypeConcurrentWrite_Converges is the same tolerance
// for the scalar slot: a retype and a concurrent write under the old
// type converge, the old namespace's values stay put as orphans, and
// retyping back reveals them unchanged.
func TestProperties_RetypeConcurrentWrite_Converges(t *testing.T) {
	ctx := context.Background()

	const oldT = "oldT"
	reg := membershipRegistry(oldT)

	next := lexIds()
	vCreate := next()
	vRetype := next()
	vWrite := next()

	a := &anyenc.Arena{}
	create := makeChange(vCreate, testObjectId, true,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, anytype.FieldType}, Payload: a.NewString(oldT)},
		crdt.Op{Type: crdt.OpSet, Path: []string{oldT, "p1"}, Payload: a.NewString("old")},
	)
	retype := makeChange(vRetype, testObjectId, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, anytype.FieldType}, Payload: a.NewString("newT")},
	)
	write := makeChange(vWrite, testObjectId, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{oldT, "p1"}, Payload: a.NewString("new")},
	)

	assertState := func(ctrl *crdt.Controller, who, wantType string) {
		rec := ctrl.Get(ctx, properties.Dataset, testObjectId)
		require.NotNil(t, rec, who)
		assert.Equal(t, "new", rec.GetString(oldT, "p1"), who+": orphan value converged to LWW winner")
		assert.Equal(t, wantType, rec.GetString(typeAny, anytype.FieldType), who+": type slot")
	}

	peerA := newPropsController(t, reg)
	for _, ch := range []crdt.Change{create, write, retype} {
		require.NoError(t, peerA.ApplyChange(ctx, ch))
	}
	peerB := newPropsController(t, reg)
	for _, ch := range []crdt.Change{create, retype, write} {
		require.NoError(t, peerB.ApplyChange(ctx, ch))
	}
	assertState(peerA, "peerA", "newT")
	assertState(peerB, "peerB", "newT")

	back := makeChange(next(), testObjectId, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, anytype.FieldType}, Payload: a.NewString(oldT)},
	)
	require.NoError(t, peerA.ApplyChange(ctx, back))
	require.NoError(t, peerB.ApplyChange(ctx, back))
	assertState(peerA, "peerA after retype back", oldT)
	assertState(peerB, "peerB after retype back", oldT)
}

func TestProperties_ConcurrentCollectionsAddPullAndParentUnset_Converges(t *testing.T) {
	ctx := context.Background()
	reg := membershipRegistry("userC")

	next := lexIds()
	vCreate := next()
	vPull := next()
	vAdd := next()
	vUnsetAny := next()
	vAddLate := next()

	a := &anyenc.Arena{}
	collArr := a.NewArray()
	collArr.SetArrayItem(0, a.NewString("colA"))

	create := makeChange(vCreate, testObjectId, true,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, anytype.FieldType}, Payload: a.NewString("userC")},
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, anytype.FieldCollections}, Payload: collArr},
	)
	pullCol := makeChange(vPull, testObjectId, false,
		crdt.Op{Type: crdt.OpPull, Path: []string{typeAny, anytype.FieldCollections}, Payload: a.NewString("colA")},
	)
	addCol := makeChange(vAdd, testObjectId, false,
		crdt.Op{Type: crdt.OpAddToSet, Path: []string{typeAny, anytype.FieldCollections}, Payload: a.NewString("colA")},
	)

	// Concurrent pull@vPull vs add@vAdd converges to ["colA"] in both arrival orders.
	peerA := newPropsController(t, reg)
	for _, ch := range []crdt.Change{create, pullCol, addCol} {
		require.NoError(t, peerA.ApplyChange(ctx, ch))
	}
	peerB := newPropsController(t, reg)
	for _, ch := range []crdt.Change{create, addCol, pullCol} {
		require.NoError(t, peerB.ApplyChange(ctx, ch))
	}
	assert.Equal(t, `["colA"]`, peerA.Get(ctx, properties.Dataset, testObjectId).Get(typeAny, anytype.FieldCollections).String())
	assert.Equal(t, `["colA"]`, peerB.Get(ctx, properties.Dataset, testObjectId).Get(typeAny, anytype.FieldCollections).String())

	// Inbound parent OpUnset(["any"])@vUnsetAny racing $addToSet(["any","collections"],"colB")@vAddLate converges.
	unsetAny := makeChange(vUnsetAny, testObjectId, false,
		crdt.Op{Type: crdt.OpUnset, Path: []string{typeAny}},
	)
	addLate := makeChange(vAddLate, testObjectId, false,
		crdt.Op{Type: crdt.OpAddToSet, Path: []string{typeAny, anytype.FieldCollections}, Payload: a.NewString("colB")},
	)
	require.NoError(t, peerA.ApplyChange(ctx, unsetAny))
	require.NoError(t, peerA.ApplyChange(ctx, addLate))

	require.NoError(t, peerB.ApplyChange(ctx, addLate))
	require.NoError(t, peerB.ApplyChange(ctx, unsetAny))

	assert.Equal(t, `["colB"]`, peerA.Get(ctx, properties.Dataset, testObjectId).Get(typeAny, anytype.FieldCollections).String())
	assert.Equal(t, `["colB"]`, peerB.Get(ctx, properties.Dataset, testObjectId).Get(typeAny, anytype.FieldCollections).String())
	assert.Nil(t, peerA.Get(ctx, properties.Dataset, testObjectId).Get(typeAny, anytype.FieldType))
	assert.Nil(t, peerB.Get(ctx, properties.Dataset, testObjectId).Get(typeAny, anytype.FieldType))

	// Higher parent OpUnset(["any"])@vUnsetWin beats older $addToSet@vAddLate in both arrival orders.
	vUnsetWin := next()
	unsetWin := makeChange(vUnsetWin, testObjectId, false,
		crdt.Op{Type: crdt.OpUnset, Path: []string{typeAny}},
	)
	require.NoError(t, peerA.ApplyChange(ctx, unsetWin))
	require.NoError(t, peerB.ApplyChange(ctx, unsetWin))
	require.NoError(t, peerB.ApplyChange(ctx, addLate))
	assert.Nil(t, peerA.Get(ctx, properties.Dataset, testObjectId).Get(typeAny))
	assert.Nil(t, peerB.Get(ctx, properties.Dataset, testObjectId).Get(typeAny))

	// Restore any.type so validation checks property values rather than membership.
	require.NoError(t, peerA.ApplyChange(ctx, makeChange(next(), testObjectId, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, anytype.FieldType}, Payload: a.NewString("userC")},
	)))

	// Invalid NaN element on declared array property is rejected across OpAddToSet, OpPull, OpSet, and ancestor OpSet.
	nanArr := a.NewArray()
	nanArr.SetArrayItem(0, a.NewNumberFloat64(math.NaN()))
	for _, badOp := range []crdt.Op{
		{Type: crdt.OpAddToSet, Path: []string{typeAny, anytype.FieldCollections}, Payload: a.NewNumberFloat64(math.NaN())},
		{Type: crdt.OpPull, Path: []string{typeAny, anytype.FieldCollections}, Payload: a.NewNumberFloat64(math.NaN())},
		{Type: crdt.OpSet, Path: []string{typeAny, anytype.FieldCollections}, Payload: nanArr},
	} {
		badCh := makeChange(next(), testObjectId, false, badOp)
		assert.ErrorIs(t, peerA.PreValidateLocal(ctx, &badCh), properties.ErrInvalidValue)
		res, err := peerA.ApplyChangeWithResult(ctx, badCh)
		require.NoError(t, err)
		require.Len(t, res.Rejections, 1)
		assert.ErrorIs(t, res.Rejections[0].Err, properties.ErrInvalidValue)
	}
	ancObj := a.NewObject()
	ancObj.Set(anytype.FieldCollections, nanArr)
	sysH := &properties.SystemPropertiesHandler{Registry: reg}
	assert.ErrorIs(t, sysH.ValidateAncestorSetPayload([]string{typeAny}, ancObj), properties.ErrInvalidValue)
}

func TestProperties_ClassifySetPath_AndNoPropsOfAllocOnLeaf(t *testing.T) {
	reg := &types.StubRegistry{}
	reg.Set(typeAny, anytype.FieldType, schema.KindString)
	reg.Set(typeAny, anytype.FieldCollections, schema.KindArray)
	for i := 0; i < 200; i++ {
		reg.Set("typeA", fmt.Sprintf("p%03d", i), schema.KindString)
	}
	reg.Set("typeA", "obj", schema.KindObject)

	var nilH *properties.SystemPropertiesHandler
	assert.Equal(t, crdt.SetPathNone, nilH.ClassifySetPath([]string{typeAny}))
	assert.Equal(t, crdt.SetPathNone, (&properties.SystemPropertiesHandler{}).ClassifySetPath([]string{typeAny}))

	sysH := &properties.SystemPropertiesHandler{Registry: reg}
	assert.Equal(t, crdt.SetPathNone, sysH.ClassifySetPath(nil))
	assert.Equal(t, crdt.SetPathNone, sysH.ClassifySetPath([]string{"unknown"}))
	assert.Equal(t, crdt.SetPathNone, sysH.ClassifySetPath([]string{"unknown", "x"}))
	assert.Equal(t, crdt.SetPathNone, sysH.ClassifySetPath([]string{"typeA"}))
	assert.Equal(t, crdt.SetPathNone, sysH.ClassifySetPath([]string{"typeA", "p100"}))
	assert.Equal(t, crdt.SetPathNone, sysH.ClassifySetPath([]string{"typeA", "obj", "sub"}))
	assert.Equal(t, crdt.SetPathAbove, sysH.ClassifySetPath([]string{typeAny}))
	assert.Equal(t, crdt.SetPathSelf, sysH.ClassifySetPath([]string{typeAny, anytype.FieldCollections}))
	assert.Equal(t, crdt.SetPathBelow, sysH.ClassifySetPath([]string{typeAny, anytype.FieldCollections, "0"}))

	path := []string{"typeA", "p100"}
	allocs := testing.AllocsPerRun(100, func() {
		if sysH.ClassifySetPath(path) != crdt.SetPathNone {
			t.Fatal("expected SetPathNone")
		}
	})
	assert.Equal(t, 0.0, allocs)
}
