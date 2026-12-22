package typetype_test

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	typetype "github.com/anyproto/any-sync-sdk/internal/types/type"
)

func shortIdSet(ctrl *crdt.Controller) []string {
	var out []string
	for _, r := range ctrl.Records(context.Background(), typetype.ShortIdsDataset) {
		s := fmt.Sprintf("%s(%s", r.GetString(typetype.ShortIdFieldChangeId), r.GetString("_ver", "id"))
		if r.GetBool(typetype.ShortIdFieldRemoved) {
			s += ",removed"
		}
		if src := r.GetString(typetype.ShortIdFieldSrc); src != "" {
			s += "," + src
		}
		out = append(out, s+")")
	}
	slices.Sort(out)
	return out
}

// Two devices creating the same property record while apart — a
// bundle-declared property under its deterministic id — reach a
// replica as one create and one creation-shaped modify. Both changes
// must leave their shortId row, or the author of the second one stamps
// data writes with a shortId this replica never learns.
func TestPropertyHandler_DuplicateCreateProjectsShortId(t *testing.T) {
	ctrl := newTypeController(t)
	ctx := context.Background()
	arena := &anyenc.Arena{}

	const propId = "prop-deterministic"
	payload := func() crdt.Op {
		return setMulti(arena, map[string]any{
			typetype.FieldKey:  "parentId",
			typetype.FieldXKey: "parentId",
			typetype.FieldKind: "string",
			typetype.FieldName: "Parent",
		})
	}
	require.NoError(t, ctrl.ApplyChange(ctx, makeChange("v1", "change-A", propId, true, payload())))
	require.NoError(t, ctrl.ApplyChange(ctx, makeChange("v2", "change-B", propId, true, payload())))

	// One record, unchanged by the duplicate.
	rec := ctrl.Get(ctx, typetype.DatasetPropertyDefs, propId)
	require.NotNil(t, rec)
	assert.Equal(t, "string", rec.GetString(typetype.FieldKind))
	assert.Equal(t, "Parent", rec.GetString(typetype.FieldName))
	assert.Nil(t, rec.Get(crdt.DeletedAtField))

	// Both changes' shortId rows exist, stamped with their own version.
	for changeId, ver := range map[string]string{"change-A": "v1", "change-B": "v2"} {
		row := ctrl.Get(ctx, typetype.ShortIdsDataset, crdt.DeriveRecordId(changeId))
		require.NotNil(t, row, "shortId row of %s", changeId)
		assert.Equal(t, propId, row.GetString(typetype.ShortIdFieldPropId))
		assert.Equal(t, "string", row.GetString(typetype.ShortIdFieldKind))
		assert.Equal(t, ver, row.GetString("_ver", "id"))
	}

	// An ordinary edit on the existing record projects nothing.
	edit := crdt.Op{Type: crdt.OpSet, Path: []string{typetype.FieldName}, Payload: arena.NewString("Parent page")}
	require.NoError(t, ctrl.ApplyChange(ctx, makeChange("v3", "change-C", propId, false, edit)))
	assert.Nil(t, ctrl.Get(ctx, typetype.ShortIdsDataset, crdt.DeriveRecordId("change-C")))
	assert.Equal(t, "Parent page", ctrl.Get(ctx, typetype.DatasetPropertyDefs, propId).GetString(typetype.FieldName))
}

func TestPropertyHandler_ShortIdConvergenceAcrossTombstones(t *testing.T) {
	ctx := context.Background()
	arena := &anyenc.Arena{}
	const propId = "prop-status"

	createOp := func() crdt.Op {
		return setMulti(arena, map[string]any{
			typetype.FieldKey:  "status",
			typetype.FieldKind: "string",
			typetype.FieldName: "Status",
		})
	}
	del := func(ver crdt.VersionId, chId string) crdt.Change {
		return makeChange(ver, chId, propId, false, crdt.Op{Type: crdt.OpDelete})
	}

	t.Run("two concurrent deletes in both orders", func(t *testing.T) {
		c12 := newTypeController(t)
		require.NoError(t, c12.ApplyChange(ctx, makeChange("v1", "ch-c", propId, true, createOp())))
		require.NoError(t, c12.ApplyChange(ctx, del("v2", "ch-d1")))
		require.NoError(t, c12.ApplyChange(ctx, del("v3", "ch-d2")))

		c21 := newTypeController(t)
		require.NoError(t, c21.ApplyChange(ctx, makeChange("v1", "ch-c", propId, true, createOp())))
		require.NoError(t, c21.ApplyChange(ctx, del("v3", "ch-d2")))
		require.NoError(t, c21.ApplyChange(ctx, del("v2", "ch-d1")))

		want := []string{"ch-c(v1)", "ch-d1(v2,removed)", "ch-d2(v3,removed)"}
		assert.Equal(t, want, shortIdSet(c12))
		assert.Equal(t, want, shortIdSet(c21))
	})

	t.Run("duplicate create vs delete in both orders", func(t *testing.T) {
		cBD := newTypeController(t)
		require.NoError(t, cBD.ApplyChange(ctx, makeChange("v1", "ch-c", propId, true, createOp())))
		require.NoError(t, cBD.ApplyChange(ctx, makeChange("v2", "ch-b", propId, true, createOp())))
		require.NoError(t, cBD.ApplyChange(ctx, del("v3", "ch-d")))

		cDB := newTypeController(t)
		require.NoError(t, cDB.ApplyChange(ctx, makeChange("v1", "ch-c", propId, true, createOp())))
		require.NoError(t, cDB.ApplyChange(ctx, del("v3", "ch-d")))
		require.NoError(t, cDB.ApplyChange(ctx, makeChange("v2", "ch-b", propId, true, createOp())))

		want := []string{"ch-b(v2)", "ch-c(v1)", "ch-d(v3,removed)"}
		assert.Equal(t, want, shortIdSet(cBD))
		assert.Equal(t, want, shortIdSet(cDB))

		// Invalid upsert on tombstone projects nothing.
		bad := setMulti(arena, map[string]any{typetype.FieldKey: "status", typetype.FieldKind: "bogus"})
		require.NoError(t, cDB.ApplyChange(ctx, makeChange("v4", "ch-bad", propId, true, bad)))
		assert.Equal(t, want, shortIdSet(cDB))
	})

	t.Run("multi-record change projects first record once without hybrid fields", func(t *testing.T) {
		ctrl := newTypeController(t)
		require.NoError(t, ctrl.ApplyChange(ctx, makeChange("v1", "ch-seed", "prop-old", true, createOp())))
		mixed := crdt.Change{
			ObjectId:    testObjectId,
			Dataset:     typetype.DatasetPropertyDefs,
			ChangeId:    "ch-mixed",
			VersionId:   "v2",
			DataVersion: typetype.HandlerVersion,
			Records: []crdt.RecordChange{
				{Id: "prop-new", Upsert: true, Ops: []crdt.Op{createOp()}},
				{Id: "prop-absent", Ops: []crdt.Op{setMulti(arena, map[string]any{typetype.FieldName: "Ghost"})}},
				{Id: "prop-old", Ops: []crdt.Op{{Type: crdt.OpDelete}}},
			},
		}
		require.NoError(t, ctrl.ApplyChange(ctx, mixed))
		row := ctrl.Get(ctx, typetype.ShortIdsDataset, crdt.DeriveRecordId("ch-mixed"))
		require.NotNil(t, row)
		assert.Equal(t, "prop-new", row.GetString(typetype.ShortIdFieldPropId))
		assert.Equal(t, "string", row.GetString(typetype.ShortIdFieldKind))
		assert.False(t, row.GetBool(typetype.ShortIdFieldRemoved))
	})
}

func TestDatasetDefsHandler_ShortIdConvergence(t *testing.T) {
	ctx := context.Background()
	arena := &anyenc.Arena{}
	const headId = "head-det"

	runSeq := func(t *testing.T, changes ...crdt.Change) *crdt.Controller {
		t.Helper()
		ctrl, _ := newDefsController(t)
		seedPart(t, ctrl, arena)
		for _, ch := range changes {
			require.NoError(t, ctrl.ApplyChange(ctx, ch))
		}
		return ctrl
	}

	cA := defsChange("v1", "def-c", headId, true, headPayload(arena, "items", nil))
	cB := defsChange("v2", "def-b", headId, true, headPayload(arena, "items", nil))
	d1 := defsChange("v3", "def-d1", headId, false, crdt.Op{Type: crdt.OpDelete})
	d2 := defsChange("v4", "def-d2", headId, false, crdt.Op{Type: crdt.OpDelete})

	t.Run("duplicate create on live record in both orders", func(t *testing.T) {
		ab := runSeq(t, cA, cB)
		ba := runSeq(t, cB, cA)
		want := []string{"cp0(p0,datasets)", "def-b(v2,datasets)", "def-c(v1,datasets)"}
		assert.Equal(t, want, shortIdSet(ab))
		assert.Equal(t, want, shortIdSet(ba))
	})

	t.Run("two concurrent deletes and absorbed duplicate create", func(t *testing.T) {
		s1 := runSeq(t, cA, cB, d1, d2)
		s2 := runSeq(t, cA, d2, cB, d1)
		want := []string{
			"cp0(p0,datasets)",
			"def-b(v2,datasets)",
			"def-c(v1,datasets)",
			"def-d1(v3,removed,datasets)",
			"def-d2(v4,removed,datasets)",
		}
		assert.Equal(t, want, shortIdSet(s1))
		assert.Equal(t, want, shortIdSet(s2))
	})

	t.Run("index duplicate create never projects shortId", func(t *testing.T) {
		idxOp := indexPayload(arena, headId, "by_title", false, "title")
		ctrl := runSeq(t,
			cA,
			defsChange("v2", "idx-a", "idx-1", true, idxOp),
			defsChange("v3", "idx-b", "idx-1", true, idxOp),
		)
		assert.Equal(t, []string{"cp0(p0,datasets)", "def-c(v1,datasets)"}, shortIdSet(ctrl))
	})
}

// Two devices declaring one bundle part while apart write the same
// part record. Whatever the delivery order, replicas hold one record:
// a hide survives the duplicate create, and a removal is not undone by
// a duplicate create ordered after it.
func TestDatasetDefsHandler_DuplicatePartCreate(t *testing.T) {
	ctx := context.Background()
	arena := &anyenc.Arena{}
	const partId = "part-det"

	create := func(ver crdt.VersionId, chId string) crdt.Change {
		return defsChange(ver, chId, partId, true,
			partPayload(arena, "discussion", map[string]any{typetype.FieldName: "Discussion"}))
	}
	a, b := create("v1", "ch-a"), create("v3", "ch-b")
	hide := defsChange("v2", "ch-hide", partId, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{typetype.PartFieldHidden}, Payload: arena.NewTrue()})
	remove := defsChange("v2", "ch-remove", partId, false, crdt.Op{Type: crdt.OpDelete})

	apply := func(t *testing.T, changes ...crdt.Change) *anyenc.Value {
		t.Helper()
		ctrl, _ := newDefsController(t)
		for _, ch := range changes {
			require.NoError(t, ctrl.ApplyChange(ctx, ch))
		}
		rec := ctrl.Get(ctx, typetype.DatasetDefs, partId)
		require.NotNil(t, rec)
		return rec
	}

	for name, order := range map[string][]crdt.Change{
		"a hide b": {a, hide, b}, "a b hide": {a, b, hide}, "b a hide": {b, a, hide},
	} {
		t.Run(name, func(t *testing.T) {
			rec := apply(t, order...)
			assert.Nil(t, rec.Get(crdt.DeletedAtField))
			assert.Equal(t, "discussion", rec.GetString(typetype.FieldKey))
			assert.True(t, rec.GetBool(typetype.PartFieldHidden))
			assert.Equal(t, "v1", rec.GetString("_ver", "id"), "the creation marker is the earliest create")
		})
	}
	for name, order := range map[string][]crdt.Change{
		"a remove b": {a, remove, b}, "a b remove": {a, b, remove}, "b a remove": {b, a, remove},
	} {
		t.Run(name, func(t *testing.T) {
			assert.NotNil(t, apply(t, order...).Get(crdt.DeletedAtField))
		})
	}
}
