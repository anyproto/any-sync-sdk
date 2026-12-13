package crdt

import (
	"fmt"
	"path/filepath"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/schema"
)

const (
	shTestDS  = "docs"
	shTestDV  = "docs-v1"
	shAuthorA = "authorA"
	shAuthorB = "authorB"
)

func shDecl() schema.Dataset {
	return schema.Dataset{
		Fields: []schema.Field{
			{Id: "title", Schema: schema.Leaf(schema.KindString), Required: true},
			{Id: "body", Schema: schema.Leaf(schema.KindString), MutableBy: schema.MutableByAuthor},
			{Id: "note", Schema: schema.Leaf(schema.KindString), MutableBy: schema.MutableByAnyone},
			{Id: "tags", Schema: &schema.Schema{Kind: schema.KindArray, Items: schema.Leaf(schema.KindString)}, MutableBy: schema.MutableByAnyone},
			{Id: "count", Schema: schema.Leaf(schema.KindNumber), MutableBy: schema.MutableByAnyone},
			{Id: "creator", Stamp: schema.StampCreator, Scope: schema.ScopeDerived},
			{Id: "createdAt", Stamp: schema.StampCreateTime, Scope: schema.ScopeDerived},
			{Id: "modifiedAt", Stamp: schema.StampModifyTime, Scope: schema.ScopeDerived},
		},
		DeleteBy: schema.DeleteByAuthor,
		IdRule:   schema.IdUser,
	}
}

func newSchemaHandlerController(t *testing.T, ds schema.Dataset) *Controller {
	t.Helper()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "sh.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	h, err := NewSchemaHandler(ds)
	require.NoError(t, err)
	st, err := NewController(ctx, "obj1", db, HandlerReg{Name: shTestDS, Handler: h, Schema: ds})
	require.NoError(t, err)
	return st
}

// shChange builds a docs-dataset change with creator + timestamp.
func shChange(version, creator string, ts int64, recs ...RecordChange) Change {
	return Change{
		ObjectId:    "obj1",
		Dataset:     shTestDS,
		DataVersion: shTestDV,
		ChangeId:    "cid-" + version,
		VersionId:   VersionId(version),
		Creator:     creator,
		Timestamp:   ts,
		Records:     recs,
	}
}

func shCreatePayload(a *anyenc.Arena, fields map[string]string) *anyenc.Value {
	obj := a.NewObject()
	for k, v := range fields {
		obj.Set(k, a.NewString(v))
	}
	return obj
}

func shCreateRecord(a *anyenc.Arena, id string, fields map[string]string) RecordChange {
	return RecordChange{Id: id, Upsert: true, Ops: []Op{{Type: OpSet, Payload: shCreatePayload(a, fields)}}}
}

func shSeed(t *testing.T, st *Controller) {
	t.Helper()
	a := &anyenc.Arena{}
	res, err := st.ApplyChangeWithResult(ctx, shChange("v1", shAuthorA, 100,
		shCreateRecord(a, "row-1", map[string]string{"title": "t", "body": "b", "note": "n"})))
	require.NoError(t, err)
	require.Empty(t, res.Rejections)
}

func TestSchemaHandler_CreateStampsAndFields(t *testing.T) {
	st := newSchemaHandlerController(t, shDecl())
	shSeed(t, st)

	rec := st.Get(ctx, shTestDS, "row-1")
	require.NotNil(t, rec)
	assert.Equal(t, "t", string(rec.GetStringBytes("title")))
	assert.Equal(t, shAuthorA, string(rec.GetStringBytes("creator")))
	assert.EqualValues(t, 100, stampSecs(t, rec, "createdAt"))
	assert.EqualValues(t, 100, stampSecs(t, rec, "modifiedAt"))
}

func TestSchemaHandler_CreateMissingRequiredDropsRecord(t *testing.T) {
	st := newSchemaHandlerController(t, shDecl())
	a := &anyenc.Arena{}
	res, err := st.ApplyChangeWithResult(ctx, shChange("v1", shAuthorA, 100,
		shCreateRecord(a, "row-1", map[string]string{"body": "b"})))
	require.NoError(t, err)
	require.Len(t, res.Rejections, 1)
	assert.Equal(t, -1, res.Rejections[0].OpIndex)
	assert.ErrorIs(t, res.Rejections[0].Err, ErrValidation)
	assert.Nil(t, st.Get(ctx, shTestDS, "row-1"))
}

func TestSchemaHandler_IdUserRules(t *testing.T) {
	st := newSchemaHandlerController(t, shDecl())
	a := &anyenc.Arena{}

	// Bad characters rejected.
	res, err := st.ApplyChangeWithResult(ctx, shChange("v1", shAuthorA, 100,
		shCreateRecord(a, "has space", map[string]string{"title": "t"})))
	require.NoError(t, err)
	require.Len(t, res.Rejections, 1)
	assert.ErrorIs(t, res.Rejections[0].Err, ErrValidation)

	// Empty (auto-derived) id rejected on an IdUser dataset.
	res, err = st.ApplyChangeWithResult(ctx, shChange("v2", shAuthorA, 100,
		shCreateRecord(a, "", map[string]string{"title": "t"})))
	require.NoError(t, err)
	require.Len(t, res.Rejections, 1)
	assert.ErrorIs(t, res.Rejections[0].Err, ErrValidation)
}

func TestSchemaHandler_IdAutoRejectsExplicitId(t *testing.T) {
	ds := schema.Dataset{Fields: []schema.Field{
		{Id: "title", Schema: schema.Leaf(schema.KindString)},
	}}
	st := newSchemaHandlerController(t, ds)
	a := &anyenc.Arena{}

	res, err := st.ApplyChangeWithResult(ctx, shChange("v1", shAuthorA, 100,
		shCreateRecord(a, "explicit", map[string]string{"title": "t"})))
	require.NoError(t, err)
	require.Len(t, res.Rejections, 1)
	assert.ErrorIs(t, res.Rejections[0].Err, ErrValidation)

	// Empty id + upsert derives the id and creates.
	res, err = st.ApplyChangeWithResult(ctx, shChange("v2", shAuthorA, 100,
		shCreateRecord(a, "", map[string]string{"title": "t"})))
	require.NoError(t, err)
	require.Empty(t, res.Rejections)
}

func TestSchemaHandler_WriteOnceRejectsAnyModify(t *testing.T) {
	st := newSchemaHandlerController(t, shDecl())
	shSeed(t, st)
	a := &anyenc.Arena{}

	// Even the original author cannot rewrite a write-once field.
	res, err := st.ApplyChangeWithResult(ctx, shChange("v2", shAuthorA, 200, RecordChange{
		Id: "row-1", Ops: []Op{{Type: OpSet, Path: []string{"title"}, Payload: a.NewString("changed")}},
	}))
	require.NoError(t, err)
	require.Len(t, res.Rejections, 1)
	assert.ErrorIs(t, res.Rejections[0].Err, ErrValidation)
	assert.Equal(t, "t", string(st.Get(ctx, shTestDS, "row-1").GetStringBytes("title")))

	// $unset of a write-once field is a mutation too.
	res, err = st.ApplyChangeWithResult(ctx, shChange("v3", shAuthorA, 200, RecordChange{
		Id: "row-1", Ops: []Op{{Type: OpUnset, Path: []string{"title"}}},
	}))
	require.NoError(t, err)
	require.Len(t, res.Rejections, 1)
}

func TestSchemaHandler_AuthorMutable(t *testing.T) {
	st := newSchemaHandlerController(t, shDecl())
	shSeed(t, st)
	a := &anyenc.Arena{}

	// Non-author rejected.
	res, err := st.ApplyChangeWithResult(ctx, shChange("v2", shAuthorB, 200, RecordChange{
		Id: "row-1", Ops: []Op{{Type: OpSet, Path: []string{"body"}, Payload: a.NewString("hax")}},
	}))
	require.NoError(t, err)
	require.Len(t, res.Rejections, 1)
	assert.ErrorIs(t, res.Rejections[0].Err, ErrValidation)
	assert.Equal(t, "b", string(st.Get(ctx, shTestDS, "row-1").GetStringBytes("body")))

	// Author accepted; modifiedAt bumps to the change timestamp.
	res, err = st.ApplyChangeWithResult(ctx, shChange("v3", shAuthorA, 300, RecordChange{
		Id: "row-1", Ops: []Op{{Type: OpSet, Path: []string{"body"}, Payload: a.NewString("edited")}},
	}))
	require.NoError(t, err)
	require.Empty(t, res.Rejections)
	rec := st.Get(ctx, shTestDS, "row-1")
	assert.Equal(t, "edited", string(rec.GetStringBytes("body")))
	assert.EqualValues(t, 300, stampSecs(t, rec, "modifiedAt"))

	// A change with no creator cannot pass an author gate.
	res, err = st.ApplyChangeWithResult(ctx, shChange("v4", "", 400, RecordChange{
		Id: "row-1", Ops: []Op{{Type: OpSet, Path: []string{"body"}, Payload: a.NewString("anon")}},
	}))
	require.NoError(t, err)
	require.Len(t, res.Rejections, 1)
}

func TestSchemaHandler_AnyoneMutable(t *testing.T) {
	st := newSchemaHandlerController(t, shDecl())
	shSeed(t, st)
	a := &anyenc.Arena{}
	res, err := st.ApplyChangeWithResult(ctx, shChange("v2", shAuthorB, 200, RecordChange{
		Id: "row-1", Ops: []Op{{Type: OpSet, Path: []string{"note"}, Payload: a.NewString("other")}},
	}))
	require.NoError(t, err)
	require.Empty(t, res.Rejections)
	assert.Equal(t, "other", string(st.Get(ctx, shTestDS, "row-1").GetStringBytes("note")))
}

func TestSchemaHandler_ShapeEnforcement(t *testing.T) {
	st := newSchemaHandlerController(t, shDecl())
	shSeed(t, st)
	a := &anyenc.Arena{}

	// Kind mismatch on $set.
	res, err := st.ApplyChangeWithResult(ctx, shChange("v2", shAuthorB, 200, RecordChange{
		Id: "row-1", Ops: []Op{{Type: OpSet, Path: []string{"note"}, Payload: a.NewNumberInt(1)}},
	}))
	require.NoError(t, err)
	require.Len(t, res.Rejections, 1)

	// $addToSet element type checked against Items.
	res, err = st.ApplyChangeWithResult(ctx, shChange("v3", shAuthorB, 200, RecordChange{
		Id: "row-1", Ops: []Op{{Type: OpAddToSet, Path: []string{"tags"}, Payload: a.NewNumberInt(1)}},
	}))
	require.NoError(t, err)
	require.Len(t, res.Rejections, 1)

	res, err = st.ApplyChangeWithResult(ctx, shChange("v4", shAuthorB, 200, RecordChange{
		Id: "row-1", Ops: []Op{{Type: OpAddToSet, Path: []string{"tags"}, Payload: a.NewString("go")}},
	}))
	require.NoError(t, err)
	require.Empty(t, res.Rejections)

	// $inc allowed on number, rejected on string.
	res, err = st.ApplyChangeWithResult(ctx, shChange("v5", shAuthorB, 200, RecordChange{
		Id: "row-1", Ops: []Op{{Type: OpInc, Path: []string{"count"}, Payload: a.NewNumberInt(2)}},
	}))
	require.NoError(t, err)
	require.Empty(t, res.Rejections)

	res, err = st.ApplyChangeWithResult(ctx, shChange("v6", shAuthorB, 200, RecordChange{
		Id: "row-1", Ops: []Op{{Type: OpInc, Path: []string{"note"}, Payload: a.NewNumberInt(2)}},
	}))
	require.NoError(t, err)
	require.Len(t, res.Rejections, 1)
}

func TestSchemaHandler_MultiFieldSalvage(t *testing.T) {
	st := newSchemaHandlerController(t, shDecl())
	shSeed(t, st)
	a := &anyenc.Arena{}

	// Combined $set touching a write-once field sheds only that key.
	payload := a.NewObject()
	payload.Set("title", a.NewString("changed"))
	payload.Set("note", a.NewString("kept"))
	res, err := st.ApplyChangeWithResult(ctx, shChange("v2", shAuthorB, 200, RecordChange{
		Id: "row-1", Ops: []Op{{Type: OpSet, Payload: payload}},
	}))
	require.NoError(t, err)
	require.NotEmpty(t, res.Rejections)
	rec := st.Get(ctx, shTestDS, "row-1")
	assert.Equal(t, "t", string(rec.GetStringBytes("title")))
	assert.Equal(t, "kept", string(rec.GetStringBytes("note")))
	assert.EqualValues(t, 200, stampSecs(t, rec, "modifiedAt"))
}

func TestSchemaHandler_DeleteByAuthor(t *testing.T) {
	st := newSchemaHandlerController(t, shDecl())
	shSeed(t, st)

	// Non-author delete rejected; record stays live.
	res, err := st.ApplyChangeWithResult(ctx, shChange("v2", shAuthorB, 200, RecordChange{
		Id: "row-1", Ops: []Op{{Type: OpDelete}},
	}))
	require.NoError(t, err)
	require.Len(t, res.Rejections, 1)
	assert.ErrorIs(t, res.Rejections[0].Err, ErrValidation)
	rec := st.Get(ctx, shTestDS, "row-1")
	require.NotNil(t, rec)
	assert.Nil(t, rec.Get(DeletedAtField))

	// A delete racing ahead of its record's create (never-created id) is
	// rejected — only a non-author's delete can arrive in that order.
	res, err = st.ApplyChangeWithResult(ctx, shChange("v3", shAuthorB, 200, RecordChange{
		Id: "row-9", Ops: []Op{{Type: OpDelete}},
	}))
	require.NoError(t, err)
	require.Len(t, res.Rejections, 1)

	// Author delete lands a tombstone.
	res, err = st.ApplyChangeWithResult(ctx, shChange("v4", shAuthorA, 300, RecordChange{
		Id: "row-1", Ops: []Op{{Type: OpDelete}},
	}))
	require.NoError(t, err)
	require.Empty(t, res.Rejections)
	rec = st.Get(ctx, shTestDS, "row-1")
	require.NotNil(t, rec)
	assert.NotNil(t, rec.Get(DeletedAtField))
}

func TestSchemaHandler_PreValidateMultiStrict(t *testing.T) {
	h, err := NewSchemaHandler(shDecl())
	require.NoError(t, err)

	a := &anyenc.Arena{}
	// Create missing required field: whole write rejected with a
	// readable error.
	ch := shChange("v1", shAuthorA, 100, shCreateRecord(a, "row-1", map[string]string{"body": "b"}))
	err = h.PreValidateMulti(&ch, func(string) *anyenc.Value { return nil })
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrValidation)

	// Write-once modify on an existing record rejected.
	existing := a.NewObject()
	existing.Set("title", a.NewString("t"))
	mod := shChange("v2", shAuthorA, 200, RecordChange{
		Id: "row-1", Ops: []Op{{Type: OpSet, Path: []string{"title"}, Payload: a.NewString("x")}},
	})
	err = h.PreValidateMulti(&mod, func(id string) *anyenc.Value { return existing })
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrValidation)

	// Valid create passes.
	ok := shChange("v3", shAuthorA, 100, shCreateRecord(a, "row-2", map[string]string{"title": "t"}))
	require.NoError(t, h.PreValidateMulti(&ok, func(string) *anyenc.Value { return nil }))
}

// Dotted keys must not satisfy required or slip past shape checks:
// {title.x: 1} doesn't put a valid string at `title`, and writing
// UNDER a declared scalar is invalid structure, not "unconstrained".
func TestSchemaHandler_DottedKeysNoBypass(t *testing.T) {
	st := newSchemaHandlerController(t, shDecl())
	a := &anyenc.Arena{}

	// Create whose only "title" write is a deep path: required fails,
	// whole record dropped.
	payload := a.NewObject()
	payload.Set("title.x", a.NewNumberInt(1))
	res, err := st.ApplyChangeWithResult(ctx, shChange("v1", shAuthorA, 100, RecordChange{
		Id: "row-1", Upsert: true, Ops: []Op{{Type: OpSet, Payload: payload}},
	}))
	require.NoError(t, err)
	require.NotEmpty(t, res.Rejections)
	assert.Nil(t, st.Get(ctx, shTestDS, "row-1"))

	// Existing record: deep write under a declared scalar rejected on
	// both the dotted-multi-field and the split-path forms.
	shSeed(t, st)
	res, err = st.ApplyChangeWithResult(ctx, shChange("v2", shAuthorB, 200, RecordChange{
		Id: "row-1", Ops: []Op{{Type: OpSet, Path: []string{"note", "x"}, Payload: a.NewNumberInt(1)}},
	}))
	require.NoError(t, err)
	require.Len(t, res.Rejections, 1)
	assert.ErrorIs(t, res.Rejections[0].Err, ErrValidation)

	deep := a.NewObject()
	deep.Set("note.x", a.NewNumberInt(1))
	res, err = st.ApplyChangeWithResult(ctx, shChange("v3", shAuthorB, 300, RecordChange{
		Id: "row-1", Ops: []Op{{Type: OpSet, Payload: deep}},
	}))
	require.NoError(t, err)
	require.NotEmpty(t, res.Rejections)
	rec := st.Get(ctx, shTestDS, "row-1")
	assert.Nil(t, rec.Get("note", "x"))
}

// A nested $unset leaves an object at every ancestor of its path, so one
// below a declared scalar or array is rejected in both op forms: the
// declared value stays.
func TestSchemaHandler_NestedUnsetNoReshape(t *testing.T) {
	st := newSchemaHandlerController(t, shDecl())
	a := &anyenc.Arena{}
	shSeed(t, st)

	res, err := st.ApplyChangeWithResult(ctx, shChange("v2", shAuthorB, 200, RecordChange{
		Id: "row-1", Ops: []Op{{Type: OpAddToSet, Path: []string{"tags"}, Payload: a.NewString("x")}},
	}))
	require.NoError(t, err)
	require.Empty(t, res.Rejections)

	deep := a.NewObject()
	deep.Set("note.x", a.NewTrue())
	for i, op := range []Op{
		{Type: OpUnset, Path: []string{"note", "x"}},
		{Type: OpUnset, Path: []string{"tags", "0"}},
		{Type: OpUnset, Payload: deep},
	} {
		res, err = st.ApplyChangeWithResult(ctx, shChange(fmt.Sprintf("v%d", 3+i), shAuthorB, int64(300+i), RecordChange{
			Id: "row-1", Ops: []Op{op},
		}))
		require.NoError(t, err)
		require.Lenf(t, res.Rejections, 1, "op %d", i)
		assert.ErrorIs(t, res.Rejections[0].Err, ErrValidation)
	}
	h := st.handlers[shTestDS].(*SchemaHandler)
	assert.Error(t, h.preValidateExistingOp(&Op{Type: OpUnset, Payload: deep}))
	assert.Error(t, h.preValidateExistingOp(&Op{Type: OpUnset, Path: []string{"tags", "0"}}))
	assert.NoError(t, h.preValidateExistingOp(&Op{Type: OpUnset, Path: []string{"tags"}}))

	rec := st.Get(ctx, shTestDS, "row-1")
	assert.Equal(t, "n", string(rec.GetStringBytes("note")))
	require.NotNil(t, rec.Get("tags"))
	assert.Equal(t, anyenc.TypeArray, rec.Get("tags").Type())
}

// The nested-$unset check inside a closed object and on the create
// path: a key of the object unsets, declared or not; a path through an
// undeclared key is rejected; a create carrying a reshaping $unset is
// dropped whole.
func TestSchemaHandler_NestedUnsetClosedObjectAndCreate(t *testing.T) {
	ds := shDecl()
	ds.Fields = append(ds.Fields, schema.Field{Id: "meta", MutableBy: schema.MutableByAnyone, Schema: &schema.Schema{
		Kind:       schema.KindObject,
		Properties: map[string]*schema.Schema{"x": schema.Leaf(schema.KindString)},
	}})
	st := newSchemaHandlerController(t, ds)
	a := &anyenc.Arena{}
	shSeed(t, st)

	apply := func(version string, ops ...Op) ApplyResult {
		res, err := st.ApplyChangeWithResult(ctx, shChange(version, shAuthorB, 200, RecordChange{Id: "row-1", Ops: ops}))
		require.NoError(t, err)
		return res
	}
	require.Empty(t, apply("v2", Op{Type: OpSet, Path: []string{"meta", "x"}, Payload: a.NewString("m")}).Rejections)
	require.Empty(t, apply("v3", Op{Type: OpUnset, Path: []string{"meta", "undeclared"}}).Rejections)
	require.Len(t, apply("v4", Op{Type: OpUnset, Path: []string{"meta", "undeclared", "deep"}}).Rejections, 1)
	assert.Equal(t, `{"x":"m"}`, st.Get(ctx, shTestDS, "row-1").Get("meta").String())
	require.Empty(t, apply("v5", Op{Type: OpUnset, Path: []string{"meta", "x"}}).Rejections)
	assert.Nil(t, st.Get(ctx, shTestDS, "row-1").Get("meta", "x"))

	title := a.NewObject()
	title.Set("title", a.NewString("t"))
	res, err := st.ApplyChangeWithResult(ctx, shChange("v6", shAuthorA, 300, RecordChange{
		Id: "row-2", Upsert: true, Ops: []Op{
			{Type: OpSet, Payload: title},
			{Type: OpUnset, Path: []string{"note", "x"}},
		},
	}))
	require.NoError(t, err)
	require.NotEmpty(t, res.Rejections)
	assert.Nil(t, st.Get(ctx, shTestDS, "row-2"))
}

// Convergence: every SchemaHandler verdict must be arrival-order
// independent. The adversarial delete-races-create case (a non-author
// delete of a user-chosen id arriving before OR after the create) must
// end in the same state on both orders: the record lives, the delete is
// rejected — before the create because the record has no creation
// marker, after it because the author doesn't match.
func TestSchemaHandler_ConvergenceDeleteRacesCreate(t *testing.T) {
	a := &anyenc.Arena{}
	create := shChange("v1", shAuthorA, 100,
		shCreateRecord(a, "row-1", map[string]string{"title": "t"}))
	del := shChange("v2", shAuthorB, 200, RecordChange{
		Id: "row-1", Ops: []Op{{Type: OpDelete}},
	})

	apply := func(t *testing.T, order []Change) *anyenc.Value {
		st := newSchemaHandlerController(t, shDecl())
		for i := range order {
			_, err := st.ApplyChangeWithResult(ctx, order[i])
			require.NoError(t, err)
		}
		return st.Get(ctx, shTestDS, "row-1")
	}

	recAB := apply(t, []Change{create, del})
	recBA := apply(t, []Change{del, create})

	require.NotNil(t, recAB)
	require.NotNil(t, recBA)
	assert.Nil(t, recAB.Get(DeletedAtField), "create→delete: non-author delete rejected")
	assert.Nil(t, recBA.Get(DeletedAtField), "delete→create: seed rejected, create lands")
	assert.Equal(t, "t", string(recAB.GetStringBytes("title")))
	assert.Equal(t, "t", string(recBA.GetStringBytes("title")))
}

// Author-gated modify verdicts converge too: the creator stamp is a
// derived-at-create immutable fact, so the verdict never depends on
// which of two independent edits applied first.
func TestSchemaHandler_ConvergenceAuthorEditOrders(t *testing.T) {
	a := &anyenc.Arena{}
	create := shChange("v1", shAuthorA, 100,
		shCreateRecord(a, "row-1", map[string]string{"title": "t", "body": "b"}))
	editByAuthor := shChange("v2", shAuthorA, 200, RecordChange{
		Id: "row-1", Ops: []Op{{Type: OpSet, Path: []string{"body"}, Payload: a.NewString("by-author")}},
	})
	editByOther := shChange("v3", shAuthorB, 300, RecordChange{
		Id: "row-1", Ops: []Op{{Type: OpSet, Path: []string{"body"}, Payload: a.NewString("by-other")}},
	})

	apply := func(t *testing.T, order []Change) string {
		st := newSchemaHandlerController(t, shDecl())
		for i := range order {
			_, err := st.ApplyChangeWithResult(ctx, order[i])
			require.NoError(t, err)
		}
		return string(st.Get(ctx, shTestDS, "row-1").GetStringBytes("body"))
	}

	// Both interleavings of the two edits end on the author's value:
	// the non-author op is rejected regardless of position.
	assert.Equal(t, "by-author", apply(t, []Change{create, editByAuthor, editByOther}))
	assert.Equal(t, "by-author", apply(t, []Change{create, editByOther, editByAuthor}))
}

// Two members creating one IdUser id concurrently converge when the
// declaration has no write-once field, stamp or author gate: the
// later-applied create merges per field and _ver.id takes the minimum.
func TestSchemaHandler_ConvergenceConcurrentSameIdCreates(t *testing.T) {
	decl := schema.Dataset{
		Dynamic: true,
		IdRule:  schema.IdUser,
		Fields: []schema.Field{
			{Id: "title", Schema: schema.Leaf(schema.KindString), MutableBy: schema.MutableByAnyone},
			{Id: "layout", Schema: schema.Leaf(schema.KindObject), MutableBy: schema.MutableByAnyone},
		},
	}
	a := &anyenc.Arena{}
	create := func(version, creator string, ts int64, fields map[string]any) Change {
		return shChange(version, creator, ts, RecordChange{
			Id: "w:chat", Upsert: true, Ops: []Op{{Type: OpSet, Payload: recordPayload(a, fields)}},
		})
	}
	// Overlapping declared and dynamic keys, disjoint keys, and a whole
	// object racing a leaf write under it.
	byA := create("v1", shAuthorA, 100, map[string]any{
		"title": "a", "layout": map[string]any{"x": 1, "y": 2}, "pinned": true, "onlyA": "a",
	})
	byB := create("v2", shAuthorB, 200, map[string]any{
		"title": "b", "layout.y": 3, "pinned": false, "onlyB": "b",
	})

	apply := func(t *testing.T, order ...Change) map[string]any {
		st := newSchemaHandlerController(t, decl)
		for i := range order {
			res, err := st.ApplyChangeWithResult(ctx, order[i])
			require.NoError(t, err)
			require.Empty(t, res.Rejections)
		}
		rec := st.Get(ctx, shTestDS, "w:chat")
		require.NotNil(t, rec)
		out := anyencToGo(rec).(map[string]any)
		delete(out, AddSeqField) // peer-local delivery counters
		delete(out, ApplySeqField)
		return out
	}

	ab := apply(t, byA, byB)
	ba := apply(t, byB, byA)
	require.Equal(t, ab, ba, "delivery orders diverged")
	assert.Equal(t, "b", ab["title"])
	assert.Equal(t, map[string]any{"x": float64(1), "y": float64(3)}, ab["layout"])
	assert.Equal(t, false, ab["pinned"])
	assert.Equal(t, "a", ab["onlyA"])
	assert.Equal(t, "b", ab["onlyB"])
	assert.Equal(t, "v1", ab[VersionsKey].(map[string]any)[IdField])
}

// The accept path of BeforeModify must not allocate: cold restore replays
// millions of ops through this hook.
func BenchmarkSchemaHandler_BeforeModifyAccept(b *testing.B) {
	ds := schema.Dataset{Fields: []schema.Field{
		{Id: "note", Schema: schema.Leaf(schema.KindString), MutableBy: schema.MutableByAnyone},
		{Id: "body", Schema: schema.Leaf(schema.KindString), MutableBy: schema.MutableByAuthor},
		{Id: "creator", Stamp: schema.StampCreator, Scope: schema.ScopeDerived},
	}}
	h, err := NewSchemaHandler(ds)
	if err != nil {
		b.Fatal(err)
	}
	a := &anyenc.Arena{}
	before := a.NewObject()
	before.Set("creator", a.NewString(shAuthorA))
	chg := shChange("v1", shAuthorA, 100)
	cctx := &ChangeCtx{Change: &chg, Before: before}
	rec := &RecordChange{Id: "row-1"}
	opNote := &Op{Type: OpSet, Path: []string{"note"}, Payload: a.NewString("x")}
	opBody := &Op{Type: OpSet, Path: []string{"body"}, Payload: a.NewString("x")}
	sink := &Sink{}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := h.BeforeModify(cctx, rec, opNote, sink); err != nil {
			b.Fatal(err)
		}
		if err := h.BeforeModify(cctx, rec, opBody, sink); err != nil {
			b.Fatal(err)
		}
	}
	if allocs := testing.AllocsPerRun(100, func() {
		_ = h.BeforeModify(cctx, rec, opNote, sink)
	}); allocs != 0 {
		b.Fatalf("accept path allocates: %v allocs/op", allocs)
	}
}

// A field declared after its Dynamic dataset (schema.Field.Additive) is
// free keyspace at apply time: a change written before the declaration
// is kept whole on every replica, whichever arrived first. The local
// pre-flight still enforces the declaration, and a non-Dynamic dataset
// enforces its additive fields everywhere.
func TestSchemaHandler_AdditiveFieldOnDynamicDataset(t *testing.T) {
	decl := schema.Dataset{
		Dynamic: true,
		Fields: []schema.Field{
			{Id: "title", Schema: schema.Leaf(schema.KindString), MutableBy: schema.MutableByAnyone},
			{Id: "score", Schema: schema.Leaf(schema.KindNumber), MutableBy: schema.MutableByAnyone, Additive: true},
			{Id: "owner", Schema: schema.Leaf(schema.KindString), Additive: true},
			{Id: "modifiedAt", Stamp: schema.StampModifyTime, Scope: schema.ScopeDerived},
		},
		IdRule: schema.IdUser,
	}
	st := newSchemaHandlerController(t, decl)
	a := &anyenc.Arena{}

	// A create carrying the additive keys with another kind: kept whole.
	payload := a.NewObject()
	payload.Set("title", a.NewString("t"))
	payload.Set("score", a.NewString("abc"))
	payload.Set("owner", a.NewString("alice"))
	res, err := st.ApplyChangeWithResult(ctx, shChange("v1", shAuthorA, 100, RecordChange{
		Id: "row-1", Upsert: true, Ops: []Op{{Type: OpSet, Payload: payload}},
	}))
	require.NoError(t, err)
	require.Empty(t, res.Rejections)
	rec := st.Get(ctx, shTestDS, "row-1")
	require.NotNil(t, rec)
	assert.Equal(t, "abc", string(rec.GetStringBytes("score")))

	// A modify of the write-once additive key, with another kind: kept,
	// and the key bumps nothing, like free keyspace.
	res, err = st.ApplyChangeWithResult(ctx, shChange("v2", shAuthorB, 200, RecordChange{
		Id: "row-1", Ops: []Op{{Type: OpSet, Path: []string{"owner"}, Payload: a.NewNumberInt(7)}},
	}))
	require.NoError(t, err)
	require.Empty(t, res.Rejections)
	rec = st.Get(ctx, shTestDS, "row-1")
	assert.Equal(t, 7, rec.GetInt("owner"))
	assert.EqualValues(t, 100, stampSecs(t, rec, "modifiedAt"))

	// A combined op over an additive key and a declared one: only the
	// declared key is checked.
	combined := a.NewObject()
	combined.Set("score", a.NewString("zzz"))
	combined.Set("title", a.NewNumberInt(1))
	res, err = st.ApplyChangeWithResult(ctx, shChange("v3", shAuthorB, 300, RecordChange{
		Id: "row-1", Ops: []Op{{Type: OpSet, Payload: combined}},
	}))
	require.NoError(t, err)
	require.Len(t, res.Rejections, 1)
	rec = st.Get(ctx, shTestDS, "row-1")
	assert.Equal(t, "zzz", string(rec.GetStringBytes("score")))
	assert.Equal(t, "t", string(rec.GetStringBytes("title")))

	// The local pre-flight enforces the additive declaration.
	h, err := NewSchemaHandler(decl)
	require.NoError(t, err)
	get := func(id string) *anyenc.Value { return st.Get(ctx, shTestDS, id) }
	badKind := shChange("v4", shAuthorA, 400, RecordChange{Id: "row-1", Ops: []Op{{Type: OpSet, Path: []string{"score"}, Payload: a.NewString("zzz")}}})
	assert.ErrorIs(t, h.PreValidateMulti(&badKind, get), ErrValidation)
	writeOnce := shChange("v5", shAuthorA, 500, RecordChange{Id: "row-1", Ops: []Op{{Type: OpSet, Path: []string{"owner"}, Payload: a.NewString("bob")}}})
	assert.ErrorIs(t, h.PreValidateMulti(&writeOnce, get), ErrValidation)
	badCreate := shChange("v6", shAuthorA, 600, RecordChange{Id: "row-2", Upsert: true, Ops: []Op{{Type: OpSet, Path: []string{"score"}, Payload: a.NewString("zzz")}}})
	assert.ErrorIs(t, h.PreValidateMulti(&badCreate, get), ErrValidation)
	good := shChange("v7", shAuthorA, 700, RecordChange{Id: "row-1", Ops: []Op{{Type: OpSet, Path: []string{"score"}, Payload: a.NewNumberInt(3)}}})
	assert.NoError(t, h.PreValidateMulti(&good, get))

	// A non-Dynamic dataset rejects undeclared keys at write time, so its
	// additive fields are enforced at apply like any other.
	strict := decl
	strict.Dynamic = false
	st2 := newSchemaHandlerController(t, strict)
	res, err = st2.ApplyChangeWithResult(ctx, shChange("v1", shAuthorA, 100, RecordChange{
		Id: "row-1", Upsert: true, Ops: []Op{{Type: OpSet, Payload: payload}},
	}))
	require.NoError(t, err)
	require.NotEmpty(t, res.Rejections)
	assert.Nil(t, st2.Get(ctx, shTestDS, "row-1"))
}
