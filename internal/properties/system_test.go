package properties_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/properties"
	"github.com/anyproto/any-sync-sdk/internal/schema"
	"github.com/anyproto/any-sync-sdk/internal/types"
	anytype "github.com/anyproto/any-sync-sdk/internal/types/any"
)

const (
	testObjectId = "obj-1"
	testDataVer  = "systemPropertyHandler-v1" // matches properties.HandlerVersion
	typeAny      = "any"
	propName     = "p-name"   // string
	propRating   = "p-rating" // number
	propTags     = "p-tags"   // array
)

func newPropsController(t *testing.T, reg types.Registry) *crdt.Controller {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "test.db")
	db, err := anystore.Open(context.Background(), dbPath, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	ctrl, err := crdt.NewController(context.Background(), testObjectId, db,
		crdt.HandlerReg{Name: properties.Dataset, Handler: properties.New(reg), Schema: schema.Dataset{Dynamic: true}},
	)
	require.NoError(t, err)
	return ctrl
}

func makeChange(versionId crdt.VersionId, recId string, upsert bool, ops ...crdt.Op) crdt.Change {
	return crdt.Change{
		ObjectId:    testObjectId,
		Dataset:     properties.Dataset,
		ChangeId:    "ch-" + string(versionId),
		VersionId:   versionId,
		DataVersion: testDataVer,
		Records: []crdt.RecordChange{
			{Id: recId, Upsert: upsert, Ops: ops},
		},
	}
}

func defaultRegistry() *types.StubRegistry {
	r := &types.StubRegistry{}
	r.Set(typeAny, propName, schema.KindString)
	r.Set(typeAny, propRating, schema.KindNumber)
	r.Set(typeAny, propTags, schema.KindArray)
	return r
}

// ----------------------------------------------------------------------------
// Basic apply — values land at their normal root paths
// ----------------------------------------------------------------------------

func TestSystemPropertiesHandler_RootApply(t *testing.T) {
	ctrl := newPropsController(t, defaultRegistry())
	arena := &anyenc.Arena{}

	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v1", testObjectId, true,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propName}, Payload: arena.NewString("Hello")},
	)))

	rec := ctrl.Get(context.Background(), properties.Dataset, testObjectId)
	require.NotNil(t, rec)

	// Top-level _ver.id is the creation marker.
	assert.Equal(t, "v1", rec.GetString("_ver", "id"))

	assert.Equal(t, "Hello", rec.GetString(typeAny, propName))
	assert.Equal(t, crdt.VersionId("v1"),
		crdt.GetRecordVersion(rec, typeAny, propName))
}

// ----------------------------------------------------------------------------
// Scope enforcement — the DAG route only writes synced-scope props
// ----------------------------------------------------------------------------

const (
	propRead = "p-read" // account-scoped boolean
	propPin  = "p-pin"  // local-scoped boolean
)

func scopedRegistry() *types.StubRegistry {
	r := defaultRegistry()
	r.SetScoped(typeAny, propRead, schema.KindBoolean, schema.ScopeAccount)
	r.SetScoped(typeAny, propPin, schema.KindBoolean, schema.ScopeLocal)
	return r
}

// An inbound DAG change addressing an account- or local-scoped propId
// is dropped per-op (the convergent guard keeping version domains
// path-disjoint); sibling synced ops in the same change still land.
func TestSystemPropertiesHandler_ScopeMismatchDrops(t *testing.T) {
	ctrl := newPropsController(t, scopedRegistry())
	arena := &anyenc.Arena{}

	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v1", testObjectId, true,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propName}, Payload: arena.NewString("ok")},
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propRead}, Payload: arena.NewTrue()},
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propPin}, Payload: arena.NewTrue()},
	)))

	rec := ctrl.Get(context.Background(), properties.Dataset, testObjectId)
	require.NotNil(t, rec)
	assert.Equal(t, "ok", rec.GetString(typeAny, propName), "synced op landed")
	assert.Nil(t, rec.Get(typeAny, propRead), "account-scoped op dropped on the DAG route")
	assert.Nil(t, rec.Get(typeAny, propPin), "local-scoped op dropped on the DAG route")
}

// Derived built-ins are likewise unwritable by input ops.
func TestSystemPropertiesHandler_DerivedScopeDrops(t *testing.T) {
	r := defaultRegistry()
	r.SetScoped(typeAny, "createdAt", schema.KindNumber, schema.ScopeDerived)
	ctrl := newPropsController(t, r)
	arena := &anyenc.Arena{}

	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v1", testObjectId, true,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, "createdAt"}, Payload: arena.NewNumberFloat64(1)},
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propName}, Payload: arena.NewString("ok")},
	)))

	rec := ctrl.Get(context.Background(), properties.Dataset, testObjectId)
	require.NotNil(t, rec)
	assert.Nil(t, rec.Get(typeAny, "createdAt"), "derived-scoped op dropped")
	assert.Equal(t, "ok", rec.GetString(typeAny, propName))
}

// ----------------------------------------------------------------------------
// Kind validation
// ----------------------------------------------------------------------------

func TestSystemPropertiesHandler_KindMismatchDrops(t *testing.T) {
	ctrl := newPropsController(t, defaultRegistry())
	arena := &anyenc.Arena{}

	// Create with a valid name.
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v1", testObjectId, true,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propName}, Payload: arena.NewString("ok")},
	)))

	// Modify: bundle a kind-mismatched op (number into a string field)
	// with a valid op for `rating`. The bad op drops; the good one lands.
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v2", testObjectId, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propName}, Payload: arena.NewNumberFloat64(42)},
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propRating}, Payload: arena.NewNumberFloat64(7.5)},
	)))

	rec := ctrl.Get(context.Background(), properties.Dataset, testObjectId)
	require.NotNil(t, rec)
	assert.Equal(t, "ok", rec.GetString(typeAny, propName), "string name survives kind-mismatch attempt")
	assert.Equal(t, 7.5, rec.GetFloat64(typeAny, propRating), "number rating landed")
}

func TestSystemPropertiesHandler_UnknownPropertyDrops(t *testing.T) {
	ctrl := newPropsController(t, defaultRegistry())
	arena := &anyenc.Arena{}

	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v1", testObjectId, true,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propName}, Payload: arena.NewString("ok")},
	)))

	// `unknown-prop` is not in the registry. Bundle with a valid op
	// to verify per-op drop on modify (not whole-record).
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v2", testObjectId, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, "unknown-prop"}, Payload: arena.NewString("nope")},
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propRating}, Payload: arena.NewNumberFloat64(3)},
	)))

	rec := ctrl.Get(context.Background(), properties.Dataset, testObjectId)
	require.NotNil(t, rec)
	assert.Nil(t, rec.Get(typeAny, "unknown-prop"), "unknown property dropped")
	assert.Equal(t, float64(3), rec.GetFloat64(typeAny, propRating))
}

func TestSystemPropertiesHandler_CreatePerOpDrop(t *testing.T) {
	ctrl := newPropsController(t, defaultRegistry())
	arena := &anyenc.Arena{}

	// Per-op drop on create (inbound read-tolerance): the kind-mismatched
	// op (string into a number field) is dropped, the valid op lands, and
	// the record is created.
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v1", testObjectId, true,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propName}, Payload: arena.NewString("ok")},
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propRating}, Payload: arena.NewString("not-a-number")},
	)))

	rec := ctrl.Get(context.Background(), properties.Dataset, testObjectId)
	require.NotNil(t, rec)
	assert.Equal(t, "ok", rec.GetString(typeAny, propName), "valid op landed")
	assert.Nil(t, rec.Get(typeAny, propRating), "kind-mismatched op dropped")
}

func TestSystemPropertiesHandler_CreateSkippedWhenAllOpsDrop(t *testing.T) {
	ctrl := newPropsController(t, defaultRegistry())
	arena := &anyenc.Arena{}

	// Every op invalid → all drop. The record still materializes with
	// only the auto-stamped fields (author/createdAt/spaceId are absent
	// here since the change carries no envelope), so assert no property
	// value landed under the type namespace.
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v1", testObjectId, true,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propRating}, Payload: arena.NewString("not-a-number")},
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, "unknown-prop"}, Payload: arena.NewString("x")},
	)))

	rec := ctrl.Get(context.Background(), properties.Dataset, testObjectId)
	if rec != nil {
		assert.Nil(t, rec.Get(typeAny, propRating), "mismatched op dropped")
		assert.Nil(t, rec.Get(typeAny, "unknown-prop"), "unknown-prop op dropped")
	}
}

// ----------------------------------------------------------------------------
// $unset has no kind to check — should always pass given a known property
// ----------------------------------------------------------------------------

func TestSystemPropertiesHandler_UnsetPasses(t *testing.T) {
	ctrl := newPropsController(t, defaultRegistry())
	arena := &anyenc.Arena{}

	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v1", testObjectId, true,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propName}, Payload: arena.NewString("hi")},
	)))
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v2", testObjectId, false,
		crdt.Op{Type: crdt.OpUnset, Path: []string{typeAny, propName}},
	)))

	rec := ctrl.Get(context.Background(), properties.Dataset, testObjectId)
	require.NotNil(t, rec)
	assert.Nil(t, rec.Get(typeAny, propName), "unset cleared the field")
}

// ----------------------------------------------------------------------------
// Nil Registry → passthrough (bring-up mode before type system is wired)
// ----------------------------------------------------------------------------

func TestSystemPropertiesHandler_NilRegistryPasses(t *testing.T) {
	ctrl := newPropsController(t, nil)
	arena := &anyenc.Arena{}

	// No Registry → no kind check. Even gibberish (typeId, propId) lands.
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v1", testObjectId, true,
		crdt.Op{Type: crdt.OpSet, Path: []string{"not-a-type", "not-a-prop"}, Payload: arena.NewString("anything")},
	)))

	rec := ctrl.Get(context.Background(), properties.Dataset, testObjectId)
	require.NotNil(t, rec)
	assert.Equal(t, "anything", rec.GetString("not-a-type", "not-a-prop"))
}

// ----------------------------------------------------------------------------
// PreValidate — strict local write-time validation (LocalPreValidator)
// ----------------------------------------------------------------------------

const propUserT = "userT" // a non-universal user type for membership tests

func preflightRegistry() *types.StubRegistry {
	r := defaultRegistry() // any: p-name(string), p-rating(number), p-tags(array)
	// The membership fields are real built-in props: one type in a
	// scalar slot, direct collections synced, effective collections derived.
	r.Set(typeAny, anytype.FieldType, schema.KindString)
	r.Set(typeAny, anytype.FieldDirectCollections, schema.KindArray)
	r.SetScoped(typeAny, anytype.FieldCollections, schema.KindArray, schema.ScopeDerived)
	r.Set(propUserT, "p1", schema.KindString)
	return r
}

// beforeWithMembers builds a record pre-state carrying any.type (an
// empty typeId leaves the slot unset) and any.collections.
func beforeWithMembers(arena *anyenc.Arena, typeId string, collections ...string) *anyenc.Value {
	rec := arena.NewObject()
	anyNs := arena.NewObject()
	if typeId != "" {
		anyNs.Set(anytype.FieldType, arena.NewString(typeId))
	}
	if len(collections) > 0 {
		arr := arena.NewArray()
		for i, c := range collections {
			arr.SetArrayItem(i, arena.NewString(c))
		}
		anyNs.Set(anytype.FieldCollections, arr)
	}
	rec.Set(typeAny, anyNs)
	return rec
}

// singlePathChange wraps one single-path op into a change.
func singlePathChange(opType crdt.OpType, path []string, payload *anyenc.Value) *crdt.Change {
	return &crdt.Change{
		ObjectId: testObjectId, Dataset: properties.Dataset, DataVersion: testDataVer,
		Records: []crdt.RecordChange{{Id: testObjectId, Upsert: true,
			Ops: []crdt.Op{{Type: opType, Path: path, Payload: payload}}}},
	}
}

// multiFieldChange wraps one multi-field $set op (dotted keys) into a change.
func multiFieldChange(payload *anyenc.Value) *crdt.Change {
	return &crdt.Change{
		ObjectId: testObjectId, Dataset: properties.Dataset, DataVersion: testDataVer,
		Records: []crdt.RecordChange{{Id: testObjectId, Upsert: true,
			Ops: []crdt.Op{{Type: crdt.OpSet, Payload: payload}}}},
	}
}

func TestPreValidate_GoodWrites(t *testing.T) {
	h := properties.New(preflightRegistry())
	a := &anyenc.Arena{}

	// Universal `any` namespace — always implemented.
	require.NoError(t, h.PreValidate(
		singlePathChange(crdt.OpSet, []string{typeAny, propName}, a.NewString("x")), nil))

	// User type in the object's any.type slot, valid prop + kind.
	require.NoError(t, h.PreValidate(
		singlePathChange(crdt.OpSet, []string{propUserT, "p1"}, a.NewString("v")),
		beforeWithMembers(a, propUserT)))

	// Same namespace reached through any.collections instead.
	require.NoError(t, h.PreValidate(
		singlePathChange(crdt.OpSet, []string{propUserT, "p1"}, a.NewString("v")),
		beforeWithMembers(a, "", propUserT)))
}

func TestPreValidate_UnknownProperty(t *testing.T) {
	h := properties.New(preflightRegistry())
	a := &anyenc.Arena{}
	err := h.PreValidate(
		singlePathChange(crdt.OpSet, []string{typeAny, "ghost"}, a.NewString("x")), nil)
	require.Error(t, err)
	require.ErrorIs(t, err, crdt.ErrValidation)
	var ve *properties.ValidationError
	require.True(t, errors.As(err, &ve))
	assert.Equal(t, properties.ReasonUnknownProperty, ve.Reason)
}

func TestPreValidate_KindMismatch(t *testing.T) {
	h := properties.New(preflightRegistry())
	a := &anyenc.Arena{}
	err := h.PreValidate(
		singlePathChange(crdt.OpSet, []string{typeAny, propRating}, a.NewString("not-a-number")), nil)
	require.ErrorIs(t, err, crdt.ErrValidation)
	var ve *properties.ValidationError
	require.True(t, errors.As(err, &ve))
	assert.Equal(t, properties.ReasonKindMismatch, ve.Reason)
	assert.Equal(t, schema.KindNumber, ve.Expected)
	assert.Equal(t, schema.KindString, ve.Got)
}

func TestPreValidate_TypeNotImplemented(t *testing.T) {
	h := properties.New(preflightRegistry())
	a := &anyenc.Arena{}
	// userT is known to the registry but is neither the object's
	// any.type nor one of its any.collections.
	err := h.PreValidate(
		singlePathChange(crdt.OpSet, []string{propUserT, "p1"}, a.NewString("v")), nil)
	require.ErrorIs(t, err, crdt.ErrValidation)
	var ve *properties.ValidationError
	require.True(t, errors.As(err, &ve))
	assert.Equal(t, properties.ReasonTypeNotImplemented, ve.Reason)
}

func TestPreValidate_TypeUnknown(t *testing.T) {
	h := properties.New(preflightRegistry())
	a := &anyenc.Arena{}
	// ghostT is the object's type (a member) but not in the registry.
	err := h.PreValidate(
		singlePathChange(crdt.OpSet, []string{"ghostT", "x"}, a.NewString("v")),
		beforeWithMembers(a, "ghostT"))
	require.ErrorIs(t, err, crdt.ErrValidation)
	var ve *properties.ValidationError
	require.True(t, errors.As(err, &ve))
	assert.Equal(t, properties.ReasonTypeUnknown, ve.Reason)
}

func TestPreValidate_AttachAndWriteInSameChange(t *testing.T) {
	h := properties.New(preflightRegistry())
	a := &anyenc.Arena{}
	// Multi-field $set that both sets userT as any.type and writes its prop.
	payload := a.NewObject()
	payload.Set(typeAny+"."+anytype.FieldType, a.NewString(propUserT))
	payload.Set(propUserT+".p1", a.NewString("v"))
	require.NoError(t, h.PreValidate(multiFieldChange(payload), nil))

	// Same, with userT arriving as a collection via $addToSet.
	attach := singlePathChange(crdt.OpAddToSet,
		[]string{typeAny, anytype.FieldDirectCollections}, a.NewString(propUserT))
	attach.Records[0].Ops = append(attach.Records[0].Ops,
		crdt.Op{Type: crdt.OpSet, Path: []string{propUserT, "p1"}, Payload: a.NewString("v")})
	require.NoError(t, h.PreValidate(attach, nil))
}

func TestPreValidate_InvalidPath(t *testing.T) {
	h := properties.New(preflightRegistry())
	a := &anyenc.Arena{}
	err := h.PreValidate(
		singlePathChange(crdt.OpSet, []string{typeAny}, a.NewString("x")), nil)
	require.ErrorIs(t, err, crdt.ErrValidation)
	var ve *properties.ValidationError
	require.True(t, errors.As(err, &ve))
	assert.Equal(t, properties.ReasonInvalidPath, ve.Reason)
}

func TestPreValidate_UnsetAlwaysValid(t *testing.T) {
	h := properties.New(preflightRegistry())
	// $unset of an unknown property under an unimplemented type is a no-op.
	require.NoError(t, h.PreValidate(
		singlePathChange(crdt.OpUnset, []string{"whatever", "ghost"}, nil), nil))
}

func TestPreValidate_NilRegistryPasses(t *testing.T) {
	h := properties.New(nil)
	a := &anyenc.Arena{}
	require.NoError(t, h.PreValidate(
		singlePathChange(crdt.OpSet, []string{"x", "y"}, a.NewString("z")), nil))
}

func TestPreValidate_ScopeMismatch(t *testing.T) {
	r := preflightRegistry()
	r.SetScoped(typeAny, propRead, schema.KindBoolean, schema.ScopeAccount)
	h := properties.New(r)
	a := &anyenc.Arena{}

	err := h.PreValidate(
		singlePathChange(crdt.OpSet, []string{typeAny, propRead}, a.NewTrue()), nil)
	require.ErrorIs(t, err, crdt.ErrValidation)
	require.ErrorIs(t, err, properties.ErrScopeMismatch)
	var ve *properties.ValidationError
	require.True(t, errors.As(err, &ve))
	assert.Equal(t, properties.ReasonScopeMismatch, ve.Reason)
	assert.Equal(t, schema.ScopeAccount, ve.DeclaredScope)
	assert.Equal(t, schema.ScopeSynced, ve.WriteRoute)
}

// ----------------------------------------------------------------------------
// modifiedAt / modifiedBy — derived per-change stamps (create seeds
// them, modify bumps them, always from the same change)
// ----------------------------------------------------------------------------

const (
	creatorAlice = "acct-alice"
	creatorBob   = "acct-bob"
	creatorCarol = "acct-carol"
)

// makeChangeAt is makeChange plus the per-change envelope Timestamp the
// modifiedAt stamp derives from.
func makeChangeAt(versionId crdt.VersionId, ts int64, recId string, upsert bool, ops ...crdt.Op) crdt.Change {
	ch := makeChange(versionId, recId, upsert, ops...)
	ch.Timestamp = ts
	return ch
}

// makeChangeBy is makeChangeAt plus the per-change signer the
// modifiedBy stamp derives from.
func makeChangeBy(versionId crdt.VersionId, ts int64, creator, recId string, upsert bool, ops ...crdt.Op) crdt.Change {
	ch := makeChangeAt(versionId, ts, recId, upsert, ops...)
	ch.Creator = creator
	return ch
}

func TestSystemPropertiesHandler_ModifiedAtSeededOnCreate(t *testing.T) {
	ctrl := newPropsController(t, defaultRegistry())
	arena := &anyenc.Arena{}

	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChangeBy(
		"v1", 100, creatorAlice, testObjectId, true,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propName}, Payload: arena.NewString("hi")},
	)))

	rec := ctrl.Get(context.Background(), properties.Dataset, testObjectId)
	require.NotNil(t, rec)
	assert.EqualValues(t, 100, stampSecs(t, rec, "modifiedAt"), "create seeds modifiedAt from the change Timestamp")
	assert.Equal(t, creatorAlice, rec.GetString("modifiedBy"), "create seeds modifiedBy from the change Creator")
}

func TestSystemPropertiesHandler_ModifiedAtBumpsOnModify(t *testing.T) {
	ctrl := newPropsController(t, defaultRegistry())
	arena := &anyenc.Arena{}

	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChangeBy(
		"v1", 100, creatorAlice, testObjectId, true,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propName}, Payload: arena.NewString("hi")},
	)))
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChangeBy(
		"v2", 200, creatorBob, testObjectId, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propRating}, Payload: arena.NewNumberFloat64(5)},
	)))

	rec := ctrl.Get(context.Background(), properties.Dataset, testObjectId)
	require.NotNil(t, rec)
	assert.EqualValues(t, 200, stampSecs(t, rec, "modifiedAt"), "valid modify bumps modifiedAt")
	assert.Equal(t, creatorBob, rec.GetString("modifiedBy"), "valid modify moves modifiedBy to the change's signer")
}

// Out-of-order delivery: an older change (lower VersionId) arriving after
// a newer one must NOT regress the stamps — they are LWW-gated on the
// change's VersionId like any other field write, and both resolve to
// the same change.
func TestSystemPropertiesHandler_ModifiedAtOutOfOrderConverges(t *testing.T) {
	ctrl := newPropsController(t, defaultRegistry())
	arena := &anyenc.Arena{}

	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChangeBy(
		"v1", 100, creatorAlice, testObjectId, true,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propName}, Payload: arena.NewString("hi")},
	)))
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChangeBy(
		"v3", 300, creatorBob, testObjectId, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propRating}, Payload: arena.NewNumberFloat64(5)},
	)))
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChangeBy(
		"v2", 200, creatorCarol, testObjectId, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propName}, Payload: arena.NewString("later-but-older")},
	)))

	rec := ctrl.Get(context.Background(), properties.Dataset, testObjectId)
	require.NotNil(t, rec)
	assert.EqualValues(t, 300, stampSecs(t, rec, "modifiedAt"), "older change must not regress modifiedAt")
	assert.Equal(t, creatorBob, rec.GetString("modifiedBy"), "older change must not regress modifiedBy")
	assert.Equal(t, crdt.VersionId("v3"), crdt.GetRecordVersion(rec, "modifiedAt"))
	assert.Equal(t, crdt.VersionId("v3"), crdt.GetRecordVersion(rec, "modifiedBy"))
}

// A change whose every op fails validation stamps nothing: the stamps
// run after the per-op validation gate.
func TestSystemPropertiesHandler_ModifiedAtNotBumpedWhenAllOpsRejected(t *testing.T) {
	ctrl := newPropsController(t, defaultRegistry())
	arena := &anyenc.Arena{}

	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChangeBy(
		"v1", 100, creatorAlice, testObjectId, true,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propName}, Payload: arena.NewString("hi")},
	)))
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChangeBy(
		"v2", 200, creatorBob, testObjectId, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propRating}, Payload: arena.NewString("not-a-number")},
	)))

	rec := ctrl.Get(context.Background(), properties.Dataset, testObjectId)
	require.NotNil(t, rec)
	assert.EqualValues(t, 100, stampSecs(t, rec, "modifiedAt"), "fully-rejected change must not bump modifiedAt")
	assert.Equal(t, creatorAlice, rec.GetString("modifiedBy"), "fully-rejected change must not move modifiedBy")
}

// A multi-op RecordChange stamps each field exactly once (DeriveOnce),
// so the wire projection carries one derived op per stamp, not one
// per user op.
func TestSystemPropertiesHandler_ModifiedAtSingleStampPerRecord(t *testing.T) {
	ctrl := newPropsController(t, defaultRegistry())
	arena := &anyenc.Arena{}

	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChangeBy(
		"v1", 100, creatorAlice, testObjectId, true,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propName}, Payload: arena.NewString("hi")},
	)))

	res, err := ctrl.ApplyChangeWithResult(context.Background(), makeChangeBy(
		"v2", 200, creatorBob, testObjectId, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propName}, Payload: arena.NewString("bye")},
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propRating}, Payload: arena.NewNumberFloat64(5)},
	))
	require.NoError(t, err)

	assert.Equal(t, 1, countStampOps(res.DerivedOps, "modifiedAt"), "multi-op record must carry exactly one modifiedAt derived op")
	assert.Equal(t, 1, countStampOps(res.DerivedOps, "modifiedBy"), "multi-op record must carry exactly one modifiedBy derived op")
}

// countStampOps counts the row-root derived ops on field across every
// record of an apply result.
func countStampOps(derived [][]crdt.Op, field string) int {
	n := 0
	for _, recOps := range derived {
		for _, op := range recOps {
			if len(op.Path) == 1 && op.Path[0] == field {
				n++
			}
		}
	}
	return n
}

// Client writes addressing any.modifiedAt / any.modifiedBy are dropped
// by the scope gate, same as the other derived built-ins.
func TestSystemPropertiesHandler_ModifiedAtClientWriteDropped(t *testing.T) {
	r := defaultRegistry()
	r.SetScoped(typeAny, "modifiedAt", schema.KindNumber, schema.ScopeDerived)
	r.SetScoped(typeAny, "modifiedBy", schema.KindString, schema.ScopeDerived)
	ctrl := newPropsController(t, r)
	arena := &anyenc.Arena{}

	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChangeBy(
		"v1", 100, creatorAlice, testObjectId, true,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propName}, Payload: arena.NewString("hi")},
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, "modifiedAt"}, Payload: arena.NewNumberFloat64(9999)},
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, "modifiedBy"}, Payload: arena.NewString("acct-mallory")},
	)))

	rec := ctrl.Get(context.Background(), properties.Dataset, testObjectId)
	require.NotNil(t, rec)
	assert.Nil(t, rec.Get(typeAny, "modifiedAt"), "derived-scoped client op dropped")
	assert.Nil(t, rec.Get(typeAny, "modifiedBy"), "derived-scoped client op dropped")
	assert.EqualValues(t, 100, stampSecs(t, rec, "modifiedAt"), "handler stamp still lands at row root")
	assert.Equal(t, creatorAlice, rec.GetString("modifiedBy"), "handler stamp still lands at row root")
}

// The pair always moves together: a change with no Creator (hand-
// built, no tree) moves modifiedAt and unsets modifiedBy at the same
// version, so the row never pairs a newer time with an older signer;
// a change with no Timestamp stamps nothing.
func TestSystemPropertiesHandler_ModifiedByUnsetWhenSignerUnknown(t *testing.T) {
	ctrl := newPropsController(t, defaultRegistry())
	arena := &anyenc.Arena{}
	get := func() *anyenc.Value {
		rec := ctrl.Get(context.Background(), properties.Dataset, testObjectId)
		require.NotNil(t, rec)
		return rec
	}

	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChangeAt(
		"v1", 100, testObjectId, true,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propName}, Payload: arena.NewString("hi")},
	)))
	rec := get()
	assert.EqualValues(t, 100, stampSecs(t, rec, "modifiedAt"))
	assert.Nil(t, rec.Get("modifiedBy"), "no Creator: modifiedBy absent")
	assert.Equal(t, crdt.VersionId("v1"), crdt.GetRecordVersion(rec, "modifiedBy"), "but versioned with modifiedAt")

	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChangeBy(
		"v3", 300, creatorBob, testObjectId, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propRating}, Payload: arena.NewNumberFloat64(5)},
	)))
	rec = get()
	assert.EqualValues(t, 300, stampSecs(t, rec, "modifiedAt"))
	assert.Equal(t, creatorBob, rec.GetString("modifiedBy"))

	// An older unsigned change arriving late loses both gates.
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChangeAt(
		"v2", 200, testObjectId, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propName}, Payload: arena.NewString("late")},
	)))
	rec = get()
	assert.EqualValues(t, 300, stampSecs(t, rec, "modifiedAt"))
	assert.Equal(t, creatorBob, rec.GetString("modifiedBy"), "older change must not split the pair")

	// A newer unsigned change moves both: the signer becomes unknown.
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChangeAt(
		"v4", 400, testObjectId, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propName}, Payload: arena.NewString("bye")},
	)))
	rec = get()
	assert.EqualValues(t, 400, stampSecs(t, rec, "modifiedAt"))
	assert.Nil(t, rec.Get("modifiedBy"), "unsigned change unsets modifiedBy")
	assert.Equal(t, crdt.VersionId("v4"), crdt.GetRecordVersion(rec, "modifiedBy"))

	// No Timestamp: nothing moves, signer or not.
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChangeBy(
		"v5", 0, creatorCarol, testObjectId, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propRating}, Payload: arena.NewNumberFloat64(7)},
	)))
	rec = get()
	assert.EqualValues(t, 400, stampSecs(t, rec, "modifiedAt"))
	assert.Nil(t, rec.Get("modifiedBy"))
}

// stampPaths lists the paths of ops, for order-insensitive assertions.
func stampPaths(ops []crdt.Op) [][]string {
	paths := make([][]string, 0, len(ops))
	for _, op := range ops {
		paths = append(paths, op.Path)
	}
	return paths
}

// stampSecs reads a derived timestamp leaf as unix seconds, asserting it
// really is a datetime instant — a stamp that regressed to a plain
// number would otherwise read as a silent zero.
func stampSecs(t *testing.T, rec *anyenc.Value, field string) int64 {
	t.Helper()
	leaf := rec.Get(field)
	require.NotNil(t, leaf, "stamp %q present", field)
	ms, err := leaf.DateTimeMillis()
	require.NoError(t, err, "stamp %q is a datetime", field)
	return ms / 1000
}

// A synced write to any other dataset of the object bumps the row's
// modifiedAt / modifiedBy (crdt.ObjectStamper) — the row is the
// object's recency mark, not just the property store's, and the
// signer of that write is who it names.
func TestSystemPropertiesHandler_ModifiedAtBumpsOnDatasetWrite(t *testing.T) {
	const notes = "notes"
	dbPath := filepath.Join(t.TempDir(), "test.db")
	db, err := anystore.Open(context.Background(), dbPath, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	shared, err := db.Collection(context.Background(), "space_objects")
	require.NoError(t, err)
	ctrl, err := crdt.NewControllerWithShared(context.Background(), testObjectId, db,
		crdt.SharedCollections{properties.Dataset: shared},
		crdt.HandlerReg{Name: properties.Dataset, Handler: properties.New(defaultRegistry()), Schema: schema.Dataset{Dynamic: true}},
		crdt.HandlerReg{Name: notes, Handler: crdt.DefaultHandler{}, Schema: schema.Dataset{Dynamic: true}},
	)
	require.NoError(t, err)
	arena := &anyenc.Arena{}

	create := makeChangeBy("v1", 100, creatorAlice, testObjectId, true,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propName}, Payload: arena.NewString("hi")})
	create.ObjectCreatedAt = 100
	create.ObjectAuthor = creatorAlice
	require.NoError(t, ctrl.ApplyChange(context.Background(), create))
	notesWrite := func(ver crdt.VersionId, ts int64, creator string) crdt.Change {
		return crdt.Change{
			ObjectId: testObjectId, Dataset: notes, ChangeId: "ch-" + string(ver),
			VersionId: ver, Timestamp: ts, Creator: creator, DataVersion: "notes-v1",
			Records: []crdt.RecordChange{{Id: "r1", Upsert: true, Ops: []crdt.Op{
				{Type: crdt.OpSet, Path: []string{"text"}, Payload: arena.NewString("body")},
			}}},
		}
	}
	res, err := ctrl.ApplyChangeWithResult(context.Background(), notesWrite("v2", 200, creatorBob))
	require.NoError(t, err)
	require.Len(t, res.ObjectStamps, 1)
	assert.ElementsMatch(t, [][]string{{"modifiedAt"}, {"modifiedBy"}}, stampPaths(res.ObjectStamps[0].Ops))

	rec := ctrl.Get(context.Background(), properties.Dataset, testObjectId)
	require.NotNil(t, rec)
	assert.EqualValues(t, 200, stampSecs(t, rec, "modifiedAt"), "dataset write bumps the object's modifiedAt")
	assert.Equal(t, creatorBob, rec.GetString("modifiedBy"), "dataset write names its signer")
	assert.EqualValues(t, 100, stampSecs(t, rec, "createdAt"), "creation stamps untouched")
	assert.Equal(t, creatorAlice, rec.GetString("author"), "creation stamps untouched")
	assert.Equal(t, anyenc.TypeDateTime, rec.Get("modifiedAt").Type())

	// A second dataset write keeps both moving.
	require.NoError(t, ctrl.ApplyChange(context.Background(), notesWrite("v3", 300, creatorCarol)))
	rec = ctrl.Get(context.Background(), properties.Dataset, testObjectId)
	assert.EqualValues(t, 300, stampSecs(t, rec, "modifiedAt"))
	assert.Equal(t, creatorCarol, rec.GetString("modifiedBy"))
}

// TestPreValidate_ReservedCarrier pins the carrier rule: a user type
// declaring a reserved module is the type of its own root only. Any
// other row is refused however the type arrives (a single-path any.type
// $set, the multi-field form); a row that already has it keeps writing;
// nothing is checked without a resolver.
func TestPreValidate_ReservedCarrier(t *testing.T) {
	const reservedT = "reservedT"
	h := properties.New(preflightRegistry())
	h.ReservedCarrier = func(typeId string) bool { return typeId == reservedT }
	a := &anyenc.Arena{}
	setType := func(id string) *crdt.Change {
		return singlePathChange(crdt.OpSet, []string{typeAny, anytype.FieldType}, a.NewString(id))
	}

	err := h.PreValidate(setType(reservedT), nil)
	require.ErrorIs(t, err, properties.ErrReservedCarrier)
	var ve *properties.ValidationError
	require.True(t, errors.As(err, &ve))
	assert.Equal(t, properties.ReasonReservedCarrier, ve.Reason)
	assert.Equal(t, reservedT, ve.TypeId)
	assert.Equal(t, testObjectId, ve.ObjectId)

	payload := a.NewObject()
	payload.Set(typeAny+"."+anytype.FieldType, a.NewString(reservedT))
	require.ErrorIs(t, h.PreValidate(multiFieldChange(payload), nil), properties.ErrReservedCarrier)

	// The type's own root passes — identified by the change's ObjectId
	// (what the controller stamps for the shared objects row), in the
	// empty-id upsert form too. A record id naming the root on another
	// object's change is not the row and does not pass; an unstamped
	// change fails closed.
	own := setType(reservedT)
	own.ObjectId, own.Records[0].Id = reservedT, ""
	require.NoError(t, h.PreValidate(own, nil))
	spoof := setType(reservedT)
	spoof.Records[0].Id = reservedT
	require.ErrorIs(t, h.PreValidate(spoof, nil), properties.ErrReservedCarrier)
	unstamped := setType(reservedT)
	unstamped.ObjectId, unstamped.Records[0].Id = "", ""
	require.ErrorIs(t, h.PreValidate(unstamped, nil), properties.ErrReservedCarrier)
	// A row already carrying it passes.
	require.NoError(t, h.PreValidate(setType(reservedT), beforeWithMembers(a, reservedT)))
	// Another type stays settable.
	require.NoError(t, h.PreValidate(setType(propUserT), nil))

	bare := properties.New(preflightRegistry())
	require.NoError(t, bare.PreValidate(setType(reservedT), nil))
}

func TestInboundCreate_PermitsUnsetOfNonSyncedScopeForConvergence(t *testing.T) {
	ctx := context.Background()
	a := &anyenc.Arena{}
	h := properties.New(scopedRegistry())

	t.Run("single_path", func(t *testing.T) {
		require.ErrorIs(t, h.PreValidate(singlePathChange(crdt.OpUnset, []string{typeAny, propPin}, nil), nil), properties.ErrScopeMismatch)
		require.ErrorIs(t, h.PreValidate(singlePathChange(crdt.OpUnset, []string{typeAny, propRead}, nil), nil), properties.ErrScopeMismatch)

		ctrl := newPropsController(t, scopedRegistry())
		res, err := ctrl.ApplyChangeWithResult(ctx, makeChange("v1", testObjectId, true,
			crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propName}, Payload: a.NewString("ok")},
			crdt.Op{Type: crdt.OpUnset, Path: []string{typeAny, propPin}},
			crdt.Op{Type: crdt.OpUnset, Path: []string{typeAny, propRead}},
		))
		require.NoError(t, err)
		assert.Empty(t, res.Rejections)
		rec := ctrl.Get(ctx, properties.Dataset, testObjectId)
		require.NotNil(t, rec)
		assert.Equal(t, "ok", rec.GetString(typeAny, propName))
		assert.Equal(t, crdt.VersionId("v1"), crdt.GetRecordVersion(rec, typeAny, propPin))
		assert.Equal(t, crdt.VersionId("v1"), crdt.GetRecordVersion(rec, typeAny, propRead))
	})

	t.Run("multi_field", func(t *testing.T) {
		multi := a.NewObject()
		multi.Set(typeAny+"."+propPin, a.NewNull())
		multi.Set(typeAny+"."+propRating, a.NewNull())
		require.ErrorIs(t, h.PreValidate(singlePathChange(crdt.OpUnset, nil, multi), nil), properties.ErrScopeMismatch)

		ctrl := newPropsController(t, scopedRegistry())
		res, err := ctrl.ApplyChangeWithResult(ctx, makeChange("v1", testObjectId, true,
			crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propName}, Payload: a.NewString("ok")},
			crdt.Op{Type: crdt.OpUnset, Payload: multi},
		))
		require.NoError(t, err)
		assert.Empty(t, res.Rejections)
		rec := ctrl.Get(ctx, properties.Dataset, testObjectId)
		require.NotNil(t, rec)
		assert.Equal(t, crdt.VersionId("v1"), crdt.GetRecordVersion(rec, typeAny, propPin))
		assert.Equal(t, crdt.VersionId("v1"), crdt.GetRecordVersion(rec, typeAny, propRating))
	})

	t.Run("derived_still_rejected_inbound", func(t *testing.T) {
		reg := scopedRegistry()
		reg.SetScoped(typeAny, "createdAt", schema.KindNumber, schema.ScopeDerived)
		multiOnly := a.NewObject()
		multiOnly.Set(typeAny+".createdAt", a.NewNull())
		multiMixed := a.NewObject()
		multiMixed.Set(typeAny+".createdAt", a.NewNull())
		multiMixed.Set(typeAny+"."+propRating, a.NewNull())

		for _, upsert := range []bool{true, false} {
			for _, tc := range []struct {
				name      string
				op        crdt.Op
				hasRating bool
			}{
				{"path", crdt.Op{Type: crdt.OpUnset, Path: []string{typeAny, "createdAt"}}, false},
				{"multi_only", crdt.Op{Type: crdt.OpUnset, Payload: multiOnly}, false},
				{"multi_mixed", crdt.Op{Type: crdt.OpUnset, Payload: multiMixed}, true},
			} {
				ctrl := newPropsController(t, reg)
				if !upsert {
					require.NoError(t, ctrl.ApplyChange(ctx, makeChange("v0", testObjectId, true,
						crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propName}, Payload: a.NewString("init")})))
				}
				res, err := ctrl.ApplyChangeWithResult(ctx, makeChange("v1", testObjectId, upsert,
					crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propName}, Payload: a.NewString("ok")},
					tc.op,
				))
				require.NoError(t, err, tc.name)
				require.Len(t, res.Rejections, 1, tc.name)
				assert.ErrorIs(t, res.Rejections[0].Err, properties.ErrScopeMismatch, tc.name)
				rec := ctrl.Get(ctx, properties.Dataset, testObjectId)
				require.NotNil(t, rec, tc.name)
				assert.Equal(t, "ok", rec.GetString(typeAny, propName), tc.name)
				assert.Empty(t, crdt.GetRecordVersion(rec, typeAny, "createdAt"), tc.name)
				if tc.hasRating {
					assert.Equal(t, crdt.VersionId("v1"), crdt.GetRecordVersion(rec, typeAny, propRating), tc.name)
				}
			}
		}
	})
}

func TestPreValidate_UnsetScopeErrorAndOneSegmentMultiField(t *testing.T) {
	ctx := context.Background()
	h := properties.New(scopedRegistry())
	for _, c := range []struct {
		prop  string
		scope schema.Scope
	}{{propPin, schema.ScopeLocal}, {propRead, schema.ScopeAccount}} {
		err := h.PreValidate(singlePathChange(crdt.OpUnset, []string{typeAny, c.prop}, nil), nil)
		require.ErrorIs(t, err, properties.ErrScopeMismatch, c.prop)
		var ve *properties.ValidationError
		require.True(t, errors.As(err, &ve), c.prop)
		assert.Equal(t, properties.ReasonScopeMismatch, ve.Reason, c.prop)
		assert.Equal(t, typeAny, ve.TypeId, c.prop)
		assert.Equal(t, c.prop, ve.PropId, c.prop)
		assert.Equal(t, c.scope, ve.DeclaredScope, c.prop)
		assert.Equal(t, schema.ScopeSynced, ve.WriteRoute, c.prop)
	}
	require.NoError(t, h.PreValidate(singlePathChange(crdt.OpUnset, []string{typeAny, propName}, nil), nil))

	a := &anyenc.Arena{}
	require.NoError(t, h.PreValidate(singlePathChange(crdt.OpUnset, []string{"tX"}, nil), nil))
	ns := a.NewObject()
	ns.Set("tX", a.NewNull())
	require.NoError(t, h.PreValidate(singlePathChange(crdt.OpUnset, nil, ns), nil))

	ctrl := newPropsController(t, scopedRegistry())
	res, err := ctrl.ApplyChangeWithResult(ctx, makeChange("v1", testObjectId, true,
		crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propName}, Payload: a.NewString("ok")},
		crdt.Op{Type: crdt.OpUnset, Payload: ns},
	))
	require.NoError(t, err)
	assert.Empty(t, res.Rejections)
	rec := ctrl.Get(ctx, properties.Dataset, testObjectId)
	require.NotNil(t, rec)
	assert.Equal(t, crdt.VersionId("v1"), crdt.GetRecordVersion(rec, "tX"))

	for _, key := range []string{"", "." + propPin, typeAny + ".", "."} {
		multi := a.NewObject()
		multi.Set(key, a.NewNull())
		require.ErrorIs(t, h.PreValidate(singlePathChange(crdt.OpUnset, nil, multi), nil), properties.ErrInvalidPath, key)
		for _, upsert := range []bool{true, false} {
			c2 := newPropsController(t, scopedRegistry())
			if !upsert {
				require.NoError(t, c2.ApplyChange(ctx, makeChange("v0", testObjectId, true,
					crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propName}, Payload: a.NewString("ok")})))
			}
			r2, aerr := c2.ApplyChangeWithResult(ctx, makeChange("v1", testObjectId, upsert,
				crdt.Op{Type: crdt.OpUnset, Payload: multi}))
			require.NoError(t, aerr, key)
			require.Len(t, r2.Rejections, 1, key)
			assert.ErrorIs(t, r2.Rejections[0].Err, crdt.ErrInvalidPath, key)
			var ve *properties.ValidationError
			assert.False(t, errors.As(r2.Rejections[0].Err, &ve), key)
		}
		verr := newPropsController(t, scopedRegistry()).ValidateChange(makeChange("v2", testObjectId, true,
			crdt.Op{Type: crdt.OpUnset, Payload: multi}))
		assert.ErrorIs(t, verr, crdt.ErrInvalidPath, key)
	}

	// Broad namespace $unset is refused on local PreValidate when the namespace declares local or account
	// properties (naming the lowest propId deterministically), while derived/synced-only namespaces pass
	// and inbound/replay applies stay permissive so cross-device and Reindex state converges as types evolve.
	pInfo := func(id, name string, sc schema.Scope) types.PropInfo {
		return types.PropInfo{Id: id, Name: name, Kind: schema.KindString, Scope: sc}
	}
	mixedReg := types.NewLiveRegistry(nil, map[string]map[string]types.PropInfo{
		typeAny: {
			propName:   pInfo(propName, "Name", schema.ScopeSynced),
			propRating: {Id: propRating, Name: "Rating", Kind: schema.KindNumber, Scope: schema.ScopeSynced},
		},
		"tS":    {"s": pInfo("s", "S", schema.ScopeSynced)},
		"tDer":  {"s": pInfo("s", "S", schema.ScopeSynced), "d": pInfo("d", "D", schema.ScopeDerived)},
		"tL":    {"s": pInfo("s", "S", schema.ScopeSynced), "l": pInfo("l", "LocalProp", schema.ScopeLocal)},
		"tA":    {"s": pInfo("s", "S", schema.ScopeSynced), "a": pInfo("a", "AcctProp", schema.ScopeAccount)},
		"tBoth": {"s": pInfo("s", "S", schema.ScopeSynced), "l": pInfo("l", "LocalProp", schema.ScopeLocal), "a": pInfo("a", "AcctProp", schema.ScopeAccount)},
	})
	hMixed := properties.New(mixedReg)
	for _, allowedNs := range []string{"tS", "tDer", "unknownNs"} {
		require.NoError(t, hMixed.PreValidate(singlePathChange(crdt.OpUnset, []string{allowedNs}, nil), nil), allowedNs)
		nsAllowed := a.NewObject()
		nsAllowed.Set(allowedNs, a.NewNull())
		require.NoError(t, hMixed.PreValidate(singlePathChange(crdt.OpUnset, nil, nsAllowed), nil), allowedNs)
	}

	for _, tc := range []struct {
		typeId string
		prop   string
		name   string
		scope  schema.Scope
	}{
		{"tL", "l", "LocalProp", schema.ScopeLocal},
		{"tA", "a", "AcctProp", schema.ScopeAccount},
		{"tBoth", "a", "AcctProp", schema.ScopeAccount},
	} {
		nsObj := a.NewObject()
		nsObj.Set(tc.typeId, a.NewNull())
		for _, ch := range []*crdt.Change{
			singlePathChange(crdt.OpUnset, []string{tc.typeId}, nil),
			singlePathChange(crdt.OpUnset, nil, nsObj),
		} {
			err := hMixed.PreValidate(ch, nil)
			require.ErrorIs(t, err, properties.ErrScopeMismatch, tc.typeId)
			var ve *properties.ValidationError
			require.True(t, errors.As(err, &ve), tc.typeId)
			assert.Equal(t, properties.ReasonScopeMismatch, ve.Reason)
			assert.Equal(t, tc.typeId, ve.TypeId)
			assert.Equal(t, tc.prop, ve.PropId)
			assert.Equal(t, tc.name, ve.PropName)
			assert.Equal(t, tc.scope, ve.DeclaredScope)
			assert.Equal(t, schema.ScopeSynced, ve.WriteRoute)
		}

		// One-character "t.p" key check on local/account scope.
		oneCharReg := defaultRegistry()
		oneCharReg.SetScoped("x", "p", schema.KindString, tc.scope)
		oneCharObj := a.NewObject()
		oneCharObj.Set("x.p", a.NewNull())
		require.ErrorIs(t, properties.New(oneCharReg).PreValidate(singlePathChange(crdt.OpUnset, nil, oneCharObj), nil), properties.ErrScopeMismatch)

		// Inbound / replay applies (BeforeCreate and BeforeModify) stay permissive on both broad namespace
		// and 2-segment $unset so cross-tree arrival order and Reindex always converge.
		for _, upsert := range []bool{true, false} {
			for _, op := range []crdt.Op{
				{Type: crdt.OpUnset, Path: []string{tc.typeId}},
				{Type: crdt.OpUnset, Payload: nsObj},
			} {
				cm := newPropsController(t, mixedReg)
				if !upsert {
					require.NoError(t, cm.ApplyChange(ctx, makeChange("v0", testObjectId, true,
						crdt.Op{Type: crdt.OpSet, Path: []string{tc.typeId, "s"}, Payload: a.NewString("before")})))
				}
				rm, merr := cm.ApplyChangeWithResult(ctx, makeChange("v1", testObjectId, upsert,
					crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propName}, Payload: a.NewString("ok")},
					op,
				))
				require.NoError(t, merr, tc.typeId)
				assert.Empty(t, rm.Rejections, tc.typeId)
				gotRec := cm.Get(ctx, properties.Dataset, testObjectId)
				require.NotNil(t, gotRec)
				assert.Nil(t, gotRec.Get(tc.typeId, "s"))
				assert.Equal(t, crdt.VersionId("v1"), crdt.GetRecordVersion(gotRec, tc.typeId))
			}

			mixedPayload := a.NewObject()
			mixedPayload.Set(tc.typeId, a.NewNull())
			mixedPayload.Set(tc.typeId+"."+tc.prop, a.NewNull())
			require.ErrorIs(t, hMixed.PreValidate(singlePathChange(crdt.OpUnset, nil, mixedPayload), nil), properties.ErrScopeMismatch)
			cm := newPropsController(t, mixedReg)
			if !upsert {
				require.NoError(t, cm.ApplyChange(ctx, makeChange("v0", testObjectId, true,
					crdt.Op{Type: crdt.OpSet, Path: []string{tc.typeId, "s"}, Payload: a.NewString("before")})))
			}
			rm, merr := cm.ApplyChangeWithResult(ctx, makeChange("v1", testObjectId, upsert,
				crdt.Op{Type: crdt.OpSet, Path: []string{typeAny, propName}, Payload: a.NewString("ok")},
				crdt.Op{Type: crdt.OpUnset, Payload: mixedPayload},
			))
			require.NoError(t, merr, tc.typeId)
			assert.Empty(t, rm.Rejections, tc.typeId)
			gotRec := cm.Get(ctx, properties.Dataset, testObjectId)
			require.NotNil(t, gotRec)
			assert.Nil(t, gotRec.Get(tc.typeId, "s"))
			assert.Equal(t, crdt.VersionId("v1"), crdt.GetRecordVersion(gotRec, tc.typeId))
		}
	}
}
