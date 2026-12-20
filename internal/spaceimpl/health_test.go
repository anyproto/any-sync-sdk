package spaceimpl

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/handler"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/properties"
	"github.com/anyproto/any-sync-sdk/internal/schema"
	"github.com/anyproto/any-sync-sdk/internal/spaceobjects"
	"github.com/anyproto/any-sync-sdk/internal/spacesync"
	"github.com/anyproto/any-sync-sdk/internal/types"
	anytype "github.com/anyproto/any-sync-sdk/internal/types/any"
	"github.com/anyproto/any-sync-sdk/space"
)

func roundTripWireChange(t *testing.T, ch crdt.Change) crdt.Change {
	t.Helper()
	raw, err := object.NewCodec().Encode(&ch)
	require.NoError(t, err)
	dec, err := object.NewCodec().Decode(raw)
	require.NoError(t, err)
	dec.SpaceId, dec.ObjectId, dec.ChangeId, dec.VersionId, dec.Timestamp, dec.AddSeq =
		ch.SpaceId, ch.ObjectId, ch.ChangeId, ch.VersionId, ch.Timestamp, ch.AddSeq
	return dec
}

func TestSpaceHealth_MarksAndParked(t *testing.T) {
	ctx := context.Background()
	sp, objId := newOfflineSpace(t)
	a := &anyenc.Arena{}

	h0, err := sp.Health(ctx)
	require.NoError(t, err)
	assert.False(t, h0.NeedsClientUpgrade())
	assert.Zero(t, h0.ParkedChanges)

	obj, err := sp.store.Get(ctx, objId)
	require.NoError(t, err)
	assert.Equal(t, properties.FormatVersion, obj.Controller().FormatVersion(properties.Dataset))
	require.NoError(t, obj.ApplyDecoded(ctx, roundTripWireChange(t, crdt.Change{
		SpaceId: sp.id, ObjectId: objId, Dataset: properties.Dataset, FormatVersion: 5,
		VersionId: "~0050", ChangeId: "future-fv5",
		Records: []crdt.RecordChange{{Id: objId, Ops: []crdt.Op{{
			Type: crdt.OpSet, Path: []string{anytype.TypeId, "name"}, Payload: a.NewString("Future Name"),
		}}}},
	})))

	parkTs := int64(1700000123)
	require.NoError(t, sp.store.Park(ctx, spaceobjects.DetachedRow{
		ChangeId: "parked-1", SpaceId: sp.id, ObjectId: objId, AddSeq: 99, OrderId: "~0099",
		Timestamp: parkTs, Payload: []byte("raw"),
		Pending: []types.DataVersionPair{{TypeId: "missing-type", ShortId: "s1"}},
		Dataset: properties.Dataset,
	}))

	want := map[string]int{properties.Dataset: properties.FormatVersion}
	oh, err := sp.ObjectHealth(ctx, objId)
	require.NoError(t, err)
	assert.True(t, oh.NeedsClientUpgrade())
	assert.Equal(t, want, oh.UpgradeMarks)
	assert.Equal(t, 1, oh.ParkedCount)
	assert.Equal(t, time.Unix(parkTs, 0).UTC(), oh.OldestParkedAt)

	sh, err := sp.Health(ctx)
	require.NoError(t, err)
	assert.True(t, sh.NeedsClientUpgrade())
	assert.Equal(t, 1, sh.UpgradeMarkedObjects)
	assert.Equal(t, want, sh.UpgradeMarks)
	assert.Equal(t, 1, sh.ParkedChanges)
	assert.Equal(t, 1, sh.ParkedObjects)
	assert.Equal(t, time.Unix(parkTs, 0).UTC(), sh.OldestParkedAt)

	dbg, err := sp.Debug().Object(ctx, objId)
	require.NoError(t, err)
	assert.Equal(t, want, dbg.UpgradeMarks)
	assert.Equal(t, 1, dbg.ParkedCount)

	row, err := sp.Objects().Get(ctx, objId)
	require.NoError(t, err)
	assert.Equal(t, "Future Name", row.GetString(anytype.TypeId, "name"))
}

func TestProperties_SyncedUnsetOfNonSyncedScopeRejected(t *testing.T) {
	ctx := context.Background()
	sp, _ := newOfflineSpace(t)
	typeId, err := sp.Types().Create(ctx, space.TypeCreateParams{Name: "T"})
	require.NoError(t, err)
	ps, err := sp.Types().AddProperty(ctx, typeId, space.PropertyDraft{Name: "PS", Kind: space.PropertyKindString})
	require.NoError(t, err)
	pl, err := sp.Types().AddProperty(ctx, typeId, space.PropertyDraft{Name: "PL", Kind: space.PropertyKindString, Scope: space.ScopeLocal})
	require.NoError(t, err)
	pa, err := sp.Types().AddProperty(ctx, typeId, space.PropertyDraft{Name: "PA", Kind: space.PropertyKindString, Scope: space.ScopeAccount})
	require.NoError(t, err)

	objId, err := sp.Objects().Create(ctx, space.CreateObjectOpts{Type: typeId})
	require.NoError(t, err)
	_, err = sp.Properties().Set(ctx, objId, typeId, map[string]any{ps: "shared"})
	require.NoError(t, err)
	_, err = sp.Properties().Set(ctx, objId, typeId, map[string]any{pl: "mine"})
	require.NoError(t, err)

	unset := func(op space.Op) error {
		_, merr := sp.Modify(ctx, space.ModifyBatch{
			ObjectId: objId,
			Dataset:  properties.Dataset,
			Records:  []space.RecordModify{{Id: objId, Ops: []space.Op{op}}},
		})
		return merr
	}
	for _, c := range []struct {
		prop, name string
		scope      schema.Scope
	}{{pl, "PL", schema.ScopeLocal}, {pa, "PA", schema.ScopeAccount}} {
		p := typeId + "." + c.prop
		for _, op := range []space.Op{
			{Type: space.OpUnset, Path: p},
			{Type: space.OpUnset, Value: map[string]any{p: nil}},
		} {
			merr := unset(op)
			require.ErrorIs(t, merr, properties.ErrScopeMismatch, c.name)
			var ve *properties.ValidationError
			require.True(t, errors.As(merr, &ve), c.name)
			assert.Equal(t, properties.ReasonScopeMismatch, ve.Reason, c.name)
			assert.Equal(t, typeId, ve.TypeId, c.name)
			assert.Equal(t, c.prop, ve.PropId, c.name)
			assert.Equal(t, c.name, ve.PropName, c.name)
			assert.Equal(t, c.scope, ve.DeclaredScope, c.name)
			assert.Equal(t, schema.ScopeSynced, ve.WriteRoute, c.name)
		}
	}

	// Synced $unset of the synced property passes locally and inbound.
	require.NoError(t, unset(space.Op{Type: space.OpUnset, Path: typeId + "." + ps}))
	rowPS, err := sp.Objects().Get(ctx, objId)
	require.NoError(t, err)
	assert.Nil(t, rowPS.Get(typeId, ps))
	_, err = sp.Properties().Set(ctx, objId, typeId, map[string]any{ps: "again"})
	require.NoError(t, err)

	obj, err := sp.store.Get(ctx, objId)
	require.NoError(t, err)
	rowPS, err = sp.Objects().Get(ctx, objId)
	require.NoError(t, err)
	resPS, _, err := obj.Controller().ApplyChangeWithOptions(ctx, crdt.Change{
		SpaceId: sp.id, ObjectId: objId, Dataset: properties.Dataset,
		VersionId: crdt.NextVersion(crdt.GetRecordVersion(rowPS, typeId, ps)), ChangeId: "unset-ps",
		Records: []crdt.RecordChange{{Id: objId, Ops: []crdt.Op{{Type: crdt.OpUnset, Path: []string{typeId, ps}}}}},
	}, crdt.ApplyOptions{PreserveCursor: true})
	require.NoError(t, err)
	assert.Empty(t, resPS.Rejections)
	rowPS, err = sp.Objects().Get(ctx, objId)
	require.NoError(t, err)
	assert.Nil(t, rowPS.Get(typeId, ps))

	a := &anyenc.Arena{}
	path := typeId + "." + pl
	multi := a.NewObject()
	multi.Set(path, a.NewNull())

	// Inbound synced $set on a local property is still shed by validateField.
	rowBeforeSet, err := sp.Objects().Get(ctx, objId)
	require.NoError(t, err)
	resRemoteSet, _, err := obj.Controller().ApplyChangeWithOptions(ctx, crdt.Change{
		SpaceId: sp.id, ObjectId: objId, Dataset: properties.Dataset,
		VersionId: crdt.NextVersion(crdt.GetRecordVersion(rowBeforeSet, typeId, pl)), ChangeId: "set-local-remote",
		Records: []crdt.RecordChange{{Id: objId, Ops: []crdt.Op{
			{Type: crdt.OpSet, Path: []string{typeId, pl}, Payload: a.NewString("remote")},
		}}},
	}, crdt.ApplyOptions{PreserveCursor: true})
	require.NoError(t, err)
	assert.Len(t, resRemoteSet.Rejections, 1)
	rowAfterSet, err := sp.Objects().Get(ctx, objId)
	require.NoError(t, err)
	assert.Equal(t, "mine", rowAfterSet.GetString(typeId, pl))

	// Inbound 2-segment $unset stays permissive so cross-tree arrival order and Reindex converge.
	for i, op := range []crdt.Op{
		{Type: crdt.OpUnset, Path: []string{typeId, pl}},
		{Type: crdt.OpUnset, Payload: multi},
	} {
		rowBefore, gerr := sp.Objects().Get(ctx, objId)
		require.NoError(t, gerr)
		ver := crdt.NextVersion(crdt.GetRecordVersion(rowBefore, typeId, pl))
		res, _, aerr := obj.Controller().ApplyChangeWithOptions(ctx, crdt.Change{
			SpaceId: sp.id, ObjectId: objId, Dataset: properties.Dataset,
			VersionId: ver, ChangeId: "unset-local-" + string(rune('a'+i)),
			Records: []crdt.RecordChange{{Id: objId, Ops: []crdt.Op{op}}},
		}, crdt.ApplyOptions{PreserveCursor: true})
		require.NoError(t, aerr)
		assert.Empty(t, res.Rejections)
	}

	_, err = sp.Properties().Set(ctx, objId, typeId, map[string]any{pl: "mine"})
	require.NoError(t, err)

	inj, err := obj.InjectedSet(ctx, crdt.Change{
		Dataset: properties.Dataset, VersionId: "~!!#,",
		Records: []crdt.RecordChange{{Id: objId, Ops: []crdt.Op{
			{Type: crdt.OpSet, Path: []string{typeId, pa}, Payload: a.NewString("acct")},
		}}},
	})
	require.NoError(t, err)
	require.Empty(t, inj.Rejections)

	resAcc, _, err := obj.Controller().ApplyChangeWithOptions(ctx, crdt.Change{
		SpaceId: sp.id, ObjectId: objId, Dataset: properties.Dataset,
		VersionId: crdt.NextVersion("~!!#,"), ChangeId: "unset-acct",
		Records: []crdt.RecordChange{{Id: objId, Ops: []crdt.Op{
			{Type: crdt.OpUnset, Path: []string{typeId, pa}},
		}}},
	}, crdt.ApplyOptions{PreserveCursor: true})
	require.NoError(t, err)
	assert.Empty(t, resAcc.Rejections)

	inj, err = obj.InjectedSet(ctx, crdt.Change{
		Dataset: properties.Dataset, VersionId: crdt.NextVersion(crdt.NextVersion("~!!#,")),
		Records: []crdt.RecordChange{{Id: objId, Ops: []crdt.Op{
			{Type: crdt.OpSet, Path: []string{typeId, pa}, Payload: a.NewString("acct")},
		}}},
	})
	require.NoError(t, err)
	require.Empty(t, inj.Rejections)

	// Broad namespace $unset on a mixed-scope type is refused on local writes,
	// preserving both device-local and account-scoped values.
	cancelNil := sp.Changes().Subscribe(nil)
	cancelNil()
	cancelNil()
	for _, op := range []space.Op{
		{Type: space.OpUnset, Path: typeId},
		{Type: space.OpUnset, Value: map[string]any{typeId: nil}},
	} {
		require.ErrorIs(t, unset(op), properties.ErrScopeMismatch)
	}
	rowBroad, err := sp.Objects().Get(ctx, objId)
	require.NoError(t, err)
	assert.Equal(t, "mine", rowBroad.GetString(typeId, pl))
	assert.Equal(t, "acct", rowBroad.GetString(typeId, pa))

	// Synced-only collection namespace $unset clears the namespace, and adding a local property afterwards
	// does not resurrect the cleared synced value on Reindex (inbound/replay stays convergent).
	syncColId, err := sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "SyncedTag"})
	require.NoError(t, err)
	tagProp, err := sp.Collections().AddProperty(ctx, syncColId, space.PropertyDraft{Name: "MovedAt", Kind: space.PropertyKindString})
	require.NoError(t, err)
	_, err = sp.Properties().AttachCollection(ctx, objId, syncColId)
	require.NoError(t, err)
	_, err = sp.Properties().Set(ctx, objId, syncColId, map[string]any{tagProp: "2026-12-06"})
	require.NoError(t, err)
	require.NoError(t, unset(space.Op{Type: space.OpUnset, Path: syncColId}))
	rowCleared, err := sp.Objects().Get(ctx, objId)
	require.NoError(t, err)
	assert.Nil(t, rowCleared.Get(syncColId))

	lateLocal, err := sp.Collections().AddProperty(ctx, syncColId, space.PropertyDraft{Name: "PinTag", Kind: space.PropertyKindString, Scope: space.ScopeLocal})
	require.NoError(t, err)
	require.ErrorIs(t, unset(space.Op{Type: space.OpUnset, Path: syncColId}), properties.ErrScopeMismatch)
	_, err = sp.Properties().Set(ctx, objId, syncColId, map[string]any{lateLocal: "local-keep"})
	require.NoError(t, err)
	require.NoError(t, sp.store.Reindex(ctx, objId))
	rowReindexed, err := sp.Objects().Get(ctx, objId)
	require.NoError(t, err)
	assert.Nil(t, rowReindexed.Get(syncColId, tagProp), "rebuild must keep historical broad unset convergent after local prop is added")
	assert.Equal(t, "local-keep", rowReindexed.GetString(syncColId, lateLocal))
}

func TestSpacesyncCatchup_SkipsSettingsTreeWithoutUpgradeMark(t *testing.T) {
	ctx := context.Background()
	s, objA := newOfflineSpace(t)
	objB, err := s.Objects().Create(ctx, space.CreateObjectOpts{Type: "wt-type"})
	require.NoError(t, err)
	objC, err := s.Objects().Create(ctx, space.CreateObjectOpts{Type: "wt-type"})
	require.NoError(t, err)
	require.NoError(t, s.Objects().Delete(ctx, objB))

	handle, err := s.app.GetSpace(ctx, s.id)
	require.NoError(t, err)
	st := handle.Inner().Storage()
	hs := st.HeadStorage()
	settingsId := st.StateStorage().SettingsId()
	settingsEntry, err := hs.GetEntry(ctx, settingsId)
	require.NoError(t, err)
	require.Positive(t, settingsEntry.LastAddSeq)
	maxSeq, err := hs.MaxLastAddSeq(ctx)
	require.NoError(t, err)

	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "fresh.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	store := spaceobjects.NewStore(spaceobjects.StoreConfig{
		Space: handle.Inner(), DB: db, SignKey: s.app.AccountKeys().SignKey, SpaceId: s.id,
		Alloc: object.NewVersionAllocator(""),
		ExtTypes: []handler.Type{{
			Id: "wt-type", Name: "WT",
			Datasets: []handler.Dataset{{
				Name: "wt_notes", DataVersion: "wt-notes-v1", Handler: crdt.DefaultHandler{},
				Schema: schema.Dataset{Fields: []schema.Field{
					{Id: "title", Schema: schema.Leaf(schema.KindString), Scope: schema.ScopeSynced},
					{Id: "unread", Schema: schema.Leaf(schema.KindBoolean), Scope: schema.ScopeLocal},
				}},
			}},
		}},
	})
	require.NoError(t, store.EnsureApplySeq(ctx))
	t.Cleanup(func() { _ = store.Close() })

	require.NoError(t, spacesync.Run(ctx, s.app, db, store))

	meta, err := db.Collection(ctx, crdt.MetaCollectionName)
	require.NoError(t, err)
	wm, err := crdt.LoadSpaceMaxAddSeq(ctx, meta, s.id)
	require.NoError(t, err)
	assert.Equal(t, maxSeq, wm)

	_, hasSettings, err := crdt.ReadMetaRow(ctx, meta, settingsId)
	require.NoError(t, err)
	assert.False(t, hasSettings)
	_, hasDeleted, err := crdt.ReadMetaRow(ctx, meta, objB)
	require.NoError(t, err)
	assert.False(t, hasDeleted)
	_, hasA, err := crdt.ReadMetaRow(ctx, meta, objA)
	require.NoError(t, err)
	assert.True(t, hasA)
	_, hasC, err := crdt.ReadMetaRow(ctx, meta, objC)
	require.NoError(t, err)
	assert.True(t, hasC)

	h, err := store.Health(ctx)
	require.NoError(t, err)
	assert.Zero(t, h.UpgradeMarkedObjects)
	assert.False(t, h.NeedsClientUpgrade())
}

func TestProperties_LocalUnsetRefusalMatrixAndLowestPropId(t *testing.T) {
	ctx := context.Background()
	sp, _ := newOfflineSpace(t)
	typeId, err := sp.Types().Create(ctx, space.TypeCreateParams{Name: "T"})
	require.NoError(t, err)
	ps, err := sp.Types().AddProperty(ctx, typeId, space.PropertyDraft{Name: "PS", Kind: space.PropertyKindString})
	require.NoError(t, err)
	pl, err := sp.Types().AddProperty(ctx, typeId, space.PropertyDraft{Name: "PL", Kind: space.PropertyKindString, Scope: space.ScopeLocal})
	require.NoError(t, err)
	pa, err := sp.Types().AddProperty(ctx, typeId, space.PropertyDraft{Name: "PA", Kind: space.PropertyKindString, Scope: space.ScopeAccount})
	require.NoError(t, err)

	readRow := func(objId string) *anyenc.Value {
		coll, cerr := sp.store.SharedObjects(ctx)
		require.NoError(t, cerr)
		doc, ferr := coll.FindId(ctx, objId)
		require.NoError(t, ferr)
		return doc.Value()
	}
	newObj := func() string {
		objId, cerr := sp.Objects().Create(ctx, space.CreateObjectOpts{Type: typeId})
		require.NoError(t, cerr)
		_, cerr = sp.Properties().Set(ctx, objId, typeId, map[string]any{ps: "shared"})
		require.NoError(t, cerr)
		_, cerr = sp.Properties().Set(ctx, objId, typeId, map[string]any{pl: "mine"})
		require.NoError(t, cerr)
		obj, gerr := sp.store.Get(ctx, objId)
		require.NoError(t, gerr)
		a := &anyenc.Arena{}
		res, ierr := obj.InjectedSet(ctx, crdt.Change{
			Dataset:   properties.Dataset,
			VersionId: crdt.NextVersion(crdt.GetRecordVersion(readRow(objId), typeId, pl)),
			Records:   []crdt.RecordChange{{Id: objId, Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{typeId, pa}, Payload: a.NewString("acct")}}}},
		})
		require.NoError(t, ierr)
		require.Empty(t, res.Rejections)
		return objId
	}
	snapState := func(objId string) string {
		obj, gerr := sp.store.Get(ctx, objId)
		require.NoError(t, gerr)
		tr := obj.Tree()
		tr.Lock()
		heads := append([]string(nil), tr.Heads()...)
		tr.Unlock()
		slices.Sort(heads)
		g, _ := readRow(objId).GoType().(map[string]any)
		delete(g, crdt.ApplySeqField)
		b, merr := json.Marshal(g)
		require.NoError(t, merr)
		return strings.Join(heads, ",") + " " + string(b)
	}

	descOp := space.Op{Type: space.OpSet, Path: anytype.TypeId + ".description", Value: "d"}
	forms := []struct {
		name      string
		wantScope bool
		ops       []space.Op
	}{
		{"desc_only", false, []space.Op{descOp}},
		{"unset_ns_path", true, []space.Op{{Type: space.OpUnset, Path: typeId}}},
		{"unset_ns_multi", true, []space.Op{{Type: space.OpUnset, Value: map[string]any{typeId: true}}}},
		{"unset_ns_and_ps", true, []space.Op{{Type: space.OpUnset, Value: map[string]any{typeId: true, typeId + "." + ps: true}}}},
		{"unset_ns_and_desc", true, []space.Op{{Type: space.OpUnset, Value: map[string]any{typeId: true, anytype.TypeId + ".description": true}}}},
		{"desc_then_unset_ns", true, []space.Op{descOp, {Type: space.OpUnset, Path: typeId}}},
		{"unset_ns_then_desc", true, []space.Op{{Type: space.OpUnset, Path: typeId}, descOp}},
		{"unset_seg2_local", true, []space.Op{{Type: space.OpUnset, Path: typeId + "." + pl}}},
		{"unset_seg2_acct_multi", true, []space.Op{{Type: space.OpUnset, Value: map[string]any{typeId + "." + pa: true}}}},
		{"unset_seg2_derived", true, []space.Op{{Type: space.OpUnset, Path: anytype.TypeId + ".createdAt"}}},
		{"set_ns_null", false, []space.Op{{Type: space.OpSet, Path: typeId, Value: nil}}},
		{"unset_root_string", false, []space.Op{{Type: space.OpUnset, Value: typeId}}},
	}
	entries := []string{"modify", "modify-upsert", "two-records", "many-op-last", "many-op-first"}
	for _, form := range forms {
		for _, entry := range entries {
			objId := newObj()
			before := snapState(objId)
			batch := func(ops []space.Op, upsert bool) space.ModifyBatch {
				return space.ModifyBatch{
					ObjectId: objId, Dataset: properties.Dataset,
					Records: []space.RecordModify{{Id: objId, Upsert: upsert, Ops: ops}},
				}
			}
			var merr error
			switch entry {
			case "modify":
				_, merr = sp.Modify(ctx, batch(form.ops, false))
			case "modify-upsert":
				_, merr = sp.Modify(ctx, batch(form.ops, true))
			case "two-records":
				b := batch([]space.Op{descOp}, false)
				b.Records = append(b.Records, space.RecordModify{Id: objId, Ops: form.ops})
				_, merr = sp.Modify(ctx, b)
			case "many-op-last":
				_, merr = sp.ModifyMany(ctx, []space.ModifyBatch{batch([]space.Op{descOp}, false), batch(form.ops, false)})
			case "many-op-first":
				_, merr = sp.ModifyMany(ctx, []space.ModifyBatch{batch(form.ops, false), batch([]space.Op{descOp}, false)})
			}
			after := snapState(objId)
			if form.wantScope {
				require.ErrorIs(t, merr, properties.ErrScopeMismatch, "%s/%s", form.name, entry)
				row := readRow(objId)
				assert.Equal(t, "mine", row.GetString(typeId, pl), "%s/%s", form.name, entry)
				assert.Equal(t, "acct", row.GetString(typeId, pa), "%s/%s", form.name, entry)
			}
			if merr == nil {
				continue
			}
			if entry == "many-op-last" && form.name != "unset_root_string" {
				assert.NotEqual(t, before, after, "%s/%s", form.name, entry)
				continue
			}
			assert.Equal(t, before, after, "%s/%s", form.name, entry)
		}
	}

	// Lowest qualifying PropId is reported deterministically across repeated checks.
	tLow, err := sp.Types().Create(ctx, space.TypeCreateParams{Name: "TLow"})
	require.NoError(t, err)
	var qual []string
	for i, sc := range []space.Scope{space.ScopeSynced, space.ScopeAccount, space.ScopeLocal, space.ScopeAccount, space.ScopeLocal} {
		pid, aerr := sp.Types().AddProperty(ctx, tLow, space.PropertyDraft{Name: fmt.Sprintf("P%d", i), Kind: space.PropertyKindString, Scope: sc})
		require.NoError(t, aerr)
		if sc != space.ScopeSynced {
			qual = append(qual, pid)
		}
	}
	slices.Sort(qual)
	lowObj, err := sp.Objects().Create(ctx, space.CreateObjectOpts{Type: tLow})
	require.NoError(t, err)
	for range 50 {
		_, merr := sp.Modify(ctx, space.ModifyBatch{
			ObjectId: lowObj, Dataset: properties.Dataset,
			Records: []space.RecordModify{{Id: lowObj, Ops: []space.Op{{Type: space.OpUnset, Path: tLow}}}},
		})
		require.ErrorIs(t, merr, properties.ErrScopeMismatch)
		var ve *properties.ValidationError
		require.True(t, errors.As(merr, &ve))
		assert.Equal(t, qual[0], ve.PropId)
	}
}
