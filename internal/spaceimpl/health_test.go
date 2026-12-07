package spaceimpl

import (
	"context"
	"errors"
	"path/filepath"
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
	assert.Equal(t, 1, obj.Controller().FormatVersion(properties.Dataset))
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

	want := map[string]int{properties.Dataset: 1}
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

	for i, op := range []crdt.Op{
		{Type: crdt.OpUnset, Path: []string{typeId, pl}},
		{Type: crdt.OpUnset, Payload: multi},
		{Type: crdt.OpSet, Path: []string{typeId, pl}, Payload: a.NewString("remote")},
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
		assert.Len(t, res.Rejections, 1)
		rowAfter, gerr := sp.Objects().Get(ctx, objId)
		require.NoError(t, gerr)
		assert.Equal(t, "mine", rowAfter.GetString(typeId, pl))
	}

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
	assert.Len(t, resAcc.Rejections, 1)
	rowAcc, err := sp.Objects().Get(ctx, objId)
	require.NoError(t, err)
	assert.Equal(t, "acct", rowAcc.GetString(typeId, pa))

	// Broad namespace $unset on a mixed-scope type is refused on local writes,
	// preserving both device-local and account-scoped values.
	cancelNil := sp.Changes().Subscribe(nil)
	defer cancelNil()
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
		App: s.app, DB: db, SignKey: s.app.AccountKeys().SignKey, SpaceId: s.id,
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
