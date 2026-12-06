package spaceimpl

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/properties"
	"github.com/anyproto/any-sync-sdk/internal/spaceobjects"
	"github.com/anyproto/any-sync-sdk/internal/types"
	anytype "github.com/anyproto/any-sync-sdk/internal/types/any"
	collectiontype "github.com/anyproto/any-sync-sdk/internal/types/collection"
	"github.com/anyproto/any-sync-sdk/space"
)

func stringSliceFromRow(row *anyenc.Value, path ...string) []string {
	if row == nil {
		return nil
	}
	arr := row.GetArray(path...)
	if len(arr) == 0 {
		return nil
	}
	out := make([]string, 0, len(arr))
	for _, it := range arr {
		out = append(out, string(it.GetStringBytes()))
	}
	return out
}

func TestNestedCollections_HierarchyReparentCycleCopyDeriveAndHistory(t *testing.T) {
	ctx := context.Background()
	sp, _ := newOfflineSpace(t)

	noteType, err := sp.Types().Create(ctx, space.TypeCreateParams{Name: "Note"})
	require.NoError(t, err)

	// 1. Multi-hop collection hierarchy: Grandparent <- Parent <- Child, with properties at each level.
	grandId, err := sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "Grand"})
	require.NoError(t, err)
	grandProp, err := sp.Collections().AddProperty(ctx, grandId, space.PropertyDraft{
		Name: "GrandTag", Kind: space.PropertyKindString,
	})
	require.NoError(t, err)

	parentId, err := sp.Collections().Create(ctx, space.CollectionCreateParams{
		Name: "Parent", ParentId: grandId,
	})
	require.NoError(t, err)
	parentProp, err := sp.Collections().AddProperty(ctx, parentId, space.PropertyDraft{
		Name: "ParentColor", Kind: space.PropertyKindString,
	})
	require.NoError(t, err)

	childId, err := sp.Collections().Create(ctx, space.CollectionCreateParams{
		Name: "Child", ParentId: parentId,
	})
	require.NoError(t, err)

	childInfo, err := sp.Collections().Get(ctx, childId)
	require.NoError(t, err)
	assert.Equal(t, parentId, childInfo.ParentId)

	// 2. Cycle and invalid parent validation in Create and Patch.
	_, err = sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "BadType", ParentId: noteType})
	require.ErrorIs(t, err, space.ErrNotACollection)
	for _, meta := range []string{"any", "type", collectiontype.TypeId, "spaceIndex"} {
		_, err = sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "BadMeta", ParentId: meta})
		require.ErrorIsf(t, err, space.ErrMetaType, "meta=%s", meta)
	}

	require.ErrorIs(t, sp.Collections().Patch(ctx, childId, space.CollectionPatch{ParentId: &childId}), space.ErrCollectionCycle)
	require.ErrorIs(t, sp.Collections().Patch(ctx, grandId, space.CollectionPatch{ParentId: &childId}), space.ErrCollectionCycle)
	require.ErrorIs(t, sp.Collections().Patch(ctx, grandId, space.CollectionPatch{ParentId: &parentId}), space.ErrCollectionCycle)

	// 3. Objects().Create filed ONLY under Child grants Parent and Grand properties on create & set,
	// storing ["Child"] in any.directCollections and ["Child", "Parent", "Grand"] in any.collections.
	objId, err := sp.Objects().Create(ctx, space.CreateObjectOpts{
		Type:        noteType,
		Collections: []string{childId},
		InitialProperties: map[string]map[string]any{
			parentId: {parentProp: "blue"},
			grandId:  {grandProp: "root"},
		},
	})
	require.NoError(t, err)

	row, err := sp.Objects().Get(ctx, objId)
	require.NoError(t, err)
	assert.Equal(t, []string{childId}, stringSliceFromRow(row, anytype.TypeId, anytype.FieldDirectCollections))
	assert.Equal(t, []string{childId, parentId, grandId}, stringSliceFromRow(row, anytype.TypeId, anytype.FieldCollections))
	assert.Equal(t, "blue", row.GetString(parentId, parentProp))
	assert.Equal(t, "root", row.GetString(grandId, grandProp))

	// Properties().Set on inherited ancestor collection also succeeds.
	_, err = sp.Properties().Set(ctx, objId, parentId, map[string]any{parentProp: "navy"})
	require.NoError(t, err)

	// 4. History().ViewAt materializes effective any.collections via read-only space parent lookup.
	versions, err := sp.History().ListChanges(ctx, objId, space.HistoryFilter{}, 10, "")
	require.NoError(t, err)
	require.NotEmpty(t, versions.Changes)
	latestVer := versions.Changes[0].Version
	view, err := sp.History().ViewAt(ctx, objId, latestVer)
	require.NoError(t, err)
	defer view.Close()
	histDoc, err := view.Record(ctx, properties.Dataset, objId)
	require.NoError(t, err)
	require.NotNil(t, histDoc)
	assert.Equal(t, []string{childId, parentId, grandId}, stringSliceFromRow(histDoc, anytype.TypeId, anytype.FieldCollections))

	// 5. Objects().Create with From (copy) copies DirectCollections (["Child"], not flattened) while carrying inherited Parent/Grand values.
	copyId, err := sp.Objects().Create(ctx, space.CreateObjectOpts{From: objId})
	require.NoError(t, err)
	copyRow, err := sp.Objects().Get(ctx, copyId)
	require.NoError(t, err)
	assert.Equal(t, []string{childId}, stringSliceFromRow(copyRow, anytype.TypeId, anytype.FieldDirectCollections))
	assert.Equal(t, []string{childId, parentId, grandId}, stringSliceFromRow(copyRow, anytype.TypeId, anytype.FieldCollections))
	assert.Equal(t, "navy", copyRow.GetString(parentId, parentProp))
	assert.Equal(t, "root", copyRow.GetString(grandId, grandProp))

	// 6. Derive missingMembers checks DirectCollections so deriving with [childId, parentId] attaches parentId directly too.
	derivedId, err := sp.Objects().Derive(ctx, space.DeriveObjectOpts{
		Seed: []byte("nested-derive-1"), Type: noteType, Collections: []string{childId},
	})
	require.NoError(t, err)
	_, err = sp.Objects().Derive(ctx, space.DeriveObjectOpts{
		Seed: []byte("nested-derive-1"), Type: noteType, Collections: []string{childId, parentId},
	})
	require.NoError(t, err)
	derivedRow, err := sp.Objects().Get(ctx, derivedId)
	require.NoError(t, err)
	assert.Equal(t, []string{childId, parentId}, stringSliceFromRow(derivedRow, anytype.TypeId, anytype.FieldDirectCollections))

	// 7. Cross-object reparenting updates member rows, bumps ApplySeq / ChangedSince, and delivers live subscription events.
	altParentId, err := sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "AltParent"})
	require.NoError(t, err)

	qres, err := sp.Query(objId, properties.Dataset).Subscribe(ctx, space.QueryOpts{})
	require.NoError(t, err)
	defer qres.Sub.Close()
	seqBefore := qres.ApplySeq

	require.NoError(t, sp.Collections().Patch(ctx, childId, space.CollectionPatch{ParentId: &altParentId}))

	waitCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	ev, err := qres.Sub.Events().WaitOne(waitCtx)
	require.NoError(t, err)
	require.NotEmpty(t, ev.Updated)
	assert.Greater(t, ev.ApplySeq, seqBefore)

	reparentedRow, err := sp.Objects().Get(ctx, objId)
	require.NoError(t, err)
	assert.Equal(t, []string{childId}, stringSliceFromRow(reparentedRow, anytype.TypeId, anytype.FieldDirectCollections))
	assert.Equal(t, []string{childId, altParentId}, stringSliceFromRow(reparentedRow, anytype.TypeId, anytype.FieldCollections))

	changes, err := sp.Changes().ChangedSince(ctx, seqBefore, 50)
	require.NoError(t, err)
	changedIds := make([]string, 0, len(changes))
	for _, c := range changes {
		changedIds = append(changedIds, c.ObjectId)
	}
	assert.Contains(t, changedIds, objId)

	// Clearing ParentId (&"") drops AltParent from member's any.collections.
	empty := ""
	require.NoError(t, sp.Collections().Patch(ctx, childId, space.CollectionPatch{ParentId: &empty}))
	clearedRow, err := sp.Objects().Get(ctx, objId)
	require.NoError(t, err)
	assert.Equal(t, []string{childId}, stringSliceFromRow(clearedRow, anytype.TypeId, anytype.FieldCollections))

	// Deleting a middle collection (altParentId -> grandId) drops grandId while keeping childId's dangling parentId;
	// deleting childId itself drops altParentId while keeping childId as a dangling direct ID.
	require.NoError(t, sp.Collections().Patch(ctx, altParentId, space.CollectionPatch{ParentId: &grandId}))
	require.NoError(t, sp.Collections().Patch(ctx, childId, space.CollectionPatch{ParentId: &altParentId}))
	withGrandRow, err := sp.Objects().Get(ctx, objId)
	require.NoError(t, err)
	assert.Equal(t, []string{childId, altParentId, grandId}, stringSliceFromRow(withGrandRow, anytype.TypeId, anytype.FieldCollections))

	require.NoError(t, sp.Collections().Delete(ctx, altParentId))
	afterMidDelRow, err := sp.Objects().Get(ctx, objId)
	require.NoError(t, err)
	assert.Equal(t, []string{childId, altParentId}, stringSliceFromRow(afterMidDelRow, anytype.TypeId, anytype.FieldCollections))

	require.NoError(t, sp.Collections().Delete(ctx, childId))
	afterDeleteRow, err := sp.Objects().Get(ctx, objId)
	require.NoError(t, err)
	assert.Equal(t, []string{childId}, stringSliceFromRow(afterDeleteRow, anytype.TypeId, anytype.FieldDirectCollections))
	assert.Equal(t, []string{childId}, stringSliceFromRow(afterDeleteRow, anytype.TypeId, anytype.FieldCollections))
}

func TestNestedCollections_FV1Normalization_DerivedScopeRejection_BroadUnset_AndConcurrentCycle(t *testing.T) {
	ctx := context.Background()
	sp, _ := newOfflineSpace(t)
	a := &anyenc.Arena{}

	noteType, err := sp.Types().Create(ctx, space.TypeCreateParams{Name: "Note"})
	require.NoError(t, err)
	parentId, err := sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "P"})
	require.NoError(t, err)
	childId, err := sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "C", ParentId: parentId})
	require.NoError(t, err)

	objId, err := sp.Objects().Create(ctx, space.CreateObjectOpts{Type: noteType})
	require.NoError(t, err)
	obj, err := sp.store.Get(ctx, objId)
	require.NoError(t, err)

	// 1. Inbound fv=1 legacy change writing any.collections normalizes to any.directCollections and expands ancestors.
	require.NoError(t, obj.ApplyDecoded(ctx, crdt.Change{
		SpaceId:       sp.id,
		ObjectId:      objId,
		Dataset:       properties.Dataset,
		FormatVersion: 1,
		VersionId:     "~0010",
		ChangeId:      "legacy-fv1",
		Timestamp:     time.Now().Unix(),
		Records: []crdt.RecordChange{{
			Id: objId,
			Ops: []crdt.Op{{
				Type:    crdt.OpAddToSet,
				Path:    []string{anytype.TypeId, anytype.FieldCollections},
				Payload: a.NewString(childId),
			}},
		}},
	}))
	row, err := sp.Objects().Get(ctx, objId)
	require.NoError(t, err)
	assert.Equal(t, []string{childId}, stringSliceFromRow(row, anytype.TypeId, anytype.FieldDirectCollections))
	assert.Equal(t, []string{childId, parentId}, stringSliceFromRow(row, anytype.TypeId, anytype.FieldCollections))

	// 2. At fv=2, direct writes and unsets (single-path and multi-field) on ScopeDerived any.collections are rejected!
	arr := a.NewArray()
	arr.SetArrayItem(0, a.NewString(parentId))
	multiUnset := a.NewObject()
	multiUnset.Set("any.collections", a.NewNull())
	for i, badOp := range []crdt.Op{
		{Type: crdt.OpSet, Path: []string{anytype.TypeId, anytype.FieldCollections}, Payload: arr},
		{Type: crdt.OpAddToSet, Path: []string{anytype.TypeId, anytype.FieldCollections}, Payload: a.NewString(parentId)},
		{Type: crdt.OpPull, Path: []string{anytype.TypeId, anytype.FieldCollections}, Payload: a.NewString(childId)},
		{Type: crdt.OpUnset, Path: []string{anytype.TypeId, anytype.FieldCollections}},
		{Type: crdt.OpUnset, Payload: multiUnset},
	} {
		ch := crdt.Change{
			SpaceId:       sp.id,
			ObjectId:      objId,
			Dataset:       properties.Dataset,
			FormatVersion: 2,
			VersionId:     crdt.VersionId("~002" + string(rune('0'+i))),
			ChangeId:      "bad-fv2-" + string(rune('0'+i)),
			Records:       []crdt.RecordChange{{Id: objId, Ops: []crdt.Op{badOp}}},
		}
		assert.ErrorIsf(t, obj.Controller().PreValidateLocal(ctx, &ch), properties.ErrScopeMismatch, "op %d", i)
		res, _, aerr := obj.Controller().ApplyChangeWithOptions(ctx, ch, crdt.ApplyOptions{PreserveCursor: true})
		require.NoError(t, aerr)
		require.NotEmptyf(t, res.Rejections, "op %d", i)
		assert.ErrorIs(t, res.Rejections[0].Err, properties.ErrScopeMismatch)
	}

	// 3. Older inbound broad OpUnset(["any"]) at ~0005 (< ~0010) is allowed inbound, and FinalizeRecord preserves any.collections!
	require.NoError(t, obj.ApplyDecoded(ctx, crdt.Change{
		SpaceId:       sp.id,
		ObjectId:      objId,
		Dataset:       properties.Dataset,
		FormatVersion: 2,
		VersionId:     "~0005",
		ChangeId:      "broad-unset",
		Records:       []crdt.RecordChange{{Id: objId, Ops: []crdt.Op{{Type: crdt.OpUnset, Path: []string{anytype.TypeId}}}}},
	}))
	rowAfterUnset, err := sp.Objects().Get(ctx, objId)
	require.NoError(t, err)
	assert.Equal(t, []string{childId}, stringSliceFromRow(rowAfterUnset, anytype.TypeId, anytype.FieldDirectCollections))
	assert.Equal(t, []string{childId, parentId}, stringSliceFromRow(rowAfterUnset, anytype.TypeId, anytype.FieldCollections))

	// 4. Late collection arrival + concurrent inbound DAG cycle (cA <-> cB) terminates cleanly and converges!
	cA, err := sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "CA"})
	require.NoError(t, err)
	cB, err := sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "CB"})
	require.NoError(t, err)
	lateMemberId, err := sp.Objects().Create(ctx, space.CreateObjectOpts{
		Type: noteType, Collections: []string{cB},
	})
	require.NoError(t, err)
	// cB learns its parent cA after lateMemberId already materialized: lateMemberId automatically gains cA!
	require.NoError(t, sp.Collections().Patch(ctx, cB, space.CollectionPatch{ParentId: &cA}))
	lateRow, err := sp.Objects().Get(ctx, lateMemberId)
	require.NoError(t, err)
	assert.Equal(t, []string{cB, cA}, stringSliceFromRow(lateRow, anytype.TypeId, anytype.FieldCollections))

	// Simulate concurrent inbound DAG reparent setting cA.parentId = cB (forming cycle cA <-> cB).
	cAObj, err := sp.store.Get(ctx, cA)
	require.NoError(t, err)
	require.NoError(t, cAObj.ApplyDecoded(ctx, crdt.Change{
		SpaceId:       sp.id,
		ObjectId:      cA,
		Dataset:       properties.Dataset,
		FormatVersion: 2,
		VersionId:     "~0099",
		ChangeId:      "cycle-inbound",
		Records: []crdt.RecordChange{{Id: cA, Ops: []crdt.Op{{
			Type:    crdt.OpSet,
			Path:    []string{collectiontype.TypeId, collectiontype.FieldParentIdProp},
			Payload: a.NewString(cB),
		}}}},
	}))

	cycMemberId, err := sp.Objects().Create(ctx, space.CreateObjectOpts{
		Type: noteType, Collections: []string{cA},
	})
	require.NoError(t, err)
	cycRow, err := sp.Objects().Get(ctx, cycMemberId)
	require.NoError(t, err)
	assert.Equal(t, []string{cA, cB}, stringSliceFromRow(cycRow, anytype.TypeId, anytype.FieldCollections))
}

func TestSpaceHealth_AndObjectHealth_UpgradeMarksAndParkedChanges(t *testing.T) {
	ctx := context.Background()
	sp, objId := newOfflineSpace(t)
	a := &anyenc.Arena{}

	// Initially clean.
	h0, err := sp.Health(ctx)
	require.NoError(t, err)
	assert.False(t, h0.NeedsClientUpgrade())
	assert.Zero(t, h0.ParkedChanges)

	// Apply an fv=5 change on objects (supported FormatVersion is 2) -> records uv["objects"] = 2.
	obj, err := sp.store.Get(ctx, objId)
	require.NoError(t, err)
	require.NoError(t, obj.ApplyDecoded(ctx, crdt.Change{
		SpaceId:       sp.id,
		ObjectId:      objId,
		Dataset:       properties.Dataset,
		FormatVersion: 5,
		VersionId:     "~0050",
		ChangeId:      "future-fv5",
		Records: []crdt.RecordChange{{Id: objId, Ops: []crdt.Op{{
			Type:    crdt.OpSet,
			Path:    []string{anytype.TypeId, "name"},
			Payload: a.NewString("Future Name"),
		}}}},
	}))

	// Park a schema-gated change in _detached as well.
	parkTs := int64(1700000123)
	require.NoError(t, sp.store.Park(ctx, spaceobjects.DetachedRow{
		ChangeId:  "parked-1",
		SpaceId:   sp.id,
		ObjectId:  objId,
		AddSeq:    99,
		OrderId:   "~0099",
		Timestamp: parkTs,
		Payload:   []byte("raw"),
		Pending:   []types.DataVersionPair{{TypeId: "missing-type", ShortId: "s1"}},
		Dataset:   properties.Dataset,
	}))

	oh, err := sp.ObjectHealth(ctx, objId)
	require.NoError(t, err)
	assert.True(t, oh.NeedsClientUpgrade())
	assert.Equal(t, map[string]int{properties.Dataset: properties.FormatVersion}, oh.UpgradeMarks)
	assert.Equal(t, 1, oh.ParkedCount)
	assert.Equal(t, time.Unix(parkTs, 0).UTC(), oh.OldestParkedAt)

	sh, err := sp.Health(ctx)
	require.NoError(t, err)
	assert.True(t, sh.NeedsClientUpgrade())
	assert.Equal(t, 1, sh.UpgradeMarkedObjects)
	assert.Equal(t, map[string]int{properties.Dataset: properties.FormatVersion}, sh.UpgradeMarks)
	assert.Equal(t, 1, sh.ParkedChanges)
	assert.Equal(t, 1, sh.ParkedObjects)
	assert.Equal(t, time.Unix(parkTs, 0).UTC(), sh.OldestParkedAt)

	dbg, err := sp.Debug().Object(ctx, objId)
	require.NoError(t, err)
	assert.Equal(t, map[string]int{properties.Dataset: properties.FormatVersion}, dbg.UpgradeMarks)
	assert.Equal(t, 1, dbg.ParkedCount)
}

func TestNestedCollections_CallbackWriteDuringPass_AndDepthCapError(t *testing.T) {
	ctx := context.Background()
	sp, _ := newOfflineSpace(t)

	note, err := sp.Types().Create(ctx, space.TypeCreateParams{Name: "Note"})
	require.NoError(t, err)
	p1, err := sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "P1"})
	require.NoError(t, err)
	p2, err := sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "P2"})
	require.NoError(t, err)
	c, err := sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "C", ParentId: p1})
	require.NoError(t, err)
	o1, err := sp.Objects().Create(ctx, space.CreateObjectOpts{Type: note, Collections: []string{c}})
	require.NoError(t, err)
	_, err = sp.Properties().Set(ctx, o1, anytype.TypeId, map[string]any{"name": "before"})
	require.NoError(t, err)

	sub, err := sp.Query(o1, properties.Dataset).Subscribe(ctx, space.QueryOpts{})
	require.NoError(t, err)
	defer sub.Sub.Close()

	var once sync.Once
	var writeErr error
	writeDone := make(chan struct{})
	cancel := sp.store.SubscribeChanges(func(oc spaceobjects.ObjectChange) {
		if oc.ObjectId != o1 {
			return
		}
		once.Do(func() {
			go func() {
				defer close(writeDone)
				_, writeErr = sp.Properties().Set(ctx, o1, anytype.TypeId, map[string]any{"name": "after"})
			}()
		})
	})
	defer cancel()

	require.NoError(t, sp.Collections().Patch(ctx, c, space.CollectionPatch{ParentId: &p2}))
	select {
	case <-writeDone:
	case <-time.After(5 * time.Second):
		t.Fatal("callback write timed out")
	}
	require.NoError(t, writeErr)

	var lastName string
	var prevSeq uint64
	for range 2 {
		wctx, wcancel := context.WithTimeout(ctx, 5*time.Second)
		ev, werr := sub.Sub.Events().WaitOne(wctx)
		wcancel()
		require.NoError(t, werr)
		assert.Greater(t, ev.ApplySeq, prevSeq)
		prevSeq = ev.ApplySeq
		for _, u := range ev.Updated {
			lastName = string(u.Doc.GetStringBytes("any", "name"))
		}
	}
	assert.Equal(t, "after", lastName)
	assert.Zero(t, sub.Sub.Events().Len())

	// Depth cap boundary: exactly MaxCollectionAncestors is allowed; 65th is refused; subtree depth counts on Patch.
	prev := ""
	var chain []string
	for i := range properties.MaxCollectionAncestors + 1 {
		id, cerr := sp.Collections().Create(ctx, space.CollectionCreateParams{
			Name:     fmt.Sprintf("depth-%d", i),
			ParentId: prev,
		})
		require.NoError(t, cerr, "collection with %d ancestors", i)
		chain = append(chain, id)
		prev = id
	}
	_, depthErr := sp.Collections().Create(ctx, space.CollectionCreateParams{
		Name:     "depth-over",
		ParentId: prev,
	})
	require.ErrorIs(t, depthErr, space.ErrCollectionDepth)
	assert.NotErrorIs(t, depthErr, space.ErrCollectionCycle)
	assert.Contains(t, depthErr.Error(), "exceeds max ancestor depth")

	// Cycle through a deep descendant still reports ErrCollectionCycle rather than ErrCollectionDepth.
	require.ErrorIs(t, sp.Collections().Patch(ctx, chain[0], space.CollectionPatch{ParentId: &prev}), space.ErrCollectionCycle)

	subRoot, err := sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "sub-root"})
	require.NoError(t, err)
	_, err = sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "sub-leaf", ParentId: subRoot})
	require.NoError(t, err)
	tooDeep := chain[properties.MaxCollectionAncestors-1]
	assert.ErrorIs(t, sp.Collections().Patch(ctx, subRoot, space.CollectionPatch{ParentId: &tooDeep}), space.ErrCollectionDepth)
	fits := chain[properties.MaxCollectionAncestors-2]
	assert.NoError(t, sp.Collections().Patch(ctx, subRoot, space.CollectionPatch{ParentId: &fits}))

	// Meta parent IDs are refused with ErrMetaType on Patch as well.
	for _, meta := range []string{"any", "type", "collection", "spaceIndex"} {
		m := meta
		assert.ErrorIs(t, sp.Collections().Patch(ctx, subRoot, space.CollectionPatch{ParentId: &m}), space.ErrMetaType, m)
	}
}

func TestNestedCollections_ReparentOutOfInboundCycle(t *testing.T) {
	ctx := context.Background()
	sp, _ := newOfflineSpace(t)
	a := &anyenc.Arena{}
	cA, err := sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "CA"})
	require.NoError(t, err)
	cB, err := sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "CB", ParentId: cA})
	require.NoError(t, err)
	cC, err := sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "CC"})
	require.NoError(t, err)

	cAObj, err := sp.store.Get(ctx, cA)
	require.NoError(t, err)
	require.NoError(t, cAObj.ApplyDecoded(ctx, crdt.Change{
		SpaceId: sp.id, ObjectId: cA, Dataset: properties.Dataset, FormatVersion: 2,
		VersionId: "~0099", ChangeId: "cycle-inbound",
		Records: []crdt.RecordChange{{Id: cA, Ops: []crdt.Op{{
			Type:    crdt.OpSet,
			Path:    []string{collectiontype.TypeId, collectiontype.FieldParentIdProp},
			Payload: a.NewString(cB),
		}}}},
	}))
	require.Equal(t, cB, sp.store.CollectionParent(cA))
	require.Equal(t, cA, sp.store.CollectionParent(cB))

	assert.NoError(t, sp.Collections().Patch(ctx, cA, space.CollectionPatch{ParentId: &cC}))
}
