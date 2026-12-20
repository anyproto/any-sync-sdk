package spaceimpl

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-sync/commonspace/spacepayloads"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fastjson"

	"github.com/anyproto/any-sync-sdk/config"
	"github.com/anyproto/any-sync-sdk/handler"
	"github.com/anyproto/any-sync-sdk/internal/anysyncx"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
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

	// Depth cap boundary: exactly MaxCollectionAncestors is allowed; +1 is refused; subtree depth counts on Patch.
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
	_, depthSetErr := sp.Properties().Set(ctx, subRoot, collectiontype.TypeId, map[string]any{collectiontype.FieldParentIdProp: tooDeep})
	assert.ErrorIs(t, depthSetErr, space.ErrCollectionDepth)
	_, depthModErr := sp.Modify(ctx, space.ModifyBatch{
		ObjectId: subRoot,
		Dataset:  properties.Dataset,
		Records:  []space.RecordModify{{Id: subRoot, Ops: []space.Op{{Type: space.OpSet, Path: "collection.parentId", Value: tooDeep}}}},
	})
	assert.ErrorIs(t, depthModErr, space.ErrCollectionDepth)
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

	// Foreign inbound cycle not involving cC terminates cleanly in validateParentCollection.
	x0, err := sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "X0"})
	require.NoError(t, err)
	x1, err := sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "X1", ParentId: x0})
	require.NoError(t, err)
	x0Obj, err := sp.store.Get(ctx, x0)
	require.NoError(t, err)
	require.NoError(t, x0Obj.ApplyDecoded(ctx, crdt.Change{
		SpaceId: sp.id, ObjectId: x0, Dataset: properties.Dataset, FormatVersion: 2,
		VersionId: "~0099", ChangeId: "foreign-cycle",
		Records: []crdt.RecordChange{{Id: x0, Ops: []crdt.Op{{
			Type:    crdt.OpSet,
			Path:    []string{collectiontype.TypeId, collectiontype.FieldParentIdProp},
			Payload: a.NewString(x1),
		}}}},
	}))
	assert.NoError(t, sp.Collections().Patch(ctx, cC, space.CollectionPatch{ParentId: &x0}))
	underForeign, err := sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "UnderForeign", ParentId: x0})
	require.NoError(t, err)
	assert.Equal(t, x0, sp.store.CollectionParent(underForeign))
}

func TestNestedCollections_BuiltInParentRefusedAndGenericRoutesValidated(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	off := false
	app, err := anysyncx.New(ctx, config.Config{
		Storage: config.Storage{DataDir: dir, Topology: config.StorageShared},
		Network: config.Network{NodeConfYAML: []byte(wtOfflineNodeConf)},
		P2P:     config.P2P{Enabled: &off},
	}, wtKeys{account: wtKey("account"), device: wtKey("device")})
	require.NoError(t, err)
	t.Cleanup(func() { _ = app.Close(context.Background()) })

	signKey := app.AccountKeys().SignKey
	payload := spacepayloads.SpaceDerivePayload{
		SigningKey:       signKey,
		MasterKey:        signKey,
		SpaceType:        "wt.space",
		FileProtoVersion: spacesyncproto.SpaceFileProtoVersion_SpaceFileProtoVersionV2,
	}
	spaceId, err := app.SpaceService().DeriveId(ctx, payload)
	require.NoError(t, err)
	app.MarkSpaceLocalOnly(spaceId)
	_, err = app.SpaceService().DeriveSpace(ctx, payload)
	require.NoError(t, err)

	db, err := anystore.Open(ctx, filepath.Join(dir, "sdk.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	store := spaceobjects.NewStore(spaceobjects.StoreConfig{
		Space:   loadedSpace(t, app, spaceId),
		DB:      db,
		SignKey: signKey,
		SpaceId: spaceId,
		Alloc:   object.NewVersionAllocator(""),
		ExtCollections: []handler.Collection{
			{Id: "bin", Name: "Bin", Hidden: true},
			{Id: "template", Name: "Template", Hidden: true},
			{Id: "pinned", Name: "Pinned"},
		},
	})
	require.NoError(t, store.EnsureApplySeq(ctx))
	t.Cleanup(func() { _ = store.Close() })
	sp := newSpace(spaceId, app, nil, store, nil)

	userType, err := sp.Types().Create(ctx, space.TypeCreateParams{Name: "Task"})
	require.NoError(t, err)
	colA, err := sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "A"})
	require.NoError(t, err)
	colB, err := sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "B", ParentId: colA})
	require.NoError(t, err)

	// Built-in / registered collections (hidden or visible) cannot be ParentId on Create, Patch, Properties().Set, or Space.Modify.
	for _, regId := range []string{"bin", "template", "pinned"} {
		r := regId
		_, cerr := sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "Bad", ParentId: r})
		require.ErrorIs(t, cerr, space.ErrTypeRegistered, r)
		require.ErrorIs(t, sp.Collections().Patch(ctx, colA, space.CollectionPatch{ParentId: &r}), space.ErrTypeRegistered, r)
		_, serr := sp.Properties().Set(ctx, colA, collectiontype.TypeId, map[string]any{collectiontype.FieldParentIdProp: r})
		require.ErrorIs(t, serr, space.ErrTypeRegistered, r)
		_, merr := sp.Modify(ctx, space.ModifyBatch{
			ObjectId: colA,
			Dataset:  properties.Dataset,
			Records:  []space.RecordModify{{Id: colA, Ops: []space.Op{{Type: space.OpSet, Path: "collection.parentId", Value: r}}}},
		})
		require.ErrorIs(t, merr, space.ErrTypeRegistered, r)
	}

	// Properties().Set and Space.Modify enforce cycle, meta, type, missing, and depth rules on collection.parentId.
	_, err = sp.Properties().Set(ctx, colA, collectiontype.TypeId, map[string]any{collectiontype.FieldParentIdProp: colB})
	require.ErrorIs(t, err, space.ErrCollectionCycle)
	_, err = sp.Modify(ctx, space.ModifyBatch{
		ObjectId: colA,
		Dataset:  properties.Dataset,
		Records:  []space.RecordModify{{Id: colA, Ops: []space.Op{{Type: space.OpSet, Path: "collection.parentId", Value: colB}}}},
	})
	require.ErrorIs(t, err, space.ErrCollectionCycle)

	_, err = sp.Properties().Set(ctx, colA, collectiontype.TypeId, map[string]any{collectiontype.FieldParentIdProp: "collection"})
	require.ErrorIs(t, err, space.ErrMetaType)
	_, err = sp.Properties().Set(ctx, colA, collectiontype.TypeId, map[string]any{collectiontype.FieldParentIdProp: userType})
	require.ErrorIs(t, err, space.ErrNotACollection)
	_, err = sp.Properties().Set(ctx, colA, collectiontype.TypeId, map[string]any{collectiontype.FieldParentIdProp: "missing-col"})
	require.ErrorIs(t, err, space.ErrNotFound)

	// Valid parent via Properties().Set updates transitive membership; empty string / nil clears it cleanly.
	colC, err := sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "C"})
	require.NoError(t, err)
	_, err = sp.Properties().Set(ctx, colA, collectiontype.TypeId, map[string]any{collectiontype.FieldParentIdProp: colC})
	require.NoError(t, err)
	assert.Equal(t, colC, sp.store.CollectionParent(colA))
	_, err = sp.Properties().Set(ctx, colA, collectiontype.TypeId, map[string]any{collectiontype.FieldParentIdProp: ""})
	require.NoError(t, err)
	assert.Empty(t, sp.store.CollectionParent(colA))
	_, err = sp.Properties().Set(ctx, colA, collectiontype.TypeId, map[string]any{collectiontype.FieldParentIdProp: nil})
	require.NoError(t, err)
	assert.Empty(t, sp.store.CollectionParent(colA))

	// Single-path Space.Modify with empty string clears parentId without validating "".
	_, err = sp.Modify(ctx, space.ModifyBatch{
		ObjectId: colA,
		Dataset:  properties.Dataset,
		Records:  []space.RecordModify{{Id: colA, Ops: []space.Op{{Type: space.OpSet, Path: "collection.parentId", Value: colC}}}},
	})
	require.NoError(t, err)
	assert.Equal(t, colC, sp.store.CollectionParent(colA))
	_, err = sp.Modify(ctx, space.ModifyBatch{
		ObjectId: colA,
		Dataset:  properties.Dataset,
		Records:  []space.RecordModify{{Id: colA, Ops: []space.Op{{Type: space.OpSet, Path: "collection.parentId", Value: ""}}}},
	})
	require.NoError(t, err)
	assert.Empty(t, sp.store.CollectionParent(colA))

	// Creating a brand-new collection object (before == nil) via Objects().Create with a refused parentId fails PreValidate.
	_, err = sp.Objects().Create(ctx, space.CreateObjectOpts{
		Type: collectiontype.MetaMarker,
		InitialProperties: map[string]map[string]any{
			collectiontype.TypeId: {collectiontype.FieldParentIdProp: "bin"},
			anytype.TypeId:        {"name": "NewBad"},
		},
	})
	require.ErrorIs(t, err, space.ErrTypeRegistered)

	// Multiple ops in one ModifyBatch: a second op setting a refused parent is caught (not just the first op).
	_, err = sp.Modify(ctx, space.ModifyBatch{
		ObjectId: colA,
		Dataset:  properties.Dataset,
		Records: []space.RecordModify{{
			Id: colA,
			Ops: []space.Op{
				{Type: space.OpSet, Path: "collection.parentId", Value: colC},
				{Type: space.OpSet, Path: "collection.parentId", Value: "bin"},
			},
		}},
	})
	require.ErrorIs(t, err, space.ErrTypeRegistered)
	assert.Empty(t, sp.store.CollectionParent(colA))

	// If an inbound change already placed an invalid parentId (e.g. "bin" or a cycle) on a row,
	// repeating that unchanged parentId alongside other edits is admitted, while switching to a
	// different invalid parentId is still refused.
	a := &anyenc.Arena{}
	colAObj, err := sp.store.Get(ctx, colA)
	require.NoError(t, err)
	require.NoError(t, colAObj.ApplyDecoded(ctx, crdt.Change{
		SpaceId: sp.id, ObjectId: colA, Dataset: properties.Dataset, FormatVersion: 2,
		VersionId: "~0099", ChangeId: "inbound-bin-parent",
		Records: []crdt.RecordChange{{Id: colA, Ops: []crdt.Op{{
			Type:    crdt.OpSet,
			Path:    []string{collectiontype.TypeId, collectiontype.FieldParentIdProp},
			Payload: a.NewString("bin"),
		}}}},
	}))
	require.Equal(t, "bin", sp.store.CollectionParent(colA))

	binParent := "bin"
	renamed := "A-Renamed"
	require.NoError(t, sp.Collections().Patch(ctx, colA, space.CollectionPatch{Name: &renamed, ParentId: &binParent}))
	_, err = sp.Properties().Set(ctx, colA, collectiontype.TypeId, map[string]any{
		collectiontype.FieldParentIdProp: "bin",
		"hidden":                         true,
	})
	require.NoError(t, err)
	_, err = sp.Modify(ctx, space.ModifyBatch{
		ObjectId: colA,
		Dataset:  properties.Dataset,
		Records: []space.RecordModify{{
			Id: colA,
			Ops: []space.Op{
				{Type: space.OpSet, Path: "any.description", Value: "kept"},
				{Type: space.OpSet, Path: "collection.parentId", Value: "bin"},
			},
		}},
	})
	require.NoError(t, err)

	tmplParent := "template"
	require.ErrorIs(t, sp.Collections().Patch(ctx, colA, space.CollectionPatch{ParentId: &tmplParent}), space.ErrTypeRegistered)
	_, err = sp.Properties().Set(ctx, colA, collectiontype.TypeId, map[string]any{collectiontype.FieldParentIdProp: "template"})
	require.ErrorIs(t, err, space.ErrTypeRegistered)

	// Depth cap above a foreign inbound cycle: MaxCollectionAncestors (including the two cycle members once) fit; +1 is refused.
	fx, err := sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "FX"})
	require.NoError(t, err)
	fy, err := sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "FY", ParentId: fx})
	require.NoError(t, err)
	fxObj, err := sp.store.Get(ctx, fx)
	require.NoError(t, err)
	require.NoError(t, fxObj.ApplyDecoded(ctx, crdt.Change{
		SpaceId: sp.id, ObjectId: fx, Dataset: properties.Dataset, FormatVersion: 2,
		VersionId: "~0099", ChangeId: "fx-cycle",
		Records: []crdt.RecordChange{{Id: fx, Ops: []crdt.Op{{
			Type:    crdt.OpSet,
			Path:    []string{collectiontype.TypeId, collectiontype.FieldParentIdProp},
			Payload: a.NewString(fy),
		}}}},
	}))
	cur := fx
	var fChain []string
	for i := range properties.MaxCollectionAncestors - 1 {
		cid, cerr := sp.Collections().Create(ctx, space.CollectionCreateParams{Name: fmt.Sprintf("FC-%d", i)})
		require.NoError(t, cerr)
		cidObj, gerr := sp.store.Get(ctx, cid)
		require.NoError(t, gerr)
		require.NoError(t, cidObj.ApplyDecoded(ctx, crdt.Change{
			SpaceId: sp.id, ObjectId: cid, Dataset: properties.Dataset, FormatVersion: 2,
			VersionId: "~0099", ChangeId: fmt.Sprintf("fc-parent-%d", i),
			Records: []crdt.RecordChange{{Id: cid, Ops: []crdt.Op{{
				Type:    crdt.OpSet,
				Path:    []string{collectiontype.TypeId, collectiontype.FieldParentIdProp},
				Payload: a.NewString(cur),
			}}}},
		}))
		fChain = append(fChain, cid)
		cur = cid
	}
	fitsForeign := fChain[len(fChain)-2] // MaxCollectionAncestors-2 + 2 = MaxCollectionAncestors
	overForeign := fChain[len(fChain)-1] // MaxCollectionAncestors-1 + 2 = MaxCollectionAncestors+1
	_, err = sp.Properties().Set(ctx, colC, collectiontype.TypeId, map[string]any{collectiontype.FieldParentIdProp: fitsForeign})
	require.NoError(t, err)
	_, err = sp.Properties().Set(ctx, colC, collectiontype.TypeId, map[string]any{collectiontype.FieldParentIdProp: overForeign})
	require.ErrorIs(t, err, space.ErrCollectionDepth)

	// Duplicate collection.parentId keys in fastjson Modify payloads and multi-record PreValidate inputs are validated.
	dupRefusedThenValid, err := fastjson.Parse(fmt.Sprintf(`{"collection.parentId":"bin","collection.parentId":%q}`, fitsForeign))
	require.NoError(t, err)
	dupValidThenRefused, err := fastjson.Parse(fmt.Sprintf(`{"collection.parentId":%q,"collection.parentId":"bin"}`, fitsForeign))
	require.NoError(t, err)
	_, err = sp.Modify(ctx, space.ModifyBatch{
		ObjectId: colC,
		Dataset:  properties.Dataset,
		Records:  []space.RecordModify{{Id: colC, Ops: []space.Op{{Type: space.OpSet, Value: dupRefusedThenValid}}}},
	})
	require.NoError(t, err)
	assert.Equal(t, fitsForeign, sp.store.CollectionParent(colC))

	_, err = sp.Modify(ctx, space.ModifyBatch{
		ObjectId: colC,
		Dataset:  properties.Dataset,
		Records:  []space.RecordModify{{Id: colC, Ops: []space.Op{{Type: space.OpSet, Value: dupValidThenRefused}}}},
	})
	require.ErrorIs(t, err, space.ErrTypeRegistered)
	assert.Equal(t, fitsForeign, sp.store.CollectionParent(colC))

	h := properties.New(sp.store.Registry())
	h.ValidateParent = sp.collections.validateParentCollection
	beforeColC, err := sp.Objects().Get(ctx, colC)
	require.NoError(t, err)
	require.ErrorIs(t, h.PreValidate(&crdt.Change{
		ObjectId: colC, Dataset: properties.Dataset,
		Records: []crdt.RecordChange{
			{Id: colC, Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"any", "name"}, Payload: a.NewString("ok")}}},
			{Id: colC, Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"collection", "parentId"}, Payload: a.NewString("bin")}}},
		},
	}, beforeColC), space.ErrTypeRegistered)

	oneBad := a.NewObject()
	oneBad.Set("collection.parentId", a.NewString("bin"))
	oneGood := a.NewObject()
	oneGood.Set("collection.parentId", a.NewString(fitsForeign))
	rawBad, rawGood := oneBad.MarshalTo(nil), oneGood.MarshalTo(nil)
	rawDup := append([]byte(nil), rawBad[:len(rawBad)-1]...)
	rawDup = append(rawDup, rawGood[1:]...)
	rawDupObj, err := anyenc.Parse(rawDup)
	require.NoError(t, err)
	require.ErrorIs(t, h.PreValidate(&crdt.Change{
		ObjectId: colC, Dataset: properties.Dataset,
		Records: []crdt.RecordChange{{Id: colC, Ops: []crdt.Op{{Type: crdt.OpSet, Payload: rawDupObj}}}},
	}, beforeColC), space.ErrTypeRegistered)
}

type ncReadWindowDB struct {
	anystore.DB
	targetId string
	armed    atomic.Bool
	fired    atomic.Int32
	onRead   func()
}

func (d *ncReadWindowDB) Collection(ctx context.Context, name string, opts ...anystore.CollectionOptions) (anystore.Collection, error) {
	c, err := d.DB.Collection(ctx, name, opts...)
	if err != nil || !strings.HasSuffix(name, "_"+spaceobjects.SpaceObjectsCollection) {
		return c, err
	}
	return &ncReadWindowColl{Collection: c, d: d}, nil
}

func (d *ncReadWindowDB) OpenCollection(ctx context.Context, name string) (anystore.Collection, error) {
	c, err := d.DB.OpenCollection(ctx, name)
	if err != nil || !strings.HasSuffix(name, "_"+spaceobjects.SpaceObjectsCollection) {
		return c, err
	}
	return &ncReadWindowColl{Collection: c, d: d}, nil
}

type ncReadWindowColl struct {
	anystore.Collection
	d *ncReadWindowDB
}

func (c *ncReadWindowColl) FindId(ctx context.Context, id any) (anystore.Doc, error) {
	doc, err := c.Collection.FindId(ctx, id)
	if err == nil && id == c.d.targetId && c.d.armed.CompareAndSwap(true, false) {
		c.d.fired.Add(1)
		c.d.onRead()
	}
	return doc, err
}

func TestNestedCollections_ParentRepeatRowKindsAndReadWindow(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	off := false
	app, err := anysyncx.New(ctx, config.Config{
		Storage: config.Storage{DataDir: dir, Topology: config.StorageShared},
		Network: config.Network{NodeConfYAML: []byte(wtOfflineNodeConf)},
		P2P:     config.P2P{Enabled: &off},
	}, wtKeys{account: wtKey("account"), device: wtKey("device")})
	require.NoError(t, err)
	t.Cleanup(func() { _ = app.Close(context.Background()) })

	signKey := app.AccountKeys().SignKey
	payload := spacepayloads.SpaceDerivePayload{
		SigningKey:       signKey,
		MasterKey:        signKey,
		SpaceType:        "wt.space",
		FileProtoVersion: spacesyncproto.SpaceFileProtoVersion_SpaceFileProtoVersionV2,
	}
	spaceId, err := app.SpaceService().DeriveId(ctx, payload)
	require.NoError(t, err)
	app.MarkSpaceLocalOnly(spaceId)
	_, err = app.SpaceService().DeriveSpace(ctx, payload)
	require.NoError(t, err)

	rawDB, err := anystore.Open(ctx, filepath.Join(dir, "sdk.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = rawDB.Close() })
	wdb := &ncReadWindowDB{DB: rawDB}
	store := spaceobjects.NewStore(spaceobjects.StoreConfig{
		Space:          loadedSpace(t, app, spaceId),
		DB:             wdb,
		SignKey:        signKey,
		SpaceId:        spaceId,
		Alloc:          object.NewVersionAllocator(""),
		ExtCollections: []handler.Collection{{Id: "bin", Name: "Bin", Hidden: true}, {Id: "pinned", Name: "Pinned"}},
		ExtTypes:       []handler.Type{{Id: "ext_task", Name: "ExtTask"}},
	})
	require.NoError(t, store.EnsureApplySeq(ctx))
	t.Cleanup(func() { _ = store.Close() })
	sp := newSpace(spaceId, app, nil, store, nil)

	validParent, err := sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "ValidParent"})
	require.NoError(t, err)
	delCol, err := sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "DelCol"})
	require.NoError(t, err)
	require.NoError(t, sp.Collections().Delete(ctx, delCol))
	userType, err := sp.Types().Create(ctx, space.TypeCreateParams{Name: "Task"})
	require.NoError(t, err)
	userObj, err := sp.Objects().Create(ctx, space.CreateObjectOpts{Type: userType})
	require.NoError(t, err)

	a := &anyenc.Arena{}
	inboundParent := func(id, pid, ver, chId string) {
		obj, gerr := sp.store.Get(ctx, id)
		require.NoError(t, gerr)
		require.NoError(t, obj.ApplyDecoded(ctx, crdt.Change{
			SpaceId: sp.id, ObjectId: id, Dataset: properties.Dataset, FormatVersion: 2,
			VersionId: crdt.VersionId(ver), ChangeId: chId,
			Records: []crdt.RecordChange{{Id: id, Ops: []crdt.Op{{
				Type:    crdt.OpSet,
				Path:    []string{collectiontype.TypeId, collectiontype.FieldParentIdProp},
				Payload: a.NewString(pid),
			}}}},
		}))
	}

	kinds := []struct {
		name   string
		stored string
	}{
		{"missing", "no-such-parent"},
		{"deleted", delCol},
		{"userObject", userObj},
		{"userType", userType},
		{"metaAny", "any"},
		{"extType", "ext_task"},
		{"visibleBuiltIn", "pinned"},
		{"self", ""},
	}
	for i, k := range kinds {
		cid, cerr := sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "Kind-" + k.name})
		require.NoError(t, cerr)
		stored := k.stored
		if k.name == "self" {
			stored = cid
		}
		inboundParent(cid, stored, "~0099", fmt.Sprintf("kind-in-%d", i))

		newName := "Renamed-" + k.name
		require.NoError(t, sp.Collections().Patch(ctx, cid, space.CollectionPatch{Name: &newName, ParentId: &stored}), k.name)
		_, err = sp.Properties().Set(ctx, cid, collectiontype.TypeId, map[string]any{collectiontype.FieldParentIdProp: stored, "hidden": true})
		require.NoError(t, err, k.name)
		_, err = sp.Modify(ctx, space.ModifyBatch{
			ObjectId: cid, Dataset: properties.Dataset,
			Records: []space.RecordModify{{Id: cid, Ops: []space.Op{
				{Type: space.OpSet, Path: "any.name", Value: "Mod-" + k.name},
				{Type: space.OpSet, Path: "collection.parentId", Value: stored},
			}}},
		})
		require.NoError(t, err, k.name)

		otherMissing := "other-missing-parent"
		require.ErrorIs(t, sp.Collections().Patch(ctx, cid, space.CollectionPatch{ParentId: &otherMissing}), space.ErrNotFound, k.name)
		assert.Equal(t, stored, sp.store.CollectionParent(cid), k.name)
	}

	// Tombstoned collection refuses repeated invalid parentId on all routes.
	tombCol, err := sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "TombCol"})
	require.NoError(t, err)
	inboundParent(tombCol, "bin", "~0099", "tomb-in-bin")
	require.NoError(t, sp.Collections().Delete(ctx, tombCol))
	binId := "bin"
	tombName := "AfterTomb"
	require.Error(t, sp.Collections().Patch(ctx, tombCol, space.CollectionPatch{Name: &tombName, ParentId: &binId}))
	_, err = sp.Properties().Set(ctx, tombCol, collectiontype.TypeId, map[string]any{collectiontype.FieldParentIdProp: "bin"})
	require.Error(t, err)
	_, err = sp.Modify(ctx, space.ModifyBatch{
		ObjectId: tombCol, Dataset: properties.Dataset,
		Records: []space.RecordModify{{Id: tombCol, Ops: []space.Op{{Type: space.OpSet, Path: "collection.parentId", Value: "bin"}}}},
	})
	require.Error(t, err)
	assert.Empty(t, sp.store.CollectionParent(tombCol))

	// If the stored parent changes between Patch's unlocked Get and locked Modify, PreValidate catches the stale repeat.
	winCol, err := sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "BeforeRace"})
	require.NoError(t, err)
	inboundParent(winCol, "bin", "~0099", "win-in-bin")
	wdb.targetId = winCol
	wdb.onRead = func() {
		inboundParent(winCol, validParent, "~0100", "win-move-valid")
	}
	wdb.armed.Store(true)
	raceName := "AfterRace"
	err = sp.Collections().Patch(ctx, winCol, space.CollectionPatch{Name: &raceName, ParentId: &binId})
	require.ErrorIs(t, err, space.ErrTypeRegistered)
	assert.Equal(t, int32(1), wdb.fired.Load())
	info, err := sp.Collections().Get(ctx, winCol)
	require.NoError(t, err)
	assert.Equal(t, "BeforeRace", info.Name)
	assert.Equal(t, validParent, info.ParentId)
	assert.Equal(t, validParent, sp.store.CollectionParent(winCol))
}

func TestNestedCollections_TwoDeepChainsMaterializeFullUnionAndGrants(t *testing.T) {
	ctx := context.Background()
	sp, _ := newOfflineSpace(t)

	noteType, err := sp.Types().Create(ctx, space.TypeCreateParams{Name: "Note"})
	require.NoError(t, err)

	makeChain := func(prefix string, ancestors int) (rootId, leafId string) {
		prev := ""
		for i := 0; i <= ancestors; i++ {
			id, cerr := sp.Collections().Create(ctx, space.CollectionCreateParams{
				Name:     fmt.Sprintf("%s-%d", prefix, i),
				ParentId: prev,
			})
			require.NoError(t, cerr)
			if i == 0 {
				rootId = id
			}
			prev = id
		}
		return rootId, prev
	}

	rootA, leafA := makeChain("A", 12)
	rootB, leafB := makeChain("B", 12)
	propA, err := sp.Collections().AddProperty(ctx, rootA, space.PropertyDraft{
		Name: "TopATag", Kind: space.PropertyKindString,
	})
	require.NoError(t, err)
	propB, err := sp.Collections().AddProperty(ctx, rootB, space.PropertyDraft{
		Name: "TopBTag", Kind: space.PropertyKindString,
	})
	require.NoError(t, err)

	objId, err := sp.Objects().Create(ctx, space.CreateObjectOpts{
		Type:        noteType,
		Collections: []string{leafA, leafB},
	})
	require.NoError(t, err)

	row, err := sp.Objects().Get(ctx, objId)
	require.NoError(t, err)
	cols := stringSliceFromRow(row, anytype.TypeId, anytype.FieldCollections)
	require.Len(t, cols, 26)
	assert.Contains(t, cols, rootA)
	assert.Contains(t, cols, rootB)

	// Both top-ancestor collection queries and column write grants succeed.
	for _, rootId := range []string{rootA, rootB} {
		rows, qErr := sp.QueryObjects().Filter(map[string]any{"any.collections": rootId}).All(ctx)
		require.NoError(t, qErr)
		require.Len(t, rows, 1)
		assert.Equal(t, objId, rows[0].GetString("id"))
	}
	_, err = sp.Properties().Set(ctx, objId, rootA, map[string]any{propA: "from-root-a"})
	require.NoError(t, err)
	_, err = sp.Properties().Set(ctx, objId, rootB, map[string]any{propB: "from-root-b"})
	require.NoError(t, err)
}

func TestNestedCollections_DirectCollectionLimit(t *testing.T) {
	ctx := context.Background()
	sp, _ := newOfflineSpace(t)

	noteType, err := sp.Types().Create(ctx, space.TypeCreateParams{Name: "Note"})
	require.NoError(t, err)

	cols := make([]string, properties.MaxDirectCollections+1)
	for i := range cols {
		cid, cerr := sp.Collections().Create(ctx, space.CollectionCreateParams{Name: fmt.Sprintf("C-%02d", i)})
		require.NoError(t, cerr)
		cols[i] = cid
	}
	cols64 := cols[:properties.MaxDirectCollections]
	extra := cols[properties.MaxDirectCollections]

	beforeRows, err := sp.QueryObjects().Filter(map[string]any{"any.type": noteType}).All(ctx)
	require.NoError(t, err)
	require.Empty(t, beforeRows)

	// Create with 65 fails and leaves no orphan behind.
	_, err = sp.Objects().Create(ctx, space.CreateObjectOpts{Type: noteType, Collections: cols})
	require.ErrorIs(t, err, space.ErrTooManyCollections)
	afterRefused, err := sp.QueryObjects().Filter(map[string]any{"any.type": noteType}).All(ctx)
	require.NoError(t, err)
	require.Empty(t, afterRefused)

	// Derive and Bundles().Ensure with 65 fail before minting a permanent derived tree.
	deriveSeed := []byte("too-many-collections-seed")
	_, err = sp.Objects().Derive(ctx, space.DeriveObjectOpts{Seed: deriveSeed, Type: noteType, Collections: cols})
	require.ErrorIs(t, err, space.ErrTooManyCollections)
	derivedId, err := sp.store.DeriveId(ctx, spaceobjects.DeriveOpts{ChangeType: objectChangeType, ChangePayload: deriveSeed})
	require.NoError(t, err)
	hasDerived, err := sp.store.HasTree(ctx, derivedId)
	require.NoError(t, err)
	assert.False(t, hasDerived, "refused Derive must not mint an undeletable tree")

	_, _, err = sp.Bundles().Ensure(ctx, space.EnsureBundleRequest{
		Id: "too-many-cols/v1", DerivedRoot: true, RootType: noteType, RootCollections: cols,
	})
	require.ErrorIs(t, err, space.ErrTooManyCollections)

	// RootProperties owners count toward the pre-mint limit on Bundles().Ensure too.
	extraProp, err := sp.Collections().AddProperty(ctx, extra, space.PropertyDraft{
		Name: "Tag", Kind: space.PropertyKindString,
	})
	require.NoError(t, err)
	bundlePropId := "too-many-cols-props/v1"
	_, _, err = sp.Bundles().Ensure(ctx, space.EnsureBundleRequest{
		Id: bundlePropId, DerivedRoot: true, RootType: noteType,
		RootCollections: cols64,
		RootProperties:  map[string]map[string]any{extra: {extraProp: "v"}},
	})
	require.ErrorIs(t, err, space.ErrTooManyCollections)
	assert.Equal(t, 1, strings.Count(err.Error(), space.ErrTooManyCollections.Error()))
	bundleCanonicalId, err := sp.bundles.canonicalRootId(ctx, bundlePropId)
	require.NoError(t, err)
	hasBundleDerived, err := sp.store.HasTree(ctx, bundleCanonicalId)
	require.NoError(t, err)
	assert.False(t, hasBundleDerived, "refused Ensure must not mint a derived bundle root")

	// Create with 64 succeeds; idempotent re-attach of existing collection passes; 65th attach/modify fails.
	objId, err := sp.Objects().Create(ctx, space.CreateObjectOpts{Type: noteType, Collections: cols64})
	require.NoError(t, err)

	_, err = sp.Properties().AttachCollection(ctx, objId, cols64[0])
	require.NoError(t, err)

	_, err = sp.Properties().AttachCollection(ctx, objId, extra)
	require.ErrorIs(t, err, space.ErrTooManyCollections)

	_, err = sp.Modify(ctx, space.ModifyBatch{
		ObjectId: objId, Dataset: properties.Dataset,
		Records: []space.RecordModify{{Id: objId, Ops: []space.Op{
			{Type: space.OpSet, Path: "any.directCollections", Value: cols},
		}}},
	})
	require.ErrorIs(t, err, space.ErrTooManyCollections)

	// Detaching one brings count to 63 so attaching extra succeeds at 64.
	_, err = sp.Properties().DetachCollection(ctx, objId, cols64[0])
	require.NoError(t, err)
	_, err = sp.Properties().AttachCollection(ctx, objId, extra)
	require.NoError(t, err)
}
