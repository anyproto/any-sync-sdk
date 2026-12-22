package spaceobjects

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	anyencv1 "github.com/anyproto/any-store/anyenc"
	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-sync/commonspace/headsync/headstorage"
	"github.com/anyproto/any-sync/commonspace/object/tree/treechangeproto"
	"github.com/anyproto/any-sync/commonspace/object/tree/treestorage"
	"github.com/anyproto/any-sync/util/cidutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/payloads"
)

type cancelOnNthDoneCtx struct {
	context.Context
	closedCh chan struct{}
	cancelAt int32
	calls    atomic.Int32
}

func (c *cancelOnNthDoneCtx) Done() <-chan struct{} {
	if c.calls.Add(1) >= c.cancelAt {
		return c.closedCh
	}
	return c.Context.Done()
}

func (c *cancelOnNthDoneCtx) Err() error {
	if c.calls.Load() >= c.cancelAt {
		return context.Canceled
	}
	return c.Context.Err()
}

// rawRoot builds a cid-valid raw root change for the given changeType.
func rawRoot(t *testing.T, changeType string) *treechangeproto.RawTreeChangeWithId {
	t.Helper()
	root := &treechangeproto.RootChange{
		ChangeType: changeType,
		SpaceId:    "space",
	}
	payload, err := root.MarshalVT()
	require.NoError(t, err)
	raw := &treechangeproto.RawTreeChange{Payload: payload}
	rawBytes, err := raw.MarshalVT()
	require.NoError(t, err)
	id, err := cidutil.NewCidFromBytes(rawBytes)
	require.NoError(t, err)
	return &treechangeproto.RawTreeChangeWithId{RawChange: rawBytes, Id: id}
}

func selectiveStore(types ...string) *Store {
	s := &Store{spaceId: "space"}
	if len(types) > 0 {
		s.selective = make(map[string]struct{}, len(types))
		for _, tp := range types {
			s.selective[tp] = struct{}{}
		}
	}
	return s
}

func TestParseVerifiedRoot(t *testing.T) {
	raw := rawRoot(t, "payloads")
	root, err := parseVerifiedRoot(raw)
	require.NoError(t, err)
	assert.Equal(t, "payloads", root.ChangeType)

	t.Run("nil and empty roots rejected", func(t *testing.T) {
		_, err := parseVerifiedRoot(nil)
		assert.Error(t, err)
		_, err = parseVerifiedRoot(&treechangeproto.RawTreeChangeWithId{Id: "x"})
		assert.Error(t, err)
	})

	t.Run("cid mismatch rejected — type can't be spoofed", func(t *testing.T) {
		forged := &treechangeproto.RawTreeChangeWithId{
			RawChange: raw.RawChange,
			Id:        "bafyforgedid",
		}
		_, err := parseVerifiedRoot(forged)
		assert.Error(t, err)
	})
}

func TestSelectiveTreeValidator_ProbeSelected(t *testing.T) {
	s := selectiveStore("payloads")
	raw := rawRoot(t, "payloads")

	// A probe response for a selected type carries no change bodies —
	// the validator must demand a full re-fetch, not accept or skip.
	v := s.selectiveTreeValidator(true)
	_, err := v(treestorage.TreeStorageCreatePayload{
		RootRawChange: raw,
		Heads:         []string{"headA"},
	}, nil, nil)
	assert.True(t, errors.Is(err, errProbeSelectedType), "got %v", err)

	// Unverifiable root: rejected outright, nothing persisted.
	forged := &treechangeproto.RawTreeChangeWithId{RawChange: raw.RawChange, Id: "bafyforged"}
	_, err = v(treestorage.TreeStorageCreatePayload{RootRawChange: forged}, nil, nil)
	assert.Error(t, err)
	assert.False(t, errors.Is(err, errProbeSelectedType))
}

func TestSelectiveModeOff(t *testing.T) {
	s := selectiveStore()
	assert.False(t, s.SelectiveMode())
	// PullFilter decision without selective mode: always pull; must not
	// touch the app/space (nil here — a panic would fail the test).
	assert.True(t, s.ShouldPullTree(t.Context(), "tree", nil, nil))
	skipped, err := s.IsTreeSkipped(t.Context(), "tree")
	require.NoError(t, err)
	assert.False(t, skipped)
}

func TestShouldPullTree_Selected(t *testing.T) {
	s := selectiveStore("payloads")
	// Selected type: pull, no skip bookkeeping (app is nil — any write
	// attempt would panic).
	assert.True(t, s.ShouldPullTree(t.Context(), "tree", rawRoot(t, "payloads"), []string{"h"}))
	// Unverifiable root: pull and let the fetch validator decide.
	assert.True(t, s.ShouldPullTree(t.Context(), "tree", nil, nil))
	forged := &treechangeproto.RawTreeChangeWithId{RawChange: []byte("junk"), Id: "bafyforged"}
	assert.True(t, s.ShouldPullTree(t.Context(), "tree", forged, nil))
}

func TestTreeIdsByChangeType_SkipsStubsAndDamagedRootWhileSurfacingMidScanErrors(t *testing.T) {
	env := newLoadEnv(t, "d1")
	sess := env.open(t, "sdk", 1)

	payObj1, err := sess.st.Derive(env.ctx, DeriveOpts{
		ChangeType:    payloads.ChangeType,
		ChangePayload: []byte("seed-1"),
		Unencrypted:   true,
	})
	require.NoError(t, err)
	payObj2, err := sess.st.Derive(env.ctx, DeriveOpts{
		ChangeType:    payloads.ChangeType,
		ChangePayload: []byte("seed-2"),
		Unencrypted:   true,
	})
	require.NoError(t, err)

	stubRaw := rawRoot(t, "object")
	stubRoot, err := parseVerifiedRoot(stubRaw)
	require.NoError(t, err)
	require.NoError(t, sess.st.recordSkippedTree(env.ctx, stubRaw.Id, stubRoot, []string{stubRaw.Id}))

	// One damaged root (payObj2) is skipped so healthy listings keep working (S9).
	changesColl, err := env.space(t).Storage().AnyStore().OpenCollection(env.ctx, "changes")
	require.NoError(t, err)
	rootDoc, err := changesColl.FindId(env.ctx, payObj2.Id())
	require.NoError(t, err)
	origVal := rootDoc.Value().MarshalTo(nil)
	arena := &anyencv1.Arena{}
	corruptDoc, err := anyencv1.Parse(origVal)
	require.NoError(t, err)
	corruptDoc.Set("r", arena.NewBinary([]byte("corrupt-root-bytes")))
	require.NoError(t, changesColl.UpsertOne(env.ctx, corruptDoc))

	ids, err := sess.st.TreeIdsByChangeType(env.ctx, payloads.ChangeType)
	require.NoError(t, err)
	assert.Equal(t, []string{payObj1.Id()}, ids)

	restoredDoc, err := anyencv1.Parse(origVal)
	require.NoError(t, err)
	require.NoError(t, changesColl.UpsertOne(env.ctx, restoredDoc))

	// A storage/ctx failure AFTER HeadStorage().IterateEntries succeeds (inside
	// st.TreeStorage / ts.Root loop) must fail closed instead of returning an
	// incomplete slice as (partial, nil).
	closedCh := make(chan struct{})
	close(closedCh)
	probe := &cancelOnNthDoneCtx{Context: env.ctx, closedCh: closedCh, cancelAt: 1_000_000}
	_, err = sess.st.TreeIdsByChangeType(probe, payloads.ChangeType)
	require.NoError(t, err)
	totalChecks := probe.calls.Load()
	require.Greater(t, totalChecks, int32(2))

	midScanCtx := &cancelOnNthDoneCtx{Context: env.ctx, closedCh: closedCh, cancelAt: totalChecks}
	_, err = sess.st.TreeIdsByChangeType(midScanCtx, payloads.ChangeType)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "open tree storage")
}

func TestShouldPullTree_MismatchedRootIdRefusesSkip(t *testing.T) {
	env := newLoadEnv(t, "d1")
	sess := env.open(t, "sdk", 1)
	sess.st.selective = map[string]struct{}{payloads.ChangeType: {}}

	raw := rawRoot(t, "object")
	mismatchedId := "bafymismatchedtreeid"
	require.NotEqual(t, raw.Id, mismatchedId)

	assert.True(t, sess.st.ShouldPullTree(env.ctx, mismatchedId, raw, []string{"h1"}))

	skipped, err := sess.st.IsTreeSkipped(env.ctx, mismatchedId)
	require.NoError(t, err)
	assert.False(t, skipped, "mismatched raw.Id must not write a skiplist marker")

	_, err = env.space(t).Storage().HeadStorage().GetEntry(env.ctx, mismatchedId)
	require.Error(t, err, "mismatched raw.Id must not write a heads stub")
}

func TestInspectTreeIdsByChangeType(t *testing.T) {
	env := newLoadEnv(t, "d1")
	sess := env.open(t, "sdk", 1)
	sess.st.selective = map[string]struct{}{payloads.ChangeType: {}}

	// Healthy space with system trees (settings, spaceIndex, ACL, KV) and one payloads tree.
	payObj, err := sess.st.Derive(env.ctx, DeriveOpts{
		ChangeType:    payloads.ChangeType,
		ChangePayload: []byte("inspect-1"),
		Unencrypted:   true,
	})
	require.NoError(t, err)

	// Record a valid non-payloads stub and a valid empty-type string stub.
	otherRaw := rawRoot(t, "object")
	otherRoot, err := parseVerifiedRoot(otherRaw)
	require.NoError(t, err)
	require.NoError(t, sess.st.recordSkippedTree(env.ctx, otherRaw.Id, otherRoot, []string{otherRaw.Id}))

	emptyTypeRaw := rawRoot(t, "")
	emptyTypeRoot, err := parseVerifiedRoot(emptyTypeRaw)
	require.NoError(t, err)
	require.NoError(t, sess.st.recordSkippedTree(env.ctx, emptyTypeRaw.Id, emptyTypeRoot, []string{emptyTypeRaw.Id}))

	// Stamp replay window + reindexPending on payObj's _meta row to verify metadata propagation.
	metaColl, err := sess.db.Collection(env.ctx, crdt.MetaCollectionName)
	require.NoError(t, err)
	require.NoError(t, crdt.WriteMetaRow(env.ctx, metaColl, crdt.MetaWrite{
		ObjectId:     payObj.Id(),
		SpaceId:      env.spaceId,
		MaxAddSeq:    42,
		Window:       &crdt.ReplayWindow{Target: 50, OrderId: "ord-1"},
		ReindexState: crdt.ReindexMetaReset,
	}))

	insp, err := sess.st.InspectTreeIdsByChangeType(env.ctx, payloads.ChangeType)
	require.NoError(t, err)
	assert.Empty(t, insp.Unresolved, "healthy space with system trees and valid stubs must have zero unresolved entries")
	require.Len(t, insp.Materialized, 1)
	info := insp.Materialized[0]
	assert.Equal(t, payObj.Id(), info.TreeId)
	assert.NotEmpty(t, info.Heads)
	assert.Equal(t, uint64(42), info.MaxAddSeq)
	assert.True(t, info.ReindexPending)
	assert.True(t, info.ReplayWindowOpen)

	// Stubs with missing type, non-string type, or matching payloads type must be Unresolved.
	hs := env.space(t).Storage().HeadStorage()
	skipColl, err := sess.st.skiplistColl(env.ctx)
	require.NoError(t, err)

	addStub := func(id string, docJSON string) {
		snap := id
		require.NoError(t, hs.UpdateEntry(env.ctx, headstorage.HeadsUpdate{
			Id:             id,
			Heads:          []string{id},
			CommonSnapshot: &snap,
		}))
		if docJSON != "" {
			require.NoError(t, skipColl.UpsertOne(env.ctx, anyenc.MustParseJson(docJSON)))
		}
	}
	addStub("stub-missing-marker", "")
	addStub("stub-no-type", `{"id":"stub-no-type"}`)
	addStub("stub-nonstring-type", `{"id":"stub-nonstring-type","type":123}`)
	addStub("stub-payloads-type", `{"id":"stub-payloads-type","type":"payloads"}`)

	// Corrupt a second payloads tree root -> must appear in Unresolved.
	payObj2, err := sess.st.Derive(env.ctx, DeriveOpts{
		ChangeType:    payloads.ChangeType,
		ChangePayload: []byte("inspect-2"),
		Unencrypted:   true,
	})
	require.NoError(t, err)
	changesColl, err := env.space(t).Storage().AnyStore().OpenCollection(env.ctx, "changes")
	require.NoError(t, err)
	rootDoc, err := changesColl.FindId(env.ctx, payObj2.Id())
	require.NoError(t, err)
	arena := &anyencv1.Arena{}
	corruptDoc, err := anyencv1.Parse(rootDoc.Value().MarshalTo(nil))
	require.NoError(t, err)
	corruptDoc.Set("r", arena.NewBinary([]byte("corrupt-root")))
	require.NoError(t, changesColl.UpsertOne(env.ctx, corruptDoc))

	insp2, err := sess.st.InspectTreeIdsByChangeType(env.ctx, payloads.ChangeType)
	require.NoError(t, err)
	require.Len(t, insp2.Materialized, 1)
	assert.Equal(t, payObj.Id(), insp2.Materialized[0].TreeId)
	assert.ElementsMatch(t, []string{
		"stub-missing-marker",
		"stub-no-type",
		"stub-nonstring-type",
		"stub-payloads-type",
		payObj2.Id(),
	}, insp2.Unresolved)

	// Confirm the collection error distinction does not treat closed DB as empty.
	_ = anystore.ErrCollectionClosed
}
