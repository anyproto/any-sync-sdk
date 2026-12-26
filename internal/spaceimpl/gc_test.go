package spaceimpl

import (
	"context"
	"errors"
	"path/filepath"
	"strconv"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/ipfs/go-cid"
	mh "github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
)

// testCid mints a deterministic valid CIDv1 from seed — collection
// owners must be shape-valid for the sweep to classify them.
func testCid(t testing.TB, seed string) string {
	t.Helper()
	h, err := mh.Sum([]byte(seed), mh.SHA2_256, -1)
	require.NoError(t, err)
	return cid.NewCidV1(cid.Raw, h).String()
}

func collNames(t *testing.T, ctx context.Context, db anystore.DB) map[string]bool {
	t.Helper()
	names, err := db.GetCollectionNames(ctx)
	require.NoError(t, err)
	got := map[string]bool{}
	for _, n := range names {
		got[n] = true
	}
	return got
}

func TestSweepOrphans(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "sdk.db"), nil)
	require.NoError(t, err)
	defer db.Close()

	liveSpace := testCid(t, "live-space") + ".1"
	deadSpace := testCid(t, "dead-space") + ".2"
	ghostSpace := testCid(t, "ghost-space") + ".3"    // collections but no tech row: kept (no positive tombstone)
	ghostObj := testCid(t, "ghost-obj")               // only the ghost's roster claims it: kept
	emptyDeadSpace := testCid(t, "empty-dead") + ".4" // dead; meta-only leak, no collections
	liveObj := testCid(t, "live-obj")                 // in liveSpace's objects
	legacyObj := testCid(t, "legacy-obj")             // in liveSpace's objects; pre-scoping meta (no sp)
	prescopeObj := testCid(t, "prescope-obj")         // pre-scoping meta, NO roster row: uncertainty → live
	crossObj := testCid(t, "cross-obj")               // meta claims deadSpace but live roster has it
	baseObj := testCid(t, "base-only-obj")            // no objects row; meta claims liveSpace
	purgedObj := testCid(t, "purged-obj")             // pre-drop purge leak: meta del=true
	orphanObj := testCid(t, "orphan-obj")             // no objects row, no meta
	deadSpaceObj := testCid(t, "dead-space-obj")      // in deadSpace's objects

	// Live space: objects roster + detached + a live object's dataset.
	objsLive := mustColl(t, ctx, db, liveSpace+"_objects")
	seedDoc(t, ctx, objsLive, liveObj)
	seedDoc(t, ctx, objsLive, legacyObj)
	seedDoc(t, ctx, objsLive, crossObj)
	seedDoc(t, ctx, mustColl(t, ctx, db, liveSpace+"__detached"), "chg1")
	seedDoc(t, ctx, mustColl(t, ctx, db, liveObj+"_editor_blocks"), "rec1")
	seedDoc(t, ctx, mustColl(t, ctx, db, legacyObj+"_editor_blocks"), "rec1b")
	seedDoc(t, ctx, mustColl(t, ctx, db, prescopeObj+"_editor_blocks"), "rec1c")
	seedDoc(t, ctx, mustColl(t, ctx, db, crossObj+"_editor_blocks"), "rec1d")
	seedDoc(t, ctx, mustColl(t, ctx, db, baseObj+"_chat_messages"), "rec2")

	// Leaks: purged object (history pair), fully unknown object.
	seedDoc(t, ctx, mustColl(t, ctx, db, purgedObj+"_program_source"), "rec3")
	seedDoc(t, ctx, mustColl(t, ctx, db, purgedObj+"__history"), "chg2")
	seedDoc(t, ctx, mustColl(t, ctx, db, orphanObj+"_agent_debug_log"), "rec4")
	seedDoc(t, ctx, mustColl(t, ctx, db, orphanObj+"__history"), "chg3")

	// Dead space: interrupted offload left everything behind.
	objsDead := mustColl(t, ctx, db, deadSpace+"_objects")
	seedDoc(t, ctx, objsDead, deadSpaceObj)
	seedDoc(t, ctx, mustColl(t, ctx, db, deadSpaceObj+"_editor_blocks"), "rec5")

	// Ghost space: shell with no tech-space row at all — absence of
	// evidence, kept; its roster shields its objects like a live one.
	seedDoc(t, ctx, mustColl(t, ctx, db, ghostSpace+"_objects"), ghostObj)
	seedDoc(t, ctx, mustColl(t, ctx, db, ghostObj+"_editor_blocks"), "rec6")

	// Fixed collections the shape check must never touch.
	metaColl := mustColl(t, ctx, db, crdt.MetaCollectionName)
	seedDoc(t, ctx, mustColl(t, ctx, db, "_history_traces"), "tr1")
	seedDoc(t, ctx, mustColl(t, ctx, db, "_read_state"), "rs1")
	seedDoc(t, ctx, mustColl(t, ctx, db, "files_local"), "f1")

	// Meta rows: base-dataset-only live claim, purged marker, dead-space
	// object watermark, dead-space space row.
	require.NoError(t, crdt.WriteMetaRow(ctx, metaColl, crdt.MetaWrite{ObjectId: baseObj, SpaceId: liveSpace, MaxAddSeq: 3, MaxApplySeq: 3}))
	require.NoError(t, crdt.WriteMetaRow(ctx, metaColl, crdt.MetaWrite{ObjectId: legacyObj, MaxAddSeq: 2, MaxApplySeq: 2}))
	require.NoError(t, crdt.WriteMetaRow(ctx, metaColl, crdt.MetaWrite{ObjectId: prescopeObj, MaxAddSeq: 2, MaxApplySeq: 2}))
	require.NoError(t, crdt.WriteMetaRow(ctx, metaColl, crdt.MetaWrite{ObjectId: crossObj, SpaceId: deadSpace, MaxAddSeq: 2, MaxApplySeq: 2}))
	require.NoError(t, crdt.PersistDeletionMark(ctx, metaColl, crdt.DeletionMark{ObjectId: purgedObj, SpaceId: liveSpace, ApplySeq: 7}))
	require.NoError(t, crdt.WriteMetaRow(ctx, metaColl, crdt.MetaWrite{ObjectId: deadSpaceObj, SpaceId: deadSpace, MaxAddSeq: 4, MaxApplySeq: 4}))
	require.NoError(t, crdt.PersistSpaceMaxAddSeq(ctx, metaColl, deadSpace, 9))
	// Meta-only leak: a dead space whose collections are already gone
	// (crash between an offload's drops and its meta purge) must still
	// lose its watermark rows.
	emptyDeadObj := testCid(t, "empty-dead-obj")
	require.NoError(t, crdt.WriteMetaRow(ctx, metaColl, crdt.MetaWrite{ObjectId: emptyDeadObj, SpaceId: emptyDeadSpace, MaxAddSeq: 5, MaxApplySeq: 5}))
	require.NoError(t, crdt.PersistSpaceMaxAddSeq(ctx, metaColl, emptyDeadSpace, 6))

	// Read-state rows: the dead spaces' go, the live space's stay.
	seedReadState(t, ctx, db, liveSpace, liveObj)
	seedReadState(t, ctx, db, deadSpace, deadSpaceObj)
	seedReadState(t, ctx, db, emptyDeadSpace, emptyDeadObj)

	s := &Service{db: db}
	liveSet := map[string]struct{}{liveSpace: {}}
	deadSet := map[string]struct{}{deadSpace: {}, emptyDeadSpace: {}}
	require.NoError(t, s.sweepOrphans(ctx, liveSet, deadSet))

	// The sweep installs the sp index its per-space purge scans on; no
	// controller opened _meta before it here.
	metaAfter, err := db.OpenCollection(ctx, crdt.MetaCollectionName)
	require.NoError(t, err)
	hasSpaceIndex := false
	for _, idx := range metaAfter.GetIndexes() {
		hasSpaceIndex = hasSpaceIndex || idx.Info().Name == "idx__meta_sp"
	}
	assert.True(t, hasSpaceIndex, "sweep must install the meta space index")

	for _, dead := range []string{deadSpace, emptyDeadSpace} {
		state, unread := readStateRows(t, ctx, db, dead)
		assert.Zero(t, state, "dead-space read state must be purged")
		assert.Zero(t, unread)
	}
	state, unread := readStateRows(t, ctx, db, liveSpace)
	assert.Equal(t, 1, state, "live-space read state must survive")
	assert.Equal(t, 1, unread)

	got := collNames(t, ctx, db)
	for _, n := range []string{
		liveSpace + "_objects", liveSpace + "__detached",
		liveObj + "_editor_blocks", legacyObj + "_editor_blocks",
		prescopeObj + "_editor_blocks", crossObj + "_editor_blocks",
		baseObj + "_chat_messages",
		ghostSpace + "_objects", ghostObj + "_editor_blocks",
		crdt.MetaCollectionName, "_history_traces", "_read_state", "files_local",
	} {
		assert.True(t, got[n], "expected %s preserved", n)
	}
	for _, n := range []string{
		purgedObj + "_program_source", purgedObj + "__history",
		orphanObj + "_agent_debug_log", orphanObj + "__history",
		deadSpace + "_objects", deadSpaceObj + "_editor_blocks",
	} {
		assert.False(t, got[n], "expected %s dropped", n)
	}

	// Meta: purge marker survives (change-feed deletion signal); dead
	// space's watermarks — object row and space:<id> row — are gone;
	// the live base-dataset-only claim survives.
	_, err = metaColl.FindId(ctx, purgedObj)
	assert.NoError(t, err, "purged-object del marker must survive")
	_, err = metaColl.FindId(ctx, baseObj)
	assert.NoError(t, err, "live base-dataset-only meta must survive")
	_, err = metaColl.FindId(ctx, deadSpaceObj)
	assert.True(t, errors.Is(err, anystore.ErrDocNotFound), "dead-space object meta must be purged")
	_, err = metaColl.FindId(ctx, crdt.SpaceMetaKey(deadSpace))
	assert.True(t, errors.Is(err, anystore.ErrDocNotFound), "dead-space space meta row must be purged")
	_, err = metaColl.FindId(ctx, emptyDeadObj)
	assert.True(t, errors.Is(err, anystore.ErrDocNotFound), "meta-only leak: dead-space object meta must be purged")
	_, err = metaColl.FindId(ctx, crdt.SpaceMetaKey(emptyDeadSpace))
	assert.True(t, errors.Is(err, anystore.ErrDocNotFound), "meta-only leak: space meta row must be purged")

	// Idempotent: a second pass with nothing left succeeds.
	require.NoError(t, s.sweepOrphans(ctx, liveSet, deadSet))
}

func TestCollectionOwner(t *testing.T) {
	objId := testCid(t, "obj")
	spId := testCid(t, "sp") + ".2f"
	cases := []struct {
		name  string
		owner string
		kind  ownerKind
	}{
		{objId + "_chat_messages", objId, ownerObject},
		{objId + "__history", objId, ownerObject},
		{spId + "_objects", spId, ownerSpace},
		{spId + "__detached", spId, ownerSpace},
		{"_meta", "", ownerNone},
		{"_history_traces", "", ownerNone},
		{"files_local", "", ownerNone},
		{"noprefix", "", ownerNone},
		// consumer-tagged collections (SDK.Store contract): the segment
		// before the first "_" is a bare tag, never a content id.
		{"l_a_scratch", "", ownerNone},
		{"l_s_" + spId + "_cache", "", ownerNone},
	}
	for _, c := range cases {
		owner, kind := collectionOwner(c.name)
		assert.Equal(t, c.kind, kind, c.name)
		assert.Equal(t, c.owner, owner, c.name)
	}
}

// BenchmarkSweepOrphans times a sweep over a healthy DB: per-object
// collections whose meta rows are scoped to live spaces, nothing to drop.
func BenchmarkSweepOrphans(b *testing.B) {
	const spaces, objects = 20, 5000
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(b.TempDir(), "sdk.db"), nil)
	require.NoError(b, err)
	defer db.Close()
	live := map[string]struct{}{}
	spaceIds := make([]string, spaces)
	for i := range spaceIds {
		spaceIds[i] = testCid(b, "space-"+strconv.Itoa(i)) + ".1"
		live[spaceIds[i]] = struct{}{}
		mustColl(b, ctx, db, spaceIds[i]+"_objects")
	}
	metaColl := mustColl(b, ctx, db, crdt.MetaCollectionName)
	for i := range objects {
		objId := testCid(b, "obj-"+strconv.Itoa(i))
		seedDoc(b, ctx, mustColl(b, ctx, db, objId+"_chat_messages"), "r")
		seedDoc(b, ctx, mustColl(b, ctx, db, objId+"__history"), "c")
		require.NoError(b, crdt.WriteMetaRow(ctx, metaColl, crdt.MetaWrite{ObjectId: objId, SpaceId: spaceIds[i%spaces], MaxAddSeq: 1, MaxApplySeq: 1}))
	}
	s := &Service{db: db}
	for b.Loop() {
		require.NoError(b, s.sweepOrphans(ctx, live, map[string]struct{}{}))
	}
}

func TestSweepOrphans_ReclaimsOrphanReindexLocalChunks(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "sdk.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	live := testCid(t, "live-space") + ".1"
	dead := testCid(t, "dead-space") + ".2"
	pendingWiped := testCid(t, "pending-wiped")
	pendingPartial := testCid(t, "pending-partial")
	orphan := testCid(t, "orphan")
	purged := testCid(t, "purged")
	purgedNoColl := testCid(t, "purged-nocoll")
	deadObj := testCid(t, "dead-obj")

	seedDoc(t, ctx, mustColl(t, ctx, db, live+"_objects"), testCid(t, "someone"))
	seedDoc(t, ctx, mustColl(t, ctx, db, pendingPartial+"_zz"), "r1")
	seedDoc(t, ctx, mustColl(t, ctx, db, orphan+"_zz"), "r1")
	seedDoc(t, ctx, mustColl(t, ctx, db, purged+"_zz"), "r1")
	seedDoc(t, ctx, mustColl(t, ctx, db, deadObj+"_zz"), "r1")

	meta := mustColl(t, ctx, db, crdt.MetaCollectionName)
	for _, id := range []string{pendingWiped, pendingPartial} {
		require.NoError(t, crdt.WriteMetaRow(ctx, meta, crdt.MetaWrite{ObjectId: id, SpaceId: live, ReindexState: crdt.ReindexMetaWiped}))
	}
	require.NoError(t, crdt.PersistDeletionMark(ctx, meta, crdt.DeletionMark{ObjectId: purged, SpaceId: live, ApplySeq: 3}))
	require.NoError(t, crdt.PersistDeletionMark(ctx, meta, crdt.DeletionMark{ObjectId: purgedNoColl, SpaceId: live, ApplySeq: 4}))
	require.NoError(t, crdt.WriteMetaRow(ctx, meta, crdt.MetaWrite{ObjectId: deadObj, SpaceId: dead, MaxAddSeq: 1}))

	a := &anyenc.Arena{}
	leaves := []crdt.LocalLeaf{{Dataset: "zz", RecordId: "r1", Path: []string{"p"}, Value: a.NewString("v").MarshalTo(nil)}}
	for _, id := range []string{pendingWiped, pendingPartial, orphan, purged, purgedNoColl} {
		require.NoError(t, crdt.WriteReindexLocalLeaves(ctx, db, crdt.ReindexLocalBatch{ObjectId: id, SpaceId: live, Leaves: leaves}))
	}
	require.NoError(t, crdt.WriteReindexLocalLeaves(ctx, db, crdt.ReindexLocalBatch{ObjectId: deadObj, SpaceId: dead, Leaves: leaves}))

	s := &Service{db: db}
	require.NoError(t, s.sweepOrphans(ctx, map[string]struct{}{live: {}}, map[string]struct{}{dead: {}}))

	owners, err := crdt.ReindexLocalOwners(ctx, db)
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{pendingWiped, pendingPartial}, owners)
}

func TestSweepOrphans_ReclaimsOrphanReindexParkedRows(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "sdk.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	live := testCid(t, "live-space") + ".1"
	dead := testCid(t, "dead-space") + ".2"
	pending := testCid(t, "pending")
	orphan := testCid(t, "orphan")
	purged := testCid(t, "purged")
	deadObj := testCid(t, "dead-obj")

	seedDoc(t, ctx, mustColl(t, ctx, db, live+"_objects"), testCid(t, "someone"))
	meta := mustColl(t, ctx, db, crdt.MetaCollectionName)
	// The rewind of each object records the changes it found parked.
	for id, spaceId := range map[string]string{pending: live, orphan: live, purged: live, deadObj: dead} {
		ctrl, cerr := crdt.NewController(ctx, id, db)
		require.NoError(t, cerr)
		ctrl.SetSpaceId(spaceId)
		require.NoError(t, ctrl.ResetForReindexWith(ctx, nil, crdt.ReindexRewind{
			Baseline: true,
			Unpark:   func(context.Context) ([]string, error) { return []string{"c1", "c2"}, nil },
		}))
	}
	require.NoError(t, meta.DeleteId(ctx, orphan))
	require.NoError(t, crdt.PersistDeletionMark(ctx, meta, crdt.DeletionMark{ObjectId: purged, SpaceId: live, ApplySeq: 3}))
	before, err := crdt.ReindexParkedOwners(ctx, db)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{pending, orphan, purged, deadObj}, before)

	s := &Service{db: db}
	require.NoError(t, s.sweepOrphans(ctx, map[string]struct{}{live: {}}, map[string]struct{}{dead: {}}))

	owners, err := crdt.ReindexParkedOwners(ctx, db)
	require.NoError(t, err)
	assert.Equal(t, []string{pending}, owners)
}
