package spaceimpl

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/files/status"
	filestore "github.com/anyproto/any-sync-sdk/internal/files/store"
	"github.com/anyproto/any-sync-sdk/internal/readstate"
	"github.com/anyproto/any-sync-sdk/internal/spaceobjects"
	"github.com/anyproto/any-sync-sdk/internal/techspace"
	"github.com/anyproto/any-sync-sdk/space"
)

func seedDoc(t testing.TB, ctx context.Context, coll anystore.Collection, id string) {
	t.Helper()
	a := &anyenc.Arena{}
	doc := a.NewObject()
	doc.Set("id", a.NewString(id))
	require.NoError(t, coll.UpsertOne(ctx, doc))
}

func mustColl(t testing.TB, ctx context.Context, db anystore.DB, name string) anystore.Collection {
	t.Helper()
	coll, err := db.Collection(ctx, name)
	require.NoError(t, err)
	return coll
}

// TestDropSpaceCollections asserts a space's own collections — the
// shared objects collection, the detached collection, and every
// per-object dataset (including type-owned ones) — are dropped, while a
// sibling space's collections and the shared _meta survive. A second
// run is a no-op.
func TestDropSpaceCollections(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "sdk.db"), nil)
	require.NoError(t, err)
	defer db.Close()

	const spaceId = "spaceA.1"
	const otherSpace = "spaceB.2"

	// Space A: objects collection with two object ids, their datasets,
	// a type-owned shortIds collection, and the detached collection.
	objsA := mustColl(t, ctx, db, spaceId+"_objects")
	seedDoc(t, ctx, objsA, "objX")
	seedDoc(t, ctx, objsA, "typeT")
	seedDoc(t, ctx, mustColl(t, ctx, db, "objX_blocks"), "rec1")
	seedDoc(t, ctx, mustColl(t, ctx, db, "typeT_shortIds"), "sid1")
	seedDoc(t, ctx, mustColl(t, ctx, db, spaceId+"__detached"), "chg1")

	// Sibling space + shared meta that must be preserved.
	seedDoc(t, ctx, mustColl(t, ctx, db, otherSpace+"_objects"), "objY")
	seedDoc(t, ctx, mustColl(t, ctx, db, "objY_blocks"), "rec2")
	seedDoc(t, ctx, mustColl(t, ctx, db, "_meta"), "watermark")

	s := &Service{db: db}
	require.NoError(t, s.dropSpaceCollections(ctx, spaceId))

	names, err := db.GetCollectionNames(ctx)
	require.NoError(t, err)
	got := map[string]bool{}
	for _, n := range names {
		got[n] = true
	}

	// Space A collections gone.
	for _, n := range []string{spaceId + "_objects", spaceId + "__detached", "objX_blocks", "typeT_shortIds"} {
		assert.False(t, got[n], "expected %s dropped", n)
	}
	// Sibling space + shared meta survive.
	for _, n := range []string{otherSpace + "_objects", "objY_blocks", "_meta"} {
		assert.True(t, got[n], "expected %s preserved", n)
	}

	// Idempotent: a second pass with nothing left to drop succeeds.
	require.NoError(t, s.dropSpaceCollections(ctx, spaceId))
}

// TestDropSpaceCollectionsChunkedCommits pins the sweep's chunked-tx
// shape on a BARE ctx: commits are one per chunk of offloadDropChunk
// drops plus one meta chunk plus one final objects chunk — never one
// per drop and never one for the whole sweep. Seeds offloadDropChunk+2
// droppable collections so the chunk boundary itself is exercised.
func TestDropSpaceCollectionsChunkedCommits(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "sdk.db"), nil)
	require.NoError(t, err)
	defer db.Close()

	const spaceId = "spaceA.1"
	mustColl(t, ctx, db, spaceId+"_objects") // empty: no per-object colls
	// Realistic name shape: `<spaceId>_<objectId-like>_<dataset>`.
	drops := offloadDropChunk + 2
	for i := 0; i < drops; i++ {
		mustColl(t, ctx, db, fmt.Sprintf("%s_obj%04dabcdef_blocks", spaceId, i))
	}
	meta := mustColl(t, ctx, db, "_meta")
	seedDoc(t, ctx, meta, "w1") // survives: not this space's row

	var chunks []int
	sweepChunkCommitted = func(n int) { chunks = append(chunks, n) }
	defer func() { sweepChunkCommitted = nil }()

	s := &Service{db: db}
	require.NoError(t, s.dropSpaceCollections(ctx, spaceId))

	// 1 meta chunk FIRST + ceil(drops/chunk)=2 drop chunks + 1 objects chunk.
	assert.Equal(t, []int{1, offloadDropChunk, 2, 1}, chunks)

	names, err := db.GetCollectionNames(ctx)
	require.NoError(t, err)
	for _, n := range names {
		assert.False(t, strings.HasPrefix(n, spaceId+"_"), "expected %s dropped", n)
	}
}

// TestDropSpaceCollectionsCallerTxJoin pins the caller-tx degradation:
// with a caller tx on ctx every chunk savepoint-joins it instead of
// committing, so the caller keeps rollback authority — rolling its tx
// back restores every collection — and a later committed bare-ctx run
// still drops them all (the rollback un-closed the handles cleanly).
func TestDropSpaceCollectionsCallerTxJoin(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "sdk.db"), nil)
	require.NoError(t, err)
	defer db.Close()

	const spaceId = "spaceA.1"
	objs := mustColl(t, ctx, db, spaceId+"_objects")
	seedDoc(t, ctx, objs, "objX")
	seedDoc(t, ctx, mustColl(t, ctx, db, "objX_blocks"), "rec1")
	seedDoc(t, ctx, mustColl(t, ctx, db, spaceId+"__detached"), "chg1")

	s := &Service{db: db}
	swept := []string{spaceId + "_objects", spaceId + "__detached", "objX_blocks"}

	tx, err := db.WriteTx(ctx)
	require.NoError(t, err)
	require.NoError(t, s.dropSpaceCollections(tx.Context(), spaceId))
	require.NoError(t, tx.Rollback())

	names, err := db.GetCollectionNames(ctx)
	require.NoError(t, err)
	got := map[string]bool{}
	for _, n := range names {
		got[n] = true
	}
	for _, n := range swept {
		assert.True(t, got[n], "expected %s restored by caller-tx rollback", n)
	}

	require.NoError(t, s.dropSpaceCollections(ctx, spaceId))
	names, err = db.GetCollectionNames(ctx)
	require.NoError(t, err)
	for _, n := range names {
		for _, dropped := range swept {
			assert.NotEqual(t, dropped, n, "expected %s dropped after committed sweep", n)
		}
	}
}

// seedFailureSpace seeds one space (objects roster, a per-object
// dataset, the detached collection) plus its _meta watermark row.
func seedFailureSpace(t *testing.T, ctx context.Context, db anystore.DB, spaceId string) {
	t.Helper()
	objs := mustColl(t, ctx, db, spaceId+"_objects")
	seedDoc(t, ctx, objs, "objX")
	seedDoc(t, ctx, mustColl(t, ctx, db, "objX_blocks"), "rec1")
	seedDoc(t, ctx, mustColl(t, ctx, db, spaceId+"__detached"), "chg1")
	meta := mustColl(t, ctx, db, "_meta")
	a := &anyenc.Arena{}
	doc := a.NewObject()
	doc.Set("id", a.NewString("objX"))
	doc.Set("sp", a.NewString(spaceId))
	require.NoError(t, meta.UpsertOne(ctx, doc))
}

// TestDropSpaceCollectionsMetaPurgeFirst pins the meta-dies-first
// invariant: with the DB closed after the FIRST committed chunk, the
// first drop chunk fails — and on disk the meta purge has already
// committed (watermark row gone) while every collection remains. The
// converging direction: a re-materialized space finds no stale
// watermark, so cold-restore replays; the leaked collections go to the
// retry / startup GC.
func TestDropSpaceCollectionsMetaPurgeFirst(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "sdk.db")
	db, err := anystore.Open(ctx, path, nil)
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	const spaceId = "spaceA.1"
	seedFailureSpace(t, ctx, db, spaceId)

	sweepChunkCommitted = func(int) { _ = db.Close() }
	defer func() { sweepChunkCommitted = nil }()

	s := &Service{db: db}
	require.Error(t, s.dropSpaceCollections(ctx, spaceId))
	sweepChunkCommitted = nil

	db, err = anystore.Open(ctx, path, nil)
	require.NoError(t, err)
	defer db.Close()
	names, err := db.GetCollectionNames(ctx)
	require.NoError(t, err)
	got := map[string]bool{}
	for _, n := range names {
		got[n] = true
	}
	for _, n := range []string{spaceId + "_objects", spaceId + "__detached", "objX_blocks"} {
		assert.True(t, got[n], "expected %s still present (no drop chunk committed)", n)
	}
	meta := mustColl(t, ctx, db, "_meta")
	_, err = meta.FindId(ctx, "objX")
	assert.ErrorIs(t, err, anystore.ErrDocNotFound, "expected watermark purged before any drop")
}

// TestDropSpaceCollectionsChunkFailure pins incremental progress plus
// the objects-last invariant: with the DB closed after the SECOND
// committed chunk (meta purge, then the drop chunk), the final objects
// chunk fails — the error propagates while the committed chunks stay
// durable, and `<spaceId>_objects` survives so the retry can
// re-enumerate. A clean re-run finishes the sweep.
func TestDropSpaceCollectionsChunkFailure(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "sdk.db")
	db, err := anystore.Open(ctx, path, nil)
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	const spaceId = "spaceA.1"
	seedFailureSpace(t, ctx, db, spaceId)

	commits := 0
	sweepChunkCommitted = func(int) {
		commits++
		if commits == 2 {
			_ = db.Close()
		}
	}
	defer func() { sweepChunkCommitted = nil }()

	s := &Service{db: db}
	require.Error(t, s.dropSpaceCollections(ctx, spaceId))
	sweepChunkCommitted = nil
	require.Equal(t, 2, commits)

	// Reopen: meta purge + drop chunk persisted; objects kept for retry.
	db, err = anystore.Open(ctx, path, nil)
	require.NoError(t, err)
	defer db.Close()
	names, err := db.GetCollectionNames(ctx)
	require.NoError(t, err)
	got := map[string]bool{}
	for _, n := range names {
		got[n] = true
	}
	assert.False(t, got["objX_blocks"], "expected drop chunk committed")
	assert.False(t, got[spaceId+"__detached"], "expected drop chunk committed")
	assert.True(t, got[spaceId+"_objects"], "expected objects kept for re-enumeration")
	meta := mustColl(t, ctx, db, "_meta")
	_, err = meta.FindId(ctx, "objX")
	assert.ErrorIs(t, err, anystore.ErrDocNotFound, "expected watermark purged first")

	// Retry completes the sweep.
	s = &Service{db: db}
	require.NoError(t, s.dropSpaceCollections(ctx, spaceId))
	names, err = db.GetCollectionNames(ctx)
	require.NoError(t, err)
	for _, n := range names {
		assert.NotEqual(t, spaceId+"_objects", n)
	}
}

func TestRemotelyGone(t *testing.T) {
	gone := []coordinatorproto.SpaceStatus{
		coordinatorproto.SpaceStatus_SpaceStatusDeletionStarted,
		coordinatorproto.SpaceStatus_SpaceStatusDeleted,
	}
	for _, st := range gone {
		assert.True(t, remotelyGone(st), "status %v should be gone", st)
	}
	assert.False(t, remotelyGone(coordinatorproto.SpaceStatus_SpaceStatusCreated))
	// A pending deletion can still be reverted.
	assert.False(t, remotelyGone(coordinatorproto.SpaceStatus_SpaceStatusPendingDeletion))
	// Not registered on the coordinator yet (first push pending), not deleted.
	assert.False(t, remotelyGone(coordinatorproto.SpaceStatus_SpaceStatusNotExists))
	// Unknown future statuses must never offload.
	assert.False(t, remotelyGone(coordinatorproto.SpaceStatus(99)))
}

// TestDecideReconcile exhaustively covers the reconcile decision: who
// gets a coordinator SpaceDelete, who gets offloaded, and — critically —
// who is left alone (so deletes aren't re-sent and member-owned spaces
// aren't deleted network-wide).
func TestDecideReconcile(t *testing.T) {
	owner := coordinatorproto.SpacePermissions_SpacePermissionsOwner
	reader := coordinatorproto.SpacePermissions_SpacePermissionsUnknown
	st := func(s coordinatorproto.SpaceStatus, p coordinatorproto.SpacePermissions) *coordinatorproto.SpaceStatusPayload {
		return &coordinatorproto.SpaceStatusPayload{Status: s, Permissions: p}
	}
	C := coordinatorproto.SpaceStatus_SpaceStatusCreated
	P := coordinatorproto.SpaceStatus_SpaceStatusPendingDeletion
	S := coordinatorproto.SpaceStatus_SpaceStatusDeletionStarted
	D := coordinatorproto.SpaceStatus_SpaceStatusDeleted
	NX := coordinatorproto.SpaceStatus_SpaceStatusNotExists

	cases := []struct {
		name           string
		locallyDeleted bool
		st             *coordinatorproto.SpaceStatusPayload
		want           reconcileAction
	}{
		{"owner deleted locally, still active -> send", true, st(C, owner), actionSendDelete},
		{"owner deleted locally, already pending -> none (no resend)", true, st(P, owner), actionNone},
		{"owner deleted locally, already deleted -> none", true, st(D, owner), actionNone},
		{"member deleted locally, active -> none (cannot delete)", true, st(C, reader), actionNone},
		{"active not-deleted owner -> none", false, st(C, owner), actionNone},
		{"inbound pending, owner, not deleted -> none (revertible)", false, st(P, owner), actionNone},
		{"inbound pending, member, not deleted -> none (revertible)", false, st(P, reader), actionNone},
		{"inbound deletion started, not deleted -> offload", false, st(S, reader), actionOffload},
		{"inbound deleted, not deleted -> offload", false, st(D, reader), actionOffload},
		{"unknown status, not deleted -> none", false, st(coordinatorproto.SpaceStatus(99), owner), actionNone},
		{"not-exists (unpushed), not deleted -> none", false, st(NX, owner), actionNone},
		{"not-exists (unpushed), deleted locally -> none (nothing to drive)", true, st(NX, owner), actionNone},
		{"nil status -> none", true, nil, actionNone},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assert.Equal(t, c.want, decideReconcile(c.locallyDeleted, c.st))
		})
	}
}

func TestOwnedByObject(t *testing.T) {
	ids := map[string]struct{}{"objX": {}, "typeT": {}}
	assert.True(t, ownedByObject("objX_blocks", ids))
	assert.True(t, ownedByObject("typeT_shortIds", ids))
	assert.False(t, ownedByObject("objY_blocks", ids))
	assert.False(t, ownedByObject("noUnderscore", ids))
	assert.False(t, ownedByObject("_meta", ids))
}

// TestShouldPruneReadState pins the prune gate on SYNCED removal
// markers: a device-local declined-join tombstone (LocalStatus) must
// never drive the account-wide destructive watermark.
func TestShouldPruneReadState(t *testing.T) {
	prune := []techspace.SpaceIndexRecord{
		{Id: "deleted", RemoteStatus: techspace.StatusDeleted},
		{Id: "one-to-one", RemoteStatus: techspace.OneToOneDeletedStatus},
		{Id: "guest", RemoteStatus: techspace.GuestDeletedRemoteStatus},
	}
	keep := []techspace.SpaceIndexRecord{
		{Id: "active"},
		{Id: "declined-join", LocalStatus: techspace.StatusDeleted},
		{Id: "pending", RemoteStatus: techspace.InvitePendingRemoteStatus},
	}
	for _, r := range prune {
		require.True(t, shouldPruneReadState(r), r.Id)
	}
	for _, r := range keep {
		require.False(t, shouldPruneReadState(r), r.Id)
	}
}

// seedReadState writes one read-state row (and one unread row) for
// objectId under spaceId, the shape the readstate engine persists.
func seedReadState(t *testing.T, ctx context.Context, db anystore.DB, spaceId, objectId string) {
	t.Helper()
	eng := readstate.New(db, spaceId, func(context.Context) (uint64, error) { return 1, nil }, nil, nil)
	require.NoError(t, eng.Open(ctx))
	require.NoError(t, eng.TrackChange(ctx, readstate.Track{
		ObjectId: objectId, ChangeId: objectId + "-c1", VersionId: "v1", AddSeq: 1, ApplySeq: 1,
		RecordIds: []string{"r1"}, Tags: []string{"msg"}, Tracked: true,
	}))
}

func readStateRows(t *testing.T, ctx context.Context, db anystore.DB, spaceId string) (state, unread int) {
	t.Helper()
	count := func(name, field string) int {
		coll, err := db.OpenCollection(ctx, name)
		require.NoError(t, err)
		n, err := coll.Find(query.Key{Path: []string{field}, Filter: query.NewComp(query.CompOpEq, spaceId)}).Count(ctx)
		require.NoError(t, err)
		return n
	}
	return count(readstate.StateCollectionName, "sp"), count(readstate.UnreadCollectionName, "sp")
}

// The offload sweep purges the space's read-state rows — state and
// unread — and leaves a sibling space's rows alone; the purge is its
// own committed chunk, reported after the meta chunk.
func TestDropSpaceCollectionsPurgesReadState(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "sdk.db"), nil)
	require.NoError(t, err)
	defer db.Close()

	const spaceId = "spaceA.1"
	const otherSpace = "spaceB.2"
	mustColl(t, ctx, db, spaceId+"_objects")
	mustColl(t, ctx, db, "_meta")
	seedReadState(t, ctx, db, spaceId, "objX")
	seedReadState(t, ctx, db, spaceId, "objY")
	seedReadState(t, ctx, db, otherSpace, "objZ")

	var chunks []int
	sweepChunkCommitted = func(n int) { chunks = append(chunks, n) }
	defer func() { sweepChunkCommitted = nil }()

	s := &Service{db: db}
	require.NoError(t, s.dropSpaceCollections(ctx, spaceId))

	// meta chunk, read-state chunk (2 objects), objects chunk.
	assert.Equal(t, []int{1, 2, 1}, chunks)
	state, unread := readStateRows(t, ctx, db, spaceId)
	assert.Zero(t, state)
	assert.Zero(t, unread)
	state, unread = readStateRows(t, ctx, db, otherSpace)
	assert.Equal(t, 1, state)
	assert.Equal(t, 1, unread)
}

// Delete asks the coordinator before it writes only for an organization
// that the account owns or may own. A row whose header was not read is
// asked about only under a mirrored Owner role.
func TestSettlesDelete(t *testing.T) {
	const (
		none  = space.PermissionNone
		owner = space.PermissionOwner
		org   = space.SpaceTypeOrganization
		child = space.SpaceTypeOrganizationSpace
	)
	cases := []struct {
		name string
		rec  techspace.SpaceIndexRecord
		want bool
	}{
		{"own organization, role mirrored", techspace.SpaceIndexRecord{Type: org, OwnRole: owner}, true},
		{"created moments ago, role not mirrored", techspace.SpaceIndexRecord{Type: org, OwnRole: none}, true},
		{"header not read, role mirrored as owner", techspace.SpaceIndexRecord{OwnRole: owner}, true},
		{"header not read, no role: tracked or joined", techspace.SpaceIndexRecord{OwnRole: none}, false},
		{"member", techspace.SpaceIndexRecord{Type: org, OwnRole: space.PermissionWriter}, false},
		{"admin", techspace.SpaceIndexRecord{Type: org, OwnRole: space.PermissionAdmin}, false},
		{"child of the account", techspace.SpaceIndexRecord{Type: child, ParentSpaceId: "p", OwnRole: owner}, false},
		{"child whose row names no parent", techspace.SpaceIndexRecord{Type: child, OwnRole: owner}, false},
		{"header not read, row names a parent", techspace.SpaceIndexRecord{ParentSpaceId: "p", OwnRole: owner}, false},
		{"own space outside any organization", techspace.SpaceIndexRecord{Type: space.SpaceTypeAny, OwnRole: owner}, false},
		{"derived", techspace.SpaceIndexRecord{Type: space.SpaceTypeAny, Derived: true, OwnRole: owner}, false},
		{"another header type", techspace.SpaceIndexRecord{Type: "anytype.space", OwnRole: owner}, false},
	}
	svc := &Service{}
	for _, tc := range cases {
		assert.Equal(t, tc.want, svc.settlesDelete(tc.rec), tc.name)
	}
}

// An index that cannot be read says nothing about children:
// heldChildOf returns the scan error and names no child.
func TestHeldChildOf_UnreadableIndex(t *testing.T) {
	s := &Service{tsp: &techspace.Service{}}
	child, err := s.heldChildOf(t.Context(), "parent.1")
	require.Error(t, err)
	assert.Empty(t, child)
}

func TestDropSpaceCollectionsDropsMetaScopedPayloadsWithoutObjectsRow(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "sdk.db"), nil)
	require.NoError(t, err)
	defer db.Close()

	const (
		spaceId    = "spaceA.1"
		otherSpace = "spaceB.2"
	)
	// Payloads objects have no row in <spaceId>_objects — only a _meta row
	// scoped by sp == spaceId and their <P>_payloads collection.
	seedDoc(t, ctx, mustColl(t, ctx, db, "payloadsA_payloads"), "file1")
	seedDoc(t, ctx, mustColl(t, ctx, db, "payloadsB_payloads"), "file2")
	meta := mustColl(t, ctx, db, "_meta")
	for _, entry := range []struct{ id, sp string }{
		{"payloadsA", spaceId},
		{"payloadsB", otherSpace},
	} {
		a := &anyenc.Arena{}
		doc := a.NewObject()
		doc.Set("id", a.NewString(entry.id))
		doc.Set("sp", a.NewString(entry.sp))
		require.NoError(t, meta.UpsertOne(ctx, doc))
	}

	s := &Service{db: db}
	require.NoError(t, s.dropSpaceCollections(ctx, spaceId))

	names, err := db.GetCollectionNames(ctx)
	require.NoError(t, err)
	assert.NotContains(t, names, "payloadsA_payloads", "meta-scoped payloads collection must be dropped")
	assert.Contains(t, names, "payloadsB_payloads", "sibling space payloads collection must survive")
}

func TestOffloadSpaceStorage_FileJobRemovalDoesNotSelfDeadlockAndRunsOnCancelledCtx(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "sdk.db"), nil)
	require.NoError(t, err)
	defer db.Close()

	const spaceId = "spaceA.1"
	s := &Service{db: db}
	q, err := status.NewQueue(ctx, db, nil, s.OnFileJobChange)
	require.NoError(t, err)
	t.Cleanup(q.Close)
	s.fqueue = q

	// Active file-status subscriber triggers OnFileJobChange; install before
	// Enqueue only after seeding so Enqueue itself does not call implFor(nil tsp).
	require.NoError(t, q.Enqueue(ctx, status.KindDurable, spaceId, "f1"))
	unsub := s.fileStatusSubs.add(spaceId, func(space.FileStatus) {})
	defer unsub()

	cancelledCtx, cancel := context.WithCancel(ctx)
	cancel()

	done := make(chan struct{})
	go func() {
		assert.ErrorIs(t, s.offloadSpaceStorage(cancelledCtx, spaceId), context.Canceled)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "offloadSpaceStorage deadlocked in OnFileJobChange")
	}

	jobs, err := q.ListSpace(ctx, spaceId)
	require.NoError(t, err)
	assert.Empty(t, jobs, "orphaned file jobs must be removed even when offload ctx was cancelled")
}

func TestDropSpaceCollections_RetriesMetaOnlyPayloadsViaJournal(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "sdk.db"), &anystore.Config{ReadConcurrency: 1})
	require.NoError(t, err)
	defer db.Close()

	const spaceA = "spaceA.1"
	seedDoc(t, ctx, mustColl(t, ctx, db, spaceA+"_"+spaceobjects.SpaceObjectsCollection), "ownObj")
	seedDoc(t, ctx, mustColl(t, ctx, db, "ownObj_blocks"), "b1")
	seedDoc(t, ctx, mustColl(t, ctx, db, "payloadsA_payloads"), "file1")
	meta := mustColl(t, ctx, db, "_meta")
	for _, id := range []string{"ownObj", "payloadsA"} {
		a := &anyenc.Arena{}
		doc := a.NewObject()
		doc.Set("id", a.NewString(id))
		doc.Set("sp", a.NewString(spaceA))
		require.NoError(t, meta.UpsertOne(ctx, doc))
	}

	s := &Service{db: db}
	// Simulate a crash right after purgeMetaChunk commits (so _meta[payloadsA]
	// is already deleted before payloadsA_payloads drops), then verify the retry
	// recovers payloadsA from <spaceA>__offload and drops both collections.
	objectIds, metaOnlyIds, err := s.spaceObjectIds(ctx, spaceA)
	require.NoError(t, err)
	assert.Equal(t, []string{"payloadsA"}, metaOnlyIds)
	require.NoError(t, s.purgeMetaChunk(ctx, spaceA, objectIds, metaOnlyIds))
	_, err = meta.FindId(ctx, "payloadsA")
	require.ErrorIs(t, err, anystore.ErrDocNotFound)

	require.NoError(t, s.dropSpaceCollections(ctx, spaceA))
	names, err := db.GetCollectionNames(ctx)
	require.NoError(t, err)
	assert.NotContains(t, names, "ownObj_blocks")
	assert.NotContains(t, names, "payloadsA_payloads", "journaled meta-only payloads collection must drop on retry")
	assert.NotContains(t, names, spaceA+offloadPendingSuffix)
	assert.NotContains(t, names, spaceA+"_"+spaceobjects.SpaceObjectsCollection)
}

func TestOffloadSpaceAndEvict_RejectMalformedSpaceIds(t *testing.T) {
	ctx := t.Context()
	s := &Service{}
	for _, bad := range []string{"", "..", "../spaces", "a/b", "not-a-cid.1", "bafyreia756bc7zleehqtrlusiluqayvwobzhj5qzvuy4gbfkfzbezm6wsy"} {
		require.ErrorIs(t, s.OffloadSpace(ctx, bad), space.ErrBadSpaceId, "OffloadSpace(%q)", bad)
		require.ErrorIs(t, s.Evict(ctx, bad), space.ErrBadSpaceId, "Evict(%q)", bad)
	}
}

func TestOffloadSpaceStorage_SkipsDeleteSpaceWhenRemoveSpaceFails(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := anystore.Open(ctx, filepath.Join(dir, "sdk.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	qdb, err := anystore.Open(ctx, filepath.Join(dir, "closed-queue.db"), nil)
	require.NoError(t, err)
	q, err := status.NewQueue(ctx, qdb, nil, nil)
	require.NoError(t, err)
	t.Cleanup(q.Close)
	require.NoError(t, qdb.Close()) // force RemoveSpace ListSpace error

	fstore, err := filestore.New(ctx, filepath.Join(dir, "files"), db)
	require.NoError(t, err)

	const spId = "spaceA.1"
	require.NoError(t, fstore.SetKV(ctx, filestore.FileIndexKey(spId, "f1"), "obj1"))

	s := &Service{db: db, fqueue: q, fstore: fstore}
	err = s.offloadSpaceStorage(ctx, spId)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "drop file jobs")

	val, ok, gerr := fstore.GetKV(ctx, filestore.FileIndexKey(spId, "f1"))
	require.NoError(t, gerr)
	assert.True(t, ok, "fstore.DeleteSpace must not run when fqueue.RemoveSpace fails")
	assert.Equal(t, "obj1", val)
}

// flushProbeDB is an SDK db whose Flush runs onFlush first.
type flushProbeDB struct {
	anystore.DB
	onFlush func(mode anystore.FlushMode) error
}

func (d *flushProbeDB) Flush(ctx context.Context, waitIdle time.Duration, mode anystore.FlushMode) error {
	if err := d.onFlush(mode); err != nil {
		return err
	}
	return d.DB.Flush(ctx, waitIdle, mode)
}

// probeFlush makes e's SDK db run onFlush before every flush.
func probeFlush(t *testing.T, e *lifecycleEnv, onFlush func(mode anystore.FlushMode) error) {
	t.Helper()
	raw := e.s.db
	e.s.db = &flushProbeDB{DB: raw, onFlush: onFlush}
	t.Cleanup(func() { e.s.db = raw })
}

// An offload checkpoints the swept projection before it deletes the
// space's storage, and keeps the storage when the checkpoint fails.
func TestOffloadSpace_FlushesTheProjectionBeforeDeletingStorage(t *testing.T) {
	e := newLifecycleEnv(t, "offload-flush")
	id := e.addSpace(t, techspace.SpaceIndexRecord{})
	e.load(t, id)

	db := e.s.db
	meta := mustColl(t, e.ctx, db, crdt.MetaCollectionName)
	objects := id + "_" + spaceobjects.SpaceObjectsCollection
	seedDoc(t, e.ctx, mustColl(t, e.ctx, db, objects), "obj")
	require.NoError(t, crdt.WriteMetaRow(e.ctx, meta, crdt.MetaWrite{ObjectId: "obj", SpaceId: id, MaxAddSeq: 1}))

	flushErr := errors.New("checkpoint failed")
	flushes := 0
	probeFlush(t, e, func(mode anystore.FlushMode) error {
		flushes++
		assert.Equal(t, anystore.FlushModeCheckpointFull, mode)
		assert.True(t, e.s.app.SpaceExists(id), "the storage goes after the flush")
		names, err := db.GetCollectionNames(e.ctx)
		assert.NoError(t, err)
		assert.NotContains(t, names, objects, "the sweep comes before the flush")
		rows, err := crdt.SpaceMetaObjectIds(e.ctx, meta, id)
		assert.NoError(t, err)
		assert.Empty(t, rows, "the sweep comes before the flush")
		return flushErr
	})

	require.ErrorIs(t, e.s.OffloadSpace(e.ctx, id), flushErr)
	assert.True(t, e.s.app.SpaceExists(id), "storage is the retry gate")

	flushErr = nil
	require.NoError(t, e.s.OffloadSpace(e.ctx, id))
	assert.False(t, e.s.app.SpaceExists(id))
	assert.Equal(t, 2, flushes)
}

// A checkpoint that is refused because another one runs is repeated, for a
// bounded time.
func TestOffloadSpace_WaitsForARunningCheckpoint(t *testing.T) {
	busy := fmt.Errorf("force flush failed: %w", anystore.ErrBusy)
	t.Run("it ends", func(t *testing.T) {
		e := newLifecycleEnv(t, "offload-busy")
		id := e.addSpace(t, techspace.SpaceIndexRecord{})
		e.load(t, id)
		flushes := 0
		probeFlush(t, e, func(anystore.FlushMode) error {
			if flushes++; flushes < 3 {
				return busy
			}
			return nil
		})
		require.NoError(t, e.s.OffloadSpace(e.ctx, id))
		assert.False(t, e.s.app.SpaceExists(id))
		assert.Equal(t, 3, flushes)
	})
	t.Run("it does not end", func(t *testing.T) {
		restore := flushBusyWait
		flushBusyWait = 30 * time.Millisecond
		t.Cleanup(func() { flushBusyWait = restore })
		e := newLifecycleEnv(t, "offload-stuck")
		id := e.addSpace(t, techspace.SpaceIndexRecord{})
		e.load(t, id)
		probeFlush(t, e, func(anystore.FlushMode) error { return busy })
		require.ErrorIs(t, e.s.OffloadSpace(e.ctx, id), anystore.ErrBusy)
		assert.True(t, e.s.app.SpaceExists(id), "storage is the retry gate")
	})
	t.Run("the service closes", func(t *testing.T) {
		restore := flushBusyWait
		flushBusyWait = time.Hour
		t.Cleanup(func() { flushBusyWait = restore })
		e := newLifecycleEnv(t, "offload-closing")
		id := e.addSpace(t, techspace.SpaceIndexRecord{})
		e.load(t, id)
		flushes := 0
		probeFlush(t, e, func(anystore.FlushMode) error {
			if flushes++; flushes == 2 {
				e.s.StopLoads()
			}
			return busy
		})
		offloaded := make(chan error, 1)
		go func() { offloaded <- e.s.OffloadSpace(e.ctx, id) }()
		require.ErrorIs(t, recv(t, offloaded, "the offload"), anystore.ErrBusy)
		assert.Equal(t, 2, flushes)
		assert.True(t, e.s.app.SpaceExists(id), "storage is the retry gate")
	})
	t.Run("the caller leaves", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		s := &Service{db: &flushProbeDB{onFlush: func(anystore.FlushMode) error {
			cancel()
			return busy
		}}}
		require.ErrorIs(t, s.flushProjection(ctx), context.Canceled)
	})
}
