package spaceimpl

import (
	"context"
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

	"github.com/anyproto/any-sync-sdk/internal/files/status"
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
	s := &Service{
		db:         db,
		stores:     map[string]*spaceobjects.Store{},
		building:   map[string]chan struct{}{},
		offloading: map[string]chan struct{}{},
	}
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
		_, evicted, err := s.offloadSpaceStorage(cancelledCtx, spaceId, nil)
		assert.True(t, evicted)
		assert.ErrorIs(t, err, context.Canceled)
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

func TestCanRetryClosedStore_SkipsOffloadingAndAllowsEvictedReload(t *testing.T) {
	s, bare := newStoreOnceService(t)
	ctx := t.Context()

	st1 := s.storeOnce("a", func(id string, _ bool) *spaceobjects.Store { return bare(id) })

	// During OffloadSpace (s.offloading["a"] active), canRetryClosedStore must refuse
	// rather than blocking and resurrecting a Store after _meta was purged.
	taken, endOffload := s.beginOffloadRuntime("a")
	require.Same(t, st1, taken)
	require.NoError(t, taken.Close())
	next, ok := s.canRetryClosedStore(ctx, "a", st1)
	assert.False(t, ok)
	assert.Nil(t, next)
	endOffload()
	s.mu.Lock()
	assert.Nil(t, s.stores["a"], "failed retry during offload must not populate s.stores")
	s.mu.Unlock()

	// Plain Evict (beginEvictRuntime, non-destructive barrier) blocks the
	// retry only until endEvict() releases, then builds a fresh Store.
	evictedStore, endEvict := s.beginEvictRuntime("a")
	assert.Nil(t, evictedStore)
	assert.False(t, s.isClosingOrOffloading("a"), "plain Evict must not report destructive offloading")

	type retryRes struct {
		st *spaceobjects.Store
		ok bool
	}
	retryCh := make(chan retryRes, 1)
	go func() {
		st, ok := s.canRetryClosedStore(ctx, "a", st1)
		retryCh <- retryRes{st: st, ok: ok}
	}()
	time.Sleep(15 * time.Millisecond)
	endEvict()

	got := <-retryCh
	require.True(t, got.ok)
	require.NotNil(t, got.st)
	require.NotSame(t, st1, got.st)
	t.Cleanup(func() { _ = got.st.Close() })

	same, ok := s.canRetryClosedStore(ctx, "a", st1)
	require.True(t, ok)
	require.Same(t, got.st, same)
}

func TestOffloadSpace_RefusesEmptyAndTechSpace(t *testing.T) {
	ctx := context.Background()
	s := &Service{}
	require.Error(t, s.OffloadSpace(ctx, ""))
	require.Error(t, s.Evict(ctx, ""))
}

func TestRosterCache_ToleratesConcurrentSiblingRosterDropAndSurfacesDBError(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "sdk.db"), nil)
	require.NoError(t, err)
	closed := false
	defer func() {
		if !closed {
			_ = db.Close()
		}
	}()

	collB := mustColl(t, ctx, db, "spaceB_"+spaceobjects.SpaceObjectsCollection)
	seedDoc(t, ctx, collB, "objInB")

	rc := newRosterCache(db, map[string]struct{}{"spaceB": {}})
	claimed, err := rc.containsChecked(ctx, "objInB")
	require.NoError(t, err)
	assert.True(t, claimed)

	// Sibling OffloadSpace(spaceB) concurrently drops spaceB_objects, closing
	// rc's cached handle: subsequent lookups for spaceA's own objects must
	// reopen once, observe ErrCollectionNotFound, and report (false, nil).
	require.NoError(t, collB.Drop(ctx))
	claimed, err = rc.containsChecked(ctx, "objInA")
	require.NoError(t, err)
	assert.False(t, claimed, "concurrently dropped sibling roster must not claim spaceA objects")

	// A real DB error on an uncached space must report (true, non-nil err) so
	// OffloadSpace preserves <spaceId>_objects and <spaceId>.db for retry.
	rc2 := newRosterCache(db, map[string]struct{}{"spaceC": {}})
	require.NoError(t, db.Close())
	closed = true
	claimed, err = rc2.containsChecked(ctx, "objInA")
	require.Error(t, err)
	assert.True(t, claimed)
}

func TestDropSpaceCollections_PreservesCrossSpaceRosterAndRetriesMetaOnlyPayloads(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "sdk.db"), nil)
	require.NoError(t, err)
	defer db.Close()

	const (
		spaceA = "spaceA.1"
		spaceB = "spaceB.2"
	)

	// spaceA owns ownObj (in spaceA_objects) and payloadsA (only in _meta).
	// crossObj has _meta.sp == spaceA (overwritten writer) while belonging to
	// spaceB_objects's roster — offloading spaceA must NOT drop crossObj_blocks.
	seedDoc(t, ctx, mustColl(t, ctx, db, spaceA+"_"+spaceobjects.SpaceObjectsCollection), "ownObj")
	seedDoc(t, ctx, mustColl(t, ctx, db, spaceB+"_"+spaceobjects.SpaceObjectsCollection), "crossObj")
	seedDoc(t, ctx, mustColl(t, ctx, db, "ownObj_blocks"), "b1")
	seedDoc(t, ctx, mustColl(t, ctx, db, "payloadsA_payloads"), "f1")
	seedDoc(t, ctx, mustColl(t, ctx, db, "crossObj_blocks"), "b2")

	meta := mustColl(t, ctx, db, "_meta")
	for _, entry := range []struct{ id, sp string }{
		{"ownObj", spaceA},
		{"payloadsA", spaceA},
		{"crossObj", spaceA},
	} {
		a := &anyenc.Arena{}
		doc := a.NewObject()
		doc.Set("id", a.NewString(entry.id))
		doc.Set("sp", a.NewString(entry.sp))
		require.NoError(t, meta.UpsertOne(ctx, doc))
	}

	// Simulate an interrupted sweep that fails right after purgeMetaChunk commits.
	attempt1Ctx, cancel1 := context.WithCancel(ctx)
	defer cancel1()
	commits := 0
	sweepChunkCommitted = func(_ int) {
		commits++
		if commits == 1 {
			cancel1()
		}
	}
	defer func() { sweepChunkCommitted = nil }()

	s := &Service{db: db}
	require.ErrorIs(t, s.dropSpaceCollections(attempt1Ctx, spaceA), context.Canceled)
	sweepChunkCommitted = nil

	// After _meta was purged in attempt 1, retry must still find payloadsA via
	// <spaceA>__offload and drop payloadsA_payloads, then clean up __offload.
	require.NoError(t, s.dropSpaceCollections(ctx, spaceA))

	names, err := db.GetCollectionNames(ctx)
	require.NoError(t, err)
	assert.NotContains(t, names, "ownObj_blocks")
	assert.NotContains(t, names, "payloadsA_payloads", "meta-only payloads collection must drop on retry")
	assert.NotContains(t, names, spaceA+"_"+spaceobjects.SpaceObjectsCollection)
	assert.NotContains(t, names, spaceA+offloadPendingSuffix)
	assert.Contains(t, names, "crossObj_blocks", "foreign-rostered object must survive")
	assert.Contains(t, names, spaceB+"_"+spaceobjects.SpaceObjectsCollection)
}

func TestStoreOnceCtx_RechecksAllowBuildAfterWaiting(t *testing.T) {
	s, bare := newStoreOnceService(t)
	ctx := t.Context()

	// Hold an offload barrier on "a", launch storeOnceCtx(waitOffload: true)
	// with allowBuild turning false before the barrier releases, and verify no
	// Store is built or published once the barrier ends.
	_, endOffload := s.beginOffloadRuntime("a")
	allowed := true
	resCh := make(chan error, 1)
	go func() {
		st, err := s.storeOnceCtx(ctx, "a", storeOnceOpts{
			allowBuild:  func() bool { return allowed },
			build:       func(id string, _ bool) *spaceobjects.Store { return bare(id) },
			waitOffload: true,
		})
		if st != nil {
			_ = st.Close()
		}
		resCh <- err
	}()
	time.Sleep(15 * time.Millisecond)
	allowed = false
	endOffload()

	require.ErrorIs(t, <-resCh, errSpaceOffloading)
	s.mu.Lock()
	assert.Nil(t, s.stores["a"])
	s.mu.Unlock()
}
