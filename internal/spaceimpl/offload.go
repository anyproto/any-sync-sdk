package spaceimpl

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-sync/app/logger"
	"go.uber.org/zap"

	"github.com/anyproto/any-sync-sdk/internal/anysyncx"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/readstate"
	"github.com/anyproto/any-sync-sdk/internal/spaceobjects"
)

var offloadLog = logger.NewNamed("sdk.spaceoffload")

// OffloadSpace tears down all local state for spaceId — in-memory
// watchers and the Store, the cached any-sync space, every SDK CRDT
// collection, the any-sync on-disk DB, and the account-values carrier.
// It does NOT touch the network or the tech-space index row: the row is
// the durable delete tombstone the reconciler scans, and callers
// (Delete / inbound detection) set its status before offloading.
//
// Idempotent and retryable: each step tolerates already-gone state so
// a re-run after a crash mid-offload, or an offload of a space that was
// never fully loaded, completes without error. Steps are best-effort
// ONLY for the not-found/already-gone class: a failed collection sweep
// (meta purge / drop / chunk commit / enumeration error) skips the
// any-sync storage removal — with the file in place `SpaceExists` stays
// true, so the deleted-row boot gate and the next Delete re-offload the
// remainder (committed chunks are durable). The later per-space
// cleanups (file store, file jobs, account values, identities) are
// independent of the sweep and always run — notably the file-job
// removal, since an orphaned job would retry against the deleted space
// forever.
func (s *Service) OffloadSpace(ctx context.Context, spaceId string) error {
	if spaceId == "" {
		return errors.New("spaceimpl: OffloadSpace: spaceId required")
	}
	if s.tsp != nil && spaceId == s.tsp.SpaceId() {
		return errors.New("spaceimpl: OffloadSpace: cannot offload the tech space")
	}
	// 0. Claim the any-sync store before the space closes: a load racing
	// the teardown (inbound sync, a follower pass) would otherwise reopen
	// it between the eviction and the removal. A failed claim means
	// another offload already owns the deletion, ctx expired, or the SDK
	// is closing — abort rather than dropping collections under a live or
	// reopening space without a storage claim.
	var claim anysyncx.SpaceStorageClaim
	if s.app != nil {
		var claimErr error
		claim, claimErr = s.app.ClaimSpaceStorage(ctx, spaceId)
		if claimErr != nil {
			offloadLog.Warn("claim storage; aborting offload", zap.String("spaceId", spaceId), zap.Error(claimErr))
			return fmt.Errorf("spaceimpl: OffloadSpace %s: claim storage: %w", spaceId, claimErr)
		}
	}

	// 1–6. Evict the any-sync space and stop watchers before taking the
	// Store, then hold the per-space offload barrier across Store.Close,
	// the CRDT collection sweep, the file store/job cleanup, and the
	// per-space DB removal so no concurrent storeOnce load or SDK shutdown
	// can race them.
	cleanupCtx, evicted, offloadErr := s.offloadSpaceStorage(ctx, spaceId, claim)
	if !evicted {
		return offloadErr
	}

	// 7. Drop the account-values carrier tree in tech space.
	if s.tsp != nil {
		if err := s.tsp.DropAccountValues(cleanupCtx, spaceId); err != nil {
			offloadLog.Debug("drop account values", zap.String("spaceId", spaceId), zap.Error(err))
		}

		// 8. Prune this space from the identities directory so spaceIds keeps
		// reflecting live memberships.
		if err := s.tsp.RemoveSpaceFromIdentities(cleanupCtx, spaceId); err != nil {
			offloadLog.Debug("prune identities", zap.String("spaceId", spaceId), zap.Error(err))
		}
	}
	return offloadErr
}

// Evict closes a space without deleting anything: watchers stop, the
// Store and the any-sync commonspace handle are released. Disk state —
// the any-sync per-space DB and every SDK CRDT collection — stays, so a
// later Get reopens the space from local storage (and any-sync resumes
// syncing it). Idempotent: evicting a space that isn't open is a no-op.
//
// The tech space is refused — it is the registry Get itself depends on.
func (s *Service) Evict(ctx context.Context, spaceId string) error {
	if spaceId == "" {
		return errors.New("spaceimpl: Evict: spaceId required")
	}
	if s.tsp != nil && spaceId == s.tsp.SpaceId() {
		return errors.New("spaceimpl: Evict: cannot evict the tech space")
	}
	return s.closeSpaceRuntime(ctx, spaceId)
}

// offloadSpaceStorage evicts the live space runtime, then holds the
// per-space offload barrier while closing its Store, sweeping its CRDT
// collections, deleting (or releasing) its claimed any-sync DB, and
// pruning its local file store and file jobs.
func (s *Service) offloadSpaceStorage(ctx context.Context, spaceId string, claim anysyncx.SpaceStorageClaim) (cleanupCtx context.Context, evicted bool, offloadErr error) {
	if err := s.evictSpaceActors(ctx, spaceId); err != nil {
		offloadLog.Warn("evict space; aborting offload", zap.String("spaceId", spaceId), zap.Error(err))
		if claim != nil {
			claim.Release()
		}
		return ctx, false, fmt.Errorf("spaceimpl: OffloadSpace %s: evict space: %w", spaceId, err)
	}
	store, endOffload := s.beginOffloadRuntime(spaceId)
	defer endOffload()
	if s.fqueue != nil {
		unblockQueue := s.fqueue.BlockSpace(spaceId)
		defer unblockQueue()
	}

	if store != nil {
		if err := store.Close(); err != nil {
			offloadLog.Warn("close store", zap.String("spaceId", spaceId), zap.Error(err))
		}
	}
	s.dropGapSet(spaceId)
	// The space's sync status stops being polled and emitted.
	if s.app != nil {
		if ss := s.app.SyncStatus(); ss != nil {
			ss.Forget(spaceId)
		}
	}

	// Drop every SDK CRDT collection for the space from the shared DB
	// (meta watermarks purged first — see dropSpaceCollections).
	sweepErr := s.dropSpaceCollections(ctx, spaceId)
	if sweepErr != nil {
		offloadLog.Warn("drop collections; storage kept for retry", zap.String("spaceId", spaceId), zap.Error(sweepErr))
		offloadErr = fmt.Errorf("spaceimpl: OffloadSpace %s: drop collections: %w", spaceId, sweepErr)
	}

	cleanupCtx = ctx
	if !s.isClosing() {
		cleanupCtx = context.WithoutCancel(ctx)
	}

	// Cancel pending/running file jobs BEFORE deleting the space's file
	// CARs + metadata so an in-flight pin cannot recreate CARs after
	// DeleteSpace, and keep both under the offload barrier and storage
	// claim. Any failure preserves the storage DB file as the retry gate.
	var fileCleanupErr error
	if s.fqueue != nil {
		if err := s.fqueue.RemoveSpace(cleanupCtx, spaceId); err != nil {
			offloadLog.Warn("drop file jobs", zap.String("spaceId", spaceId), zap.Error(err))
			fileCleanupErr = errors.Join(fileCleanupErr, fmt.Errorf("drop file jobs: %w", err))
		}
	}
	if s.fstore != nil {
		if err := s.fstore.DeleteSpace(cleanupCtx, spaceId); err != nil {
			offloadLog.Warn("delete file store", zap.String("spaceId", spaceId), zap.Error(err))
			fileCleanupErr = errors.Join(fileCleanupErr, fmt.Errorf("delete file store: %w", err))
		}
	}
	if offloadErr == nil && fileCleanupErr != nil {
		offloadErr = fmt.Errorf("spaceimpl: OffloadSpace %s: %w", spaceId, fileCleanupErr)
	}

	// Remove the any-sync per-space DB file LAST, only when both the CRDT
	// sweep and file cleanup succeeded: the file is the retry gate, and
	// keeping the claim held until the end prevents any concurrent
	// GetSpace from reopening the DB mid-cleanup.
	if claim != nil {
		if sweepErr == nil && fileCleanupErr == nil {
			if err := claim.Delete(cleanupCtx); err != nil {
				offloadLog.Warn("delete storage", zap.String("spaceId", spaceId), zap.Error(err))
				offloadErr = fmt.Errorf("spaceimpl: OffloadSpace %s: delete storage: %w", spaceId, err)
			} else if s.app != nil {
				s.app.ForgetSpaceSyncer(spaceId)
			}
		} else {
			claim.Release()
		}
	} else if sweepErr == nil && fileCleanupErr == nil && s.app != nil {
		s.app.ForgetSpaceSyncer(spaceId)
	}
	return cleanupCtx, true, offloadErr
}

// closeSpaceRuntime tears down the in-memory side of one space — used
// by Evict and guest-key rotation (preserving disk state):
//
//  1. evict the any-sync commonspace handle and stop this space's
//     watchers and pubsub;
//  2. hold the per-space barrier while forgetting and closing the
//     per-space Store and evicting any commonspace handle reopened
//     between steps 1 and 2, so no concurrent storeOnce load can
//     publish a replacement Store whose underlying commonspace is
//     then closed underneath it.
func (s *Service) closeSpaceRuntime(ctx context.Context, spaceId string) error {
	var releaseStorageHold func()
	if s.app != nil {
		releaseStorageHold = s.app.DeferSpaceStorageClose(spaceId)
		defer func() {
			if releaseStorageHold != nil {
				releaseStorageHold()
			}
		}()
	}
	if err := s.evictSpaceActors(ctx, spaceId); err != nil {
		return err
	}
	store, endEvict := s.beginEvictRuntime(spaceId)
	defer endEvict()
	if store != nil {
		if err := store.Close(); err != nil {
			offloadLog.Warn("close store", zap.String("spaceId", spaceId), zap.Error(err))
		}
	}
	if s.app != nil {
		if err := s.app.EvictSpace(ctx, spaceId); err != nil {
			return err
		}
		s.app.ForgetSpaceSyncerIfClean(spaceId)
	}
	if releaseStorageHold != nil {
		releaseStorageHold()
		releaseStorageHold = nil
	}
	return nil
}

// evictSpaceActors evicts spaceId's cached commonspace handle (whose
// Close stops its own TreeSyncer job/inline rounds) first, then stops
// its watchers and pubsub subscriptions; it must not be called from
// inside a sync round's goroutine. Evicting the cache entry first
// guarantees a timed-out eviction never kills the sync job or
// subscriptions of a space that remains live in cache.
func (s *Service) evictSpaceActors(ctx context.Context, spaceId string) error {
	if s.app != nil {
		if err := s.app.EvictSpace(ctx, spaceId); err != nil {
			return err
		}
	}
	s.watchers.stopForSpace(spaceId)
	if s.app != nil {
		s.app.PubSubCloseSpace(spaceId)
	}
	return nil
}

// beginOffloadRuntime arms spaceId's runtime teardown barrier so
// concurrent GetSpace / storeFor / SpaceRegistry lookups fail fast with
// ErrSpaceClosing, forgets spaceId's Store and per-space wiring, and
// returns the Store to close.
func (s *Service) beginOffloadRuntime(spaceId string) (*spaceobjects.Store, func()) {
	return s.beginSpaceBarrier(spaceId, true)
}

// beginEvictRuntime arms spaceId's runtime teardown barrier across
// Store.Close and post-close EvictSpace so synchronous subscriber
// callbacks and concurrent loads fail fast with ErrSpaceClosing instead
// of deadlocking.
func (s *Service) beginEvictRuntime(spaceId string) (*spaceobjects.Store, func()) {
	return s.beginSpaceBarrier(spaceId, false)
}

func (s *Service) beginSpaceBarrier(spaceId string, bumpOffload bool) (*spaceobjects.Store, func()) {
	s.mu.Lock()
	for s.offloading[spaceId] != nil || s.building[spaceId] != nil {
		s.awaitOffloadLocked(spaceId)
		s.awaitBuildLocked(spaceId)
	}
	done := make(chan struct{})
	if s.offloading == nil {
		s.offloading = make(map[string]chan struct{})
	}
	s.offloading[spaceId] = done
	if bumpOffload {
		if s.offloadGen == nil {
			s.offloadGen = make(map[string]uint64)
		}
		s.offloadGen[spaceId]++
		if s.offloadActive == nil {
			s.offloadActive = make(map[string]bool)
		}
		s.offloadActive[spaceId] = true
	}
	store := s.deleteSpaceRuntimeLocked(spaceId)
	s.mu.Unlock()

	var endAppClose func()
	if s.app != nil {
		endAppClose = s.app.BeginSpaceClose(spaceId)
	}
	var once sync.Once
	return store, func() {
		once.Do(func() {
			if endAppClose != nil {
				endAppClose()
			}
			s.mu.Lock()
			if bumpOffload {
				delete(s.offloadActive, spaceId)
			}
			if s.offloading[spaceId] == done {
				delete(s.offloading, spaceId)
			}
			close(done)
			s.mu.Unlock()
		})
	}
}

// takeSpaceRuntime forgets spaceId's Store and per-space wiring and
// returns the store for the caller to close. One critical section, so
// a concurrent load sees either everything or nothing. Any offload or
// store build in flight is waited out first.
func (s *Service) takeSpaceRuntime(spaceId string) *spaceobjects.Store {
	s.mu.Lock()
	defer s.mu.Unlock()
	for s.offloading[spaceId] != nil || s.building[spaceId] != nil {
		s.awaitOffloadLocked(spaceId)
		s.awaitBuildLocked(spaceId)
	}
	return s.deleteSpaceRuntimeLocked(spaceId)
}

func (s *Service) deleteSpaceRuntimeLocked(spaceId string) *spaceobjects.Store {
	store := s.stores[spaceId]
	delete(s.stores, spaceId)
	delete(s.allocs, spaceId)
	delete(s.spaceIndexIds, spaceId)
	delete(s.spaceIndexWatchers, spaceId)
	delete(s.oneToOneKeyWatchers, spaceId)
	delete(s.accountMirrors, spaceId)
	delete(s.memberWatchers, spaceId)
	delete(s.aclMirrorWatchers, spaceId)
	// The mux only holds the stopped watchers above; drop it so a
	// reload starts from an empty subscriber list (rewiring re-adds).
	delete(s.aclMuxes, spaceId)
	return store
}

// dropSpaceCollections deletes every any-store collection belonging to
// spaceId from the shared SDK DB. Three name shapes are covered:
//   - space-scoped: `<spaceId>_objects`, `<spaceId>__detached`
//   - per-object datasets: `<objectId>_<dataset>` for every object in
//     the space (object ids enumerated from `<spaceId>_objects` before
//     it is dropped) — this also catches type-owned `<typeId>_shortIds`
//     / `<typeId>_properties`, since types are objects in the space.
//
// The shared `_meta` collection is purged per-row (PurgeSpaceMeta), not
// dropped: it holds other spaces' rows too. Purging is required, not
// hygiene — a space CAN re-materialize (guest rejoin), and a stale
// MaxAddSeq watermark would make the rebuilt controllers skip the whole
// cold-restore replay: synced trees, zero rows. Dropping the space's
// `space:<id>` row also rotates the change-feed generation, so
// consumers full-reindex instead of trusting a renumbered applySeq axis.
// The shared read-state collections are purged per-row for the same
// reason (readstate.PurgeSpace): a surviving row keeps its seeded flag
// and frontier, so a re-materialized space would skip first-sight
// seeding for every object that still has one.
//
// The sweep commits in CHUNKS of offloadDropChunk drops, each its own
// WriteTx, in a fixed order: meta purge FIRST (own chunk), the
// read-state purge (own chunks), then the per-object drops, then
// `<spaceId>_objects` last. It returns the first chunk error (meta or
// read-state purge, failed drop or commit, enumeration), leaving the
// rest of the sweep for the next attempt.
const offloadPendingSuffix = "__offload"

func (s *Service) dropSpaceCollections(ctx context.Context, spaceId string) error {
	s.sweepMu.Lock()
	defer s.sweepMu.Unlock()

	names, err := s.db.GetCollectionNames(ctx)
	if err != nil {
		return err
	}

	objectIds, metaOnlyIds, enumErr := s.spaceObjectIds(ctx, spaceId, names)
	if enumErr != nil {
		offloadLog.Warn("enumerate space objects", zap.String("spaceId", spaceId), zap.Error(enumErr))
		return enumErr
	}

	objectsColl := spaceId + "_" + spaceobjects.SpaceObjectsCollection
	offloadColl := spaceId + offloadPendingSuffix
	spacePrefix := spaceId + "_"
	hasOffloadColl := len(metaOnlyIds) > 0
	toDrop := make([]string, 0, len(names))
	for _, name := range names {
		if name == objectsColl {
			continue
		}
		if name == offloadColl {
			hasOffloadColl = true
			continue
		}
		if strings.HasPrefix(name, spacePrefix) || ownedByObject(name, objectIds) {
			toDrop = append(toDrop, name)
		}
	}

	// Meta dies BEFORE collections, always — same invariant as the
	// startup GC sweep (gc.go): a stale MaxAddSeq watermark outliving
	// its dropped collections makes a re-materialized space skip the
	// cold-restore replay — synced trees, zero rows — while the reverse
	// leak (meta purged, collections still present, then failure)
	// re-flags the owner on the next attempt and converges. Meta-only
	// object ids (such as <P>_payloads) are stashed in <spaceId>__offload
	// in the same tx so a retry after an interrupted sweep still drops
	// their collections before <spaceId>__offload is removed last.
	if pErr := s.purgeMetaChunk(ctx, spaceId, objectIds, metaOnlyIds); pErr != nil {
		return pErr
	}
	if pErr := s.purgeReindexLocalChunk(ctx, spaceId, objectIds); pErr != nil {
		return pErr
	}
	if pErr := s.purgeReadStateChunk(ctx, spaceId); pErr != nil {
		return pErr
	}

	// Chunked commits (see offloadDropChunk). On a ctx that already
	// carries a caller tx, each chunk's WriteTx savepoint-joins it —
	// chunking degrades to savepoints inside that tx and the caller
	// keeps commit/rollback authority. A chunk failure returns
	// immediately: prior chunks are durable, the remaining collections
	// are left for the next attempt.
	for start := 0; start < len(toDrop); start += offloadDropChunk {
		if cErr := s.dropChunk(ctx, toDrop[start:min(start+offloadDropChunk, len(toDrop))]); cErr != nil {
			return cErr
		}
	}

	// `<spaceId>_objects` (and `<spaceId>__offload` when meta-only ids
	// were stashed) are the enumeration sources for the per-object
	// sweep, so they go LAST — only after every prior chunk committed.
	finalDrop := []string{objectsColl}
	if hasOffloadColl {
		finalDrop = append(finalDrop, offloadColl)
	}
	return s.dropChunk(ctx, finalDrop)
}

// offloadDropChunk bounds how many collection drops share one WriteTx.
// Trade-off: any-store has a single global writer, so one tx for the
// whole sweep stalls every local write for the sweep's duration (worst
// caller: the background deletion reconciler offloading a large
// remote-deleted space), while per-drop commits make offload wall-clock
// O(objects). Chunking keeps commits O(objects/N), bounds the
// writer-lock stall to one chunk, persists progress incrementally (a
// failed chunk leaves prior chunks committed for the retry), and caps
// the life of any savepoint orphaned by a failed inner drop to its
// chunk.
const offloadDropChunk = 256

// sweepChunkCommitted, when set, observes every committed sweep chunk
// (n = ops in the chunk); the read-state purge reports once with its
// row total. Test seam.
var sweepChunkCommitted func(n int)

// dropChunk drops one chunk of collections under a single WriteTx.
// A not-found drop is ignored (already gone); any other drop error
// aborts the chunk — the tx rolls back (killing any savepoint the
// failed drop orphaned) and the error propagates, same as a commit
// failure: none of the chunk's drops persisted, the retry redoes them.
func (s *Service) dropChunk(ctx context.Context, names []string) error {
	tx, err := s.db.WriteTx(ctx)
	if err != nil {
		return err
	}
	// No-op after Commit; on an error or panic mid-chunk it rolls the
	// chunk back and releases the write lock.
	defer func() { _ = tx.Rollback() }()
	txCtx := tx.Context()
	for _, name := range names {
		if dErr := s.dropCollection(txCtx, name); dErr != nil {
			return dErr
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if sweepChunkCommitted != nil {
		sweepChunkCommitted(len(names))
	}
	return nil
}

// purgeMetaChunk runs PurgeSpaceMeta in its own chunk tx. A missing
// _meta collection is the already-gone case (nothing ever watermarked);
// any other error is returned — leaving a stale watermark behind is
// exactly the state offload must not commit to.
func (s *Service) purgeMetaChunk(ctx context.Context, spaceId string, objectIds map[string]struct{}, metaOnlyIds []string) error {
	metaColl, err := s.db.OpenCollection(ctx, crdt.MetaCollectionName)
	if err != nil {
		if errors.Is(err, anystore.ErrCollectionNotFound) && !errors.Is(err, anystore.ErrCollectionClosed) {
			return nil
		}
		return err
	}
	tx, err := s.db.WriteTx(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	txCtx := tx.Context()
	if len(metaOnlyIds) > 0 {
		offloadColl, cErr := s.db.Collection(txCtx, spaceId+offloadPendingSuffix)
		if cErr != nil {
			return cErr
		}
		a := &anyenc.Arena{}
		for _, id := range metaOnlyIds {
			doc := a.NewObject()
			doc.Set("id", a.NewString(id))
			if uErr := offloadColl.UpsertOne(txCtx, doc); uErr != nil {
				return uErr
			}
			a.Reset()
		}
	}
	ids := slices.Collect(maps.Keys(objectIds))
	if pErr := crdt.PurgeSpaceMetaExact(txCtx, metaColl, spaceId, ids); pErr != nil {
		return pErr
	}
	if cErr := tx.Commit(); cErr != nil {
		return cErr
	}
	if sweepChunkCommitted != nil {
		sweepChunkCommitted(len(ids) + 1)
	}
	return nil
}

func (s *Service) purgeReindexLocalChunk(ctx context.Context, spaceId string, objectIds map[string]struct{}) error {
	ids := slices.Collect(maps.Keys(objectIds))
	return crdt.PurgeSpaceReindexLocal(ctx, s.db, spaceId, ids)
}

// purgeReadStateChunk removes the space's read-state rows in their own
// bounded transactions (see readstate.PurgeSpace). Any error is
// returned: a stale frontier is state offload must not commit to.
// Reported to the seam once, with the row total, when anything went.
func (s *Service) purgeReadStateChunk(ctx context.Context, spaceId string) error {
	n, err := readstate.PurgeSpace(ctx, s.db, spaceId)
	if err != nil {
		return err
	}
	if n > 0 && sweepChunkCommitted != nil {
		sweepChunkCommitted(n)
	}
	return nil
}

// spaceObjectIds reads the ids of every object belonging exclusively to
// spaceId from `<spaceId>_objects`, `<spaceId>__offload` (prior
// interrupted offload), and `_meta` (`sp == spaceId`, covering
// roster-less derived objects such as `<P>_payloads`), excluding any id
// claimed by another known space's `<otherSpaceId>_objects` roster or
// re-materialized by another space in `_meta`. Every iterator is closed
// before performing nested lookups so single-reader DBs never deadlock.
func (s *Service) spaceObjectIds(ctx context.Context, spaceId string, collectionNames []string) (ids map[string]struct{}, metaOnly []string, err error) {
	otherSpaces := make(map[string]struct{})
	if s.tsp != nil {
		if techId := s.tsp.SpaceId(); techId != "" && techId != spaceId {
			otherSpaces[techId] = struct{}{}
		}
		recs, lErr := s.tsp.List(context.WithoutCancel(ctx))
		if lErr != nil {
			return nil, nil, lErr
		}
		for _, r := range recs {
			if r.Id != "" && r.Id != spaceId && !r.IsDeleted() {
				otherSpaces[r.Id] = struct{}{}
			}
		}
	}
	objectsSuffix := "_" + spaceobjects.SpaceObjectsCollection
	for _, name := range collectionNames {
		if other, ok := strings.CutSuffix(name, objectsSuffix); ok && other != "" && other != spaceId && isSpaceId(other) {
			otherSpaces[other] = struct{}{}
		}
	}

	collectCollIds := func(collName string) ([]string, error) {
		coll, oErr := s.db.OpenCollection(ctx, collName)
		if oErr != nil {
			if errors.Is(oErr, anystore.ErrCollectionNotFound) && !errors.Is(oErr, anystore.ErrCollectionClosed) {
				return nil, nil
			}
			return nil, oErr
		}
		iter, iErr := coll.Find(nil).Iter(ctx)
		if iErr != nil {
			return nil, iErr
		}
		var out []string
		for iter.Next() {
			doc, dErr := iter.Doc()
			if dErr != nil {
				_ = iter.Close()
				return nil, dErr
			}
			if id := doc.Value().GetString("id"); id != "" {
				out = append(out, id)
			}
		}
		iterErr := iter.Err()
		_ = iter.Close()
		return out, iterErr
	}

	rosterIds, err := collectCollIds(spaceId + objectsSuffix)
	if err != nil {
		return nil, nil, err
	}
	journalIds, err := collectCollIds(spaceId + offloadPendingSuffix)
	if err != nil {
		return nil, nil, err
	}
	metaColl, merr := s.db.OpenCollection(ctx, crdt.MetaCollectionName)
	if merr != nil && (!errors.Is(merr, anystore.ErrCollectionNotFound) || errors.Is(merr, anystore.ErrCollectionClosed)) {
		return nil, nil, merr
	}
	var metaIds []string
	if metaColl != nil {
		metaIds, err = crdt.SpaceMetaObjectIds(ctx, metaColl, spaceId)
		if err != nil {
			return nil, nil, err
		}
	}

	otherRosters := newRosterCache(s.db, otherSpaces)
	add := func(id string) (bool, error) {
		if id == "" {
			return false, nil
		}
		claimed, rErr := otherRosters.containsChecked(ctx, id)
		if rErr != nil {
			return false, rErr
		}
		if claimed {
			return false, nil
		}
		if ids == nil {
			ids = make(map[string]struct{})
		}
		_, existed := ids[id]
		ids[id] = struct{}{}
		return !existed, nil
	}

	for _, id := range rosterIds {
		if _, err = add(id); err != nil {
			return nil, nil, err
		}
	}
	for _, id := range journalIds {
		if metaColl != nil {
			doc, fErr := metaColl.FindId(ctx, id)
			if fErr != nil && !errors.Is(fErr, anystore.ErrDocNotFound) {
				return nil, nil, fErr
			}
			if fErr == nil {
				ownerSpace, _ := crdt.MetaOwnership(doc.Value())
				if ownerSpace != spaceId {
					continue
				}
			}
		}
		if _, err = add(id); err != nil {
			return nil, nil, err
		}
	}
	for _, id := range metaIds {
		added, aErr := add(id)
		if aErr != nil {
			return nil, nil, aErr
		}
		if added {
			metaOnly = append(metaOnly, id)
		}
	}
	return ids, metaOnly, nil
}

// dropCollection opens and drops one collection. A not-found is the
// already-gone case: ignored, nil. Any other error is logged and
// returned — best-effort stops at the not-found class; a real failed
// drop swallowed here would leak the collection while the caller
// reports success (see dropChunk / OffloadSpace).
func (s *Service) dropCollection(ctx context.Context, name string) error {
	coll, err := s.db.OpenCollection(ctx, name)
	if err != nil {
		if errors.Is(err, anystore.ErrCollectionNotFound) && !errors.Is(err, anystore.ErrCollectionClosed) {
			return nil
		}
		offloadLog.Warn("open collection for drop", zap.String("coll", name), zap.Error(err))
		return err
	}
	if err := coll.Drop(ctx); err != nil {
		offloadLog.Warn("drop collection", zap.String("coll", name), zap.Error(err))
		return err
	}
	return nil
}

// ownedByObject reports whether a collection name is a per-object
// dataset (`<objectId>_<dataset>`) for one of the space's objects.
func ownedByObject(name string, objectIds map[string]struct{}) bool {
	i := strings.IndexByte(name, '_')
	if i <= 0 {
		return false
	}
	_, ok := objectIds[name[:i]]
	return ok
}
