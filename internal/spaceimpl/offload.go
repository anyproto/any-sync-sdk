package spaceimpl

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-sync/app/logger"
	"go.uber.org/zap"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/readstate"
	"github.com/anyproto/any-sync-sdk/internal/spaceobjects"
	"github.com/anyproto/any-sync-sdk/space"
)

var offloadLog = logger.NewNamed("sdk.spaceoffload")

// flushBusyWait bounds an offload's wait for a checkpoint of the SDK db
// that is already running. Var: test seam.
var flushBusyWait = 5 * time.Second

// flushBusyPoll is the pause between two attempts of that wait.
const flushBusyPoll = 10 * time.Millisecond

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
	return s.offload(ctx, spaceId, false)
}

// OffloadDeleted is OffloadSpace for a space whose row was read as
// deleted. The account can join such a space again at any moment, so the
// row is read once more before anything goes: a space that is back stays,
// and so does one whose row cannot be read, for the next attempt.
func (s *Service) OffloadDeleted(ctx context.Context, spaceId string) error {
	return s.offload(ctx, spaceId, true)
}

func (s *Service) offload(ctx context.Context, spaceId string, onlyDeleted bool) error {
	if err := validateSpaceId(spaceId); err != nil {
		return err
	}
	if s.tsp != nil && spaceId == s.tsp.SpaceId() {
		return errors.New("spaceimpl: OffloadSpace: cannot offload the tech space")
	}
	if onlyDeleted {
		// A space that is back keeps its runtime.
		rec, ok, err := s.tsp.Lookup(ctx, spaceId)
		if err != nil {
			return fmt.Errorf("spaceimpl: OffloadDeleted %s: read row: %w", spaceId, err)
		}
		if ok && !rec.IsDeleted() {
			return nil
		}
	}
	// In an exclusive section of the space: its runtime closes and no
	// load or re-add starts until the sweep, the file cleanup, the
	// storage removal and the tech-space cleanup are over. A Store is
	// built only by a load.
	var (
		swept      bool
		offloadErr error
	)
	section := func(sectionCtx context.Context) error {
		keepValues := false
		if onlyDeleted {
			rec, ok, err := s.tsp.Lookup(sectionCtx, spaceId)
			if err != nil {
				return fmt.Errorf("read row: %w", err)
			}
			if ok && !rec.IsDeleted() {
				return nil
			}
			keepValues = ok && rec.Rejoinable() && rec.OwnRole != space.PermissionOwner
		}
		swept = true
		offloadErr = s.offloadSpaceStorage(sectionCtx, spaceId)
		s.dropTechSpaceState(s.cleanupCtx(sectionCtx), spaceId, keepValues)
		return nil
	}
	if err := s.withSpaceClosed(ctx, spaceId, section); err != nil {
		offloadLog.Warn("aborting offload", zap.String("spaceId", spaceId), zap.Error(err))
		return fmt.Errorf("spaceimpl: OffloadSpace %s: %w", spaceId, err)
	}
	if !swept {
		return nil
	}
	return offloadErr
}

// dropTechSpaceState removes what the tech space keeps for an offloaded
// space.
func (s *Service) dropTechSpaceState(ctx context.Context, spaceId string, keepValues bool) {
	if s.tsp == nil {
		return
	}
	// Drop the account-values carrier tree in tech space. A space the
	// account can join again keeps it: dropped, the values come back
	// only after a restart.
	if !keepValues {
		if err := s.tsp.DropAccountValues(ctx, spaceId); err != nil {
			offloadLog.Warn("drop account values", zap.String("spaceId", spaceId), zap.Error(err))
		}
	}
	// Prune this space from the identities directory so spaceIds keeps
	// reflecting live memberships.
	if err := s.tsp.RemoveSpaceFromIdentities(ctx, spaceId); err != nil {
		offloadLog.Warn("prune identities", zap.String("spaceId", spaceId), zap.Error(err))
	}
}

// Evict closes a space's runtime without deleting anything: the
// commonspace, the watchers and the Store. Disk state —
// the any-sync per-space DB and every SDK CRDT collection — stays, so a
// later Get reopens the space from local storage (and any-sync resumes
// syncing it). Idempotent: evicting a space that isn't open closes
// nothing. ctx bounds the wait for the space, not its close.
//
// The tech space is refused — it is the registry Get itself depends on.
func (s *Service) Evict(ctx context.Context, spaceId string) error {
	if err := validateSpaceId(spaceId); err != nil {
		return err
	}
	if s.tsp != nil && spaceId == s.tsp.SpaceId() {
		return errors.New("spaceimpl: Evict: cannot evict the tech space")
	}
	if s.app == nil {
		return nil
	}
	return s.app.EvictSpace(ctx, spaceId)
}

// withSpaceClosed runs fn while spaceId has no runtime and cannot load.
func (s *Service) withSpaceClosed(ctx context.Context, spaceId string, fn func(ctx context.Context) error) error {
	if s.app == nil {
		return fn(ctx)
	}
	return s.app.WithSpaceClosed(ctx, spaceId, fn)
}

// cleanupCtx is ctx for the steps an offload finishes after its caller
// left: detached from ctx's cancellation unless the service closes.
func (s *Service) cleanupCtx(ctx context.Context) context.Context {
	if s.isClosing() {
		return ctx
	}
	return context.WithoutCancel(ctx)
}

// offloadSpaceStorage sweeps the CRDT collections of a space whose
// runtime is closed, prunes its local file store and file jobs, and
// deletes its any-sync DB. The caller holds the space in an exclusive
// section.
func (s *Service) offloadSpaceStorage(ctx context.Context, spaceId string) (offloadErr error) {
	s.spaceOffloaded(spaceId)
	if s.fqueue != nil {
		unblockQueue := s.fqueue.BlockSpace(spaceId)
		defer unblockQueue()
	}
	s.dropGapSet(spaceId)
	if s.app != nil {
		s.app.ForgetParked(spaceId)
		// The space's sync status stops being polled and emitted.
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

	cleanupCtx := s.cleanupCtx(ctx)

	// Remove pending/running file jobs BEFORE DeleteSpace while BlockSpace
	// prevents new dispatches, and preserve the storage DB file as the
	// retry gate when either file cleanup step fails.
	var fileCleanupErr error
	if s.fqueue != nil {
		if err := s.fqueue.RemoveSpace(cleanupCtx, spaceId); err != nil {
			offloadLog.Warn("drop file jobs", zap.String("spaceId", spaceId), zap.Error(err))
			fileCleanupErr = errors.Join(fileCleanupErr, fmt.Errorf("drop file jobs: %w", err))
		}
	}
	if s.fstore != nil && fileCleanupErr == nil {
		if err := s.fstore.DeleteSpace(cleanupCtx, spaceId); err != nil {
			offloadLog.Warn("delete file store", zap.String("spaceId", spaceId), zap.Error(err))
			fileCleanupErr = errors.Join(fileCleanupErr, fmt.Errorf("delete file store: %w", err))
		}
	}
	if offloadErr == nil && fileCleanupErr != nil {
		offloadErr = fmt.Errorf("spaceimpl: OffloadSpace %s: %w", spaceId, fileCleanupErr)
	}

	// Remove the any-sync per-space DB file LAST, only when both the CRDT
	// sweep and file cleanup succeeded: the file is the retry gate.
	if s.app != nil && sweepErr == nil && fileCleanupErr == nil {
		if err := s.deleteSpaceStorage(cleanupCtx, spaceId); err != nil {
			offloadLog.Warn("delete storage", zap.String("spaceId", spaceId), zap.Error(err))
			offloadErr = fmt.Errorf("spaceimpl: OffloadSpace %s: delete storage: %w", spaceId, err)
		}
	}
	return offloadErr
}

// deleteSpaceStorage deletes spaceId's any-sync DB once the swept
// projection is on disk. Projection cursors that outlive the storage
// they were built from would skip the changes a new storage file stores
// under the same add sequences.
func (s *Service) deleteSpaceStorage(ctx context.Context, spaceId string) error {
	if s.db != nil {
		if err := s.flushProjection(ctx); err != nil {
			return fmt.Errorf("flush projection: %w", err)
		}
	}
	return s.app.DeleteSpaceStorage(ctx, spaceId)
}

// flushProjection checkpoints the SDK db. The db runs one checkpoint at a
// time and refuses another with ErrBusy at once, so one that meets a
// different space's offload or the db's own flush is repeated for up to
// flushBusyWait, or until the service closes: the space's storage stays,
// and the next offload repeats the flush.
func (s *Service) flushProjection(ctx context.Context) error {
	deadline := time.Now().Add(flushBusyWait)
	for {
		err := s.db.Flush(ctx, 0, anystore.FlushModeCheckpointFull)
		if !errors.Is(err, anystore.ErrBusy) || time.Now().After(deadline) || s.isClosing() {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w: %w", ctx.Err(), err)
		case <-time.After(flushBusyPoll):
		}
	}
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
	objectIds, metaOnlyIds, enumErr := s.spaceObjectIds(ctx, spaceId)
	if enumErr != nil {
		offloadLog.Warn("enumerate space objects", zap.String("spaceId", spaceId), zap.Error(enumErr))
		return enumErr
	}

	names, err := s.db.GetCollectionNames(ctx)
	if err != nil {
		return err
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
	// derived object ids (e.g. `<P>_payloads`) are persisted into
	// `<spaceId>__offload` in the same tx so a crash after _meta is
	// purged still drops their collections on retry.
	if pErr := s.purgeMetaChunk(ctx, spaceId, objectIds, metaOnlyIds); pErr != nil {
		return pErr
	}
	if pErr := s.purgeReindexLocalChunk(ctx, spaceId, objectIds); pErr != nil {
		return pErr
	}
	if pErr := s.purgeReadStateChunk(ctx, spaceId); pErr != nil {
		return pErr
	}

	for start := 0; start < len(toDrop); start += offloadDropChunk {
		if cErr := s.dropChunk(ctx, toDrop[start:min(start+offloadDropChunk, len(toDrop))]); cErr != nil {
			return cErr
		}
	}

	// `<spaceId>_objects` and `<spaceId>__offload` are the enumeration
	// sources for the per-object sweep, so they go LAST — only when
	// every prior chunk committed.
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
		if errors.Is(err, anystore.ErrCollectionNotFound) {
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
	if pErr := crdt.PurgeSpaceMeta(txCtx, metaColl, spaceId, ids); pErr != nil {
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

// spaceObjectIds reads the ids of every object in the space from
// `<spaceId>_objects`, `<spaceId>__offload` (prior interrupted offload),
// and `_meta` (`sp == spaceId`, covering roster-less derived objects
// such as `<P>_payloads`). Every iterator is closed before follow-up
// reads so single-reader DBs never deadlock.
func (s *Service) spaceObjectIds(ctx context.Context, spaceId string) (ids map[string]struct{}, metaOnly []string, err error) {
	add := func(id string) bool {
		if id == "" {
			return false
		}
		if ids == nil {
			ids = make(map[string]struct{})
		}
		if _, exists := ids[id]; exists {
			return false
		}
		ids[id] = struct{}{}
		return true
	}

	collectCollIds := func(collName string) ([]string, error) {
		coll, oErr := s.db.OpenCollection(ctx, collName)
		if oErr != nil {
			if errors.Is(oErr, anystore.ErrCollectionNotFound) {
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

	rosterIds, err := collectCollIds(spaceId + "_" + spaceobjects.SpaceObjectsCollection)
	if err != nil {
		return nil, nil, err
	}
	for _, id := range rosterIds {
		add(id)
	}

	journalIds, err := collectCollIds(spaceId + offloadPendingSuffix)
	if err != nil {
		return nil, nil, err
	}

	metaColl, merr := s.db.OpenCollection(ctx, crdt.MetaCollectionName)
	if merr != nil && !errors.Is(merr, anystore.ErrCollectionNotFound) {
		return ids, nil, merr
	}
	for _, id := range journalIds {
		if metaColl != nil {
			doc, fErr := metaColl.FindId(ctx, id)
			if fErr != nil && !errors.Is(fErr, anystore.ErrDocNotFound) {
				return ids, nil, fErr
			}
			if fErr == nil {
				if owner := doc.Value().GetString("sp"); owner != "" && owner != spaceId {
					continue
				}
			}
		}
		add(id)
	}
	if metaColl != nil {
		metaIds, sErr := crdt.SpaceMetaObjectIds(ctx, metaColl, spaceId)
		if sErr != nil {
			return ids, nil, sErr
		}
		for _, id := range metaIds {
			if add(id) {
				metaOnly = append(metaOnly, id)
			}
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
		if errors.Is(err, anystore.ErrCollectionNotFound) {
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
