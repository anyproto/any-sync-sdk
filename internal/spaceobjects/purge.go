package spaceobjects

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/query"
	"github.com/anyproto/any-sync/commonspace/headsync/headstorage"
	"github.com/anyproto/any-sync/commonspace/object/tree/synctree"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"go.uber.org/zap"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/properties"
	"github.com/anyproto/any-sync-sdk/internal/readstate"
	"github.com/anyproto/any-sync-sdk/internal/subscribe"
	"github.com/anyproto/any-sync-sdk/internal/types"
	"github.com/anyproto/any-sync-sdk/space"
)

// DeleteTree reflects an any-sync tree deletion into local state: it
// tombstones the tree in any-sync storage, purges the object's
// materialized state from the SDK DB, and evicts the cached object.
// Wired into the SpaceRegistry's DeleteTree route so the deletion
// manager's per-tree cleanup pass reclaims both any-sync storage and
// our on-disk + in-memory state.
//
// Ordering is deliberate: tree.Delete() runs FIRST, so any-sync marks
// the tree deleted (a permanent, cross-device-authoritative flag) and
// then rejects every further apply to it; the cached Object is then
// flagged deleted (Object.MarkDeleted), so a drained parked change
// cannot apply either — the purge below therefore cannot race a
// concurrent materialization of the same object.
//
// A purge failure is PROPAGATED, not swallowed: any-sync advances the
// tree from Queued to Deleted only after this callback returns success,
// so returning an error keeps it Queued and the deletion loop re-fires
// the callback until the purge commits — the at-least-once self-heal for
// a crash between tree.Delete() and the purge.
//
// Objects.Delete and any-sync's deletion loop both call it for one
// tree. Whichever comes second, finding the tree deleted already, still
// purges, after the first one's purge if it is still running (see
// purgeAndDrop), so a successful call returns after the object's rows
// are gone.
func (s *Store) DeleteTree(ctx context.Context, treeId string) error {
	obj, err := s.Get(ctx, treeId)
	if err != nil {
		if treeDeleted(err) {
			return s.purgeAbsent(ctx, treeId)
		}
		return fmt.Errorf("spaceobjects: load %s: %w", treeId, err)
	}
	tree := obj.Tree()
	if tree == nil {
		obj.MarkDeleted()
		_, err = s.purgeAndDrop(ctx, treeId)
		return err
	}
	if err := tree.Delete(); err != nil && !treeDeleted(err) {
		return fmt.Errorf("spaceobjects: tree.Delete %s: %w", treeId, err)
	}
	// Deleted in any-sync; now the cached Object refuses every write
	// (waiting for an in-flight apply under the tree lock), so a parked
	// change drained between the purge below and the eviction cannot
	// resurrect rows. After tree.Delete, so a failed delete leaves the
	// object unmarked over its live tree.
	obj.MarkDeleted()
	res, err := s.purgeAndDrop(ctx, treeId)
	if err != nil {
		return err
	}
	// A locally aborted, never-materialized, non-derived tree (e.g. a refused
	// Create bootstrap) has no settings-tree deletion record and no _meta row;
	// remove its orphan headstorage entry so selective-mode inspections do not
	// report it as unresolved.
	if !res.materialized {
		if hs, ok, herr := s.headStorage(ctx); herr == nil && ok {
			if entry, gerr := hs.GetEntry(ctx, treeId); gerr == nil &&
				entry.DeletedStatus == headstorage.DeletedStatusNotDeleted &&
				!entry.IsDerived {
				_ = hs.DeleteEntry(ctx, treeId)
			}
		}
	}
	return nil
}

// MarkTreeDeleted is the soft-delete callback any-sync fires when it
// catches a settings-tree deletion for a tree not present in local
// storage (a device that never synced the object, or a re-fired callback
// after tree.Delete() already removed it). Purge any materialized state
// and evict the cache; there is no local tree to tombstone. Like
// DeleteTree, a purge failure is returned so the deletion loop re-fires
// until it commits.
func (s *Store) MarkTreeDeleted(ctx context.Context, treeId string) error {
	return s.purgeAbsent(ctx, treeId)
}

// purgeAbsent purges an object whose tree is not here to tombstone:
// absent from local storage, or deleted already.
func (s *Store) purgeAbsent(ctx context.Context, treeId string) error {
	s.markCachedDeleted(ctx, treeId)
	_, err := s.purgeAndDrop(ctx, treeId)
	return err
}

// purgeAndDrop purges objectId and evicts it, one purge at a time.
// Objects.Delete and the deletion loop both purge each object; the
// second waits for the first one's reclaim, which removes the object's
// shared-dataset rows, so neither returns while those are still
// readable. Its own purge then removes, stamps and reclaims nothing.
func (s *Store) purgeAndDrop(ctx context.Context, objectId string) (purgeResult, error) {
	s.purgeMu.Lock()
	defer s.purgeMu.Unlock()
	res, err := s.purgeObjectResult(ctx, objectId)
	if err != nil {
		return res, err
	}
	if s.gaps != nil {
		s.gaps.Set(objectId, false)
	}
	s.Drop(objectId)
	s.forgetDefinitionRebuild(objectId)
	return res, nil
}

// treeDeleted reports an error that means the object's tree is deleted:
// the cached Object refuses writes (MarkDeleted), the synctree is
// deleted, or head storage records it deleted and refuses to open it.
func treeDeleted(err error) bool {
	return errors.Is(err, synctree.ErrSyncTreeDeleted) ||
		errors.Is(err, spacestorage.ErrTreeStorageAlreadyDeleted) ||
		errors.Is(err, object.ErrDeleted)
}

// markCachedDeleted flags the cached Object for objectId as deleted
// (see Object.MarkDeleted) when one is resident; an absent object has
// nothing to refuse. Never loads.
func (s *Store) markCachedDeleted(ctx context.Context, objectId string) {
	if obj, err := s.resident(ctx, objectId); err == nil && obj != nil {
		obj.MarkDeleted()
	}
}

// purgeObject hard-removes an object's local projection from the SDK
// DB — the shared `objects` row, its read state, and every per-object
// dataset collection (`<objectId>_<dataset>`) — stamps a durable
// deletion marker for the consumer change-index feed, drops its parked
// changes, and notifies live subscribers + the account mirror. Callers
// flag the cached Object deleted first (Object.MarkDeleted), so no apply
// lands after the purge.
//
// The SDK keeps NO local `objects` tombstone: any-sync's head storage is
// the durable, cross-device record that the tree is deleted (set once,
// never cleared, no inbound path resurrects it), so the row simply ceases
// to exist. Instead the object's `_meta` row (deliberately KEPT) is stamped
// del=true with a fresh applySeq, so the deletion surfaces through the
// change-index feed as ObjectChange{Deleted:true} — the consumer's durable
// eviction signal (see PersistDeletionMark). The `_meta` row is kept
// anyway: the applySeq allocator seeds from max(applySeq) over these rows,
// so removing the highest-applySeq row would rewind the allocator.
//
// Atomicity: the `objects` row removal, the read-state purge AND the
// del-stamp commit in ONE WriteTx, mirroring the apply path (record +
// watermark move together). A
// crash before commit persists neither; any-sync keeps the tree Queued
// (it advances Queued->Deleted only after the callback returns success) and
// re-fires on restart. There is no window where the row is gone but the
// deletion unannounced, nor announced but the row still live.
//
// Device-local: no DAG or ACL write; idempotent (a second call with the
// row already gone and the mark set removes, stamps and reclaims nothing
// and fires no event).
//
// Error contract: the correctness-critical steps — removing the shared
// `objects` row and stamping the deletion — RETURN an error on failure so
// the caller propagates it and any-sync re-fires the callback until the
// purge commits (a stale row would surface a deleted object as live; a
// missing stamp would leave it forever in a consumer's index). The
// per-object data-collection drop and the notifications stay best-effort.
func (s *Store) purgeObject(ctx context.Context, objectId string) error {
	_, err := s.purgeObjectResult(ctx, objectId)
	return err
}

func (s *Store) purgeObjectResult(ctx context.Context, objectId string) (purgeResult, error) {
	// A purged object has nothing left to catch up.
	s.gaps.Set(objectId, false)
	s.treeTerminal(objectId)
	coll, err := s.SharedObjects(ctx)
	if err != nil {
		return purgeResult{}, fmt.Errorf("spaceobjects: purge open shared objects %s: %w", objectId, err)
	}
	metaColl, err := s.metaCollection(ctx)
	if err != nil {
		return purgeResult{}, fmt.Errorf("spaceobjects: purge open _meta %s: %w", objectId, err)
	}

	if s.applySeqs != nil {
		if err := s.applySeqs.Seed(ctx); err != nil {
			return purgeResult{}, fmt.Errorf("spaceobjects: purge seed applySeq %s: %w", objectId, err)
		}
	}
	tx, err := s.db.WriteTx(ctx)
	if err != nil {
		return purgeResult{}, fmt.Errorf("spaceobjects: purge tx %s: %w", objectId, err)
	}
	res, perr := s.purgeRowInTx(tx.Context(), coll, metaColl, objectId)
	if perr != nil {
		_ = tx.Rollback()
		return purgeResult{}, perr
	}
	if err := tx.Commit(); err != nil {
		return purgeResult{}, fmt.Errorf("spaceobjects: purge commit %s: %w", objectId, err)
	}

	// Best-effort from here — disk reclaim + notifications, not correctness.
	// A purge that removed and stamped nothing repeats one that ran
	// already (Objects.Delete and the deletion loop both purge each
	// object), so it skips the reclaim and only closes what came up
	// since: subscriptions, parked changes, the skip marker. A reclaim
	// cut short (a crash, a cancelled ctx) leaves collections the next
	// boot's deletion reconcile reclaims (PurgeObjects reclaims every
	// materialized id). The purge hook reads the object's collections,
	// so it runs first.
	// dropObjectCollections sweeps every `<objectId>_*` collection, which
	// includes the per-object history collections; the space-level history
	// leftovers (trace rows, stale-flag row) need their own purge.
	reclaim := (res.removed || res.stamped) && ctx.Err() == nil
	if reclaim {
		s.runPurgeHook(ctx, objectId)
		s.dropObjectCollections(ctx, objectId)
		if kseq := s.purgeKeyedRows(ctx, objectId); res.stamped && kseq > res.seq {
			res.seq = kseq
		}
		s.purgeHistoryRows(ctx, objectId)
	}
	s.unparkObject(ctx, objectId)
	_ = crdt.PurgeObjectReindexLocal(ctx, s.db, objectId)
	_ = s.unmarkSkipped(ctx, objectId)
	// A purged definition serves no captured view: readers and the
	// catalog see its collections gone.
	s.forgetDefinitionRebuild(objectId)
	// A deleted TYPE object must leave the runtime catalog, or its
	// dataset names stay occupied forever (blocking e.g. a bundle
	// reinstall after uninstall). refreshType compiles from the now-
	// dropped defs collection — empty — and removes the entry. Gated
	// on catalog membership so a bulk purge of ordinary objects never
	// pays a rebuild per row.
	if reclaim && s.catalogHasType(objectId) {
		s.refreshType(ctx, objectId)
	}
	if (res.removed || res.stamped) && s.CollectionParent(objectId) != "" {
		s.syncCollectionParentFromRow(ctx, objectId)
	}
	s.fireDeletionEvents(ctx, objectId, res)
	if det, _ := s.detachedIfExists(ctx); det != nil {
		s.drainer.Notify(types.DataVersionPair{TypeId: objectId})
	}
	return res, nil
}

// purgeResult is one object's outcome in a purge transaction.
type purgeResult struct {
	// removed: a live `objects` row was removed.
	removed bool
	// materialized: the object had a live row or a scoped `_meta` row
	// here, so its per-object collections and rows are the caller's to
	// reclaim.
	materialized bool
	// stamped: a deletion mark was written; seq holds the final deletion applySeq after keyed-row reclaim.
	stamped bool
	seq     uint64
}

// purgeRowInTx removes the shared `objects` row for objectId (if present),
// its read state, and stamps its kept `_meta` row as deleted with a fresh
// applySeq — all inside the caller's WriteTx. Stamps when the object was
// materialized in the feed — a live `objects` row (removed) OR a
// base-dataset-only object with a scoped `_meta` row — and the mark is not
// set yet: a second purge (another caller, a re-fired callback, a
// reconcile pass) stamps and announces nothing, yet still reports the
// object materialized so its leftovers are reclaimed. A never-materialized
// id (a delete callback for an object this device never had) stamps
// nothing. The read-state rows go unconditionally: an object tracked on
// this device has them whether or not it has an `objects` row, and a
// surviving row would skip first-sight seeding for a re-materialized id
// (see readstate.PurgeObject).
func (s *Store) purgeRowInTx(txCtx context.Context, coll, metaColl anystore.Collection, objectId string) (res purgeResult, err error) {
	if rerr := readstate.PurgeObject(txCtx, s.db, objectId); rerr != nil {
		return res, fmt.Errorf("spaceobjects: purge read state %s: %w", objectId, rerr)
	}
	if lerr := crdt.PurgeObjectReindexLocalInTx(txCtx, s.db, objectId); lerr != nil {
		return res, fmt.Errorf("spaceobjects: purge reindex local %s: %w", objectId, lerr)
	}
	if s.definitionRebuilding(objectId) {
		if rerr := crdt.RemoveRebuildingDefinition(txCtx, metaColl, s.spaceId, objectId); rerr != nil {
			return res, fmt.Errorf("spaceobjects: purge rebuild listing %s: %w", objectId, rerr)
		}
	}
	if _, ferr := coll.FindId(txCtx, objectId); ferr == nil {
		if derr := coll.DeleteId(txCtx, objectId); derr != nil {
			return res, fmt.Errorf("spaceobjects: purge remove row %s: %w", objectId, derr)
		}
		res.removed = true
	} else if !errors.Is(ferr, anystore.ErrDocNotFound) {
		return res, fmt.Errorf("spaceobjects: purge read row %s: %w", objectId, ferr)
	}

	stamp := res.removed
	res.materialized = res.removed
	if !res.removed {
		exists, deleted, merr := crdt.MetaStatus(txCtx, metaColl, objectId, s.spaceId)
		if merr != nil {
			return res, fmt.Errorf("spaceobjects: purge meta check %s: %w", objectId, merr)
		}
		res.materialized = exists
		stamp = exists && !deleted
	}
	if stamp && s.applySeqs != nil {
		if res.seq, err = s.applySeqs.Next(txCtx); err != nil {
			return res, fmt.Errorf("spaceobjects: purge alloc applySeq %s: %w", objectId, err)
		}
		if err = crdt.PersistDeletionMark(txCtx, metaColl, crdt.DeletionMark{
			ObjectId: objectId,
			SpaceId:  s.spaceId,
			ApplySeq: res.seq,
		}); err != nil {
			return res, fmt.Errorf("spaceobjects: purge stamp del %s: %w", objectId, err)
		}
		res.stamped = true
	}
	return res, nil
}

// eventStoreEpoch returns the space's StoreEpoch, reading or initializing it outside any subscription lock when uncached.
func (s *Store) eventStoreEpoch(ctx context.Context) string {
	if ep := s.CachedStoreEpoch(); ep != "" {
		return ep
	}
	if s.db == nil {
		return ""
	}
	ep, _ := s.Generation(ctx)
	return ep
}

// fireDeletionEvents emits post-purge notifications; subscribers observe Removed before CloseObject(ErrObjectDeleted).
func (s *Store) fireDeletionEvents(ctx context.Context, objectId string, res purgeResult) {
	if s.readState != nil {
		s.readState.EvictCache(objectId)
	}
	s.deletedDefs.Store(objectId, true)
	if res.removed {
		if s.engine != nil {
			s.engine.NotifyDelete(subscribe.DeleteNotice{
				SpaceId:    s.spaceId,
				Dataset:    properties.Dataset,
				ObjectId:   objectId,
				ApplySeq:   res.seq,
				StoreEpoch: s.eventStoreEpoch(ctx),
			})
		}
		if s.rowEvents != nil && s.rowEvents.HasSubscribers() {
			s.rowEvents.Dispatch(RowEvent{ObjectId: objectId, Deleted: true})
		}
	}
	if s.engine != nil {
		s.engine.CloseObject(objectId, space.ErrObjectDeleted)
	}
	if res.stamped && s.changeSubs.HasSubscribers() {
		s.changeSubs.Dispatch(ObjectChange{ObjectId: objectId, ApplySeq: res.seq, Deleted: true})
	}
}

// runPurgeHook fires the registered purge hook, if any.
func (s *Store) runPurgeHook(ctx context.Context, objectId string) {
	if s.purgeHook != nil {
		s.purgeHook(ctx, objectId)
	}
}

// unparkObject drops the purged object's parked changes. Best-effort:
// a row left behind is unparked by the drainer when its replay finds
// the object deleted.
func (s *Store) unparkObject(ctx context.Context, objectId string) {
	if err := s.UnparkObject(ctx, objectId); err != nil {
		storeLog.Warn("purge: parked changes", zap.String("treeId", objectId), zap.Error(err))
	}
}

// PurgeObjects hard-removes the local projection for a batch of objectIds in
// ONE WriteTx (row removal + read-state purge + del-stamp per materialized
// id not marked yet), then reclaims per-object collections listing collection names ONCE,
// drops the cache, and emits one deletion feed entry per stamped id. Used by
// the startup deletion-reconcile to purge many stale rows off the SDK.Open
// path without the O(N x all-collections) cost of per-id purgeObject. Ids
// with neither a live `objects` row nor a scoped `_meta` row (never
// materialized here) skip the collection reclaim; the purge hook, the
// parked-change and subscription cleanup run for every id, since those
// hold state for an object that never had a row (a payloads object whose
// owner was skipped, a subscription waiting for the object). Idempotent.
func (s *Store) PurgeObjects(ctx context.Context, objectIds []string) error {
	if len(objectIds) == 0 {
		return nil
	}
	s.purgeMu.Lock()
	defer s.purgeMu.Unlock()
	// One pass per object: a repeated id would find what its first
	// occurrence removed and stamped, and announce nothing.
	seen := make(map[string]struct{}, len(objectIds))
	unique := objectIds[:0:0]
	for _, id := range objectIds {
		if _, dup := seen[id]; !dup {
			seen[id] = struct{}{}
			unique = append(unique, id)
		}
	}
	objectIds = unique
	coll, err := s.SharedObjects(ctx)
	if err != nil {
		return fmt.Errorf("spaceobjects: batch purge open shared objects: %w", err)
	}
	metaColl, err := s.metaCollection(ctx)
	if err != nil {
		return fmt.Errorf("spaceobjects: batch purge open _meta: %w", err)
	}

	for _, id := range objectIds {
		if s.gaps != nil {
			s.gaps.Set(id, false)
		}
		s.treeTerminal(id)
		s.markCachedDeleted(ctx, id)
	}
	if s.applySeqs != nil {
		if err := s.applySeqs.Seed(ctx); err != nil {
			return fmt.Errorf("spaceobjects: batch purge seed applySeq: %w", err)
		}
	}
	tx, err := s.db.WriteTx(ctx)
	if err != nil {
		return fmt.Errorf("spaceobjects: batch purge tx: %w", err)
	}
	txCtx := tx.Context()
	purged := make(map[string]purgeResult, len(objectIds))
	for _, id := range objectIds {
		res, perr := s.purgeRowInTx(txCtx, coll, metaColl, id)
		if perr != nil {
			_ = tx.Rollback()
			return perr
		}
		purged[id] = res
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("spaceobjects: batch purge commit: %w", err)
	}

	// Best-effort tail — list collection names ONCE for the whole batch,
	// and scan the parked changes ONCE.
	names, nerr := s.db.GetCollectionNames(ctx)
	if nerr != nil {
		storeLog.Warn("batch purge: list collections", zap.Error(nerr))
	}
	parked, perr := s.ParkedObjects(ctx)
	if perr != nil {
		storeLog.Warn("batch purge: list parked changes", zap.Error(perr))
	}
	for _, id := range objectIds {
		p := purged[id]
		materialized := p.materialized
		s.runPurgeHook(ctx, id)
		if materialized {
			if nerr == nil {
				s.dropObjectCollectionsNamed(ctx, id, names)
			}
			if nerr != nil {
				// The batch listing failed — drop per object so the defs
				// collection is gone before the catalog recompile, or the
				// refresh below would re-add the deleted type's names.
				s.dropObjectCollections(ctx, id)
			}
			if kseq := s.purgeKeyedRows(ctx, id); p.stamped && kseq > p.seq {
				p.seq = kseq
			}
			s.purgeHistoryRows(ctx, id)
		}
		if _, ok := parked[id]; ok || perr != nil {
			s.unparkObject(ctx, id)
		}
		s.Drop(id)
		s.forgetDefinitionRebuild(id)
		// See purgeObject: a deleted type object leaves the catalog.
		if materialized && s.catalogHasType(id) {
			s.refreshType(ctx, id)
		}
		if materialized && s.CollectionParent(id) != "" {
			s.syncCollectionParentFromRow(ctx, id)
		}
		purged[id] = p
	}
	ordered := slices.Clone(objectIds)
	slices.SortStableFunc(ordered, func(a, b string) int {
		return cmp.Compare(purged[a].seq, purged[b].seq)
	})
	for _, id := range ordered {
		s.fireDeletionEvents(ctx, id, purged[id])
	}
	_ = crdt.PurgeObjectReindexLocal(ctx, s.db, objectIds...)
	if s.SelectiveMode() {
		// Skip markers exist for ids that never materialized, so sweep
		// the full input list, not just the purged rows.
		for _, id := range objectIds {
			_ = s.unmarkSkipped(ctx, id)
		}
	}
	if len(parked) > 0 || perr != nil {
		s.drainer.Notify(types.DataVersionPair{})
	}
	return nil
}

// keyedPurgeChunk bounds one delete transaction of purgeKeyedRows.
const keyedPurgeChunk = 5000

// keyedDatasets lists the shared datasets of the current catalog,
// sorted.
func (s *Store) keyedDatasets() []string {
	snap := s.catalog.snapshot()
	var names []string
	for name, ds := range snap.byName {
		if ds.Shared {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

// purgeKeyedRows deletes objectId's rows from the per-space collection
// of every shared dataset, tells live queries which rows went, and returns
// the highest applySeq allocated across chunks.
func (s *Store) purgeKeyedRows(ctx context.Context, objectId string) (maxSeq uint64) {
	for _, dataset := range s.purgeDatasets() {
		seq, err := s.deleteKeyedRowsForCtrl(ctx, dataset, objectId, nil)
		if err != nil {
			storeLog.Warn("purge: shared dataset rows",
				zap.String("treeId", objectId), zap.String("dataset", dataset), zap.Error(err))
		}
		if seq > maxSeq {
			maxSeq = seq
		}
	}
	return maxSeq
}

// purgeDatasets lists the shared datasets a purge clears: the
// catalog's, and every one whose collection this store opened — a
// definition removed, or absent while its type object replays, still
// holds the object's rows.
func (s *Store) purgeDatasets() []string {
	names := s.keyedDatasets()
	seen := make(map[string]struct{}, len(names))
	for _, name := range names {
		seen[name] = struct{}{}
	}
	s.mu.Lock()
	for name := range s.keyedColls {
		if _, ok := seen[name]; !ok {
			names = append(names, name)
		}
	}
	s.mu.Unlock()
	slices.Sort(names)
	return names
}

// keyedChunkIds reads the document ids of the next chunk a
// deleteKeyedRows transaction removes.
func keyedChunkIds(ctx context.Context, coll anystore.Collection, rows query.Filter) ([]string, error) {
	iter, err := coll.Find(rows).Limit(keyedPurgeChunk).Iter(ctx)
	if err != nil {
		return nil, err
	}
	defer iter.Close()
	var ids []string
	for iter.Next() {
		doc, err := iter.Doc()
		if err != nil {
			return nil, err
		}
		ids = append(ids, doc.Value().GetString(crdt.IdField))
	}
	return ids, iter.Err()
}

// KeyedCollection returns the per-space collection of the shared
// dataset: every object's records, each under `<objectId>/<recordId>`.
// ok is false when dataset is not a shared dataset of this space.
func (s *Store) KeyedCollection(ctx context.Context, dataset string) (coll anystore.Collection, ok bool, err error) {
	if !s.IsKeyedDataset(dataset) {
		return nil, false, nil
	}
	coll, err = s.keyedCollection(ctx, dataset)
	return coll, err == nil, err
}

// hasAnyKeyedRow reports whether coll holds at least one row matching rows.
func hasAnyKeyedRow(ctx context.Context, coll anystore.Collection, rows query.Filter) (bool, error) {
	iter, err := coll.Find(rows).Limit(1).Iter(ctx)
	if err != nil {
		return false, err
	}
	defer iter.Close()
	has := iter.Next()
	return has, iter.Err()
}

// deleteKeyedRows removes objectId's rows from one shared dataset's
// collection in bounded WriteTx chunks, allocating a per-chunk applySeq in-tx
// and keeping _meta's persisted watermark at or above it.
func (s *Store) deleteKeyedRows(ctx context.Context, dataset, objectId string) error {
	_, err := s.deleteKeyedRowsForCtrl(ctx, dataset, objectId, nil)
	return err
}

// deleteKeyedRowsForCtrl removes objectId's keyed rows in chunks, bumping _meta and optional ctrl watermarks per committed chunk.
func (s *Store) deleteKeyedRowsForCtrl(ctx context.Context, dataset, objectId string, ctrl *crdt.Controller) (maxSeq uint64, err error) {
	coll, err := s.keyedCollection(ctx, dataset)
	if err != nil {
		return 0, err
	}
	filter := crdt.KeyedRows(objectId)
	hasRows, err := hasAnyKeyedRow(ctx, coll, filter)
	if err != nil || !hasRows {
		return 0, err
	}
	var metaColl anystore.Collection
	if s.applySeqs != nil {
		if err = s.applySeqs.Seed(ctx); err != nil {
			return 0, err
		}
		metaColl, err = s.metaCollection(ctx)
		if err != nil {
			return 0, err
		}
	}
	epoch := s.eventStoreEpoch(ctx)
	for {
		tx, err := s.db.WriteTx(ctx)
		if err != nil {
			return maxSeq, err
		}
		txCtx := tx.Context()
		ids, err := keyedChunkIds(txCtx, coll, filter)
		if err != nil {
			_ = tx.Rollback()
			return maxSeq, err
		}
		if len(ids) == 0 {
			_ = tx.Rollback()
			return maxSeq, nil
		}
		res, err := coll.Find(filter).Limit(keyedPurgeChunk).Delete(txCtx)
		if err != nil {
			_ = tx.Rollback()
			return maxSeq, err
		}
		if res.Matched == 0 && res.Modified == 0 {
			_ = tx.Rollback()
			return maxSeq, nil
		}
		var chunkSeq uint64
		if s.applySeqs != nil {
			if chunkSeq, err = s.applySeqs.Next(txCtx); err != nil {
				_ = tx.Rollback()
				return maxSeq, err
			}
			if err = crdt.BumpMetaApplySeq(txCtx, metaColl, crdt.ApplySeqBump{
				ObjectId: objectId,
				SpaceId:  s.spaceId,
				ApplySeq: chunkSeq,
			}); err != nil {
				_ = tx.Rollback()
				return maxSeq, err
			}
		}
		if err := tx.Commit(); err != nil {
			return maxSeq, err
		}
		if chunkSeq > maxSeq {
			maxSeq = chunkSeq
		}
		if chunkSeq > 0 && ctrl != nil {
			ctrl.RaiseMaxApplySeq(chunkSeq)
		}
		if s.engine != nil {
			s.engine.NotifyDelete(subscribe.DeleteNotice{
				SpaceId:    s.spaceId,
				Dataset:    dataset,
				ObjectId:   objectId,
				Ids:        ids,
				ApplySeq:   chunkSeq,
				StoreEpoch: epoch,
			})
		}
		if len(ids) < keyedPurgeChunk {
			return maxSeq, nil
		}
	}
}

// dropObjectCollections drops every `<objectId>_<dataset>` collection
// owned by objectId — mirroring the per-object sweep the space offload
// path performs, scoped to a single object. The id segment is matched
// exactly (up to the first `_`) so an object whose id merely shares a
// prefix is never touched.
func (s *Store) dropObjectCollections(ctx context.Context, objectId string) {
	names, err := s.db.GetCollectionNames(ctx)
	if err != nil {
		storeLog.Warn("purge: list collections", zap.String("treeId", objectId), zap.Error(err))
		return
	}
	s.dropObjectCollectionsNamed(ctx, objectId, names)
}

// dropObjectCollectionsNamed drops every `<objectId>_<dataset>` collection
// found in the pre-listed names slice. The batch purge lists collection
// names once and calls this per id, avoiding an O(N x all-collections)
// re-listing.
func (s *Store) dropObjectCollectionsNamed(ctx context.Context, objectId string, names []string) {
	for _, name := range names {
		i := strings.IndexByte(name, '_')
		if i <= 0 || name[:i] != objectId {
			continue
		}
		if err := s.dropCollectionByName(ctx, name); err != nil {
			storeLog.Warn("purge: drop collection", zap.String("treeId", objectId), zap.Error(err))
		}
	}
}

// dropCollectionByName opens and drops one collection; a collection that
// is already gone is a success. ErrCollectionClosed wraps
// ErrCollectionNotFound, so a closed handle is told apart first: an
// eviction or the twin deletion callback can close the handle between the
// open and the Drop while the collection stays on disk. One reopen
// resolves it: a live handle to drop, or a bare ErrCollectionNotFound when
// the concurrent path reclaimed it.
func (s *Store) dropCollectionByName(ctx context.Context, name string) error {
	for attempt := 0; ; attempt++ {
		coll, err := s.db.OpenCollection(ctx, name)
		if err == nil {
			err = coll.Drop(ctx)
		}
		switch {
		case err == nil:
			return nil
		case errors.Is(err, anystore.ErrCollectionClosed), errors.Is(err, anystore.ErrCollectionClosedDuringOpen):
			if attempt == 0 {
				continue
			}
		case errors.Is(err, anystore.ErrCollectionNotFound):
			return nil
		}
		return fmt.Errorf("spaceobjects: drop collection %s: %w", name, err)
	}
}
