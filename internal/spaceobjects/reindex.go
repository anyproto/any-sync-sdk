package spaceobjects

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"
	"github.com/anyproto/any-sync/commonspace/headsync/headstorage"
	"github.com/cheggaaa/mb/v3"
	"go.uber.org/zap"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/schema"
	"github.com/anyproto/any-sync-sdk/space"
)

// Re-index — rebuilding an object's materialized rows from its DAG.
//
// Each apply stamps touched dataset→handler versions onto the object's _meta.hv.
// When a handler's compiled-in or configured version changes, the Controller
// reports touched datasets stale at construction (crdt/reindex.go): loadObject
// rebuilds on first touch, and StartReindexSweep drains remaining stale objects
// in the background through the shared SDK-wide mb/v3 ReindexSweeper.
//
// applySeq keeps climbing across a rebuild (the allocator seeds past the
// space's high-water mark), so consumer cursors stay valid: a re-applied
// row simply surfaces again as changed. That is why a rebuild does not
// mint a new space Generation — only a wiped sdk.db, which restarts the
// axis at zero, does.
//
// What a replay cannot reproduce is local-scope state: it never entered
// the DAG. Those leaves are captured before the wipe, persisted in chunked
// _reindex_local rows in the same WriteTx as the watermark rewind, and
// re-applied after the replay. A rebuild interrupted anywhere in between
// — a crash, or the sweep cancelled at shutdown mid-replay — resumes on
// the next load: the replay continues from the persisted watermark and
// the leaves come back from _reindex_local (crdt.Controller.ReindexPending).
// Account-scope values need no capture — the mirror replays its carrier
// records when the row re-materializes. Read-tracking flags need none
// either: the materializer recomputes them from unread entries and
// self-heals.
var reindexSweepStartDelay = 2 * time.Second

// A rebuild the sweep could not finish runs again after
// reindexSweepRetryBase, doubled per failure up to reindexSweepRetryMax.
var (
	reindexSweepRetryBase = time.Second
	reindexSweepRetryMax  = 5 * time.Minute
)

// sweepRetry is the retry state of one object whose rebuild failed.
type sweepRetry struct {
	// timer is the pending run, nil once it fired.
	timer    *time.Timer
	failures int
}

// localLeaf is one captured local-scope value persisted in _reindex_local during a rebuild.
type localLeaf = crdt.LocalLeaf

// reindexPrepare captures local-scope state, rewinds the controller and
// wipes the object's materialized rows. The caller then cold-restores,
// which replays the whole tree, and finally calls reindexFinish.
//
// The rewind and the captured leaves are persisted together before the
// wipe: a crash in between must leave a watermark of zero over missing
// rows, so the next load rebuilds again, and the leaves must outlive the
// rows they came from. The reverse order would strand rows that no
// watermark asks for.
//
// A rebuild that was already in flight (the previous attempt persisted
// its leaves and did not finish) re-uses them instead of capturing: the
// rows are gone or half-rebuilt, so a fresh capture would read nothing.
func (s *Store) reindexPrepare(ctx context.Context, objectId string, ctrl *crdt.Controller, stale []string) ([]localLeaf, error) {
	storeLog.Info("reindex: rebuilding object",
		zap.String("objectId", objectId),
		zap.Strings("datasets", stale))
	leaves, err := s.reindexLeavesForPrepare(ctx, objectId, ctrl)
	if err != nil {
		return nil, err
	}
	// Collections an earlier attempt wiped hold its replay, not a view
	// to freeze.
	replayed := ctrl.ReindexReplayed()
	def, err := s.rewindForReindex(ctx, ctrl, leaves)
	if err != nil {
		return nil, fmt.Errorf("spaceobjects: reindex rewind %s: %w", objectId, err)
	}
	if ls := s.loadOf(objectId); ls != nil {
		ls.trackFromBaseline(ctrl.ReindexBaseline())
	}
	if def.holdsDefs && !replayed {
		if err := s.freezeDefinition(ctx, objectId); err != nil {
			return nil, fmt.Errorf("spaceobjects: reindex %s: %w", objectId, err)
		}
	}
	if err := s.wipeForReindex(ctx, objectId, ctrl); err != nil {
		return nil, err
	}
	return leaves, nil
}

// rewindForReindex persists the rewind of ctrl with its captured leaves
// and, in the same transaction, drops the object's parked changes and
// lists a definition object as rebuilding.
func (s *Store) rewindForReindex(ctx context.Context, ctrl *crdt.Controller, leaves []localLeaf) (def definitionRebuild, err error) {
	objectId := ctrl.ObjectId()
	if def, err = s.definitionRebuildOf(ctx, objectId); err != nil {
		return def, err
	}
	rw, err := s.rewindInTx(ctx, objectId, def)
	if err != nil {
		return def, err
	}
	if err = ctrl.ResetForReindexWith(ctx, leaves, rw); err != nil {
		return def, err
	}
	if def.listed {
		s.setDefinitionRebuilding(objectId)
	}
	if s.gaps != nil {
		s.gaps.Set(objectId, true)
	}
	return def, nil
}

// reindexFinish re-applies captured local leaves, then stamps current handler versions and clears the in-flight rebuild state.
func (s *Store) reindexFinish(ctx context.Context, obj *object.Object, ctrl *crdt.Controller, leaves []localLeaf) error {
	absent, retryable := s.restoreLocalLeaves(ctx, obj, leaves)
	if len(absent) > 0 {
		hasDet, derr := s.hasDetachedForObject(ctx, ctrl.ObjectId())
		if derr != nil {
			storeLog.Warn("reindex: check detached for deferred local values",
				zap.String("objectId", ctrl.ObjectId()), zap.Error(derr))
		} else if !hasDet {
			absent = nil
		}
	}
	deferred := crdt.MergeLocalLeaves(absent, retryable)
	var unlist func(context.Context) error
	if s.definitionRebuilding(ctrl.ObjectId()) {
		metaColl, merr := s.metaCollection(ctx)
		if merr != nil {
			return fmt.Errorf("spaceobjects: reindex persist versions %s: %w", ctrl.ObjectId(), merr)
		}
		unlist = func(txCtx context.Context) error {
			return crdt.RemoveRebuildingDefinition(txCtx, metaColl, s.spaceId, ctrl.ObjectId())
		}
	}
	// The stamp and the end of the rebuild's modes are one step for a
	// change that arrives meanwhile: it waits for the tree lock.
	tree := obj.Tree()
	tree.Lock()
	err := ctrl.PersistVersionsWith(ctx, deferred, unlist)
	if ls := s.loadOf(ctrl.ObjectId()); err == nil && ls != nil {
		ls.rebuildDone()
	}
	tree.Unlock()
	if err != nil {
		if s.gaps != nil {
			s.gaps.Set(ctrl.ObjectId(), true)
		}
		return fmt.Errorf("spaceobjects: reindex persist versions %s: %w", ctrl.ObjectId(), err)
	}
	if unlist != nil || s.CollectionParent(ctrl.ObjectId()) != "" {
		s.syncCollectionParentFromRow(ctx, ctrl.ObjectId())
	}
	s.finishDefinitionRebuild(ctx, ctrl.ObjectId())
	return nil
}

func (s *Store) reindexLeavesForPrepare(ctx context.Context, objectId string, ctrl *crdt.Controller) ([]localLeaf, error) {
	if ctrl.ReindexPending() {
		mat, err := s.captureMaterializedLocalLeaves(ctx, objectId, ctrl)
		if err != nil {
			return nil, err
		}
		return crdt.MergeLocalLeaves(ctrl.ReindexLocalLeaves(), mat), nil
	}
	return s.captureLocalLeaves(ctx, objectId, ctrl)
}

// captureLocalLeaves reads the object's local-scope values and merges any pre-existing deferred leaves from _reindex_local.
func (s *Store) captureLocalLeaves(ctx context.Context, objectId string, ctrl *crdt.Controller) ([]localLeaf, error) {
	var deferred []localLeaf
	if s.db != nil {
		var derr error
		deferred, derr = crdt.ReadReindexLocalLeaves(ctx, s.db, objectId)
		if derr != nil {
			return nil, fmt.Errorf("spaceobjects: reindex read deferred local values %s: %w", objectId, derr)
		}
	}
	out, err := s.captureMaterializedLocalLeaves(ctx, objectId, ctrl)
	if err != nil {
		return nil, err
	}
	deferred = filterSupersededLeaves(ctx, ctrl, deferred)
	return crdt.MergeLocalLeaves(deferred, out), nil
}

func (s *Store) captureMaterializedLocalLeaves(ctx context.Context, objectId string, ctrl *crdt.Controller) ([]localLeaf, error) {
	var out []localLeaf
	for _, dataset := range ctrl.RegisteredDatasets() {
		if ctrl.IsShared(dataset) {
			// One row per object in a per-space collection: read this
			// object's row directly, and resolve the dynamic per-property
			// heads through the type registry (the objects dataset carries
			// per-property scopes the schema can't declare).
			coll, oerr := ctrl.OpenForRead(ctx, dataset)
			if errors.Is(oerr, anystore.ErrCollectionClosed) {
				coll, oerr = ctrl.ReopenCollection(ctx, dataset)
			}
			if oerr != nil {
				return nil, fmt.Errorf("spaceobjects: reindex capture %s/%s: %w", objectId, dataset, oerr)
			}
			if coll == nil {
				continue // never materialized
			}
			n := len(out)
			var err error
			out, err = s.captureSharedRow(ctx, sharedCaptureIn{
				coll:     coll,
				objectId: objectId,
				dataset:  dataset,
				ctrl:     ctrl,
			}, out)
			if errors.Is(err, anystore.ErrCollectionClosed) {
				out = out[:n]
				coll, oerr = ctrl.ReopenCollection(ctx, dataset)
				if oerr != nil {
					return nil, fmt.Errorf("spaceobjects: reindex capture %s/%s: %w", objectId, dataset, oerr)
				}
				if coll == nil {
					continue
				}
				out, err = s.captureSharedRow(ctx, sharedCaptureIn{
					coll:     coll,
					objectId: objectId,
					dataset:  dataset,
					ctrl:     ctrl,
				}, out)
			}
			if err != nil {
				return nil, fmt.Errorf("spaceobjects: reindex capture %s/%s: %w", objectId, dataset, err)
			}
		} else if ctrl.IsKeyed(dataset) {
			fields := ctrl.LocalFields(dataset)
			if len(fields) == 0 {
				continue
			}
			coll, oerr := ctrl.OpenForRead(ctx, dataset)
			if errors.Is(oerr, anystore.ErrCollectionClosed) {
				coll, oerr = ctrl.ReopenCollection(ctx, dataset)
			}
			if oerr != nil {
				return nil, fmt.Errorf("spaceobjects: reindex capture %s/%s: %w", objectId, dataset, oerr)
			}
			if coll == nil {
				continue
			}
			n := len(out)
			var err error
			out, err = captureRecordFields(ctx, recordCaptureIn{
				coll:    coll,
				dataset: dataset,
				fields:  fields,
				rows:    crdt.KeyedRows(objectId),
			}, out)
			if errors.Is(err, anystore.ErrCollectionClosed) {
				out = out[:n]
				coll, oerr = ctrl.ReopenCollection(ctx, dataset)
				if oerr != nil {
					return nil, fmt.Errorf("spaceobjects: reindex capture %s/%s: %w", objectId, dataset, oerr)
				}
				if coll == nil {
					continue
				}
				out, err = captureRecordFields(ctx, recordCaptureIn{
					coll:    coll,
					dataset: dataset,
					fields:  fields,
					rows:    crdt.KeyedRows(objectId),
				}, out)
			}
			if err != nil {
				return nil, fmt.Errorf("spaceobjects: reindex capture %s/%s: %w", objectId, dataset, err)
			}
			for i := n; i < len(out); i++ {
				out[i].RecordId = crdt.KeyedRecordId(objectId, out[i].RecordId)
			}
		} else {
			fields := ctrl.LocalFields(dataset)
			if len(fields) == 0 {
				continue
			}
			// Open via OpenObjectCollection (not ctrl.Collection, which caches a handle the wipe drops).
			hadCached := ctrl.HasCachedCollection(dataset)
			coll, oerr := s.OpenObjectCollection(ctx, objectId, dataset)
			if oerr != nil {
				if errors.Is(oerr, anystore.ErrCollectionNotFound) && !errors.Is(oerr, anystore.ErrCollectionClosed) {
					continue
				}
				return nil, fmt.Errorf("spaceobjects: reindex capture %s/%s: %w", objectId, dataset, oerr)
			}
			n := len(out)
			var err error
			out, err = captureRecordFields(ctx, recordCaptureIn{
				coll:    coll,
				dataset: dataset,
				fields:  fields,
			}, out)
			if !hadCached {
				_ = coll.Close()
			}
			if errors.Is(err, anystore.ErrCollectionClosed) {
				out = out[:n]
				coll, oerr = s.OpenObjectCollection(ctx, objectId, dataset)
				if oerr != nil {
					if errors.Is(oerr, anystore.ErrCollectionNotFound) && !errors.Is(oerr, anystore.ErrCollectionClosed) {
						continue
					}
					return nil, fmt.Errorf("spaceobjects: reindex capture %s/%s: %w", objectId, dataset, oerr)
				}
				out, err = captureRecordFields(ctx, recordCaptureIn{
					coll:    coll,
					dataset: dataset,
					fields:  fields,
				}, out)
				if !hadCached {
					_ = coll.Close()
				}
			}
			if err != nil {
				return nil, fmt.Errorf("spaceobjects: reindex capture %s/%s: %w", objectId, dataset, err)
			}
		}
	}
	return out, nil
}

func filterSupersededLeaves(ctx context.Context, ctrl *crdt.Controller, leaves []localLeaf) []localLeaf {
	if len(leaves) == 0 || ctrl == nil {
		return leaves
	}
	type collEntry struct {
		coll      anystore.Collection
		needClose bool
		checked   bool
	}
	colls := make(map[string]collEntry)
	defer func() {
		for _, ce := range colls {
			if ce.needClose && ce.coll != nil {
				_ = ce.coll.Close()
			}
		}
	}()
	out := make([]localLeaf, 0, len(leaves))
	for _, leaf := range leaves {
		if !ctrl.HasDataset(leaf.Dataset) {
			out = append(out, leaf)
			continue
		}
		ce, seen := colls[leaf.Dataset]
		if !seen {
			hadCached := ctrl.HasCachedCollection(leaf.Dataset)
			coll, cerr := ctrl.PeekCollection(ctx, leaf.Dataset)
			ce = collEntry{
				coll:      coll,
				needClose: cerr == nil && coll != nil && !hadCached,
				checked:   cerr == nil,
			}
			colls[leaf.Dataset] = ce
		}
		if !ce.checked || ce.coll == nil {
			out = append(out, leaf)
			continue
		}
		rowId := ctrl.StoreId(leaf.Dataset, leaf.RecordId)
		if ctrl.IsShared(leaf.Dataset) {
			rowId = ctrl.ObjectId()
		}
		doc, derr := ce.coll.FindId(ctx, rowId)
		if derr != nil {
			out = append(out, leaf)
			continue
		}
		v := doc.Value()
		if v.Get(crdt.DeletedAtField) == nil && crdt.HasExplicitRecordVersion(v, leaf.Path...) {
			curVer := crdt.GetRecordVersion(v, leaf.Path...)
			if leaf.Version == "" || curVer >= crdt.VersionId(leaf.Version) {
				continue
			}
		}
		out = append(out, leaf)
	}
	return out
}

type sharedCaptureIn struct {
	coll     anystore.Collection
	objectId string
	dataset  string
	ctrl     *crdt.Controller
}

// captureSharedRow captures declared and per-property local-scope leaves from the object's shared row.
func (s *Store) captureSharedRow(ctx context.Context, in sharedCaptureIn, out []localLeaf) (leaves []localLeaf, err error) {
	coll, objectId, dataset, ctrl := in.coll, in.objectId, in.dataset, in.ctrl
	doc, err := coll.FindId(ctx, objectId)
	if err != nil {
		if errors.Is(err, anystore.ErrDocNotFound) {
			return out, nil
		}
		return out, err
	}
	v := doc.Value()
	for _, field := range ctrl.LocalFields(dataset) {
		if leaf := v.Get(field); leaf != nil {
			out = append(out, localLeaf{
				Dataset:  dataset,
				RecordId: objectId,
				Path:     []string{field},
				Value:    leaf.MarshalTo(nil),
				Version:  string(crdt.GetRecordVersion(v, field)),
			})
		}
	}
	if s.reg == nil {
		return out, nil
	}
	obj, err := v.Object()
	if err != nil {
		return out, nil
	}
	var typeIds []string
	obj.Visit(func(key []byte, item *anyenc.Value) {
		if item.Type() == anyenc.TypeObject {
			typeIds = append(typeIds, string(key))
		}
	})
	for _, typeId := range typeIds {
		if err = s.finishCutDefinition(ctx, objectId, typeId); err != nil {
			return out, err
		}
		props, ok := s.reg.PropsOf(typeId)
		if !ok {
			continue
		}
		for _, p := range props {
			if p.Scope != schema.ScopeLocal {
				continue
			}
			leaf := v.Get(typeId, p.Id)
			if leaf == nil {
				continue
			}
			out = append(out, localLeaf{
				Dataset:  dataset,
				RecordId: objectId,
				Path:     []string{typeId, p.Id},
				Value:    leaf.MarshalTo(nil),
				Version:  string(crdt.GetRecordVersion(v, typeId, p.Id)),
			})
		}
	}
	return out, nil
}

type recordCaptureIn struct {
	coll    anystore.Collection
	dataset string
	fields  []string
	rows    query.Filter
}

// captureRecordFields captures declared local-scope fields across matching records, marking pure local-only rows for upsert.
func captureRecordFields(ctx context.Context, in recordCaptureIn, out []localLeaf) (leaves []localLeaf, err error) {
	coll, dataset, fields, rows := in.coll, in.dataset, in.fields, in.rows
	for _, field := range fields {
		var filter query.Filter = query.Key{Path: []string{field}, Filter: query.Exists{}}
		if rows != nil {
			filter = query.And{rows, filter}
		}
		iter, err := coll.Find(filter).Iter(ctx)
		if err != nil {
			return out, err
		}
		for iter.Next() {
			doc, derr := iter.Doc()
			if derr != nil {
				_ = iter.Close()
				return out, derr
			}
			v := doc.Value()
			if v.Get(crdt.DeletedAtField) != nil {
				continue
			}
			leaf := v.Get(field)
			if leaf == nil {
				continue
			}
			out = append(out, localLeaf{
				Dataset:  dataset,
				RecordId: string(v.GetStringBytes(crdt.IdField)),
				Path:     []string{field},
				Value:    leaf.MarshalTo(nil),
				Version:  string(crdt.GetRecordVersion(v, field)),
				Upsert:   isLocalOnlyDoc(v, fields),
			})
		}
		err = iter.Err()
		_ = iter.Close()
		if err != nil {
			return out, err
		}
	}
	return out, nil
}

func isLocalOnlyDoc(v *anyenc.Value, localFields []string) bool {
	if v == nil || v.Get(crdt.DeletedAtField) != nil {
		return false
	}
	obj, err := v.Object()
	if err != nil {
		return false
	}
	onlyLocal := true
	obj.Visit(func(kb []byte, _ *anyenc.Value) {
		if !onlyLocal {
			return
		}
		k := string(kb)
		if isSystemDocKey(k) || slices.Contains(localFields, k) {
			return
		}
		onlyLocal = false
	})
	return onlyLocal
}

func isSystemDocKey(k string) bool {
	switch k {
	case crdt.IdField, crdt.VersionsKey, crdt.ApplySeqField, crdt.ObjectIdField:
		return true
	default:
		return false
	}
}

// wipeForReindex removes everything the replay will rebuild: the
// object's row in each shared collection, its per-object dataset
// collections (the `<objectId>_*` sweep, which takes the per-object
// history collection with it), and its space-level history rows.
//
// Deliberately not the deletion path: no `del` stamp, no Removed events.
// The object is being rebuilt, not deleted, and a del stamp is sticky —
// it would evict the object from every consumer index permanently.
//
// Errors abort the rebuild. A half-wiped object replayed on top of rows
// the old handler wrote is exactly the corrupt state this mechanism
// exists to repair, and its versions must NOT be stamped as current —
// the watermark is already rewound, so the next load tries again.
//
// A definition object's `properties` / `shortIds` / `datasets`
// collections go with the sweep. The registry answers from the view
// frozen before the wipe until the replay finishes (defrebuild.go).
//
// The per-object collections drop in one transaction, which also records
// the wipe on ctrl: a failed or interrupted wipe leaves all of them and
// no mark.
//
// Live subscriptions are not told of the wipe: refills of the object's
// windows are deferred while it rebuilds (Store.Rebuilding) and the
// engine re-reads them when the load ends. The object's keyed rows in a
// shared collection are the exception — a reader across objects holds
// them without having loaded the object, so it is told they left, and
// the replay adds back the ones it rebuilds.
func (s *Store) wipeForReindex(ctx context.Context, objectId string, ctrl *crdt.Controller) error {
	// The object's rows in each shared dataset's per-space collection go
	// first: a store that opens on a cut wipe finds a type's datasets
	// through its `objects` row.
	for _, dataset := range ctrl.RegisteredDatasets() {
		if !ctrl.IsKeyed(dataset) {
			continue
		}
		// Told to live queries: a reader across objects holds these
		// rows without having loaded the object, and the replay re-adds
		// the ones it rebuilds.
		if _, err := s.deleteKeyedRowsForCtrl(ctx, dataset, objectId, ctrl); err != nil {
			return fmt.Errorf("spaceobjects: reindex clear %s rows of %s: %w", dataset, objectId, err)
		}
	}
	for _, dataset := range ctrl.RegisteredDatasets() {
		if !ctrl.IsShared(dataset) {
			continue
		}
		coll := ctrl.Collection(ctx, dataset)
		if coll == nil {
			continue
		}
		if err := coll.DeleteId(ctx, objectId); err != nil && !errors.Is(err, anystore.ErrDocNotFound) {
			return fmt.Errorf("spaceobjects: reindex clear %s row %s: %w", dataset, objectId, err)
		}
	}
	s.purgeHistoryForReindex(ctx, objectId)
	return s.dropObjectCollectionsForReindex(ctx, objectId, ctrl)
}

// dropObjectCollectionsForReindex drops registered and deleted-owner
// per-object collections in one transaction, preserving unregistered
// live datasets until their schema arrives, and records the wipe on ctrl
// in that transaction.
func (s *Store) dropObjectCollectionsForReindex(ctx context.Context, objectId string, ctrl *crdt.Controller) error {
	names, err := s.db.GetCollectionNames(ctx)
	if err != nil {
		return fmt.Errorf("spaceobjects: reindex list collections %s: %w", objectId, err)
	}
	// Partitioned before the transaction: the owner check reads other
	// stores.
	prefix := objectId + "_"
	var toDrop, preserved []string
	for _, name := range names {
		if !strings.HasPrefix(name, prefix) {
			continue
		}
		ds := name[len(prefix):]
		if ds == "" {
			continue
		}
		if !strings.HasPrefix(ds, "_") && !ctrl.HasDataset(ds) && !s.isRuntimeDatasetOwnerDeleted(ctx, ds, nil) {
			preserved = append(preserved, ds)
			continue
		}
		toDrop = append(toDrop, name)
	}
	tx, err := s.db.WriteTx(ctx)
	if err != nil {
		return fmt.Errorf("spaceobjects: reindex %s: %w", objectId, err)
	}
	txCtx := tx.Context()
	for _, name := range toDrop {
		if err = s.dropCollectionByName(txCtx, name); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("spaceobjects: reindex %s: %w", objectId, err)
		}
	}
	wiped, err := ctrl.MarkReindexWipedInTx(txCtx, preserved)
	if err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("spaceobjects: reindex mark wiped %s: %w", objectId, err)
	}
	if err = tx.Commit(); err != nil {
		return fmt.Errorf("spaceobjects: reindex %s: %w", objectId, err)
	}
	wiped()
	return nil
}

// purgeHistoryForReindex clears the object's space-level history rows
// (trace rows, the stale-flag row) when the index is open.
//
// Deliberately NOT purgeHistoryRows: that one queues a deferred purge
// when the index is unavailable, and a deferred purge firing later would
// wipe the rows the post-replay backfill has just rebuilt, leaving the
// object unmarked and its history empty. Skipping is the safer failure:
// the per-object history collection went with the `<objectId>_*` sweep
// either way, and the load path marks the object stale after the replay,
// so the backfill rewrites everything the DAG still produces. What can
// survive is a space-level trace row for a record the new handler no
// longer writes — the backfill upserts by changeId and never deletes —
// so /history can list a stale trace until the next full purge.
func (s *Store) purgeHistoryForReindex(ctx context.Context, objectId string) {
	ix := s.historyIx.Load()
	if ix == nil {
		return
	}
	if err := ix.PurgeObject(ctx, objectId); err != nil {
		storeLog.Warn("reindex: history index cleanup",
			zap.String("objectId", objectId), zap.Error(err))
	}
}

// restoreLocalLeaves re-applies captured local values through LocalSet and partitions unapplied leaves into absent-record vs retryable failures.
func (s *Store) restoreLocalLeaves(ctx context.Context, obj *object.Object, leaves []localLeaf) (absent, retryable []localLeaf) {
	return s.restoreLocalLeavesWith(ctx, obj, leaves, obj.LocalSet)
}

func (s *Store) restoreLocalLeavesWith(ctx context.Context, obj *object.Object, leaves []localLeaf, localSet object.LocalSetFn) (absent, retryable []localLeaf) {
	if len(leaves) == 0 {
		return nil, nil
	}
	ctrl := obj.Controller()
	byDataset := map[string][]crdt.RecordChange{}
	byDatasetLeaves := map[string]map[string][]localLeaf{}
	allDatasetLeaves := map[string][]localLeaf{}
	index := map[string]map[string]int{}
	for _, leaf := range leaves {
		val, err := anyenc.Parse(leaf.Value)
		if err != nil {
			storeLog.Warn("reindex: decode captured local value",
				zap.String("dataset", leaf.Dataset), zap.String("recordId", leaf.RecordId), zap.Error(err))
			continue
		}
		op := crdt.Op{Type: crdt.OpSet, Path: leaf.Path, Payload: val}
		recs := index[leaf.Dataset]
		if recs == nil {
			recs = map[string]int{}
			index[leaf.Dataset] = recs
			byDatasetLeaves[leaf.Dataset] = map[string][]localLeaf{}
		}
		byDatasetLeaves[leaf.Dataset][leaf.RecordId] = append(byDatasetLeaves[leaf.Dataset][leaf.RecordId], leaf)
		allDatasetLeaves[leaf.Dataset] = append(allDatasetLeaves[leaf.Dataset], leaf)
		if i, ok := recs[leaf.RecordId]; ok {
			rc := &byDataset[leaf.Dataset][i]
			rc.Ops = append(rc.Ops, op)
			if leaf.Upsert {
				rc.Upsert = true
			}
			continue
		}
		recs[leaf.RecordId] = len(byDataset[leaf.Dataset])
		byDataset[leaf.Dataset] = append(byDataset[leaf.Dataset], crdt.RecordChange{
			Id:     leaf.RecordId,
			Upsert: leaf.Upsert,
			Ops:    []crdt.Op{op},
		})
	}
	for dataset, records := range byDataset {
		if ctrl == nil || !ctrl.HasDataset(dataset) {
			if !s.DatasetRegistered(dataset) && s.isRuntimeDatasetOwnerDeleted(ctx, dataset, nil) {
				continue
			}
			retryable = append(retryable, allDatasetLeaves[dataset]...)
			continue
		}
		res, err := localSet(ctx, crdt.Change{Dataset: dataset, Records: records})
		if err != nil {
			retryable = append(retryable, allDatasetLeaves[dataset]...)
			storeLog.Warn("reindex: restore local values",
				zap.String("objectId", obj.Id()), zap.String("dataset", dataset), zap.Error(err))
			continue
		}
		seenAbsent := map[string]struct{}{}
		for _, rej := range res.Rejections {
			if errors.Is(rej.Err, crdt.ErrStrictSkipAbsent) {
				recId := rej.RecordId
				if rej.RecordIndex >= 0 && rej.RecordIndex < len(records) {
					recId = records[rej.RecordIndex].Id
				}
				if _, dup := seenAbsent[recId]; !dup {
					seenAbsent[recId] = struct{}{}
					absent = append(absent, byDatasetLeaves[dataset][recId]...)
				}
			}
			storeLog.Warn("reindex: local value rejected",
				zap.String("objectId", obj.Id()), zap.String("dataset", dataset),
				zap.String("recordId", rej.RecordId), zap.Error(rej.Err))
		}
	}
	return absent, retryable
}

type reindexTask struct {
	store    *Store
	objectId string
	onDone   func()
	// failed: the object's rebuild just failed and wants another run.
	failed bool
}

type storeSweepQueue struct {
	order     []string
	callbacks map[string][]func()
	activeId  string
	activeCbs []func()
	running   bool
	// activeFailed: the running task reported its rebuild failed.
	activeFailed bool
}

// ReindexSweeper runs background stale-object rebuilds across spaces over an mb queue, serialized per Store.
type ReindexSweeper struct {
	ready   *mb.MB[*Store]
	ctx     context.Context
	cancel  context.CancelFunc
	workers int
	wg      sync.WaitGroup
	once    sync.Once
	mu      sync.Mutex
	stores  map[*Store]*storeSweepQueue
}

func defaultSweepWorkers() int {
	n := runtime.GOMAXPROCS(0)
	if n < 1 {
		return 1
	}
	if n > 4 {
		return 4
	}
	return n
}

// NewReindexSweeper constructs a ReindexSweeper whose worker pool starts on first use.
func NewReindexSweeper() *ReindexSweeper {
	return NewReindexSweeperWithWorkers(defaultSweepWorkers())
}

// NewReindexSweeperWithWorkers constructs a ReindexSweeper with n worker goroutines (clamped to >= 1).
func NewReindexSweeperWithWorkers(n int) *ReindexSweeper {
	if n < 1 {
		n = 1
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &ReindexSweeper{
		ready:   mb.New[*Store](0),
		ctx:     ctx,
		cancel:  cancel,
		workers: n,
		stores:  make(map[*Store]*storeSweepQueue),
	}
}

// Run starts the sweeper worker pool once.
func (w *ReindexSweeper) Run() {
	if w == nil {
		return
	}
	w.once.Do(func() {
		for i := 0; i < w.workers; i++ {
			w.wg.Add(1)
			go w.loop()
		}
	})
}

func (w *ReindexSweeper) enqueue(task reindexTask) bool {
	if w == nil || task.store == nil || task.objectId == "" {
		return false
	}
	w.mu.Lock()
	if w.ctx.Err() != nil {
		w.mu.Unlock()
		return false
	}
	sq := w.stores[task.store]
	if sq == nil {
		sq = &storeSweepQueue{callbacks: make(map[string][]func())}
		w.stores[task.store] = sq
	}
	if sq.activeId == task.objectId {
		if task.onDone != nil {
			sq.activeCbs = append(sq.activeCbs, task.onDone)
		}
		// The running task cannot queue itself: the loop retries it
		// once it returns.
		sq.activeFailed = sq.activeFailed || task.failed
		w.mu.Unlock()
		return true
	}
	if cbs, dup := sq.callbacks[task.objectId]; dup {
		if task.onDone != nil {
			sq.callbacks[task.objectId] = append(cbs, task.onDone)
		}
		w.mu.Unlock()
		return true
	}
	var cbs []func()
	if task.onDone != nil {
		cbs = []func(){task.onDone}
	}
	sq.callbacks[task.objectId] = cbs
	sq.order = append(sq.order, task.objectId)
	needSchedule := !sq.running
	if needSchedule {
		sq.running = true
	}
	w.mu.Unlock()

	w.Run()
	if needSchedule {
		if err := w.ready.Add(w.ctx, task.store); err != nil {
			w.mu.Lock()
			sq.running = false
			delete(w.stores, task.store)
			w.mu.Unlock()
			return false
		}
	}
	return true
}

func (w *ReindexSweeper) loop() {
	defer w.wg.Done()
	for {
		st, err := w.ready.WaitOne(w.ctx)
		if err != nil {
			return
		}
		w.mu.Lock()
		sq := w.stores[st]
		if sq == nil || w.ctx.Err() != nil || len(sq.order) == 0 {
			if sq != nil {
				sq.running = false
				if len(sq.order) == 0 {
					delete(w.stores, st)
				}
			}
			w.mu.Unlock()
			if w.ctx.Err() != nil {
				return
			}
			continue
		}
		objectId := sq.order[0]
		sq.order = sq.order[1:]
		sq.activeId = objectId
		sq.activeCbs = sq.callbacks[objectId]
		delete(sq.callbacks, objectId)
		w.mu.Unlock()

		kick := st.sweepKick()
		st.runSweepTask(w.ctx, objectId)

		w.mu.Lock()
		cbs := sq.activeCbs
		failed := sq.activeFailed
		sq.activeId = ""
		sq.activeCbs = nil
		sq.activeFailed = false
		reschedule := w.ctx.Err() == nil && len(sq.order) > 0
		if !reschedule {
			sq.running = false
			if len(sq.order) == 0 {
				delete(w.stores, st)
			}
		}
		w.mu.Unlock()

		st.sweepTaskEnded(objectId, failed, kick)
		for _, cb := range cbs {
			cb()
		}
		if reschedule {
			if err := w.ready.Add(w.ctx, st); err != nil {
				w.mu.Lock()
				sq.running = false
				w.mu.Unlock()
			}
		}
	}
}

// Close stops the sweeper workers and waits for them to exit.
func (w *ReindexSweeper) Close() error {
	if w == nil {
		return nil
	}
	w.once.Do(func() {})
	w.cancel()
	err := w.ready.Close()
	if errors.Is(err, mb.ErrClosed) {
		err = nil
	}
	w.wg.Wait()
	return err
}

// Reindex forces a whole-object rebuild of objectId from its DAG while preserving local-scope values.
func (s *Store) Reindex(ctx context.Context, objectId string) error {
	if objectId == "" {
		return errors.New("spaceobjects: Reindex: empty objectId")
	}
	for retries := 0; retries <= maxForeignRetries; retries++ {
		obj, err := s.Get(ctx, objectId)
		if err != nil {
			return err
		}
		err = obj.RetireForRebuild(func() error {
			ctrl := obj.Controller()
			leaves, lerr := s.reindexLeavesForPrepare(ctx, objectId, ctrl)
			if lerr != nil {
				return lerr
			}
			_, rerr := s.rewindForReindex(ctx, ctrl, leaves)
			return rerr
		})
		if errors.Is(err, object.ErrClosed) {
			_ = s.cache.RemoveSame(context.Background(), objectId, obj)
			continue
		}
		if errors.Is(err, object.ErrDeleted) {
			return fmt.Errorf("spaceobjects: reindex %s: %w: %w", objectId, space.ErrObjectNotFound, err)
		}
		if err != nil {
			return err
		}
		_ = s.cache.RemoveSame(context.Background(), objectId, obj)
		if _, err = s.Get(ctx, objectId); err != nil {
			if !treeDeleted(err) {
				s.enqueueObjectForSweep(objectId)
			}
			return err
		}
		return nil
	}
	return fmt.Errorf("spaceobjects: reindex %s: concurrent contention retry limit exceeded", objectId)
}

func (s *Store) ensureSweepContextLocked() bool {
	if s.sweepClosed {
		return false
	}
	if s.sweeper == nil {
		s.sweeper = NewReindexSweeper()
		s.ownsSweeper = true
	}
	s.sweeper.Run()
	if s.sweepCtx == nil {
		s.sweepCtx, s.sweepCancel = context.WithCancel(context.Background())
	}
	return true
}

// enqueueObjectForSweep asks the sweep to load objectId again after its
// rebuild failed.
func (s *Store) enqueueObjectForSweep(objectId string) {
	if s == nil || objectId == "" {
		return
	}
	s.sweepMu.Lock()
	if !s.ensureSweepContextLocked() {
		s.sweepMu.Unlock()
		return
	}
	sweeper := s.sweeper
	s.sweepMu.Unlock()
	sweeper.enqueue(reindexTask{store: s, objectId: objectId, failed: true})
}

// sweepTaskEnded settles the retry of a sweep task: a failed rebuild runs
// again after a delay that doubles per failure up to
// reindexSweepRetryMax, a finished one forgets its failures. kick is
// sweepKick at the task's start: a failure that a RetrySweepNow call
// overtook counts as the first.
func (s *Store) sweepTaskEnded(objectId string, failed bool, kick uint64) {
	s.sweepMu.Lock()
	defer s.sweepMu.Unlock()
	retry := s.sweepRetries[objectId]
	if !failed {
		if retry != nil && retry.timer == nil {
			delete(s.sweepRetries, objectId)
		}
		return
	}
	if s.sweepClosed || s.sweepCtx == nil || s.sweepCtx.Err() != nil {
		return
	}
	if retry == nil {
		retry = &sweepRetry{}
		if s.sweepRetries == nil {
			s.sweepRetries = make(map[string]*sweepRetry)
		}
		s.sweepRetries[objectId] = retry
	}
	if retry.timer != nil {
		retry.timer.Stop()
	}
	if kick != s.sweepKicks {
		retry.failures = 0
	}
	delay := min(reindexSweepRetryBase<<min(retry.failures, 16), reindexSweepRetryMax)
	retry.failures++
	ctx := s.sweepCtx
	var timer *time.Timer
	timer = time.AfterFunc(delay, func() {
		s.sweepMu.Lock()
		if retry.timer == timer {
			retry.timer = nil
		}
		s.sweepMu.Unlock()
		if ctx.Err() == nil {
			s.enqueueObjectForSweep(objectId)
		}
	})
	retry.timer = timer
}

func (s *Store) sweepKick() uint64 {
	s.sweepMu.Lock()
	defer s.sweepMu.Unlock()
	return s.sweepKicks
}

// RetrySweepNow forgets the failures of every rebuild of the sweep and
// runs the delayed ones at once: an ACL record may carry the read key a
// rebuild failed on.
func (s *Store) RetrySweepNow() {
	if s == nil {
		return
	}
	s.sweepMu.Lock()
	s.sweepKicks++
	ids := make([]string, 0, len(s.sweepRetries))
	for id, retry := range s.sweepRetries {
		retry.failures = 0
		if retry.timer != nil && retry.timer.Stop() {
			retry.timer = nil
			ids = append(ids, id)
		}
	}
	s.sweepMu.Unlock()
	for _, id := range ids {
		s.enqueueObjectForSweep(id)
	}
}

// markSnapshotRows marks the objects whose tree loads from a snapshot for a
// rebuild, once per space and before any object loads: their rows may come
// from an SDK that can't replay such a tree. An error leaves the pass to
// the next open.
func (s *Store) markSnapshotRows(ctx context.Context) error {
	if s.cs == nil || s.db == nil {
		return nil
	}
	st := s.cs.Storage()
	if st == nil {
		return nil
	}
	coll, err := s.metaCollection(ctx)
	if err != nil {
		return err
	}
	if done, err := crdt.SnapshotRowsMarked(ctx, coll, s.spaceId); err != nil || done {
		return err
	}
	var ids []string
	err = st.HeadStorage().IterateEntries(ctx, headstorage.IterOpts{}, func(e headstorage.HeadsEntry) (bool, error) {
		// A heads-only entry has no common snapshot.
		if e.CommonSnapshot != "" && e.CommonSnapshot != e.Id {
			ids = append(ids, e.Id)
		}
		return true, nil
	})
	if err != nil {
		return err
	}
	return crdt.MarkSnapshotRowsStale(ctx, s.db, s.spaceId, ids)
}

// StartReindexSweep schedules background rebuilds for stale objects in this store via the mb sweeper.
func (s *Store) StartReindexSweep() {
	if s == nil {
		return
	}
	s.sweepMu.Lock()
	if s.sweepStarted || !s.ensureSweepContextLocked() {
		s.sweepMu.Unlock()
		return
	}
	s.sweepStarted = true
	ctx := s.sweepCtx
	delay := reindexSweepStartDelay
	s.sweepActive.Add(1)
	s.sweepMu.Unlock()

	go s.enqueueStaleForSweep(ctx, delay)
}

func (s *Store) enqueueStaleForSweep(ctx context.Context, delay time.Duration) {
	defer s.sweepActive.Done()
	if delay > 0 {
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	} else if ctx.Err() != nil {
		return
	}
	spec, err := s.staleSpec()
	if err != nil {
		storeLog.Warn("reindex sweep: build regs", zap.String("spaceId", s.spaceId), zap.Error(err))
		return
	}
	metaColl, err := s.metaCollection(ctx)
	if err != nil {
		if ctx.Err() == nil {
			storeLog.Warn("reindex sweep: open _meta", zap.String("spaceId", s.spaceId), zap.Error(err))
		}
		return
	}
	ids, err := crdt.StaleObjectsWithSpec(ctx, metaColl, s.spaceId, spec)
	if err != nil {
		if ctx.Err() == nil {
			storeLog.Warn("reindex sweep: scan", zap.String("spaceId", s.spaceId), zap.Error(err))
		}
		return
	}
	if len(ids) == 0 {
		return
	}
	ids = s.orderDefinitionsFirst(ctx, ids)
	total := len(ids)
	storeLog.Info("reindex sweep: rebuilding objects",
		zap.String("spaceId", s.spaceId), zap.Int("objects", total))
	var remaining atomic.Int64
	remaining.Store(int64(total))
	sweeper := s.sweeper
	onDone := func() {
		if remaining.Add(-1) == 0 && ctx.Err() == nil && sweeper.ctx.Err() == nil {
			storeLog.Info("reindex sweep: done",
				zap.String("spaceId", s.spaceId), zap.Int("objects", total))
		}
	}
	for _, id := range ids {
		if ctx.Err() != nil {
			return
		}
		if !sweeper.enqueue(reindexTask{store: s, objectId: id, onDone: onDone}) {
			return
		}
	}
}

func (s *Store) orderDefinitionsFirst(ctx context.Context, ids []string) []string {
	if len(ids) <= 1 {
		return ids
	}
	defs := make(map[string]struct{})
	if s.bundleIndexId != "" {
		defs[s.bundleIndexId] = struct{}{}
	}
	// A definition cut mid-rebuild has neither a row nor a catalog entry.
	for _, id := range s.rebuildingDefinitions() {
		defs[id] = struct{}{}
	}
	for typeId := range s.catalog.snapshot().byType {
		defs[typeId] = struct{}{}
	}
	if s.db != nil {
		coll, err := s.db.OpenCollection(ctx, s.spaceId+"_"+SpaceObjectsCollection)
		if err != nil {
			if !errors.Is(err, anystore.ErrCollectionNotFound) && ctx.Err() == nil {
				storeLog.Warn("reindex sweep: open objects collection",
					zap.String("spaceId", s.spaceId), zap.Error(err))
			}
		} else if coll != nil {
			collectMatchingIds(ctx, coll, LiveTypeRowsFilter, defs)
			collectMatchingIds(ctx, coll, LiveCollectionRowsFilter, defs)
		}
	}
	if len(defs) == 0 {
		return ids
	}
	first := make([]string, 0, len(defs))
	rest := make([]string, 0, len(ids))
	for _, id := range ids {
		if _, isDef := defs[id]; isDef {
			first = append(first, id)
		} else {
			rest = append(rest, id)
		}
	}
	if len(first) == 0 {
		return ids
	}
	return append(first, rest...)
}

func collectMatchingIds(ctx context.Context, coll anystore.Collection, filter query.Filter, dst map[string]struct{}) {
	iter, err := coll.Find(filter).Iter(ctx)
	if err != nil {
		if ctx.Err() == nil {
			storeLog.Warn("reindex sweep: scan definitions", zap.Error(err))
		}
		return
	}
	defer iter.Close()
	for iter.Next() {
		doc, derr := iter.Doc()
		if derr != nil {
			if ctx.Err() == nil {
				storeLog.Warn("reindex sweep: read definition doc", zap.Error(derr))
			}
			return
		}
		if id := doc.Value().GetString(crdt.IdField); id != "" {
			dst[id] = struct{}{}
		}
	}
	if ierr := iter.Err(); ierr != nil && ctx.Err() == nil {
		storeLog.Warn("reindex sweep: iterate definitions", zap.Error(ierr))
	}
}

func mergeCancelCtx(a, b context.Context) (context.Context, context.CancelFunc) {
	if b == nil {
		return context.WithCancel(a)
	}
	ctx, cancel := context.WithCancel(a)
	stop := context.AfterFunc(b, cancel)
	return ctx, func() {
		stop()
		cancel()
	}
}

func (s *Store) runSweepTask(sweeperCtx context.Context, objectId string) {
	s.sweepMu.Lock()
	if s.sweepClosed || s.sweepCtx == nil || s.sweepCtx.Err() != nil || (sweeperCtx != nil && sweeperCtx.Err() != nil) {
		s.sweepMu.Unlock()
		return
	}
	storeCtx := s.sweepCtx
	s.sweepActive.Add(1)
	s.sweepMu.Unlock()
	defer s.sweepActive.Done()

	ctx, cancel := mergeCancelCtx(storeCtx, sweeperCtx)
	defer cancel()

	if obj, err := s.resident(ctx, objectId); err != nil || obj != nil {
		return
	}
	if _, err := s.Get(ctx, objectId); err != nil {
		if ctx.Err() == nil && !treeDeleted(err) {
			storeLog.Warn("reindex sweep: load object",
				zap.String("objectId", objectId), zap.Error(err))
			// A definition's rebuild in flight is tried again wherever
			// its load failed.
			if s.definitionRebuilding(objectId) {
				s.enqueueObjectForSweep(objectId)
			}
		}
		return
	}
	s.Release(objectId)
}

// stopSweep leaves a load the sweep started running; closeCache waits
// for it.
func (s *Store) stopSweep() {
	s.sweepMu.Lock()
	s.sweepClosed = true
	cancel := s.sweepCancel
	sweeper := s.sweeper
	owns := s.ownsSweeper
	for _, retry := range s.sweepRetries {
		if retry.timer != nil {
			retry.timer.Stop()
		}
	}
	clear(s.sweepRetries)
	s.sweepMu.Unlock()

	if cancel != nil {
		cancel()
	}
	s.sweepActive.Wait()
	if owns && sweeper != nil {
		_ = sweeper.Close()
	}
}

// handlerVersions is the dataset→handler version map the stale check
// compares against, normalized the same way registerHandler normalizes
// it — one owner for the "zero means 1" rule, so the sweep and the lazy
// path can never disagree about which objects are stale.
func (s *Store) handlerVersions() (map[string]int, error) {
	spec, err := s.staleSpec()
	if err != nil {
		return nil, err
	}
	return spec.HandlerVersions, nil
}

func (s *Store) staleSpec() (crdt.StaleSpec, error) {
	regs, _, err := s.buildRegs()
	if err != nil {
		return crdt.StaleSpec{}, err
	}
	registered := make(map[string]int, len(regs))
	formatVers := make(map[string]int, len(regs))
	for _, reg := range regs {
		registered[reg.Name] = crdt.NormalizedVersion(reg.Version)
		formatVers[reg.Name] = crdt.NormalizedVersion(reg.FormatVersion)
	}
	return crdt.StaleSpec{
		HandlerVersions: registered,
		FormatVersions:  formatVers,
		ProtoVersion:    crdt.SupportedProtoVersion,
	}, nil
}
