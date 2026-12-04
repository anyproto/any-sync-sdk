package spaceobjects

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"
	"github.com/cheggaaa/mb/v3"
	"go.uber.org/zap"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/schema"
	"github.com/anyproto/any-sync-sdk/space"
)

// Re-index — rebuilding an object's materialized rows from its DAG.
//
// Every apply stamps dataset→handler version onto the object's _meta row.
// A handler whose compiled-in logic changes bumps its HandlerReg.Version;
// the Controller reports the dataset stale at construction
// (crdt/reindex.go) and the load path rebuilds the object before anything
// reads it: wipe the materialized rows, rewind the watermark, and let the
// existing cold restore replay the whole tree through the current
// handlers.
//
// Lazy, per object, on load — not an eager account-wide sweep. The work is
// the cold-restore work, paid on first touch, on a path that opens the
// tree anyway.
//
// applySeq keeps climbing across a rebuild (the allocator seeds past the
// space's high-water mark), so consumer cursors stay valid: a re-applied
// row simply surfaces again as changed. That is why a rebuild does not
// mint a new space Generation — only a wiped sdk.db, which restarts the
// axis at zero, does.
//
// What a replay cannot reproduce is local-scope state: it never entered
// the DAG. Those leaves are captured before the wipe, persisted on the
// object's _meta row in the same upsert as the watermark rewind, and
// re-applied after the replay. A rebuild interrupted anywhere in between
// — a crash, or the sweep cancelled at shutdown mid-replay — resumes on
// the next load: the replay continues from the persisted watermark and
// the leaves come back from the row (crdt.Controller.ReindexPending).
// Account-scope values need no capture — the mirror replays its carrier
// records when the row re-materializes. Read-tracking flags need none
// either: the materializer recomputes them from unread entries and
// self-heals.
// Sweep start delay. Var, not const, so tests don't wait on it.
var reindexSweepStartDelay = 2 * time.Second

// localLeaf is one captured local-scope value; the persisted form lives
// with the controller, which owns the _meta row it rides on.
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
	var leaves []localLeaf
	if ctrl.ReindexPending() {
		leaves = ctrl.ReindexLocalLeaves()
	} else {
		leaves = s.captureLocalLeaves(ctx, objectId, ctrl)
	}
	detColl, derr := s.detachedIfExists(ctx)
	if derr != nil {
		return nil, fmt.Errorf("spaceobjects: reindex check detached %s: %w", objectId, derr)
	}
	var unparkInTx func(context.Context) error
	if detColl != nil {
		unparkInTx = func(txCtx context.Context) error {
			return unparkObjectInColl(txCtx, detColl, objectId)
		}
	}
	if err := ctrl.ResetForReindexWith(ctx, leaves, unparkInTx); err != nil {
		return nil, fmt.Errorf("spaceobjects: reindex rewind %s: %w", objectId, err)
	}
	if err := s.wipeMaterialized(ctx, objectId, ctrl); err != nil {
		return nil, err
	}
	if err := ctrl.MarkReindexWiped(ctx); err != nil {
		return nil, fmt.Errorf("spaceobjects: reindex mark wiped %s: %w", objectId, err)
	}
	return leaves, nil
}

// reindexFinish re-applies the captured local leaves, then stamps the
// current handler versions and clears the in-flight mark. The stamp
// matters for an object whose replay re-applied nothing — without it the
// object would be found stale on every load, rebuilding forever. The
// mark is cleared last: a crash before it costs one redundant restore on
// the next load, never the leaves.
func (s *Store) reindexFinish(ctx context.Context, obj *object.Object, ctrl *crdt.Controller, leaves []localLeaf) {
	s.restoreLocalLeaves(ctx, obj, leaves)
	if err := ctrl.PersistVersions(ctx); err != nil {
		storeLog.Warn("reindex: persist handler versions",
			zap.String("objectId", ctrl.ObjectId()), zap.Error(err))
	}
}

// captureLocalLeaves reads the object's local-scope values. Best-effort:
// a read failure costs those leaves, not the rebuild.
func (s *Store) captureLocalLeaves(ctx context.Context, objectId string, ctrl *crdt.Controller) []localLeaf {
	var out []localLeaf
	for _, dataset := range ctrl.RegisteredDatasets() {
		var err error
		if ctrl.IsShared(dataset) {
			// One row per object in a per-space collection: read this
			// object's row directly, and resolve the dynamic per-property
			// heads through the type registry (the objects dataset carries
			// per-property scopes the schema can't declare).
			coll := ctrl.Collection(ctx, dataset)
			if coll == nil {
				continue // never materialized
			}
			out, err = s.captureSharedRow(ctx, sharedCaptureIn{
				coll:     coll,
				objectId: objectId,
				dataset:  dataset,
				ctrl:     ctrl,
			}, out)
		} else if ctrl.IsKeyed(dataset) {
			fields := ctrl.LocalFields(dataset)
			if len(fields) == 0 {
				continue
			}
			coll := ctrl.Collection(ctx, dataset)
			if coll == nil {
				continue
			}
			n := len(out)
			out, err = captureRecordFields(ctx, recordCaptureIn{
				coll:    coll,
				dataset: dataset,
				fields:  fields,
				rows:    crdt.KeyedRows(objectId),
			}, out)
			for i := n; i < len(out); i++ {
				out[i].RecordId = crdt.KeyedRecordId(objectId, out[i].RecordId)
			}
		} else {
			fields := ctrl.LocalFields(dataset)
			if len(fields) == 0 {
				continue
			}
			// Open via OpenObjectCollection (not ctrl.Collection, which caches a handle the wipe drops).
			coll, oerr := s.OpenObjectCollection(ctx, objectId, dataset)
			if oerr != nil {
				continue
			}
			out, err = captureRecordFields(ctx, recordCaptureIn{
				coll:    coll,
				dataset: dataset,
				fields:  fields,
			}, out)
		}
		if err != nil {
			storeLog.Warn("reindex: capture local values",
				zap.String("objectId", objectId), zap.String("dataset", dataset), zap.Error(err))
		}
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
			out = append(out, localLeaf{Dataset: dataset, RecordId: objectId,
				Path: []string{field}, Value: leaf.MarshalTo(nil)})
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
			out = append(out, localLeaf{Dataset: dataset, RecordId: objectId,
				Path: []string{typeId, p.Id}, Value: leaf.MarshalTo(nil)})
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

// wipeMaterialized removes everything the replay will rebuild: the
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
// NOTE for a type object (objectId == typeId): the sweep drops its
// `properties` / `shortIds` / `datasets` collections, so the space's
// type registry reads empty until the replay finishes. Same window a
// fresh joiner's first materialization has always had, now reachable
// mid-session. Remote changes for the type in that window fail the
// gate's KnownShortId lookup (the collection is gone) and park, draining
// once the replay lands the defs; only local writes see a transient
// type_unknown rejection.
//
// Live subscriptions are not told of the wipe: refills of the object's
// windows are deferred while it rebuilds (Store.Rebuilding) and the
// engine re-reads them when the load ends. The object's keyed rows in a
// shared collection are the exception — a reader across objects holds
// them without having loaded the object, so it is told they left, and
// the replay adds back the ones it rebuilds.
func (s *Store) wipeMaterialized(ctx context.Context, objectId string, ctrl *crdt.Controller) error {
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
	// The object's rows in each shared dataset's per-space collection.
	for _, dataset := range ctrl.RegisteredDatasets() {
		if !ctrl.IsKeyed(dataset) {
			continue
		}
		// Told to live queries: a reader across objects holds these
		// rows without having loaded the object, and the replay re-adds
		// the ones it rebuilds.
		if err := s.deleteKeyedRows(ctx, dataset, objectId); err != nil {
			return fmt.Errorf("spaceobjects: reindex clear %s rows of %s: %w", dataset, objectId, err)
		}
	}
	if err := s.dropObjectCollectionsChecked(ctx, objectId); err != nil {
		return err
	}
	s.purgeHistoryForReindex(ctx, objectId)
	return nil
}

// dropObjectCollectionsChecked drops the object's per-object collections
// and reports whether the sweep could even be enumerated. The drops
// themselves stay best-effort (dropCollectionByName resolves the
// closed-handle races and logs what it cannot); a failed LISTING is the
// case that must not pass for a rebuild, since it silently drops nothing.
func (s *Store) dropObjectCollectionsChecked(ctx context.Context, objectId string) error {
	names, err := s.db.GetCollectionNames(ctx)
	if err != nil {
		return fmt.Errorf("spaceobjects: reindex list collections %s: %w", objectId, err)
	}
	s.dropObjectCollectionsNamed(ctx, objectId, names)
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

// restoreLocalLeaves re-applies captured local values through the normal
// LocalSet route, one change per dataset. Best-effort: a failure costs
// device-local state that no peer can restore, so it is logged loudly and
// never fails the load.
func (s *Store) restoreLocalLeaves(ctx context.Context, obj *object.Object, leaves []localLeaf) {
	if len(leaves) == 0 {
		return
	}
	// dataset → recordId → ops, preserving first-seen record order.
	byDataset := map[string][]crdt.RecordChange{}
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
		}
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
		// DataVersionFor, not the static map: runtime datasets (whose
		// declarations live in the space, not in config) resolve theirs
		// from the owning type's latest shortId, and a local write with
		// an empty DataVersion is refused outright.
		dataVersion, err := s.DataVersionFor(ctx, dataset)
		if err != nil {
			storeLog.Warn("reindex: resolve data version",
				zap.String("objectId", obj.Id()), zap.String("dataset", dataset), zap.Error(err))
			continue
		}
		res, err := obj.LocalSet(ctx, crdt.Change{
			Dataset:     dataset,
			DataVersion: dataVersion,
			Records:     records,
		})
		if err != nil {
			storeLog.Warn("reindex: restore local values",
				zap.String("objectId", obj.Id()), zap.String("dataset", dataset), zap.Error(err))
			continue
		}
		// Per-op refusals don't surface as an error — a path whose scope
		// no longer resolves local, a record the replay didn't recreate.
		// They are device-local values no peer can hand back, so they get
		// a line rather than silence.
		for _, rej := range res.Rejections {
			storeLog.Warn("reindex: local value rejected",
				zap.String("objectId", obj.Id()), zap.String("dataset", dataset),
				zap.String("recordId", rej.RecordId), zap.Error(rej.Err))
		}
	}
}

type reindexTask struct {
	store    *Store
	objectId string
}

// ReindexSweeper runs background stale-object rebuilds sequentially across spaces over an mb queue.
type ReindexSweeper struct {
	queue  *mb.MB[reindexTask]
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	once   sync.Once
}

// NewReindexSweeper constructs a ReindexSweeper; its worker goroutine starts on first use.
func NewReindexSweeper() *ReindexSweeper {
	ctx, cancel := context.WithCancel(context.Background())
	return &ReindexSweeper{
		queue:  mb.New[reindexTask](0),
		ctx:    ctx,
		cancel: cancel,
		done:   make(chan struct{}),
	}
}

// Run starts the sweeper worker goroutine once.
func (w *ReindexSweeper) Run() {
	if w == nil {
		return
	}
	w.once.Do(func() { go w.loop() })
}

func (w *ReindexSweeper) enqueue(task reindexTask) {
	if w == nil {
		return
	}
	w.Run()
	_ = w.queue.Add(w.ctx, task)
}

func (w *ReindexSweeper) loop() {
	defer close(w.done)
	for {
		task, err := w.queue.WaitOne(w.ctx)
		if err != nil {
			return
		}
		if task.store != nil {
			task.store.runSweepTask(task.objectId)
		}
	}
}

// Close stops the sweeper worker and waits for it to exit.
func (w *ReindexSweeper) Close() error {
	if w == nil {
		return nil
	}
	w.once.Do(func() { close(w.done) })
	w.cancel()
	err := w.queue.Close()
	if errors.Is(err, mb.ErrClosed) {
		err = nil
	}
	<-w.done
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
		detColl, derr := s.detachedIfExists(ctx)
		if derr != nil {
			return fmt.Errorf("spaceobjects: reindex check detached %s: %w", objectId, derr)
		}
		var unparkInTx func(context.Context) error
		if detColl != nil {
			unparkInTx = func(txCtx context.Context) error {
				return unparkObjectInColl(txCtx, detColl, objectId)
			}
		}
		err = obj.RetireForRebuild(func() error {
			ctrl := obj.Controller()
			var leaves []localLeaf
			if ctrl.ReindexPending() {
				leaves = ctrl.ReindexLocalLeaves()
			} else {
				leaves = s.captureLocalLeaves(ctx, objectId, ctrl)
			}
			return ctrl.ResetForReindexWith(ctx, leaves, unparkInTx)
		})
		if errors.Is(err, object.ErrClosed) {
			continue
		}
		if errors.Is(err, object.ErrDeleted) {
			return fmt.Errorf("spaceobjects: reindex %s: %w: %w", objectId, space.ErrObjectNotFound, err)
		}
		if err != nil {
			return err
		}
		s.Drop(objectId)
		_, err = s.Get(ctx, objectId)
		return err
	}
	return object.ErrClosed
}

// StartReindexSweep schedules background rebuilds for stale objects in this store via the mb sweeper.
func (s *Store) StartReindexSweep() {
	if s == nil {
		return
	}
	s.sweepMu.Lock()
	if s.sweepStarted || s.sweepClosed {
		s.sweepMu.Unlock()
		return
	}
	s.sweepStarted = true
	if s.sweeper == nil {
		s.sweeper = NewReindexSweeper()
		s.ownsSweeper = true
	}
	s.sweeper.Run()
	ctx, cancel := context.WithCancel(context.Background())
	s.sweepCtx = ctx
	s.sweepCancel = cancel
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
	registered, err := s.handlerVersions()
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
	ids, err := crdt.StaleObjects(ctx, metaColl, s.spaceId, registered)
	if err != nil {
		if ctx.Err() == nil {
			storeLog.Warn("reindex sweep: scan", zap.String("spaceId", s.spaceId), zap.Error(err))
		}
		return
	}
	if len(ids) == 0 {
		return
	}
	storeLog.Info("reindex sweep: rebuilding objects",
		zap.String("spaceId", s.spaceId), zap.Int("objects", len(ids)))
	for _, id := range ids {
		if ctx.Err() != nil {
			return
		}
		s.sweeper.enqueue(reindexTask{store: s, objectId: id})
	}
}

func (s *Store) runSweepTask(objectId string) {
	s.sweepMu.Lock()
	if s.sweepClosed || s.sweepCtx == nil || s.sweepCtx.Err() != nil {
		s.sweepMu.Unlock()
		return
	}
	ctx := s.sweepCtx
	s.sweepActive.Add(1)
	s.sweepMu.Unlock()
	defer s.sweepActive.Done()

	if _, err := s.Get(ctx, objectId); err != nil && ctx.Err() == nil {
		storeLog.Warn("reindex sweep: load object",
			zap.String("objectId", objectId), zap.Error(err))
	}
}

// stopSweep cancels this store's queued/in-flight sweep work and waits for any active load to finish.
func (s *Store) stopSweep() {
	s.sweepMu.Lock()
	s.sweepClosed = true
	cancel := s.sweepCancel
	sweeper := s.sweeper
	owns := s.ownsSweeper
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
	regs, _, err := s.buildRegs()
	if err != nil {
		return nil, err
	}
	out := make(map[string]int, len(regs))
	for _, reg := range regs {
		out[reg.Name] = crdt.NormalizedVersion(reg.Version)
	}
	return out, nil
}
