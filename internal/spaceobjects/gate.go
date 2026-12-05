package spaceobjects

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/anyproto/any-store/v2/anyenc"
	"go.uber.org/zap"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/properties"
	"github.com/anyproto/any-sync-sdk/internal/subscribe"
	"github.com/anyproto/any-sync-sdk/internal/types"
	"github.com/anyproto/any-sync-sdk/internal/types/spaceindex"
	typetype "github.com/anyproto/any-sync-sdk/internal/types/type"
)

// gateFor returns the apply-time DataVersion gate for objectId. The
// gate parses the change's DataVersion, asks the registry whether
// each (typeId, shortId) is known, and parks the change when any is
// missing. The legacy hardcoded handler-version strings (e.g.
// "systemPropertyHandler-v1") parse-fail and are treated as
// unconstrained — the gate lets them through.
//
// The gate also parks a change whose DATASET this controller has no
// handler for (spec §8.2 persist-but-skip): either the schema hasn't
// arrived yet (dataset unknown everywhere) or it arrived after this
// controller was built (stale reg set). Both drain the same way — the
// defs apply refreshes the catalog and notifies the drainer, which
// evicts the stale controller before replay. Without the park, one
// unknown-dataset change would stall the object's replay at its
// AddSeq. Cost on the accept path: one immutable-map lookup + one
// atomic snapshot load.
func (s *Store) gateFor(objectId string, ctrl *crdt.Controller) object.ApplyGate {
	return func(ctx context.Context, ch *crdt.Change, raw []byte) (object.GateVerdict, error) {
		var missing []types.DataVersionPair
		pairs, perr := types.ParseDataVersion(ch.DataVersion)
		if perr == nil {
			for _, p := range pairs {
				known, kerr := s.definitionSatisfied(ctx, p)
				if kerr != nil {
					if ctx.Err() != nil {
						return object.GateVerdict{}, fmt.Errorf("gate: KnownShortId %s/%s: %w", p.TypeId, p.ShortId, kerr)
					}
					storeLog.Warn("gate: definition lookup failed; change parked",
						zap.String("objectId", objectId), zap.String("typeId", p.TypeId),
						zap.String("shortId", p.ShortId), zap.Error(kerr))
					known = false
				}
				if !known {
					missing = append(missing, p)
				}
			}
		}
		staleDataset := s.controllerStaleFor(ctrl, ch.Dataset)
		if len(missing) == 0 && staleDataset && !s.DatasetRegistered(ch.Dataset) && s.isRuntimeDatasetOwnerDeleted(ctx, ch.Dataset, pairs) {
			detColl, derr := s.detachedIfExists(ctx)
			if derr != nil {
				return object.GateVerdict{}, fmt.Errorf("gate: check detached: %w", derr)
			}
			var beforeTx func(context.Context) error
			if detColl != nil && ch.ChangeId != "" {
				changeId := ch.ChangeId
				beforeTx = func(txCtx context.Context) error {
					return unparkInColl(txCtx, detColl, changeId)
				}
			}
			return object.GateVerdict{
				Skip:          true,
				BeforeApplyTx: beforeTx,
			}, nil
		}
		if len(missing) == 0 && !staleDataset {
			detColl, derr := s.detachedIfExists(ctx)
			if derr != nil {
				return object.GateVerdict{}, fmt.Errorf("gate: check detached: %w", derr)
			}
			if detColl == nil || ch.ChangeId == "" {
				return object.GateVerdict{}, nil
			}
			changeId := ch.ChangeId
			return object.GateVerdict{
				BeforeApplyTx: func(txCtx context.Context) error {
					return unparkInColl(txCtx, detColl, changeId)
				},
			}, nil
		}
		detColl, derr := s.Detached(ctx)
		if derr != nil {
			return object.GateVerdict{}, fmt.Errorf("gate: open detached: %w", derr)
		}
		row := DetachedRow{
			ChangeId:  ch.ChangeId,
			SpaceId:   ch.SpaceId,
			ObjectId:  objectId,
			AddSeq:    ch.AddSeq,
			OrderId:   string(ch.VersionId),
			Timestamp: ch.Timestamp,
			Payload:   append([]byte(nil), raw...),
			Pending:   missing,
			Dataset:   ch.Dataset,
		}
		return object.GateVerdict{
			Park: true,
			ParkInTx: func(txCtx context.Context) error {
				return parkInColl(txCtx, detColl, row)
			},
			OnParked: func(ctx context.Context) {
				s.notifyAfterPark(ctx, row)
			},
		}, nil
	}
}

func (s *Store) parkGated(ctx context.Context, row DetachedRow) error {
	if err := s.Park(ctx, row); err != nil {
		return err
	}
	s.notifyAfterPark(ctx, row)
	return nil
}

func (s *Store) notifyAfterPark(ctx context.Context, row DetachedRow) {
	if s.parkedHook != nil {
		s.parkedHook()
	}
	ctx = context.WithoutCancel(ctx)
	for _, p := range row.Pending {
		if known, err := s.definitionSatisfied(ctx, p); err != nil || !known {
			return
		}
	}
	s.drainer.Notify(types.DataVersionPair{})
}

// afterApplyFor is the post-apply hook. Two independent fan-outs
// run off every successful change:
//
//  1. engine.OnApply — gated by HasSubscribers (single atomic load),
//     so the cold-restore path stays free when nobody is listening.
//     Routes to windowed Query.Subscribe consumers.
//
//  2. drainer.Notify — only fires for typetype.PropertyHandler
//     writes (those land shortIds and may unblock parked changes).
//     Decoupled from the apply lock to avoid the o.mu re-entry
//     deadlock that synchronous Drain previously hit.
//
// applySeqOf extracts the apply sequence the controller allocated for
// this change. ApplyChangeWithResult takes the Change by value, so the
// allocation only travels back through the result.
func applySeqOf(res *crdt.ApplyResult) uint64 {
	if res == nil {
		return 0
	}
	return res.ApplySeq
}

func (s *Store) afterApplyFor() object.AfterApply {
	return func(ctx context.Context, obj *object.Object, ch *crdt.Change, res *crdt.ApplyResult) {
		if ch == nil {
			return
		}
		if s.hasLoadFlag(ch.ObjectId, loadFlagStaleInTx) {
			if v, ok := s.loads.Load(ch.ObjectId); ok {
				ls := v.(*loadState)
				ls.clearFlags(loadFlagStaleInTx)
				ls.addFlags(loadFlagMarkedStale)
			}
		}
		// Resolve record ids once — both the event build (for the
		// $set/$unset projection) and the drainer (for shortId-keyed
		// wakeups) want them. Resolution can fail on malformed input;
		// when it does we still feed the drainer a generic wakeup to
		// avoid stuck parked changes.
		ids, idsErr := crdt.ResolveRecordIds(*ch)
		if idsErr == nil {
			// Events carry the id a record is stored and read under.
			obj.Controller().StoreIds(ch.Dataset, ids)
		}

		if s.engine != nil && s.engine.HasSubscribers() {
			rowIds, postValue := s.postValueFor(ctx, obj, ch, ids)
			var (
				derivedOps [][]crdt.Op
				rejections []crdt.OpRejection
			)
			if res != nil {
				derivedOps, rejections = res.DerivedOps, res.Rejections
			}
			ev := subscribe.BuildEvent(ch, rowIds, derivedOps, rejections, postValue)
			if obj != nil {
				// A refill reads through the object the apply ran on.
				ev.Source = obj
			}
			s.engine.OnApply(ev, postValue)
			if res != nil && len(res.ObjectStamps) > 0 && obj != nil {
				s.dispatchObjectStamps(ctx, stampDispatch{
					ctrl:      obj.Controller(),
					replaying: obj.Replaying(),
					source:    obj,
					ch:        ch,
					stamps:    res.ObjectStamps,
				})
			}
		}

		// Change-index feed: one notification per applied change across
		// every dataset (base content, properties, type defs). Gated on
		// hasSubscribers so the cold-restore / catch-up path stays free
		// when no indexer is attached.
		if s.changeSubs.HasSubscribers() {
			s.changeSubs.Dispatch(ObjectChange{ObjectId: ch.ObjectId, ApplySeq: applySeqOf(res)})
		}

		// Read-state ping: the apply hook already recorded any unread
		// entry inside the committed tx; this fires the best-effort
		// subscriber notification. Over-notifies (an apply whose
		// classification changed nothing still pings) — consumers pull
		// ChangedSince and see an empty diff.
		if s.readState != nil && s.readTrackingFor(ch.Dataset) != nil && ch.IsSynced() {
			s.readState.NotifyState(ch.ObjectId, applySeqOf(res))
		}

		// Row lifecycle events for the objects collection: creation is
		// detected via the synthetic _ver.id derived op the apply path
		// emits exactly once per record; deletion via a delete op in the
		// change. Both key the account mirror's replay/GC.
		if ch.Dataset == properties.Dataset && s.rowEvents.HasSubscribers() {
			for i, rc := range ch.Records {
				rid := ch.ObjectId // shared collection: row id = objectId
				if hasDeleteOp(rc.Ops) {
					s.rowEvents.Dispatch(RowEvent{ObjectId: rid, Deleted: true})
					continue
				}
				if res != nil && i < len(res.DerivedOps) && hasCreationMarker(res.DerivedOps[i]) {
					s.rowEvents.Dispatch(RowEvent{ObjectId: rid, Deleted: false})
				}
			}
		}

		if len(s.datasetVersions) > 0 {
			if ch.Dataset == properties.Dataset && s.catalogHasType(ch.ObjectId) {
				s.refreshType(ctx, ch.ObjectId)
			} else if ch.Dataset == spaceindex.BundlesDataset && ch.ObjectId == s.bundleIndexId {
				s.refreshBundleCatalog(ctx)
			}
		}
		if ch.Dataset != typetype.DatasetPropertyDefs && ch.Dataset != typetype.DatasetDefs {
			return
		}
		// Dataset-defs applies refresh the runtime catalog BEFORE the
		// drainer wakes, so Drain sees the new snapshot when it decides
		// which parked rows are replayable.
		if ch.Dataset == typetype.DatasetDefs {
			if obj != nil && obj.Replaying() {
				// The catalog passes through every replayed state:
				// index the type's shared datasets once it settles.
				s.holdIndexSync(ch.ObjectId)
			}
			s.refreshType(ctx, ch.ObjectId)
		}
		if idsErr != nil {
			s.drainer.Notify(types.DataVersionPair{TypeId: ch.ObjectId})
			return
		}
		for _, id := range ids {
			s.drainer.Notify(types.DataVersionPair{TypeId: ch.ObjectId, ShortId: id})
		}
	}
}

// pendingStamps is one object's coalesced stamp work for the current
// replay batch: the last landed stamps (their datasets/rows/paths) and
// the VersionId of the last change that landed one.
type pendingStamps struct {
	versionId crdt.VersionId
	stamps    []crdt.ObjectStamp
}

type stampDispatch struct {
	ctrl      *crdt.Controller
	replaying bool
	source    any
	ch        *crdt.Change
	stamps    []crdt.ObjectStamp
}

type stampEvent struct {
	source    any
	spaceId   string
	objectId  string
	versionId crdt.VersionId
	stamp     crdt.ObjectStamp
}

// dispatchObjectStamps emits shared-row stamps immediately on single writes, or coalesces them during replay batches.
func (s *Store) dispatchObjectStamps(ctx context.Context, d stampDispatch) {
	if len(d.stamps) == 0 || d.ctrl == nil {
		return
	}
	if d.replaying {
		s.stampPending.Store(d.ch.ObjectId, pendingStamps{versionId: d.ch.VersionId, stamps: d.stamps})
		return
	}
	for _, st := range d.stamps {
		s.emitObjectStamp(ctx, d.ctrl, stampEvent{
			source:    d.source,
			spaceId:   d.ch.SpaceId,
			objectId:  d.ch.ObjectId,
			versionId: d.ch.VersionId,
			stamp:     st,
		})
	}
}

// flushObjectStamps emits coalesced replay stamps as one update event per shared row with post-batch values.
func (s *Store) flushObjectStamps(ctx context.Context, ctrl *crdt.Controller, source any, objectId string) {
	v, ok := s.stampPending.LoadAndDelete(objectId)
	if !ok || ctrl == nil || s.engine == nil || !s.engine.HasSubscribers() {
		return
	}
	pending := v.(pendingStamps)
	for _, st := range pending.stamps {
		row, err := ctrl.Lookup(ctx, st.Dataset, st.RowId)
		if err != nil {
			s.emitObjectStampWith(stampEvent{
				source:    source,
				spaceId:   s.spaceId,
				objectId:  objectId,
				versionId: pending.versionId,
				stamp:     st,
			}, func(int) (*anyenc.Value, error) { return nil, err })
			continue
		}
		if row == nil {
			continue
		}
		ops := make([]crdt.Op, 0, len(st.Ops))
		for _, op := range st.Ops {
			if len(op.Path) == 0 {
				continue
			}
			if val := row.Get(op.Path...); val != nil {
				ops = append(ops, crdt.Op{Type: crdt.OpSet, Path: op.Path, Payload: val})
			}
		}
		if len(ops) == 0 {
			continue
		}
		s.emitObjectStamp(ctx, ctrl, stampEvent{
			source:    source,
			spaceId:   s.spaceId,
			objectId:  objectId,
			versionId: pending.versionId,
			stamp:     crdt.ObjectStamp{Dataset: st.Dataset, RowId: st.RowId, Ops: ops},
		})
	}
}

// emitObjectStamp feeds the subscription engine one synthetic update carrying ev.stamp.
func (s *Store) emitObjectStamp(ctx context.Context, ctrl *crdt.Controller, ev stampEvent) {
	s.emitObjectStampWith(ev, func(i int) (*anyenc.Value, error) {
		if i != 0 {
			return nil, nil
		}
		return ctrl.Lookup(ctx, ev.stamp.Dataset, ev.stamp.RowId)
	})
}

// emitObjectStampWith feeds the subscription engine one synthetic update with a caller-supplied postValue lookup.
func (s *Store) emitObjectStampWith(ev stampEvent, postValue subscribe.PostValueFn) {
	synthetic := crdt.Change{
		SpaceId:   ev.spaceId,
		ObjectId:  ev.objectId,
		Dataset:   ev.stamp.Dataset,
		VersionId: ev.versionId,
		Records:   []crdt.RecordChange{{Id: ev.stamp.RowId}},
	}
	subEv := subscribe.BuildEvent(&synthetic, []string{ev.stamp.RowId}, [][]crdt.Op{ev.stamp.Ops}, nil, postValue)
	if ev.source != nil {
		subEv.Source = ev.source
	}
	s.engine.OnApply(subEv, postValue)
}

// afterReplayFor is the per-batch hook: flushes the object stamps
// coalesced by dispatchObjectStamps during the batch.
func (s *Store) afterReplayFor() object.AfterReplay {
	return func(ctx context.Context, obj *object.Object) {
		if obj == nil || obj.Controller() == nil {
			return
		}
		s.flushObjectStamps(ctx, obj.Controller(), obj, obj.Controller().ObjectId())
		s.releaseIndexSync(obj.Controller().ObjectId())
	}
}

// errNoController is the post-value read error of a change whose
// object has no controller to read rows from.
var errNoController = errors.New("spaceobjects: no controller for the post-apply read")

// postValueFor returns the row-id slice and the per-record post-apply
// lookup the dispatcher needs to project $inc / $addToSet / etc. ops
// down to a $set against the merged value. The lookup reports a read
// that failed as an error, never as an absent row: a live window must
// not drop a row it could not read.
//
// Shared datasets (per-space `objects`): the controller stores all
// rows under ch.ObjectId regardless of the change's RecordChange.Id;
// we mirror that here so the wire's EventRecord.Id matches what a
// follow-up Query on the same dataset returns. Per-object datasets
// keep the resolved RecordChange ids untouched.
func (s *Store) postValueFor(ctx context.Context, obj *object.Object, ch *crdt.Change, ids []string) ([]string, subscribe.PostValueFn) {
	// The Object is handed in by afterApply directly — DO NOT do a
	// cache lookup here. afterApply runs from inside the LoadFunc on
	// a fresh joiner (synctree's afterBuild → Rebuild → replayLocked
	// → applyDecodedLocked); any cache.Pick / cache.Get on the same
	// id would block on the load channel that hasn't closed yet,
	// producing a self-recursive deadlock that any-sync surfaces as
	// `panic: app.Close timeout`.
	if obj == nil || obj.Controller() == nil {
		// Nothing to read rows from: every record of the change is
		// unreadable, and each window in scope settles from storage
		// or closes.
		return ids, func(int) (*anyenc.Value, error) { return nil, errNoController }
	}
	ctrl := obj.Controller()
	rowIds := ids
	if ctrl.IsShared(ch.Dataset) {
		rowIds = make([]string, len(ids))
		for i := range rowIds {
			rowIds[i] = ch.ObjectId
		}
	}
	var logged bool
	return rowIds, func(i int) (*anyenc.Value, error) {
		if i < 0 || i >= len(rowIds) {
			return nil, nil
		}
		rowId := rowIds[i]
		if rowId == "" {
			return nil, nil
		}
		v, err := ctrl.LookupStored(ctx, ch.Dataset, rowId)
		if err != nil && !logged {
			// One line per change: the event builder and every sub
			// in scope read the same row.
			logged = true
			storeLog.Warn("post-apply row read failed; live windows settle from storage or close",
				zap.String("objectId", ch.ObjectId), zap.String("dataset", ch.Dataset),
				zap.String("rowId", rowId), zap.Error(err))
		}
		return v, err
	}
}

// Drain scans the detached collection, re-checks each parked
// change's pending list, and replays any that are now satisfied.
// Idempotent — call as often as you like: passes are serialized, so
// two callers can't both collect a row before either unparks it and
// double-replay it (a replayed change re-tracks as unread if the user
// read it between the deliveries).
//
// The ready changes of one object replay in the order of its tree. A
// handler's verdict can depend on that order: a strict update lands
// nothing on a record whose create has not applied, and an
// author-gated delete of a record never created is rejected.
func (s *Store) Drain(ctx context.Context) error {
	s.drainMu.Lock()
	defer s.drainMu.Unlock()
	var allRows []*DetachedRow
	if err := s.IterDetached(ctx, func(row DetachedRow) bool {
		allRows = append(allRows, &row)
		return true
	}); err != nil {
		return err
	}
	// Sort in canonical per-object tree order before evaluating pending pairs
	// so rows sharing a dependency see one consistent readiness verdict.
	slices.SortFunc(allRows, func(a, b *DetachedRow) int {
		if c := strings.Compare(a.ObjectId, b.ObjectId); c != 0 {
			return c
		}
		if c := strings.Compare(a.OrderId, b.OrderId); c != 0 {
			return c
		}
		return strings.Compare(a.ChangeId, b.ChangeId)
	})
	satMemo := make(map[types.DataVersionPair]bool, len(allRows))
	dsMemo := make(map[string]bool)
	var ready []*DetachedRow
	for _, row := range allRows {
		all, err := s.allPendingKnownMemo(ctx, row.Pending, satMemo)
		if err != nil || !all {
			continue
		}
		if row.Dataset != "" {
			reg, cached := dsMemo[row.Dataset]
			if !cached {
				reg = s.DatasetRegistered(row.Dataset)
				dsMemo[row.Dataset] = reg
			}
			if !reg {
				if s.isRuntimeDatasetOwnerDeleted(ctx, row.Dataset, row.Pending) {
					_ = s.Unpark(ctx, row.ChangeId)
				}
				continue
			}
		}
		ready = append(ready, row)
	}
	drained := make(map[string]struct{}, len(ready))
	for _, row := range ready {
		if err := s.replayParked(ctx, *row); err != nil {
			if treeDeleted(err) || errors.Is(err, crdt.ErrInvalidChange) {
				_ = s.Unpark(ctx, row.ChangeId)
			}
			continue
		}
		drained[row.ObjectId] = struct{}{}
	}
	s.restoreCachedDeferredOwners(ctx, drained)
	return nil
}

// allPendingKnown reports whether every (typeId, shortId) in pending
// is in the registry or belongs to a deleted definition (peers seeing
// a deletion in different orders converge once rebuilt). Empty pending -> true.
func (s *Store) allPendingKnown(ctx context.Context, pending []types.DataVersionPair) (bool, error) {
	return s.allPendingKnownMemo(ctx, pending, nil)
}

func (s *Store) allPendingKnownMemo(ctx context.Context, pending []types.DataVersionPair, memo map[types.DataVersionPair]bool) (bool, error) {
	for _, p := range pending {
		if memo != nil {
			if ok, cached := memo[p]; cached {
				if !ok {
					return false, nil
				}
				continue
			}
		}
		ok, err := s.definitionSatisfied(ctx, p)
		if err != nil {
			return false, err
		}
		if memo != nil {
			memo[p] = ok
		}
		if !ok {
			return false, nil
		}
	}
	return true, nil
}

func (s *Store) definitionSatisfied(ctx context.Context, p types.DataVersionPair) (bool, error) {
	known, err := s.reg.KnownShortId(ctx, p.TypeId, p.ShortId)
	if known {
		return true, nil
	}
	if err != nil {
		if ctx.Err() != nil {
			return false, err
		}
		if s.isDefinitionDeleted(ctx, p.TypeId) {
			return true, nil
		}
		return false, err
	}
	if s.isDefinitionDeleted(ctx, p.TypeId) {
		return true, nil
	}
	return false, ctx.Err()
}

func (s *Store) isDefinitionDeleted(ctx context.Context, typeId string) bool {
	if metaColl, err := s.metaCollection(ctx); err == nil {
		if _, deleted, merr := crdt.MetaStatus(ctx, metaColl, typeId, s.spaceId); merr == nil && deleted {
			return true
		}
	}
	if s.app != nil {
		if deleted, err := s.TreeDeleted(ctx, typeId); err == nil && deleted {
			return true
		}
	}
	return false
}

func (s *Store) isRuntimeDatasetOwnerDeleted(ctx context.Context, dataset string, pairs []types.DataVersionPair) bool {
	for _, p := range pairs {
		if p.TypeId != "" && strings.HasPrefix(dataset, p.TypeId+"_") && s.isDefinitionDeleted(ctx, p.TypeId) {
			return true
		}
	}
	if i := strings.IndexByte(dataset, '_'); i > 0 {
		return s.isDefinitionDeleted(ctx, dataset[:i])
	}
	return false
}

// replayParked decodes the parked payload, fills the envelope from
// the row, and applies through the source object — bypassing the
// gate so we don't immediately re-park.
func (s *Store) replayParked(ctx context.Context, row DetachedRow) error {
	codec := object.NewCodec()
	decoded, err := codec.Decode(row.Payload)
	if err != nil {
		return fmt.Errorf("drain: decode %s: %w", row.ChangeId, err)
	}
	decoded.SpaceId = row.SpaceId
	decoded.ObjectId = row.ObjectId
	decoded.ChangeId = row.ChangeId
	decoded.AddSeq = row.AddSeq
	decoded.Timestamp = row.Timestamp
	decoded.VersionId = crdt.VersionId(row.OrderId)

	detColl, err := s.Detached(ctx)
	if err != nil {
		return fmt.Errorf("drain: open detached %s: %w", row.ChangeId, err)
	}
	for retries := 0; retries <= maxForeignRetries; retries++ {
		obj, err := s.Get(ctx, row.ObjectId)
		if err != nil {
			return fmt.Errorf("drain: get %s: %w", row.ObjectId, err)
		}
		if s.controllerStaleFor(obj.Controller(), decoded.Dataset) {
			if _, known := s.catalog.lookup(decoded.Dataset); !known && !obj.Controller().HasDataset(decoded.Dataset) {
				return fmt.Errorf("drain: dataset %q still unknown for %s", decoded.Dataset, row.ChangeId)
			}
			_, _ = s.cache.RemoveSame(context.Background(), row.ObjectId, obj)
			if obj, err = s.Get(ctx, row.ObjectId); err != nil {
				return fmt.Errorf("drain: reload %s: %w", row.ObjectId, err)
			}
		}
		err = obj.ApplyClaimed(ctx, decoded, func(txCtx context.Context) (bool, error) {
			return claimDetachedInColl(txCtx, detColl, row.ChangeId)
		})
		if errors.Is(err, object.ErrClosed) {
			_, _ = s.cache.RemoveSame(context.Background(), row.ObjectId, obj)
			continue
		}
		if err != nil {
			return err
		}
		s.restoreDeferredAfterDrain(ctx, obj, row.ObjectId)
		return nil
	}
	return fmt.Errorf("drain: replay %s on %s: concurrent contention retry limit exceeded", row.ChangeId, row.ObjectId)
}

func (s *Store) restoreCachedDeferredOwners(ctx context.Context, skip map[string]struct{}) {
	if s.db == nil || s.cache == nil {
		return
	}
	owners, err := crdt.ReindexLocalOwners(ctx, s.db)
	if err != nil {
		if ctx.Err() == nil {
			storeLog.Warn("drain: list deferred local owners",
				zap.String("spaceId", s.spaceId), zap.Error(err))
		}
		return
	}
	if len(owners) == 0 {
		return
	}
	for _, owner := range owners {
		if _, done := skip[owner]; done {
			continue
		}
		v, perr := s.cache.Pick(ctx, owner)
		if perr != nil {
			continue
		}
		obj, ok := v.(*object.Object)
		if !ok || obj == nil {
			continue
		}
		s.restoreDeferredAfterDrain(ctx, obj, owner)
	}
}

func (s *Store) restoreDeferredIfPresent(ctx context.Context, obj *object.Object, objectId string) {
	s.restoreDeferredAfterDrain(ctx, obj, objectId)
}

func (s *Store) restoreDeferredAfterDrain(ctx context.Context, obj *object.Object, objectId string) {
	if s.db == nil || obj == nil {
		return
	}
	probe, perr := crdt.ReadReindexLocalLeaves(ctx, s.db, objectId)
	if perr != nil {
		if ctx.Err() == nil {
			storeLog.Warn("drain: read deferred local values",
				zap.String("objectId", objectId), zap.Error(perr))
		}
		return
	}
	if len(probe) == 0 {
		return
	}
	metaColl, merr := s.metaCollection(ctx)
	if merr != nil {
		storeLog.Warn("drain: open _meta for deferred local values",
			zap.String("objectId", objectId), zap.Error(merr))
		return
	}
	if _, werr := obj.IfIdleForDrainWithLocalSet(func(localSet object.LocalSetFn) error {
		deferred, err := crdt.ReadReindexLocalLeaves(ctx, s.db, objectId)
		if err != nil {
			storeLog.Warn("drain: read deferred local values",
				zap.String("objectId", objectId), zap.Error(err))
			return nil
		}
		if len(deferred) == 0 {
			return nil
		}
		deferred = filterSupersededLeaves(ctx, obj.Controller(), deferred)
		absent, retryable := s.restoreLocalLeavesWith(ctx, obj, deferred, localSet)
		if len(absent) > 0 {
			hasDet, derr := s.hasDetachedForObject(ctx, objectId)
			if derr != nil {
				storeLog.Warn("drain: check detached for deferred local values",
					zap.String("objectId", objectId), zap.Error(derr))
			} else if !hasDet {
				absent = nil
			}
		}
		rem := crdt.MergeLocalLeaves(absent, retryable)
		_, err = crdt.WriteReindexLocalIfIdle(ctx, s.db, metaColl, crdt.ReindexLocalBatch{
			ObjectId: objectId,
			SpaceId:  s.spaceId,
			Leaves:   rem,
		})
		return err
	}); werr != nil {
		storeLog.Warn("drain: update deferred local values",
			zap.String("objectId", objectId), zap.Error(werr))
	}
}

// hasDeleteOp reports whether ops contains a record-level delete.
func hasDeleteOp(ops []crdt.Op) bool {
	for _, op := range ops {
		if op.Type == crdt.OpDelete {
			return true
		}
	}
	return false
}

// hasCreationMarker reports whether the apply emitted the one-shot
// synthetic `_ver.id` stamp for this record — the unambiguous "this
// change created the row" signal (see subscribe.projectRecords).
func hasCreationMarker(derived []crdt.Op) bool {
	for _, op := range derived {
		if op.Type == crdt.OpSet && len(op.Path) == 2 &&
			op.Path[0] == crdt.VersionsKey && op.Path[1] == crdt.IdField {
			return true
		}
	}
	return false
}
