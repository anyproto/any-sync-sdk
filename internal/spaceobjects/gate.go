package spaceobjects

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"go.uber.org/zap"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/properties"
	"github.com/anyproto/any-sync-sdk/internal/subscribe"
	"github.com/anyproto/any-sync-sdk/internal/types"
	anytype "github.com/anyproto/any-sync-sdk/internal/types/any"
	collectiontype "github.com/anyproto/any-sync-sdk/internal/types/collection"
	"github.com/anyproto/any-sync-sdk/internal/types/spaceindex"
	typetype "github.com/anyproto/any-sync-sdk/internal/types/type"
)

type pendingStampEntry struct {
	stamp     crdt.ObjectStamp
	versionId crdt.VersionId
	applySeq  uint64
	// batchSeq is Object.BatchApplySeq of the chunk that last queued the stamp.
	batchSeq uint64
}

// pendingStamps holds one object's coalesced stamp entries for the current replay batch.
type pendingStamps struct {
	entries []pendingStampEntry
}

type stampDispatch struct {
	ctrl      *crdt.Controller
	source    any
	ch        *crdt.Change
	stamps    []crdt.ObjectStamp
	applySeq  uint64
	batchSeq  uint64
	replaying bool
}

type stampEvent struct {
	source     any
	spaceId    string
	objectId   string
	versionId  crdt.VersionId
	changeId   string
	storeEpoch string
	stamp      crdt.ObjectStamp
	traceIds   []string
	applySeq   uint64
	batchSeq   uint64
}

// postDocRead names one event's row: captured at commit, stored under rowId.
// batchSeq is Object.BatchApplySeq of the event's apply unit.
type postDocRead struct {
	ctrl     *crdt.Controller
	captured *anyenc.Value
	dataset  string
	rowId    string
	batchSeq uint64
}

type storedRow struct {
	row  *anyenc.Value
	err  error
	done bool
}

// storedRows reads the rows of a change's records from storage, each once.
type storedRows struct {
	ctx     context.Context
	ctrl    *crdt.Controller
	ch      *crdt.Change
	records []crdt.AppliedRecord
	rows    []storedRow
	logged  bool
}

func (r *storedRows) row(i int) (*anyenc.Value, error) {
	if i < 0 || i >= len(r.records) || !liveRecord(&r.records[i]) {
		return nil, nil
	}
	ar := &r.records[i]
	if ar.PostDoc != nil {
		return ar.PostDoc, nil
	}
	if r.rows == nil {
		r.rows = make([]storedRow, len(r.records))
	}
	m := &r.rows[i]
	if !m.done {
		m.done = true
		m.row, m.err = lookupLiveStored(r.ctx, r.ctrl, r.ch.Dataset, ar.Id)
		if m.err != nil && !r.logged {
			r.logged = true
			logPostValueReadFailed(r.ch, ar.Id, m.err)
		}
	}
	return m.row, m.err
}

type coalescedStampBatch struct {
	ctrl     *crdt.Controller
	source   any
	objectId string
	entries  []pendingStampEntry
	batchSeq uint64
	// aheadOfChange is set when the stamps are flushed ahead of an applied change of their dataset.
	aheadOfChange bool
}

// catalogChangeFor reports whether dataset changes on objectId can mutate type/bundle catalogs in afterApply.
func (s *Store) catalogChangeFor(objectId string) func(dataset string) bool {
	return func(dataset string) bool {
		if dataset == typetype.DatasetPropertyDefs || dataset == typetype.DatasetDefs || dataset == spaceindex.BundlesDataset {
			return true
		}
		return dataset == properties.Dataset && len(s.datasetVersions) > 0 && s.catalogHasType(objectId)
	}
}

// warmGateFor pre-resolves deleted definition trees and warms _detached outside sdk.db WriteTx chunks.
// The gate does its own lookup: a definition can be wiped for a rebuild before the chunk's transaction opens.
func (s *Store) warmGateFor(ctrl *crdt.Controller) func(ctx context.Context, ch *crdt.Change) {
	var objectId string
	if ctrl != nil {
		objectId = ctrl.ObjectId()
	}
	reg := s.reg.Own(objectId)
	return func(ctx context.Context, ch *crdt.Change) {
		if ch == nil {
			return
		}
		_, _, _ = s.parkedBefore(ctx, ch.ObjectId, ch, false) // the gate reports a failure
		needDetached := false
		pairs, perr := types.ParseDataVersion(ch.DataVersion)
		if perr == nil {
			missing, err := s.missingPairsIn(ctx, reg, pairs, true)
			needDetached = err != nil || len(missing) > 0
		}
		if s.gateStaleFor(ctrl, ch.Dataset) &&
			(s.DatasetRegistered(ch.Dataset) || !s.isRuntimeDatasetOwnerDeletedMode(ctx, ch.Dataset, pairs, true)) {
			needDetached = true
		}
		if needDetached {
			_, _ = s.Detached(ctx)
		} else {
			_, _ = s.detachedIfExists(ctx)
		}
	}
}

// gateFor returns the apply-time DataVersion gate for objectId, parking changes whose schema pairs or dataset handler are not yet satisfied
// and changes behind an earlier parked one of the same dataset.
func (s *Store) gateFor(objectId string, ctrl *crdt.Controller) object.ApplyGate {
	// The object's own definitions are read as it replays them.
	reg := s.reg.Own(objectId)
	return func(ctx context.Context, ch *crdt.Change, raw []byte) (object.GateVerdict, error) {
		allowSpaceRead := ctrl == nil || !ctrl.InBatch()
		var missing []types.DataVersionPair
		pairs, perr := types.ParseDataVersion(ch.DataVersion)
		if perr == nil {
			var kerr error
			if missing, kerr = s.missingPairsIn(ctx, reg, pairs, allowSpaceRead); kerr != nil {
				if ctx.Err() != nil {
					return object.GateVerdict{}, fmt.Errorf("gate: KnownShortIds: %w", kerr)
				}
				storeLog.Warn("gate: definition lookup failed; change parked",
					zap.String("objectId", objectId), zap.String("changeId", ch.ChangeId), zap.Error(kerr))
			}
		}
		inBatch := ctrl != nil && ctrl.InBatch()
		// ch may depend on an earlier parked change, such as its record's create.
		held, waits, herr := s.parkedBefore(ctx, objectId, ch, inBatch)
		if herr != nil {
			return object.GateVerdict{}, fmt.Errorf("gate: read detached: %w", herr)
		}
		if held {
			waits = append(waits, pairs...) // a rebuild can take back a definition that is here now
		}
		for _, p := range waits {
			if !slices.Contains(missing, p) {
				missing = append(missing, p)
			}
		}
		staleDataset := s.gateStaleFor(ctrl, ch.Dataset)
		if !held && len(missing) == 0 && staleDataset && !s.DatasetRegistered(ch.Dataset) && s.isRuntimeDatasetOwnerDeletedMode(ctx, ch.Dataset, pairs, allowSpaceRead) {
			var beforeTx func(context.Context) error
			if ch.ChangeId != "" {
				changeId := ch.ChangeId
				beforeTx = func(txCtx context.Context) error {
					return s.unparkIfExistsInTx(txCtx, objectId, changeId, !inBatch)
				}
			}
			return object.GateVerdict{
				Skip:          true,
				BeforeApplyTx: beforeTx,
			}, nil
		}
		if !held && len(missing) == 0 && !staleDataset {
			var beforeTx func(context.Context) error
			if ch.ChangeId != "" {
				changeId := ch.ChangeId
				beforeTx = func(txCtx context.Context) error {
					return s.unparkIfExistsInTx(txCtx, objectId, changeId, !inBatch)
				}
			}
			return object.GateVerdict{
				BeforeApplyTx: beforeTx,
			}, nil
		}
		var detColl anystore.Collection
		if !inBatch {
			var derr error
			detColl, derr = s.Detached(ctx)
			if derr != nil {
				return object.GateVerdict{}, fmt.Errorf("gate: open detached: %w", derr)
			}
		}
		row := DetachedRow{
			ChangeId:  ch.ChangeId,
			SpaceId:   ch.SpaceId,
			ObjectId:  objectId,
			AddSeq:    ch.AddSeq,
			OrderId:   string(ch.VersionId),
			Timestamp: ch.Timestamp,
			Payload:   slices.Clone(raw),
			Pending:   missing,
			Dataset:   ch.Dataset,
		}
		s.parkedAhead.add(row)
		return object.GateVerdict{
			Park: true,
			ParkInTx: func(txCtx context.Context) error {
				if detColl != nil {
					return parkInColl(txCtx, detColl, row)
				}
				return s.parkInBatchTx(txCtx, row)
			},
			OnParked: func(ctx context.Context) {
				if inBatch {
					_, _ = s.Detached(context.WithoutCancel(ctx))
				}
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
	if missing, err := s.missingPairs(context.WithoutCancel(ctx), row.Pending, true); err != nil || len(missing) > 0 {
		return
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

func stateSeqOf(res *crdt.ApplyResult) uint64 {
	if res == nil {
		return 0
	}
	if res.StateSeq > 0 {
		return res.StateSeq
	}
	return res.ApplySeq
}

func hasAppliedWrites(records []crdt.AppliedRecord) bool {
	for i := range records {
		if records[i].Wrote {
			return true
		}
	}
	return false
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
		ids, idsErr := crdt.ResolveRecordIds(*ch)
		if idsErr == nil && obj != nil && obj.Controller() != nil {
			obj.Controller().StoreIds(ch.Dataset, ids)
		}

		if s.engine != nil && s.engine.HasSubscribers() {
			epoch := s.eventStoreEpoch(ctx)
			if res != nil && len(res.Records) > 0 {
				if hasAppliedWrites(res.Records) {
					s.flushObjectStampsDataset(ctx, obj, ch)
					scope := subscribe.EventScope{Dataset: ch.Dataset, ObjectId: ch.ObjectId}
					s.engine.OnApplyLazy(scope, func() (subscribe.Event, subscribe.PostValueFn) {
						postValue := s.appliedPostValueFor(ctx, obj, ch, res.Records)
						ev := subscribe.BuildAppliedEvent(ch, res.Records, postValue)
						ev.ApplySeq = applySeqOf(res)
						if ch.Dataset == properties.Dataset {
							batchSeq := obj.BatchApplySeq()
							for i := range res.Records {
								if row, rerr := postValue(i); rerr == nil {
									ev.ApplySeq = carriedSeq(ev.ApplySeq, batchSeq, row)
								}
							}
						}
						ev.StoreEpoch = epoch
						if obj != nil {
							ev.Source = obj
						}
						return ev, postValue
					})
				}
			} else if res == nil {
				if len(ch.Records) > 0 {
					s.flushObjectStampsDataset(ctx, obj, ch)
				}
				scope := subscribe.EventScope{Dataset: ch.Dataset, ObjectId: ch.ObjectId}
				s.engine.OnApplyLazy(scope, func() (subscribe.Event, subscribe.PostValueFn) {
					rowIds, postValue := s.postValueFor(ctx, obj, ch, ids)
					ev := subscribe.BuildEvent(ch, rowIds, nil, nil, postValue)
					ev.StoreEpoch = epoch
					if obj != nil {
						ev.Source = obj
					}
					return ev, postValue
				})
			}
			if res != nil && len(res.ObjectStamps) > 0 && obj != nil {
				s.dispatchObjectStamps(ctx, stampDispatch{
					ctrl:      obj.Controller(),
					replaying: obj.Replaying(),
					source:    obj,
					ch:        ch,
					applySeq:  applySeqOf(res),
					batchSeq:  obj.BatchApplySeq(),
					stamps:    res.ObjectStamps,
				})
			}
		}

		if seq := applySeqOf(res); seq > 0 && s.changeSubs.HasSubscribers() {
			s.changeSubs.Dispatch(ObjectChange{ObjectId: ch.ObjectId, ApplySeq: seq})
		}

		if seq := stateSeqOf(res); seq > 0 && s.readState != nil && s.readTrackingFor(ch.Dataset) != nil && ch.IsSynced() {
			s.readState.NotifyState(ch.ObjectId, seq)
		}

		if ch.Dataset == properties.Dataset && s.rowEvents.HasSubscribers() {
			if res != nil && len(res.Records) > 0 {
				for i := range res.Records {
					ar := &res.Records[i]
					if !ar.Wrote {
						continue
					}
					rid := ch.ObjectId
					if ar.Deleted {
						s.rowEvents.Dispatch(RowEvent{ObjectId: rid, Deleted: true})
					} else if ar.Created {
						s.rowEvents.Dispatch(RowEvent{ObjectId: rid, Deleted: false})
					}
				}
			} else {
				for i, rc := range ch.Records {
					rid := ch.ObjectId
					if crdt.HasDelete(rc.Ops) {
						s.rowEvents.Dispatch(RowEvent{ObjectId: rid, Deleted: true})
						continue
					}
					if res != nil && i < len(res.DerivedOps) && hasCreationMarker(res.DerivedOps[i]) {
						s.rowEvents.Dispatch(RowEvent{ObjectId: rid, Deleted: false})
					}
				}
			}
		}

		if obj.DeferOrConsumeParentSync(ch.Dataset == properties.Dataset && s.mayAffectCollectionParent(ch)) {
			s.syncCollectionParentFromRow(ctx, ch.ObjectId)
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
		if s.cutDefinition(ch.ObjectId) {
			return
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

var collectionMarkerBytes = []byte(collectiontype.MetaMarker)

const (
	collectionParentDotKey = collectiontype.TypeId + "." + collectiontype.FieldParentIdProp
	anyTypeDotKey          = anytype.TypeId + "." + anytype.FieldType
)

func (s *Store) mayAffectCollectionParent(ch *crdt.Change) (affected bool) {
	if s == nil || ch == nil || ch.ObjectId == "" {
		return false
	}
	if s.CollectionParent(ch.ObjectId) != "" {
		return true
	}
	for i := range ch.Records {
		for _, op := range ch.Records[i].Ops {
			if len(op.Path) > 0 {
				if op.Path[0] == collectiontype.TypeId {
					return true
				}
				if op.Path[0] == anytype.TypeId && op.Payload != nil {
					if len(op.Path) >= 2 && op.Path[1] == anytype.FieldType &&
						bytes.Equal(op.Payload.GetStringBytes(), collectionMarkerBytes) {
						return true
					}
					if len(op.Path) == 1 && op.Type == crdt.OpSet && op.Payload.Type() == anyenc.TypeObject &&
						bytes.Equal(op.Payload.GetStringBytes(anytype.FieldType), collectionMarkerBytes) {
						return true
					}
				}
				continue
			}
			if op.Type == crdt.OpSet && op.Payload != nil && op.Payload.Type() == anyenc.TypeObject {
				if op.Payload.Get(collectionParentDotKey) != nil || op.Payload.Get(collectiontype.TypeId) != nil {
					return true
				}
				if bytes.Equal(op.Payload.GetStringBytes(anyTypeDotKey), collectionMarkerBytes) ||
					bytes.Equal(op.Payload.GetStringBytes(anytype.TypeId, anytype.FieldType), collectionMarkerBytes) {
					return true
				}
			}
		}
	}
	return false
}

// dispatchObjectStamps emits shared-row stamps immediately on single writes, or coalesces them during replay batches.
func (s *Store) dispatchObjectStamps(ctx context.Context, d stampDispatch) {
	if len(d.stamps) == 0 || d.ctrl == nil {
		return
	}
	if d.replaying {
		var prev pendingStamps
		if cur, ok := s.stampPending.Load(d.ch.ObjectId); ok {
			prev = cur.(pendingStamps)
		}
		s.stampPending.Store(d.ch.ObjectId, mergePendingStamps(prev, d))
		return
	}
	traceIds := slices.Clone(d.ch.TraceIds)
	epoch := s.eventStoreEpoch(ctx)
	for _, st := range d.stamps {
		s.emitObjectStamp(ctx, d.ctrl, stampEvent{
			source:     d.source,
			spaceId:    d.ch.SpaceId,
			objectId:   d.ch.ObjectId,
			versionId:  d.ch.VersionId,
			changeId:   d.ch.ChangeId,
			traceIds:   traceIds,
			applySeq:   d.applySeq,
			batchSeq:   d.batchSeq,
			storeEpoch: epoch,
			stamp:      st,
		})
	}
}

func mergePendingStamps(prev pendingStamps, d stampDispatch) pendingStamps {
	out := make([]pendingStampEntry, 0, len(prev.entries)+len(d.stamps))
	out = append(out, prev.entries...)
	for _, in := range d.stamps {
		idx := -1
		for i := range out {
			if out[i].stamp.Dataset == in.Dataset && out[i].stamp.RowId == in.RowId {
				idx = i
				break
			}
		}
		if idx < 0 {
			out = append(out, pendingStampEntry{
				versionId: d.ch.VersionId,
				applySeq:  d.applySeq,
				batchSeq:  d.batchSeq,
				stamp: crdt.ObjectStamp{
					Dataset: in.Dataset,
					RowId:   in.RowId,
					Ops:     expandStampOps(nil, in.Ops),
					PostDoc: in.PostDoc,
				},
			})
			continue
		}
		if d.ch.VersionId > out[idx].versionId {
			out[idx].versionId = d.ch.VersionId
		}
		out[idx].applySeq = max(out[idx].applySeq, d.applySeq)
		out[idx].batchSeq = d.batchSeq
		out[idx].stamp.Ops = expandStampOps(out[idx].stamp.Ops, in.Ops)
		out[idx].stamp.PostDoc = in.PostDoc
	}
	return pendingStamps{entries: out}
}

func expandStampOps(dst, src []crdt.Op) []crdt.Op {
	addPath := func(path []string) {
		for i := range dst {
			if slices.Equal(dst[i].Path, path) {
				return
			}
		}
		dst = append(dst, crdt.Op{Type: crdt.OpSet, Path: path})
	}
	for _, op := range src {
		if len(op.Path) > 0 {
			addPath(op.Path)
			continue
		}
		if op.Payload != nil && op.Payload.Type() == anyenc.TypeObject {
			obj, _ := op.Payload.Object()
			obj.Visit(func(k []byte, _ *anyenc.Value) {
				addPath(strings.Split(string(k), "."))
			})
		}
	}
	return dst
}

func (s *Store) flushObjectStampsDataset(ctx context.Context, obj *object.Object, ch *crdt.Change) {
	if obj == nil || obj.Controller() == nil || s.engine == nil || !s.engine.HasSubscribers() {
		return
	}
	objectId, dataset := ch.ObjectId, ch.Dataset
	v, ok := s.stampPending.Load(objectId)
	if !ok {
		return
	}
	pending := v.(pendingStamps)
	var (
		matched []pendingStampEntry
		kept    []pendingStampEntry
	)
	for _, e := range pending.entries {
		if e.stamp.Dataset == dataset {
			matched = append(matched, e)
		} else {
			kept = append(kept, e)
		}
	}
	if len(matched) == 0 {
		return
	}
	if len(kept) == 0 {
		s.stampPending.Delete(objectId)
	} else {
		s.stampPending.Store(objectId, pendingStamps{entries: kept})
	}
	s.emitCoalescedStampEntries(ctx, coalescedStampBatch{
		ctrl:          obj.Controller(),
		source:        obj,
		objectId:      objectId,
		entries:       matched,
		batchSeq:      obj.BatchApplySeq(),
		aheadOfChange: true,
	})
}

// flushObjectStamps emits coalesced replay stamps as one update event per shared row with post-batch values.
func (s *Store) flushObjectStamps(ctx context.Context, ctrl *crdt.Controller, source any, objectId string) {
	v, ok := s.stampPending.LoadAndDelete(objectId)
	if !ok || ctrl == nil || s.engine == nil || !s.engine.HasSubscribers() {
		return
	}
	s.emitCoalescedStampEntries(ctx, coalescedStampBatch{
		ctrl:     ctrl,
		source:   source,
		objectId: objectId,
		entries:  v.(pendingStamps).entries,
	})
}

func (s *Store) emitCoalescedStampEntries(ctx context.Context, b coalescedStampBatch) {
	epoch := s.eventStoreEpoch(ctx)
	for i := range b.entries {
		entry := &b.entries[i]
		st := &entry.stamp
		scope := subscribe.EventScope{Dataset: st.Dataset, ObjectId: b.objectId}
		s.engine.OnApplyLazy(scope, func() (subscribe.Event, subscribe.PostValueFn) {
			// Ahead of a change of another apply unit a stamp is sent only with a
			// captured row no member pass can have written after: storage holds
			// the change ahead, and a captured row lacks a later pass's write.
			// Otherwise no event is sent and the change's own event reports the
			// row; its ops carry modifiedAt and modifiedBy only when the change
			// stamps the row itself.
			otherUnit := b.aheadOfChange && (b.batchSeq == 0 || entry.batchSeq != b.batchSeq)
			if otherUnit && (st.PostDoc == nil || s.memberPassMayFollow(st.Dataset, entry.applySeq)) {
				return subscribe.Event{}, nil
			}
			row := st.PostDoc
			var err error
			switch {
			case row == nil:
				row, err = lookupLiveStored(ctx, b.ctrl, st.Dataset, st.RowId)
			case otherUnit:
				// The mark was read once, above: a second read could see a later pass.
			default:
				row, err = s.resolvePostDoc(ctx, postDocRead{
					ctrl: b.ctrl, captured: row, dataset: st.Dataset, rowId: st.RowId, batchSeq: entry.batchSeq,
				})
			}
			if row == nil && err == nil {
				return subscribe.Event{}, nil
			}
			ev := stampEvent{
				source:     b.source,
				spaceId:    s.spaceId,
				objectId:   b.objectId,
				versionId:  entry.versionId,
				applySeq:   entry.applySeq,
				storeEpoch: epoch,
				stamp:      *st,
			}
			if err == nil {
				ev.stamp.Ops = stampOps(st.Ops, row)
				if len(ev.stamp.Ops) == 0 {
					return subscribe.Event{}, nil
				}
				ev.applySeq = carriedSeq(entry.applySeq, entry.batchSeq, row)
			}
			pv := func(i int) (*anyenc.Value, error) {
				if i != 0 {
					return nil, nil
				}
				return row, err
			}
			return s.buildObjectStampEvent(ev, pv), pv
		})
	}
}

// memberPassMayFollow reports whether a collection member pass may have
// written the dataset's row of an object after seq.
func (s *Store) memberPassMayFollow(dataset string, seq uint64) bool {
	return dataset == properties.Dataset && seq < s.memberPassMaxSeq.Load()
}

// emitObjectStamp feeds the subscription engine one synthetic update carrying ev.stamp when scope matches.
func (s *Store) emitObjectStamp(ctx context.Context, ctrl *crdt.Controller, ev stampEvent) {
	scope := subscribe.EventScope{Dataset: ev.stamp.Dataset, ObjectId: ev.objectId}
	s.engine.OnApplyLazy(scope, func() (subscribe.Event, subscribe.PostValueFn) {
		captured := ev.stamp.PostDoc
		var (
			row *anyenc.Value
			err error
		)
		if captured == nil {
			row, err = lookupLiveStored(ctx, ctrl, ev.stamp.Dataset, ev.stamp.RowId)
		} else {
			row, err = s.resolvePostDoc(ctx, postDocRead{
				ctrl: ctrl, captured: captured, dataset: ev.stamp.Dataset, rowId: ev.stamp.RowId, batchSeq: ev.batchSeq,
			})
		}
		if row == nil && err == nil {
			return subscribe.Event{}, nil
		}
		out := ev
		if err == nil && row != captured {
			// The row sent is not the one the stamp's ops were taken from.
			out.stamp.Ops = stampOps(expandStampOps(nil, ev.stamp.Ops), row)
			out.applySeq = carriedSeq(ev.applySeq, ev.batchSeq, row)
		}
		pv := func(i int) (*anyenc.Value, error) {
			if i != 0 {
				return nil, nil
			}
			return row, err
		}
		return s.buildObjectStampEvent(out, pv), pv
	})
}

func (s *Store) buildObjectStampEvent(ev stampEvent, postValue subscribe.PostValueFn) subscribe.Event {
	synthetic := crdt.Change{
		SpaceId:   ev.spaceId,
		ObjectId:  ev.objectId,
		Dataset:   ev.stamp.Dataset,
		VersionId: ev.versionId,
		ChangeId:  ev.changeId,
		TraceIds:  ev.traceIds,
		Records:   []crdt.RecordChange{{Id: ev.stamp.RowId}},
	}
	subEv := subscribe.BuildEvent(&synthetic, []string{ev.stamp.RowId}, [][]crdt.Op{ev.stamp.Ops}, nil, postValue)
	subEv.ApplySeq = ev.applySeq
	subEv.StoreEpoch = ev.storeEpoch
	if ev.source != nil {
		subEv.Source = ev.source
	}
	return subEv
}

// afterReplayFor is the per-batch hook: flushes the object stamps
// coalesced by dispatchObjectStamps during the batch.
func (s *Store) afterReplayFor() object.AfterReplay {
	return func(ctx context.Context, obj *object.Object) {
		if obj == nil || obj.Controller() == nil {
			return
		}
		s.flushObjectStamps(ctx, obj.Controller(), obj, obj.Controller().ObjectId())
		// A definition listed as rebuilding holds the index worker until
		// the rebuild finishes, not until the batch does.
		if !s.definitionRebuilding(obj.Controller().ObjectId()) {
			s.releaseIndexSync(obj.Controller().ObjectId())
		}
	}
}

// errNoController is the post-value read error of a change whose
// object has no controller to read rows from.
var errNoController = errors.New("spaceobjects: no controller for the post-apply read")

// resolvePostDoc returns the row an event carries: the captured one, or
// the stored one when a collection member pass wrote the row after it.
// (nil, nil) is a row that is gone. Runs under the engine's lock.
func (s *Store) resolvePostDoc(ctx context.Context, r postDocRead) (*anyenc.Value, error) {
	if r.dataset != properties.Dataset {
		return r.captured, nil
	}
	docSeq := uint64(r.captured.GetInt(crdt.ApplySeqField))
	seen := max(docSeq, r.batchSeq)
	if seen >= s.memberPassMaxSeq.Load() {
		return r.captured, nil
	}
	// The controller holds the objects collection: the read opens nothing under the engine's lock.
	stored, err := lookupLiveStored(ctx, r.ctrl, r.dataset, r.rowId)
	if err != nil || stored == nil {
		return nil, err
	}
	if uint64(stored.GetInt(crdt.ApplySeqField)) <= seen {
		return r.captured, nil
	}
	return stored, nil
}

// appliedPostValueFor resolves the rows of a change's event once, when the
// event is built: its ops and every subscriber see the same rows. A change of
// the objects dataset has one row, whatever the number of its records.
func (s *Store) appliedPostValueFor(ctx context.Context, obj *object.Object, ch *crdt.Change, records []crdt.AppliedRecord) subscribe.PostValueFn {
	if obj == nil || obj.Controller() == nil {
		return noController
	}
	objects := ch.Dataset == properties.Dataset
	last, captured := -1, true
	for i := range records {
		if liveRecord(&records[i]) {
			last = i
			captured = captured && records[i].PostDoc != nil
		}
	}
	switch {
	case last < 0:
		return noRow
	case captured && !objects:
		return capturedRows(records)
	case !objects && len(records) > 1:
		return (&storedRows{ctx: ctx, ctrl: obj.Controller(), ch: ch, records: records}).row
	}
	ar := &records[last]
	var (
		row *anyenc.Value
		err error
	)
	if ar.PostDoc == nil {
		row, err = lookupLiveStored(ctx, obj.Controller(), ch.Dataset, ar.Id)
	} else {
		row, err = s.resolvePostDoc(ctx, postDocRead{
			ctrl: obj.Controller(), captured: ar.PostDoc, dataset: ch.Dataset, rowId: ar.Id, batchSeq: obj.BatchApplySeq(),
		})
	}
	if err != nil {
		logPostValueReadFailed(ch, ar.Id, err)
	}
	return func(i int) (*anyenc.Value, error) {
		if i < 0 || i >= len(records) || !liveRecord(&records[i]) {
			return nil, nil
		}
		return row, err
	}
}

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
		return ids, noController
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
		v, err := lookupLiveStored(ctx, ctrl, ch.Dataset, rowId)
		if err != nil && !logged {
			// One line per change: the event builder and every sub
			// in scope read the same row.
			logged = true
			logPostValueReadFailed(ch, rowId, err)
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
	satMemo := make(map[types.DataVersionPair]bool)
	dsMemo := make(map[string]bool)
	var (
		ready []DetachedRow
		purge []DetachedRow
	)
	if err := s.iterDetachedValues(ctx, func(v *anyenc.Value) bool {
		row := decodeDetachedHeader(v)
		if row.ChangeId == "" {
			return true
		}
		all, err := s.allPendingKnownMemo(ctx, row.Pending, satMemo)
		if err != nil || !all {
			return true
		}
		// Skip rows whose runtime dataset is still unregistered before decoding
		// payloads; collect deleted-owner rows for unparking once iteration closes.
		if row.Dataset != "" {
			reg, cached := dsMemo[row.Dataset]
			if !cached {
				reg = s.DatasetRegistered(row.Dataset)
				dsMemo[row.Dataset] = reg
			}
			if !reg {
				if s.isRuntimeDatasetOwnerDeleted(ctx, row.Dataset, row.Pending) {
					purge = append(purge, row)
				}
				return true
			}
		}
		row.Payload = slices.Clone(v.GetBytes("payload"))
		ready = append(ready, row)
		return true
	}); err != nil {
		return err
	}
	for _, row := range purge {
		_ = s.Unpark(ctx, row.ObjectId, row.ChangeId)
	}
	slices.SortFunc(ready, func(a, b DetachedRow) int {
		if c := strings.Compare(a.ObjectId, b.ObjectId); c != 0 {
			return c
		}
		if c := strings.Compare(a.OrderId, b.OrderId); c != 0 {
			return c
		}
		return strings.Compare(a.ChangeId, b.ChangeId)
	})
	ready = s.refreshPendingOwners(ctx, ready)
	drained := make(map[string]struct{}, len(ready))
	for start := 0; start < len(ready); {
		objectId := ready[start].ObjectId
		end := start + 1
		for end < len(ready) && ready[end].ObjectId == objectId {
			end++
		}
		group := ready[start:end]
		start = end
		if len(group) == 1 {
			if err := s.replayParked(ctx, group[0]); err != nil {
				if treeDeleted(err) || errors.Is(err, crdt.ErrInvalidChange) {
					_ = s.Unpark(ctx, objectId, group[0].ChangeId)
				}
				continue
			}
			drained[objectId] = struct{}{}
			continue
		}
		if s.replayParkedGroup(ctx, objectId, group) {
			drained[objectId] = struct{}{}
		}
	}
	s.restoreCachedDeferredOwners(ctx, drained)
	return nil
}

// refreshPendingOwners recompiles the types whose definitions the ready
// rows waited for, each once, and returns the rows to replay. A
// definition is judged present by its shortIds row, which commits before
// its apply refreshes the catalog: a row replayed in between would apply
// by a schema without it. A row whose owner did not compile stays
// parked, and with it every ready row of its object, which are replayed
// in tree order. Property definitions are read where they are stored,
// so rows of the objects dataset need no refresh. ready is sorted by
// object.
func (s *Store) refreshPendingOwners(ctx context.Context, ready []DetachedRow) []DetachedRow {
	var refreshed map[string]bool
	refresh := func(typeId string) bool {
		ok, done := refreshed[typeId]
		if !done {
			if refreshed == nil {
				refreshed = make(map[string]bool)
			}
			ok = s.refreshType(ctx, typeId)
			refreshed[typeId] = ok
		}
		return ok
	}
	compiled := func(row *DetachedRow) bool {
		if row.Dataset == properties.Dataset {
			return true
		}
		// A row parked behind a stale controller waited for no pair:
		// its dataset's owner is recompiled too.
		if ds, ok := s.catalog.lookup(row.Dataset); ok && !refresh(ds.TypeId) {
			return false
		}
		for _, p := range row.Pending {
			if !refresh(p.TypeId) {
				return false
			}
		}
		return true
	}
	kept := ready[:0]
	for start := 0; start < len(ready); {
		end, ok := start, true
		for ; end < len(ready) && ready[end].ObjectId == ready[start].ObjectId; end++ {
			ok = ok && compiled(&ready[end])
		}
		if ok {
			kept = append(kept, ready[start:end]...)
		}
		start = end
	}
	clear(ready[len(kept):])
	return kept
}

// allPendingKnownMemo reports whether every (typeId, shortId) in pending
// is in the registry or belongs to a deleted definition, memoizing per-pair
// verdicts across one Drain pass so rows sharing a pair agree.
func (s *Store) allPendingKnownMemo(ctx context.Context, pending []types.DataVersionPair, memo map[types.DataVersionPair]bool) (bool, error) {
	var unresolved []types.DataVersionPair
	for _, p := range pending {
		switch ok, cached := memo[p]; {
		case !cached:
			unresolved = append(unresolved, p)
		case !ok:
			return false, nil
		}
	}
	missing, err := s.missingPairs(ctx, unresolved, true)
	if err != nil {
		return false, err
	}
	if memo != nil {
		for _, p := range unresolved {
			memo[p] = true
		}
		for _, p := range missing {
			memo[p] = false
		}
	}
	return len(missing) == 0, nil
}

// missingPairs returns the pairs nothing satisfies: the shortId is not
// in its owner's set and the owner is not deleted. The pairs of an owner
// are looked up in one registry read. A failed lookup leaves its pairs
// missing and is returned as err; with ctx done nothing is returned
// but the error.
func (s *Store) missingPairs(ctx context.Context, pairs []types.DataVersionPair, allowSpaceRead bool) (missing []types.DataVersionPair, err error) {
	return s.missingPairsIn(ctx, s.reg, pairs, allowSpaceRead)
}

// missingPairsIn is missingPairs against reg, a view of the registry.
func (s *Store) missingPairsIn(ctx context.Context, reg *types.LiveRegistry, pairs []types.DataVersionPair, allowSpaceRead bool) (missing []types.DataVersionPair, err error) {
	var buf [8]string
	for i, p := range pairs {
		if slices.ContainsFunc(pairs[:i], func(q types.DataVersionPair) bool { return q.TypeId == p.TypeId }) {
			continue
		}
		ids := buf[:0]
		for _, q := range pairs[i:] {
			if q.TypeId == p.TypeId && !slices.Contains(ids, q.ShortId) {
				ids = append(ids, q.ShortId)
			}
		}
		unknown, kerr := reg.KnownShortIds(ctx, p.TypeId, ids)
		if len(unknown) == 0 && kerr == nil {
			continue
		}
		if kerr != nil && ctx.Err() != nil {
			return nil, kerr
		}
		if s.isDefinitionDeletedMode(ctx, p.TypeId, allowSpaceRead) {
			continue
		}
		err = cmp.Or(err, kerr)
		for _, id := range unknown {
			missing = append(missing, types.DataVersionPair{TypeId: p.TypeId, ShortId: id})
		}
		if cerr := ctx.Err(); cerr != nil {
			return nil, cerr
		}
	}
	return missing, err
}

func (s *Store) isDefinitionDeleted(ctx context.Context, typeId string) bool {
	return s.isDefinitionDeletedMode(ctx, typeId, true)
}

func (s *Store) isDefinitionDeletedMode(ctx context.Context, typeId string, allowSpaceRead bool) bool {
	if typeId == "" {
		return false
	}
	if _, ok := s.deletedDefs.Load(typeId); ok {
		return true
	}
	s.mu.Lock()
	metaColl := s.metaColl
	s.mu.Unlock()
	if metaColl == nil && allowSpaceRead {
		metaColl, _ = s.metaCollection(ctx)
	} else if metaColl == nil && s.db != nil {
		metaColl, _ = s.db.OpenCollection(ctx, crdt.MetaCollectionName)
	}
	if metaColl != nil {
		if _, deleted, merr := crdt.MetaStatus(ctx, metaColl, typeId, s.spaceId); merr == nil && deleted {
			s.deletedDefs.Store(typeId, true)
			return true
		}
	}
	if allowSpaceRead && s.cs != nil {
		if deleted, err := s.TreeDeleted(ctx, typeId); err == nil && deleted {
			s.deletedDefs.Store(typeId, true)
			return true
		}
	}
	return false
}

func (s *Store) isRuntimeDatasetOwnerDeleted(ctx context.Context, dataset string, pairs []types.DataVersionPair) bool {
	return s.isRuntimeDatasetOwnerDeletedMode(ctx, dataset, pairs, true)
}

func (s *Store) isRuntimeDatasetOwnerDeletedMode(ctx context.Context, dataset string, pairs []types.DataVersionPair, allowSpaceRead bool) bool {
	for _, p := range pairs {
		if p.TypeId != "" && strings.HasPrefix(dataset, p.TypeId+"_") && s.isDefinitionDeletedMode(ctx, p.TypeId, allowSpaceRead) {
			return true
		}
	}
	if i := strings.IndexByte(dataset, '_'); i > 0 {
		return s.isDefinitionDeletedMode(ctx, dataset[:i], allowSpaceRead)
	}
	return false
}

// replayParked decodes the parked payload, fills the envelope from
// the row, and applies through the source object — bypassing the
// gate so we don't immediately re-park.
func (s *Store) replayParked(ctx context.Context, row DetachedRow) error {
	codec := object.AcquireCodec()
	defer object.ReleaseCodec(codec, len(row.Payload))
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

	if !s.definitionsKnown(ctx, decoded.DataVersion) {
		return fmt.Errorf("drain: %s: a definition it names is not here", row.ChangeId)
	}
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
			_ = s.cache.RemoveSame(context.Background(), row.ObjectId, obj)
			if obj, err = s.Get(ctx, row.ObjectId); err != nil {
				return fmt.Errorf("drain: reload %s: %w", row.ObjectId, err)
			}
		}
		err = obj.ApplyClaimed(ctx, decoded, func(txCtx context.Context) (bool, error) {
			return s.claimDetachedInColl(txCtx, detColl, row.ObjectId, row.ChangeId)
		})
		if errors.Is(err, object.ErrClosed) {
			_ = s.cache.RemoveSame(context.Background(), row.ObjectId, obj)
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

// definitionsKnown checks every definition a parked change was written
// against. Its row names only those missing when it parked, and a rebuild
// may have wiped another one since.
func (s *Store) definitionsKnown(ctx context.Context, dataVersion string) bool {
	pairs, err := types.ParseDataVersion(dataVersion)
	if err != nil {
		return true
	}
	missing, err := s.missingPairs(ctx, pairs, true)
	return err == nil && len(missing) == 0
}

func (s *Store) replayParkedGroup(ctx context.Context, objectId string, group []DetachedRow) (anyDrained bool) {
	detColl, err := s.Detached(ctx)
	if err != nil {
		return false
	}
	claimed := make([]object.ClaimedChange, 0, len(group))
	codecs := make([]*object.Codec, 0, len(group))
	rawLens := make([]int, 0, len(group))
	defer func() {
		for i, c := range codecs {
			object.ReleaseCodec(c, rawLens[i])
		}
	}()
	perRow := false
	for _, row := range group {
		c := object.AcquireCodec()
		codecs = append(codecs, c)
		rawLens = append(rawLens, len(row.Payload))
		decoded, derr := c.Decode(row.Payload)
		if derr != nil || !s.definitionsKnown(ctx, decoded.DataVersion) {
			perRow = true
			break
		}
		decoded.SpaceId = row.SpaceId
		decoded.ObjectId = row.ObjectId
		decoded.ChangeId = row.ChangeId
		decoded.AddSeq = row.AddSeq
		decoded.Timestamp = row.Timestamp
		decoded.VersionId = crdt.VersionId(row.OrderId)
		changeId := row.ChangeId
		claimed = append(claimed, object.ClaimedChange{
			Change: decoded,
			ClaimInTx: func(txCtx context.Context) (bool, error) {
				return s.claimDetachedInColl(txCtx, detColl, objectId, changeId)
			},
		})
	}

	if !perRow && len(claimed) > 0 {
		isCat := s.catalogChangeFor(objectId)
		var (
			totalCommitted int
			lastObj        *object.Object
			fallbackStart  = -1
		)
		for subStart := 0; subStart < len(claimed); {
			subEnd := subStart
			for subEnd < len(claimed) {
				subEnd++
				if isCat(claimed[subEnd-1].Change.Dataset) {
					break
				}
			}
			sub := claimed[subStart:subEnd]
			doneSub := false
			for retries := 0; retries <= maxForeignRetries; retries++ {
				obj, gerr := s.Get(ctx, objectId)
				if gerr != nil {
					if treeDeleted(gerr) {
						for _, row := range group[subStart:] {
							_ = s.Unpark(ctx, objectId, row.ChangeId)
						}
					}
					if totalCommitted > 0 && lastObj != nil {
						s.restoreDeferredAfterDrain(ctx, lastObj, objectId)
					}
					return totalCommitted > 0
				}
				stale := false
				unknown := false
				for i := range sub {
					ds := sub[i].Change.Dataset
					if s.controllerStaleFor(obj.Controller(), ds) {
						if _, known := s.catalog.lookup(ds); !known && !obj.Controller().HasDataset(ds) {
							unknown = true
							break
						}
						stale = true
					}
				}
				if unknown {
					fallbackStart = subStart
					break
				}
				if stale {
					_ = s.cache.RemoveSame(context.Background(), objectId, obj)
					if obj, gerr = s.Get(ctx, objectId); gerr != nil {
						if treeDeleted(gerr) {
							for _, row := range group[subStart:] {
								_ = s.Unpark(ctx, objectId, row.ChangeId)
							}
						}
						if totalCommitted > 0 && lastObj != nil {
							s.restoreDeferredAfterDrain(ctx, lastObj, objectId)
						}
						return totalCommitted > 0
					}
				}
				committed, berr := obj.ApplyClaimedBatch(ctx, sub)
				if errors.Is(berr, object.ErrClosed) {
					_ = s.cache.RemoveSame(context.Background(), objectId, obj)
					continue
				}
				totalCommitted += committed
				lastObj = obj
				if berr != nil {
					if treeDeleted(berr) {
						for _, row := range group[subStart:] {
							_ = s.Unpark(ctx, objectId, row.ChangeId)
						}
					} else {
						storeLog.Warn("drain: parked batch replay halted",
							zap.String("objectId", objectId), zap.Error(berr))
					}
					if totalCommitted > 0 {
						s.restoreDeferredAfterDrain(ctx, lastObj, objectId)
					}
					return totalCommitted > 0
				}
				doneSub = true
				break
			}
			if fallbackStart >= 0 {
				break
			}
			if !doneSub {
				if totalCommitted > 0 && lastObj != nil {
					s.restoreDeferredAfterDrain(ctx, lastObj, objectId)
				}
				return totalCommitted > 0
			}
			subStart = subEnd
		}
		if fallbackStart < 0 {
			if totalCommitted > 0 && lastObj != nil {
				s.restoreDeferredAfterDrain(ctx, lastObj, objectId)
			}
			return totalCommitted > 0
		}
		anyDrained = totalCommitted > 0
		for i := fallbackStart; i < len(group); i++ {
			row := group[i]
			if err := s.replayParked(ctx, row); err != nil {
				if treeDeleted(err) {
					for _, rem := range group[i:] {
						_ = s.Unpark(ctx, objectId, rem.ChangeId)
					}
					break
				}
				if errors.Is(err, crdt.ErrInvalidChange) {
					_ = s.Unpark(ctx, objectId, row.ChangeId)
					continue
				}
				if errors.Is(err, crdt.ErrUnknownDataset) {
					continue
				}
				storeLog.Warn("drain: parked replay halted",
					zap.String("objectId", objectId), zap.String("changeId", row.ChangeId), zap.Error(err))
				break
			}
			anyDrained = true
		}
		if anyDrained && lastObj != nil {
			s.restoreDeferredAfterDrain(ctx, lastObj, objectId)
		}
		return anyDrained
	}

	for i, row := range group {
		if err := s.replayParked(ctx, row); err != nil {
			if treeDeleted(err) {
				for _, rem := range group[i:] {
					_ = s.Unpark(ctx, objectId, rem.ChangeId)
				}
				break
			}
			if errors.Is(err, crdt.ErrInvalidChange) {
				_ = s.Unpark(ctx, objectId, row.ChangeId)
				continue
			}
			if errors.Is(err, crdt.ErrUnknownDataset) {
				continue
			}
			storeLog.Warn("drain: parked replay halted",
				zap.String("objectId", objectId), zap.String("changeId", row.ChangeId), zap.Error(err))
			break
		}
		anyDrained = true
	}
	return anyDrained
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
		obj, perr := s.resident(ctx, owner)
		if perr != nil || obj == nil {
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

// hasCreationMarker reports whether the apply emitted the one-shot
// synthetic `_ver.id` stamp for this record — the unambiguous "this
// change created the row" signal (see subscribe.projectRecords).
func hasCreationMarker(derived []crdt.Op) bool {
	return slices.ContainsFunc(derived, func(op crdt.Op) bool {
		return op.Type == crdt.OpSet && len(op.Path) == 2 &&
			op.Path[0] == crdt.VersionsKey && op.Path[1] == crdt.IdField
	})
}

func noRow(int) (*anyenc.Value, error) { return nil, nil }

func noController(int) (*anyenc.Value, error) { return nil, errNoController }

// liveRecord reports whether the apply wrote ar and left its row in place.
func liveRecord(ar *crdt.AppliedRecord) bool {
	return ar.Wrote && !ar.Deleted && ar.Id != ""
}

func capturedRows(records []crdt.AppliedRecord) subscribe.PostValueFn {
	return func(i int) (*anyenc.Value, error) {
		if i < 0 || i >= len(records) || !liveRecord(&records[i]) {
			return nil, nil
		}
		return records[i].PostDoc, nil
	}
}

// lookupLiveStored reads the row stored under storeId for an event: (nil, nil)
// when it is absent or a tombstone.
func lookupLiveStored(ctx context.Context, ctrl *crdt.Controller, dataset, storeId string) (*anyenc.Value, error) {
	v, err := ctrl.LookupStored(ctx, dataset, storeId)
	if err != nil || v == nil || v.Get(crdt.DeletedAtField) != nil {
		return nil, err
	}
	return v, nil
}

func logPostValueReadFailed(ch *crdt.Change, rowId string, err error) {
	storeLog.Warn("post-apply row read failed; live windows settle from storage or close",
		zap.String("objectId", ch.ObjectId), zap.String("dataset", ch.Dataset),
		zap.String("rowId", rowId), zap.Error(err))
}

// stampOps projects the paths of a stamp's ops from row: the value a path
// holds, or its removal.
func stampOps(ops []crdt.Op, row *anyenc.Value) []crdt.Op {
	out := make([]crdt.Op, 0, len(ops))
	for _, op := range ops {
		if len(op.Path) == 0 {
			continue
		}
		if val := row.Get(op.Path...); val != nil {
			out = append(out, crdt.Op{Type: crdt.OpSet, Path: op.Path, Payload: val})
		} else {
			out = append(out, crdt.Op{Type: crdt.OpUnset, Path: op.Path})
		}
	}
	return out
}

// carriedSeq is the apply sequence an event reports for the row it carries: the
// row's own when the row was written after the event's apply unit, seq
// otherwise. batchSeq is the unit's highest sequence in a chunk, 0 outside one.
func carriedSeq(seq, batchSeq uint64, row *anyenc.Value) uint64 {
	if row == nil {
		return seq
	}
	if rowSeq := uint64(row.GetInt(crdt.ApplySeqField)); rowSeq > max(seq, batchSeq) {
		return rowSeq
	}
	return seq
}
