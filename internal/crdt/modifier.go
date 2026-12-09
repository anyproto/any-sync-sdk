package crdt

import (
	"context"
	"errors"
	"fmt"
	"strings"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"
)

type siblingKey struct {
	dataset  string
	recordId string
}

type recordApplyIn struct {
	coll          anystore.Collection
	handler       Handler
	ch            *Change
	id            string
	rc            *RecordChange
	getter        func(dataset, id string) *anyenc.Value
	projectedOnce map[siblingKey]struct{}
}

type recordApplyOut struct {
	rejections    []OpRejection
	derived       []Op
	siblings      []string
	projectedOnce map[siblingKey]struct{}
	wrote         bool
}

// applyRecordChange applies one RecordChange, drains Sink.Derive, and commits Sink.Project siblings (dropping queued siblings if the record handler rejects the record).
func (c *Controller) applyRecordChange(ctx context.Context, in recordApplyIn) (out recordApplyOut, err error) {
	sink := c.sinkPool.Get().(*Sink)
	mod := c.modifierPool.Get().(*recordModifier)
	mod.set(in, sink)
	mod.keyedObject = c.keyedObject(in.ch.Dataset)

	defer func() {
		mod.clear()
		c.modifierPool.Put(mod)
		sink.reset()
		c.sinkPool.Put(sink)
	}()

	opens := c.lazyOpens.Load()
	if hasDelete(in.rc.Ops) || in.rc.Upsert {
		_, err = in.coll.UpsertId(ctx, in.id, mod)
	} else {
		_, err = in.coll.UpdateId(ctx, in.id, mod)
		if errors.Is(err, anystore.ErrDocNotFound) {
			return recordApplyOut{
				rejections:    []OpRejection{{OpIndex: -1, RecordId: in.id, Err: ErrStrictSkipAbsent}},
				projectedOnce: in.projectedOnce,
			}, nil
		}
	}
	if err != nil {
		if !droppedOnly(err) {
			return recordApplyOut{}, err
		}
		if c.lazyOpens.Load() != opens {
			if err := c.reconcileOwned(ctx); err != nil {
				return recordApplyOut{}, err
			}
		}
	}

	out = recordApplyOut{
		rejections:    mod.takeRejections(),
		derived:       mod.takeDerived(),
		projectedOnce: in.projectedOnce,
		wrote:         mod.wrote,
	}
	if mod.recordErr() != nil {
		return out, nil
	}
	if len(sink.sibling) > 0 {
		sibs, nextOnce, err := c.applySiblings(ctx, in.ch, sink.sibling, in.projectedOnce)
		if err != nil {
			return out, err
		}
		out.siblings = sibs
		out.projectedOnce = nextOnce
	}
	return out, nil
}

// applySiblings runs each Sibling as its own UpsertId on the matching collection and returns the registered datasets touched.
func (c *Controller) applySiblings(ctx context.Context, ch *Change, siblings []Sibling, projectedOnce map[siblingKey]struct{}) (touched []string, nextOnce map[siblingKey]struct{}, err error) {
	nextOnce = projectedOnce
	for i := range siblings {
		sib := &siblings[i]
		if _, ok := c.handlers[sib.Dataset]; !ok {
			// Unknown dataset for this controller: silent skip
			// (Sibling.Dataset wasn't registered).
			continue
		}
		id := c.StoreId(sib.Dataset, sib.Record.Id)
		if sib.Once {
			if nextOnce == nil {
				nextOnce = make(map[siblingKey]struct{}, 2)
			}
			key := siblingKey{dataset: sib.Dataset, recordId: id}
			if _, dup := nextOnce[key]; dup {
				continue
			}
			nextOnce[key] = struct{}{}
		}
		coll, err := c.collectionForWrite(ctx, sib.Dataset)
		if err != nil {
			return nil, nextOnce, err
		}
		touched = append(touched, sib.Dataset)
		mod := c.modifierPool.Get().(*recordModifier)
		mod.setSibling(ch, sib)
		mod.id = id
		mod.keyedObject = c.keyedObject(sib.Dataset)
		op := sib.Record
		if hasDelete(op.Ops) || op.Upsert {
			_, err = coll.UpsertId(ctx, id, mod)
		} else {
			_, err = coll.UpdateId(ctx, id, mod)
			if errors.Is(err, anystore.ErrDocNotFound) {
				err = nil
			}
		}
		mod.clear()
		c.modifierPool.Put(mod)
		if err != nil {
			return nil, nextOnce, err
		}
	}
	return touched, nextOnce, nil
}

// objectStamper pairs a shared dataset with its ObjectStamper handler.
type objectStamper struct {
	dataset string
	stamper ObjectStamper
	// absent memoizes a strict update that found no row, so an object
	// that has no row in the shared dataset (tech-space and plaintext
	// objects never write one) stops paying a failed lookup per
	// change. Cleared by any change on the stamper's own dataset — the
	// only path that creates the row through this controller; a row
	// deleted behind the controller's back (re-index wipe) costs one
	// more failed lookup before the memo is set again.
	absent bool
}

// applyObjectStamps runs every registered ObjectStamper for a synced
// change on another dataset and applies what each queued to the
// object's row in the stamper's dataset — the sibling path (no hooks,
// the change's VersionId, LWW-gated per field) as a strict update:
// an absent row is not created and a tombstone is left as is. Local
// and Injected changes never stamp — their VersionIds live in other
// version domains and the shared row's derived fields are synced-
// domain. The row's `_traces` stay the row's own: the stamp runs
// without the change's TraceIds. Only the ops that took the LWW gate
// are reported on res.ObjectStamps (a gated-out stamp must not reach
// subscribers as a stale $set). Sink.Project from a stamper is ignored.
func (c *Controller) applyObjectStamps(ctx context.Context, ch *Change, getter func(dataset, id string) *anyenc.Value, res *ApplyResult) error {
	if len(c.objectStampers) == 0 || !ch.Route.stampsObject() || ch.ObjectId == "" {
		return nil
	}
	for i := range c.objectStampers {
		st := &c.objectStampers[i]
		if st.dataset == ch.Dataset || st.absent {
			continue
		}
		sink := c.sinkPool.Get().(*Sink)
		st.stamper.StampObject(&ChangeCtx{Change: ch, Get: getter}, sink)
		if len(sink.derived) == 0 {
			sink.reset()
			c.sinkPool.Put(sink)
			continue
		}
		ops := append([]Op(nil), sink.derived...)
		sink.reset()
		c.sinkPool.Put(sink)

		coll, err := c.collectionForWrite(ctx, st.dataset)
		if err != nil {
			return err
		}
		stampCh := *ch
		stampCh.TraceIds = nil
		sib := Sibling{Dataset: st.dataset, Record: RecordChange{Id: ch.ObjectId, Ops: ops}}
		mod := c.modifierPool.Get().(*recordModifier)
		mod.setSibling(&stampCh, &sib)
		_, err = coll.UpdateId(ctx, ch.ObjectId, mod)
		// Keep only the ops that took the gate: stamps on a row whose
		// leaves sit at different versions can land one and lose
		// another, and the live dispatcher ships reported payloads
		// verbatim.
		taken := ops[:0]
		for i, took := range mod.took {
			if took {
				taken = append(taken, ops[i])
			}
		}
		mod.clear()
		c.modifierPool.Put(mod)
		if errors.Is(err, anystore.ErrDocNotFound) {
			st.absent = true
			continue
		}
		if err != nil {
			return fmt.Errorf("crdt: object stamp %q: %w", st.dataset, err)
		}
		if len(taken) == 0 {
			continue
		}
		res.ObjectStamps = append(res.ObjectStamps, ObjectStamp{Dataset: st.dataset, RowId: ch.ObjectId, Ops: taken})
	}
	return nil
}

func isTombstone(r *anyenc.Value) bool {
	if r == nil {
		return false
	}
	return r.Get(DeletedAtField) != nil
}

// errRecordDropped is what Modify returns for a record the handler
// rejects. UpsertId of a new id inserts {id} when the modifier reports
// no change; an error writes nothing, and inside a transaction rolls
// back only that call.
var errRecordDropped = errors.New("crdt: record dropped")

// droppedOnly reports whether err is errRecordDropped and nothing else.
// any-store joins the callback's error with its rollback's.
func droppedOnly(err error) bool {
	for err != errRecordDropped {
		switch e := err.(type) {
		case interface{ Unwrap() []error }:
			errs := e.Unwrap()
			if len(errs) != 1 {
				return false
			}
			err = errs[0]
		case interface{ Unwrap() error }:
			err = e.Unwrap()
		default:
			return false
		}
	}
	return true
}

// recordModifier implements query.Modifier without a closure allocation
// per UpsertId call. Pulled from a Controller-scoped sync.Pool, populated
// via set or setSibling, used once, returned to the pool. All fields are
// pointers; after clear() the struct is garbage-free.
type recordModifier struct {
	handler Handler
	ch      *Change
	id      string
	rec     *RecordChange
	sink    *Sink

	// keyedObject is the object a row of a keyed dataset is stamped
	// with (ObjectIdField); empty for every other dataset.
	keyedObject string

	// getter backs ChangeCtx.Get for the handler hooks; nil in sibling
	// mode (siblings run no hooks).
	getter func(dataset, id string) *anyenc.Value

	// sibling mode: when true, the modifier is applying a Sibling.Record
	// without invoking handler hooks.
	siblingMode bool
	siblingRec  *RecordChange

	// recordedErr is the first error that aborted Modify; ApplyChange
	// reads it after UpsertId returns.
	recordedErr error

	// rejections collects per-op handler errors during BeforeModify
	// drops. Populated only when the handler rejects an op but the
	// record itself still applies; whole-record drops use
	// recordedErr instead and surface as an OpIndex=-1 rejection.
	rejections []OpRejection

	// appliedDerived collects the extra ops that landed on the record
	// outside of rc.Ops: handler-emitted sink.derived stamps (author,
	// createdAt, …) and the modifier's own auto-stamped record fields
	// (_ver.id on create). Surfaced through takeDerived so the
	// dispatcher can project them onto the wire — without them, a
	// viewer reconstructing a new record would miss every auto field.
	// Buffer is pool-recycled; payloads live on appliedDerivedArena.
	appliedDerived      []Op
	appliedDerivedArena *anyenc.Arena

	// wrote reports that Modify changed the record: it materialized,
	// at least one op reached applyOp, or a tombstone was written.
	// Rejected ops, delete-wins absorption and an idempotent re-delete
	// leave it false. In sibling mode it means at least one op took
	// the LWW gate (the record's version at the op's path is this
	// change's), and took records that per op — the object-stamp path
	// reports only the ops that took. That reading is exact for
	// $set/$unset/$incGated; $inc/$addToSet/$pull never write _ver and
	// a broad $set merged over a newer subtree keeps the survivor's
	// version, so those read as not taken (a missed report, never a
	// stale one).
	wrote bool
	took  []bool
	doc   *anyenc.Value
}

func (m *recordModifier) set(in recordApplyIn, sink *Sink) {
	m.handler = in.handler
	m.ch = in.ch
	m.id = in.id
	m.rec = in.rc
	m.sink = sink
	m.getter = in.getter
	m.keyedObject = ""
	m.siblingMode = false
	m.siblingRec = nil
	m.recordedErr = nil
	m.rejections = m.rejections[:0]
	m.appliedDerived = m.appliedDerived[:0]
	m.appliedDerivedArena = nil
	m.wrote = false
	m.took = m.took[:0]
	m.doc = nil
}

// stampObject records the owning object on a row of a keyed dataset.
func (m *recordModifier) stampObject(a *anyenc.Arena, doc *anyenc.Value) {
	if m.keyedObject != "" {
		doc.Set(ObjectIdField, a.NewString(m.keyedObject))
	}
}

func (m *recordModifier) setSibling(ch *Change, sib *Sibling) {
	m.handler = nil
	m.ch = ch
	m.id = sib.Record.Id
	m.rec = nil
	m.sink = nil
	m.getter = nil
	m.keyedObject = ""
	m.siblingMode = true
	m.siblingRec = &sib.Record
	m.recordedErr = nil
	m.rejections = m.rejections[:0]
	m.appliedDerived = m.appliedDerived[:0]
	m.appliedDerivedArena = nil
	m.wrote = false
	m.took = m.took[:0]
	m.doc = nil
}

func (m *recordModifier) clear() {
	m.handler = nil
	m.ch = nil
	m.id = ""
	m.rec = nil
	m.sink = nil
	m.getter = nil
	m.keyedObject = ""
	m.siblingRec = nil
	m.recordedErr = nil
	m.rejections = m.rejections[:0]
	m.appliedDerived = m.appliedDerived[:0]
	m.appliedDerivedArena = nil
	m.wrote = false
	m.took = m.took[:0]
	m.doc = nil
}

func (m *recordModifier) recordErr() error { return m.recordedErr }

// takeRejections returns the per-record rejections accumulated by
// the modifier and resets the buffer. The returned slice is a fresh
// copy so the caller can retain it past the next set().
func (m *recordModifier) takeRejections() []OpRejection {
	if len(m.rejections) == 0 {
		return nil
	}
	out := make([]OpRejection, len(m.rejections))
	copy(out, m.rejections)
	m.rejections = m.rejections[:0]
	return out
}

// takeDerived returns the extra ops the modifier applied beyond
// rc.Ops — handler-emitted sink.derived stamps plus the modifier's
// own auto-stamped fields (_ver.id on create). The returned slice is
// a fresh copy so the caller can retain it past the next set();
// payload pointers stay rooted on appliedDerivedArena (kept alive by
// the Op references). Returns nil when the modifier emitted no
// extras, so the common update path pays one length check.
func (m *recordModifier) takeDerived() []Op {
	if len(m.appliedDerived) == 0 {
		return nil
	}
	out := make([]Op, len(m.appliedDerived))
	copy(out, m.appliedDerived)
	m.appliedDerived = m.appliedDerived[:0]
	return out
}

// derivedArena returns the modifier-scoped arena for synthetic op
// payloads (the auto-stamped record fields). Lazily allocated on
// first use so updates don't pay for it. Cleared on set/clear so
// each record gets its own arena and we don't accidentally retain
// payloads from a previous apply.
func (m *recordModifier) derivedArena() *anyenc.Arena {
	if m.appliedDerivedArena == nil {
		m.appliedDerivedArena = &anyenc.Arena{}
	}
	return m.appliedDerivedArena
}

// Modify is the apply algorithm hot path. Branches:
//   - sibling mode: apply the Sibling's ops as a plain modify, no handler
//   - delete: handler.BeforeDelete, then write tombstone
//   - new record: handler.BeforeCreate, then apply ops + drain sink.derived
//   - existing record: per-op handler.BeforeModify with rejection-skipping,
//     then drain sink.derived
func (m *recordModifier) Modify(a *anyenc.Arena, existing *anyenc.Value) (out *anyenc.Value, modified bool, err error) {
	if m.siblingMode {
		return m.applySibling(a, existing)
	}

	rc := m.rec
	ch := m.ch

	if hasDelete(rc.Ops) {
		if isTombstone(existing) {
			m.absorbTombstone(existing)
			if rc.Upsert && lowerCreationMarker(a, existing, ch.VersionId) {
				stampAddSeq(a, existing, ch.AddSeq)
				stampApplySeq(a, existing, ch.ApplySeq)
				updateTraces(a, existing, *ch)
				return existing, true, nil
			}
			return existing, false, nil
		}
		m.doc = existing
		ctx := &ChangeCtx{Change: ch, Before: existing, Get: m.getter}
		if err := m.handler.BeforeDelete(ctx, rc, m.sink); err != nil {
			m.recordedErr = err
			m.rejections = append(m.rejections, OpRejection{OpIndex: -1, Err: err})
			return nil, false, errRecordDropped // batch keeps going
		}
		tomb := newTombstone(a, m.id, *ch, existing)
		m.stampObject(a, tomb)
		updateTraces(a, tomb, *ch)
		m.wrote = true
		return tomb, true, nil
	}

	// Detect new record: UpsertId pre-creates {id: ...} but no _ver.
	creating := existing.Get(VersionsKey) == nil

	if creating {
		// Stamp creation marker before BeforeCreate so handlers reading
		// existing see _ver.id already in place.
		ver := a.NewObject()
		ver.Set(IdField, a.NewString(string(ch.VersionId)))
		existing.Set(VersionsKey, ver)
		m.stampObject(a, existing)
		// Mirror the stamp as a synthetic derived op so the dispatcher
		// includes _ver.id in the create event. Allocates on the
		// modifier's own arena — a's lifetime ends with this Modify
		// call (any-store resets its DocBuffer), so we can't reuse
		// `ver` for the wire payload.
		m.appliedDerived = append(m.appliedDerived, Op{
			Type:    OpSet,
			Path:    []string{VersionsKey, IdField},
			Payload: m.derivedArena().NewString(string(ch.VersionId)),
		})
		if m.keyedObject != "" {
			m.appliedDerived = append(m.appliedDerived, Op{
				Type:    OpSet,
				Path:    []string{ObjectIdField},
				Payload: m.derivedArena().NewString(m.keyedObject),
			})
		}

		if ch.Route.runsCreateModify() {
			ctx := &ChangeCtx{Change: ch, Before: nil, Get: m.getter}
			if err := m.handler.BeforeCreate(ctx, rc, m.sink); err != nil {
				m.recordedErr = err
				m.rejections = append(m.rejections, OpRejection{OpIndex: -1, Err: err})
				return nil, false, errRecordDropped
			}
		}
		m.wrote = true
		for i := range rc.Ops {
			applyOp(a, existing, *ch, rc.Ops[i])
		}
		m.drainDerivedTo(a, existing, ch)
	} else if isTombstone(existing) {
		m.absorbTombstone(existing)
		// Delete-wins: none of the ops land — the tombstone is sticky.
		// Report the absorption so a local caller can tell it from a
		// successful create; remote replays discard rejections. The
		// convergence bookkeeping below is unchanged.
		m.rejections = append(m.rejections, OpRejection{OpIndex: -1, Err: ErrRecordDeleted})
		if rc.Upsert && lowerCreationMarker(a, existing, ch.VersionId) {
			stampAddSeq(a, existing, ch.AddSeq)
			updateTraces(a, existing, *ch)
			return existing, true, nil
		}
		return existing, false, nil
	} else {
		if rc.Upsert {
			lowerCreationMarker(a, existing, ch.VersionId)
		}
		m.doc = existing
		ctx := &ChangeCtx{Change: ch, Before: existing, Get: m.getter}
		for i := range rc.Ops {
			op := &rc.Ops[i]
			if !ch.Route.runsCreateModify() {
				applyOp(a, existing, *ch, *op)
				m.wrote = true
				continue
			}
			m.beforeModifyApply(a, ctx, op, i)
		}
		m.drainDerivedTo(a, existing, ch)
	}

	stampAddSeq(a, existing, ch.AddSeq)
	stampApplySeq(a, existing, ch.ApplySeq)
	updateTraces(a, existing, *ch)
	compactVersions(existing)
	return existing, true, nil
}

// beforeModifyApply runs BeforeModify and salvages multi-field ops per-key on rejection.
func (m *recordModifier) beforeModifyApply(a *anyenc.Arena, ctx *ChangeCtx, op *Op, opIndex int) {
	existing := m.doc
	isMultiField := (op.Type == OpSet || op.Type == OpUnset) && len(op.Path) == 0 &&
		op.Payload != nil && op.Payload.Type() == anyenc.TypeObject

	err := m.handler.BeforeModify(ctx, m.rec, op, m.sink)
	if err == nil {
		applyOp(a, existing, *m.ch, *op)
		m.wrote = true
		return
	}
	if !isMultiField {
		// Single-path op (or malformed payload): nothing to salvage.
		m.rejections = append(m.rejections, OpRejection{OpIndex: opIndex, Err: err})
		return
	}

	// Combined op rejected: find the offending keys by probing each
	// independently and apply the survivors as a trimmed multi-field op.
	kept := a.NewObject()
	survivors := 0
	obj, _ := op.Payload.Object()
	obj.Visit(func(k []byte, v *anyenc.Value) {
		probe := Op{Type: op.Type, Path: strings.Split(string(k), "."), Payload: v}
		if perr := m.handler.BeforeModify(ctx, m.rec, &probe, m.sink); perr != nil {
			m.rejections = append(m.rejections, OpRejection{OpIndex: opIndex, Err: perr})
			return
		}
		kept.Set(string(k), v)
		survivors++
	})
	if survivors == 0 {
		return
	}
	applyOp(a, existing, *m.ch, Op{Type: op.Type, Payload: kept})
	m.wrote = true
}

// absorbTombstone runs the optional TombstoneAbsorber hook on synced routes.
func (m *recordModifier) absorbTombstone(existing *anyenc.Value) {
	if !m.ch.Route.runsCreateModify() {
		return
	}
	if absorber, ok := m.handler.(TombstoneAbsorber); ok {
		ctx := &ChangeCtx{Change: m.ch, Before: existing, Get: m.getter}
		absorber.OnTombstoneAbsorbed(ctx, m.rec, m.sink)
	}
}

// applySibling is the modifier path for a Sibling write — no handler, no
// sink, just the same _ver stamping and apply mechanics so siblings land
// with the triggering change's VersionId.
func (m *recordModifier) applySibling(a *anyenc.Arena, existing *anyenc.Value) (out *anyenc.Value, modified bool, err error) {
	rc := m.siblingRec
	ch := m.ch

	if hasDelete(rc.Ops) {
		if isTombstone(existing) {
			if rc.Upsert && lowerCreationMarker(a, existing, ch.VersionId) {
				stampAddSeq(a, existing, ch.AddSeq)
				stampApplySeq(a, existing, ch.ApplySeq)
				updateTraces(a, existing, *ch)
				return existing, true, nil
			}
			return existing, false, nil
		}
		tomb := newTombstone(a, m.id, *ch, existing)
		m.stampObject(a, tomb)
		updateTraces(a, tomb, *ch)
		m.wrote = true
		return tomb, true, nil
	}

	if existing.Get(VersionsKey) == nil {
		ver := a.NewObject()
		ver.Set(IdField, a.NewString(string(ch.VersionId)))
		existing.Set(VersionsKey, ver)
		m.stampObject(a, existing)
	} else if isTombstone(existing) {
		if rc.Upsert && lowerCreationMarker(a, existing, ch.VersionId) {
			stampAddSeq(a, existing, ch.AddSeq)
			updateTraces(a, existing, *ch)
			return existing, true, nil
		}
		return existing, false, nil
	} else if rc.Upsert {
		lowerCreationMarker(a, existing, ch.VersionId)
	}

	for i := range rc.Ops {
		applyOp(a, existing, *ch, rc.Ops[i])
		took := opTook(existing, ch.VersionId, rc.Ops[i])
		m.took = append(m.took, took)
		m.wrote = m.wrote || took
	}
	stampAddSeq(a, existing, ch.AddSeq)
	stampApplySeq(a, existing, ch.ApplySeq)
	updateTraces(a, existing, *ch)
	compactVersions(existing)
	return existing, true, nil
}

// opTook reports whether op's write took the LWW gate: the record's
// version at the op's path (any key of a multi-field payload) is the
// change's own. Read before compactVersions, while the leaf is
// explicit. A replay of the same change reads as took — its stamp is
// the value already there.
func opTook(rec *anyenc.Value, version VersionId, op Op) bool {
	if len(op.Path) > 0 {
		return GetRecordVersion(rec, op.Path...) == version
	}
	if op.Payload == nil || op.Payload.Type() != anyenc.TypeObject {
		return false
	}
	took := false
	obj, _ := op.Payload.Object()
	obj.Visit(func(k []byte, _ *anyenc.Value) {
		if !took && GetRecordVersion(rec, strings.Split(string(k), ".")...) == version {
			took = true
		}
	})
	return took
}

// drainDerivedTo applies and clears Sink.derived against target (the
// record root). No-op when no handler is wired (sibling path) or when
// nothing was emitted.
//
// Captures the drained ops onto m.appliedDerived so the dispatcher can
// project them onto the wire. Payloads live on the handler's own arena
// (stamping handlers — stampAutoFields, SpaceIndexHandler.BeforeCreate —
// allocate a fresh &anyenc.Arena{} per call) — the Op references hold
// that arena alive past the apply call.
func (m *recordModifier) drainDerivedTo(a *anyenc.Arena, target *anyenc.Value, ch *Change) {
	if m.sink == nil || len(m.sink.derived) == 0 {
		return
	}
	for i := range m.sink.derived {
		applyOp(a, target, *ch, m.sink.derived[i])
	}
	m.appliedDerived = append(m.appliedDerived, m.sink.derived...)
	m.sink.derived = m.sink.derived[:0]
}

// Compile-time check that recordModifier satisfies query.Modifier.
var _ query.Modifier = (*recordModifier)(nil)
