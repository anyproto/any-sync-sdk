package crdt

import (
	"context"
	"errors"
	"fmt"
	"strings"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"

	"github.com/anyproto/any-sync-sdk/internal/anyencx"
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
	opIndices     []int
	getter        func(dataset, id string) *anyenc.Value
	ensureSeq     func() uint64
	projectedOnce map[siblingKey]struct{}
	captureDoc    bool
}

type recordApplyOut struct {
	rejections    []OpRejection
	derived       []Op
	landedOps     []LandedOp
	postDoc       *anyenc.Value
	siblings      []string
	projectedOnce map[siblingKey]struct{}
	created       bool
	deleted       bool
	wrote         bool
	stampEligible bool
	storedChanged bool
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
		landedOps:     mod.takeLandedOps(),
		postDoc:       mod.postDoc,
		projectedOnce: in.projectedOnce,
		created:       mod.created,
		deleted:       mod.deleted,
		wrote:         mod.wrote,
		stampEligible: mod.stampEligible,
		storedChanged: mod.storedChanged,
	}
	if mod.recordErr() != nil {
		return out, nil
	}
	if len(sink.sibling) > 0 {
		sibOut, err := c.applySiblings(ctx, siblingApplyIn{
			ch:            in.ch,
			siblings:      sink.sibling,
			ensureSeq:     in.ensureSeq,
			projectedOnce: in.projectedOnce,
		})
		if err != nil {
			return out, err
		}
		out.siblings = sibOut.touched
		out.projectedOnce = sibOut.nextOnce
		out.storedChanged = out.storedChanged || sibOut.storedChanged
	}
	return out, nil
}

type siblingApplyIn struct {
	ch            *Change
	siblings      []Sibling
	ensureSeq     func() uint64
	projectedOnce map[siblingKey]struct{}
}

type siblingApplyOut struct {
	touched       []string
	nextOnce      map[siblingKey]struct{}
	storedChanged bool
}

// applySiblings runs each Sibling as its own UpsertId on the matching collection and returns the registered datasets touched.
func (c *Controller) applySiblings(ctx context.Context, in siblingApplyIn) (out siblingApplyOut, err error) {
	out.nextOnce = in.projectedOnce
	for i := range in.siblings {
		sib := &in.siblings[i]
		if _, ok := c.handlers[sib.Dataset]; !ok {
			// Unknown dataset for this controller: silent skip
			// (Sibling.Dataset wasn't registered).
			continue
		}
		id := c.StoreId(sib.Dataset, sib.Record.Id)
		if sib.Once {
			if out.nextOnce == nil {
				out.nextOnce = make(map[siblingKey]struct{}, 2)
			}
			key := siblingKey{dataset: sib.Dataset, recordId: id}
			if _, dup := out.nextOnce[key]; dup {
				continue
			}
			out.nextOnce[key] = struct{}{}
		}
		coll, err := c.collectionForWrite(ctx, sib.Dataset)
		if err != nil {
			return siblingApplyOut{nextOnce: out.nextOnce}, err
		}
		out.touched = append(out.touched, sib.Dataset)
		mod := c.modifierPool.Get().(*recordModifier)
		mod.setSibling(in.ch, sib, in.ensureSeq)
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
		out.storedChanged = out.storedChanged || mod.storedChanged
		mod.clear()
		c.modifierPool.Put(mod)
		if err != nil {
			return siblingApplyOut{nextOnce: out.nextOnce}, err
		}
	}
	return out, nil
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
type objectStampIn struct {
	ch        *Change
	getter    func(dataset, id string) *anyenc.Value
	ensureSeq func() uint64
	res       *ApplyResult
}

func (c *Controller) applyObjectStamps(ctx context.Context, in objectStampIn) (storedChanged bool, err error) {
	ch := in.ch
	if len(c.objectStampers) == 0 || !ch.Route.stampsObject() || ch.ObjectId == "" {
		return false, nil
	}
	for i := range c.objectStampers {
		st := &c.objectStampers[i]
		if st.dataset == ch.Dataset || st.absent {
			continue
		}
		sink := c.sinkPool.Get().(*Sink)
		st.stamper.StampObject(&ChangeCtx{Change: ch, Get: in.getter}, sink)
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
			return storedChanged, err
		}
		stampCh := *ch
		stampCh.TraceIds = nil
		sib := Sibling{Dataset: st.dataset, Record: RecordChange{Id: ch.ObjectId, Ops: ops}}
		mod := c.modifierPool.Get().(*recordModifier)
		mod.setSibling(&stampCh, &sib, func() uint64 {
			if stampCh.ApplySeq == 0 && in.ensureSeq != nil {
				stampCh.ApplySeq = in.ensureSeq()
			}
			if ch.ApplySeq == 0 {
				ch.ApplySeq = stampCh.ApplySeq
			}
			return stampCh.ApplySeq
		})
		mod.captureDoc = c.postDocFilter != nil && c.postDocFilter(st.dataset, ch.ObjectId)
		_, err = coll.UpdateId(ctx, ch.ObjectId, mod)
		taken := mod.takeTakenOps()
		postDoc := mod.postDoc
		storedChanged = storedChanged || mod.storedChanged
		mod.clear()
		c.modifierPool.Put(mod)
		if errors.Is(err, anystore.ErrDocNotFound) {
			st.absent = true
			continue
		}
		if err != nil {
			return storedChanged, fmt.Errorf("crdt: object stamp %q: %w", st.dataset, err)
		}
		if len(taken) == 0 {
			continue
		}
		in.res.ObjectStamps = append(in.res.ObjectStamps, ObjectStamp{
			Dataset: st.dataset,
			RowId:   ch.ObjectId,
			Ops:     taken,
			PostDoc: postDoc,
		})
	}
	return storedChanged, nil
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
	handler   Handler
	ch        *Change
	id        string
	recVal    RecordChange
	rec       *RecordChange
	opIndices []int
	sink      *Sink
	ensureSeq func() uint64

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

	// rejections collects per-op handler errors during BeforeCreate /
	// BeforeModify drops. Whole-record drops use recordedErr and
	// surface as an OpIndex=-1 rejection.
	rejections []OpRejection

	// appliedDerived collects the extra ops that landed on the record
	// outside of rc.Ops: handler-emitted sink.derived stamps and the
	// modifier's own auto-stamped record fields (_ver.id on create).
	appliedDerived      []Op
	appliedDerivedArena *anyenc.Arena
	landedOps           []LandedOp

	captureDoc    bool
	postDoc       *anyenc.Value
	created       bool
	deleted       bool
	wrote         bool
	stampEligible bool
	storedChanged bool
	takenOps      []Op
	doc           *anyenc.Value
}

func (m *recordModifier) set(in recordApplyIn, sink *Sink) {
	m.handler = in.handler
	m.ch = in.ch
	m.id = in.id
	if in.rc != nil {
		m.recVal = *in.rc
		m.rec = &m.recVal
	} else {
		m.recVal = RecordChange{}
		m.rec = nil
	}
	m.opIndices = in.opIndices
	m.sink = sink
	m.getter = in.getter
	m.ensureSeq = in.ensureSeq
	m.captureDoc = in.captureDoc
	m.keyedObject = ""
	m.siblingMode = false
	m.siblingRec = nil
	m.recordedErr = nil
	m.rejections = m.rejections[:0]
	m.appliedDerived = m.appliedDerived[:0]
	m.appliedDerivedArena = nil
	m.landedOps = m.landedOps[:0]
	m.postDoc = nil
	m.created = false
	m.deleted = false
	m.wrote = false
	m.stampEligible = false
	m.storedChanged = false
	m.takenOps = m.takenOps[:0]
	m.doc = nil
}

// stampObject records the owning object on a row of a keyed dataset.
func (m *recordModifier) stampObject(a *anyenc.Arena, doc *anyenc.Value) {
	if m.keyedObject != "" {
		doc.Set(ObjectIdField, a.NewString(m.keyedObject))
	}
}

func (m *recordModifier) setSibling(ch *Change, sib *Sibling, ensureSeq func() uint64) {
	m.handler = nil
	m.ch = ch
	m.id = sib.Record.Id
	m.recVal = RecordChange{}
	m.rec = nil
	m.opIndices = nil
	m.sink = nil
	m.getter = nil
	m.ensureSeq = ensureSeq
	m.captureDoc = false
	m.keyedObject = ""
	m.siblingMode = true
	m.siblingRec = &sib.Record
	m.recordedErr = nil
	m.rejections = m.rejections[:0]
	m.appliedDerived = m.appliedDerived[:0]
	m.appliedDerivedArena = nil
	m.landedOps = m.landedOps[:0]
	m.postDoc = nil
	m.created = false
	m.deleted = false
	m.wrote = false
	m.stampEligible = false
	m.storedChanged = false
	m.takenOps = m.takenOps[:0]
	m.doc = nil
}

func (m *recordModifier) clear() {
	m.handler = nil
	m.ch = nil
	m.id = ""
	m.recVal = RecordChange{}
	m.rec = nil
	m.opIndices = nil
	m.sink = nil
	m.getter = nil
	m.ensureSeq = nil
	m.captureDoc = false
	m.keyedObject = ""
	m.siblingRec = nil
	m.recordedErr = nil
	m.rejections = m.rejections[:0]
	m.appliedDerived = m.appliedDerived[:0]
	m.appliedDerivedArena = nil
	m.landedOps = m.landedOps[:0]
	m.postDoc = nil
	m.created = false
	m.deleted = false
	m.wrote = false
	m.stampEligible = false
	m.storedChanged = false
	m.takenOps = m.takenOps[:0]
	m.doc = nil
}

func (m *recordModifier) origOpIndex(idx int) int {
	if idx >= 0 && idx < len(m.opIndices) {
		return m.opIndices[idx]
	}
	return idx
}

func (m *recordModifier) resolveSeq() uint64 {
	if m.ch.ApplySeq == 0 && m.ensureSeq != nil {
		m.ch.ApplySeq = m.ensureSeq()
	}
	return m.ch.ApplySeq
}

func (m *recordModifier) takeLandedOps() []LandedOp {
	if len(m.landedOps) == 0 {
		return nil
	}
	out := make([]LandedOp, len(m.landedOps))
	copy(out, m.landedOps)
	m.landedOps = m.landedOps[:0]
	return out
}

func (m *recordModifier) takeTakenOps() []Op {
	if len(m.takenOps) == 0 {
		return nil
	}
	out := make([]Op, len(m.takenOps))
	copy(out, m.takenOps)
	m.takenOps = m.takenOps[:0]
	return out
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
				stampApplySeq(a, existing, m.resolveSeq())
				updateTraces(a, existing, *ch)
				m.storedChanged = true
				return existing, true, nil
			}
			if updateTracesNoVerChange(a, existing, *ch) {
				stampAddSeq(a, existing, ch.AddSeq)
				stampApplySeq(a, existing, m.resolveSeq())
				m.storedChanged = true
				return existing, true, nil
			}
			return existing, false, nil
		}
		m.doc = existing
		ctx := &ChangeCtx{Change: ch, Before: existing, Get: m.getter}
		if err := m.handler.BeforeDelete(ctx, rc, m.sink); err != nil {
			m.recordedErr = err
			m.rejections = append(m.rejections, OpRejection{OpIndex: -1, Err: err})
			return nil, false, errRecordDropped
		}
		m.resolveSeq()
		tomb := newTombstone(a, m.id, *ch, existing)
		m.stampObject(a, tomb)
		updateTraces(a, tomb, *ch)
		m.wrote = true
		m.deleted = true
		m.stampEligible = true
		m.storedChanged = true
		return tomb, true, nil
	}

	// Detect new record: UpsertId pre-creates {id: ...} but no _ver.
	creating := existing.Get(VersionsKey) == nil

	if creating {
		ver := a.NewObject()
		ver.Set(IdField, a.NewString(string(ch.VersionId)))
		existing.Set(VersionsKey, ver)
		m.stampObject(a, existing)
		m.appliedDerived = append(m.appliedDerived, Op{
			Type:    OpSet,
			Path:    []string{VersionsKey, IdField},
			Payload: m.derivedArena().NewString(string(ch.VersionId)),
		})
		if m.keyedObject != "" {
			objPath := []string{ObjectIdField}
			m.appliedDerived = append(m.appliedDerived, Op{
				Type:    OpSet,
				Path:    objPath,
				Payload: m.derivedArena().NewString(m.keyedObject),
			})
			m.landedOps = append(m.landedOps, LandedOp{Type: OpSet, Path: objPath})
		}

		if ch.Route.runsCreateModify() {
			ctx := &ChangeCtx{Change: ch, Before: nil, Get: m.getter}
			if err := m.handler.BeforeCreate(ctx, rc, m.sink); err != nil {
				m.recordedErr = err
				m.rejections = append(m.rejections, OpRejection{OpIndex: -1, Err: err})
				return nil, false, errRecordDropped
			}
			for _, rej := range m.sink.rejected {
				rej.OpIndex = m.origOpIndex(rej.OpIndex)
				m.rejections = append(m.rejections, rej)
			}
			m.sink.rejected = m.sink.rejected[:0]
		}
		m.created = true
		m.wrote = true
		m.stampEligible = true
		m.storedChanged = true
		for i := range rc.Ops {
			if lop, ok := applyOp(a, existing, *ch, rc.Ops[i]); ok {
				m.landedOps = append(m.landedOps, lop)
			}
		}
		m.drainDerivedTo(a, existing, ch)
	} else if isTombstone(existing) {
		m.absorbTombstone(existing)
		m.rejections = append(m.rejections, OpRejection{OpIndex: -1, Err: ErrRecordDeleted})
		if rc.Upsert && lowerCreationMarker(a, existing, ch.VersionId) {
			stampAddSeq(a, existing, ch.AddSeq)
			stampApplySeq(a, existing, m.resolveSeq())
			updateTraces(a, existing, *ch)
			m.storedChanged = true
			return existing, true, nil
		}
		return existing, false, nil
	} else {
		markerLowered := rc.Upsert && lowerCreationMarker(a, existing, ch.VersionId)
		m.doc = existing
		ctx := &ChangeCtx{Change: ch, Before: existing, Get: m.getter}
		for i := range rc.Ops {
			op := &rc.Ops[i]
			if !ch.Route.runsCreateModify() {
				if ch.IsSynced() && !isZeroIncOp(*op) {
					m.stampEligible = true
				}
				if lop, ok := applyOp(a, existing, *ch, *op); ok {
					m.landedOps = append(m.landedOps, lop)
					m.wrote = true
				}
				continue
			}
			m.beforeModifyApply(a, ctx, op, m.origOpIndex(i))
		}
		if m.drainDerivedTo(a, existing, ch) {
			m.wrote = true
		}
		if markerLowered {
			m.wrote = true
		}
		if !m.wrote {
			if updateTracesNoVerChange(a, existing, *ch) {
				stampAddSeq(a, existing, ch.AddSeq)
				stampApplySeq(a, existing, m.resolveSeq())
				m.storedChanged = true
				return existing, true, nil
			}
			return existing, false, nil
		}
		m.storedChanged = true
	}

	stampAddSeq(a, existing, ch.AddSeq)
	stampApplySeq(a, existing, m.resolveSeq())
	compactVersions(existing)
	updateTraces(a, existing, *ch)
	if m.wrote && m.captureDoc {
		m.postDoc = anyencx.Clone(existing)
	}
	return existing, true, nil
}

// beforeModifyApply runs BeforeModify and salvages multi-field ops per-key on rejection.
func (m *recordModifier) beforeModifyApply(a *anyenc.Arena, ctx *ChangeCtx, op *Op, opIndex int) {
	existing := m.doc
	isMultiField := (op.Type == OpSet || op.Type == OpUnset) && len(op.Path) == 0 &&
		op.Payload != nil && op.Payload.Type() == anyenc.TypeObject

	err := m.handler.BeforeModify(ctx, m.rec, op, m.sink)
	if err == nil {
		if m.ch.IsSynced() && !isZeroIncOp(*op) {
			m.stampEligible = true
		}
		if lop, ok := applyOp(a, existing, *m.ch, *op); ok {
			m.landedOps = append(m.landedOps, lop)
			m.wrote = true
		}
		return
	}
	if !isMultiField {
		m.rejections = append(m.rejections, OpRejection{OpIndex: opIndex, Err: err})
		return
	}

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
	if m.ch.IsSynced() {
		m.stampEligible = true
	}
	if lop, ok := applyOp(a, existing, *m.ch, Op{Type: op.Type, Payload: kept}); ok {
		m.landedOps = append(m.landedOps, lop)
		m.wrote = true
	}
}

func isZeroIncOp(op Op) bool {
	if op.Type != OpInc {
		return false
	}
	return op.Payload == nil || op.Payload.Type() != anyenc.TypeNumber || op.Payload.GetFloat64() == 0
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
				stampApplySeq(a, existing, m.resolveSeq())
				updateTraces(a, existing, *ch)
				m.storedChanged = true
				return existing, true, nil
			}
			if updateTracesNoVerChange(a, existing, *ch) {
				stampAddSeq(a, existing, ch.AddSeq)
				stampApplySeq(a, existing, m.resolveSeq())
				m.storedChanged = true
				return existing, true, nil
			}
			return existing, false, nil
		}
		m.resolveSeq()
		tomb := newTombstone(a, m.id, *ch, existing)
		m.stampObject(a, tomb)
		updateTraces(a, tomb, *ch)
		m.wrote = true
		m.deleted = true
		m.stampEligible = true
		m.storedChanged = true
		return tomb, true, nil
	}

	creating := existing.Get(VersionsKey) == nil
	markerLowered := false
	if creating {
		ver := a.NewObject()
		ver.Set(IdField, a.NewString(string(ch.VersionId)))
		existing.Set(VersionsKey, ver)
		m.stampObject(a, existing)
	} else if isTombstone(existing) {
		if rc.Upsert && lowerCreationMarker(a, existing, ch.VersionId) {
			stampAddSeq(a, existing, ch.AddSeq)
			stampApplySeq(a, existing, m.resolveSeq())
			updateTraces(a, existing, *ch)
			m.storedChanged = true
			return existing, true, nil
		}
		return existing, false, nil
	} else if rc.Upsert {
		markerLowered = lowerCreationMarker(a, existing, ch.VersionId)
	}

	for i := range rc.Ops {
		lop, took := applyOp(a, existing, *ch, rc.Ops[i])
		if took {
			m.wrote = true
			m.takenOps = append(m.takenOps, trimSiblingOp(m, rc.Ops[i], lop))
		}
	}
	if !creating && !markerLowered && !m.wrote {
		if updateTracesNoVerChange(a, existing, *ch) {
			stampAddSeq(a, existing, ch.AddSeq)
			stampApplySeq(a, existing, m.resolveSeq())
			m.storedChanged = true
			return existing, true, nil
		}
		return existing, false, nil
	}
	stampAddSeq(a, existing, ch.AddSeq)
	stampApplySeq(a, existing, m.resolveSeq())
	compactVersions(existing)
	updateTraces(a, existing, *ch)
	if m.wrote && m.captureDoc {
		m.postDoc = anyencx.Clone(existing)
	}
	m.storedChanged = true
	return existing, true, nil
}

// drainDerivedTo applies and clears Sink.derived against target, keeping only derived ops that landed.
func (m *recordModifier) drainDerivedTo(a *anyenc.Arena, target *anyenc.Value, ch *Change) bool {
	if m.sink == nil || len(m.sink.derived) == 0 {
		return false
	}
	landedAny := false
	for i := range m.sink.derived {
		if lop, ok := applyOp(a, target, *ch, m.sink.derived[i]); ok {
			m.appliedDerived = append(m.appliedDerived, m.sink.derived[i])
			m.landedOps = append(m.landedOps, lop)
			landedAny = true
		}
	}
	m.sink.derived = m.sink.derived[:0]
	return landedAny
}

func trimSiblingOp(m *recordModifier, op Op, lop LandedOp) Op {
	if len(op.Path) > 0 || op.Payload == nil || op.Payload.Type() != anyenc.TypeObject {
		return op
	}
	obj, _ := op.Payload.Object()
	if len(lop.MultiKeys) == obj.Len() {
		return op
	}
	da := m.derivedArena()
	trimmed := da.NewObject()
	for _, k := range lop.MultiKeys {
		if v := op.Payload.Get(k); v != nil {
			trimmed.Set(k, v)
		}
	}
	return Op{Type: op.Type, Payload: trimmed}
}

// Compile-time check that recordModifier satisfies query.Modifier.
var _ query.Modifier = (*recordModifier)(nil)
