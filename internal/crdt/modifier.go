package crdt

import (
	"context"
	"errors"
	"fmt"
	"slices"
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

type preVerHeadKey struct {
	dataset  string
	recordId string
	head     string
}

type preVerCache struct {
	createdOne siblingKey
	hasCreated bool
	created    map[siblingKey]struct{}
	byHead     map[preVerHeadKey]*anyenc.Value
	arena      *anyenc.Arena
}

// markCreated records that recordId in ds was newly created in the current change so later ops see empty pre-change versions.
func (p *preVerCache) markCreated(ds, id string) {
	k := siblingKey{dataset: ds, recordId: id}
	if !p.hasCreated {
		p.createdOne = k
		p.hasCreated = true
		return
	}
	if p.createdOne == k {
		return
	}
	if p.created == nil {
		p.created = make(map[siblingKey]struct{}, 2)
	}
	p.created[k] = struct{}{}
}

// isCreated reports whether recordId in ds was created earlier in the current change.
func (p *preVerCache) isCreated(ds, id string) bool {
	if !p.hasCreated {
		return false
	}
	k := siblingKey{dataset: ds, recordId: id}
	if p.createdOne == k {
		return true
	}
	_, ok := p.created[k]
	return ok
}

// allocArena lazily allocates the arena holding cloned pre-change _ver subtrees.
func (p *preVerCache) allocArena() *anyenc.Arena {
	if p.arena == nil {
		p.arena = &anyenc.Arena{}
	}
	return p.arena
}

// reset clears cached pre-change snapshots before returning p to Controller.pvcPool.
func (p *preVerCache) reset() {
	p.createdOne = siblingKey{}
	p.hasCreated = false
	clear(p.created)
	clear(p.byHead)
	p.arena = nil
}

// resolveHead returns the cached pre-change _ver snapshot for k, cloning only {"*", head} on first access.
func (p *preVerCache) resolveHead(k preVerHeadKey, creating bool, existing *anyenc.Value) *anyenc.Value {
	if creating || p.isCreated(k.dataset, k.recordId) {
		p.markCreated(k.dataset, k.recordId)
		return nil
	}
	if p.byHead != nil {
		if pv, seen := p.byHead[k]; seen {
			return pv
		}
	} else {
		p.byHead = make(map[preVerHeadKey]*anyenc.Value, 4)
	}
	var curVer *anyenc.Value
	if existing != nil {
		curVer = existing.Get(VersionsKey)
	}
	cloned := cloneHeadVer(p.allocArena, curVer, k.head)
	p.byHead[k] = cloned
	return cloned
}

// cloneHeadVer clones only root "*" and curVer[head] in linear time via Arena.Copy.
func cloneHeadVer(allocArena func() *anyenc.Arena, curVer *anyenc.Value, head string) *anyenc.Value {
	if curVer == nil || curVer.Type() != anyenc.TypeObject {
		return nil
	}
	if head == "" {
		return allocArena().Copy(curVer)
	}
	def := curVer.Get(defaultKey)
	hv := curVer.Get(head)
	if def == nil && hv == nil {
		return nil
	}
	arena := allocArena()
	out := arena.NewObject()
	if def != nil {
		out.Set(defaultKey, arena.Copy(def))
	}
	if hv != nil {
		out.Set(head, arena.Copy(hv))
	}
	return out
}

type recordApplyIn struct {
	coll          anystore.Collection
	handler       Handler
	finalizer     func(*anyenc.Arena, *anyenc.Value) []LandedOp
	setRules      setPathRules
	pvc           *preVerCache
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
			pvc:           in.pvc,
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
	pvc           *preVerCache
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
		mod.setRules = c.setRules[sib.Dataset]
		mod.pvc = in.pvc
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

type objectStampIn struct {
	ch        *Change
	pvc       *preVerCache
	getter    func(dataset, id string) *anyenc.Value
	ensureSeq func() uint64
	res       *ApplyResult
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
		ops := slices.Clone(sink.derived)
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
		mod.setRules = c.setRules[st.dataset]
		mod.pvc = in.pvc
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
	finalizer func(*anyenc.Arena, *anyenc.Value) []LandedOp
	pvc       *preVerCache
	ch        *Change
	rec       *RecordChange
	sink      *Sink
	ensureSeq func() uint64

	// getter backs ChangeCtx.Get for the handler hooks; nil in sibling
	// mode (siblings run no hooks).
	getter func(dataset, id string) *anyenc.Value

	siblingRec *RecordChange

	// recordedErr is the first error that aborted Modify; ApplyChange
	// reads it after UpsertId returns.
	recordedErr error

	appliedDerivedArena *anyenc.Arena
	postDoc             *anyenc.Value
	doc                 *anyenc.Value
	preVerDoc           *anyenc.Value
	dataset             string
	id                  string

	// keyedObject is the object a row of a keyed dataset is stamped
	// with (ObjectIdField); empty for every other dataset.
	keyedObject string

	opIndices []int

	// rejections collects per-op handler errors during BeforeCreate /
	// BeforeModify drops. Whole-record drops use recordedErr and
	// surface as an OpIndex=-1 rejection.
	rejections []OpRejection

	// appliedDerived collects the extra ops that landed on the record
	// outside of rc.Ops: handler-emitted sink.derived stamps and the
	// modifier's own auto-stamped record fields (_ver.id on create).
	appliedDerived []Op

	landedOps []LandedOp
	takenOps  []Op
	recVal    RecordChange
	setRules  setPathRules

	// siblingMode: when true, the modifier is applying siblingRec
	// without invoking handler hooks.
	siblingMode bool

	captureDoc     bool
	markStamp      bool
	created        bool
	deleted        bool
	wrote          bool
	stampEligible  bool
	storedChanged  bool
	preVerCreating bool
}

func (m *recordModifier) set(in recordApplyIn, sink *Sink) {
	m.handler = in.handler
	m.finalizer = in.finalizer
	m.setRules = in.setRules
	m.pvc = in.pvc
	m.ch = in.ch
	if in.ch != nil {
		m.dataset = in.ch.Dataset
	} else {
		m.dataset = ""
	}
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
	m.markStamp = false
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
	m.preVerDoc = nil
	m.preVerCreating = false
}

// stampObject records the owning object on a row of a keyed dataset.
func (m *recordModifier) stampObject(a *anyenc.Arena, doc *anyenc.Value) {
	if m.keyedObject != "" {
		doc.Set(ObjectIdField, a.NewString(m.keyedObject))
	}
}

func (m *recordModifier) setSibling(ch *Change, sib *Sibling, ensureSeq func() uint64) {
	m.handler = nil
	m.finalizer = nil
	m.setRules = setPathRules{}
	m.pvc = nil
	m.ch = ch
	m.dataset = sib.Dataset
	m.id = sib.Record.Id
	m.recVal = RecordChange{}
	m.rec = nil
	m.opIndices = nil
	m.sink = nil
	m.getter = nil
	m.ensureSeq = ensureSeq
	m.captureDoc = false
	m.markStamp = false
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
	m.preVerDoc = nil
	m.preVerCreating = false
}

func (m *recordModifier) clear() {
	m.handler = nil
	m.finalizer = nil
	m.setRules = setPathRules{}
	m.pvc = nil
	m.ch = nil
	m.dataset = ""
	m.id = ""
	m.recVal = RecordChange{}
	m.rec = nil
	m.opIndices = nil
	m.sink = nil
	m.getter = nil
	m.ensureSeq = nil
	m.captureDoc = false
	m.markStamp = false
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
	m.preVerDoc = nil
	m.preVerCreating = false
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
	out := slices.Clone(m.landedOps)
	m.landedOps = m.landedOps[:0]
	return out
}

func (m *recordModifier) takeTakenOps() []Op {
	if len(m.takenOps) == 0 {
		return nil
	}
	out := slices.Clone(m.takenOps)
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
	out := slices.Clone(m.rejections)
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
	out := slices.Clone(m.appliedDerived)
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
			// It stamps where it lands before the delete, so it does here too.
			m.stampEligible = ch.IsSynced()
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
		m.preVerCreating = true
		m.preVerDoc = nil
		if m.pvc != nil {
			m.pvc.markCreated(m.dataset, m.id)
		}
		m.markStamp = false
		ac := applyCtx{arena: a, rec: existing, preVerMod: m, rules: m.setRules, ch: *ch}
		for i := range rc.Ops {
			m.applyCheckedOp(&ac, rc.Ops[i], m.origOpIndex(i))
		}
		m.drainDerivedTo(&ac)
	} else if isTombstone(existing) {
		m.absorbTombstone(existing)
		// Ops that a live record rejects as malformed don't stamp it either.
		m.stampEligible = ch.IsSynced() && slices.ContainsFunc(rc.Ops, func(op Op) bool {
			_, ok := m.setRules.filterValidOp(m.derivedArena, op)
			return ok
		})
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
		m.preVerCreating = false
		m.preVerDoc = existing
		m.markStamp = true
		ac := applyCtx{arena: a, rec: existing, preVerMod: m, rules: m.setRules, ch: *ch}
		ctx := &ChangeCtx{Change: ch, Before: existing, Get: m.getter}
		for i := range rc.Ops {
			op := &rc.Ops[i]
			if !ch.Route.runsCreateModify() {
				m.applyCheckedOp(&ac, *op, m.origOpIndex(i))
				continue
			}
			m.beforeModifyApply(&ac, ctx, op, m.origOpIndex(i))
		}
		if m.drainDerivedTo(&ac) {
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

	if m.finalizer != nil {
		m.landedOps = append(m.landedOps, m.finalizer(a, existing)...)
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

// resolvePreVerHead snapshots the pre-change _ver subtree for head on first use within the change.
func (m *recordModifier) resolvePreVerHead(head string) *anyenc.Value {
	if m.pvc == nil {
		m.pvc = &preVerCache{}
	}
	k := preVerHeadKey{dataset: m.dataset, recordId: m.id, head: head}
	return m.pvc.resolveHead(k, m.preVerCreating, m.preVerDoc)
}

func (m *recordModifier) applyCheckedOp(ac *applyCtx, op Op, opIndex int) {
	if !ac.rules.active() {
		if m.markStamp && ac.ch.IsSynced() {
			m.stampEligible = true
		}
		if lop, ok := applyOpWithCtx(ac, op); ok {
			m.landedOps = append(m.landedOps, lop)
			m.wrote = true
		}
		return
	}
	isMultiField := (op.Type == OpSet || op.Type == OpUnset) && len(op.Path) == 0 &&
		op.Payload != nil && op.Payload.Type() == anyenc.TypeObject
	if !isMultiField {
		if err := ac.rules.validatePathOp(op.Type, op.Path, op.Payload); err != nil {
			m.rejections = append(m.rejections, OpRejection{OpIndex: opIndex, Err: err})
			return
		}
		if m.markStamp && ac.ch.IsSynced() {
			m.stampEligible = true
		}
		if lop, ok := applyOpWithCtx(ac, op); ok {
			m.landedOps = append(m.landedOps, lop)
			m.wrote = true
		}
		return
	}
	obj, _ := op.Payload.Object()
	var badKeys []string
	obj.Visit(func(k []byte, v *anyenc.Value) {
		key := string(k)
		if err := ac.rules.validatePathOp(op.Type, strings.Split(key, "."), v); err != nil {
			m.rejections = append(m.rejections, OpRejection{OpIndex: opIndex, Err: err})
			badKeys = append(badKeys, key)
		}
	})
	if len(badKeys) == 0 {
		if m.markStamp && ac.ch.IsSynced() {
			m.stampEligible = true
		}
		if lop, ok := applyOpWithCtx(ac, op); ok {
			m.landedOps = append(m.landedOps, lop)
			m.wrote = true
		}
		return
	}
	if len(badKeys) == obj.Len() {
		return
	}
	kept := ac.arena.NewObject()
	obj.Visit(func(k []byte, v *anyenc.Value) {
		key := string(k)
		if !slices.Contains(badKeys, key) {
			kept.Set(key, v)
		}
	})
	if m.markStamp && ac.ch.IsSynced() {
		m.stampEligible = true
	}
	if lop, ok := applyOpWithCtx(ac, Op{Type: op.Type, Payload: kept}); ok {
		m.landedOps = append(m.landedOps, lop)
		m.wrote = true
	}
}

// beforeModifyApply runs BeforeModify and salvages multi-field ops per-key on rejection.
func (m *recordModifier) beforeModifyApply(ac *applyCtx, ctx *ChangeCtx, op *Op, opIndex int) {
	isMultiField := (op.Type == OpSet || op.Type == OpUnset) && len(op.Path) == 0 &&
		op.Payload != nil && op.Payload.Type() == anyenc.TypeObject

	err := m.handler.BeforeModify(ctx, m.rec, op, m.sink)
	if err == nil {
		m.applyCheckedOp(ac, *op, opIndex)
		return
	}
	if !isMultiField {
		m.rejections = append(m.rejections, OpRejection{OpIndex: opIndex, Err: err})
		return
	}

	kept := ac.arena.NewObject()
	survivors := 0
	obj, _ := op.Payload.Object()
	obj.Visit(func(k []byte, v *anyenc.Value) {
		seg := strings.Split(string(k), ".")
		probe := Op{Type: op.Type, Path: seg, Payload: v}
		if perr := m.handler.BeforeModify(ctx, m.rec, &probe, m.sink); perr != nil {
			m.rejections = append(m.rejections, OpRejection{OpIndex: opIndex, Err: perr})
			return
		}
		if serr := ac.rules.validatePathOp(op.Type, seg, v); serr != nil {
			m.rejections = append(m.rejections, OpRejection{OpIndex: opIndex, Err: serr})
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
	if lop, ok := applyOpWithCtx(ac, Op{Type: op.Type, Payload: kept}); ok {
		m.landedOps = append(m.landedOps, lop)
		m.wrote = true
	}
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

	m.preVerCreating = creating
	if creating {
		m.preVerDoc = nil
		if m.pvc != nil {
			m.pvc.markCreated(m.dataset, m.id)
		}
	} else {
		m.preVerDoc = existing
	}
	ac := applyCtx{arena: a, rec: existing, preVerMod: m, rules: m.setRules, ch: *ch}
	for i := range rc.Ops {
		filtered, ok := ac.rules.filterValidOp(m.derivedArena, rc.Ops[i])
		if !ok {
			continue
		}
		lop, took := applyOpWithCtx(&ac, filtered)
		if took {
			m.wrote = true
			m.takenOps = append(m.takenOps, trimSiblingOp(m, filtered, lop))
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

// drainDerivedTo applies and clears Sink.derived against ac.rec, keeping only derived ops that landed.
func (m *recordModifier) drainDerivedTo(ac *applyCtx) bool {
	if m.sink == nil || len(m.sink.derived) == 0 {
		return false
	}
	landedAny := false
	for i := range m.sink.derived {
		filtered, ok := ac.rules.filterValidOp(m.derivedArena, m.sink.derived[i])
		if !ok {
			continue
		}
		if lop, ok := applyOpWithCtx(ac, filtered); ok {
			m.appliedDerived = append(m.appliedDerived, filtered)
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
