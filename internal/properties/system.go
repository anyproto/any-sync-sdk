// The system properties handler — the single crdt.Handler every user
// object registers. See doc.go for the package role.

package properties

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/anyproto/any-store/v2/anyenc"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/schema"
	"github.com/anyproto/any-sync-sdk/internal/types"
	anytype "github.com/anyproto/any-sync-sdk/internal/types/any"
	collectiontype "github.com/anyproto/any-sync-sdk/internal/types/collection"
	"github.com/anyproto/any-sync-sdk/internal/types/spaceindex"
	typetype "github.com/anyproto/any-sync-sdk/internal/types/type"
)

// Dataset is the name every regular object uses for its base-scope
// property writes on its own CRDT. The handler is registered against
// a SHARED per-space collection (also called "objects") via the
// Controller's shared-collection override — every regular object's
// values land in one row in that collection, keyed by the change's
// ObjectId. Type objects don't register this handler; their own
// metadata (any.name etc.) lives in their per-type-object storage
// behind a different dataset.
//
// The row also carries the object-level `modifiedAt` / `modifiedBy`
// pair: the handler is a crdt.ObjectStamper, so a synced change on
// ANY dataset of the object (editor blocks, chat messages, runtime
// datasets) stamps them, not only writes to the row itself.
//
// See docs/data-structure.md § "Storage" — the per-space
// `objects` collection model.
const Dataset = "objects"

// HandlerVersion is a legacy opaque DataVersion label retained for test fixtures (stripped on LocalWrite; wire evolution uses FormatVersion).
const HandlerVersion = "systemPropertyHandler-v1"

// FormatVersion is the wire format version of the objects dataset (v2 splits direct membership into any.directCollections and derives any.collections).
const FormatVersion = 2

// LocalVersion is the handler's LOCAL logic version (HandlerReg.Version)
// — bumped when already-materialized rows would come out different, so
// the SDK rebuilds them from the DAG (docs/versioning.md). v6: splits
// direct collections into `any.directCollections` and derives
// `any.collections` across parent collection chains.
const LocalVersion = 6

// SystemPropertiesHandler validates property writes on every user
// object. Corresponds to the `baseProperty` handler named in
// docs/data-structure.md § "Handlers" — renamed to emphasize its
// scope (the per-space `properties` system dataset) and to
// distinguish it from typetype.PropertyHandler (which governs
// property definitions on type objects).
//
// This handler serves the SYNCED route only — it runs on DAG-borne
// changes (local writes via LocalWrite included). Account-scoped
// values arrive via the tech-space mirror's injected applies and
// local-scoped values via Object.LocalSet, neither of which invokes
// dataset handlers; their validation is writer-side. The scope check
// in validateField is what keeps the three routes path-disjoint (see
// docs/scoped-properties-proposal.md).
//
// Two validation paths, split along the local/inbound line:
//
//   - PreValidate (local writes, before the DAG): STRICT. Path syntax,
//     membership, type resolvability, unknown property, and
//     kind. The first violation rejects the WHOLE write with an
//     agent-readable *ValidationError.
//   - BeforeCreate / BeforeModify (inbound + replay, schema known):
//     DEFENSIVE per-op drop. Same checks minus the membership
//     guard (which would break out-of-order tolerance); a failing op is
//     dropped, the rest of the record still applies.
//
// Path shape for a single-path op: `[typeId, propId]`. Multi-field
// $set with empty Path expects an object payload whose keys are dotted
// "{typeId}.{propId}" pairs; same rules per key. On the pre-flight one
// failing key rejects the write; at apply time only the failing keys
// are shed and the rest of the op applies (the op drops when every
// key fails): BeforeCreate sheds them itself, a rejected modify op is
// re-probed per key by the controller. $delete is always valid; $unset
// skips membership/unknown-property checks (so removed properties can
// still be cleared), rejects static ScopeDerived 2-segment targets on
// both local and inbound paths, and refuses local/account 2-segment
// properties and broad namespaces declaring local or account properties
// on local PreValidate (keeping inbound/replay permissive so cross-tree
// arrival order and Reindex always converge).
type SystemPropertiesHandler struct {
	// Registry resolves declared kinds. May be nil — when nil the
	// handler skips kind validation entirely (passes everything),
	// which is the bring-up mode before the type system is wired.
	Registry types.Registry

	// Grants extends the local-write membership set: given what the
	// object is (its type, its collections, the markers), it returns
	// the extra namespaces the row may hold — the modules its type
	// declares datasets of. Nil grants nothing beyond the members.
	Grants func(members map[string]struct{}) []string

	// Classify reports what a definition id names (a type, a
	// collection, or nothing resolvable here) so the local write
	// pre-flight refuses a known id in the wrong slot: a collection
	// set as `any.type`, a type added to `any.directCollections`. Unknown
	// ids pass — the definition may not have synced yet; a read
	// failure fails the write closed. Nil classifies nothing.
	Classify func(ctx context.Context, id string) (OwnerKind, error)

	// ReservedCarrier reports whether a user type declares a reserved
	// module (handler.Module.Reserved). Such a type is carried only by
	// the object that is the type itself — the consumer's own install
	// root — so a local write attaching it to any other row is
	// refused. Registered types are never reserved carriers: a static
	// part is the consumer's compiled-in declaration, attachable by
	// design. Nil reserves nothing.
	ReservedCarrier func(typeId string) bool

	// SpaceIndexId is the space's derived spaceIndex object: the one
	// row whose type may be `spaceIndex`. Empty admits it on no row.
	SpaceIndexId string

	// ParentCollection returns collectionId's parent collection id (or "" when none / unknown).
	ParentCollection func(collectionId string) string

	// ValidateParent validates a non-empty collection.parentId written by a local change.
	ValidateParent func(ctx context.Context, selfId, parentId string) error
}

// New constructs a SystemPropertiesHandler bound to a Registry. Pass
// nil to disable kind validation (early bring-up).
func New(reg types.Registry) *SystemPropertiesHandler {
	return &SystemPropertiesHandler{Registry: reg}
}

// NewWithGrants is New plus the namespace-grant resolver (module
// namespaces on the objects row).
func NewWithGrants(reg types.Registry, grants func(members map[string]struct{}) []string) *SystemPropertiesHandler {
	return &SystemPropertiesHandler{Registry: reg, Grants: grants}
}

func (*SystemPropertiesHandler) Init(_ context.Context) error { return nil }

// ClassifySetPath reports how path relates to array properties declared in h.Registry.
func (h *SystemPropertiesHandler) ClassifySetPath(path []string) crdt.SetPathRelation {
	if h == nil || h.Registry == nil || len(path) == 0 {
		return crdt.SetPathNone
	}
	if len(path) >= 2 {
		kind, ok := h.Registry.LookupKind(path[0], path[1])
		if !ok || kind != schema.KindArray {
			return crdt.SetPathNone
		}
		if path[0] == anytype.TypeId && path[1] == anytype.FieldCollections {
			if props, ok := h.Registry.PropsOf(anytype.TypeId); ok {
				for _, p := range props {
					if p.Id == anytype.FieldCollections && p.EffectiveScope() == schema.ScopeDerived {
						return crdt.SetPathNone
					}
				}
			}
		}
		if len(path) == 2 {
			return crdt.SetPathSelf
		}
		return crdt.SetPathBelow
	}
	props, ok := h.Registry.PropsOf(path[0])
	if !ok {
		return crdt.SetPathNone
	}
	for _, p := range props {
		if p.Kind == schema.KindArray && p.EffectiveScope() != schema.ScopeDerived {
			return crdt.SetPathAbove
		}
	}
	return crdt.SetPathNone
}

// ValidateAncestorSetPayload checks array and derived properties inside an ancestor object $set payload.
func (h *SystemPropertiesHandler) ValidateAncestorSetPayload(path []string, payload *anyenc.Value) (err error) {
	if h == nil || h.Registry == nil || len(path) != 1 || payload == nil || payload.Type() != anyenc.TypeObject {
		return nil
	}
	props, ok := h.Registry.PropsOf(path[0])
	if !ok {
		return nil
	}
	for _, p := range props {
		v := payload.Get(p.Id)
		if v == nil {
			continue
		}
		if sc := p.EffectiveScope(); sc == schema.ScopeDerived {
			return &ValidationError{
				Reason: ReasonScopeMismatch, TypeId: path[0], PropId: p.Id, PropName: p.Name,
				DeclaredScope: sc, WriteRoute: schema.ScopeSynced,
			}
		}
		if p.Kind != schema.KindArray {
			continue
		}
		if got := schema.KindOf(v); got != schema.KindArray {
			return &ValidationError{
				Reason: ReasonKindMismatch, TypeId: path[0], PropId: p.Id, PropName: p.Name,
				Expected: schema.KindArray, Got: got,
			}
		}
		if err := crdt.ValidateSetArray(v); err != nil {
			return &ValidationError{
				Reason: ReasonInvalidValue, TypeId: path[0], PropId: p.Id, PropName: p.Name,
				Detail: err.Error(),
			}
		}
	}
	return nil
}

// BeforeCreate validates every op in the creation payload, then
// auto-stamps the `any`-scope auto fields (author, createdAt,
// spaceId, modifiedAt, modifiedBy) via sink.Derive so every newly
// minted row in the per-space `objects` collection carries them. The
// stamps are derived from the change envelope (the signing identities,
// Timestamp from the change wire, SpaceId from the apply context),
// not from caller input — these fields are ScopeDerived in the `any`
// type, read-only by contract (validateField rejects input ops on
// them via the scope check).
//
// Validation is per-op drop, same as BeforeModify: ops that fail the
// current schema are filtered out and the rest of the record still
// lands (spec §"Validation atomicity" — drop per op, skip the record
// only if every op drops). A multi-field op sheds only its failing
// keys: the create path applies the surviving ops without the modify
// gate, so the per-key re-probe the controller runs for a rejected
// modify op (crdt.recordModifier.beforeModifyApply) never sees a
// create, and a whole-op drop here would cost the row its type, its
// collections and every value over one removed property. Local
// creates never hit this with bad ops
// (PreValidate rejected the whole write upstream); inbound creates
// that reach here have passed the DataVersion gate, so a dropped op
// means a removed-property replay or cross-peer bug, not a sync gap.
// No membership check (out-of-order tolerance).
func (h *SystemPropertiesHandler) BeforeCreate(ctx *crdt.ChangeCtx, rec *crdt.RecordChange, sink *crdt.Sink) error {
	if h.Registry != nil && len(rec.Ops) > 0 {
		var kept []crdt.Op
		copied := false
		for i := range rec.Ops {
			op := rec.Ops[i]
			ok := h.validateCreateOp(&op, i, sink)
			if !ok {
				if !copied {
					kept = make([]crdt.Op, 0, len(rec.Ops))
					kept = append(kept, rec.Ops[:i]...)
					copied = true
				}
				continue
			}
			if op.Payload != rec.Ops[i].Payload && !copied {
				kept = make([]crdt.Op, 0, len(rec.Ops))
				kept = append(kept, rec.Ops[:i]...)
				copied = true
			}
			if copied {
				kept = append(kept, op)
			}
		}
		if copied {
			rec.Ops = kept
		}
	}
	stampAutoFields(ctx, sink)
	return nil
}

func (h *SystemPropertiesHandler) validateCreateOp(op *crdt.Op, opIndex int, sink *crdt.Sink) bool {
	if op.Type == crdt.OpDelete {
		return true
	}
	if len(op.Path) == 0 {
		return h.shedCreateMultiField(op, opIndex, sink)
	}
	if op.Type == crdt.OpUnset && len(op.Path) <= 2 {
		if len(op.Path) == 2 {
			if verr := h.checkUnsetScope(op.Path[0], op.Path[1], false); verr != nil {
				if sink != nil {
					sink.RejectOp(opIndex, verr)
				}
				return false
			}
		}
		return true
	}
	if verr := h.validateSinglePath(op.Path, op.Payload, op.Type, nil); verr != nil {
		if sink != nil {
			sink.RejectOp(opIndex, verr)
		}
		return false
	}
	return true
}

func (h *SystemPropertiesHandler) shedCreateMultiField(op *crdt.Op, opIndex int, sink *crdt.Sink) bool {
	if op.Payload == nil || op.Payload.Type() != anyenc.TypeObject {
		return true
	}
	obj, _ := op.Payload.Object()
	var (
		failed []int
		pos    int
	)
	obj.Visit(func(k []byte, v *anyenc.Value) {
		idx := pos
		pos++
		verr := h.validateMultiFieldKey(string(k), v, op.Type, nil)
		if verr == nil {
			return
		}
		if sink != nil {
			sink.RejectOp(opIndex, verr)
		}
		failed = append(failed, idx)
	})
	if len(failed) == 0 {
		return true
	}
	if len(failed) == obj.Len() {
		return false
	}
	kept := (&anyenc.Arena{}).NewObject()
	pos = 0
	obj.Visit(func(k []byte, v *anyenc.Value) {
		if !slices.Contains(failed, pos) {
			kept.Set(string(k), v)
		}
		pos++
	})
	op.Payload = kept
	return true
}

// stampAutoFields queues derived ops for the row-root auto fields
// — `author`, `createdAt`, `spaceId` — that live alongside `id` at
// the top of the record (NOT under `any.*`). Stamped once at record
// creation; BeforeCreate fires only on first-touch so they don't
// re-apply. Also seeds the initial `modifiedAt` / `modifiedBy` (per-
// change, keep moving on every modify — see stampModified).
//
// `author` and `createdAt` are taken from the tree's ROOT change
// (immutable header), not from the per-change envelope — those are
// constants per object, regardless of which change happens to land
// first locally. `spaceId` comes from the apply context. Derived
// ops route to row root (see recordModifier.Modify) so these land
// at `record.author` / `record.createdAt` / `record.spaceId`,
// alongside `id`.
//
// All three stamps inherit the change's VersionId, so concurrent
// peer-side BeforeCreate stamps converge under standard LWW.
func stampAutoFields(ctx *crdt.ChangeCtx, sink *crdt.Sink) {
	if ctx == nil || ctx.Change == nil || sink == nil {
		return
	}
	a := &anyenc.Arena{}
	if author := ctx.Change.ObjectAuthor; author != "" {
		sink.Derive(crdt.Op{
			Type:    crdt.OpSet,
			Path:    []string{"author"},
			Payload: a.NewString(author),
		})
	}
	if ts := ctx.Change.ObjectCreatedAt; ts > 0 {
		sink.Derive(crdt.Op{
			Type: crdt.OpSet,
			Path: []string{"createdAt"},
			// A TypeDateTime instant, not an epoch number: the shape
			// any-store orders, indexes and computes dates on. The
			// envelope carries unix SECONDS; TypeDateTime is millis.
			Payload: a.NewDateTimeMillis(ts * 1000),
		})
	}
	if spaceId := ctx.Change.SpaceId; spaceId != "" {
		sink.Derive(crdt.Op{
			Type:    crdt.OpSet,
			Path:    []string{"spaceId"},
			Payload: a.NewString(spaceId),
		})
	}
	stampModified(ctx, sink)
}

// stampModified queues the derived row-root `modifiedAt` /
// `modifiedBy` pair: the Unix-seconds timestamp of the change being
// applied (the per-change envelope Timestamp, NOT the root-header
// ObjectCreatedAt the createdAt stamp uses) and the account identity
// that signed it (the per-change Creator, NOT the root signer the
// author stamp uses). Fired from BeforeCreate (so every row carries
// them from birth, equal to the creating change's time and signer),
// BeforeModify (any synced write to the row) and StampObject (any
// synced write to another dataset of the object), so the pair reads
// as "the object changed, when and by whom", whatever dataset the
// change landed on.
//
// Convergence: both stamps inherit the change's VersionId, so under
// standard LWW every peer resolves them to the ordering-max change
// that touched the object — deterministic once all changes are
// delivered. The pair always moves together: a change whose signer is
// unknown (no Creator — a hand-built change without a tree) unsets
// modifiedBy at the same version rather than leaving an older signer
// next to a newer time, so an absent modifiedBy reads "signer unknown
// for the latest change", never someone else. No Timestamp (same
// origin) stamps nothing. The time is the author's wall clock
// (display/sort quality only, never a fencing token), same contract as
// version-history timestamps.
//
// DeriveOnce, not Derive: BeforeModify runs per op, and a multi-op
// RecordChange must stamp once, not once per op.
func stampModified(ctx *crdt.ChangeCtx, sink *crdt.Sink) {
	if ctx == nil || ctx.Change == nil || sink == nil {
		return
	}
	ts := ctx.Change.Timestamp
	if ts <= 0 {
		return
	}
	a := &anyenc.Arena{}
	sink.DeriveOnce(crdt.Op{
		Type: crdt.OpSet,
		Path: []string{"modifiedAt"},
		// TypeDateTime millis, as createdAt (envelope is seconds).
		Payload: a.NewDateTimeMillis(ts * 1000),
	})
	by := crdt.Op{Type: crdt.OpUnset, Path: []string{"modifiedBy"}}
	if creator := ctx.Change.Creator; creator != "" {
		by = crdt.Op{Type: crdt.OpSet, Path: []string{"modifiedBy"}, Payload: a.NewString(creator)}
	}
	sink.DeriveOnce(by)
}

// BeforeModify validates one inbound op against the current schema.
// Drops the op silently (records a Rejection) on any validation
// failure; other ops in the same RecordChange still apply, and a
// rejected multi-field op is re-probed per key by the controller
// (crdt.recordModifier.beforeModifyApply), so only its failing keys
// are shed. This is
// the spec's defensive per-op layer (outcome 2): it only ever sees
// changes whose DataVersion is known (the gate parks not-synced ones),
// so a drop here means a removed-property replay, a cross-peer bug, or
// genuine junk — never data merely waiting on a schema sync.
//
// No membership check here: an apply-time membership guard
// would drop values written before the attach-type change arrives,
// breaking out-of-order tolerance (docs/data-structure.md § Membership and the local write pre-flight).
//
// Every op that passes validation stamps the derived `modifiedAt` /
// `modifiedBy` pair (deduped via DeriveOnce — one stamp per
// RecordChange). Stamping after the validation gate means a fully-
// rejected change never bumps them; an op that passes here but later
// loses its per-field LWW race still bumps them, which is
// deterministic (every peer runs the same gates in the same order)
// and reads as "latest valid write attempt".
func (h *SystemPropertiesHandler) BeforeModify(ctx *crdt.ChangeCtx, _ *crdt.RecordChange, op *crdt.Op, sink *crdt.Sink) error {
	if h.Registry != nil {
		if verr := h.validateOp(op, nil); verr != nil {
			return verr
		}
	}
	stampModified(ctx, sink)
	return nil
}

// StampObject bumps the row's `modifiedAt` / `modifiedBy` for a synced
// change on any other dataset of the object (crdt.ObjectStamper). The
// controller applies the stamps to the existing row only — a row that
// does not exist yet gets them from BeforeCreate when it is created.
func (*SystemPropertiesHandler) StampObject(ctx *crdt.ChangeCtx, sink *crdt.Sink) {
	stampModified(ctx, sink)
}

// BeforeDelete is a no-op — deleting a property record (the per-
// object property store entry) is allowed; no Registry lookup
// applies to the record-as-a-whole.
func (*SystemPropertiesHandler) BeforeDelete(_ *crdt.ChangeCtx, _ *crdt.RecordChange, _ *crdt.Sink) error {
	return nil
}

// PreValidate is the local write-time pre-flight (LocalPreValidator).
// It runs strict, full validation BEFORE the change enters the DAG:
// path syntax, membership, type resolvability, unknown
// property, and kind. The FIRST violation rejects the WHOLE write with
// an agent-readable *ValidationError — nothing is signed or shipped to
// peers. `before` is the record's current value (nil on first write).
//
// Stricter than BeforeModify by design: this catches programmer/agent
// mistakes locally, where rejecting is the right answer; inbound stays
// tolerant (gate parks not-synced; BeforeModify drops residual
// mismatches).
func (h *SystemPropertiesHandler) PreValidate(ch *crdt.Change, before *anyenc.Value) error {
	if h.Registry == nil || ch == nil {
		return nil
	}
	adds := collectMembership(ch)
	if adds.typeSet && adds.typeId == "" {
		// Every object has exactly one type: a $unset, or a $set to
		// the empty string, is refused.
		return &ValidationError{Reason: ReasonTypeRequired, ObjectId: ch.ObjectId}
	}
	if verr := h.checkMetaType(ch, before, adds); verr != nil {
		return verr
	}
	if err := h.checkSlots(adds); err != nil {
		return err
	}
	if verr := h.checkReservedCarriers(ch, before, adds); verr != nil {
		return verr
	}
	if verr := checkDirectCollectionLimit(ch, before, adds); verr != nil {
		return verr
	}
	pf := h.buildPreflight(ch, before, adds)
	for ri := range ch.Records {
		rc := &ch.Records[ri]
		for oi := range rc.Ops {
			if verr := h.validateOp(&rc.Ops[oi], pf); verr != nil {
				return verr
			}
		}
	}
	return h.checkCollectionParents(ch, before)
}

func (h *SystemPropertiesHandler) checkCollectionParents(ch *crdt.Change, before *anyenc.Value) (err error) {
	if h.ValidateParent == nil {
		return nil
	}
	existing := ""
	if before != nil {
		existing = before.GetString(collectiontype.TypeId, collectiontype.FieldParentIdProp)
	}
	ctx := context.Background()
	parentKey := collectiontype.TypeId + "." + collectiontype.FieldParentIdProp
	for ri := range ch.Records {
		for oi := range ch.Records[ri].Ops {
			op := &ch.Records[ri].Ops[oi]
			if op.Type != crdt.OpSet || op.Payload == nil {
				continue
			}
			switch {
			case len(op.Path) == 2 && op.Path[0] == collectiontype.TypeId && op.Path[1] == collectiontype.FieldParentIdProp:
				if op.Payload.Type() == anyenc.TypeString {
					if pid := string(op.Payload.GetStringBytes()); pid != "" && pid != existing {
						if err := h.ValidateParent(ctx, ch.ObjectId, pid); err != nil {
							return err
						}
					}
				}
			case len(op.Path) == 0 && op.Payload.Type() == anyenc.TypeObject:
				obj, _ := op.Payload.Object()
				var firstErr error
				obj.Visit(func(k []byte, v *anyenc.Value) {
					if firstErr != nil || string(k) != parentKey || v == nil || v.Type() != anyenc.TypeString {
						return
					}
					if pid := string(v.GetStringBytes()); pid != "" && pid != existing {
						firstErr = h.ValidateParent(ctx, ch.ObjectId, pid)
					}
				})
				if firstErr != nil {
					return firstErr
				}
			}
		}
	}
	return nil
}

// membershipAdds is what a change does to the object's membership
// fields: the type it sets (typeSet reports a set even to the empty
// string — an unset), and the collections it adds ($set array or
// $addToSet).
type membershipAdds struct {
	typeSet     bool
	typeId      string
	collections map[string]struct{}
}

// collectMembership scans a change for writes to `any.type` and
// `any.directCollections`: the multi-field $set (dotted keys), the
// single-path $set on either field, $addToSet on the collections
// list, and $unset of the type.
func collectMembership(ch *crdt.Change) membershipAdds {
	var m membershipAdds
	for ri := range ch.Records {
		for oi := range ch.Records[ri].Ops {
			op := &ch.Records[ri].Ops[oi]
			switch {
			case len(op.Path) == 0 && op.Type == crdt.OpSet:
				if op.Payload == nil || op.Payload.Type() != anyenc.TypeObject {
					continue
				}
				obj, _ := op.Payload.Object()
				obj.Visit(func(k []byte, v *anyenc.Value) {
					switch string(k) {
					case anytype.TypeId + "." + anytype.FieldType:
						if v.Type() == anyenc.TypeString {
							m.typeSet, m.typeId = true, string(v.GetStringBytes())
						}
					case anytype.TypeId + "." + anytype.FieldDirectCollections:
						m.addCollections(v)
					}
				})
			case len(op.Path) == 0 && op.Type == crdt.OpUnset:
				if op.Payload == nil || op.Payload.Type() != anyenc.TypeObject {
					continue
				}
				obj, _ := op.Payload.Object()
				obj.Visit(func(k []byte, _ *anyenc.Value) {
					// The whole `any` container going takes the type with it.
					if k := string(k); k == anytype.TypeId+"."+anytype.FieldType || k == anytype.TypeId {
						m.typeSet, m.typeId = true, ""
					}
				})
			case len(op.Path) == 1 && op.Path[0] == anytype.TypeId && op.Type == crdt.OpUnset:
				m.typeSet, m.typeId = true, ""
			case len(op.Path) == 2 && op.Path[0] == anytype.TypeId && op.Path[1] == anytype.FieldType:
				switch op.Type {
				case crdt.OpSet:
					if op.Payload != nil && op.Payload.Type() == anyenc.TypeString {
						m.typeSet, m.typeId = true, string(op.Payload.GetStringBytes())
					}
				case crdt.OpUnset:
					m.typeSet, m.typeId = true, ""
				}
			case len(op.Path) == 2 && op.Path[0] == anytype.TypeId && op.Path[1] == anytype.FieldDirectCollections:
				switch op.Type {
				case crdt.OpSet:
					m.addCollections(op.Payload)
				case crdt.OpAddToSet:
					if op.Payload != nil && op.Payload.Type() == anyenc.TypeString {
						m.add(string(op.Payload.GetStringBytes()))
					}
				}
			}
		}
	}
	return m
}

func (m *membershipAdds) add(id string) {
	if m.collections == nil {
		m.collections = map[string]struct{}{}
	}
	m.collections[id] = struct{}{}
}

// addCollections unions the string elements of an array value. No-op
// for non-array values.
func (m *membershipAdds) addCollections(v *anyenc.Value) {
	if v == nil || v.Type() != anyenc.TypeArray {
		return
	}
	arr, _ := v.Array()
	for _, e := range arr {
		if e.Type() == anyenc.TypeString {
			m.add(string(e.GetStringBytes()))
		}
	}
}

// checkSlots refuses a known id written to the wrong membership field:
// a collection as `any.type`, a type in `any.directCollections`. The markers
// and the universal type are not classified (they are the slot's own
// vocabulary); an unknown id passes.
func (h *SystemPropertiesHandler) checkSlots(adds membershipAdds) error {
	if h.Classify == nil {
		return nil
	}
	// PreValidate carries no ctx (it runs under the object's tree
	// lock); the classifier's read is one row lookup on a warm store —
	// the first membership write on a cold store pays the objects
	// collection's open, index ensure included.
	ctx := context.Background()
	if adds.typeSet && adds.typeId != "" && !isMarker(adds.typeId) {
		k, err := h.Classify(ctx, adds.typeId)
		if err != nil {
			return fmt.Errorf("properties: classify %s: %w", adds.typeId, err)
		}
		if k == OwnerCollection {
			return &ValidationError{Reason: ReasonWrongSlot, TypeId: adds.typeId, Slot: anytype.FieldType, Kind: k}
		}
	}
	for id := range adds.collections {
		if isMarker(id) {
			return &ValidationError{Reason: ReasonWrongSlot, TypeId: id, Slot: anytype.FieldDirectCollections, Kind: OwnerType}
		}
		k, err := h.Classify(ctx, id)
		if err != nil {
			return fmt.Errorf("properties: classify %s: %w", id, err)
		}
		if k == OwnerType {
			return &ValidationError{Reason: ReasonWrongSlot, TypeId: id, Slot: anytype.FieldDirectCollections, Kind: k}
		}
	}
	return nil
}

// checkMetaType refuses a meta id set as `any.type`. `any`, `type`,
// `collection` and `spaceIndex` own namespaces and list as types, but
// none gives an object a format, parts or datasets. The one exception
// is the space's own spaceIndex object. The markers stay admitted: a
// definition object carries one. Like checkReservedCarriers, only a
// type this change sets is checked: a row already carrying one keeps
// writing.
func (h *SystemPropertiesHandler) checkMetaType(ch *crdt.Change, before *anyenc.Value, adds membershipAdds) *ValidationError {
	if !adds.typeSet || !IsMetaType(adds.typeId) {
		return nil
	}
	if before != nil && before.GetString(anytype.TypeId, anytype.FieldType) == adds.typeId {
		return nil
	}
	if adds.typeId == spaceindex.TypeId && h.SpaceIndexId != "" && ch.ObjectId == h.SpaceIndexId {
		return nil
	}
	return &ValidationError{Reason: ReasonMetaType, TypeId: adds.typeId, ObjectId: ch.ObjectId}
}

// IsMetaType reports whether id is one of the meta ids that own a
// namespace and list as types but are never an object's type.
func IsMetaType(id string) bool {
	switch id {
	case anytype.TypeId, typetype.TypeId, collectiontype.TypeId, spaceindex.TypeId:
		return true
	}
	return false
}

// isMarker reports whether id is one of the definition markers or the
// universal type — vocabulary of the slot, never a definition to
// classify.
func isMarker(id string) bool {
	return id == typetype.MetaTypeMarker || id == collectiontype.MetaMarker || id == anytype.TypeId
}

// checkReservedCarriers refuses a local change setting a reserved
// carrier type (ReservedCarrier) as any row's type but the type's own
// — which is never the case: a definition object carries its marker,
// and hosts its own datasets under the implicit self grant. Only the
// type this change SETS is checked — a row already carrying one (an
// inbound copy) keeps writing. The row is the change's ObjectId — on
// the shared objects collection the controller stamps it before the
// pre-flight, and a caller's record id is never the row — so an
// unstamped change fails closed.
func (h *SystemPropertiesHandler) checkReservedCarriers(ch *crdt.Change, before *anyenc.Value, adds membershipAdds) *ValidationError {
	if h.ReservedCarrier == nil || !adds.typeSet || adds.typeId == "" {
		return nil
	}
	if before != nil && before.GetString(anytype.TypeId, anytype.FieldType) == adds.typeId {
		return nil
	}
	if adds.typeId == ch.ObjectId {
		return nil
	}
	if h.ReservedCarrier(adds.typeId) {
		return &ValidationError{Reason: ReasonReservedCarrier, TypeId: adds.typeId, ObjectId: ch.ObjectId}
	}
	return nil
}

// preflight carries the local-write membership set (the namespaces the
// object may hold) used only by PreValidate. nil means apply-time mode
// — skip the membership check.
type preflight struct {
	members map[string]struct{}
	list    []string // sorted, for error messages
}

// buildPreflight computes the namespaces the object holds after this
// change: the universal `any`, its type (the row's, or the one this
// change sets), its collections (the row's plus what this change
// adds), the meta namespace its marker grants, its own id when it is
// a definition (a type or collection object implicitly implements
// itself — docs/data-structure.md § Type and collections), and the module namespaces
// Grants derives from those.
//
// The markers are the one place value and namespace differ — a type
// object carries `__type__` in `any.type` but stores its type-only
// values under `type` (an underscore-prefixed top-level field is
// protocol-owned). The namespace is granted off the marker alone, so
// a row that merely names the meta id as its type cannot reach it.
func (h *SystemPropertiesHandler) buildPreflight(ch *crdt.Change, before *anyenc.Value, adds membershipAdds) (pf *preflight) {
	members := map[string]struct{}{anytype.TypeId: {}}
	typeId := ""
	if before != nil {
		typeId = before.GetString(anytype.TypeId, anytype.FieldType)
		var baseColls []string
		if dc := before.Get(anytype.TypeId, anytype.FieldDirectCollections); dc != nil {
			for _, v := range dc.GetArray() {
				baseColls = append(baseColls, string(v.GetStringBytes()))
			}
		} else {
			for _, v := range before.GetArray(anytype.TypeId, anytype.FieldCollections) {
				baseColls = append(baseColls, string(v.GetStringBytes()))
			}
		}
		for _, id := range expandCollections(baseColls, h.ParentCollection, 0) {
			members[id] = struct{}{}
		}
	}
	if adds.typeSet {
		typeId = adds.typeId
	}
	if len(adds.collections) > 0 {
		added := make([]string, 0, len(adds.collections))
		for id := range adds.collections {
			added = append(added, id)
		}
		for _, id := range expandCollections(added, h.ParentCollection, 0) {
			members[id] = struct{}{}
		}
	}
	if typeId != "" {
		members[typeId] = struct{}{}
	}
	delete(members, typetype.TypeId)
	delete(members, collectiontype.TypeId)
	switch typeId {
	case typetype.MetaTypeMarker:
		members[typetype.TypeId] = struct{}{}
		members[ch.ObjectId] = struct{}{}
	case collectiontype.MetaMarker:
		members[collectiontype.TypeId] = struct{}{}
		members[ch.ObjectId] = struct{}{}
	}
	delete(members, "")
	// Module namespaces: granted off the type the object has (or is),
	// never off its collections, and never listed in a membership
	// field themselves.
	if h.Grants != nil {
		granting := map[string]struct{}{}
		if typeId != "" {
			granting[typeId] = struct{}{}
		}
		if _, self := members[ch.ObjectId]; self && ch.ObjectId != "" {
			granting[ch.ObjectId] = struct{}{}
		}
		for _, ns := range h.Grants(granting) {
			members[ns] = struct{}{}
		}
	}
	list := slices.Sorted(maps.Keys(members))
	return &preflight{members: members, list: list}
}

// validateOp routes by op shape; pf != nil enables the local pre-flight membership check.
func (h *SystemPropertiesHandler) validateOp(op *crdt.Op, pf *preflight) *ValidationError {
	if op.Type == crdt.OpDelete {
		return nil
	}
	if len(op.Path) == 0 {
		return h.validateMultiField(op, pf)
	}
	if op.Type == crdt.OpUnset && len(op.Path) <= 2 {
		if len(op.Path) == 2 {
			return h.checkUnsetScope(op.Path[0], op.Path[1], pf != nil)
		}
		if len(op.Path) == 1 && pf != nil {
			return h.checkNamespaceUnsetScope(op.Path[0])
		}
		return nil
	}
	return h.validateSinglePath(op.Path, op.Payload, op.Type, pf)
}

type fieldCheckIn struct {
	typeId  string
	propId  string
	nested  bool
	payload *anyenc.Value
	opType  crdt.OpType
	pf      *preflight
}

func (h *SystemPropertiesHandler) validateSinglePath(path []string, payload *anyenc.Value, opType crdt.OpType, pf *preflight) *ValidationError {
	if len(path) < 2 {
		return &ValidationError{Reason: ReasonInvalidPath, Path: path}
	}
	return h.validateFieldPath(fieldCheckIn{
		typeId:  path[0],
		propId:  path[1],
		nested:  len(path) > 2,
		payload: payload,
		opType:  opType,
		pf:      pf,
	})
}

// validateMultiField validates a multi-field op payload and returns the first failing key's error.
func (h *SystemPropertiesHandler) validateMultiField(op *crdt.Op, pf *preflight) *ValidationError {
	if op.Payload == nil || op.Payload.Type() != anyenc.TypeObject {
		return nil
	}
	obj, _ := op.Payload.Object()
	var firstErr *ValidationError
	obj.Visit(func(k []byte, v *anyenc.Value) {
		if firstErr != nil {
			return
		}
		if verr := h.validateMultiFieldKey(string(k), v, op.Type, pf); verr != nil {
			firstErr = verr
		}
	})
	return firstErr
}

// validateMultiFieldKey checks one dotted key of a multi-field op.
func (h *SystemPropertiesHandler) validateMultiFieldKey(key string, v *anyenc.Value, opType crdt.OpType, pf *preflight) *ValidationError {
	if opType == crdt.OpUnset && strings.Count(key, ".") < 2 {
		return h.validateMultiFieldUnsetKey(key, pf)
	}
	dot := strings.IndexByte(key, '.')
	if dot <= 0 || dot == len(key)-1 {
		return &ValidationError{Reason: ReasonInvalidPath, Path: []string{key}}
	}
	typeId, rest := key[:dot], key[dot+1:]
	propId, nested := rest, false
	if sub := strings.IndexByte(rest, '.'); sub >= 0 {
		if sub == 0 || sub == len(rest)-1 {
			return &ValidationError{Reason: ReasonInvalidPath, Path: []string{key}}
		}
		propId, nested = rest[:sub], true
	}
	return h.validateFieldPath(fieldCheckIn{
		typeId:  typeId,
		propId:  propId,
		nested:  nested,
		payload: v,
		opType:  opType,
		pf:      pf,
	})
}

func (h *SystemPropertiesHandler) validateMultiFieldUnsetKey(key string, pf *preflight) *ValidationError {
	if dot := strings.IndexByte(key, '.'); dot >= 0 {
		if dot == 0 || dot == len(key)-1 {
			return &ValidationError{Reason: ReasonInvalidPath, Path: []string{key}}
		}
		return h.checkUnsetScope(key[:dot], key[dot+1:], pf != nil)
	}
	if key == "" {
		return &ValidationError{Reason: ReasonInvalidPath, Path: []string{key}}
	}
	if pf != nil {
		return h.checkNamespaceUnsetScope(key)
	}
	return nil
}

func (h *SystemPropertiesHandler) validateFieldPath(in fieldCheckIn) *ValidationError {
	if !in.nested {
		return h.validateField(in)
	}
	if in.opType != crdt.OpSet && in.opType != crdt.OpUnset {
		return &ValidationError{Reason: ReasonInvalidPath, Path: []string{in.typeId, in.propId}}
	}
	in.payload = nestedProbe
	in.opType = crdt.OpSet
	return h.validateField(in)
}

var nestedProbe = func() *anyenc.Value {
	a := &anyenc.Arena{}
	return a.NewObject()
}()

func (h *SystemPropertiesHandler) validateField(in fieldCheckIn) (verr *ValidationError) {
	if in.pf != nil {
		if _, ok := in.pf.members[in.typeId]; !ok {
			return &ValidationError{Reason: ReasonTypeNotImplemented, TypeId: in.typeId, Members: in.pf.list}
		}
	}
	props, ok := h.Registry.PropsOf(in.typeId)
	if !ok {
		return &ValidationError{Reason: ReasonTypeUnknown, TypeId: in.typeId, PropId: in.propId}
	}
	var info types.PropInfo
	found := false
	for _, p := range props {
		if p.Id == in.propId {
			info, found = p, true
			break
		}
	}
	if !found {
		return &ValidationError{Reason: ReasonUnknownProperty, TypeId: in.typeId, PropId: in.propId, Known: props}
	}
	if sc := info.EffectiveScope(); sc != schema.ScopeSynced {
		return &ValidationError{
			Reason: ReasonScopeMismatch, TypeId: in.typeId, PropId: in.propId, PropName: info.Name,
			DeclaredScope: sc, WriteRoute: schema.ScopeSynced,
		}
	}
	expected, got, ok := kindCheck(in.opType, info.Kind, in.payload)
	if !ok {
		return &ValidationError{
			Reason: ReasonKindMismatch, TypeId: in.typeId, PropId: in.propId, PropName: info.Name,
			Expected: expected, Got: got,
		}
	}
	if !in.nested && info.Kind == schema.KindArray {
		var err error
		switch in.opType {
		case crdt.OpSet:
			err = crdt.ValidateSetArray(in.payload)
		case crdt.OpAddToSet, crdt.OpPull:
			err = crdt.ValidateSetElement(in.payload)
		}
		if err != nil {
			return &ValidationError{
				Reason: ReasonInvalidValue, TypeId: in.typeId, PropId: in.propId, PropName: info.Name,
				Detail: err.Error(),
			}
		}
	}
	return nil
}

// kindCheck applies the op-type-aware kind rule and returns the kinds
// to report on mismatch.
//
//   - $set: the value's kind must equal the declared kind.
//   - $addToSet / $pull: the property must be an array (the element's
//     kind is unchecked in v1 — items schemas aren't in the registry).
//   - $inc / $incGated: the property must be a number.
func kindCheck(opType crdt.OpType, declared schema.Kind, payload *anyenc.Value) (expected, got schema.Kind, ok bool) {
	switch opType {
	case crdt.OpAddToSet, crdt.OpPull:
		return schema.KindArray, declared, declared == schema.KindArray
	case crdt.OpInc, crdt.OpIncGated:
		return schema.KindNumber, declared, declared == schema.KindNumber
	default: // OpSet
		got = schema.KindOf(payload)
		return declared, got, got == declared
	}
}

// checkUnsetScope refuses 2-segment $unset on ScopeDerived always, and on ScopeLocal/ScopeAccount for local writes.
func (h *SystemPropertiesHandler) checkUnsetScope(typeId, propId string, local bool) *ValidationError {
	if h == nil || h.Registry == nil {
		return nil
	}
	props, ok := h.Registry.PropsOf(typeId)
	if !ok {
		return nil
	}
	for _, p := range props {
		if p.Id != propId {
			continue
		}
		sc := p.EffectiveScope()
		if sc == schema.ScopeDerived || (local && sc != schema.ScopeSynced) {
			return &ValidationError{
				Reason: ReasonScopeMismatch, TypeId: typeId, PropId: propId, PropName: p.Name,
				DeclaredScope: sc, WriteRoute: schema.ScopeSynced,
			}
		}
		return nil
	}
	return nil
}

// checkNamespaceUnsetScope refuses a local broad namespace $unset when typeId declares local or account properties.
func (h *SystemPropertiesHandler) checkNamespaceUnsetScope(typeId string) *ValidationError {
	if h == nil || h.Registry == nil {
		return nil
	}
	props, ok := h.Registry.PropsOf(typeId)
	if !ok {
		return nil
	}
	var chosen *types.PropInfo
	for i := range props {
		p := &props[i]
		sc := p.EffectiveScope()
		if sc != schema.ScopeLocal && sc != schema.ScopeAccount {
			continue
		}
		if chosen == nil || p.Id < chosen.Id {
			chosen = p
		}
	}
	if chosen == nil {
		return nil
	}
	return &ValidationError{
		Reason: ReasonScopeMismatch, TypeId: typeId, PropId: chosen.Id, PropName: chosen.Name,
		DeclaredScope: chosen.EffectiveScope(), WriteRoute: schema.ScopeSynced,
	}
}

// MaxDirectCollections caps direct collection memberships per object.
const MaxDirectCollections = 64

// MaxCollectionAncestors caps per-collection ancestor chain depth during membership expansion and hierarchy validation.
const MaxCollectionAncestors = 16

// ExpandCollections returns up to MaxDirectCollections unique direct collection IDs followed by unique ancestor IDs within MaxCollectionAncestors hops of any admitted direct collection (cycle-safe).
func ExpandCollections(direct []string, parentOf func(string) string) []string {
	return expandCollections(direct, parentOf, MaxDirectCollections)
}

func expandCollections(direct []string, parentOf func(string) string, maxDirect int) []string {
	if len(direct) == 0 {
		return nil
	}
	initCap := len(direct) * 2
	if maxDirect > 0 {
		initCap = min(len(direct), maxDirect) * 2
	}
	seen := make(map[string]struct{}, initCap)
	out := make([]string, 0, initCap)
	var depthsBuf [16]int
	depths := depthsBuf[:0]
	add := func(id string, depth int) {
		if id == "" {
			return
		}
		if _, dup := seen[id]; dup {
			return
		}
		seen[id] = struct{}{}
		out = append(out, id)
		depths = append(depths, depth)
	}
	for _, id := range direct {
		if id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		if maxDirect > 0 && len(out) >= maxDirect {
			break
		}
		add(id, 0)
	}
	if parentOf == nil {
		return out
	}
	for i := 0; i < len(out); i++ {
		if depths[i] >= MaxCollectionAncestors {
			continue
		}
		if p := parentOf(out[i]); p != "" {
			add(p, depths[i]+1)
		}
	}
	return out
}

const (
	legacyAnyCollectionsKey = anytype.TypeId + "." + anytype.FieldCollections
	directAnyCollectionsKey = anytype.TypeId + "." + anytype.FieldDirectCollections
)

// NormalizeChange rewrites fv < 2 wire paths from any.collections to any.directCollections without mutating ch in place.
func NormalizeChange(ch *crdt.Change) (out crdt.Change, changed bool) {
	if ch == nil {
		return crdt.Change{}, false
	}
	effectiveFV := ch.OriginalFormatVersion
	if effectiveFV == 0 {
		effectiveFV = ch.FormatVersion
	}
	if effectiveFV >= FormatVersion {
		return *ch, false
	}
	out = *ch
	var arena *anyenc.Arena
	allocArena := func() *anyenc.Arena {
		if arena == nil {
			arena = &anyenc.Arena{}
		}
		return arena
	}
	recordsCopied := false
	for ri := range out.Records {
		rc := &out.Records[ri]
		opsCopied := false
		for oi := range rc.Ops {
			op := rc.Ops[oi]
			normOp, opChanged := normalizeLegacyCollectionOp(allocArena, op)
			if !opChanged {
				continue
			}
			if !recordsCopied {
				out.Records = slices.Clone(out.Records)
				rc = &out.Records[ri]
				recordsCopied = true
			}
			if !opsCopied {
				rc.Ops = slices.Clone(rc.Ops)
				opsCopied = true
			}
			rc.Ops[oi] = normOp
			changed = true
		}
	}
	return out, changed
}

func normalizeLegacyCollectionOp(allocArena func() *anyenc.Arena, op crdt.Op) (outOp crdt.Op, changed bool) {
	if len(op.Path) >= 2 && op.Path[0] == anytype.TypeId && op.Path[1] == anytype.FieldCollections {
		nextPath := slices.Clone(op.Path)
		nextPath[1] = anytype.FieldDirectCollections
		op.Path = nextPath
		return op, true
	}
	if len(op.Path) == 1 && op.Path[0] == anytype.TypeId && op.Type == crdt.OpSet &&
		op.Payload != nil && op.Payload.Type() == anyenc.TypeObject && op.Payload.Get(anytype.FieldCollections) != nil {
		a := allocArena()
		cloned := a.NewObject()
		obj, _ := op.Payload.Object()
		obj.Visit(func(k []byte, v *anyenc.Value) {
			key := string(k)
			if key == anytype.FieldCollections {
				if op.Payload.Get(anytype.FieldDirectCollections) != nil {
					return
				}
				key = anytype.FieldDirectCollections
			}
			cloned.Set(key, v)
		})
		op.Payload = cloned
		return op, true
	}
	if len(op.Path) == 0 && (op.Type == crdt.OpSet || op.Type == crdt.OpUnset) &&
		op.Payload != nil && op.Payload.Type() == anyenc.TypeObject {
		obj, _ := op.Payload.Object()
		hasLegacy := false
		obj.Visit(func(k []byte, _ *anyenc.Value) {
			key := string(k)
			if key == legacyAnyCollectionsKey || strings.HasPrefix(key, legacyAnyCollectionsKey+".") {
				hasLegacy = true
			}
		})
		if !hasLegacy {
			return op, false
		}
		a := allocArena()
		cloned := a.NewObject()
		obj.Visit(func(k []byte, v *anyenc.Value) {
			key := string(k)
			switch {
			case key == legacyAnyCollectionsKey:
				if op.Payload.Get(directAnyCollectionsKey) != nil {
					return
				}
				key = directAnyCollectionsKey
			case strings.HasPrefix(key, legacyAnyCollectionsKey+"."):
				rewritten := directAnyCollectionsKey + key[len(legacyAnyCollectionsKey):]
				if op.Payload.Get(rewritten) != nil {
					return
				}
				key = rewritten
			}
			cloned.Set(key, v)
		})
		op.Payload = cloned
		return op, true
	}
	return op, false
}

// FinalizeRecord computes derived any.collections from any.directCollections and h.ParentCollection.
func (h *SystemPropertiesHandler) FinalizeRecord(a *anyenc.Arena, doc *anyenc.Value) []crdt.LandedOp {
	if doc == nil || doc.Get(crdt.DeletedAtField) != nil {
		return nil
	}
	var parentOf func(string) string
	if h != nil {
		parentOf = h.ParentCollection
	}
	return FinalizeCollections(a, doc, parentOf)
}

// FinalizeCollections materializes doc.any.collections = ExpandCollections(doc.any.directCollections, parentOf) and reports any change.
func FinalizeCollections(a *anyenc.Arena, doc *anyenc.Value, parentOf func(string) string) (lops []crdt.LandedOp) {
	if doc == nil || doc.Get(crdt.DeletedAtField) != nil {
		return nil
	}
	anyVal := doc.Get(anytype.TypeId)
	if anyVal == nil || anyVal.Type() != anyenc.TypeObject {
		return nil
	}
	directVal := anyVal.Get(anytype.FieldDirectCollections)
	if directVal == nil || directVal.Type() != anyenc.TypeArray {
		if anyVal.Get(anytype.FieldCollections) == nil {
			return nil
		}
		anyVal.Del(anytype.FieldCollections)
		if obj, _ := anyVal.Object(); obj != nil && obj.Len() == 0 {
			doc.Del(anytype.TypeId)
		}
		clearDerivedFieldVer(doc, anytype.TypeId, anytype.FieldCollections)
		return []crdt.LandedOp{{Type: crdt.OpUnset, Path: []string{anytype.TypeId, anytype.FieldCollections}}}
	}
	items, _ := directVal.Array()
	direct := make([]string, 0, len(items))
	for _, it := range items {
		if it != nil && it.Type() == anyenc.TypeString {
			direct = append(direct, string(it.GetStringBytes()))
		}
	}
	expanded := ExpandCollections(direct, parentOf)
	clearDerivedFieldVer(doc, anytype.TypeId, anytype.FieldCollections)
	curColl := anyVal.Get(anytype.FieldCollections)
	if stringSliceEqualsArray(curColl, expanded) {
		return nil
	}
	arr := a.NewArray()
	for i, id := range expanded {
		arr.SetArrayItem(i, a.NewString(id))
	}
	anyVal.Set(anytype.FieldCollections, arr)
	return []crdt.LandedOp{{Type: crdt.OpSet, Path: []string{anytype.TypeId, anytype.FieldCollections}}}
}

func clearDerivedFieldVer(doc *anyenc.Value, head, prop string) {
	ver := doc.Get(crdt.VersionsKey)
	if ver == nil || ver.Type() != anyenc.TypeObject {
		return
	}
	hv := ver.Get(head)
	if hv == nil || hv.Type() != anyenc.TypeObject {
		return
	}
	hv.Del(prop)
}

func stringSliceEqualsArray(val *anyenc.Value, want []string) bool {
	if val == nil || val.Type() != anyenc.TypeArray {
		return false
	}
	items, _ := val.Array()
	if len(items) != len(want) {
		return false
	}
	for i, it := range items {
		if it == nil || it.Type() != anyenc.TypeString || string(it.GetStringBytes()) != want[i] {
			return false
		}
	}
	return true
}

func checkDirectCollectionLimit(ch *crdt.Change, before *anyenc.Value, adds membershipAdds) *ValidationError {
	if len(adds.collections) == 0 {
		return nil
	}
	current := make(map[string]struct{})
	exists := before != nil && before.Get(crdt.DeletedAtField) == nil
	if exists {
		if dc := before.Get(anytype.TypeId, anytype.FieldDirectCollections); dc != nil {
			addStringArrayElements(current, dc)
		} else if legacy := before.Get(anytype.TypeId, anytype.FieldCollections); legacy != nil {
			addStringArrayElements(current, legacy)
		}
	}
	touchedAdd := false
	for ri := range ch.Records {
		rc := &ch.Records[ri]
		if !exists && !rc.Upsert {
			continue
		}
		exists = true
		for oi := range rc.Ops {
			op := &rc.Ops[oi]
			switch {
			case op.Type == crdt.OpDelete:
				clear(current)
				exists = false
			case len(op.Path) == 0 && op.Type == crdt.OpSet:
				if op.Payload == nil || op.Payload.Type() != anyenc.TypeObject {
					continue
				}
				obj, _ := op.Payload.Object()
				obj.Visit(func(k []byte, v *anyenc.Value) {
					if string(k) == directAnyCollectionsKey && v != nil && v.Type() == anyenc.TypeArray {
						touchedAdd = true
						clear(current)
						addStringArrayElements(current, v)
					}
				})
			case len(op.Path) == 0 && op.Type == crdt.OpUnset:
				if op.Payload == nil || op.Payload.Type() != anyenc.TypeObject {
					continue
				}
				obj, _ := op.Payload.Object()
				obj.Visit(func(k []byte, _ *anyenc.Value) {
					if key := string(k); key == directAnyCollectionsKey || key == anytype.TypeId {
						clear(current)
					}
				})
			case len(op.Path) == 1 && op.Path[0] == anytype.TypeId && op.Type == crdt.OpUnset:
				clear(current)
			case len(op.Path) == 2 && op.Path[0] == anytype.TypeId && op.Path[1] == anytype.FieldDirectCollections:
				switch op.Type {
				case crdt.OpSet:
					if op.Payload != nil && op.Payload.Type() == anyenc.TypeArray {
						touchedAdd = true
						clear(current)
						addStringArrayElements(current, op.Payload)
					}
				case crdt.OpUnset:
					clear(current)
				case crdt.OpAddToSet:
					if op.Payload != nil && op.Payload.Type() == anyenc.TypeString {
						touchedAdd = true
						if s := string(op.Payload.GetStringBytes()); s != "" {
							current[s] = struct{}{}
						}
					}
				case crdt.OpPull:
					if op.Payload != nil && op.Payload.Type() == anyenc.TypeString {
						delete(current, string(op.Payload.GetStringBytes()))
					}
				}
			}
		}
	}
	if touchedAdd && len(current) > MaxDirectCollections {
		return &ValidationError{Reason: ReasonTooManyCollections, ObjectId: ch.ObjectId}
	}
	return nil
}

func addStringArrayElements(dst map[string]struct{}, arrVal *anyenc.Value) {
	items, _ := arrVal.Array()
	for _, it := range items {
		if it != nil && it.Type() == anyenc.TypeString {
			if s := string(it.GetStringBytes()); s != "" {
				dst[s] = struct{}{}
			}
		}
	}
}
