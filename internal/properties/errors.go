package properties

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/schema"
	"github.com/anyproto/any-sync-sdk/internal/types"
)

// Validation reasons — the machine-readable discriminant on a
// ValidationError. Stable strings: callers (and agents reading the
// surfaced message) can switch on them.
const (
	ReasonInvalidPath        = "invalid_path"
	ReasonTypeNotImplemented = "type_not_implemented"
	ReasonTypeUnknown        = "type_unknown"
	ReasonUnknownProperty    = "unknown_property"
	ReasonKindMismatch       = "kind_mismatch"
	ReasonScopeMismatch      = "scope_mismatch"
	ReasonReservedCarrier    = "reserved_carrier"
	ReasonWrongSlot          = "wrong_slot"
	ReasonTypeRequired       = "type_required"
	ReasonMetaType           = "meta_type"
	ReasonInvalidValue       = "invalid_value"
	ReasonTooManyCollections = "too_many_collections"
)

// OwnerKind classifies a definition id for the slot rule: a type
// belongs in `any.type`, a collection in `any.directCollections`. Unknown
// means the id resolves to neither on this device — no definition, or
// one that has not synced yet — and passes.
type OwnerKind uint8

const (
	OwnerUnknown OwnerKind = iota
	OwnerType
	OwnerCollection
)

// Per-reason sentinels. A ValidationError chains to exactly one of these
// (via Unwrap) so callers can classify the specific rejection with
// errors.Is — no string matching on the message — while still matching
// the umbrella crdt.ErrValidation. The handler package re-exports these
// for external callers.
var (
	ErrInvalidPath        = errors.New("property write rejected: path must be {typeId}.{propId}, or {typeId}.{propId}.{key…} under an object property")
	ErrTypeNotImplemented = errors.New("property write rejected: object does not implement the type")
	ErrTypeUnknown        = errors.New("property write rejected: type schema is not resolvable on this peer")
	ErrUnknownProperty    = errors.New("property write rejected: type has no such property")
	ErrKindMismatch       = errors.New("property write rejected: value kind does not match the declared kind")
	ErrScopeMismatch      = errors.New("property write rejected: write route does not match the property's declared scope")
	ErrReservedCarrier    = errors.New("property write rejected: a type declaring a reserved module is carried only by its own root")
	ErrWrongSlot          = errors.New("property write rejected: a type goes in any.type, a collection in any.directCollections")
	ErrTypeRequired       = errors.New("property write rejected: an object needs a type — any.type cannot be cleared")
	ErrMetaType           = errors.New("property write rejected: any, type, collection and spaceIndex are not an object's type")
	ErrInvalidValue       = errors.New("property write rejected: invalid property value")
	ErrTooManyCollections = errors.New("property write rejected: object exceeds max direct collections")
)

// reasonErr maps a Reason discriminant to its sentinel. Unknown reasons
// (none today) return nil so Unwrap still ties to crdt.ErrValidation.
func reasonErr(reason string) error {
	switch reason {
	case ReasonInvalidPath:
		return ErrInvalidPath
	case ReasonTypeNotImplemented:
		return ErrTypeNotImplemented
	case ReasonTypeUnknown:
		return ErrTypeUnknown
	case ReasonUnknownProperty:
		return ErrUnknownProperty
	case ReasonKindMismatch:
		return ErrKindMismatch
	case ReasonScopeMismatch:
		return ErrScopeMismatch
	case ReasonReservedCarrier:
		return ErrReservedCarrier
	case ReasonWrongSlot:
		return ErrWrongSlot
	case ReasonTypeRequired:
		return ErrTypeRequired
	case ReasonMetaType:
		return ErrMetaType
	case ReasonInvalidValue:
		return ErrInvalidValue
	case ReasonTooManyCollections:
		return ErrTooManyCollections
	}
	return nil
}

// ValidationError describes one rejected property write in terms an
// agent can act on: which type and property, what was expected vs.
// supplied, and the set of valid choices. It wraps crdt.ErrValidation
// so callers can classify with errors.Is and discriminate via Reason.
//
// Produced by the local write-time pre-flight (returned to the caller,
// rejecting the whole write) and by the apply-time per-op validator
// (recorded in ApplyResult.Rejections for dropped inbound ops).
type ValidationError struct {
	Reason string

	TypeId   string
	TypeName string // display name when known
	PropId   string
	PropName string // display name when known

	// Slot is the membership field the id was written to (wrong_slot).
	Slot string

	// ObjectId is the row the write targets (reserved_carrier,
	// type_required, meta_type).
	ObjectId string

	// Detail holds value-validation details when Reason is ReasonInvalidValue.
	Detail string

	Known []types.PropInfo // declared properties of the type (unknown_property)

	// Members is what the object is after the change — its type and
	// its collections (type_not_implemented).
	Members []string

	Path []string // offending op path (invalid_path)

	Expected schema.Kind // declared kind (kind_mismatch)
	Got      schema.Kind // supplied value's kind (kind_mismatch)

	// DeclaredScope / WriteRoute discriminate a scope_mismatch: the
	// property's pinned scope vs the route this write arrived on.
	DeclaredScope schema.Scope
	WriteRoute    schema.Scope

	// Kind is what the id names (wrong_slot).
	Kind OwnerKind
}

// Error renders an agent-readable, single-line rejection message.
func (e *ValidationError) Error() (msg string) {
	switch e.Reason {
	case ReasonInvalidPath:
		return fmt.Sprintf("property write rejected: path must be {typeId}.{propId} (or deeper under an object property); got %q",
			strings.Join(e.Path, "."))
	case ReasonTypeNotImplemented:
		return fmt.Sprintf("property write rejected: object does not have %s; set it as any.type or add it to any.directCollections before writing %s.* values. Current members: [%s]",
			e.typeLabel(), e.TypeId, strings.Join(e.Members, ", "))
	case ReasonWrongSlot:
		return fmt.Sprintf("property write rejected: %s is a %s and cannot be written to any.%s",
			e.typeLabel(), e.Kind, e.Slot)
	case ReasonTypeRequired:
		return "property write rejected: an object needs a type — any.type cannot be cleared"
	case ReasonMetaType:
		return fmt.Sprintf("property write rejected: %s is a meta id, not a type an object carries; set a type of this space as any.type",
			e.typeLabel())
	case ReasonTypeUnknown:
		return fmt.Sprintf("property write rejected: type %s has no resolvable schema on this peer; define its properties (or wait for the type to sync) before writing %s.* values",
			e.typeLabel(), e.TypeId)
	case ReasonUnknownProperty:
		return fmt.Sprintf("property write rejected: type %s has no property %q. Valid properties: %s — use one of these ids or define it via Types.AddProperty",
			e.typeLabel(), e.PropId, e.knownList())
	case ReasonKindMismatch:
		return fmt.Sprintf("property write rejected: property %s on type %s expects %s, got %s",
			e.propLabel(), e.typeLabel(), e.Expected, e.Got)
	case ReasonScopeMismatch:
		return fmt.Sprintf("property write rejected: property %s on type %s is %s-scoped and cannot be written through the %s route",
			e.propLabel(), e.typeLabel(), e.DeclaredScope, e.WriteRoute)
	case ReasonReservedCarrier:
		return fmt.Sprintf("property write rejected: type %s declares a reserved module and is carried only by its own root, not by object %s",
			e.typeLabel(), e.ObjectId)
	case ReasonInvalidValue:
		return fmt.Sprintf("property write rejected: property %s on type %s has invalid value: %s",
			e.propLabel(), e.typeLabel(), e.Detail)
	case ReasonTooManyCollections:
		if e.ObjectId != "" {
			return fmt.Sprintf("property write rejected: object %s exceeds max direct collections (%d)", e.ObjectId, MaxDirectCollections)
		}
		return fmt.Sprintf("property write rejected: object exceeds max direct collections (%d)", MaxDirectCollections)
	}
	return fmt.Sprintf("property write rejected: %s.%s", e.TypeId, e.PropId)
}

// Unwrap ties the error to the crdt.ErrValidation umbrella sentinel (so
// errors.Is(err, crdt.ErrValidation) holds across both validation paths)
// and to the per-reason sentinel (so callers can classify the specific
// rejection with errors.Is). Multi-error form per Go 1.20 semantics.
func (e *ValidationError) Unwrap() []error {
	if r := reasonErr(e.Reason); r != nil {
		return []error{crdt.ErrValidation, r}
	}
	return []error{crdt.ErrValidation}
}

// String renders the OwnerKind for messages.
func (k OwnerKind) String() string {
	switch k {
	case OwnerType:
		return "type"
	case OwnerCollection:
		return "collection"
	}
	return "unknown"
}

// typeLabel is `"Name" (id)` when a display name is known, else `(id)`.
func (e *ValidationError) typeLabel() string {
	if e.TypeName != "" {
		return fmt.Sprintf("%q (%s)", e.TypeName, e.TypeId)
	}
	return fmt.Sprintf("(%s)", e.TypeId)
}

// propLabel is `"Name" (id)` when a display name is known, else `(id)`.
func (e *ValidationError) propLabel() string {
	if e.PropName != "" {
		return fmt.Sprintf("%q (%s)", e.PropName, e.PropId)
	}
	return fmt.Sprintf("(%s)", e.PropId)
}

// knownList renders the declared properties as
// `name (id, kind), …`, sorted by name then id for stable output.
// "(none)" when the type declares no properties.
func (e *ValidationError) knownList() string {
	if len(e.Known) == 0 {
		return "(none)"
	}
	ps := slices.Clone(e.Known)
	slices.SortFunc(ps, func(a, b types.PropInfo) int {
		return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.Id, b.Id))
	})
	parts := make([]string, 0, len(ps))
	for _, p := range ps {
		if p.Name != "" {
			parts = append(parts, fmt.Sprintf("%s (%s, %s)", p.Name, p.Id, p.Kind))
		} else {
			parts = append(parts, fmt.Sprintf("%s (%s)", p.Id, p.Kind))
		}
	}
	return strings.Join(parts, ", ")
}
