package spaceimpl

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-sync/app/logger"
	"github.com/anyproto/any-sync/commonspace/settings"
	"go.uber.org/zap"

	"github.com/anyproto/any-sync-sdk/internal/anyencx"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/properties"
	"github.com/anyproto/any-sync-sdk/internal/spaceobjects"
	"github.com/anyproto/any-sync-sdk/internal/types"
	anytype "github.com/anyproto/any-sync-sdk/internal/types/any"
	"github.com/anyproto/any-sync-sdk/space"
)

// uniqueOwners returns the deduplicated owner ids a Create bootstrap
// touches — the type, the collections and the InitialProperties keys.
// Order is stable (type, collections, then the keys in iteration
// order).
func uniqueOwners(opts space.CreateObjectOpts) []string {
	seen := make(map[string]struct{}, 1+len(opts.Collections)+len(opts.InitialProperties))
	out := make([]string, 0, 1+len(opts.Collections)+len(opts.InitialProperties))
	if opts.Type != "" {
		seen[opts.Type] = struct{}{}
		out = append(out, opts.Type)
	}
	for _, t := range opts.Collections {
		if _, dup := seen[t]; dup {
			continue
		}
		seen[t] = struct{}{}
		out = append(out, t)
	}
	for t := range opts.InitialProperties {
		if _, dup := seen[t]; dup {
			continue
		}
		seen[t] = struct{}{}
		out = append(out, t)
	}
	return out
}

// dataVersionForOwners encodes a multi-owner DataVersion using the
// registry's latest shortId per owner (a type or a collection). Skips
// owners with no important changes — their pair is omitted (an absent
// owner contributes nothing to the gate).
//
// Empty result (no owner known to the registry) falls back to the
// hardcoded handler version, which the gate treats as "no schema
// constraint".
func dataVersionForOwners(ctx context.Context, reg *types.LiveRegistry, ownerIds []string, written map[string]map[string]any) (string, error) {
	if reg == nil || len(ownerIds) == 0 {
		return "", nil
	}
	pairs := make([]types.DataVersionPair, 0, len(ownerIds))
	for _, t := range ownerIds {
		shortId, err := reg.LatestShortId(ctx, t)
		if err != nil {
			return "", fmt.Errorf("dataVersionForOwners[%s]: %w", t, err)
		}
		if shortId == "" {
			continue
		}
		pairs = append(pairs, types.DataVersionPair{TypeId: t, ShortId: shortId})
		defs, err := definitionPairs(ctx, reg, t, shortId, written[t])
		if err != nil {
			return "", fmt.Errorf("dataVersionForOwners[%s]: %w", t, err)
		}
		pairs = append(pairs, defs...)
	}
	return types.EncodeDataVersion(pairs), nil
}

// definitionPairs names the definition of every property written: one added
// concurrently with the latest is not in its ancestry, so a peer can hold the
// latest without it. A propId minted by AddProperty is also its shortId.
func definitionPairs(ctx context.Context, reg *types.LiveRegistry, ownerId, latest string, written map[string]any) ([]types.DataVersionPair, error) {
	var out []types.DataVersionPair
	for _, propId := range slices.Sorted(maps.Keys(written)) {
		if propId == latest {
			continue
		}
		known, err := reg.KnownShortId(ctx, ownerId, propId)
		if err != nil {
			return nil, err
		}
		if known {
			out = append(out, types.DataVersionPair{TypeId: ownerId, ShortId: propId})
		}
	}
	return out, nil
}

var objectLog = logger.NewNamed("sdk.objects")

// objectChangeType is the tree change-type every user-space object is
// created and derived with. It is part of a derived object's id, so
// every deriver of the same object must pass the same value.
const objectChangeType = "object"

// cleanupTimeout bounds the purge that reclaims a half-made object.
const cleanupTimeout = 30 * time.Second

// objectService implements space.ObjectService backed by the
// per-space spaceobjects.Store.
type objectService struct {
	parent *spaceImpl
}

func newObjectService(parent *spaceImpl) *objectService { return &objectService{parent: parent} }

// Create makes a fresh object on the space, runs the optional
// bootstrap modify (membership + InitialProperties) in one extra
// change, and returns the new objectId.
func (o *objectService) Create(ctx context.Context, opts space.CreateObjectOpts) (string, error) {
	var src *copySource
	if opts.From != "" {
		var err error
		if src, opts, err = o.resolveCopy(ctx, opts); err != nil {
			return "", err
		}
	}
	if opts.Type == "" {
		return "", fmt.Errorf("%w: CreateObjectOpts.Type", space.ErrTypeRequired)
	}
	if properties.IsMetaType(opts.Type) {
		return "", fmt.Errorf("%w: CreateObjectOpts.Type %q", space.ErrMetaType, opts.Type)
	}
	obj, err := o.parent.store.Create(ctx, spaceobjects.CreateOpts{
		ChangeType: objectChangeType,
	})
	if err != nil {
		return "", err
	}
	objectId := obj.Id()

	if needsBootstrap(opts) {
		if _, err := o.bootstrap(ctx, objectId, opts); err != nil {
			// A refused bootstrap (a wrong slot, an owner the object
			// does not have) would leave a bare tree nothing references.
			// A root-only tree is outside head-sync, so a local purge
			// reclaims it without a settings-tree deletion record. The
			// purge runs on a context the failure's own cancellation
			// cannot take down.
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
			derr := o.parent.store.DeleteTree(cleanupCtx, objectId)
			cancel()
			if derr != nil {
				objectLog.Warn("orphaned tree after a refused bootstrap", zap.String("objectId", objectId), zap.Error(derr))
			}
			return "", err
		}
	}
	if src != nil {
		if err := o.copyDatasets(ctx, src, objectId); err != nil {
			// The row is already written: a half copy is reclaimed the
			// way a user delete is, best effort, on a context the
			// failure's own cancellation cannot take down.
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
			derr := o.Delete(cleanupCtx, objectId)
			cancel()
			if derr != nil {
				logCopyAbort(objectId, derr)
			}
			return "", err
		}
	}
	return objectId, nil
}

// Get reads the object's row from the shared objects collection. An
// absent or tombstoned row alone is ambiguous (deletion hard-removes
// the row, and a live object that never wrote a property has none),
// so the tree decides: deleted → ErrObjectDeleted, present without a
// row → a synthetic {id} row, unknown → ErrNotFound.
func (o *objectService) Get(ctx context.Context, objectId string) (*anyenc.Value, error) {
	if objectId == "" {
		return nil, errors.New("spaceimpl: Objects().Get: empty object id")
	}
	coll, err := o.parent.store.SharedObjects(ctx)
	if err != nil {
		return nil, fmt.Errorf("spaceimpl: shared objects: %w", err)
	}
	var row *anyenc.Value
	doc, err := coll.FindId(ctx, objectId)
	switch {
	case err == nil:
		row = doc.Value()
	case errors.Is(err, anystore.ErrDocNotFound):
	default:
		return nil, fmt.Errorf("spaceimpl: find object %s: %w", objectId, err)
	}
	if live := liveObjectRow(row); live {
		// Doc's buffer is reused; clone before returning.
		return anyencx.Clone(row), nil
	}
	deleted, err := o.parent.store.TreeDeleted(ctx, objectId)
	if err != nil {
		return nil, fmt.Errorf("spaceimpl: object %s: deleted status: %w", objectId, err)
	}
	if deleted {
		return nil, fmt.Errorf("spaceimpl: object %s: %w", objectId, space.ErrObjectDeleted)
	}
	present, err := o.parent.store.HasTree(ctx, objectId)
	if err != nil {
		return nil, fmt.Errorf("spaceimpl: object %s: tree presence: %w", objectId, err)
	}
	if present {
		a := &anyenc.Arena{}
		row := a.NewObject()
		row.Set("id", a.NewString(objectId))
		return row, nil
	}
	return nil, fmt.Errorf("spaceimpl: object %s: %w", objectId, space.ErrNotFound)
}

// liveObjectRow reports whether v is a present, non-tombstoned row.
func liveObjectRow(v *anyenc.Value) bool {
	return v != nil && v.Get(crdt.DeletedAtField) == nil
}

// Derive creates a deterministic object from a seed. Idempotent — a
// second call with the same seed returns the same id and, when the
// requested Types are already attached, writes no change at all.
func (o *objectService) Derive(ctx context.Context, opts space.DeriveObjectOpts) (string, error) {
	derive := spaceobjects.DeriveOpts{
		ChangeType:    objectChangeType,
		ChangePayload: opts.Seed,
		ParentId:      opts.ParentId,
	}
	// A derived tree cannot be deleted, so a meta type is refused before
	// anything is minted, and only when it would be set: an object that
	// already has a type keeps it (missingMembers).
	if properties.IsMetaType(opts.Type) {
		id, err := o.parent.store.DeriveId(ctx, derive)
		if err != nil {
			return "", err
		}
		members, err := o.parent.store.ObjectMembers(ctx, id)
		if err != nil {
			return "", err
		}
		if members.Type == "" {
			return "", fmt.Errorf("%w: DeriveObjectOpts.Type %q", space.ErrMetaType, opts.Type)
		}
	}
	if opts.Type == "" {
		// The rule is checked before anything is minted, like Create:
		// the id is a pure function of the seed, and the row tells
		// whether the object already has a type.
		id, err := o.parent.store.DeriveId(ctx, derive)
		if err != nil {
			return "", err
		}
		members, err := o.parent.store.ObjectMembers(ctx, id)
		if err != nil {
			return "", err
		}
		if members.Type == "" {
			// A child not here yet is refused for its parent's state
			// first: on a device the parent hasn't reached, the caller
			// needs the retry-after-sync sentinel, not a type.
			if opts.ParentId != "" {
				if _, err := o.parent.store.CheckDeriveParent(ctx, id, opts.ParentId); err != nil {
					return "", err
				}
			}
			return "", fmt.Errorf("%w: DeriveObjectOpts.Type on an object with no type yet", space.ErrTypeRequired)
		}
	}
	if len(opts.Collections) > 0 {
		id, err := o.parent.store.DeriveId(ctx, derive)
		if err != nil {
			return "", err
		}
		members, err := o.parent.store.ObjectMembers(ctx, id)
		if err != nil {
			return "", err
		}
		if exceedsDirectCollections(members.DirectCollections, opts.Collections) {
			return "", fmt.Errorf("%w (%d)", space.ErrTooManyCollections, properties.MaxDirectCollections)
		}
	}
	if id, ok := o.derivedAsAsked(ctx, derive, opts); ok {
		return id, nil
	}
	obj, err := o.parent.store.Derive(ctx, derive)
	if err != nil {
		return "", err
	}
	objectId := obj.Id()

	// Membership is idempotent in the DAG, not just in state: the
	// requested type is set only when the row has none (a type it
	// already has is never replaced), and only the collections the row
	// lacks are added, one $addToSet op each — never a whole-array
	// $set, so a collection attached concurrently is not clobbered.
	// Derive runs on hot resolve paths ("the well-known chat/brain
	// object of this space"), so a no-op call must not append a change.
	setType, missing, err := o.missingMembers(ctx, objectId, opts.Type, opts.Collections)
	if err != nil {
		return "", err
	}
	if setType != "" || len(missing) > 0 {
		if err := o.attachMembers(ctx, objectId, setType, missing); err != nil {
			return "", err
		}
	}
	return objectId, nil
}

// derivedAsAsked returns the id of an object that is already derived here
// and has the wanted membership, without loading it. Anything else is left
// to the load.
func (o *objectService) derivedAsAsked(ctx context.Context, derive spaceobjects.DeriveOpts, opts space.DeriveObjectOpts) (objectId string, ok bool) {
	id, err := o.parent.store.DeriveId(ctx, derive)
	if err != nil || !o.parent.store.RowsCurrent(ctx, id) {
		return "", false
	}
	setType, missing, err := o.missingMembers(ctx, id, opts.Type, opts.Collections)
	return id, err == nil && setType == "" && len(missing) == 0
}

// missingMembers compares the wanted membership against the object's
// row: the type to set (empty when the row already has one; a row
// with none needs one — ErrTypeRequired) and the collections absent
// from the row (deduplicated, input order preserved). A missing row
// reads as nothing, so everything requested is reported on first
// derive.
func (o *objectService) missingMembers(ctx context.Context, objectId, wantType string, wantCollections []string) (string, []string, error) {
	current, err := o.parent.store.ObjectMembers(ctx, objectId)
	if err != nil {
		return "", nil, err
	}
	setType := ""
	if current.Type == "" {
		if wantType == "" {
			return "", nil, fmt.Errorf("%w: DeriveObjectOpts.Type on an object with no type yet", space.ErrTypeRequired)
		}
		setType = wantType
	}
	have := make(map[string]struct{}, len(current.DirectCollections)+len(wantCollections))
	for _, t := range current.DirectCollections {
		have[t] = struct{}{}
	}
	out := make([]string, 0, len(wantCollections))
	for _, t := range wantCollections {
		if _, dup := have[t]; dup {
			continue
		}
		have[t] = struct{}{}
		out = append(out, t)
	}
	return setType, out, nil
}

// attachMembers writes the membership the object lacks in one change:
// a $set of the type when setType is non-empty, one $addToSet per
// collection — the same ops SetType / AttachCollection use, so
// concurrent attaches merge instead of last-write-wins.
func (o *objectService) attachMembers(ctx context.Context, objectId, setType string, collections []string) error {
	// Membership alone carries no values, so it stamps no schema
	// constraint: a peer behind on the owners' definitions applies it
	// rather than parking the object typeless.
	obj, err := o.parent.store.Get(ctx, objectId)
	if err != nil {
		return err
	}
	arena := &anyenc.Arena{}
	ops := make([]crdt.Op, 0, 1+len(collections))
	if setType != "" {
		ops = append(ops, crdt.Op{
			Type:    crdt.OpSet,
			Path:    []string{anytype.TypeId, anytype.FieldType},
			Payload: arena.NewString(setType),
		})
	}
	for _, t := range collections {
		ops = append(ops, crdt.Op{
			Type:    crdt.OpAddToSet,
			Path:    []string{anytype.TypeId, anytype.FieldDirectCollections},
			Payload: arena.NewString(t),
		})
	}
	_, err = obj.LocalWrite(ctx, crdt.Change{
		Dataset: properties.Dataset,
		Records: []crdt.RecordChange{{
			Id:     objectId,
			Upsert: true,
			Ops:    ops,
		}},
	})
	return wrapSlotErr(err)
}

// Delete records the deletion in the any-sync settings tree — the
// authoritative, synced deletion record — and reclaims the object's local
// state.
//
// The settings-tree write propagates the deletion to every device and
// cascades to any bound children; each device's DeleteTree/MarkTreeDeleted
// callback then purges its own local projection. We also reclaim locally
// and synchronously so the object leaves local queries immediately: the
// store.DeleteTree call tombstones the object's own tree FIRST (so any-sync
// rejects any further apply and no concurrent inbound change can
// re-materialize the row) and then purges. It is best-effort — the async
// settings-tree cascade is authoritative and re-runs it (a no-op once the
// tree is deleted). No CRDT tombstone is written; any-sync's head storage
// is the durable, cross-device record that the tree is deleted.
func (o *objectService) Delete(ctx context.Context, objectId string) error {
	if objectId == "" {
		return errors.New("spaceimpl: Objects.Delete requires objectId")
	}
	if err := o.parent.writeGate(ctx); err != nil {
		return err
	}
	handle, err := o.parent.app.GetSpace(ctx, o.parent.id)
	if err != nil {
		return fmt.Errorf("spaceimpl: get space: %w", err)
	}
	if err := handle.Inner().DeleteTree(ctx, objectId); err != nil {
		if errors.Is(err, settings.ErrAlreadyDeleted) {
			return fmt.Errorf("spaceimpl: DeleteTree %s: %w: %w", objectId, space.ErrObjectDeleted, err)
		}
		return fmt.Errorf("spaceimpl: DeleteTree %s: %w", objectId, err)
	}
	// Local reclaim, so the object leaves local reads before Delete
	// returns. The async cascade runs DeleteTree as well and retries a
	// failure here; the tree is never purged without its tombstone, or a
	// reload of the live tree would bring the rows back.
	if err := o.parent.store.DeleteTree(ctx, objectId); err != nil {
		objectLog.Warn("delete: local reclaim failed; the deletion cascade retries it",
			zap.String("spaceId", o.parent.id), zap.String("objectId", objectId), zap.Error(err))
	}
	return nil
}

// needsBootstrap returns true when CreateObjectOpts carries any
// caller-supplied initial state.
func needsBootstrap(opts space.CreateObjectOpts) bool {
	if opts.Type != "" || len(opts.Collections) > 0 {
		return true
	}
	for _, props := range opts.InitialProperties {
		if len(props) > 0 {
			return true
		}
	}
	return false
}

// bootstrap writes the post-create initial state (membership +
// per-owner property values) into the object's `properties` dataset.
// One change regardless of how many owners / properties are being
// seeded — keeps the DAG clean — carrying one multi-field op for the
// membership and one per owner's values, with the template stamp on
// its own: a peer that does not know a field sheds that key, one that
// does not know an owner drops the op that carries it, and the rest of
// the row lands, so an object stays typed and named everywhere.
func (o *objectService) bootstrap(ctx context.Context, objectId string, opts space.CreateObjectOpts) (space.ModifyResult, error) {
	arena := &anyenc.Arena{}
	var ops []crdt.Op

	membership := arena.NewObject()
	if opts.Type != "" {
		membership.Set(anytype.TypeId+"."+anytype.FieldType, arena.NewString(opts.Type))
	}
	if len(opts.Collections) > 0 {
		arr := arena.NewArray()
		for i, t := range opts.Collections {
			arr.SetArrayItem(i, arena.NewString(t))
		}
		membership.Set(anytype.TypeId+"."+anytype.FieldDirectCollections, arr)
	}
	if opts.Type != "" || len(opts.Collections) > 0 {
		ops = append(ops, crdt.Op{Type: crdt.OpSet, Payload: membership})
	}
	for _, typeId := range uniqueOwners(opts) {
		kv := opts.InitialProperties[typeId]
		if len(kv) == 0 {
			continue
		}
		group := arena.NewObject()
		var stamp *anyenc.Value
		n := 0
		for propId, val := range kv {
			if typeId == anytype.TypeId && (propId == anytype.FieldType || propId == anytype.FieldCollections || propId == anytype.FieldDirectCollections) {
				// Membership has one source, Type / Collections: a value
				// here would make the pre-flight check one type and the
				// apply write another.
				continue
			}
			v, err := goToAnyenc(arena, val)
			if err != nil {
				return space.ModifyResult{}, fmt.Errorf("InitialProperties[%s.%s]: %w", typeId, propId, err)
			}
			if typeId == anytype.TypeId && propId == anytype.FieldTemplate {
				stamp = v
				continue
			}
			group.Set(typeId+"."+propId, v)
			n++
		}
		if n > 0 {
			ops = append(ops, crdt.Op{Type: crdt.OpSet, Payload: group})
		}
		if stamp != nil {
			only := arena.NewObject()
			only.Set(anytype.TypeId+"."+anytype.FieldTemplate, stamp)
			ops = append(ops, crdt.Op{Type: crdt.OpSet, Payload: only})
		}
	}

	// Compute DataVersion across every owner touched: the type, the
	// collections and the keys of opts.InitialProperties. Each
	// contributes one (ownerId, latestShortId) pair if available.
	touched := uniqueOwners(opts)
	dataVersion, err := dataVersionForOwners(ctx, o.parent.store.Registry(), touched, opts.InitialProperties)
	if err != nil {
		return space.ModifyResult{}, err
	}
	obj, err := o.parent.store.Get(ctx, objectId)
	if err != nil {
		return space.ModifyResult{}, err
	}
	res, err := obj.LocalWrite(ctx, crdt.Change{
		Dataset:     properties.Dataset,
		DataVersion: dataVersion,
		Records: []crdt.RecordChange{
			{
				Id:     objectId,
				Upsert: true,
				Ops:    ops,
			},
		},
	})
	if err != nil {
		return space.ModifyResult{}, wrapSlotErr(err)
	}
	return o.parent.modifyResult(ctx, res), nil
}

func exceedsDirectCollections(have, want []string) bool {
	seen := make(map[string]struct{}, len(have)+len(want))
	for _, id := range have {
		if id != "" {
			seen[id] = struct{}{}
		}
	}
	added := false
	for _, id := range want {
		if id == "" {
			continue
		}
		if _, ok := seen[id]; !ok {
			seen[id] = struct{}{}
			added = true
		}
	}
	return added && len(seen) > properties.MaxDirectCollections
}
