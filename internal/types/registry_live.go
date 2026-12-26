package types

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/schema"
)

// LiveRegistry is the real Registry: it answers kind / shortId
// lookups by reading the per-type-object collections on the SDK DB.
//
// An owner whose collections are being rebuilt is frozen: its lookups
// answer from the definitions captured before the rebuild wiped them
// (Freeze), so no reader meets a half-replayed owner. Every lookup
// consults frozenFor first.
//
// No in-memory caching in v1 — every lookup hits any-store. Cheap
// for the gate (single FindId by id) and avoids invalidation
// bookkeeping. Add caching with an event-driven invalidation when
// the gate's hot path benchmarks demand it.
//
// Naming convention: collections are `<typeId>/properties` (defs)
// and `<typeId>/shortIds` (sibling). Both are written by
// typetype.PropertyHandler at apply time.
type LiveRegistry struct {
	db anystore.DB

	// static is the schema overlay for types whose definitions don't
	// live in a per-type-object `properties` collection: the built-in
	// `any` / `spaceIndex` tables and every registered external type's
	// declared Properties. Keyed typeId → propId → PropInfo. Read-only
	// after construction. A typeId present here is resolved ENTIRELY
	// from the overlay (no defs-collection fallback); user types are
	// absent here and fall through to the collection read.
	static map[string]map[string]PropInfo

	// frozen is shared by every view of the registry.
	frozen *frozenOwners
	// own is the owner this view reads from its collections even while
	// it is frozen.
	own string
}

// NewLiveRegistry returns a Registry bound to the given SDK DB and a
// static schema overlay (built-ins + registered external types).
// Pass a nil db to disable collection lookups (overlay-only, e.g.
// equivalent to StubRegistry{} for user types); pass a nil overlay
// for none.
func NewLiveRegistry(db anystore.DB, static map[string]map[string]PropInfo) *LiveRegistry {
	return &LiveRegistry{db: db, static: static, frozen: &frozenOwners{}}
}

// Own returns a view of the registry that reads ownerId from its
// collections even while it is frozen: the owner's own rebuild validates
// against the definitions it replays. Every other owner resolves as in r.
func (r *LiveRegistry) Own(ownerId string) *LiveRegistry {
	if r == nil || ownerId == "" {
		return r
	}
	view := *r
	view.own = ownerId
	return &view
}

// Freeze captures ownerId's property definitions and shortIds and serves
// them in place of its collections until Unfreeze. An owner already frozen
// keeps the view it has.
func (r *LiveRegistry) Freeze(ctx context.Context, ownerId string) error {
	if r == nil || r.db == nil || r.frozen == nil || r.frozen.get(ownerId) != nil {
		return nil
	}
	defs, err := r.readDefs(ctx, ownerId)
	if err != nil {
		return fmt.Errorf("types: freeze %s: %w", ownerId, err)
	}
	r.frozen.put(ownerId, defs)
	return nil
}

// Unfreeze makes ownerId read from its collections again and reports
// whether it was frozen.
func (r *LiveRegistry) Unfreeze(ownerId string) bool {
	if r == nil || r.frozen == nil {
		return false
	}
	return r.frozen.remove(ownerId)
}

// UnfreezeAll drops every frozen view.
func (r *LiveRegistry) UnfreezeAll() {
	if r != nil && r.frozen != nil {
		r.frozen.clear()
	}
}

// IsFrozen reports whether ownerId answers from a frozen view.
func (r *LiveRegistry) IsFrozen(ownerId string) bool {
	return r != nil && r.frozen != nil && r.frozen.get(ownerId) != nil
}

// frozenFor is nil when the view reads ownerId's collections.
func (r *LiveRegistry) frozenFor(ownerId string) *frozenDefs {
	if r.frozen == nil || r.own == ownerId {
		return nil
	}
	return r.frozen.get(ownerId)
}

func (r *LiveRegistry) readDefs(ctx context.Context, ownerId string) (defs *frozenDefs, err error) {
	tx, err := r.db.ReadTx(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Commit() }()
	txCtx := tx.Context()
	defs = &frozenDefs{
		kinds:    map[string]schema.Kind{},
		shortIds: map[string]struct{}{},
		creating: map[string]string{},
	}
	// A shortId row and the definitions its change created carry the same
	// `_ver.id`.
	byVersion := map[string]string{}
	var latestVersion string
	if _, err = r.readCollection(txCtx, ownerId, "shortIds", func(coll anystore.Collection) error {
		clear(defs.shortIds)
		clear(byVersion)
		defs.latest, latestVersion = "", ""
		return eachDoc(txCtx, coll, func(v *anyenc.Value) {
			id, version := v.GetString("id"), v.GetString(crdt.VersionsKey, "id")
			defs.shortIds[id] = struct{}{}
			byVersion[version] = id
			if defs.latest == "" || version > latestVersion {
				defs.latest, latestVersion = id, version
			}
		})
	}); err != nil {
		return nil, err
	}
	defs.hasProps, err = r.readCollection(txCtx, ownerId, "properties", func(coll anystore.Collection) error {
		defs.props = defs.props[:0]
		clear(defs.kinds)
		clear(defs.creating)
		return eachDoc(txCtx, coll, func(v *anyenc.Value) {
			p, ok := propInfoOf(v)
			if !ok {
				return
			}
			defs.props = append(defs.props, p)
			defs.kinds[p.Id] = p.Kind
			if shortId, ok := byVersion[v.GetString(crdt.VersionsKey, "id")]; ok {
				defs.creating[p.Id] = shortId
			}
		})
	})
	if err != nil {
		return nil, err
	}
	return defs, nil
}

// LookupKind resolves the declared kind of (typeId, propId): from the
// static overlay when typeId is a built-in / registered type,
// otherwise from the type's `properties` defs collection. Returns
// (KindUnknown, false) when the type, the property, or the kind is
// absent.
func (r *LiveRegistry) LookupKind(typeId, propId string) (schema.Kind, bool) {
	if r == nil {
		return schema.KindUnknown, false
	}
	if props, ok := r.static[typeId]; ok {
		p, ok := props[propId]
		if !ok {
			return schema.KindUnknown, false
		}
		return p.Kind, true
	}
	if f := r.frozenFor(typeId); f != nil {
		kind, ok := f.kinds[propId]
		return kind, ok
	}
	if r.db == nil {
		return schema.KindUnknown, false
	}
	ctx := context.Background()
	var label string
	_, err := r.readCollection(ctx, typeId, "properties", func(coll anystore.Collection) error {
		doc, err := coll.FindId(ctx, propId)
		if err != nil {
			return err
		}
		label = doc.Value().GetString("kind")
		return nil
	})
	if err != nil || label == "" {
		return schema.KindUnknown, false
	}
	return schema.ParseKind(label)
}

// TypeKnown reports whether a schema source exists for typeId: the
// static overlay (built-in / registered) or a materialised
// `<typeId>_properties` defs collection (a user type with at least
// one important change). Used by the writer-side validator to tell
// "type not here yet" apart from "type known, property unknown".
func (r *LiveRegistry) TypeKnown(typeId string) bool {
	if r == nil {
		return false
	}
	if _, ok := r.static[typeId]; ok {
		return true
	}
	if f := r.frozenFor(typeId); f != nil {
		return f.hasProps
	}
	if r.db == nil {
		return false
	}
	found, err := r.readCollection(context.Background(), typeId, "properties", func(anystore.Collection) error { return nil })
	return err == nil && found
}

// PropsOf returns the declared properties of typeId — from the static
// overlay, or by scanning the defs collection for a user type. ok is
// false only when neither source resolves (unknown type). An empty,
// existing type resolves as (nil, true).
func (r *LiveRegistry) PropsOf(typeId string) ([]PropInfo, bool) {
	if r == nil {
		return nil, false
	}
	if props, ok := r.static[typeId]; ok {
		out := make([]PropInfo, 0, len(props))
		for _, p := range props {
			out = append(out, p)
		}
		return out, true
	}
	if f := r.frozenFor(typeId); f != nil {
		return slices.Clone(f.props), f.hasProps
	}
	if r.db == nil {
		return nil, false
	}
	ctx := context.Background()
	var out []PropInfo
	found, err := r.readCollection(ctx, typeId, "properties", func(coll anystore.Collection) (err error) {
		out, err = readProps(ctx, coll)
		return err
	})
	if err != nil || !found {
		return nil, false
	}
	return out, true
}

// KnownShortId reports whether the type's shortIds dataset has a
// row with id = shortId. The shortId row itself is added or removed
// by typetype.PropertyHandler on every "important" change to the
// type's properties dataset.
func (r *LiveRegistry) KnownShortId(ctx context.Context, typeId, shortId string) (bool, error) {
	if r == nil {
		return false, nil
	}
	if f := r.frozenFor(typeId); f != nil {
		_, known := f.shortIds[shortId]
		return known, nil
	}
	if r.db == nil {
		return false, nil
	}
	known, err := r.readCollection(ctx, typeId, "shortIds", func(coll anystore.Collection) error {
		_, err := coll.FindId(ctx, shortId)
		return err
	})
	if errors.Is(err, anystore.ErrDocNotFound) {
		return false, nil
	}
	return known, err
}

// LatestShortId returns the lexicographically-greatest `_ver.id` from
// the type's shortIds dataset. The lex-monotonic VersionId allocator
// guarantees this is the most-recently-applied important change.
//
// Returns ("", nil) when the type has had no important changes yet
// (e.g. a type with no properties). Callers stamp DataVersion as
// empty in that case.
func (r *LiveRegistry) LatestShortId(ctx context.Context, typeId string) (string, error) {
	if r == nil {
		return "", nil
	}
	if f := r.frozenFor(typeId); f != nil {
		return f.latest, nil
	}
	if r.db == nil {
		return "", nil
	}
	var latest string
	_, err := r.readCollection(ctx, typeId, "shortIds", func(coll anystore.Collection) (err error) {
		latest, err = readLatestId(ctx, coll)
		return err
	})
	if err != nil {
		return "", fmt.Errorf("types: latest shortId: %w", err)
	}
	return latest, nil
}

// readCollection reads the named per-type-object collection; found is false
// when no writer has made the dataset yet.
func (r *LiveRegistry) readCollection(ctx context.Context, typeId, dataset string, read func(anystore.Collection) error) (found bool, err error) {
	return crdt.ReadCollection(ctx, r.db, typeId+"_"+dataset, read)
}

func readProps(ctx context.Context, coll anystore.Collection) (out []PropInfo, err error) {
	err = eachDoc(ctx, coll, func(v *anyenc.Value) {
		if p, ok := propInfoOf(v); ok {
			out = append(out, p)
		}
	})
	return out, err
}

// ok is false for a row without a kind this SDK knows.
func propInfoOf(v *anyenc.Value) (PropInfo, bool) {
	kind, ok := schema.ParseKind(v.GetString("kind"))
	if !ok {
		return PropInfo{}, false
	}
	// Absent / unparsable scope reads as the zero value, which
	// EffectiveScope normalizes to ScopeSynced — pre-scope
	// definitions keep their historical behavior.
	scope, _ := schema.ParseScope(v.GetString("scope"))
	return PropInfo{
		Id:    v.GetString("id"),
		Name:  v.GetString("name"),
		Kind:  kind,
		Scope: scope,
	}, true
}

func eachDoc(ctx context.Context, coll anystore.Collection, visit func(v *anyenc.Value)) error {
	iter, err := coll.Find(nil).Iter(ctx)
	if err != nil {
		return err
	}
	defer iter.Close()
	for iter.Next() {
		doc, err := iter.Doc()
		if err != nil {
			return err
		}
		visit(doc.Value())
	}
	return iter.Err()
}

// readLatestId returns the id of the record created last, "" when there is none.
func readLatestId(ctx context.Context, coll anystore.Collection) (string, error) {
	iter, err := coll.Find(nil).Sort("-_ver.id").Limit(1).Iter(ctx)
	if err != nil {
		return "", err
	}
	defer iter.Close()
	if !iter.Next() {
		return "", iter.Err()
	}
	doc, err := iter.Doc()
	if err != nil {
		return "", err
	}
	return doc.Value().GetString("id"), nil
}

// Compile-time check that LiveRegistry satisfies Registry.
var _ Registry = (*LiveRegistry)(nil)

// frozenDefs is one owner's definitions as its collections held them
// before a rebuild.
type frozenDefs struct {
	kinds    map[string]schema.Kind
	shortIds map[string]struct{}
	// creating maps a property id to the shortId of the change that created it.
	creating map[string]string
	latest   string
	props    []PropInfo
	// hasProps: the properties collection existed, so the type is known.
	hasProps bool
}

// frozenOwners is the copy-on-write set of frozen owners. mu orders
// writers only and is a leaf: nothing is called while it is held.
type frozenOwners struct {
	byOwner atomic.Pointer[map[string]*frozenDefs]
	mu      sync.Mutex
}

func (f *frozenOwners) get(ownerId string) *frozenDefs {
	m := f.byOwner.Load()
	if m == nil {
		return nil
	}
	return (*m)[ownerId]
}

// put installs defs for ownerId unless it is frozen already.
func (f *frozenOwners) put(ownerId string, defs *frozenDefs) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cur := f.byOwner.Load()
	if cur != nil {
		if _, ok := (*cur)[ownerId]; ok {
			return
		}
	}
	next := make(map[string]*frozenDefs, 1)
	if cur != nil {
		next = maps.Clone(*cur)
	}
	next[ownerId] = defs
	f.byOwner.Store(&next)
}

func (f *frozenOwners) remove(ownerId string) (was bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cur := f.byOwner.Load()
	if cur == nil {
		return false
	}
	if _, ok := (*cur)[ownerId]; !ok {
		return false
	}
	if len(*cur) == 1 {
		f.byOwner.Store(nil)
		return true
	}
	next := maps.Clone(*cur)
	delete(next, ownerId)
	f.byOwner.Store(&next)
	return true
}

func (f *frozenOwners) clear() {
	f.mu.Lock()
	f.byOwner.Store(nil)
	f.mu.Unlock()
}
