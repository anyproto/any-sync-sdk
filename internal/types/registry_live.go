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
	"github.com/anyproto/any-store/v2/query"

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
// Every other lookup reads any-store; nothing is cached.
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
			if version := v.GetString(crdt.VersionsKey, "id"); version != "" {
				if shortId, ok := byVersion[version]; ok {
					defs.creating[p.Id] = shortId
				}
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
	if f := r.frozenFor(typeId); f != nil {
		kind, ok := f.kinds[propId]
		return kind, ok
	}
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
	// A rebuild that froze the type during the read may have wiped what the read saw.
	if f := r.frozenFor(typeId); f != nil {
		return slices.Clone(f.props), f.hasProps
	}
	if err != nil || !found {
		return nil, false
	}
	return out, true
}

// KnownShortId reports whether the type's shortIds dataset has a row
// with id = shortId. Rows are only added: one per change to the type's
// property or dataset definitions. A static type has no shortIds.
func (r *LiveRegistry) KnownShortId(ctx context.Context, typeId, shortId string) (bool, error) {
	if !r.hasShortIds(typeId) {
		return false, nil
	}
	if f := r.frozenFor(typeId); f != nil {
		_, known := f.shortIds[shortId]
		return known, nil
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

// KnownShortIds checks shortIds against the type's shortIds dataset in
// one read and returns the ones it does not hold, in a slice of its
// own: nil when it holds them all, every one of them for a static type
// or on an error.
func (r *LiveRegistry) KnownShortIds(ctx context.Context, typeId string, shortIds []string) (missing []string, err error) {
	switch {
	case len(shortIds) == 0:
		return nil, nil
	case !r.hasShortIds(typeId):
		return slices.Clone(shortIds), nil
	case len(shortIds) == 1:
		known, err := r.KnownShortId(ctx, typeId, shortIds[0])
		if known {
			return nil, nil
		}
		return slices.Clone(shortIds), err
	}
	if f := r.frozenFor(typeId); f != nil {
		for _, id := range shortIds {
			if _, known := f.shortIds[id]; !known {
				missing = append(missing, id)
			}
		}
		return missing, nil
	}
	filter := idsFilter(idPath, shortIds)
	held := make([]bool, len(shortIds))
	_, err = r.readCollection(ctx, typeId, "shortIds", func(coll anystore.Collection) error {
		clear(held)
		return findValues(ctx, coll, filter, func(v *anyenc.Value) {
			id := v.GetStringBytes("id")
			for i := range shortIds {
				if string(id) == shortIds[i] {
					held[i] = true
				}
			}
		})
	})
	if err != nil {
		return slices.Clone(shortIds), err
	}
	for i, id := range shortIds {
		if !held[i] {
			missing = append(missing, id)
		}
	}
	return missing, nil
}

// LatestShortId returns the lexicographically-greatest `_ver.id` from
// the type's shortIds dataset. The lex-monotonic VersionId allocator
// guarantees this is the most-recently-applied important change.
//
// Returns ("", nil) when the type has had no important changes yet
// (e.g. a type with no properties) or is static.
func (r *LiveRegistry) LatestShortId(ctx context.Context, typeId string) (string, error) {
	if !r.hasShortIds(typeId) {
		return "", nil
	}
	if f := r.frozenFor(typeId); f != nil {
		return f.latest, nil
	}
	var latest string
	_, err := r.readCollection(ctx, typeId, "shortIds", func(coll anystore.Collection) (err error) {
		latest, _, err = readLatest(ctx, coll, "")
		return err
	})
	if f := r.frozenFor(typeId); f != nil {
		return f.latest, nil
	}
	if err != nil {
		return "", fmt.Errorf("types: latest shortId: %w", err)
	}
	return latest, nil
}

// WriteShortIds returns the shortIds a write of propIds under typeId
// depends on: the type's latest, and the shortId of the change that
// created each property. A property record carries the `_ver.id` of the
// shortIds row its creating change projected, unless an upsert that
// projected no shortIds row lowered it; a property with no such row adds
// nothing. Empty for a static type.
func (r *LiveRegistry) WriteShortIds(ctx context.Context, typeId string, propIds []string) ([]string, error) {
	if !r.hasShortIds(typeId) {
		return nil, nil
	}
	if f := r.frozenFor(typeId); f != nil {
		return f.writeShortIds(propIds), nil
	}
	var created []string
	if len(propIds) > 0 {
		filter := idsFilter(idPath, propIds)
		created = make([]string, 0, len(propIds))
		_, err := r.readCollection(ctx, typeId, "properties", func(coll anystore.Collection) error {
			created = created[:0]
			return findValues(ctx, coll, filter, func(v *anyenc.Value) {
				if ver := v.GetString("_ver", "id"); ver != "" && !slices.Contains(created, ver) {
					created = append(created, ver)
				}
			})
		})
		if f := r.frozenFor(typeId); f != nil {
			return f.writeShortIds(propIds), nil
		}
		if err != nil {
			return nil, fmt.Errorf("types: property versions of %s: %w", typeId, err)
		}
	}
	out := make([]string, 0, 1+len(created))
	_, err := r.readCollection(ctx, typeId, "shortIds", func(coll anystore.Collection) error {
		out = out[:0]
		only := ""
		if len(created) == 1 {
			only = created[0]
		}
		latest, named, err := readLatest(ctx, coll, only)
		if err != nil {
			return err
		}
		if latest != "" {
			out = append(out, latest)
		}
		// The latest row is the only one to name.
		if len(created) == 0 || named {
			return nil
		}
		return findValues(ctx, coll, idsFilter(verIdPath, created), func(v *anyenc.Value) {
			if id := v.GetString("id"); id != latest {
				out = append(out, id)
			}
		})
	})
	if f := r.frozenFor(typeId); f != nil {
		return f.writeShortIds(propIds), nil
	}
	if err != nil {
		return nil, fmt.Errorf("types: shortIds of %s: %w", typeId, err)
	}
	return out, nil
}

// hasShortIds reports whether typeId can have a shortIds dataset: a
// static type's definitions are compiled in, so nothing is opened for it.
func (r *LiveRegistry) hasShortIds(typeId string) bool {
	if r == nil || r.db == nil || typeId == "" {
		return false
	}
	_, static := r.static[typeId]
	return !static
}

// readCollection reads the named per-type-object collection; found is false
// when no writer has made the dataset yet.
func (r *LiveRegistry) readCollection(ctx context.Context, typeId, dataset string, read func(anystore.Collection) error) (found bool, err error) {
	return crdt.ReadCollection(ctx, r.db, typeId+"_"+dataset, read)
}

var (
	idPath    = []string{"id"}
	verIdPath = []string{"_ver", "id"}
)

func idsFilter(path []string, ids []string) query.Filter {
	a := &anyenc.Arena{}
	vals := make([]*anyenc.Value, len(ids))
	for i, id := range ids {
		vals[i] = a.NewString(id)
	}
	return query.Key{Path: path, Filter: query.NewInValue(vals...)}
}

func findValues(ctx context.Context, coll anystore.Collection, filter query.Filter, each func(*anyenc.Value)) error {
	iter, err := coll.Find(filter).Iter(ctx)
	if err != nil {
		return err
	}
	defer iter.Close()
	for iter.Next() {
		doc, err := iter.Doc()
		if err != nil {
			return err
		}
		each(doc.Value())
	}
	return iter.Err()
}

// readProps returns the property definitions a type's collection holds.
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

// readLatest returns the id of the record created last, "" when there
// is none, and whether verId is its `_ver.id`.
func readLatest(ctx context.Context, coll anystore.Collection, verId string) (id string, isVer bool, err error) {
	iter, err := coll.Find(nil).Sort("-_ver.id").Limit(1).Iter(ctx)
	if err != nil {
		return "", false, err
	}
	defer iter.Close()
	if !iter.Next() {
		return "", false, iter.Err()
	}
	doc, err := iter.Doc()
	if err != nil {
		return "", false, err
	}
	v := doc.Value()
	return v.GetString("id"), verId != "" && string(v.GetStringBytes("_ver", "id")) == verId, nil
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

// writeShortIds mirrors LiveRegistry.WriteShortIds.
func (f *frozenDefs) writeShortIds(propIds []string) []string {
	out := make([]string, 0, 1+len(propIds))
	if f.latest != "" {
		out = append(out, f.latest)
	}
	for _, id := range propIds {
		if shortId, ok := f.creating[id]; ok && !slices.Contains(out, shortId) {
			out = append(out, shortId)
		}
	}
	return out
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
