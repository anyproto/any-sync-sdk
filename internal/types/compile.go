package types

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"slices"
	"strconv"
	"strings"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"

	"github.com/anyproto/any-sync-sdk/internal/anyencx"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/schema"
)

// CompiledDataset is one dataset declaration folded out of a type
// object's `datasets` records.
type CompiledDataset struct {
	// Search mirrors the head's search annotation (also inside Schema).
	Search *schema.SearchFields
	// Name is the dataset's collection name — the module's canonical
	// collection for a canonical dataset, `<typeId>_<key>` otherwise.
	Name string
	// Key is the dataset's slug inside its type; for a canonical
	// dataset it equals the canonical collection name.
	Key string
	// Module is the module serving the dataset (`records` for the
	// generic schema-enforced kind).
	Module string
	// PartId is the owning part record's id.
	PartId string
	// DefId is the head record's id — the definition's stable identity.
	DefId string
	// TypeId is the declaring type object.
	TypeId string
	// DisplayName / Description are the head's mutable display fields.
	DisplayName string
	Description string
	// SchemaRev fingerprints the compiled declaration. A controller
	// registered with an older rev (a field added/removed since it was
	// built) is stale and gets lazily evicted; identical declarations
	// on every peer produce the identical rev.
	SchemaRev string

	// InvalidReason explains why Invalid is true; empty when valid.
	InvalidReason string
	// FieldDefIds are the field records' ids, aligned with
	// Schema.Fields — the identities RemoveDatasetField targets.
	FieldDefIds []string
	// ShortIds are the shortIds every change to the dataset names:
	// those of the changes that created its live heads and its stamped
	// fields, and of the type's dataset-definition removals.
	ShortIds []string
	// FieldShortIds maps a field key to the shortIds of the changes
	// that created its live records. Records datasets only.
	FieldShortIds map[string][]string
	// Schema is the compiled declaration the generic schema handler
	// enforces. Empty for a module-served dataset — the module owns the
	// schema.
	Schema schema.Dataset
	// Indexes are the dataset's declared indexes in creation order,
	// invalid ones included (flagged). Records datasets only.
	Indexes []CompiledIndex
	// Canonical is the head's stored marker: the dataset is its
	// module's canonical collection instead of a namespaced one.
	Canonical bool
	// Shared marks a records dataset whose records from every object
	// live in one collection per space.
	Shared bool
	// SkipHistory mirrors the head's skipHistory flag.
	SkipHistory bool
	// Invalid marks a definition whose folded declaration fails
	// validation (e.g. author rules without a creator stamp — a
	// cross-record fact no record-local handler check can see — or an
	// unknown module). Invalid definitions never register or accept
	// data, but they stay VISIBLE so the management API can repair or
	// remove them — otherwise their key would wedge unreachably.
	Invalid bool
}

// CompiledIndex is one declared index folded out of a type object's
// index records.
type CompiledIndex struct {
	// DefId is the index record's id — what RemoveDatasetIndex targets.
	DefId string
	// DefIds are the ids of every live record declaring the key on the
	// dataset: DefId and the concurrent duplicates the fold hides. A
	// removal takes them all, or a hidden one would take its place.
	DefIds []string
	schema.Index
	// Invalid marks an index that is never built: a path that names no
	// declared scalar field (a field removed since), or one past the
	// per-dataset limit. It stays visible so it can be removed.
	Invalid       bool
	InvalidReason string
}

// StoreIndexes lists the any-store indexes the dataset's valid declared
// indexes need, one per distinct shape.
func (c *CompiledDataset) StoreIndexes() []anystore.IndexInfo {
	var out []anystore.IndexInfo
	seen := make(map[string]struct{}, len(c.Indexes))
	for i := range c.Indexes {
		idx := &c.Indexes[i]
		if idx.Invalid {
			continue
		}
		name := idx.StoreName()
		if _, dup := seen[name]; dup {
			continue
		}
		seen[name] = struct{}{}
		out = append(out, anystore.IndexInfo{Name: name, Fields: idx.Fields, Sparse: idx.Sparse})
	}
	return out
}

// CompiledPart is one part folded out of a type object's records: the
// display slice plus the datasets declared under it.
type CompiledPart struct {
	Id     string // the part record's id
	Key    string
	TypeId string
	Name   string
	Icon   string
	Pos    string
	Hidden bool
	UI     map[string]any
	Uses   []string
	// Datasets are the part's datasets in key order, invalid ones
	// included (flagged).
	Datasets []CompiledDataset
}

// CompiledType is a type's parts and the flat view over their datasets.
type CompiledType struct {
	Parts    []CompiledPart
	Datasets []CompiledDataset
}

// schemaRev fingerprints a compiled declaration deterministically:
// json.Marshal sorts object keys, fields ride in the compiler's stable
// order, so equal declarations hash equal everywhere. The descriptive
// slice (Description, XFormat) is stripped first — it is not enforced,
// so a display edit must not rotate the revision and evict every
// registered controller.
func schemaRev(ds schema.Dataset) string {
	behavioral := ds
	behavioral.Fields = make([]schema.Field, len(ds.Fields))
	for i, f := range ds.Fields {
		f.Description = ""
		f.XFormat = nil
		behavioral.Fields[i] = f
	}
	raw, err := json.Marshal(behavioral)
	if err != nil {
		return ""
	}
	return hashRev(raw)
}

// moduleRev fingerprints a module-served instance: the module owns the
// schema, so the revision is the (module, key) identity — it never
// rotates from a declaration edit.
func moduleRev(module, key string) string {
	return hashRev([]byte("module:" + module + ":" + key))
}

func hashRev(raw []byte) string {
	h := fnv.New64a()
	_, _ = h.Write(raw)
	return strconv.FormatUint(h.Sum64(), 36)
}

// fieldFingerprint is the behavioral slice of a field declaration: what
// two concurrent declarations of one key must agree on for the field to
// count as declared with the dataset. Normalized first, so an implied
// default and its explicit spelling fingerprint the same.
func fieldFingerprint(f schema.Field) string {
	f = schema.Dataset{Fields: []schema.Field{f}}.Normalized().Fields[0]
	raw, err := json.Marshal(struct {
		Schema    *schema.Schema
		Scope     schema.Scope
		Required  bool
		MutableBy schema.Mutability
		Stamp     schema.Stamp
	}{f.Schema, f.Scope, f.Required, f.MutableBy, f.Stamp})
	if err != nil {
		return ""
	}
	return string(raw)
}

// declaredWithEveryHead reports whether byHead (head id → fingerprint)
// holds one agreeing declaration for each live head of the key.
func declaredWithEveryHead(byHead map[string]string, hs []*headRec) bool {
	if len(byHead) < len(hs) {
		return false
	}
	first := ""
	for i, h := range hs {
		fp, ok := byHead[h.id]
		if !ok {
			return false
		}
		if i == 0 {
			first = fp
		} else if fp != first {
			return false
		}
	}
	return true
}

// compileIndexes orders a dataset's index winners by creation and
// validates each against the folded declaration.
func compileIndexes(ds schema.Dataset, byKey map[string]*indexRec, ids map[string][]string, shared bool) []CompiledIndex {
	if len(byKey) == 0 {
		return nil
	}
	ordered := make([]*indexRec, 0, len(byKey))
	for _, x := range byKey {
		ordered = append(ordered, x)
	}
	slices.SortFunc(ordered, func(a, b *indexRec) int {
		return cmp.Or(cmp.Compare(a.created, b.created), cmp.Compare(a.index.Key, b.index.Key))
	})
	out := make([]CompiledIndex, 0, len(ordered))
	valid := 0
	for _, x := range ordered {
		all := slices.Clone(ids[x.index.Key])
		slices.Sort(all)
		ci := CompiledIndex{DefId: x.id, DefIds: all, Index: x.index}
		switch err := schema.ValidateIndexDecl(ds, x.index, shared); {
		case err != nil:
			ci.Invalid, ci.InvalidReason = true, err.Error()
		case valid >= schema.MaxDatasetIndexes:
			ci.Invalid = true
			ci.InvalidReason = fmt.Sprintf("a dataset holds at most %d indexes", schema.MaxDatasetIndexes)
		default:
			valid++
		}
		out = append(out, ci)
	}
	return out
}

// indexRev fingerprints a set of any-store indexes, order-free. Empty
// for no indexes.
func indexRev(infos []anystore.IndexInfo) string {
	if len(infos) == 0 {
		return ""
	}
	names := make([]string, len(infos))
	for i, info := range infos {
		names[i] = info.Name
	}
	slices.Sort(names)
	return hashRev([]byte(strings.Join(names, "|")))
}

// DatasetHeadKey resolves a live head record's dataset key by its
// record id — the winner OR a hidden concurrent duplicate. Empty when
// the id names no live head. Removal by a stale DefId (read before
// convergence) resolves its key here so the whole dataset goes, not
// just the hidden duplicate.
func DatasetHeadKey(ctx context.Context, db anystore.DB, typeId, defId string) (string, error) {
	if db == nil || defId == "" {
		return "", nil
	}
	var key string
	_, err := crdt.ReadCollection(ctx, db, typeId+"_datasets", func(coll anystore.Collection) error {
		doc, err := coll.FindId(ctx, defId)
		if err != nil {
			return err
		}
		if v := doc.Value(); liveDef(v) && v.GetString("def") == "dataset" {
			key = v.GetString("key")
		}
		return nil
	})
	if err != nil && !errors.Is(err, anystore.ErrDocNotFound) {
		return "", err
	}
	return key, nil
}

// DatasetHeadIds lists the live head record ids declaring key on the
// type object — the winner and every concurrent duplicate the compile
// layer hides. Nil when the type has no datasets collection.
func DatasetHeadIds(ctx context.Context, db anystore.DB, typeId, key string) ([]string, error) {
	return liveDefIds(ctx, db, typeId, "dataset", key)
}

// PartIds lists the live part record ids declaring key on the type
// object — the winner and every concurrent duplicate.
func PartIds(ctx context.Context, db anystore.DB, typeId, key string) ([]string, error) {
	return liveDefIds(ctx, db, typeId, "part", key)
}

func liveDefIds(ctx context.Context, db anystore.DB, typeId, def, key string) ([]string, error) {
	defs, _, err := readDefs(ctx, db, typeId)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, v := range defs {
		if v.GetString("def") == def && v.GetString("key") == key {
			out = append(out, v.GetString("id"))
		}
	}
	return out, nil
}

// readDefs returns the live part, dataset, field and index definitions of the
// type object; found is false when it has no datasets collection.
func readDefs(ctx context.Context, db anystore.DB, typeId string) (defs []*anyenc.Value, found bool, err error) {
	if db == nil {
		return nil, false, nil
	}
	found, err = crdt.ReadCollection(ctx, db, typeId+"_datasets", func(coll anystore.Collection) error {
		defs = nil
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
			if v := doc.Value(); liveDef(v) {
				defs = append(defs, anyencx.Clone(v))
			}
		}
		return iter.Err()
	})
	if err != nil {
		return nil, false, fmt.Errorf("types: dataset defs of %s: %w", typeId, err)
	}
	return defs, found, nil
}

// liveDef reports whether v is a definition that is not deleted.
func liveDef(v *anyenc.Value) bool {
	return v != nil && v.Type() == anyenc.TypeObject && v.Get("_deletedAt") == nil
}

// CompileDatasetDefs is the flat dataset view of CompileTypeParts —
// every dataset of every part, in collection order.
func CompileDatasetDefs(ctx context.Context, db anystore.DB, typeId string, modules Modules) ([]CompiledDataset, error) {
	ct, err := CompileTypeParts(ctx, db, typeId, modules)
	if err != nil || ct == nil {
		return nil, err
	}
	return ct.Datasets, nil
}

// shortIdRows is what a compile reads of a type's shortIds dataset.
type shortIdRows struct {
	// byVersion maps a row's `_ver.id` to its shortId. A definition
	// record carries the `_ver.id` of the row its creating change
	// projected, unless an upsert that projected no shortIds row
	// lowered it.
	byVersion map[string]string
	// removals are the shortIds of dataset-definition removals.
	removals []string
}

func (r shortIdRows) appendCreated(dst []string, created string) []string {
	if id := r.byVersion[created]; id != "" {
		return append(dst, id)
	}
	return dst
}

func readShortIdRows(ctx context.Context, db anystore.DB, typeId string) (rows shortIdRows, err error) {
	_, err = crdt.ReadCollection(ctx, db, typeId+"_shortIds", func(coll anystore.Collection) error {
		rows = shortIdRows{byVersion: map[string]string{}}
		return findValues(ctx, coll, nil, func(v *anyenc.Value) {
			id := v.GetString("id")
			if ver := v.GetString("_ver", "id"); ver != "" {
				rows.byVersion[ver] = id
			}
			if v.GetBool("removed") && v.GetString("src") == "datasets" {
				rows.removals = append(rows.removals, id)
			}
		})
	})
	if err != nil {
		return shortIdRows{}, fmt.Errorf("types: shortIds of %s: %w", typeId, err)
	}
	return rows, nil
}

func sortedUnique(ids []string) []string {
	switch len(ids) {
	case 0:
		return nil
	case 1:
		return ids
	}
	slices.Sort(ids)
	return slices.Compact(ids)
}

type headRec struct {
	search  *schema.SearchFields
	id      string
	created string // creation _ver.id, the dedup tiebreak
	key     string
	module  string
	partId  string
	display string
	descr   string
	ds      schema.Dataset
	// canonical is the stored marker (DefFieldCanonical).
	canonical bool
	// shared is the per-space marker (DefFieldPerSpace).
	shared bool

	skip bool
}

type fieldRec struct {
	id      string
	headId  string
	created string
	field   schema.Field
}

type indexRec struct {
	id      string
	headId  string
	created string
	index   schema.Index
}

type partRec struct {
	id      string
	created string
	key     string
	name    string
	icon    string
	pos     string
	hidden  bool
	ui      map[string]any
	uses    []string
}

// pinnedLeaves are the head fields two concurrent declarations of one
// key must agree on; a disagreement marks the definition invalid. The
// shared marker is not one of them: an SDK that predates it folds the
// same heads without reading it, so a disagreement must leave the
// definition valid here too. The winning head's marker decides.
func (h *headRec) pinnedLeaves() string {
	return fmt.Sprintf("%s|%t|%s|%t|%s|%s|%d|%s|%t",
		h.module, h.canonical, h.partId, h.ds.Dynamic, h.ds.IdRule, h.ds.IdPattern, h.ds.IdMaxLen, h.ds.DeleteBy, h.skip)
}

// CompileTypeParts folds a type object's `datasets` records into parts
// and dataset declarations — one storage pass, deterministic on
// converged records:
//
//   - tombstoned records are skipped;
//   - duplicate part keys fold into one: display from the smallest
//     creation `_ver.id`, datasets and `uses` unioned;
//   - a head whose part is absent, or a field whose head is absent, is
//     an orphan and is skipped;
//   - duplicate dataset keys within the type name the same collection
//     by construction: the smallest creation `_ver.id` is the
//     definition's identity and display, fields union by key across
//     every head (smallest `_ver.id` per key), and a disagreement on a
//     pinned leaf marks the definition invalid;
//   - a field is declared with the dataset when every live head of the
//     key declared it in the head's own change, identically; any other
//     field is additive (schema.Field.Additive): never required, and on
//     a Dynamic dataset synced, unstamped and mutable by anyone;
//   - `_ver.id` comparison is sound within one tree: orderId VALUES are
//     peer-local but their relative order converges, so every replica
//     picks the same winner;
//   - the collection rule (Modules.Collection) decides the collection
//     from the head's stored canonical marker; an unknown module or a
//     rule violation marks the definition invalid; a type holding two
//     canonical datasets of one module keeps the smallest `_ver.id` and
//     marks the rest invalid;
//   - a module-served dataset carries no fields (the module owns the
//     schema): field and index records under it are orphans;
//   - index records attach like fields and dedup by index key (smallest
//     `_ver.id`); one that fails ValidateIndexDecl against the folded
//     declaration, or is past MaxDatasetIndexes in creation order, is
//     flagged Invalid and never built;
//   - a `records` dataset whose folded declaration fails
//     ValidateDatasetDecl is emitted with Invalid set: visible for
//     repair/removal, never registered.
//
// Returns (nil, nil) when the type has no datasets collection.
func CompileTypeParts(ctx context.Context, db anystore.DB, typeId string, modules Modules) (*CompiledType, error) {
	if db == nil {
		return nil, nil
	}
	if modules == nil {
		modules = NewModules()
	}
	defs, found, err := readDefs(ctx, db, typeId)
	if err != nil || !found {
		return nil, err
	}

	var parts []*partRec
	var heads []*headRec
	var fields []*fieldRec
	var indexes []*indexRec

	for _, v := range defs {
		created := v.GetString("_ver", "id")
		switch v.GetString("def") {
		case "part":
			key := v.GetString("key")
			if key == "" {
				continue
			}
			p := &partRec{
				id:      v.GetString("id"),
				created: created,
				key:     key,
				name:    v.GetString("name"),
				icon:    v.GetString("icon"),
				pos:     v.GetString("pos"),
				hidden:  v.GetBool("hidden"),
				ui:      DecodeXFormat(v.Get("ui")),
			}
			for _, u := range v.GetArray("uses") {
				if u != nil && u.Type() == anyenc.TypeString {
					p.uses = append(p.uses, string(u.GetStringBytes()))
				}
			}
			parts = append(parts, p)
		case "dataset":
			key := v.GetString("key")
			if key == "" {
				continue
			}
			h := &headRec{
				id:      v.GetString("id"),
				created: created,
				key:     key,
				module:  v.GetString("module"),
				// The canonical marker is stored under `shared`.
				canonical: v.GetBool("shared"),
				partId:    v.GetString("part"),
				display:   v.GetString("displayName"),
				descr:     v.GetString("description"),
			}
			if h.module == "" {
				h.module = RecordsModule
			}
			h.ds.Dynamic = v.GetBool("dynamic")
			h.skip = v.GetBool("skipHistory")
			h.shared = v.GetBool("perSpace")
			if rule, ok := schema.ParseIdRule(v.GetString("idRule")); ok {
				h.ds.IdRule = rule
			}
			h.ds.IdPattern = v.GetString("idPattern")
			if ml := v.GetFloat64("idMaxLen"); ml > 0 {
				h.ds.IdMaxLen = int(ml)
			}
			if pol, ok := schema.ParseDeletePolicy(v.GetString("deleteBy")); ok {
				h.ds.DeleteBy = pol
			}
			if s := v.Get("search"); s != nil && s.Type() == anyenc.TypeObject {
				sf := &schema.SearchFields{
					Title: s.GetString("title"),
					Text:  schema.SearchTextFromAnyenc(s.Get("text")),
					Scope: s.GetString("scope"),
				}
				if sf.Title != "" || len(sf.Text) > 0 {
					h.search = sf
					h.ds.Search = sf
				}
			}
			heads = append(heads, h)
		case "field":
			headId := v.GetString("dataset")
			key := v.GetString("key")
			if headId == "" || key == "" {
				continue
			}
			shape, serr := schema.CompileShape(v)
			if serr != nil {
				continue // unparsable shape: drop the field, not the dataset
			}
			f := schema.Field{
				Id:          key,
				Name:        v.GetString("name"),
				Description: v.GetString("description"),
				Schema:      shape,
				XFormat:     DecodeXFormat(v.Get("x-format")),
			}
			if sc, ok := schema.ParseScope(v.GetString("scope")); ok {
				f.Scope = sc
			}
			if st, ok := schema.ParseStamp(v.GetString("stamp")); ok {
				f.Stamp = st
			}
			if mb, ok := schema.ParseMutability(v.GetString("mutableBy")); ok {
				f.MutableBy = mb
			}
			f.Required = v.GetBool("required")
			fields = append(fields, &fieldRec{id: v.GetString("id"), headId: headId, created: created, field: f})
		case "index":
			headId := v.GetString("dataset")
			key := v.GetString("key")
			if headId == "" || key == "" {
				continue
			}
			idx := schema.Index{Key: key, Sparse: v.GetBool("sparse")}
			for _, f := range v.GetArray("fields") {
				if f != nil && f.Type() == anyenc.TypeString {
					idx.Fields = append(idx.Fields, string(f.GetStringBytes()))
				}
			}
			indexes = append(indexes, &indexRec{id: v.GetString("id"), headId: headId, created: created, index: idx})
		}
	}
	if len(parts) == 0 {
		return &CompiledType{}, nil
	}

	// Parts: fold duplicates by key, smallest creation _ver.id wins the
	// display slice; every duplicate's id maps onto the winner so heads
	// referencing any of them attach to the same part.
	partWinner := make(map[string]*partRec, len(parts)) // key → winner
	partAlias := make(map[string]*partRec, len(parts))  // any part id → winner
	partUses := make(map[string]map[string]struct{}, len(parts))
	for _, p := range parts {
		if w, dup := partWinner[p.key]; !dup || p.created < w.created {
			partWinner[p.key] = p
		}
	}
	for _, p := range parts {
		w := partWinner[p.key]
		partAlias[p.id] = w
		u := partUses[w.id]
		if u == nil {
			u = map[string]struct{}{}
			partUses[w.id] = u
		}
		for _, use := range p.uses {
			u[use] = struct{}{}
		}
	}

	// Heads: attach to their (winning) part, group by key.
	headById := make(map[string]*headRec, len(heads))
	groups := make(map[string][]*headRec, len(heads)) // key → heads
	for _, h := range heads {
		w, ok := partAlias[h.partId]
		if !ok {
			continue // orphan head: unknown part
		}
		h.partId = w.id
		headById[h.id] = h
		groups[h.key] = append(groups[h.key], h)
	}

	// Fields: attach to any live head of their group, dedup per group key.
	fieldWinners := make(map[string]map[string]*fieldRec, len(groups)) // dataset key → field key → winner
	fieldCreated := make(map[string]map[string][]string, len(groups))  // dataset key → field key → creation of every record
	fieldStamped := make(map[string]map[string]bool, len(groups))      // dataset key → field key → a record declares a stamp
	for _, f := range fields {
		h, ok := headById[f.headId]
		if !ok {
			continue // orphan field
		}
		byKey := fieldWinners[h.key]
		if byKey == nil {
			byKey = make(map[string]*fieldRec)
			fieldWinners[h.key] = byKey
			fieldCreated[h.key] = make(map[string][]string)
			fieldStamped[h.key] = make(map[string]bool)
		}
		fieldCreated[h.key][f.field.Id] = append(fieldCreated[h.key][f.field.Id], f.created)
		if f.field.Stamp != schema.StampNone {
			fieldStamped[h.key][f.field.Id] = true
		}
		if w, dup := byKey[f.field.Id]; !dup || f.created < w.created {
			byKey[f.field.Id] = f
		}
	}

	// declaredWith: dataset key → field key → head id → fingerprint of
	// the field record that rode that head's own change. A field is
	// declared with the dataset when every live head of the key carries
	// one such record and they agree; otherwise it is additive.
	declaredWith := make(map[string]map[string]map[string]string, len(groups))
	for _, f := range fields {
		h, ok := headById[f.headId]
		if !ok || f.created != h.created {
			continue
		}
		byField := declaredWith[h.key]
		if byField == nil {
			byField = make(map[string]map[string]string)
			declaredWith[h.key] = byField
		}
		byHead := byField[f.field.Id]
		if byHead == nil {
			byHead = make(map[string]string)
			byField[f.field.Id] = byHead
		}
		byHead[h.id] = fieldFingerprint(f.field)
	}

	// Indexes: attach like fields, dedup per group by index key.
	indexWinners := make(map[string]map[string]*indexRec, len(groups)) // dataset key → index key → winner
	indexIds := make(map[string]map[string][]string, len(groups))      // dataset key → index key → every record id
	for _, x := range indexes {
		h, ok := headById[x.headId]
		if !ok {
			continue // orphan index
		}
		byKey := indexWinners[h.key]
		if byKey == nil {
			byKey = make(map[string]*indexRec)
			indexWinners[h.key] = byKey
			indexIds[h.key] = make(map[string][]string)
		}
		indexIds[h.key][x.index.Key] = append(indexIds[h.key][x.index.Key], x.id)
		if w, dup := byKey[x.index.Key]; !dup || x.created < w.created {
			byKey[x.index.Key] = x
		}
	}

	// One canonical dataset per module per type: the group with the
	// smallest winner creation keeps it.
	canonicalKeep := make(map[string]string) // module → dataset key
	canonicalCreated := make(map[string]string)
	keys := make([]string, 0, len(groups))
	for key, hs := range groups {
		keys = append(keys, key)
		slices.SortFunc(hs, func(a, b *headRec) int { return cmp.Compare(a.created, b.created) })
		w := hs[0]
		if !w.canonical {
			continue
		}
		if prev, taken := canonicalKeep[w.module]; !taken || w.created < canonicalCreated[w.module] || (w.created == canonicalCreated[w.module] && key < prev) {
			canonicalKeep[w.module] = key
			canonicalCreated[w.module] = w.created
		}
	}
	slices.Sort(keys)

	var rows shortIdRows
	if len(groups) > 0 {
		if rows, err = readShortIdRows(ctx, db, typeId); err != nil {
			return nil, err
		}
	}

	datasetsByPart := make(map[string][]CompiledDataset, len(partWinner))
	flat := make([]CompiledDataset, 0, len(groups))
	for _, key := range keys {
		hs := groups[key]
		w := hs[0]
		compiled := CompiledDataset{
			Key:         key,
			Module:      w.module,
			Canonical:   w.canonical,
			PartId:      w.partId,
			DefId:       w.id,
			TypeId:      typeId,
			SkipHistory: w.skip,
			// Records only: a module head carrying the marker is
			// served as an SDK that predates it serves it.
			Shared:      w.shared && w.module == RecordsModule,
			Search:      w.search,
			DisplayName: w.display,
			Description: w.descr,
		}
		invalid := func(reason string) {
			compiled.Invalid = true
			compiled.InvalidReason = reason
		}
		pinned := w.pinnedLeaves()
		for _, h := range hs[1:] {
			if h.pinnedLeaves() != pinned {
				invalid(fmt.Sprintf("concurrent declarations of %q disagree on pinned fields", key))
				break
			}
		}
		name, cerr := modules.Collection(typeId, key, w.module, w.canonical)
		if cerr != nil && !compiled.Invalid {
			invalid(cerr.Error())
		}
		if cerr == nil {
			compiled.Name = name
		} else {
			compiled.Name = CollectionName(typeId, key)
		}
		if w.canonical && canonicalKeep[w.module] != key && !compiled.Invalid {
			invalid(fmt.Sprintf("type already declares the canonical %q dataset (%q)", w.module, canonicalKeep[w.module]))
		}

		// A peer that lacks one of the concurrent heads, or one of the
		// removals, folds another declaration.
		shortIds := make([]string, 0, len(rows.removals)+len(hs))
		shortIds = append(shortIds, rows.removals...)
		for _, h := range hs {
			shortIds = rows.appendCreated(shortIds, h.created)
		}
		if w.module == RecordsModule {
			ds := w.ds
			var fieldIds []string
			if byKey := fieldWinners[key]; byKey != nil {
				ordered := make([]*fieldRec, 0, len(byKey))
				for _, f := range byKey {
					ordered = append(ordered, f)
				}
				// Creation order, then key: fields declared in one
				// change share a creation id.
				slices.SortFunc(ordered, func(a, b *fieldRec) int {
					return cmp.Or(cmp.Compare(a.created, b.created), cmp.Compare(a.field.Id, b.field.Id))
				})
				for _, f := range ordered {
					field := f.field
					field.Additive = !declaredWithEveryHead(declaredWith[key][field.Id], hs)
					if field.Additive {
						// Rows may predate the declaration (see
						// schema.Field.Additive): required fields exist
						// only from the dataset's own declaration, and
						// on a Dynamic dataset the key stays free
						// keyspace at apply.
						field.Required = false
						if ds.Dynamic {
							field.Scope = schema.ScopeSynced
							field.Stamp = schema.StampNone
							field.MutableBy = schema.MutableByAnyone
						}
					}
					ds.Fields = append(ds.Fields, field)
					fieldIds = append(fieldIds, f.id)
				}
			}
			compiled.FieldDefIds = fieldIds
			if len(ds.Fields) > 0 && len(rows.byVersion) > 0 {
				compiled.FieldShortIds = make(map[string][]string, len(ds.Fields))
			}
			for _, f := range ds.Fields {
				var ids []string
				for _, created := range fieldCreated[key][f.Id] {
					ids = rows.appendCreated(ids, created)
				}
				if ids = sortedUnique(ids); len(ids) == 0 {
					continue
				}
				compiled.FieldShortIds[f.Id] = ids
				// A stamp is derived on a write that does not name
				// its field, also by a peer that holds only a stamped
				// declaration of a key another declaration wins. An
				// additive field of a Dynamic dataset stamps nowhere.
				if fieldStamped[key][f.Id] && !(ds.Dynamic && f.Additive) {
					shortIds = append(shortIds, ids...)
				}
			}
			if err := schema.ValidateDatasetDecl(ds); err != nil {
				if !compiled.Invalid {
					invalid(err.Error())
				}
				compiled.Schema = ds
			} else {
				norm := ds.Normalized()
				compiled.Schema = norm
				compiled.Indexes = compileIndexes(norm, indexWinners[key], indexIds[key], compiled.Shared)
				if !compiled.Invalid {
					compiled.SchemaRev = schemaRev(norm)
					if compiled.Shared {
						// Where the records live is part of the
						// registration: a controller built for the
						// other mode is stale.
						compiled.SchemaRev += "+space"
					} else if rev := indexRev(compiled.StoreIndexes()); rev != "" {
						// A per-object collection gets its indexes
						// from the registration, at open. A shared
						// one is indexed by the store.
						compiled.SchemaRev += "+" + rev
					}
				}
			}
		} else if !compiled.Invalid {
			compiled.SchemaRev = moduleRev(w.module, key)
		}
		compiled.ShortIds = sortedUnique(shortIds)
		datasetsByPart[w.partId] = append(datasetsByPart[w.partId], compiled)
		flat = append(flat, compiled)
	}

	out := &CompiledType{Datasets: flat}
	for _, key := range slices.Sorted(maps.Keys(partWinner)) {
		p := partWinner[key]
		cp := CompiledPart{
			Id:       p.id,
			Key:      key,
			TypeId:   typeId,
			Name:     p.name,
			Icon:     p.icon,
			Pos:      p.pos,
			Hidden:   p.hidden,
			UI:       p.ui,
			Datasets: datasetsByPart[p.id],
		}
		for use := range partUses[p.id] {
			if _, known := groups[use]; known {
				cp.Uses = append(cp.Uses, use)
			}
		}
		slices.Sort(cp.Uses)
		out.Parts = append(out.Parts, cp)
	}
	return out, nil
}
