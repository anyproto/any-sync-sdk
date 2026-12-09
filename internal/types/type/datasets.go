// The dataset-definitions dataset — the third built-in on type objects
// (next to `properties` and `shortIds`). Holds a type's parts and their
// datasets as CRDT records: one record per part, one head record per
// dataset plus one record per field, so concurrent edits by different
// members merge as distinct records (the properties model). The catalog
// compiler (types.CompileTypeParts) folds the records into parts and
// schema.Dataset declarations; the generic schema handler enforces
// `records` datasets, a registered module serves the rest.

package typetype

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/anyproto/any-store/v2/anyenc"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/schema"
)

// DatasetDefs is the dataset on a type object holding its dataset
// definition records. On disk the collection is `<typeId>_datasets`.
const DatasetDefs = "datasets"

// DatasetDefsHandlerVersion is the DataVersion stamped on changes to
// the DatasetDefs dataset itself (hardcoded, like HandlerVersion —
// definition writes are never gated on their own schema state).
//
// Known mixed-fleet limitation: this string is deliberately
// NOT parseable by the spaceobjects DataVersion gate (legacy
// handler-version strings pass through unconstrained — see gateFor),
// so bumping it CANNOT park new wire forms on old replicas. A peer
// that predates the array text form sheds an array-form `search.text`
// $set (its handler admits only scalar strings) and never replays
// it, diverging the head record until re-written. Accepted
// pre-release; a real fix needs a version pair the gate parses (and
// old drainers can satisfy), which is a protocol change.
const DatasetDefsHandlerVersion = "typeDatasetHandler-v1"

// DatasetDefsLocalVersion is this handler's LOCAL logic version
// (HandlerReg.Version): bumped when a validation change means an
// already-materialized set of dataset definitions would come out
// different, so the SDK replays the type object's tree. Like the
// property handler's, it is also the recovery path for definitions an
// older build dropped because it could not validate them.
//
// v2: `datetime` is a kind, so a stamped time field validates.
// v3: field records carry an opaque `x-format` (an object, created
// whole, mutable); head records carry none.
// v4: parts. A head is keyed (`key`, pinned) and bound to a part and a
// module (`part`, `module`, `shared`, pinned); the `collection` field
// is gone — the collection is computed at compile.
// v5: duplicate creates and tombstoned records project shortIds so
// shortIds converge across replay orders.
//
// Index records (`def: index`) moved no version: a build that predates
// them drops them at apply, and recovering them on upgrade rebuilds every
// type object touching `datasets` (where `hv["datasets"]` is stored).
// Such a device holds no index until its type object is next rebuilt;
// an index changes no apply verdict, so nothing else differs.
const DatasetDefsLocalVersion = 5

// Discriminator values of the pinned `def` field.
const (
	DefKindPart    = "part"    // part record: one per part of the type
	DefKindDataset = "dataset" // head record: one per dataset of a part
	DefKindField   = "field"   // field record: one per field of a records dataset
	DefKindIndex   = "index"   // index record: one per declared index of a records dataset
)

// Dataset-def record field names. Part records use the Part* set plus
// FieldKey / FieldName; head records the Def* set plus FieldKey; field
// records reuse FieldKey/FieldKind/FieldName/FieldDescription/FieldItems/
// FieldProperties from the property-record vocabulary plus the Field*
// behavioral set below; index records use FieldKey, DefFieldDataset and
// the DefFieldIndex* pair.
const (
	DefFieldDef    = "def"    // discriminator, pinned
	DefFieldModule = "module" // module slug (head), pinned
	// DefFieldCanonical — bool (head), pinned — marks the dataset as its
	// module's canonical collection. Stored as `shared`. A declaration
	// sets it exactly when its key is the module's canonical name.
	DefFieldCanonical   = "shared"
	DefFieldPart        = "part"        // owning part record id (head), pinned
	DefFieldDynamic     = "dynamic"     // bool (head), pinned
	DefFieldIdRule      = "idRule"      // "auto"/"user" (head), pinned ("id" is a reserved head)
	DefFieldIdPattern   = "idPattern"   // RE2 (head), pinned
	DefFieldIdMaxLen    = "idMaxLen"    // number (head), pinned
	DefFieldDeleteBy    = "deleteBy"    // "anyone"/"author"/"none" (head), pinned
	DefFieldSkipHistory = "skipHistory" // bool (head), pinned
	// DefFieldPerSpace — bool (head), pinned — marks a shared dataset:
	// its records from every object live in one collection per space.
	// Records datasets only.
	DefFieldPerSpace    = "perSpace"
	DefFieldSearch      = "search"      // {title,text,scope} (head); leaves mutable, text string-or-array
	DefFieldDisplayName = "displayName" // human label (head), mutable
	DefFieldDataset     = "dataset"     // owning head record id (field), pinned
	DefFieldStamp       = "stamp"       // "creator"/"createTime"/"modifyTime" (field), pinned
	DefFieldRequired    = "required"    // bool (field), pinned
	DefFieldMutableBy   = "mutableBy"   // "never"/"author"/"any" (field), pinned
	// DefFieldIndexFields — array of field paths (index), pinned — the
	// indexed paths in order, "-" prefix for descending.
	DefFieldIndexFields = "fields"
	DefFieldIndexSparse = "sparse" // bool (index), pinned
)

// Part record fields — the display slice a client renders. All mutable;
// `key` (FieldKey) is the only pinned one.
const (
	PartFieldIcon   = "icon"   // string
	PartFieldPos    = "pos"    // string, clients sort parts by it
	PartFieldHidden = "hidden" // bool, not shown by default
	PartFieldUI     = "ui"     // object {type, config}, written whole
	PartFieldUses   = "uses"   // array of dataset keys of this type
)

// Sub-keys of the head `search` object — mutable leaves (broad
// `search` replaces are pinned, the leaves mutate freely). `title` and
// `scope` are scalar strings; `text` is a bare field key or a non-empty
// array of field keys.
const (
	SearchKeyTitle = "title"
	SearchKeyText  = "text"
	SearchKeyScope = "scope"
)

// datasetDefMutableTop are the top-level fields the apply-time handler
// admits on an existing def record. The handler cannot tell record
// kinds apart statelessly, so this is the union of what a part (the
// display slice), a head (displayName) and a field (`x-format`, every
// path under it) may mutate; the client-side preflights
// (IsPartPinnedPath, IsDatasetDefPinnedPath, IsDatasetFieldPinnedPath)
// are the kind-aware, stricter rules.
var datasetDefMutableTop = map[string]struct{}{
	FieldName:           {},
	FieldDescription:    {},
	DefFieldDisplayName: {},
	FieldXFormat:        {},
	PartFieldIcon:       {},
	PartFieldPos:        {},
	PartFieldHidden:     {},
	PartFieldUI:         {},
	PartFieldUses:       {},
}

// partMutableTop are the part-record fields a client-side PatchPart
// may target.
var partMutableTop = map[string]struct{}{
	FieldName:       {},
	PartFieldIcon:   {},
	PartFieldPos:    {},
	PartFieldHidden: {},
	PartFieldUI:     {},
	PartFieldUses:   {},
}

// IsPartPinnedPath reports whether a PatchPart path touches pinned
// part-record state — everything but the display slice. `ui` is
// written whole (like `x-format`), so a path below it is pinned too.
func IsPartPinnedPath(path []string) bool {
	if len(path) == 0 {
		return false
	}
	if path[0] == PartFieldUI || path[0] == PartFieldUses {
		return len(path) != 1
	}
	_, mutable := partMutableTop[path[0]]
	return !mutable
}

// ErrBadDatasetDef indicates a structurally invalid dataset-definition
// record. Wraps crdt.ErrValidation.
var ErrBadDatasetDef = errors.New("typetype: invalid dataset definition record")

// isDatasetDefPinnedPath reports whether a write to `path` touches
// pinned dataset-def state. Everything is pinned except the mutable
// display fields and the search.title / search.text string leaves.
func isDatasetDefPinnedPath(path []string) bool {
	if len(path) == 0 {
		return false
	}
	if _, mutable := datasetDefMutableTop[path[0]]; mutable {
		return false
	}
	if path[0] == DefFieldSearch {
		if len(path) != 2 {
			return true // broad `search` replace or a deeper path
		}
		return path[1] != SearchKeyTitle && path[1] != SearchKeyText && path[1] != SearchKeyScope
	}
	return true
}

// IsDatasetDefPinnedPath is the client-side preflight for a HEAD record
// (PatchDataset): the handler's rule, minus `x-format` — a head carries
// no descriptor (nothing reads one back), so a write there would be a
// permanent no-op in the DAG.
func IsDatasetDefPinnedPath(path []string) bool {
	if len(path) > 0 && path[0] == FieldXFormat {
		return true
	}
	return isDatasetDefPinnedPath(path)
}

// datasetFieldMutableTop are the field-record fields a client-side
// PatchDatasetField may target: the display pair and the descriptor
// bag. The apply-time handler cannot tell record kinds apart
// statelessly and admits the head's display fields on a field record
// too; this preflight is the stricter, kind-aware rule.
var datasetFieldMutableTop = map[string]struct{}{
	FieldName:        {},
	FieldDescription: {},
	FieldXFormat:     {},
}

// IsDatasetFieldPinnedPath reports whether a PatchDatasetField path
// touches pinned field-record state — everything but name, description
// and x-format.*.
func IsDatasetFieldPinnedPath(path []string) bool {
	if len(path) == 0 {
		return false
	}
	_, mutable := datasetFieldMutableTop[path[0]]
	return !mutable
}

// DatasetDefsHandler validates ops on a type object's `datasets`
// dataset and projects shortId rows on every important change (def
// added / removed), so the existing DataVersion gate parks data changes
// written against schema state this replica hasn't applied yet. An
// index record's creation is not one: an index changes no apply
// verdict, and a replica that predates index records drops the record
// and so never projects for it. Its removal projects like any other: a
// delete carries no kind, and that replica projects for it too.
//
// All validation is record-local and stateless (see PropertyHandler for
// the convergence rationale): cross-record consistency — orphan field
// records, author rules without a creator stamp — is resolved
// deterministically at catalog compile, never here.
type DatasetDefsHandler struct{}

func (DatasetDefsHandler) Init(_ context.Context) error { return nil }

// BeforeCreate validates a definition record's creation shape and
// projects the "added" shortId row.
func (DatasetDefsHandler) BeforeCreate(ctx *crdt.ChangeCtx, rec *crdt.RecordChange, sink *crdt.Sink) error {
	defKind, err := validateDatasetDefCreate(rec.Ops)
	if err != nil {
		return err
	}
	if defKind != DefKindIndex {
		sink.ProjectOnce(ShortIdsDataset, datasetShortIdRow(ctx.Change.ChangeId, rec.Id))
	}
	return nil
}

func validateDatasetDefCreate(ops []crdt.Op) (string, error) {
	defKind, ok := extractField(ops, DefFieldDef)
	if !ok {
		return "", fmt.Errorf("%w: %w: missing `def` discriminator", crdt.ErrValidation, ErrBadDatasetDef)
	}
	switch defKind {
	case DefKindPart:
		return defKind, validatePartCreate(ops)
	case DefKindDataset:
		return defKind, validateHeadCreate(ops)
	case DefKindField:
		return defKind, validateFieldCreate(ops)
	case DefKindIndex:
		// No shortId row: see the type comment.
		return defKind, validateIndexCreate(ops)
	default:
		return "", fmt.Errorf("%w: %w: unknown `def` %q", crdt.ErrValidation, ErrBadDatasetDef, defKind)
	}
}

func projectDatasetDefUpsertShortId(ctx *crdt.ChangeCtx, rec *crdt.RecordChange, sink *crdt.Sink) {
	if !rec.Upsert || sink.HasProjectedOnce(ShortIdsDataset) {
		return
	}
	if defKind, err := validateDatasetDefCreate(rec.Ops); err == nil && defKind != DefKindIndex {
		sink.ProjectOnce(ShortIdsDataset, datasetShortIdRow(ctx.Change.ChangeId, rec.Id))
	}
}

// ValidateKey checks a part or dataset key: the slug rules. Shared by
// the create-time handler gate and the AddPart / AddDataset preflights.
func ValidateKey(what, key string) error {
	if err := schema.ValidateSlug(what, key); err != nil {
		return fmt.Errorf("%w: %w", ErrBadDatasetDef, err)
	}
	return nil
}

// validatePartCreate checks a part record: a slug key, and `ui` — when
// present — an object created whole (the descriptor rule).
func validatePartCreate(ops []crdt.Op) error {
	key, _ := extractField(ops, FieldKey)
	if err := ValidateKey("part", key); err != nil {
		return fmt.Errorf("%w: %w", crdt.ErrValidation, err)
	}
	if _, err := extractObjectField(ops, PartFieldUI); err != nil {
		return err
	}
	return nil
}

// validateHeadCreate checks a dataset head record: a slug key (a
// canonical dataset's key is its module's canonical name, which is a
// slug too), the module and part references, parseable behavioral
// labels, and no `x-format` — the descriptor is a field-record member.
// Module existence and the collection rule are compile-time facts (the
// handler cannot see the module catalog, and a peer without the module
// still stores the declaration).
func validateHeadCreate(ops []crdt.Op) error {
	key, _ := extractField(ops, FieldKey)
	if err := ValidateKey("dataset", key); err != nil {
		return fmt.Errorf("%w: %w", crdt.ErrValidation, err)
	}
	if module, ok := extractField(ops, DefFieldModule); !ok || module == "" {
		return fmt.Errorf("%w: %w: dataset head requires a `%s`", crdt.ErrValidation, ErrBadDatasetDef, DefFieldModule)
	} else if err := schema.ValidateSlug("module", module); err != nil {
		return fmt.Errorf("%w: %w: %w", crdt.ErrValidation, ErrBadDatasetDef, err)
	}
	if partId, ok := extractField(ops, DefFieldPart); !ok || partId == "" {
		return fmt.Errorf("%w: %w: dataset head requires its owning `%s` id", crdt.ErrValidation, ErrBadDatasetDef, DefFieldPart)
	}
	if xf, err := extractObjectField(ops, FieldXFormat); err != nil || xf != nil {
		return fmt.Errorf("%w: %w: a dataset head record carries no `%s`", crdt.ErrValidation, ErrBadDatasetDef, FieldXFormat)
	}
	if label, present := extractField(ops, DefFieldIdRule); present {
		if _, ok := schema.ParseIdRule(label); !ok {
			return fmt.Errorf("%w: %w: unknown idRule %q", crdt.ErrValidation, ErrBadDatasetDef, label)
		}
	}
	if label, present := extractField(ops, DefFieldDeleteBy); present {
		if _, ok := schema.ParseDeletePolicy(label); !ok {
			return fmt.Errorf("%w: %w: unknown deleteBy %q", crdt.ErrValidation, ErrBadDatasetDef, label)
		}
	}
	if pattern, present := extractField(ops, DefFieldIdPattern); present {
		probe := schema.Dataset{IdRule: schema.IdUser, IdPattern: pattern}
		if _, _, err := schema.CompileIdPattern(probe); err != nil {
			return fmt.Errorf("%w: %w: %v", crdt.ErrValidation, ErrBadDatasetDef, err)
		}
	}
	return nil
}

// validateFieldCreate checks a dataset field record: owning head ref,
// key sanity, and parseable kind / scope / stamp / mutableBy labels.
// The stamp/required/mutableBy exclusivity rules mirror
// schema.ValidateDatasetDecl so a locally-authored bad field fails at
// write time, not silently at compile.
func validateFieldCreate(ops []crdt.Op) error {
	if headId, ok := extractField(ops, DefFieldDataset); !ok || headId == "" {
		return fmt.Errorf("%w: %w: field record requires its owning `dataset` id", crdt.ErrValidation, ErrBadDatasetDef)
	}
	key, ok := extractField(ops, FieldKey)
	if !ok || key == "" {
		return fmt.Errorf("%w: %w: field record requires a non-empty `key`", crdt.ErrValidation, ErrBadDatasetDef)
	}
	if key == "id" || strings.HasPrefix(key, "_") || strings.Contains(key, ".") {
		return fmt.Errorf("%w: %w: invalid field key %q", crdt.ErrValidation, ErrBadDatasetDef, key)
	}
	kindLabel, ok := extractKind(ops)
	if !ok {
		return fmt.Errorf("%w: %w", crdt.ErrValidation, ErrMissingKind)
	}
	if _, ok := schema.ParseKind(kindLabel); !ok {
		return fmt.Errorf("%w: unsupported kind %q", crdt.ErrValidation, kindLabel)
	}
	stampLabel, hasStamp := extractField(ops, DefFieldStamp)
	var stamp schema.Stamp
	if hasStamp {
		s, ok := schema.ParseStamp(stampLabel)
		if !ok {
			return fmt.Errorf("%w: %w: unknown stamp %q", crdt.ErrValidation, ErrBadDatasetDef, stampLabel)
		}
		stamp = s
	}
	if scopeLabel, present := extractField(ops, FieldScope); present {
		sc, known := schema.ParseScope(scopeLabel)
		if !known {
			return fmt.Errorf("%w: %w (got %q)", crdt.ErrValidation, ErrBadScope, scopeLabel)
		}
		if sc == schema.ScopeDerived && stamp == schema.StampNone {
			return fmt.Errorf("%w: %w (got %q)", crdt.ErrValidation, ErrBadScope, scopeLabel)
		}
		if stamp != schema.StampNone && sc != schema.ScopeDerived {
			return fmt.Errorf("%w: %w: a stamped field is derived-scope", crdt.ErrValidation, ErrBadDatasetDef)
		}
	}
	if label, present := extractField(ops, DefFieldMutableBy); present {
		if _, ok := schema.ParseMutability(label); !ok {
			return fmt.Errorf("%w: %w: unknown mutableBy %q", crdt.ErrValidation, ErrBadDatasetDef, label)
		}
		if stamp != schema.StampNone && label != "never" {
			return fmt.Errorf("%w: %w: a stamped field cannot declare mutableBy", crdt.ErrValidation, ErrBadDatasetDef)
		}
	}
	return validateXFormatCreate(ops)
}

// validateIndexCreate checks an index record: its owning head ref and
// the definition's own shape (schema.ValidateIndexShape). Whether the
// paths name declared scalar fields is a cross-record fact resolved at
// compile.
func validateIndexCreate(ops []crdt.Op) error {
	if headId, ok := extractField(ops, DefFieldDataset); !ok || headId == "" {
		return fmt.Errorf("%w: %w: index record requires its owning `dataset` id", crdt.ErrValidation, ErrBadDatasetDef)
	}
	key, _ := extractField(ops, FieldKey)
	idx := schema.Index{Key: key, Fields: extractStrings(ops, DefFieldIndexFields)}
	if err := schema.ValidateIndexShape(idx); err != nil {
		return fmt.Errorf("%w: %w: %w", crdt.ErrValidation, ErrBadDatasetDef, err)
	}
	return nil
}

// extractStrings reads a creation-shape array of strings for `field`:
// a key of the multi-field $set payload, or a single-field $set at
// Path = [field]. Nil when absent or not an array of strings.
func extractStrings(ops []crdt.Op, field string) []string {
	for i := range ops {
		op := &ops[i]
		if op.Type != crdt.OpSet || op.Payload == nil {
			continue
		}
		var v *anyenc.Value
		switch {
		case len(op.Path) == 0 && op.Payload.Type() == anyenc.TypeObject:
			v = op.Payload.Get(field)
		case len(op.Path) == 1 && op.Path[0] == field:
			v = op.Payload
		}
		if v == nil || v.Type() != anyenc.TypeArray {
			continue
		}
		items := v.GetArray()
		out := make([]string, 0, len(items))
		for _, item := range items {
			if item == nil || item.Type() != anyenc.TypeString {
				return nil
			}
			out = append(out, string(item.GetStringBytes()))
		}
		return out
	}
	return nil
}

// BeforeModify rejects edits to pinned dataset-def state; the mutable
// display fields pass through and the search leaves must keep their
// wire shapes (scalar strings; `text` also accepts a key array).
func (DatasetDefsHandler) BeforeModify(ctx *crdt.ChangeCtx, rec *crdt.RecordChange, op *crdt.Op, sink *crdt.Sink) error {
	projectDatasetDefUpsertShortId(ctx, rec, sink)
	if len(op.Path) == 0 {
		return rejectIfMultiFieldTouchesDefPinned(op)
	}
	if isDatasetDefPinnedPath(op.Path) {
		return fmt.Errorf("%w: %q is pinned after first write", crdt.ErrValidation, strings.Join(op.Path, "."))
	}
	if op.Path[0] == DefFieldSearch {
		return checkSearchLeafOp(op.Type, op.Path, op.Payload)
	}
	if err := checkPartUIWholeSet(op.Type, op.Path, op.Payload); err != nil {
		return err
	}
	return checkXFormatWholeSet(op.Type, op.Path, op.Payload)
}

// checkPartUIWholeSet keeps a part's `ui` an object on every peer: a
// $set whose path is exactly `ui` must carry an object (the x-format
// rule, applied to the widget descriptor). $unset clears it.
func checkPartUIWholeSet(opType crdt.OpType, path []string, payload *anyenc.Value) error {
	if opType != crdt.OpSet || len(path) != 1 || path[0] != PartFieldUI {
		return nil
	}
	if payload == nil || payload.Type() != anyenc.TypeObject {
		return fmt.Errorf("%w: %w: a whole `%s` set must carry an object", crdt.ErrValidation, ErrBadDatasetDef, PartFieldUI)
	}
	return nil
}

// checkSearchLeafOp validates a mutation of a search.* leaf: $unset
// always passes, $set must carry a valid leaf value
// (CheckSearchLeafValue), other ops are rejected — the
// checkFormatLeafOp contract with the string-or-array `text` form.
func checkSearchLeafOp(opType crdt.OpType, path []string, payload *anyenc.Value) error {
	switch opType {
	case crdt.OpUnset:
		return nil
	case crdt.OpSet:
		if err := CheckSearchLeafValue(path, payload); err != nil {
			return fmt.Errorf("%w: %w: %v", crdt.ErrValidation, ErrBadDatasetDef, err)
		}
		return nil
	default:
		return fmt.Errorf("%w: %w: op %s not allowed on %q", crdt.ErrValidation, ErrBadDatasetDef, opType, strings.Join(path, "."))
	}
}

// CheckSearchLeafValue validates a search.* leaf's $set payload:
// `title`/`scope` must be scalar strings, `text` a bare string or a
// non-empty array of unique non-empty string keys (both wire forms).
// Shared with the client-side PatchDataset preflight; returns
// a plain error — callers wrap with their own sentinel.
//
// The array branch deliberately re-checks entry types instead of
// decoding through schema.SearchTextFromAnyenc: the parser is
// tolerance-biased (a non-string entry becomes "" for the compile fold
// to flag), while a write gate owes the author the precise "entries
// must be strings". A bare "" stays admissible here — older
// handlers accepted it, so rejecting it at apply time would diverge
// on old-authored changes; the PatchDataset preflight is where the
// empty spellings get refused.
func CheckSearchLeafValue(path []string, payload *anyenc.Value) error {
	if len(path) > 0 && path[len(path)-1] == SearchKeyText {
		if payload != nil && payload.Type() == anyenc.TypeString {
			return nil
		}
		if payload != nil && payload.Type() == anyenc.TypeArray {
			arr, _ := payload.Array()
			keys := make([]string, 0, len(arr))
			for _, e := range arr {
				if e == nil || e.Type() != anyenc.TypeString {
					return fmt.Errorf("%q entries must be strings", strings.Join(path, "."))
				}
				keys = append(keys, string(e.GetStringBytes()))
			}
			return schema.ValidateSearchText(keys)
		}
		return fmt.Errorf("%q must be a string or an array of field keys", strings.Join(path, "."))
	}
	if payload == nil || payload.Type() != anyenc.TypeString {
		return fmt.Errorf("%q must be a string", strings.Join(path, "."))
	}
	return nil
}

// rejectIfMultiFieldTouchesDefPinned is rejectIfMultiFieldTouchesPinned
// for the dataset-def pinning rules.
func rejectIfMultiFieldTouchesDefPinned(op *crdt.Op) error {
	if op.Payload == nil || op.Payload.Type() != anyenc.TypeObject {
		return nil
	}
	obj, _ := op.Payload.Object()
	var hit error
	obj.Visit(func(k []byte, v *anyenc.Value) {
		if hit != nil {
			return
		}
		path := strings.Split(string(k), ".")
		if isDatasetDefPinnedPath(path) {
			hit = fmt.Errorf("%w: %q is pinned after first write", crdt.ErrValidation, string(k))
			return
		}
		if path[0] == DefFieldSearch {
			hit = checkSearchLeafOp(op.Type, path, v)
			return
		}
		if hit = checkPartUIWholeSet(op.Type, path, v); hit != nil {
			return
		}
		hit = checkXFormatWholeSet(op.Type, path, v)
	})
	return hit
}

// BeforeDelete classifies the removal as an important change (removed
// definitions must gate stale writers) and projects the removal row.
// Record data under a removed dataset is not cleaned up in v1 — the
// RemoveProperty stance.
func (DatasetDefsHandler) BeforeDelete(ctx *crdt.ChangeCtx, rec *crdt.RecordChange, sink *crdt.Sink) error {
	sink.ProjectOnce(ShortIdsDataset, datasetRemovalShortIdRow(ctx.Change.ChangeId, rec.Id))
	return nil
}

// OnTombstoneAbsorbed projects shortId rows for absorbed deletes and creation-shaped upserts.
func (DatasetDefsHandler) OnTombstoneAbsorbed(ctx *crdt.ChangeCtx, rec *crdt.RecordChange, sink *crdt.Sink) {
	if crdt.HasDelete(rec.Ops) {
		sink.ProjectOnce(ShortIdsDataset, datasetRemovalShortIdRow(ctx.Change.ChangeId, rec.Id))
		return
	}
	projectDatasetDefUpsertShortId(ctx, rec, sink)
}
