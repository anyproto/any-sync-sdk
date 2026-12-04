package crdt

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"

	"github.com/anyproto/any-sync-sdk/internal/schema"
)

// Sentinel errors.
var (
	ErrMissingRecordId       = errors.New("crdt: RecordChange.Id is empty and Change.ChangeId is also empty")
	ErrEmptyIdRequiresUpsert = errors.New("crdt: RecordChange.Id is empty but Upsert is false")
	ErrMissingDataVersion    = errors.New("crdt: Change.DataVersion is empty")
	// ErrInvalidChange wraps the change-level checks of ApplyChange that
	// no retry and no later schema can pass: the change itself is
	// malformed. The inbound replay skips such a change; a halt would
	// freeze the object on every device that receives it. A change on
	// a dataset this controller has no handler for is not one: a later
	// schema can carry the handler, so it stays ErrUnknownDataset.
	ErrInvalidChange = errors.New("crdt: invalid change")

	// ErrStrictSkipAbsent surfaces the documented strict-mode behaviour
	// (Upsert=false on an absent record = silent no-op) as a per-record
	// rejection. Without this, callers who happen to send a
	// non-existent record id with Upsert=false get a fully successful
	// WriteResult (RecordIds populated, Rejections empty) but the
	// record never lands in the projection — and the same change still
	// commits to the tree, so peers see the same skip. The rejection
	// lets writers detect the case via ApplyResult.Rejections without
	// changing the strict-mode semantics that other paths rely on.
	ErrStrictSkipAbsent = errors.New("crdt: strict modify (Upsert=false) skipped because record id does not exist")
)

// OpRejection records one per-op handler rejection. The op was
// validated, its prerequisites checked, and the handler returned an
// error — so the apply path skipped this op while letting siblings
// in the same RecordChange land. Surfaces through ApplyResult so
// the writer can tell that the change committed but with a hole.
//
// Whole-record drops (handler.BeforeCreate / BeforeDelete returning
// an error) also surface here with OpIndex = -1.
type OpRejection struct {
	RecordIndex int
	OpIndex     int // -1 for whole-record drops (BeforeCreate / BeforeDelete)
	RecordId    string
	Err         error
}

// ApplyResult is the auxiliary return from ApplyChangeWithResult —
// the change still committed (with a fresh VersionId), but specific
// ops or records were dropped. Empty Rejections means everything
// landed.
//
// DerivedOps surfaces, per ch.Records index, the extra ops the apply
// path stamped onto the record beyond the input ops: handler-emitted
// sink.derived ops (author, createdAt, …) and the modifier's own
// auto-stamped fields (_ver.id on create). The dispatcher merges
// these into the EventRecord so a viewer can reconstruct a fresh
// record without having to know which fields are "auto" vs "user".
// Nil when no record had extras (the common update path); per-record
// entry is nil when that record had none.
type ApplyResult struct {
	Rejections []OpRejection
	DerivedOps [][]Op
	// ApplySeq is the per-space apply sequence allocated for this
	// change (0 when the Controller has no allocator — unit tests).
	// Forwarded to the change-index feed so consumers cursor on it.
	ApplySeq uint64
	// ObjectStamps are the writes ObjectStampers landed on the
	// object's rows in shared datasets alongside this change (see
	// ObjectStamper). Empty when the change targets the shared dataset
	// itself, arrived on the local/account route, wrote nothing, the
	// row is absent/tombstoned, or every stamp op lost its LWW gate;
	// Ops holds only the ops that took it. The dispatcher projects
	// each as an update of that row so live queries on the shared
	// dataset see it.
	ObjectStamps []ObjectStamp
}

// ObjectStamp is one ObjectStamper write that landed: the shared
// dataset, the row (the change's ObjectId) and the derived ops applied
// to it with the change's VersionId.
type ObjectStamp struct {
	Dataset string
	RowId   string
	Ops     []Op
}

// Reserved field names.
const (
	IdField        = "id"
	DeletedAtField = "_deletedAt"
	// AddSeqField records any-sync's per-space AddSeq watermark for the
	// change that last touched this record. Stamped by the apply path
	// (not a handler), reserved by the `_` prefix so user writes can't
	// collide. Backs the consumer-side change-index "records changed
	// since N" scans.
	AddSeqField = "_addSeq"

	// ObjectIdField names the object a record of a keyed dataset
	// (HandlerReg.Keyed) belongs to. Stamped by the Controller on every
	// row it creates there, tombstones included.
	ObjectIdField = "_objectId"
)

// Controller is the CRDT entrypoint for one any-sync object tree. It
// applies version-gated changes to an any-store database, one collection
// per dataset. The Controller owns no arena — any-store's DocBuffer pool
// provides arenas inside UpsertId/UpdateId modifiers.
//
// Transaction model: ApplyChange wraps its mutations in a WriteTx. When
// the caller already holds a WriteTx (batch apply for restore), pass its
// context — ApplyChange will create a savepoint inside the existing tx.
//
// Not safe for concurrent use.
type Controller struct {
	objectId string
	// spaceId scopes the per-object _meta row so the change-index query
	// can filter "objects in THIS space" — the SDK DB is shared across
	// spaces by default, and AddSeq numbering is per-space. Empty in
	// unit tests (the row is then unscoped and invisible to the
	// space-scoped query, which is fine for tests). Set via SetSpaceId.
	spaceId  string
	db       anystore.DB
	handlers map[string]Handler
	// versions and indexes are keyed by dataset name, populated from each
	// HandlerReg at registration. versions feeds the persisted _meta
	// handler-version map; indexes are ensured when the dataset's
	// collection is first opened.
	versions map[string]int
	indexes  map[string][]anystore.IndexInfo
	// prunePrefixes: dataset → name prefix under which indexes is the
	// whole set (HandlerReg.PruneIndexPrefix).
	prunePrefixes map[string]string
	// schemas is the per-dataset field declaration (field classes +
	// Dynamic). Source of truth for synced/derived/local enforcement.
	schemas map[string]schema.Dataset
	// schemaRevs holds each runtime dataset's registered SchemaRev
	// fingerprint (nil/absent for static regs). Immutable after
	// construction, read lock-free by the store's staleness checks.
	schemaRevs map[string]string

	// staleDatasets are the datasets whose persisted handler version
	// differs from the registered one — the re-index trigger. Computed
	// once at construction from the stored _meta row, cleared by
	// ResetForReindex. See reindex.go.
	staleDatasets []string

	// reindexPending is set while a rebuild is in flight: the captured
	// local-scope leaves sit on the _meta row (reindexLocal, encoded)
	// until the replay finishes and PersistVersions clears them. A load
	// that finds it set resumes the rebuild. See reindex.go.
	reindexPending bool
	reindexLeaves  []LocalLeaf

	// collMu guards collections. Per-object collections are opened
	// lazily — on first write via db.Collection (creates), on read via
	// db.OpenCollection (no-create). Shared (per-space) handles are
	// installed at construction and never replaced. Reads can race
	// applies because they don't go through tree.Lock; the mutex
	// protects map access only.
	collMu      sync.Mutex
	collections map[string]anystore.Collection
	// collsReleased flips once CloseOwnedCollections has run (object
	// evicted from the space cache). After that the lazy open paths
	// stop caching handles: a stale Controller held past eviction
	// opens by name per call, so it can never retain a handle that a
	// successor controller's eviction later closes under it.
	collsReleased atomic.Bool
	// lazyOpens counts the per-object handles the lazy open paths have
	// cached; applyRecordChange compares it around a record's call.
	lazyOpens atomic.Uint64
	// shared maps a dataset to a "shared" (typically per-space)
	// collection that supersedes the per-object collection. Writes to
	// such a dataset use the change's ObjectId as the row id (not
	// RecordChange.Id), so all objects in the space project into one
	// row each. Used for the per-space `objects` values collection.
	shared map[string]struct{}
	// keyed marks the supplied collections that hold one row per record
	// of every object (HandlerReg.Keyed): the row id is
	// `<objectId>/<recordId>`. A keyed dataset is in shared too.
	keyed map[string]struct{}
	// scopeByKey marks datasets whose undeclared field heads carry
	// per-key scopes (HandlerReg.DynamicScopeByKey).
	scopeByKey map[string]bool
	// objectStampers are the shared datasets whose handler implements
	// ObjectStamper, in registration order. Consulted once per applied
	// synced change on any other dataset (see applyObjectStamps).
	objectStampers []objectStamper

	metaColl    anystore.Collection // _meta — persisted maxAddSeq/maxApplySeq + handler versions
	maxAddSeq   uint64
	maxApplySeq uint64
	// applySeqs mints the per-space apply sequence (shared across the
	// space's Controllers). nil disables applySeq stamping (unit
	// tests, callers without a consumer feed).
	applySeqs *ApplySeqAllocator

	// applyHook runs inside the apply WriteTx after the record loop —
	// the read-tracking classification seam. nil disables it.
	applyHook ApplyHook

	// Pools for the per-RecordChange hot path. Both are scoped to this
	// Controller to keep contention bounded; the apply loop is single-
	// threaded today, so contention should be effectively zero.
	sinkPool     sync.Pool
	modifierPool sync.Pool
}

// SharedCollections lets callers supply pre-opened collections for
// specific datasets, overriding the default per-object naming. Used
// for the per-space `objects` values collection.
type SharedCollections map[string]anystore.Collection

// NewController opens or creates the per-dataset collections and returns a
// ready Controller. The caller provides the any-store DB (which may be
// shared across multiple Controllers for different objects). Collection
// names are `{objectId}/{datasetName}` unless a shared collection is
// supplied for that dataset, in which case the shared one is used and
// row ids in writes default to the change's ObjectId.
func NewController(ctx context.Context, objectId string, db anystore.DB, regs ...HandlerReg) (*Controller, error) {
	return NewControllerWithShared(ctx, objectId, db, nil, regs...)
}

// NewControllerWithShared opens the per-dataset collections, accepting
// shared overrides for specific datasets (typically the per-space
// `objects` values collection). Datasets not in `shared` get the
// usual per-object collection.
func NewControllerWithShared(ctx context.Context, objectId string, db anystore.DB, shared SharedCollections, regs ...HandlerReg) (*Controller, error) {
	c := &Controller{
		objectId:    objectId,
		db:          db,
		handlers:    make(map[string]Handler, len(regs)),
		versions:    make(map[string]int, len(regs)),
		indexes:     make(map[string][]anystore.IndexInfo, len(regs)),
		schemas:     make(map[string]schema.Dataset, len(regs)),
		collections: make(map[string]anystore.Collection, len(regs)),
		shared:      make(map[string]struct{}, len(shared)),
	}
	c.sinkPool.New = func() any { return &Sink{} }
	c.modifierPool.New = func() any { return &recordModifier{} }
	for name, coll := range shared {
		c.collections[name] = coll
		c.shared[name] = struct{}{}
	}
	for _, reg := range regs {
		if err := c.registerHandler(ctx, reg); err != nil {
			return nil, err
		}
	}
	// Open the per-DB _meta collection and seed maxAddSeq from any
	// previously-persisted watermark. Without this, every restart
	// would start at 0 and replayLocked would re-iterate every change
	// in the tree — and any silent skip during that replay would
	// permanently put a change behind the new in-session watermark.
	metaColl, err := db.Collection(ctx, MetaCollectionName)
	if err != nil {
		return nil, fmt.Errorf("crdt: open meta collection: %w", err)
	}
	c.metaColl = metaColl
	if err := EnsureMetaIndexes(ctx, metaColl); err != nil {
		return nil, fmt.Errorf("crdt: ensure meta indexes: %w", err)
	}
	stored, err := c.LoadAndSeedMeta(ctx, metaColl)
	if err != nil {
		return nil, fmt.Errorf("crdt: load meta: %w", err)
	}
	c.staleDatasets = staleDatasets(stored, c.versions)
	return c, nil
}

func (c *Controller) ObjectId() string  { return c.objectId }
func (c *Controller) MaxAddSeq() uint64 { return c.maxAddSeq }

// SetSpaceId scopes this controller's persisted _meta row to a space.
// Call once right after construction, before the first apply, so the
// change-index query can filter object rows by space. No-op on a nil
// controller.
func (c *Controller) SetSpaceId(spaceId string) {
	if c == nil {
		return
	}
	c.spaceId = spaceId
}

// SetMaxAddSeq seeds the watermark from persisted storage on restore.
func (c *Controller) SetMaxAddSeq(seq uint64) { c.maxAddSeq = seq }

// SetApplySeqAllocator wires the per-space apply-sequence allocator.
// Call once right after construction, before the first apply. No-op on
// a nil controller.
func (c *Controller) SetApplySeqAllocator(a *ApplySeqAllocator) {
	if c == nil {
		return
	}
	c.applySeqs = a
}

// ApplyHook runs inside the apply WriteTx after every record of a
// change has applied, before the watermark persist and commit — a
// returned error rolls the whole change back. recordIds are the
// resolved per-record ids (ChangeId sugar applied, shared-dataset
// collapse done). The read-tracking classification closure installs
// here so unread entries are atomic with the change.
type ApplyHook func(txCtx context.Context, ch *Change, recordIds []string, res *ApplyResult) error

// SetApplyHook wires the in-tx apply hook. Call once right after
// construction, before the first apply. No-op on a nil controller.
func (c *Controller) SetApplyHook(h ApplyHook) {
	if c == nil {
		return
	}
	c.applyHook = h
}

// RegisterHandler adds a handler at runtime (for late-bound datasets).
func (c *Controller) RegisterHandler(ctx context.Context, reg HandlerReg) error {
	return c.registerHandler(ctx, reg)
}

func (c *Controller) registerHandler(ctx context.Context, reg HandlerReg) error {
	name := reg.Name
	if name == "" {
		return fmt.Errorf("crdt: handler registration with empty dataset name")
	}
	if reg.Handler == nil {
		return fmt.Errorf("crdt: nil handler for dataset %q", name)
	}
	if _, dup := c.handlers[name]; dup {
		return fmt.Errorf("crdt: duplicate handler for dataset %q", name)
	}
	// A dataset must describe itself: either declare its fields or mark
	// itself Dynamic. This is the source of truth for synced/derived/
	// local enforcement — a silently-undeclared dataset would accept
	// anything as synced, defeating the point.
	if len(reg.Schema.Fields) == 0 && !reg.Schema.Dynamic {
		return fmt.Errorf("crdt: dataset %q registered without a schema (declare Fields or set Dynamic)", name)
	}
	if err := reg.Handler.Init(ctx); err != nil {
		return fmt.Errorf("crdt: init handler %q: %w", name, err)
	}
	c.handlers[name] = reg.Handler
	c.versions[name] = NormalizedVersion(reg.Version)
	c.indexes[name] = reg.Indexes
	if reg.PruneIndexPrefix != "" {
		if c.prunePrefixes == nil {
			c.prunePrefixes = make(map[string]string)
		}
		c.prunePrefixes[name] = reg.PruneIndexPrefix
	}
	// Zero-value scopes are resolved once here (stamps → derived, rest →
	// synced) so field-class enforcement never sees an unset scope.
	c.schemas[name] = reg.Schema.Normalized()
	if reg.SchemaRev != "" {
		if c.schemaRevs == nil {
			c.schemaRevs = make(map[string]string)
		}
		c.schemaRevs[name] = reg.SchemaRev
	}
	if reg.DynamicScopeByKey {
		if c.scopeByKey == nil {
			c.scopeByKey = make(map[string]bool)
		}
		c.scopeByKey[name] = true
	}
	if reg.Keyed {
		if _, supplied := c.shared[name]; !supplied {
			return fmt.Errorf("crdt: keyed dataset %q registered without its collection", name)
		}
		if c.keyed == nil {
			c.keyed = make(map[string]struct{})
		}
		c.keyed[name] = struct{}{}
	}
	if st, ok := reg.Handler.(ObjectStamper); ok {
		if c.IsShared(name) {
			c.objectStampers = append(c.objectStampers, objectStamper{dataset: name, stamper: st})
		}
	}
	// Per-object collections are opened lazily — on first write
	// (creates) or on first read (no-create). This keeps unwritten
	// datasets (e.g. typetype's `properties` / `shortIds` on regular
	// objects, or an external type's handlers attached to every
	// Controller) from materialising empty rows in any-store.
	// Shared (per-space) collections are wired at construction time
	// by the caller and live in c.collections from the start — for
	// those we ensure indexes now, since the lazy path won't fire.
	if coll, ok := c.collections[name]; ok {
		if err := ensureHandlerIndexes(ctx, reg.Indexes, coll); err != nil {
			return fmt.Errorf("crdt: ensure indexes for %q: %w", name, err)
		}
		if err := ensureBuiltinIndexes(ctx, coll); err != nil {
			return fmt.Errorf("crdt: ensure builtin indexes for %q: %w", name, err)
		}
	}
	return nil
}

// HasDataset reports whether a handler is registered for the dataset.
// The handler map is immutable after construction, so this is safe to
// call concurrently (same contract as ValidateChange). Used by the
// store to detect controllers built before a runtime dataset appeared.
func (c *Controller) HasDataset(dataset string) bool {
	_, ok := c.handlers[dataset]
	return ok
}

// DatasetSchemaRev returns the SchemaRev the dataset registered with
// ("" for static regs / unknown datasets). Immutable after
// construction; concurrency-safe like HasDataset.
func (c *Controller) DatasetSchemaRev(dataset string) string {
	return c.schemaRevs[dataset]
}

// NextLocalVersion returns the VersionId to stamp on a device-local
// (Change.Local) write: one version for the whole change, strictly
// greater than every targeted field's current version on its record.
// Because local fields are handler-exclusive and never written by a
// synced change, a single bump above their current versions is
// monotonic and cannot be overshadowed by a competing synced write.
// Reads the current records by their explicit ids (local writes never
// use empty-id resolution). Safe to call under the apply lock.
func (c *Controller) NextLocalVersion(ctx context.Context, ch *Change) VersionId {
	var max VersionId
	for i := range ch.Records {
		rec := c.Get(ctx, ch.Dataset, ch.Records[i].Id)
		if rec == nil {
			continue
		}
		for _, op := range ch.Records[i].Ops {
			if v := GetRecordVersion(rec, op.Path...); v > max {
				max = v
			}
		}
	}
	return NextVersion(max)
}

// ValidateChange runs the cheap up-front checks ApplyChange would
// otherwise do — without needing the change's final ChangeId or
// any DB reads:
//
//   - DataVersion non-empty.
//   - Dataset has a registered handler + collection.
//   - ObjectId, when set, matches the controller.
//   - Every op's path syntax legal.
//   - Every op honors its dataset's field-class scope (a synced
//     change may not write a local/derived field, etc.) — so a
//     scope-violating change never reaches AddContent and the DAG.
//   - Records that submit empty Id flag Upsert=true (the only
//     legal way to get an auto-derived id).
//
// Used by the local-write path to fail fast BEFORE handing the
// payload to any-sync's AddContent — a structurally invalid change
// stays out of the DAG entirely. Handler-level rejection (kind
// mismatch, terminal-status, etc.) still fires at apply time
// because it depends on the existing record state and needs a DB
// read.
//
// Safe to call concurrently; no state mutation.
func (c *Controller) ValidateChange(ch Change) error {
	if ch.DataVersion == "" {
		return ErrMissingDataVersion
	}
	if ch.ObjectId != "" && c.objectId != "" && ch.ObjectId != c.objectId {
		return fmt.Errorf("crdt: change for object %q applied to controller for %q", ch.ObjectId, c.objectId)
	}
	if _, ok := c.handlers[ch.Dataset]; !ok {
		return ErrUnknownDataset
	}
	ds := c.schemas[ch.Dataset]
	scopeByKey := c.scopeByKey[ch.Dataset]
	route := routeOf(&ch)
	for i, rc := range ch.Records {
		// Empty record id only resolves at apply time (when ChangeId
		// is known); enforcing the Upsert requirement here keeps
		// callers honest before AddContent.
		if rc.Id == "" && !rc.Upsert {
			return fmt.Errorf("%w (record index %d)", ErrEmptyIdRequiresUpsert, i)
		}
		for _, op := range rc.Ops {
			if err := opContentValid(ds, route, scopeByKey, op); err != nil {
				return errors.Join(ErrValidation, fmt.Errorf("record index %d op %s: %w", i, op.Type, err))
			}
		}
	}
	return nil
}

// PreValidateLocal runs the dataset handler's optional LocalPreValidator
// against a LOCAL change before it enters the DAG. No-op when the
// dataset has no handler or the handler doesn't implement the
// interface. Reads the current value of the change's target record and
// hands it to PreValidate; a non-nil error rejects the whole write.
//
// Unlike ValidateChange (pure, structural), this does a DB read — but
// it runs only on the local-write path, never on the inbound hot path.
// ch.ChangeId is not yet known here, so empty record ids can't be
// resolved; for the shared `objects` dataset the row id is the
// controller's own objectId, which is always known.
func (c *Controller) PreValidateLocal(ctx context.Context, ch *Change) error {
	if c == nil || ch == nil {
		return nil
	}
	h, ok := c.handlers[ch.Dataset]
	if !ok {
		return nil
	}
	// Multi-record validators resolve pre-state per record via the
	// getter — the batch-friendly path (a change carrying N explicit-id
	// records gets each one's current value, not just the first's).
	if pvm, ok := h.(LocalPreValidatorMulti); ok {
		return pvm.PreValidateMulti(ch, func(id string) *anyenc.Value {
			if id == "" {
				return nil
			}
			return c.Get(ctx, ch.Dataset, id)
		})
	}
	pv, ok := h.(LocalPreValidator)
	if !ok {
		return nil
	}
	var before *anyenc.Value
	if c.IsShared(ch.Dataset) {
		// The row of a shared dataset is the controller's object,
		// whatever record id the caller wrote; the pipeline stamps the
		// same value on the change later, the validator needs it now.
		ch.ObjectId = c.objectId
		before = c.Get(ctx, ch.Dataset, c.objectId)
	} else if ids, err := ResolveRecordIds(*ch); err == nil && len(ids) > 0 {
		before = c.Get(ctx, ch.Dataset, ids[0])
	}
	return pv.PreValidate(ch, before)
}

// ApplyChange is the simple entry point — wraps ApplyChangeWithResult
// and discards the per-op rejection list. Existing callers that
// don't need rejection info (tests, replay paths) keep the original
// signature.
func (c *Controller) ApplyChange(ctx context.Context, ch Change) error {
	_, err := c.ApplyChangeWithResult(ctx, ch)
	return err
}

// ApplyChangeWithResult applies a single change per spec §7 and
// returns the list of per-op rejections. The change still commits
// when ops are rejected; the rejections let the writer detect
// "committed with a hole" without scanning post-state.
//
// Wraps all mutations in a WriteTx for atomicity. When the ctx
// already carries a WriteTx (batch mode), a savepoint is used
// instead — lightweight and correct.
//
// Content validation (op-path syntax, field class) and handler
// validation drop only the offending op or key, recorded into
// ApplyResult.Rejections. Local writers fail fast in ValidateChange
// before the change enters the DAG.
func (c *Controller) ApplyChangeWithResult(ctx context.Context, ch Change) (ApplyResult, error) {
	var res ApplyResult
	if ch.DataVersion == "" {
		return res, fmt.Errorf("%w: %w", ErrInvalidChange, ErrMissingDataVersion)
	}
	if ch.ObjectId != "" && c.objectId != "" && ch.ObjectId != c.objectId {
		return res, fmt.Errorf("%w: change for object %q applied to controller for %q", ErrInvalidChange, ch.ObjectId, c.objectId)
	}
	handler, ok := c.handlers[ch.Dataset]
	if !ok {
		return res, ErrUnknownDataset
	}
	// A change on a shared dataset may create its row: forget that it
	// was absent (see objectStamper.absent).
	for i := range c.objectStampers {
		if c.objectStampers[i].dataset == ch.Dataset {
			c.objectStampers[i].absent = false
		}
	}
	// Lazy-open the per-object collection on first write. Reads stay
	// tolerant of "not yet materialised" — see collectionForRead.
	coll, err := c.collectionForWrite(ctx, ch.Dataset)
	if err != nil {
		return res, err
	}

	// Resolve empty ids from ChangeId. For shared (per-space) datasets,
	// every record write coalesces into a single row keyed by the
	// change's ObjectId — collapse all resolved ids onto that.
	resolvedIds, err := resolveRecordIds(ch)
	if err != nil {
		return res, fmt.Errorf("%w: %w", ErrInvalidChange, err)
	}
	if c.IsShared(ch.Dataset) && ch.ObjectId != "" {
		for i := range resolvedIds {
			resolvedIds[i] = ch.ObjectId
		}
	}
	// A keyed dataset stores each record under the object's prefix;
	// handlers keep seeing the record id the change carries.
	c.StoreIds(ch.Dataset, resolvedIds)

	// Field-class enforcement (the dataset schema is the source of truth):
	//   - Derived fields are handler-only — no input op may write one;
	//   - Local fields never sync — only a Change.Local may write one,
	//     and a Change.Local may write ONLY Local fields;
	//   - on a non-Dynamic dataset, an undeclared field is rejected.
	// This keeps the classes disjoint, so a local field's locally-allocated
	// version never competes with a synced field's any-sync OrderId.
	//
	// Local+Injected mutual exclusion is a constructed-change invariant
	// (a DAG change is neither), so it stays a hard abort.
	if ch.Local && ch.Injected {
		return res, fmt.Errorf("%w: %w", ErrInvalidChange, errors.Join(ErrValidation, errors.New("crdt: Local and Injected are mutually exclusive")))
	}
	// Per-op content validation (op-path syntax + field-class scope) is
	// NON-fatal here: an invalid op is dropped and recorded in
	// res.Rejections while the rest of the change still commits. This
	// honors the replay contract (object.replayLocked) — a single bad
	// historical change must not halt cold restore. Canonical case: a
	// field that was synced-scope when an older peer wrote it, later
	// reclassified local-scope; its historical synced $set now violates
	// field-class and would otherwise wedge every boot. For a multi-field
	// $set the offending field is shed key-by-key (filterOpFields) so the
	// op's still-valid siblings survive — without this, an old create that
	// packed the reclassified field in one op with its synced fields would
	// drop wholesale and the record would never materialize. Local writers
	// still fail fast — ValidateChange runs the same checks before
	// AddContent, so a fresh scope-violating change never enters the DAG.
	ds := c.schemas[ch.Dataset]
	scopeByKey := c.scopeByKey[ch.Dataset]
	route := routeOf(&ch)
	recordsCopied := false
	var filterArena anyenc.Arena // backs rewritten multi-field payloads; lives through apply
	for i := range ch.Records {
		ops := ch.Records[i].Ops
		kept := ops
		filtered := false
		for j, op := range ops {
			outOp, rejErrs, drop := filterOpFields(&filterArena, ds, route, scopeByKey, op)
			for _, e := range rejErrs {
				res.Rejections = append(res.Rejections, OpRejection{
					RecordIndex: i,
					OpIndex:     j,
					RecordId:    resolvedIds[i],
					Err:         errors.Join(ErrValidation, fmt.Errorf("op %s: %w", op.Type, e)),
				})
			}
			if (drop || len(rejErrs) > 0) && !filtered {
				// A dropped or rewritten op forces a copy of the caller's
				// ops slice so we never mutate it in place.
				kept = append([]Op(nil), ops[:j]...)
				filtered = true
			}
			if drop {
				continue
			}
			if filtered {
				kept = append(kept, outOp)
			}
		}
		if filtered {
			// Copy the records slice on first change, then swap in the trimmed ops.
			if !recordsCopied {
				ch.Records = append([]RecordChange(nil), ch.Records...)
				recordsCopied = true
			}
			ch.Records[i].Ops = kept
		}
	}

	// Apply inside a WriteTx (or savepoint if one is already active).
	tx, err := c.db.WriteTx(ctx)
	if err != nil {
		return res, fmt.Errorf("crdt: begin tx: %w", err)
	}
	txCtx := tx.Context()

	// Allocate the apply sequence AFTER the WriteTx is held: any-store's
	// single writer then serializes allocation order = commit order, so
	// an ascending-cursor consumer can't observe seq N+1 before N
	// committed. A rolled-back tx just skips its seq (gaps are fine).
	// Replays of already-applied changes re-stamp (the modifier can't
	// see whether ops gated to no-ops) — a spurious bump costs a
	// consumer one idempotent re-chunk, never a miss.
	if c.applySeqs != nil {
		ch.ApplySeq, err = c.applySeqs.Next(txCtx)
		if err != nil {
			_ = tx.Rollback()
			return res, fmt.Errorf("crdt: allocate applySeq: %w", err)
		}
	}

	// One getter for the whole change — backs ChangeCtx.Get in every
	// record's handler hooks (in-tx reads; see RecordGetter).
	getter := c.RecordGetter(txCtx)
	// landed: some record materialized, applied an op past every gate,
	// or was tombstoned. Gates the object stamp below the same way
	// BeforeModify gates the shared row's own stamp — a change that
	// wrote nothing is not a modification.
	landed := false
	for i := range ch.Records {
		id := resolvedIds[i]
		recRej, recDerived, wrote, err := c.applyRecordChange(txCtx, coll, handler, &ch, id, &ch.Records[i], getter)
		if err != nil {
			_ = tx.Rollback()
			return res, err
		}
		landed = landed || wrote
		// Tag rejections with the record-level context for the caller.
		for j := range recRej {
			recRej[j].RecordIndex = i
			recRej[j].RecordId = id
		}
		res.Rejections = append(res.Rejections, recRej...)
		if recDerived != nil {
			// Lazy-allocate so updates (where every record returns nil
			// derived) don't pay for the parent slice.
			if res.DerivedOps == nil {
				res.DerivedOps = make([][]Op, len(ch.Records))
			}
			res.DerivedOps[i] = recDerived
		}
	}

	if landed {
		if err := c.applyObjectStamps(txCtx, &ch, getter, &res); err != nil {
			_ = tx.Rollback()
			return res, err
		}
	}

	if c.applyHook != nil {
		if err := c.applyHook(txCtx, &ch, resolvedIds, &res); err != nil {
			_ = tx.Rollback()
			return res, fmt.Errorf("crdt: apply hook: %w", err)
		}
	}

	// Persist the watermarks in the same WriteTx as the record
	// mutations: maxAddSeq/maxApplySeq + record state move atomically.
	// Without this, a crash between commit and a separate persist would
	// re-replay the change on next boot and (with the halt-on-error
	// iter) potentially get stuck if anything errored mid-iter. The
	// in-tx persist is also what makes the applySeq allocator
	// crash-safe without a counter row of its own — re-seeding reads
	// the max persisted stamp.
	newMaxAddSeq := c.maxAddSeq
	if ch.AddSeq > newMaxAddSeq {
		newMaxAddSeq = ch.AddSeq
	}
	newMaxApplySeq := c.maxApplySeq
	if ch.ApplySeq > newMaxApplySeq {
		newMaxApplySeq = ch.ApplySeq
	}
	if c.metaColl != nil {
		err := WriteMetaRow(txCtx, c.metaColl, MetaRow{
			ObjectId:        c.objectId,
			SpaceId:         c.spaceId,
			MaxAddSeq:       newMaxAddSeq,
			MaxApplySeq:     newMaxApplySeq,
			HandlerVersions: c.HandlerVersions(),
		})
		if err != nil {
			_ = tx.Rollback()
			return res, fmt.Errorf("crdt: persist meta: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return res, fmt.Errorf("crdt: commit: %w", err)
	}

	// Commit succeeded — advance the in-memory mirrors.
	c.maxAddSeq = newMaxAddSeq
	c.maxApplySeq = newMaxApplySeq
	res.ApplySeq = ch.ApplySeq
	return res, nil
}

// routeOf maps a change's flags to the write route it arrived on —
// the scope a field must declare for the write to be admissible.
func routeOf(ch *Change) schema.Scope {
	switch {
	case ch.Local:
		return schema.ScopeLocal
	case ch.Injected:
		return schema.ScopeAccount
	default:
		return schema.ScopeSynced
	}
}

// classifyFieldWrite enforces the dataset field-class rules for an
// input op writing `field` (a top-level field name) on a change that
// arrived via `route` (synced DAG / LocalSet / the account mirror's
// InjectedSet). Reserved fields (id, _*) are already rejected by
// validateOpPaths, so this only sees user-facing field heads.
//
// scopeByKey (HandlerReg.DynamicScopeByKey) exempts UNDECLARED heads
// from the direction check: those datasets carry per-key scopes the
// controller can't see (the objects dataset's per-property scope),
// enforced by the dataset's handler (DAG route) and writer layer
// (local/account routes). Declared heads stay fully enforced.
func classifyFieldWrite(ds schema.Dataset, field string, route schema.Scope, scopeByKey bool) error {
	sc, declared := ds.ScopeOf(field)
	if !declared {
		if !ds.Dynamic {
			return fmt.Errorf("undeclared field on a non-dynamic dataset")
		}
		if scopeByKey {
			return nil // per-key scope — owned by the dataset layer
		}
		sc = schema.ScopeSynced // dynamic datasets default undeclared fields to synced
	}
	if sc == schema.ScopeDerived {
		return fmt.Errorf("derived field is handler-only, not writable by an input op")
	}
	if sc != route {
		return fmt.Errorf("%s field is not writable by the %s route", sc, route)
	}
	return nil
}

// opContentValid runs the per-op content checks — op-path syntax plus
// dataset field-class (scope) enforcement — for an op arriving via
// `route`. Shared by ValidateChange (local fail-fast: a failure keeps
// the whole change out of the DAG) and ApplyChangeWithResult (replay /
// inbound: a failure drops just the offending op so one bad change
// can't wedge cold restore). Reserved heads are already screened by
// validateOpPaths, so classifyFieldWrite only sees user field heads.
func opContentValid(ds schema.Dataset, route schema.Scope, scopeByKey bool, op Op) error {
	if err := validateOpPaths(op); err != nil {
		return err
	}
	for _, field := range opFieldHeads(op) {
		if err := classifyFieldWrite(ds, field, route, scopeByKey); err != nil {
			return err
		}
	}
	return nil
}

// filterOpFields runs the same per-op content checks as opContentValid,
// but salvages the valid parts of a multi-field $set/$unset instead of
// dropping the whole op. Each offending key is removed and reported in
// rejErrs; the surviving keys are kept in a rewritten op (out). drop is
// true only when the op carries no usable content — a single-path op
// that violates any rule (nothing to salvage), or a multi-field op whose
// every key offends.
//
// The canonical multi-field case is an old create that packed a
// since-reclassified field in with its siblings: e.g. spaceIndex
// localStatus, synced-scope when the create was written, later
// reclassified ScopeLocal. Its historical synced $set bundled
// type/name/remoteStatus/localStatus in one multi-field op; dropping the
// whole op on replay would lose the record entirely, so only the
// localStatus key is shed and the create still materializes. (localStatus
// is device-local and rebuilt off the local route anyway.)
//
// arena backs the rewritten payload container. The surviving values are
// referenced from the caller's change buffer — alive through apply, and
// re-cloned into the modifier arena by applySet — so they are not copied.
func filterOpFields(arena *anyenc.Arena, ds schema.Dataset, route schema.Scope, scopeByKey bool, op Op) (out Op, rejErrs []error, drop bool) {
	// Only the multi-field form has sub-structure to salvage. Single-path
	// ops, deletes, and malformed (non-object) multi-field payloads keep
	// whole-op semantics via opContentValid.
	isMultiField := (op.Type == OpSet || op.Type == OpUnset) && len(op.Path) == 0 &&
		op.Payload != nil && op.Payload.Type() == anyenc.TypeObject
	if !isMultiField {
		if err := opContentValid(ds, route, scopeByKey, op); err != nil {
			return op, []error{err}, true
		}
		return op, nil, false
	}

	kept := arena.NewObject()
	survivors := 0
	obj, _ := op.Payload.Object()
	obj.Visit(func(k []byte, v *anyenc.Value) {
		key := string(k)
		segments := strings.Split(key, ".")
		if err := validatePath(segments); err != nil {
			rejErrs = append(rejErrs, fmt.Errorf("key %q: %w", key, err))
			return
		}
		if err := classifyFieldWrite(ds, segments[0], route, scopeByKey); err != nil {
			rejErrs = append(rejErrs, fmt.Errorf("key %q: %w", key, err))
			return
		}
		kept.Set(key, v)
		survivors++
	})

	if len(rejErrs) == 0 {
		return op, nil, false // every key valid — keep the original op untouched
	}
	if survivors == 0 {
		return op, rejErrs, true // nothing salvageable — drop the whole op
	}
	out = op
	out.Payload = kept
	return out, rejErrs, false
}

// ResolveRecordIds replaces empty RecordChange.Ids with ChangeId-
// derived values and returns the resolved id per record. First
// empty-id gets `base58(xxh3-64(ChangeId))`; subsequent empty ids get
// that seed with `:<index>` appended. Caller-supplied ids pass through
// unchanged.
//
// The suffix separator is `:` (not `/`) so resolved ids are safe to
// embed in REST URL path segments without extra encoding.
//
// Exposed so the write path can return the resolved record ids
// alongside VersionId/ChangeId — useful for property creates where
// the propId is the resolved (auto-derived) record id.
func ResolveRecordIds(ch Change) ([]string, error) { return resolveRecordIds(ch) }

func resolveRecordIds(ch Change) ([]string, error) {
	out := make([]string, len(ch.Records))
	emptySeen := 0
	var seed string
	for i, rc := range ch.Records {
		if rc.Id != "" {
			out[i] = rc.Id
			continue
		}
		if !rc.Upsert {
			return nil, fmt.Errorf("%w (record index %d)", ErrEmptyIdRequiresUpsert, i)
		}
		if ch.ChangeId == "" {
			return nil, ErrMissingRecordId
		}
		if seed == "" {
			seed = DeriveRecordId(ch.ChangeId)
		}
		if emptySeen == 0 {
			out[i] = seed
		} else {
			out[i] = seed + ":" + strconv.Itoa(emptySeen)
		}
		emptySeen++
	}
	return out, nil
}
