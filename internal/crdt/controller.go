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
	ErrMissingRecordId         = errors.New("crdt: RecordChange.Id is empty and Change.ChangeId is also empty")
	ErrEmptyIdRequiresUpsert   = errors.New("crdt: RecordChange.Id is empty but Upsert is false")
	ErrUnsupportedProtoVersion = errors.New("crdt: Change.ProtoVersion exceeds SupportedProtoVersion")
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

// LandedOp records one op (or multi-field key subset) that mutated a record during apply.
type LandedOp struct {
	Type      OpType
	Path      []string
	MultiKeys []string
}

// AppliedRecord summarizes the post-apply outcome of one RecordChange in Change.Records.
type AppliedRecord struct {
	Id        string
	Created   bool
	Deleted   bool
	Wrote     bool
	LandedOps []LandedOp
	PostDoc   *anyenc.Value
}

// ApplyResult is the auxiliary return from ApplyChangeWithResult: per-op rejections,
// handler/auto-stamped DerivedOps, per-record AppliedRecord summaries, ApplySeq/StateSeq,
// and shared-row ObjectStamps.
type ApplyResult struct {
	Rejections       []OpRejection
	DerivedOps       [][]Op
	Records          []AppliedRecord
	NormalizedChange *Change
	// ApplySeq is the per-space apply sequence stamped on records modified by
	// this change (0 when no record or sibling mutated, or when no allocator is wired).
	ApplySeq uint64
	// StateSeq is the apply sequence visible to in-tx hooks such as read-state tracking.
	StateSeq    uint64
	ensureState func() uint64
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

// EnsureStateSeq returns StateSeq, lazily allocating one if wired and still zero.
func (r *ApplyResult) EnsureStateSeq() uint64 {
	if r == nil {
		return 0
	}
	if r.StateSeq == 0 && r.ensureState != nil {
		r.StateSeq = r.ensureState()
	}
	return r.StateSeq
}

// ObjectStamp is one ObjectStamper write that landed: the shared
// dataset, the row (the change's ObjectId) and the derived ops applied
// to it with the change's VersionId.
type ObjectStamp struct {
	Dataset string
	RowId   string
	Ops     []Op
	PostDoc *anyenc.Value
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
	versions        map[string]int
	formatVersions  map[string]int
	touchedVersions map[string]int
	upgradeVersions map[string]int
	normalizers     map[string]func(*Change) (Change, bool)
	finalizers      map[string]func(*anyenc.Arena, *anyenc.Value) []LandedOp
	indexes         map[string][]anystore.IndexInfo
	// prunePrefixes: dataset → name prefix under which indexes is the
	// whole set (HandlerReg.PruneIndexPrefix).
	prunePrefixes map[string]string
	// schemas is the per-dataset field declaration (field classes +
	// Dynamic). Source of truth for synced/derived/local enforcement.
	schemas  map[string]schema.Dataset
	setRules map[string]setPathRules
	// schemaRevs holds each runtime dataset's registered SchemaRev
	// fingerprint (nil/absent for static regs). Immutable after
	// construction, read lock-free by the store's staleness checks.
	schemaRevs map[string]string

	// staleDatasets are the datasets whose persisted handler version
	// differs from the registered one — the re-index trigger. Computed
	// once at construction from the stored _meta row, cleared by
	// ResetForReindex. See reindex.go.
	staleDatasets []string

	// reindexPending is set while an interrupted rebuild awaits PersistVersions;
	// reindexWiped records that wipeMaterialized finished on this rebuild.
	reindexPending bool
	reindexWiped   bool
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

	metaColl     anystore.Collection // _meta — persisted maxAddSeq/maxApplySeq + handler versions
	maxAddSeq    uint64
	maxApplySeq  atomic.Uint64
	replayWindow *ReplayWindow
	// Batch transaction state guarded by caller's tree.Lock.
	inBatch          bool
	batchMaxApplySeq uint64
	batchMetaDirty   bool
	batchTouchedHV   bool
	batchTouchedUV   bool
	batchColls       map[string]anystore.Collection
	batchOpened      []string
	batchHVUndo      []hvUndoEntry
	batchUVUndo      []hvUndoEntry
	// applySeqs mints the per-space apply sequence (shared across the
	// space's Controllers). nil disables applySeq stamping (unit
	// tests, callers without a consumer feed).
	applySeqs *ApplySeqAllocator

	// applyHook runs inside the apply WriteTx after the record loop —
	// the read-tracking classification seam. nil disables it.
	applyHook ApplyHook

	// postDocFilter reports whether ApplyChangeWithOptions should clone
	// post-apply documents onto AppliedRecord.PostDoc for live subscribers.
	postDocFilter func(dataset, objectId string) bool

	// Pools for the per-RecordChange hot path. Both are scoped to this
	// Controller to keep contention bounded; the apply loop is single-
	// threaded today, so contention should be effectively zero.
	sinkPool     sync.Pool
	modifierPool sync.Pool
	pvcPool      sync.Pool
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
func NewControllerWithShared(ctx context.Context, objectId string, db anystore.DB, shared SharedCollections, regs ...HandlerReg) (ctrl *Controller, err error) {
	c := &Controller{
		objectId:        objectId,
		db:              db,
		handlers:        make(map[string]Handler, len(regs)),
		versions:        make(map[string]int, len(regs)),
		formatVersions:  make(map[string]int, len(regs)),
		touchedVersions: make(map[string]int),
		upgradeVersions: make(map[string]int),
		indexes:         make(map[string][]anystore.IndexInfo, len(regs)),
		schemas:         make(map[string]schema.Dataset, len(regs)),
		setRules:        make(map[string]setPathRules, len(regs)),
		collections:     make(map[string]anystore.Collection, len(regs)),
		shared:          make(map[string]struct{}, len(shared)),
	}
	c.sinkPool.New = func() any { return &Sink{} }
	c.modifierPool.New = func() any { return &recordModifier{} }
	c.pvcPool.New = func() any { return &preVerCache{} }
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
	if !c.reindexPending || c.reindexWiped {
		for name, ver := range stored {
			if _, ok := c.versions[name]; ok || ver == 0 {
				c.touchedVersions[name] = ver
			}
		}
	}
	c.staleDatasets = mergeUniqueStrings(
		staleDatasets(stored, c.versions),
		StaleUpgradeMarks(c.upgradeVersions, SupportedProtoVersion, c.formatVersions),
	)
	return c, nil
}

func mergeUniqueStrings(a, b []string) []string {
	if len(b) == 0 {
		return a
	}
	if len(a) == 0 {
		return b
	}
	seen := make(map[string]struct{}, len(a)+len(b))
	out := make([]string, 0, len(a)+len(b))
	for _, s := range a {
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	for _, s := range b {
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	return out
}

func (c *Controller) ObjectId() string  { return c.objectId }
func (c *Controller) MaxAddSeq() uint64 { return c.maxAddSeq }

// ReplayWindow returns a copy of the active canonical-order replay window, or nil.
func (c *Controller) ReplayWindow() *ReplayWindow {
	if c == nil {
		return nil
	}
	return cloneReplayWindow(c.replayWindow)
}

// ReplayReady reports whether background tree listener callbacks may replay into materialized collections.
func (c *Controller) ReplayReady() bool {
	if c == nil {
		return true
	}
	return len(c.staleDatasets) == 0 && (!c.reindexPending || c.reindexWiped)
}

// AdvanceCursor persists pos on _meta (running inTx inside the same WriteTx when non-nil) and updates the controller's cursor.
func (c *Controller) AdvanceCursor(ctx context.Context, pos CursorPos, inTx func(txCtx context.Context) error) error {
	return c.advanceCursorInternal(ctx, pos, nil, inTx)
}

// UpgradeMark identifies a single _meta.uv upgrade mark (dataset name or ProtoUpgradeKey -> supported version).
type UpgradeMark struct {
	Key     string
	Version int
}

// AdvanceCursorWithUpgradeMark persists pos and an _meta.uv upgrade mark atomically inside one WriteTx (or RunBatch savepoint).
func (c *Controller) AdvanceCursorWithUpgradeMark(ctx context.Context, pos CursorPos, mark UpgradeMark, inTx func(txCtx context.Context) error) error {
	var marks map[string]int
	if mark.Key != "" {
		marks = map[string]int{mark.Key: mark.Version}
	}
	return c.advanceCursorInternal(ctx, pos, marks, inTx)
}

// MarkUpgradeInTx records a _meta.uv mark inside an existing WriteTx or RunBatch step without moving the replay cursor.
func (c *Controller) MarkUpgradeInTx(txCtx context.Context, mark UpgradeMark) error {
	if mark.Key == "" {
		return nil
	}
	if c.inBatch {
		c.recordBatchUpgradeMark(mark.Key, mark.Version)
		return nil
	}
	if c.metaColl != nil {
		if err := WriteMetaRow(txCtx, c.metaColl, MetaWrite{
			ObjectId:     c.objectId,
			SpaceId:      c.spaceId,
			MaxAddSeq:    c.maxAddSeq,
			MaxApplySeq:  c.maxApplySeq.Load(),
			Window:       c.replayWindow,
			UpgradeMarks: map[string]int{mark.Key: mark.Version},
		}); err != nil {
			return err
		}
	}
	c.recordUpgradeMark(mark.Key, mark.Version)
	return nil
}

func (c *Controller) recordUpgradeMark(key string, ver int) {
	if c.upgradeVersions == nil {
		c.upgradeVersions = make(map[string]int, 2)
	}
	if cur, ok := c.upgradeVersions[key]; !ok || ver < cur {
		c.upgradeVersions[key] = ver
	}
}

// UpgradeVersions returns a copy of the persisted _meta.uv upgrade marks on this controller.
func (c *Controller) UpgradeVersions() map[string]int {
	if len(c.upgradeVersions) == 0 {
		return nil
	}
	out := make(map[string]int, len(c.upgradeVersions))
	for k, v := range c.upgradeVersions {
		out[k] = v
	}
	return out
}

func (c *Controller) recordBatchUpgradeMark(key string, ver int) {
	if c.upgradeVersions == nil {
		c.upgradeVersions = make(map[string]int, 2)
	}
	prev, had := c.upgradeVersions[key]
	if !had || ver < prev {
		c.batchUVUndo = append(c.batchUVUndo, hvUndoEntry{ds: key, prev: prev, had: had})
		c.upgradeVersions[key] = ver
	}
	c.batchMetaDirty = true
	c.batchTouchedUV = true
}

func (c *Controller) advanceCursorInternal(ctx context.Context, pos CursorPos, marks map[string]int, inTx func(txCtx context.Context) error) (err error) {
	if c.inBatch {
		if inTx != nil {
			if err = inTx(ctx); err != nil {
				return err
			}
		}
		c.maxAddSeq = pos.MaxAddSeq
		c.replayWindow = cloneReplayWindow(pos.Window)
		for k, v := range marks {
			c.recordBatchUpgradeMark(k, v)
		}
		c.batchMetaDirty = true
		return nil
	}
	tx, err := c.db.WriteTx(ctx)
	if err != nil {
		return fmt.Errorf("crdt: begin cursor tx: %w", err)
	}
	txCtx := tx.Context()
	if inTx != nil {
		if err = inTx(txCtx); err != nil {
			_ = tx.Rollback()
			return err
		}
	}
	if c.metaColl != nil {
		if err = WriteMetaRow(txCtx, c.metaColl, MetaWrite{
			ObjectId:     c.objectId,
			SpaceId:      c.spaceId,
			MaxAddSeq:    pos.MaxAddSeq,
			MaxApplySeq:  c.maxApplySeq.Load(),
			Window:       pos.Window,
			UpgradeMarks: marks,
		}); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("crdt: persist cursor: %w", err)
		}
	}
	if err = tx.Commit(); err != nil {
		return fmt.Errorf("crdt: commit cursor: %w", err)
	}
	c.maxAddSeq = pos.MaxAddSeq
	c.replayWindow = cloneReplayWindow(pos.Window)
	for k, v := range marks {
		c.recordUpgradeMark(k, v)
	}
	return nil
}

type hvUndoEntry struct {
	ds   string
	prev int
	had  bool
}

type batchSnap struct {
	maxAddSeq   uint64
	hasWin      bool
	winTarget   uint64
	winOrderId  string
	maxApplySeq uint64
	metaDirty   bool
	touchedHV   bool
	touchedUV   bool
	openedLen   int
	hvUndoLen   int
	uvUndoLen   int
	absentMask  uint64
	absentExtra []bool
}

// BatchStepFn runs one savepoint-isolated step inside Controller.RunBatch.
type BatchStepFn func(stepCtx context.Context) error

// InBatch reports whether the Controller is currently executing inside RunBatch; caller must hold tree.Lock.
func (c *Controller) InBatch() bool {
	return c != nil && c.inBatch
}

type batchTxCtxKey struct{}

func isBatchTxCtx(ctx context.Context) bool {
	v, _ := ctx.Value(batchTxCtxKey{}).(bool)
	return v
}

func (c *Controller) takeBatchSnap() batchSnap {
	s := batchSnap{
		maxAddSeq:   c.maxAddSeq,
		maxApplySeq: c.batchMaxApplySeq,
		metaDirty:   c.batchMetaDirty,
		touchedHV:   c.batchTouchedHV,
		touchedUV:   c.batchTouchedUV,
		openedLen:   len(c.batchOpened),
		hvUndoLen:   len(c.batchHVUndo),
		uvUndoLen:   len(c.batchUVUndo),
	}
	if c.replayWindow != nil {
		s.hasWin = true
		s.winTarget = c.replayWindow.Target
		s.winOrderId = c.replayWindow.OrderId
	}
	for i := range c.objectStampers {
		if i < 64 {
			if c.objectStampers[i].absent {
				s.absentMask |= 1 << i
			}
			continue
		}
		if s.absentExtra == nil {
			s.absentExtra = make([]bool, len(c.objectStampers)-64)
		}
		s.absentExtra[i-64] = c.objectStampers[i].absent
	}
	return s
}

func (c *Controller) restoreBatchSnap(s batchSnap) {
	c.maxAddSeq = s.maxAddSeq
	if s.hasWin {
		c.replayWindow = &ReplayWindow{Target: s.winTarget, OrderId: s.winOrderId}
	} else {
		c.replayWindow = nil
	}
	c.batchMaxApplySeq = s.maxApplySeq
	c.batchMetaDirty = s.metaDirty
	c.batchTouchedHV = s.touchedHV
	c.batchTouchedUV = s.touchedUV
	for i := len(c.batchHVUndo) - 1; i >= s.hvUndoLen; i-- {
		u := c.batchHVUndo[i]
		if u.had {
			c.touchedVersions[u.ds] = u.prev
		} else {
			delete(c.touchedVersions, u.ds)
		}
	}
	c.batchHVUndo = c.batchHVUndo[:s.hvUndoLen]
	for i := len(c.batchUVUndo) - 1; i >= s.uvUndoLen; i-- {
		u := c.batchUVUndo[i]
		if u.had {
			c.upgradeVersions[u.ds] = u.prev
		} else {
			delete(c.upgradeVersions, u.ds)
		}
	}
	c.batchUVUndo = c.batchUVUndo[:s.uvUndoLen]
	for i := range c.objectStampers {
		if i < 64 {
			c.objectStampers[i].absent = (s.absentMask & (1 << i)) != 0
		} else if i-64 < len(s.absentExtra) {
			c.objectStampers[i].absent = s.absentExtra[i-64]
		}
	}
	if len(c.batchOpened) > s.openedLen {
		for _, ds := range c.batchOpened[s.openedLen:] {
			delete(c.batchColls, ds)
		}
		c.batchOpened = c.batchOpened[:s.openedLen]
	}
}

func (c *Controller) publishBatchColls() {
	if len(c.batchColls) == 0 {
		c.batchOpened = c.batchOpened[:0]
		return
	}
	var released []anystore.Collection
	c.collMu.Lock()
	for ds, coll := range c.batchColls {
		if _, existing := c.collections[ds]; existing {
			continue
		}
		if c.collsReleased.Load() {
			if _, isShared := c.shared[ds]; !isShared {
				released = append(released, coll)
			}
			continue
		}
		c.collections[ds] = coll
		c.lazyOpens.Add(1)
	}
	c.collMu.Unlock()
	clear(c.batchColls)
	c.batchOpened = c.batchOpened[:0]
	for _, coll := range released {
		_ = coll.Close()
	}
}

// RunBatch executes steps inside a single WriteTx with per-step savepoint isolation and one coalesced _meta write.
// If a step fails after earlier steps succeeded, the failed step's savepoint rolls back while the succeeded prefix commits.
func (c *Controller) RunBatch(ctx context.Context, fn func(step func(BatchStepFn) error) error) (committed int, err error) {
	if c.inBatch {
		return 0, errors.New("crdt: nested RunBatch is not supported")
	}
	if c.applySeqs != nil {
		if err := c.applySeqs.Seed(ctx); err != nil {
			return 0, fmt.Errorf("crdt: seed applySeq: %w", err)
		}
	}
	tx, err := c.db.WriteTx(ctx)
	if err != nil {
		return 0, fmt.Errorf("crdt: begin batch tx: %w", err)
	}
	txCtx := context.WithValue(tx.Context(), batchTxCtxKey{}, true)
	c.inBatch = true
	c.batchMaxApplySeq = c.maxApplySeq.Load()
	c.batchMetaDirty = false
	c.batchTouchedHV = false
	c.batchTouchedUV = false
	c.batchOpened = c.batchOpened[:0]
	c.batchHVUndo = c.batchHVUndo[:0]
	c.batchUVUndo = c.batchUVUndo[:0]
	if len(c.batchColls) > 0 {
		clear(c.batchColls)
	}
	startSnap := c.takeBatchSnap()
	txDone := false
	defer func() {
		if !txDone {
			_ = tx.Rollback()
			c.inBatch = false
			c.batchMetaDirty = false
			c.batchTouchedHV = false
			c.batchTouchedUV = false
			c.restoreBatchSnap(startSnap)
			c.batchHVUndo = c.batchHVUndo[:0]
			c.batchUVUndo = c.batchUVUndo[:0]
		}
	}()

	stepsDone := 0
	step := func(stepFn BatchStepFn) error {
		if cerr := ctx.Err(); cerr != nil {
			return cerr
		}
		snap := c.takeBatchSnap()
		sp, spErr := c.db.WriteTx(txCtx)
		if spErr != nil {
			return spErr
		}
		spCtx := context.WithValue(sp.Context(), batchTxCtxKey{}, true)
		if sErr := stepFn(spCtx); sErr != nil {
			_ = sp.Rollback()
			c.restoreBatchSnap(snap)
			return sErr
		}
		if cerr := sp.Context().Err(); cerr != nil {
			_ = sp.Rollback()
			c.restoreBatchSnap(snap)
			return cerr
		}
		if cErr := sp.Commit(); cErr != nil {
			_ = sp.Rollback()
			c.restoreBatchSnap(snap)
			return cErr
		}
		stepsDone++
		return nil
	}

	fnErr := fn(step)
	metaDirty := c.batchMetaDirty
	touchedHV := c.batchTouchedHV
	touchedUV := c.batchTouchedUV
	c.inBatch = false
	c.batchMetaDirty = false
	c.batchTouchedHV = false
	c.batchTouchedUV = false

	if fnErr != nil && stepsDone == 0 {
		txDone = true
		_ = tx.Rollback()
		c.restoreBatchSnap(startSnap)
		c.batchHVUndo = c.batchHVUndo[:0]
		c.batchUVUndo = c.batchUVUndo[:0]
		return 0, fnErr
	}
	if metaDirty && c.metaColl != nil {
		var hv map[string]int
		if touchedHV {
			hv = c.touchedVersions
		}
		var uv map[string]int
		if touchedUV {
			uv = c.upgradeVersions
		}
		metaCtx := context.WithoutCancel(txCtx)
		if mErr := WriteMetaRow(metaCtx, c.metaColl, MetaWrite{
			ObjectId:        c.objectId,
			SpaceId:         c.spaceId,
			MaxAddSeq:       c.maxAddSeq,
			MaxApplySeq:     max(c.maxApplySeq.Load(), c.batchMaxApplySeq),
			Window:          c.replayWindow,
			HandlerVersions: hv,
			UpgradeMarks:    uv,
		}); mErr != nil {
			txDone = true
			_ = tx.Rollback()
			c.restoreBatchSnap(startSnap)
			c.batchHVUndo = c.batchHVUndo[:0]
			c.batchUVUndo = c.batchUVUndo[:0]
			return 0, fmt.Errorf("crdt: persist batch meta: %w", mErr)
		}
	}
	txDone = true
	if cErr := tx.Commit(); cErr != nil {
		c.restoreBatchSnap(startSnap)
		c.batchHVUndo = c.batchHVUndo[:0]
		c.batchUVUndo = c.batchUVUndo[:0]
		return 0, fmt.Errorf("crdt: commit batch: %w", cErr)
	}
	c.RaiseMaxApplySeq(c.batchMaxApplySeq)
	c.publishBatchColls()
	c.batchHVUndo = c.batchHVUndo[:0]
	c.batchUVUndo = c.batchUVUndo[:0]
	return stepsDone, fnErr
}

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

// RaiseMaxApplySeq advances the in-memory maxApplySeq watermark monotonically and safely across goroutines.
func (c *Controller) RaiseMaxApplySeq(seq uint64) {
	if c == nil {
		return
	}
	for {
		cur := c.maxApplySeq.Load()
		if seq <= cur || c.maxApplySeq.CompareAndSwap(cur, seq) {
			return
		}
	}
}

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

// SetPostDocFilter wires the lock-free predicate reporting whether post-apply documents should be cloned for subscribers.
func (c *Controller) SetPostDocFilter(fn func(dataset, objectId string) bool) {
	if c == nil {
		return
	}
	c.postDocFilter = fn
}

// RegisterHandler adds a handler at runtime (for late-bound datasets).
func (c *Controller) RegisterHandler(ctx context.Context, reg HandlerReg) error {
	return c.registerHandler(ctx, reg)
}

func (c *Controller) registerHandler(ctx context.Context, reg HandlerReg) (err error) {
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
	c.formatVersions[name] = NormalizedVersion(reg.FormatVersion)
	if reg.NormalizeChange != nil {
		if c.normalizers == nil {
			c.normalizers = make(map[string]func(*Change) (Change, bool))
		}
		c.normalizers[name] = reg.NormalizeChange
	}
	if reg.FinalizeRecord != nil {
		if c.finalizers == nil {
			c.finalizers = make(map[string]func(*anyenc.Arena, *anyenc.Value) []LandedOp)
		}
		c.finalizers[name] = reg.FinalizeRecord
	}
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
	c.setRules[name] = newSetPathRules(c.schemas[name], reg.Handler, !c.schemas[name].Dynamic)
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
		if err := ensureBuiltinIndexes(ctx, coll, !c.IsShared(name) || c.IsKeyed(name)); err != nil {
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

// DatasetVersion returns the normalized version the dataset registered with (0 if unknown).
func (c *Controller) DatasetVersion(dataset string) int {
	return c.versions[dataset]
}

// FormatVersion returns the normalized wire FormatVersion the dataset registered with (0 if unknown).
func (c *Controller) FormatVersion(dataset string) int {
	if c == nil {
		return 0
	}
	return c.formatVersions[dataset]
}

// UnsatisfiedUpgradeMarks returns a copy of _meta.uv marks that this build does not yet satisfy.
func (c *Controller) UnsatisfiedUpgradeMarks() map[string]int {
	if c == nil {
		return nil
	}
	return UnsatisfiedUpgradeMarks(c.upgradeVersions, SupportedProtoVersion, c.formatVersions)
}

// NextLocalVersion returns the VersionId to stamp on a device-local
// (RouteLocal) write: one version for the whole change, strictly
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
//   - ProtoVersion supported and versions non-negative.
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
func (c *Controller) ValidateChange(ch Change) (err error) {
	if ch.ProtoVersion < 0 || ch.FormatVersion < 0 {
		return fmt.Errorf("%w: negative wire version", ErrInvalidChange)
	}
	if NormalizedVersion(ch.ProtoVersion) > SupportedProtoVersion {
		return fmt.Errorf("%w: %w", ErrInvalidChange, ErrUnsupportedProtoVersion)
	}
	if ch.ObjectId != "" && c.objectId != "" && ch.ObjectId != c.objectId {
		return fmt.Errorf("crdt: change for object %q applied to controller for %q", ch.ObjectId, c.objectId)
	}
	if _, ok := c.handlers[ch.Dataset]; !ok {
		return ErrUnknownDataset
	}
	route, err := ch.ResolveRoute()
	if err != nil {
		return err
	}
	// Unstamped local writes carry FormatVersion == 0 and validate against the
	// current registered format (before LocalWriteIf stamps FormatVersion).
	if route.IsSynced() && ch.FormatVersion > 0 && ch.FormatVersion < c.formatVersions[ch.Dataset] {
		if norm := c.normalizers[ch.Dataset]; norm != nil {
			if ch.OriginalFormatVersion <= 0 {
				ch.OriginalFormatVersion = ch.FormatVersion
			}
			if nch, ok := norm(&ch); ok {
				ch = nch
				ch.Route = route
			}
		}
	}
	rules := fieldScopeRules{
		ds:         c.schemas[ch.Dataset],
		route:      route.scope(),
		scopeByKey: c.scopeByKey[ch.Dataset],
	}
	for i, rc := range ch.Records {
		if rc.Id == "" && !rc.Upsert {
			return fmt.Errorf("%w (record index %d)", ErrEmptyIdRequiresUpsert, i)
		}
		for _, op := range rc.Ops {
			if err := rules.contentValid(op); err != nil {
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
func (c *Controller) PreValidateLocal(ctx context.Context, ch *Change) (err error) {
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
		if err := pvm.PreValidateMulti(ch, func(id string) *anyenc.Value {
			if id == "" {
				return nil
			}
			return c.Get(ctx, ch.Dataset, id)
		}); err != nil {
			return err
		}
		return preValidateSetOps(ch, newSetPathRules(c.schemas[ch.Dataset], h, true))
	}
	if pv, ok := h.(LocalPreValidator); ok {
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
		if err := pv.PreValidate(ch, before); err != nil {
			return err
		}
	}
	return preValidateSetOps(ch, newSetPathRules(c.schemas[ch.Dataset], h, true))
}

func preValidateSetOps(ch *Change, rules setPathRules) error {
	if !rules.active() {
		return nil
	}
	for i := range ch.Records {
		rc := &ch.Records[i]
		if hasDelete(rc.Ops) {
			continue
		}
		for j := range rc.Ops {
			op := &rc.Ops[j]
			if len(op.Path) > 0 {
				if err := rules.validatePathOp(op.Type, op.Path, op.Payload); err != nil {
					return fmt.Errorf("record %q: %w", rc.Id, err)
				}
				continue
			}
			if (op.Type == OpSet || op.Type == OpUnset) && op.Payload != nil && op.Payload.Type() == anyenc.TypeObject {
				obj, _ := op.Payload.Object()
				var firstErr error
				obj.Visit(func(k []byte, v *anyenc.Value) {
					if firstErr == nil {
						firstErr = rules.validatePathOp(op.Type, strings.Split(string(k), "."), v)
					}
				})
				if firstErr != nil {
					return fmt.Errorf("record %q: %w", rc.Id, firstErr)
				}
			}
		}
	}
	return nil
}

// ApplyChange is the simple entry point — wraps ApplyChangeWithResult
// and discards the per-op rejection list. Existing callers that
// don't need rejection info (tests, replay paths) keep the original
// signature.
func (c *Controller) ApplyChange(ctx context.Context, ch Change) error {
	_, err := c.ApplyChangeWithResult(ctx, ch)
	return err
}

// ApplyOptions customizes replay cursor updates and in-transaction callbacks (ClaimInTx and BeforeMetaTx run inside the apply WriteTx).
type ApplyOptions struct {
	Cursor           *CursorPos
	PreserveCursor   bool
	KeepReindexLocal bool
	ClaimInTx        func(txCtx context.Context) (bool, error)
	BeforeMetaTx     func(txCtx context.Context) error
}

// ApplyChangeWithResult applies a single change per spec §7 and returns per-op rejections.
func (c *Controller) ApplyChangeWithResult(ctx context.Context, ch Change) (res ApplyResult, err error) {
	res, _, err = c.ApplyChangeWithOptions(ctx, ch, ApplyOptions{})
	return res, err
}

// ApplyChangeWithOptions applies ch inside a WriteTx, honoring opts for replay cursor advancement and _detached claiming.
func (c *Controller) ApplyChangeWithOptions(ctx context.Context, ch Change, opts ApplyOptions) (res ApplyResult, applied bool, err error) {
	if ch.ProtoVersion < 0 || ch.FormatVersion < 0 {
		return res, false, fmt.Errorf("%w: negative wire version", ErrInvalidChange)
	}
	route, err := ch.ResolveRoute()
	if err != nil {
		return res, false, fmt.Errorf("%w: %w", ErrInvalidChange, err)
	}
	ch.Route = route
	protoVer := NormalizedVersion(ch.ProtoVersion)
	if protoVer > SupportedProtoVersion {
		return res, false, fmt.Errorf("%w: %w", ErrInvalidChange, ErrUnsupportedProtoVersion)
	}
	wireFV := NormalizedVersion(ch.FormatVersion)
	origFV := wireFV
	if ch.OriginalFormatVersion > 0 {
		origFV = ch.OriginalFormatVersion
	}
	ch.ProtoVersion = protoVer
	ch.FormatVersion = wireFV
	ch.OriginalFormatVersion = origFV
	if ch.ObjectId != "" && c.objectId != "" && ch.ObjectId != c.objectId {
		return res, false, fmt.Errorf("%w: change for object %q applied to controller for %q", ErrInvalidChange, ch.ObjectId, c.objectId)
	}
	handler, ok := c.handlers[ch.Dataset]
	if !ok {
		return res, false, ErrUnknownDataset
	}
	regFV := c.formatVersions[ch.Dataset]
	if route.IsSynced() && ch.FormatVersion < regFV {
		if norm := c.normalizers[ch.Dataset]; norm != nil {
			if nch, changed := norm(&ch); changed {
				ch = nch
				ch.Route = route
				ch.ProtoVersion = protoVer
				ch.OriginalFormatVersion = origFV
				ch.FormatVersion = regFV
				ncopy := ch
				res.NormalizedChange = &ncopy
			} else {
				ch.FormatVersion = regFV
			}
		} else {
			ch.FormatVersion = regFV
		}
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
		return res, false, err
	}

	// Resolve empty ids from ChangeId. For shared (per-space) datasets,
	// every record write coalesces into a single row keyed by the
	// change's ObjectId — collapse all resolved ids onto that.
	resolvedIds, err := resolveRecordIds(ch)
	if err != nil {
		return res, false, fmt.Errorf("%w: %w", ErrInvalidChange, err)
	}
	if c.IsShared(ch.Dataset) && ch.ObjectId != "" {
		for i := range resolvedIds {
			resolvedIds[i] = ch.ObjectId
		}
	}
	var localLeafIds []string
	if ch.Route == RouteLocal && !opts.KeepReindexLocal {
		localLeafIds = append([]string(nil), resolvedIds...)
	}
	// A keyed dataset stores each record under the object's prefix;
	// handlers keep seeing the record id the change carries.
	c.StoreIds(ch.Dataset, resolvedIds)

	// Field-class enforcement (the dataset schema is the source of truth):
	//   - Derived fields are handler-only — no input op may write one;
	//   - Local fields never sync — only RouteLocal may write one, and
	//     RouteLocal may write ONLY Local fields (RouteInjected likewise
	//     for ScopeAccount);
	//   - on a non-Dynamic dataset, an undeclared field is rejected.
	// This keeps the classes disjoint, so a local field's locally-allocated
	// version never competes with a synced field's any-sync OrderId.
	origCh := ch
	// Invalid ops are recorded in Rejections and dropped (salvaging valid
	// multi-field keys) so a bad historical change never halts replay.
	rules := fieldScopeRules{
		ds:         c.schemas[ch.Dataset],
		route:      route.scope(),
		scopeByKey: c.scopeByKey[ch.Dataset],
	}
	recordsCopied := false
	var (
		filterArena anyenc.Arena // backs rewritten multi-field payloads; lives through apply
		opIndices   [][]int
	)
	for i := range ch.Records {
		ops := ch.Records[i].Ops
		kept := ops
		var keptIdx []int
		filtered := false
		for j, op := range ops {
			outOp, rejErrs, drop := rules.filterOp(&filterArena, op)
			for _, e := range rejErrs {
				res.Rejections = append(res.Rejections, OpRejection{
					RecordIndex: i,
					OpIndex:     j,
					RecordId:    resolvedIds[i],
					Err:         errors.Join(ErrValidation, fmt.Errorf("op %s: %w", op.Type, e)),
				})
			}
			if (drop || len(rejErrs) > 0) && !filtered {
				kept = append([]Op(nil), ops[:j]...)
				keptIdx = make([]int, j, len(ops))
				for k := range j {
					keptIdx[k] = k
				}
				filtered = true
			}
			if drop {
				continue
			}
			if filtered {
				kept = append(kept, outOp)
				keptIdx = append(keptIdx, j)
			}
		}
		if filtered {
			if !recordsCopied {
				ch.Records = append([]RecordChange(nil), ch.Records...)
				recordsCopied = true
			}
			ch.Records[i].Ops = kept
			if opIndices == nil {
				opIndices = make([][]int, len(ch.Records))
			}
			opIndices[i] = keptIdx
		}
	}

	var (
		tx    anystore.WriteTx
		txCtx = ctx
	)
	if !c.inBatch {
		tx, err = c.db.WriteTx(ctx)
		if err != nil {
			return res, false, fmt.Errorf("crdt: begin tx: %w", err)
		}
		txCtx = tx.Context()
	}
	rollback := func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}

	if opts.ClaimInTx != nil {
		claimed, cerr := opts.ClaimInTx(txCtx)
		if cerr != nil {
			rollback()
			return res, false, cerr
		}
		if !claimed {
			rollback()
			return ApplyResult{}, false, nil
		}
	}

	if c.applySeqs != nil {
		if err := c.applySeqs.Seed(txCtx); err != nil {
			rollback()
			return res, false, fmt.Errorf("crdt: seed applySeq: %w", err)
		}
	}
	ensureSeq := func() uint64 {
		if ch.ApplySeq == 0 && c.applySeqs != nil {
			ch.ApplySeq = c.applySeqs.nextSeeded()
		}
		return ch.ApplySeq
	}

	captureDocs := c.postDocFilter != nil && c.postDocFilter(ch.Dataset, ch.ObjectId)
	getter := c.RecordGetter(txCtx)
	setRules := c.setRules[ch.Dataset]
	pvc := c.pvcPool.Get().(*preVerCache)
	defer func() {
		pvc.reset()
		c.pvcPool.Put(pvc)
	}()
	stampEligible := false
	anyStoredWrite := false
	touched := make([]string, 1, 3)
	touched[0] = ch.Dataset
	var projectedOnce map[siblingKey]struct{}
	if len(ch.Records) > 0 {
		res.Records = make([]AppliedRecord, len(ch.Records))
	}
	for i := range ch.Records {
		id := resolvedIds[i]
		var recIdx []int
		if i < len(opIndices) {
			recIdx = opIndices[i]
		}
		recOut, err := c.applyRecordChange(txCtx, recordApplyIn{
			coll:          coll,
			handler:       handler,
			finalizer:     c.finalizers[ch.Dataset],
			setRules:      setRules,
			pvc:           pvc,
			ch:            &ch,
			id:            id,
			rc:            &ch.Records[i],
			opIndices:     recIdx,
			getter:        getter,
			ensureSeq:     ensureSeq,
			projectedOnce: projectedOnce,
			captureDoc:    captureDocs,
		})
		if err != nil {
			rollback()
			return res, false, err
		}
		if recOut.projectedOnce != nil {
			projectedOnce = recOut.projectedOnce
		}
		if !recOut.wrote && i < len(localLeafIds) {
			localLeafIds[i] = ""
		}
		stampEligible = stampEligible || recOut.stampEligible
		anyStoredWrite = anyStoredWrite || recOut.storedChanged
		touched = append(touched, recOut.siblings...)
		if recOut.wrote {
			res.Records[i] = AppliedRecord{
				Id:        id,
				Created:   recOut.created,
				Deleted:   recOut.deleted,
				Wrote:     true,
				LandedOps: recOut.landedOps,
				PostDoc:   recOut.postDoc,
			}
		}
		for j := range recOut.rejections {
			recOut.rejections[j].RecordIndex = i
			recOut.rejections[j].RecordId = id
		}
		res.Rejections = append(res.Rejections, recOut.rejections...)
		if recOut.derived != nil {
			if res.DerivedOps == nil {
				res.DerivedOps = make([][]Op, len(ch.Records))
			}
			res.DerivedOps[i] = recOut.derived
		}
	}

	if stampEligible {
		stampChanged, err := c.applyObjectStamps(txCtx, objectStampIn{
			ch:        &ch,
			pvc:       pvc,
			getter:    getter,
			ensureSeq: ensureSeq,
			res:       &res,
		})
		if err != nil {
			rollback()
			return res, false, err
		}
		anyStoredWrite = anyStoredWrite || stampChanged
		for i := range res.ObjectStamps {
			touched = append(touched, res.ObjectStamps[i].Dataset)
		}
	}

	if c.applyHook != nil {
		res.StateSeq = ch.ApplySeq
		origCh.ApplySeq = ch.ApplySeq
		res.ensureState = func() uint64 {
			seq := ensureSeq()
			origCh.ApplySeq = seq
			return seq
		}
		err := c.applyHook(txCtx, &origCh, resolvedIds, &res)
		res.ensureState = nil
		if err != nil {
			rollback()
			return res, false, fmt.Errorf("crdt: apply hook: %w", err)
		}
	}

	if anyStoredWrite && ch.Route == RouteLocal && !opts.KeepReindexLocal {
		if err := c.pruneReindexLocalInTx(txCtx, ch, localLeafIds); err != nil {
			rollback()
			return res, false, fmt.Errorf("crdt: prune reindex local: %w", err)
		}
	}

	if opts.BeforeMetaTx != nil {
		if err := opts.BeforeMetaTx(txCtx); err != nil {
			rollback()
			return res, false, err
		}
	}

	newMaxAddSeq := c.maxAddSeq
	nextWin := c.replayWindow
	switch {
	case opts.Cursor != nil:
		newMaxAddSeq = opts.Cursor.MaxAddSeq
		nextWin = opts.Cursor.Window
	case opts.PreserveCursor || !route.IsSynced():
		// Drained, local, and injected applies leave {MaxAddSeq, ReplayWindow} untouched.
	default:
		if c.replayWindow != nil {
			rollback()
			return res, false, errors.New("crdt: active replay window requires explicit cursor or PreserveCursor")
		}
		if ch.AddSeq > newMaxAddSeq {
			newMaxAddSeq = ch.AddSeq
		}
		nextWin = nil
	}
	newMaxApplySeq := c.maxApplySeq.Load()
	if c.inBatch && c.batchMaxApplySeq > newMaxApplySeq {
		newMaxApplySeq = c.batchMaxApplySeq
	}
	if anyStoredWrite && ch.ApplySeq > newMaxApplySeq {
		newMaxApplySeq = ch.ApplySeq
	}
	needUVMark := route.IsSynced() && origFV > regFV
	if !c.inBatch {
		nextHV := make(map[string]int, len(c.touchedVersions)+len(touched))
		for k, v := range c.touchedVersions {
			nextHV[k] = v
		}
		for _, ds := range touched {
			if ver, ok := c.versions[ds]; ok {
				nextHV[ds] = ver
			}
		}
		var uvMarks map[string]int
		if needUVMark {
			uvMarks = map[string]int{ch.Dataset: regFV}
		}
		if c.metaColl != nil {
			err := WriteMetaRow(txCtx, c.metaColl, MetaWrite{
				ObjectId:        c.objectId,
				SpaceId:         c.spaceId,
				MaxAddSeq:       newMaxAddSeq,
				MaxApplySeq:     newMaxApplySeq,
				Window:          nextWin,
				HandlerVersions: nextHV,
				UpgradeMarks:    uvMarks,
			})
			if err != nil {
				rollback()
				return res, false, fmt.Errorf("crdt: persist meta: %w", err)
			}
		}
		if err := tx.Commit(); err != nil {
			return res, false, fmt.Errorf("crdt: commit: %w", err)
		}
		c.touchedVersions = nextHV
		if needUVMark {
			c.recordUpgradeMark(ch.Dataset, regFV)
		}
	} else {
		for _, ds := range touched {
			if ver, ok := c.versions[ds]; ok {
				if prev, had := c.touchedVersions[ds]; !had || prev != ver {
					c.batchHVUndo = append(c.batchHVUndo, hvUndoEntry{ds: ds, prev: prev, had: had})
					c.touchedVersions[ds] = ver
				}
			}
		}
		if needUVMark {
			c.recordBatchUpgradeMark(ch.Dataset, regFV)
		}
		c.batchMetaDirty = true
		c.batchTouchedHV = true
	}

	c.maxAddSeq = newMaxAddSeq
	c.replayWindow = cloneReplayWindow(nextWin)
	if c.inBatch {
		if newMaxApplySeq > c.batchMaxApplySeq {
			c.batchMaxApplySeq = newMaxApplySeq
		}
	} else {
		c.RaiseMaxApplySeq(newMaxApplySeq)
	}
	if anyStoredWrite {
		res.ApplySeq = ch.ApplySeq
		if res.StateSeq == 0 {
			res.StateSeq = ch.ApplySeq
		}
	}
	return res, true, nil
}

type fieldScopeRules struct {
	ds         schema.Dataset
	route      schema.Scope
	scopeByKey bool
}

// classifyWrite enforces field-class scope rules; assumes validateOpPaths already ran.
func (r fieldScopeRules) classifyWrite(field string) error {
	sc, declared := r.ds.ScopeOf(field)
	if !declared {
		if !r.ds.Dynamic {
			return fmt.Errorf("undeclared field on a non-dynamic dataset")
		}
		if r.scopeByKey {
			return nil
		}
		sc = schema.ScopeSynced
	}
	if sc == schema.ScopeDerived {
		return fmt.Errorf("derived field is handler-only, not writable by an input op")
	}
	if sc != r.route {
		return fmt.Errorf("%s field is not writable by the %s route", sc, r.route)
	}
	return nil
}

func (r fieldScopeRules) contentValid(op Op) error {
	if err := validateOpPaths(op); err != nil {
		return err
	}
	for _, field := range opFieldHeads(op) {
		if err := r.classifyWrite(field); err != nil {
			return err
		}
	}
	return nil
}

// filterOp validates op and salvages valid multi-field keys; out.Payload aliases arena and the input Change through apply.
func (r fieldScopeRules) filterOp(arena *anyenc.Arena, op Op) (out Op, rejErrs []error, drop bool) {
	isMultiField := (op.Type == OpSet || op.Type == OpUnset) && len(op.Path) == 0 &&
		op.Payload != nil && op.Payload.Type() == anyenc.TypeObject
	if !isMultiField {
		if err := r.contentValid(op); err != nil {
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
		if err := r.classifyWrite(segments[0]); err != nil {
			rejErrs = append(rejErrs, fmt.Errorf("key %q: %w", key, err))
			return
		}
		kept.Set(key, v)
		survivors++
	})

	if len(rejErrs) == 0 {
		return op, nil, false
	}
	if survivors == 0 {
		return op, rejErrs, true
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
