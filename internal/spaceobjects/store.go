// Package spaceobjects owns the per-space cache of *object.Object
// instances. One Store per loaded space; each Store wires the space's
// shared VersionAllocator + the SDK DB into per-objectId Controllers.
//
// Hides the detail that any-sync trees are loaded inside the
// commonspace.Space (which is itself ocache2-managed). Callers ask for
// Get(objectId) and get back a ready *object.Object — under the hood
// we go through the store's space, BuildTree, ColdRestore.
//
// MVP scope: every Object registers the same handler set —
// SystemPropertiesHandler on "properties", typetype.PropertyHandler
// on "defs", DefaultHandler on "shortIds". Type-ness is convention,
// not a separate object kind. Schema validation is wired through the
// LiveRegistry (built-in + registered + user-type schemas): strict on
// local writes (pre-flight), defensive per-op on apply.
package spaceobjects

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	anystorev1 "github.com/anyproto/any-store"
	queryv1 "github.com/anyproto/any-store/query"
	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"
	"github.com/anyproto/any-sync/app/logger"
	"github.com/anyproto/any-sync/app/ocache2"
	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/headsync/headstorage"
	"github.com/anyproto/any-sync/commonspace/object/acl/list"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/treechangeproto"
	"github.com/anyproto/any-sync/commonspace/object/tree/treestorage"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/util/crypto"
	"go.uber.org/zap"

	"github.com/anyproto/any-sync-sdk/handler"
	"github.com/anyproto/any-sync-sdk/internal/anyencx"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/fanout"
	"github.com/anyproto/any-sync-sdk/internal/history"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/payloads"
	"github.com/anyproto/any-sync-sdk/internal/properties"
	"github.com/anyproto/any-sync-sdk/internal/readstate"
	"github.com/anyproto/any-sync-sdk/internal/schema"
	"github.com/anyproto/any-sync-sdk/internal/subscribe"
	"github.com/anyproto/any-sync-sdk/internal/types"
	anytype "github.com/anyproto/any-sync-sdk/internal/types/any"
	collectiontype "github.com/anyproto/any-sync-sdk/internal/types/collection"
	"github.com/anyproto/any-sync-sdk/internal/types/spaceindex"
	typetype "github.com/anyproto/any-sync-sdk/internal/types/type"
	"github.com/anyproto/any-sync-sdk/space"
)

var storeLog = logger.NewNamed("sdk.spaceobjects")

// ErrUnknownDataset is returned for a dataset the store has no
// registration for (DatasetRegistered).
var ErrUnknownDataset = space.ErrDatasetUnknown

// builtinDataVersions registers the SDK's built-in datasets (empty
// DataVersion: built-in wire evolution uses FormatVersion, not schema refs).
// External Registrations supplied via NewStore extend this map at
// construction time; collisions with built-ins are rejected up front.
var builtinDataVersions = map[string]string{
	properties.Dataset:             "",
	typetype.DatasetPropertyDefs:   "",
	typetype.ShortIdsDataset:       "",
	typetype.DatasetDefs:           "",
	payloads.Dataset:               "",
	spaceindex.BundlesDataset:      "",
	spaceindex.IdentityKeysDataset: "",
}

// plaintextSpecs declares the plaintext (node-readable) object
// classes, keyed by tree-root ChangeType. A payloads object ships its
// changes unencrypted and may carry ONLY the payloads dataset —
// LocalWrite hard-errors on anything else and inbound replay skips it
// (see object.PlaintextSpec).
var plaintextSpecs = map[string]object.PlaintextSpec{
	payloads.ChangeType: {Datasets: map[string]struct{}{payloads.Dataset: {}}},
}

// validateEncryptionClass pins the tree-encryption invariant: a tree
// ships unencrypted IFF its root ChangeType is a registered plaintext
// class. Enforced at every create/derive so a callsite can't ship
// cleartext for an encrypted-class type. The flag is not part of the
// derived root, so it never changes a derived id; pinning it per
// ChangeType is what keeps every deriver of a type on one value.
func validateEncryptionClass(changeType string, unencrypted bool) error {
	_, plaintext := plaintextSpecs[changeType]
	if unencrypted != plaintext {
		return fmt.Errorf("spaceobjects: ChangeType %q: Unencrypted=%v but plaintext-class registration=%v — the flag must match the class",
			changeType, unencrypted, plaintext)
	}
	return nil
}

// SpaceObjectsCollection is the on-disk collection name for the
// per-space values collection. Holds one row per object (regular
// AND type — types are just objects too with `any.name = "Movie"`
// alongside everyone else), keyed by objectId. The CRDT-side dataset
// name (properties.Dataset = "objects") matches by convention but is
// independent.
const SpaceObjectsCollection = "objects"

// CreateOpts is the input to Store.Create. ChangeType lets the caller
// stamp a one-shot label on the root any-sync change ("type" vs
// "object") for log / debug reads of the DAG.
type CreateOpts struct {
	ChangeType    string
	ChangePayload []byte
	// Unencrypted creates a plaintext (node-readable) tree: the root
	// payload carries IsEncrypted:false and the object's ChangeType
	// must be a registered plaintext class (object.PlaintextSpec) so
	// every change ships unencrypted. Regular objects leave it false.
	Unencrypted bool
}

// DeriveOpts is the input to Store.Derive. ChangePayload is the seed
// hashed into the derived id.
type DeriveOpts struct {
	ChangeType    string
	ChangePayload []byte
	// ParentId binds the derived tree to a parent so any-sync cascade-
	// deletes it with the parent. It is also hashed into the derived id.
	ParentId string
	// Unencrypted derives a plaintext (node-readable) tree — see
	// CreateOpts.Unencrypted. The flag is not part of the derived root,
	// so it does not change the id: validateEncryptionClass pins it per
	// ChangeType, and every deriver of a ChangeType must pass the same
	// value.
	Unencrypted bool
}

// Store owns the Controllers and the *object.Object instances of one
// space, in the object cache: concurrent Gets of one id share a load
// that builds the Object whole.
type Store struct {
	closed  atomic.Bool
	cs      commonspace.Space
	db      anystore.DB
	signKey crypto.PrivKey
	alloc   *object.VersionAllocator
	spaceId string
	reg     *types.LiveRegistry

	// spaceIndexObjId is the space's derived spaceIndex object, the one
	// row the objects handler admits with `spaceIndex` as its type.
	spaceIndexObjId string
	bundleIndexId   string

	// extTypes are the caller-supplied type catalog entries; their
	// handlers are carried onto every per-object Controller
	// alongside the built-ins. dataVersions overlays the built-in
	// map with each type's registered handlers.
	extTypes []handler.Type
	// extCollections are the caller-supplied registered collections:
	// properties only, surfaced by Collections().List next to the
	// user-created ones.
	extCollections []handler.Collection
	dataVersions   map[string]string
	// datasetOwners maps an external type-owned dataset name to the
	// typeId that owns it (N datasets → one owner). Built from extTypes.
	// Used to enforce that an object implements a type before writing to
	// one of its datasets. Built-in datasets (objects/properties/shortIds)
	// are absent.
	datasetOwners map[string]string

	// modules are the caller-registered dataset modules by name;
	// moduleInfos is the compile-time catalog (records included).
	// canonicalRegs are the canonical collections' registrations —
	// identical on every controller, built once; canonicalModule maps
	// each canonical collection back to its module. modulesTracked
	// reports that some module instance opts into read tracking, which
	// is what constructs the read-state engine when no static dataset
	// does.
	modules         map[string]handler.Module
	moduleInfos     types.Modules
	canonicalRegs   []crdt.HandlerReg
	canonicalModule map[string]string
	modulesTracked  bool

	// Static parts (handler.Type.Parts): a registered type's canonical
	// module datasets seed the canonical collections' owner sets
	// (staticCanonicalOwners) and the module namespaces (staticModuleOwners)
	// of every catalog snapshot; its namespaced module datasets are
	// registrations built once here (staticInstanceRegs, module by
	// collection in staticInstanceModule), owned through datasetOwners.
	staticCanonicalOwners map[string]map[string]struct{}
	staticModuleOwners    map[string]map[string]struct{}
	// reservedModules are the configured modules with Reserved set —
	// the one-branch fast path of ReservedCarrier when there are none.
	reservedModules      []string
	staticInstanceRegs   []crdt.HandlerReg
	staticInstanceModule map[string]string

	collectionParentsMu sync.RWMutex
	collectionParents   map[string]string
	collectionPassMu    sync.Mutex
	passStateMu         sync.Mutex
	passCond            *sync.Cond
	passActive          int
	passClosed          bool
	// memberPassMaxSeq is the highest apply sequence a collection member
	// pass took: a shared-row event captured below it may be outdated.
	memberPassMaxSeq atomic.Uint64

	// catalog is the runtime dataset snapshot compiled from type
	// objects' `datasets` records. Readers
	// take the copy-on-write snapshot lock-free. See catalog.go.
	catalog *runtimeCatalog

	// staticSchemaHandlers memoizes the generic schema handler for
	// config-registered datasets that declare a schema and no bespoke
	// Handler. Built once at store open — buildRegs runs on every
	// object load and must not recompile declarations. SchemaHandler
	// is read-only after construction, safe to share.
	staticSchemaHandlers map[string]*crdt.SchemaHandler

	// cache is the per-space *object.Object cache. A load owns its id
	// during build+ColdRestore, so peers waiting on the same id never
	// see partial state.
	cache *objectCache

	// readers holds the read-only controllers of objects that are not in
	// cache. See reads.go.
	readers *readerCache

	// released holds the ids the sync job released; the release loop
	// closes each Object once it has gone releaseIdle without a Get.
	// See release.go.
	releaseMu      sync.Mutex
	released       map[string]releasedObject
	releaseRunning bool
	releaseClosed  bool
	releaseStop    chan struct{}
	releaseWG      sync.WaitGroup

	mu              sync.Mutex
	sharedColl      anystore.Collection // per-space `objects` collection, lazy-opened
	detached        anystore.Collection // per-space `_detached` collection, lazy-opened
	parkedAhead     parkedAhead         // in-memory summary of `_detached` for the gate
	metaColl        anystore.Collection // shared `_meta` collection, lazy-opened
	storeEpoch      atomic.Value        // cached string generation from `_meta`
	parentValidator atomic.Value        // parentValidatorHolder for local collection.parentId pre-flight
	deletedDefs     sync.Map            // typeId -> true memo for deleted definitions
	// keyedColls are the per-space collections of shared datasets, by
	// dataset name, lazy-opened and handed to every controller.
	keyedColls map[string]anystore.Collection

	// drainMu serializes Drain passes — see Store.Drain.
	drainMu sync.Mutex

	// drainer runs Store.Drain asynchronously off the apply path —
	// afterApply hooks push pairs in, the drainer consumes them and
	// coalesces bursts into single Drain passes. See drainer.go.
	drainer *drainer
	// parkedHook runs between a gated park's commit and the lookup that
	// follows it — a seam for tests of that order. Always nil in
	// production.
	parkedHook func()
	// purgeHook runs once per purged object after the purge
	// transaction committed and before the object's collections
	// drop, so it can still read them. See SetPurgeHook.
	purgeHook func(ctx context.Context, objectId string)
	// purgeMu runs one deletion purge at a time; see purgeAndDrop.
	purgeMu sync.Mutex

	// engine drives windowed live queries (Query.Subscribe). The
	// afterApply hook gates on engine.HasSubscribers so the cold-
	// restore path stays a single atomic load when nobody is
	// listening.
	engine *subscribe.Engine

	// changeSubs is the change-index live feed (consumer-side FTS /
	// vector indexers). afterApply dispatches (objectId, applySeq)
	// here, gated on hasSubscribers so an idle space pays nothing.
	changeSubs *fanout.Registry[ObjectChange]

	// applySeqs mints the per-space apply sequence shared by every
	// controller — the consumer-feed watermark covering DAG, mirror,
	// and local applies. Seeded lazily from the persisted max (post
	// legacy backfill, guarded by applySeqBackfill).
	applySeqs           *crdt.ApplySeqAllocator
	applySeqBackfill    sync.Once
	applySeqBackfillErr error

	// indexBuilds reports builds of shared datasets' declared indexes
	// (indexes.go); the index* fields are that worker's state.
	indexBuilds  *fanout.Registry[IndexBuild]
	indexMu      sync.Mutex
	indexKick    chan struct{}
	indexDone    chan struct{}
	indexCancel  context.CancelFunc
	indexClosed  bool
	indexStarted bool
	// indexHeld: type objects mid-replay, whose datasets the worker
	// leaves alone.
	indexHeld map[string]struct{}

	// defRebuilds: the definition objects listed on the space row as
	// rebuilding (defrebuild.go). defRebuildCount is its size, read
	// without the lock.
	defRebuildMu    sync.Mutex
	defRebuilds     map[string]struct{}
	defRebuildCount atomic.Int32
	// frozenParts: the parts of each definition object that answers from
	// a frozen view, as compiled before its wipe.
	frozenParts map[string]*types.CompiledType
	// buildMu orders build reports against a subscription being added;
	// building is the dataset whose build is in flight.
	buildMu  sync.Mutex
	building string

	// rowEvents notifies objects-row creations/deletions — the account
	// mirror's replay and GC triggers. See SubscribeRowEvents.
	rowEvents *fanout.Registry[RowEvent]

	// loads tracks per-object active load flags (rebuilding, skip read
	// tracking, skip cold-restore history indexing) for in-flight loads.
	loads sync.Map

	// stampPending holds, per objectId, the object stamps landed during
	// the current replay batch, emitted as one event per object by the
	// AfterReplay hook. See dispatchObjectStamps.
	stampPending sync.Map

	// readTracking maps a tracked dataset to its registration;
	// readState is the per-space read/unread engine. Both nil/empty
	// when nothing in this space opted into tracking. selfIdentity is
	// the account id self-authored changes are matched against.
	readTracking map[string]*crdt.ReadTracking
	readState    *readstate.Engine
	selfIdentity string
	readMat      *readMaterializer

	// Background re-index sweep state coordinated with the shared mb sweeper.
	sweeper *ReindexSweeper
	// onTreeTerminal is StoreConfig.OnTreeTerminal; nil when unset.
	onTreeTerminal func(treeId string)
	ownsSweeper    bool
	sweepMu        sync.Mutex
	sweepCtx       context.Context
	sweepCancel    context.CancelFunc
	sweepActive    sync.WaitGroup
	sweepStarted   bool
	sweepClosed    bool
	// sweepRetries: objects whose rebuild failed, by id.
	sweepRetries map[string]*sweepRetry
	// sweepKicks counts RetrySweepNow calls.
	sweepKicks uint64
	// datasetVersions holds per-dataset runtime handler version overrides.
	datasetVersions map[string]int
	// gaps holds the ids of objects whose stored changes may sit above
	// their watermark unapplied (see GapSet). The space service owns
	// it across store rebuilds (SetGapSet); a store built without one
	// keeps its own.
	gaps *GapSet
	// seedHeads consults the account's published frontiers before
	// first-sight seeding — see SetSeedHeadsProvider.
	seedHeads SeedHeadsProvider

	// systemRegs are per-store type-less built-ins registered on every
	// controller after the shared built-in set — the tech space's
	// spaces/profile/devices/… datasets. Ungated like payloads/bundles:
	// no owner, a hardcoded DataVersion stamp, rows only on the objects
	// that write them by convention.
	systemRegs []crdt.HandlerReg
	// disableHistory keeps the history index closed for this store:
	// no eager open, no apply hook, no purge bookkeeping. Set for the
	// tech space, which has no history surface.
	disableHistory bool

	// selective is the selective-sync tree-type allowlist (root
	// changeType → allowed). Nil/empty = sync everything. See
	// selective.go for the full mechanism.
	selective map[string]struct{}

	// historyIx is the per-space version-history index once opened.
	// Published via atomic pointer so the apply hook reads it without
	// taking historyMu — the opener may block on the any-store writer
	// (collection DDL) while an apply holds it, and an apply hook
	// waiting on historyMu in that state would ABBA-deadlock.
	historyIx atomic.Pointer[history.Index]
	// historyMu serializes index opens only. Open failures are NOT
	// cached — the next HistoryIndex call retries, so a transient
	// fault never disables history for the Store's lifetime.
	historyMu sync.Mutex
	// historyPendingStale collects objectIds whose index rows were
	// skipped or failed while the index was unavailable (or whose
	// in-tx MarkStale failed). Flushed to MarkStale on every
	// successful HistoryIndex call so the lazy backfill repairs the
	// gap instead of it becoming permanent.
	historyPendingStale sync.Map
	// historyPendingPurge collects objectIds whose space-level history
	// rows (trace rows, _history_meta) could not be purged — index
	// unavailable at purge time, or the purge itself failed. Flushed
	// on every successful HistoryIndex call, same contract as
	// historyPendingStale; without it a purge skipped once would leak
	// the rows forever.
	historyPendingPurge sync.Map

	// writeGateErr, when non-nil, rejects every user-authored synced
	// write (Store.Create and every Object's LocalWrite) with that
	// error — read-only spaces (guest access, reader role). An atomic
	// so the per-write check is a single load: the value is maintained
	// event-driven, not computed per write — seeded at construction
	// (guest rows) and updated by the per-space ACL mirror on role
	// changes. Inbound apply / local-set paths are never gated.
	writeGateErr atomic.Pointer[error]
	// upgradeGateErr rejects user-authored synced writes in this space
	// when _meta.uv records changes from a newer SDK version. Kept
	// separate from writeGateErr so ACL role updates never clear it.
	upgradeGateErr atomic.Pointer[error]
	onUpgrade      atomic.Pointer[func()]
	// globalGate, when set, is consulted by CheckWrite next to
	// writeGateErr: an account-wide refusal (the CRDT version mark
	// moved past what this SDK supports) that no per-space state may
	// clear.
	globalGate           atomic.Pointer[func() error]
	accountScopedUpgrade bool
}

// objectCacheTTL is the idle window before a cached Object is
// eligible for eviction. objectCacheGC is how often the GC ticker
// runs. Eviction safety relies on Object.TryClose detaching the
// synctree listener under tree.Lock — see object.Close docstring.
const (
	objectCacheTTL = time.Minute
	objectCacheGC  = 20 * time.Second
)

type objectCache = ocache2.Cache[string, loadInput, *object.Object]

// loadInput is all a load gets from its caller: the cache runs a load
// under its own context.
type loadInput struct {
	// payload is the caller's creation payload; nil takes the
	// BuildTree path.
	payload *treestorage.TreeStorageCreatePayload
	// peerId is the peer the caller's context names: a tree missing
	// here is fetched from it.
	peerId string
}

// payloadLoadError names the payload a failed load ran with; get strips it.
type payloadLoadError struct {
	error
	payload *treestorage.TreeStorageCreatePayload
}

// maxForeignRetries bounds how many times getWithPayload runs Get
// again after a load another caller ran.
const maxForeignRetries = 3

// getWithPayload is Get for a caller that holds objectId's creation
// payload. The failure of a load another caller started is not
// returned: the Get runs again.
func (s *Store) getWithPayload(ctx context.Context, objectId string, payload *treestorage.TreeStorageCreatePayload) (*object.Object, error) {
	for retries := 0; ; retries++ {
		obj, ownFailure, err := s.get(ctx, objectId, payload)
		if err == nil || ownFailure || retries == maxForeignRetries || errors.Is(err, ocache2.ErrClosed) || ctx.Err() != nil {
			return obj, err
		}
	}
}

func (s *Store) get(ctx context.Context, objectId string, payload *treestorage.TreeStorageCreatePayload) (obj *object.Object, ownFailure bool, err error) {
	in := loadInput{payload: payload}
	in.peerId, _ = peer.CtxPeerId(ctx)
	obj, err = s.cache.Get(ctx, objectId, in)
	var loadErr *payloadLoadError
	if errors.As(err, &loadErr) {
		return nil, loadErr.payload == payload, noReadKey(loadErr.error)
	}
	if err != nil {
		return nil, false, noReadKey(err)
	}
	s.touchReleased(objectId)
	s.catchUpGap(ctx, objectId, obj)
	return obj, false, nil
}

// gapRetryMin is the pause after an object's first failed catch-up; it
// doubles up to objectCacheTTL. Var: test seam.
var gapRetryMin = time.Second

// catchUpGap replays the unapplied changes of a resident object in the
// gap set. Only a load does so otherwise, and every Get puts the eviction
// before that load off by another TTL. The Get returns the Object
// whatever the replay ends with: the gap stays recorded.
func (s *Store) catchUpGap(ctx context.Context, objectId string, obj *object.Object) {
	if !s.gaps.Has(objectId) {
		return
	}
	err := obj.CatchUp(ctx, object.RetryPause{Min: gapRetryMin, Max: objectCacheTTL})
	if err != nil && ctx.Err() == nil {
		storeLog.Warn("apply gap: catch-up failed",
			zap.String("spaceId", s.spaceId), zap.String("objectId", objectId), zap.Error(err))
	}
}

// remoteLoadTimeout bounds the fetch of a tree the storage does not
// hold: a load lasts while any caller waits, with or without a deadline.
var remoteLoadTimeout = 2 * time.Minute

func (s *Store) load(ctx context.Context, objectId string, in loadInput) (*object.Object, error) {
	if in.peerId != "" {
		ctx = peer.CtxWithPeerId(ctx, in.peerId)
	}
	obj, err := s.loadObject(ctx, objectId, in.payload)
	if err != nil && in.payload != nil {
		return nil, &payloadLoadError{error: err, payload: in.payload}
	}
	return obj, err
}

// SystemDataset is a per-store type-less built-in: a handler
// registered on every controller of that store plus the hardcoded
// DataVersion its writers stamp. The tech space registers its
// spaces/profile/devices/… datasets this way.
type SystemDataset struct {
	Reg         crdt.HandlerReg
	DataVersion string
}

// StoreConfig is the input to NewStore. Every store runs the
// same path: LiveRegistry, shared `objects` collection, built-in
// handler set, runtime dataset catalog, schema gate. ExtTypes and
// SystemDatasets extend the handler set.
type StoreConfig struct {
	// Space is the opened space the store serves; nil in tests that
	// touch the database only.
	Space   commonspace.Space
	DB      anystore.DB
	SignKey crypto.PrivKey
	SpaceId string
	Alloc   *object.VersionAllocator

	// ExtTypes is the caller-supplied type catalog.
	ExtTypes []handler.Type

	// ExtCollections is the caller-supplied collection catalog.
	ExtCollections []handler.Collection

	// Modules are the caller-supplied dataset modules (the built-in
	// records module is always present).
	Modules []handler.Module

	// SystemDatasets are extra ungated built-ins for this store.
	SystemDatasets []SystemDataset

	// DisableHistory keeps the history index closed — for stores with
	// no history surface (the tech space).
	DisableHistory bool

	// AccountScopedUpgrade omits SpaceId on upgrade-gate refusals (tech space).
	AccountScopedUpgrade bool

	// SelectiveTypes is the selective-sync tree-type allowlist, set by
	// spaceimpl for regular spaces; the tech space leaves it unset so all
	// internal trees sync unconditionally. See selective.go.
	SelectiveTypes []string

	// Sweeper is the shared SDK-wide background reindex worker; nil creates a store-owned sweeper on demand.
	Sweeper *ReindexSweeper

	// DatasetVersions overrides consumer handler versions for named runtime datasets, bundle ids, or type xkeys.
	DatasetVersions map[string]int
	// OnTreeTerminal runs for a tree that will never be materialized here: purged, or declined by selective sync.
	OnTreeTerminal func(treeId string)

	// BundleIndexId overrides the object id holding the bundles dataset when different from spaceIndex (tech space).
	BundleIndexId string
}

// SetWriteGateErr installs (non-nil) or clears (nil) the user-write
// gate — see Store.writeGateErr. Safe at any time; cached Objects read
// the live value on every write.
func (s *Store) SetWriteGateErr(err error) {
	if err == nil {
		s.writeGateErr.Store(nil)
		return
	}
	s.writeGateErr.Store(&err)
}

// SetGlobalGate installs an account-wide write gate consulted on every
// user-authored synced write next to the per-store gate. Nil clears it.
func (s *Store) SetGlobalGate(fn func() error) {
	if fn == nil {
		s.globalGate.Store(nil)
		return
	}
	s.globalGate.Store(&fn)
}

// SetUpgradeHook registers a callback fired whenever the store's per-space upgrade gate flips.
func (s *Store) SetUpgradeHook(fn func()) {
	if fn == nil {
		s.onUpgrade.Store(nil)
		return
	}
	s.onUpgrade.Store(&fn)
}

// UpgradeRequired reports whether this space has unsatisfied CRDT upgrade marks.
func (s *Store) UpgradeRequired() bool {
	return s != nil && s.upgradeGateErr.Load() != nil
}

// InitUpgradeGate loads persisted space:<spaceId> _meta.uv marks, prunes any now-satisfied entries, and arms the per-space upgrade write gate.
func (s *Store) InitUpgradeGate(ctx context.Context) error {
	if s == nil || s.db == nil || s.spaceId == "" {
		return nil
	}
	metaColl, err := s.db.OpenCollection(ctx, crdt.MetaCollectionName)
	if errors.Is(err, anystore.ErrCollectionNotFound) {
		s.setUpgradeLocked(false)
		return nil
	}
	if err != nil {
		return err
	}
	storedUV, err := crdt.LoadSpaceUpgradeMarks(ctx, metaColl, s.spaceId)
	if err != nil {
		return err
	}
	spec, err := s.staleSpec()
	if err != nil {
		return err
	}
	unsat := crdt.UnsatisfiedUpgradeMarks(storedUV, spec.ProtoVersion, spec.FormatVersions)
	if len(unsat) != len(storedUV) {
		if rerr := crdt.ReplaceSpaceUpgradeMarks(ctx, metaColl, s.spaceId, unsat); rerr != nil {
			return rerr
		}
	}
	s.setUpgradeLocked(len(unsat) > 0)
	return nil
}

func (s *Store) setUpgradeLocked(locked bool) (changed bool) {
	if !locked {
		prev := s.upgradeGateErr.Swap(nil)
		return prev != nil
	}
	if s.upgradeGateErr.Load() != nil {
		return false
	}
	spaceId := s.spaceId
	stored := 0
	if s.accountScopedUpgrade {
		spaceId = ""
		stored = space.CRDTVersion + 1
	}
	var err error = &space.CRDTVersionNewerError{
		SpaceId:   spaceId,
		Stored:    stored,
		Supported: space.CRDTVersion,
	}
	prev := s.upgradeGateErr.Swap(&err)
	return prev == nil
}

func (s *Store) onObjectUpgradeMark() {
	if s.setUpgradeLocked(true) {
		if fn := s.onUpgrade.Load(); fn != nil {
			(*fn)()
		}
	}
}

// CheckWrite applies the gates; nil = writable. Exposed for write entry
// points that mutate outside the store's own DAG-write funnel (tree
// deletion, file-node uploads).
func (s *Store) CheckWrite() error {
	if p := s.globalGate.Load(); p != nil {
		if err := (*p)(); err != nil {
			return err
		}
	}
	if p := s.upgradeGateErr.Load(); p != nil {
		return *p
	}
	if p := s.writeGateErr.Load(); p != nil {
		return *p
	}
	return nil
}

// moduleInfoOf is the compiler's view of a registered module, built the
// same way for the live catalog and for ValidateExternalModules.
func moduleInfoOf(m handler.Module) types.ModuleInfo {
	return types.ModuleInfo{
		Name:          m.Name,
		Canonical:     m.Canonical,
		CanonicalOnly: m.CanonicalOnly,
		Reserved:      m.Reserved,
		NoCopy:        m.NoCopy,
	}
}

// NewStore constructs a Store from cfg. The async drainer is
// built and started here — it lives until Close.
func NewStore(cfg StoreConfig) *Store {
	s := &Store{
		gaps:                 NewGapSet(),
		cs:                   cfg.Space,
		db:                   cfg.DB,
		signKey:              cfg.SignKey,
		alloc:                cfg.Alloc,
		spaceId:              cfg.SpaceId,
		engine:               subscribe.New(cfg.SpaceId),
		changeSubs:           fanout.New[ObjectChange](),
		rowEvents:            fanout.New[RowEvent](),
		indexBuilds:          fanout.New[IndexBuild](),
		disableHistory:       cfg.DisableHistory,
		accountScopedUpgrade: cfg.AccountScopedUpgrade,
		sweeper:              cfg.Sweeper,
		onTreeTerminal:       cfg.OnTreeTerminal,
	}
	if len(cfg.DatasetVersions) > 0 {
		s.datasetVersions = maps.Clone(cfg.DatasetVersions)
	}
	s.spaceIndexObjId = s.deriveSpaceIndexId()
	s.bundleIndexId = cfg.BundleIndexId
	if s.bundleIndexId == "" {
		s.bundleIndexId = s.spaceIndexObjId
	}
	if len(cfg.SelectiveTypes) > 0 {
		s.selective = make(map[string]struct{}, len(cfg.SelectiveTypes))
		for _, t := range cfg.SelectiveTypes {
			s.selective[t] = struct{}{}
		}
	}
	dv := maps.Clone(builtinDataVersions)
	owners := make(map[string]string)
	for _, t := range cfg.ExtTypes {
		for _, d := range t.Datasets {
			dv[d.Name] = d.DataVersion
			owners[d.Name] = t.Id
		}
	}
	// System datasets get a stamp but no owner: DatasetOwners stays
	// false, so the type-membership check is a no-op for them.
	for _, sd := range cfg.SystemDatasets {
		dv[sd.Reg.Name] = sd.DataVersion
		s.systemRegs = append(s.systemRegs, sd.Reg)
	}
	// Modules: the canonical collections register statically on every
	// controller (so inbound changes apply without the declaring type's
	// definitions), with the module's DataVersion; namespaced instances
	// come from the catalog. The owner set of a canonical collection is
	// catalog state, so it is absent from `owners` here.
	s.modules = make(map[string]handler.Module, len(cfg.Modules))
	s.canonicalModule = make(map[string]string, len(cfg.Modules))
	infos := make([]types.ModuleInfo, 0, len(cfg.Modules))
	for _, m := range cfg.Modules {
		s.modules[m.Name] = m
		infos = append(infos, moduleInfoOf(m))
		if m.Reserved {
			s.reservedModules = append(s.reservedModules, m.Name)
		}
		if m.Canonical != "" {
			reg, err := moduleReg(m, handler.ModuleInstance{Collection: m.Canonical, Canonical: true})
			if err != nil {
				// ValidateExternalModules probes the same construction;
				// a failure here is a programming error, not a runtime
				// condition — refuse the module rather than a half set.
				storeLog.Error("module: canonical registration failed", zap.String("module", m.Name), zap.Error(err))
				continue
			}
			s.canonicalRegs = append(s.canonicalRegs, reg)
			s.canonicalModule[m.Canonical] = m.Name
			dv[m.Canonical] = m.DataVersion
			if reg.ReadTracking != nil {
				s.modulesTracked = true
			}
		}
		if !m.CanonicalOnly {
			probe := m.New(handler.ModuleInstance{TypeId: "probe", Key: "probe", Collection: "probe_probe"})
			if probe.ReadTracking != nil {
				s.modulesTracked = true
			}
		}
	}
	s.moduleInfos = types.NewModules(infos...)
	// Static parts: a registered type's module datasets are ownership
	// (canonical) or registrations (namespaced), settled once here — the
	// same footing a runtime declaration reaches through the catalog.
	// ValidateExternalModules has already refused what cannot resolve.
	s.staticCanonicalOwners = map[string]map[string]struct{}{}
	s.staticModuleOwners = map[string]map[string]struct{}{}
	s.staticInstanceModule = map[string]string{}
	own := func(set map[string]map[string]struct{}, key, typeId string) {
		m := set[key]
		if m == nil {
			m = map[string]struct{}{}
			set[key] = m
		}
		m[typeId] = struct{}{}
	}
	for _, t := range cfg.ExtTypes {
		mods, err := staticModuleDatasets(t, s.moduleInfos)
		if err != nil {
			storeLog.Error("static parts: module datasets", zap.String("typeId", t.Id), zap.Error(err))
			continue
		}
		for _, md := range mods {
			own(s.staticModuleOwners, md.module, t.Id)
			if md.canonical {
				own(s.staticCanonicalOwners, md.collection, t.Id)
				continue
			}
			m := s.modules[md.module]
			reg, err := moduleReg(m, handler.ModuleInstance{TypeId: t.Id, Key: md.key, Collection: md.collection})
			if err != nil {
				storeLog.Error("static parts: instance registration failed",
					zap.String("typeId", t.Id), zap.String("collection", md.collection), zap.Error(err))
				continue
			}
			// No SchemaRev: a static instance never rotates, so no
			// controller is ever stale against it.
			s.staticInstanceRegs = append(s.staticInstanceRegs, reg)
			s.staticInstanceModule[md.collection] = md.module
			dv[md.collection] = m.DataVersion
			owners[md.collection] = t.Id
			if reg.ReadTracking != nil {
				s.modulesTracked = true
			}
		}
	}
	extCollections := withBuiltInCollections(cfg.ExtCollections)
	s.reg = types.NewLiveRegistry(cfg.DB, buildStaticSchema(cfg.ExtTypes, extCollections, cfg.Modules))
	s.extTypes = cfg.ExtTypes
	s.extCollections = extCollections
	s.dataVersions = dv
	s.datasetOwners = owners
	s.staticSchemaHandlers = make(map[string]*crdt.SchemaHandler)
	for _, t := range cfg.ExtTypes {
		for _, d := range t.Datasets {
			if d.Handler != nil {
				continue
			}
			if sh, err := crdt.NewSchemaHandler(datasetSchema(d)); err == nil {
				s.staticSchemaHandlers[d.Name] = sh
			}
		}
	}
	s.catalog = newRuntimeCatalog()
	s.initCatalog(context.Background())
	s.applySeqs = crdt.NewApplySeqAllocator(s.seedApplySeq)
	if s.signKey != nil {
		s.selfIdentity = s.signKey.GetPublic().Account()
	}
	s.readTracking = buildReadTracking(s.extTypes, s.systemRegs, slices.Concat(s.canonicalRegs, s.staticInstanceRegs))
	if len(s.readTracking) > 0 || s.modulesTracked {
		s.readState = readstate.New(s.db, s.spaceId, s.applySeqs.Next, s.readResolver(), s.readLoader())
		// Eager: the open takes any-store's write lock, and every
		// later engine call runs inside a write tx or next to one.
		// The constructor runs outside any tx, before the store is
		// published. A failure stays with the engine: every engine
		// call returns it, and inbound changes to read-tracked
		// datasets fail to apply rather than applying untracked.
		if err := s.readState.Open(context.Background()); err != nil {
			storeLog.Error("read state: open", zap.String("spaceId", s.spaceId), zap.Error(err))
		}
		if needsReadMaterializer(s.readTracking) {
			s.readMat = newReadMaterializer(s)
		}
	}
	if err := s.markSnapshotRows(context.Background()); err != nil {
		storeLog.Warn("mark rows of trees with snapshots", zap.String("spaceId", s.spaceId), zap.Error(err))
	}
	s.cache = ocache2.New(s.load, ocache2.Options{TTL: objectCacheTTL, GCPeriod: objectCacheGC})
	s.readers = ocache2.New(s.openReader, ocache2.Options{TTL: objectCacheTTL, GCPeriod: objectCacheGC})
	s.passCond = sync.NewCond(&s.passStateMu)
	s.loadDefinitionRebuilds(context.Background())
	s.initCollectionParents(context.Background())
	s.drainer = newDrainer(s)
	s.drainer.Run()
	return s
}

// Close shuts down per-Store background workers (release loop, drainer,
// dispatcher) and tears down the object cache (which closes every
// resident Object). Safe to call multiple times.
func (s *Store) Close() error {
	s.closed.Store(true)
	s.stopRelease()
	s.stopSweep()
	s.stopIndexSync()
	if s.readMat != nil {
		s.readMat.close()
	}
	if s.readState != nil {
		s.readState.Close()
	}
	derr := s.drainer.Close()
	if s.cache != nil {
		s.closeCache()
	}
	s.closeReaders()
	s.closeCollectionPasses()
	s.reg.UnfreezeAll()
	if s.engine != nil {
		_ = s.engine.Close()
	}
	return derr
}

func (s *Store) closeCache() {
	slow := time.AfterFunc(10*time.Second, func() {
		storeLog.Warn("close: objects still closing", zap.String("spaceId", s.spaceId))
	})
	defer slow.Stop()
	if err := s.cache.Close(context.Background()); err != nil {
		storeLog.Warn("close: objects failed to close", zap.String("spaceId", s.spaceId), zap.Error(err))
	}
}

// Closed reports that Close has started.
func (s *Store) Closed() bool { return s.closed.Load() }

// SubEngine returns the per-space live-query engine. Used by the
// space layer to back Query.Subscribe.
func (s *Store) SubEngine() *subscribe.Engine { return s.engine }

// SetPurgeHook registers fn to run for every purged object, after the
// purge transaction committed and before the object's per-object
// collections drop — the one point where a layer above the store can
// still read a purged object's rows to clear its own derived state
// (the files index). Best-effort like the rest of the purge tail; fn
// must not load objects. Called once from the space service.
func (s *Store) SetPurgeHook(fn func(ctx context.Context, objectId string)) {
	s.purgeHook = fn
}

// NamedSchema pairs a dataset name with its declared schema. Returned by
// Schemas for consumer discovery.
type NamedSchema struct {
	Name   string
	Schema schema.Dataset
	// Owners are the types that declare the dataset: one for a
	// registered or namespaced dataset, every type declaring it for a
	// module's canonical collection; empty for space-level built-ins.
	// External indexers key their gating on it.
	Owners []string
	// Module is the serving module (records for the generic kind);
	// empty for built-ins and registered-type datasets.
	Module string
	// Shared marks a shared dataset: every object's records in one
	// collection per space.
	Shared bool
	// Indexes are the dataset's valid declared indexes.
	Indexes []schema.Index
}

// Schemas returns the declared schema of every dataset this store hosts —
// the same schemas its controllers enforce. Used by the space layer to
// expose dataset discovery to consumers.
func (s *Store) Schemas() []NamedSchema {
	out := []NamedSchema{
		{Name: properties.Dataset, Schema: objectsDatasetSchema()},
		{Name: typetype.DatasetPropertyDefs, Schema: schema.Dataset{Dynamic: true}},
		{Name: typetype.ShortIdsDataset, Schema: schema.Dataset{Dynamic: true}},
		{Name: typetype.DatasetDefs, Schema: schema.Dataset{Dynamic: true}},
	}
	for _, h := range s.systemRegs {
		out = append(out, NamedSchema{Name: h.Name, Schema: h.Schema})
	}
	for _, t := range s.extTypes {
		for _, d := range t.Datasets {
			out = append(out, NamedSchema{Name: d.Name, Schema: datasetSchema(d), Owners: []string{t.Id}})
		}
	}
	snap := s.catalog.snapshot()
	for _, reg := range s.canonicalRegs {
		out = append(out, NamedSchema{
			Name: reg.Name, Schema: reg.Schema,
			Owners: sortedOwners(snap.canonicalOwners[reg.Name]),
			Module: s.canonicalModule[reg.Name],
		})
	}
	for _, reg := range s.staticInstanceRegs {
		out = append(out, NamedSchema{
			Name: reg.Name, Schema: reg.Schema,
			Owners: []string{s.datasetOwners[reg.Name]},
			Module: s.staticInstanceModule[reg.Name],
		})
	}
	for _, name := range sortedCatalogNames(snap) {
		ds := snap.byName[name]
		ns := NamedSchema{Name: ds.Name, Schema: snap.regs[name].Schema, Owners: []string{ds.TypeId}, Module: ds.Module, Shared: ds.Shared}
		for _, idx := range ds.Indexes {
			if !idx.Invalid {
				ns.Indexes = append(ns.Indexes, idx.Index)
			}
		}
		out = append(out, ns)
	}
	return out
}

// SystemSchemas returns the declared schema of this store's system
// datasets only (the tech space's spaces/profile/devices/…).
func (s *Store) SystemSchemas() []NamedSchema {
	out := make([]NamedSchema, 0, len(s.systemRegs))
	for _, h := range s.systemRegs {
		out = append(out, NamedSchema{Name: h.Name, Schema: h.Schema})
	}
	return out
}

// datasetSchema resolves an external dataset's declared schema, applying
// the backward-compatible default: a zero Schema (no Fields, not Dynamic)
// is treated as a Dynamic synced keyspace — the pre-schema behavior — so
// handlers that predate Dataset.Schema keep registering unchanged.
func datasetSchema(d handler.Dataset) schema.Dataset {
	if len(d.Schema.Fields) == 0 && !d.Schema.Dynamic {
		return schema.Dataset{Dynamic: true}
	}
	return d.Schema.Normalized()
}

// DatasetDefs returns the compiled dataset definitions of one type
// object (deterministic fold of its `datasets` records), every part's
// datasets flattened.
func (s *Store) DatasetDefs(ctx context.Context, typeId string) ([]types.CompiledDataset, error) {
	ct, err := s.TypeParts(ctx, typeId)
	if err != nil || ct == nil {
		return nil, err
	}
	return ct.Datasets, nil
}

// TypeParts returns the compiled parts of one type object with their
// datasets. Nil when the type declares nothing. A type that is being
// rebuilt answers with the parts it held before the rebuild.
func (s *Store) TypeParts(ctx context.Context, typeId string) (*types.CompiledType, error) {
	if parts, frozen := s.frozenPartsOf(typeId); frozen {
		return parts, nil
	}
	ct, err := types.CompileTypeParts(ctx, s.db, typeId, s.moduleInfos)
	// A rebuild that froze the type during the compile may have wiped what it read.
	if parts, frozen := s.frozenPartsOf(typeId); frozen {
		return parts, nil
	}
	return ct, err
}

// Modules returns the compile-time module catalog (records included).
// Nil-safe: a nil store carries the built-in records module only.
func (s *Store) Modules() types.Modules {
	if s == nil || s.moduleInfos == nil {
		return types.NewModules()
	}
	return s.moduleInfos
}

// DatasetHeadIds lists the live head ids declaring key on the type
// object, duplicates included. See types.DatasetHeadIds.
func (s *Store) DatasetHeadIds(ctx context.Context, typeId, key string) ([]string, error) {
	return types.DatasetHeadIds(ctx, s.db, typeId, key)
}

// PartIds lists the live part ids declaring key on the type object,
// duplicates included. See types.PartIds.
func (s *Store) PartIds(ctx context.Context, typeId, key string) ([]string, error) {
	return types.PartIds(ctx, s.db, typeId, key)
}

// DatasetHeadKey resolves a live head's dataset key by record id.
// See types.DatasetHeadKey.
func (s *Store) DatasetHeadKey(ctx context.Context, typeId, defId string) (string, error) {
	return types.DatasetHeadKey(ctx, s.db, typeId, defId)
}

// NotifyDrainer is the public hook used by callers (e.g. the
// space service on first-touch) to trigger an asynchronous Drain
// pass. The afterApply path notifies internally; this is for
// out-of-band wakeups.
func (s *Store) NotifyDrainer(pair types.DataVersionPair) {
	s.drainer.Notify(pair)
}

// Registry returns the per-space LiveRegistry — read-only lookups
// for property kinds, known shortIds, and latest shortIds. Used by
// the writer-side stamping path and the apply-time gate.
func (s *Store) Registry() *types.LiveRegistry { return s.reg }

// ExternalTypes returns the caller-supplied type catalog passed at
// construction time (config.Config.Types). Read-only — the slice is
// shared, callers must not mutate. Surfaced for the public
// space.Types() API to enumerate registered catalog entries
// alongside user-created types.
func (s *Store) ExternalTypes() []handler.Type { return s.extTypes }

// ExternalCollections returns the caller-registered collections
// (config.Config.Collections).
func (s *Store) ExternalCollections() []handler.Collection { return s.extCollections }

// SpaceId returns the id of the space this store serves.
func (s *Store) SpaceId() string { return s.spaceId }

// DatasetOwners returns the types that own a dataset — one for a
// registered-type or namespaced dataset, the current declaring set for
// a module's canonical collection (possibly empty: nothing declares it
// yet) — and false for built-in / unknown datasets. Used by the write
// path to enforce that an object implements an owner before writing
// into the dataset.
func (s *Store) DatasetOwners(dataset string) ([]string, bool) {
	if owner, ok := s.datasetOwners[dataset]; ok {
		return []string{owner}, true
	}
	if _, canonical := s.canonicalModule[dataset]; canonical {
		return sortedOwners(s.catalog.snapshot().canonicalOwners[dataset]), true
	}
	if ds, ok := s.catalog.lookup(dataset); ok {
		return []string{ds.TypeId}, true
	}
	return nil, false
}

// objectsHandler is the objects-row handler: kinds off the registry,
// module namespaces off the catalog's owner sets, and the reserved
// carrier rule off the same sets.
// objectId's controller reads the definitions objectId holds from its
// collections.
func (s *Store) objectsHandler(objectId string) *properties.SystemPropertiesHandler {
	h := properties.NewWithGrants(s.reg.Own(objectId), s.ModuleGrants)
	h.ReservedCarrier = s.ReservedCarrier
	h.Classify = s.Classify
	h.SpaceIndexId = s.spaceIndexObjId
	h.ParentCollection = s.CollectionParent
	h.ValidateParent = s.validateCollectionParent
	return h
}

type parentValidatorHolder struct {
	fn func(ctx context.Context, selfId, parentId string) error
}

// SetParentValidator registers the local-write validator for non-empty collection.parentId values.
func (s *Store) SetParentValidator(fn func(ctx context.Context, selfId, parentId string) error) {
	if s == nil {
		return
	}
	s.parentValidator.Store(parentValidatorHolder{fn: fn})
}

func (s *Store) validateCollectionParent(ctx context.Context, selfId, parentId string) error {
	if s == nil {
		return nil
	}
	if h, ok := s.parentValidator.Load().(parentValidatorHolder); ok && h.fn != nil {
		return h.fn(ctx, selfId, parentId)
	}
	return nil
}

// deriveSpaceIndexId is the space's derived spaceIndex object id, a
// pure function of the space id: the root seedSpaceIndexOnCreate
// derives. Empty when the derivation fails.
func (s *Store) deriveSpaceIndexId() string {
	id, err := s.DeriveId(context.Background(), DeriveOpts{ChangePayload: []byte(spaceindex.WellKnownDeriveSeed)})
	if err != nil {
		return ""
	}
	return id
}

// ReservedCarrier reports whether typeId is a user type declaring a
// dataset of a reserved module (handler.Module.Reserved): the
// consumer's own install root, carried by nothing else. Registered
// types with a static declaration of the module are not carriers —
// the static part is the consumer's compiled-in choice to make the
// module attachable. The properties handler consults it on the local
// write pre-flight.
func (s *Store) ReservedCarrier(typeId string) bool {
	if s == nil || len(s.reservedModules) == 0 {
		return false
	}
	snap := s.catalog.snapshot()
	for _, module := range s.reservedModules {
		if _, static := s.staticModuleOwners[module][typeId]; static {
			continue
		}
		if _, ok := snap.moduleOwners[module][typeId]; ok {
			return true
		}
	}
	return false
}

// ModuleGrants returns the module namespaces an object carrying
// `members` may hold on its objects row: every module one of the
// member types declares a dataset of. The properties handler consults
// it on the local write pre-flight.
func (s *Store) ModuleGrants(members map[string]struct{}) []string {
	snap := s.catalog.snapshot()
	var out []string
	for module, owners := range snap.moduleOwners {
		for t := range members {
			if _, ok := owners[t]; ok {
				out = append(out, module)
				break
			}
		}
	}
	slices.Sort(out)
	return out
}

// counterNamespace is the objects-row namespace a tracked dataset's
// read counters land in: the owning type for a registered-type dataset,
// the module name for a module collection (canonical or namespaced).
func (s *Store) counterNamespace(dataset string) string {
	if module, ok := s.staticInstanceModule[dataset]; ok {
		return module
	}
	if owner, ok := s.datasetOwners[dataset]; ok {
		return owner
	}
	if module, ok := s.canonicalModule[dataset]; ok {
		return module
	}
	return s.catalog.snapshot().moduleOf[dataset]
}

// ObjectMembers is what an object is: its one type (`any.type` — the
// marker on a definition object, empty when it has none) and the
// collections it belongs to (`any.collections`), read from the shared
// per-space `objects` row. A missing row reads as nothing at all.
type ObjectMembers struct {
	Type              string
	Collections       []string
	DirectCollections []string
}

// ObjectMembers reads the object's membership off its row.
func (s *Store) ObjectMembers(ctx context.Context, objectId string) (ObjectMembers, error) {
	coll, err := s.SharedObjects(ctx)
	if err != nil {
		return ObjectMembers{}, err
	}
	doc, err := coll.FindId(ctx, objectId)
	if err != nil {
		if errors.Is(err, anystore.ErrDocNotFound) {
			return ObjectMembers{}, nil
		}
		return ObjectMembers{}, err
	}
	return ObjectMembersOfRow(doc.Value()), nil
}

// ObjectMembersOfRow decodes the membership fields of an objects row.
func ObjectMembersOfRow(v *anyenc.Value) ObjectMembers {
	if v == nil {
		return ObjectMembers{}
	}
	m := ObjectMembers{Type: v.GetString(anytype.TypeId, anytype.FieldType)}
	arr := v.GetArray(anytype.TypeId, anytype.FieldCollections)
	if len(arr) > 0 {
		m.Collections = make([]string, 0, len(arr))
		for _, e := range arr {
			m.Collections = append(m.Collections, string(e.GetStringBytes()))
		}
	}
	if dval := v.Get(anytype.TypeId, anytype.FieldDirectCollections); dval != nil {
		darr, _ := dval.Array()
		if len(darr) > 0 {
			m.DirectCollections = make([]string, 0, len(darr))
			for _, e := range darr {
				m.DirectCollections = append(m.DirectCollections, string(e.GetStringBytes()))
			}
		}
	} else {
		m.DirectCollections = m.Collections
	}
	return m
}

// Classify reports what a definition id names on this device: a type
// (registered, reserved, or a live `__type__` row), a collection
// (registered or a live `__collection__` row), or unknown (nothing
// resolvable here — a definition that has not synced yet, or no
// definition at all). The properties handler consults it on the local
// write pre-flight so a known id lands only in its own slot.
func (s *Store) Classify(ctx context.Context, id string) (properties.OwnerKind, error) {
	if id == "" {
		return properties.OwnerUnknown, nil
	}
	if _, reserved := ReservedTypeIds[id]; reserved {
		return properties.OwnerType, nil
	}
	for _, t := range s.extTypes {
		if t.Id == id {
			return properties.OwnerType, nil
		}
	}
	for _, c := range s.extCollections {
		if c.Id == id {
			return properties.OwnerCollection, nil
		}
	}
	coll, err := s.SharedObjects(ctx)
	if err != nil {
		return properties.OwnerUnknown, err
	}
	doc, err := coll.FindId(ctx, id)
	if err != nil {
		if errors.Is(err, anystore.ErrDocNotFound) {
			return properties.OwnerUnknown, nil
		}
		return properties.OwnerUnknown, err
	}
	v := doc.Value()
	if v == nil || v.Get(crdt.DeletedAtField) != nil {
		return properties.OwnerUnknown, nil
	}
	switch v.GetString(anytype.TypeId, anytype.FieldType) {
	case typetype.MetaTypeMarker:
		return properties.OwnerType, nil
	case collectiontype.MetaMarker:
		return properties.OwnerCollection, nil
	}
	return properties.OwnerUnknown, nil
}

// RegularObjectCount returns the count of rows in the per-space
// `objects` collection — one row per user-visible regular object.
// Used by the sync-status rollup as the Total denominator.
//
// Returns 0 if the collection hasn't been opened yet (cold start
// before any object lives in this space) or on read error — both
// produce the right rollup result (Synced/0 = trivially Synced).
func (s *Store) RegularObjectCount(ctx context.Context) int {
	coll, err := s.SharedObjects(ctx)
	if err != nil {
		return 0
	}
	n, err := coll.Count(ctx)
	if err != nil {
		return 0
	}
	return n
}

// OpenObjectCollection opens the per-object any-store collection
// `{objectId}/{dataset}` without binding the any-sync tree. Read-only
// callers (Properties.Get, queries against per-object datasets, type
// `defs` reads, etc.) take this route to skip BuildSyncTree +
// ColdRestore — the persisted any-store state is already what they
// want.
//
// Open-only: returns anystore.ErrCollectionNotFound if the writer
// hasn't initialised the dataset yet. Callers should treat that as
// "no records" — equivalent to an empty controller.
//
// Ownership note: handles opened through here bypass the controller's
// eviction-time release (Controller.CloseOwnedCollections) — they stay
// in any-store's registry until process exit. Today's callers are the
// types registry reads (`<typeId>_propertyDefs` / `<typeId>_shortIds`
// via spaceimpl/types.go) and the tech-space accountvalues dataset —
// bounded O(types + tech-space objects), deliberately out of scope for
// the per-object eviction fix. Don't route per-object DATA datasets
// through here; those belong to the object's controller.
func (s *Store) OpenObjectCollection(ctx context.Context, objectId, dataset string) (anystore.Collection, error) {
	if objectId == "" {
		return nil, errors.New("spaceobjects: OpenObjectCollection: objectId required")
	}
	if dataset == "" {
		return nil, errors.New("spaceobjects: OpenObjectCollection: dataset required")
	}
	return s.db.OpenCollection(ctx, objectId+"_"+dataset)
}

// ReadObjectCollection is crdt.ReadCollection over OpenObjectCollection.
func (s *Store) ReadObjectCollection(ctx context.Context, objectId, dataset string, read func(anystore.Collection) error) (found bool, err error) {
	return crdt.ReadCollection(ctx, s.db, objectId+"_"+dataset, read)
}

// keyedCollection returns the per-space collection of a shared dataset
// — `<spaceId>_<dataset>` — opening it on first call. Every object's
// records of the dataset live there, under `<objectId>/<recordId>`;
// the controllers ensure its indexes.
func (s *Store) keyedCollection(ctx context.Context, dataset string) (anystore.Collection, error) {
	s.mu.Lock()
	if coll, ok := s.keyedColls[dataset]; ok {
		s.mu.Unlock()
		return coll, nil
	}
	s.mu.Unlock()
	if s.closed.Load() {
		return nil, ErrStoreClosed
	}
	collName := s.spaceId + "_" + dataset
	coll, err := s.db.Collection(ctx, collName)
	if err != nil {
		return nil, fmt.Errorf("spaceobjects: open %s: %w", collName, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if existing, ok := s.keyedColls[dataset]; ok {
		return existing, nil
	}
	if s.keyedColls == nil {
		s.keyedColls = make(map[string]anystore.Collection)
	}
	s.keyedColls[dataset] = coll
	return coll, nil
}

// SharedObjects returns the per-space `objects` collection, opening
// it on first call. Callers can hit it directly for cross-object
// queries (find all rows where any.name = X, etc.). First open also
// installs the standing read-side indexes.
func (s *Store) SharedObjects(ctx context.Context) (anystore.Collection, error) {
	s.mu.Lock()
	if s.sharedColl != nil {
		coll := s.sharedColl
		s.mu.Unlock()
		return coll, nil
	}
	s.mu.Unlock()
	if s.closed.Load() {
		return nil, ErrStoreClosed
	}
	collName := s.spaceId + "_" + SpaceObjectsCollection
	coll, err := s.db.Collection(ctx, collName)
	if err != nil {
		return nil, fmt.Errorf("spaceobjects: open %s: %w", collName, err)
	}
	// Indexes on the membership fields, under explicit names so a
	// changed definition never collides with an index an earlier build
	// left under the auto name (any-store refuses a same-name index
	// with a different definition). `any.type` is dense: every object
	// carries a type (or a marker), and a dense index also serves sorts
	// and absence checks — it backs the marker scans (Types().List →
	// `any.type == "__type__"`, the catalog) and member queries by
	// type. `any.collections` is sparse: only rows filed under
	// something contribute entries, one per element. EnsureIndex is
	// idempotent — safe to call on every fresh open. Indexes earlier
	// builds created under the auto names are dropped best-effort.
	for _, stale := range []string{"any.types", anytype.TypeId + "." + anytype.FieldType} {
		_ = coll.DropIndex(ctx, stale)
	}
	if err := coll.EnsureIndex(ctx, anystore.IndexInfo{
		Name:   "idx_any_type",
		Fields: []string{anytype.TypeId + "." + anytype.FieldType},
	}); err != nil {
		return nil, fmt.Errorf("spaceobjects: ensure any.type index: %w", err)
	}
	if err := coll.EnsureIndex(ctx, anystore.IndexInfo{
		Name:   "idx_any_collections",
		Fields: []string{anytype.TypeId + "." + anytype.FieldCollections},
		Sparse: true,
	}); err != nil {
		return nil, fmt.Errorf("spaceobjects: ensure any.collections index: %w", err)
	}
	// Dense ascending index on the derived `modifiedAt` stamp — the
	// recency ordering (`sort: ["-modifiedAt"]`) is the default object-
	// list sort for clients, which would otherwise scan the whole
	// collection per query. Dense, not sparse: a sort index
	// must cover every row.
	if err := coll.EnsureIndex(ctx, anystore.IndexInfo{
		Fields: []string{"modifiedAt"},
	}); err != nil {
		return nil, fmt.Errorf("spaceobjects: ensure modifiedAt index: %w", err)
	}
	s.mu.Lock()
	if s.sharedColl == nil {
		s.sharedColl = coll
	} else {
		coll = s.sharedColl
	}
	s.mu.Unlock()
	return coll, nil
}

// DataVersion looks up the DataVersion stamp for a known dataset.
// Used by space.Modify to populate crdt.Change.DataVersion. The
// map is the union of the built-ins and any external Registrations
// supplied at construction time.
func (s *Store) DataVersion(dataset string) (string, error) {
	v, ok := s.dataVersions[dataset]
	if !ok {
		return "", fmt.Errorf("%w: %q", ErrUnknownDataset, dataset)
	}
	return v, nil
}

// DataVersionForChange resolves the DataVersion a synced change
// carries: a pair for every definition a peer must hold to apply it as
// this replica does. A shortId is unordered, so the latest one says
// nothing about a definition another device added concurrently; each
// definition written is named on its own.
//
//   - objects: per owner written, its latest shortId and the shortId of
//     the change that created each property written. extraOwners adds
//     the latest of owners the change names without writing under them.
//   - runtime dataset: the dataset's shortIds (CompiledDataset.ShortIds),
//     the declaring type's latest, and those of every field written.
//   - any other dataset: its static DataVersion.
func (s *Store) DataVersionForChange(ctx context.Context, ch *crdt.Change, extraOwners ...string) (string, error) {
	if ch.Dataset == properties.Dataset {
		return s.objectsDataVersion(ctx, ch, extraOwners)
	}
	if v, ok := s.dataVersions[ch.Dataset]; ok {
		return v, nil
	}
	ds, ok := s.catalog.lookup(ch.Dataset)
	if !ok {
		return "", fmt.Errorf("%w: %q", ErrUnknownDataset, ch.Dataset)
	}
	latest, err := s.reg.LatestShortId(ctx, ds.TypeId)
	if err != nil {
		return "", err
	}
	pairs := make([]types.DataVersionPair, 0, 1+len(ds.ShortIds))
	pairs = append(pairs, types.DataVersionPair{TypeId: ds.TypeId, ShortId: latest})
	for _, id := range ds.ShortIds {
		pairs = append(pairs, types.DataVersionPair{TypeId: ds.TypeId, ShortId: id})
	}
	if len(ds.FieldShortIds) > 0 {
		var seenBuf [8]string
		seen := seenBuf[:0]
		for i := range ch.Records {
			eachWrittenPath(ch.Records[i].Ops, func(field, _ string) {
				if slices.Contains(seen, field) {
					return
				}
				seen = append(seen, field)
				for _, id := range ds.FieldShortIds[field] {
					pairs = append(pairs, types.DataVersionPair{TypeId: ds.TypeId, ShortId: id})
				}
			})
		}
	}
	return types.EncodeDataVersion(pairs), nil
}

func (s *Store) objectsDataVersion(ctx context.Context, ch *crdt.Change, extraOwners []string) (string, error) {
	type ownerProps struct {
		id    string
		props []string
	}
	owners := make([]ownerProps, 0, len(extraOwners)+1)
	add := func(owner, prop string) {
		if owner == "" {
			return
		}
		i := slices.IndexFunc(owners, func(o ownerProps) bool { return o.id == owner })
		if i < 0 {
			i = len(owners)
			owners = append(owners, ownerProps{id: owner})
		}
		if prop != "" && !slices.Contains(owners[i].props, prop) {
			owners[i].props = append(owners[i].props, prop)
		}
	}
	for _, owner := range extraOwners {
		add(owner, "")
	}
	for i := range ch.Records {
		eachWrittenPath(ch.Records[i].Ops, add)
	}
	pairs := make([]types.DataVersionPair, 0, 2*len(owners))
	for _, o := range owners {
		ids, err := s.reg.WriteShortIds(ctx, o.id, o.props)
		if err != nil {
			return "", err
		}
		for _, id := range ids {
			pairs = append(pairs, types.DataVersionPair{TypeId: o.id, ShortId: id})
		}
	}
	return types.EncodeDataVersion(pairs), nil
}

// RuntimeDataset resolves a runtime dataset's compiled declaration by
// collection name — one atomic snapshot load.
func (s *Store) RuntimeDataset(dataset string) (types.CompiledDataset, bool) {
	return s.catalog.lookup(dataset)
}

// IsKeyedDataset reports whether dataset is a shared dataset: its
// records from every object live in one per-space collection under
// `<objectId>/<recordId>`, so a read for one object bounds the
// collection with crdt.KeyedRows.
func (s *Store) IsKeyedDataset(dataset string) bool {
	if s == nil {
		return false
	}
	ds, ok := s.catalog.lookup(dataset)
	return ok && ds.Shared
}

// DatasetDecl resolves any known dataset's schema declaration:
// config-registered datasets first, then the runtime catalog. Built-ins
// are absent on purpose (their declarations are SDK-internal).
func (s *Store) DatasetDecl(dataset string) (schema.Dataset, bool) {
	for _, t := range s.extTypes {
		for _, d := range t.Datasets {
			if d.Name == dataset {
				return datasetSchema(d), true
			}
		}
	}
	if ds, ok := s.catalog.lookup(dataset); ok {
		return ds.Schema, true
	}
	return schema.Dataset{}, false
}

// SelfIdentity returns this replica's account identity (empty when the
// store has no signing key — raw/test mode).
func (s *Store) SelfIdentity() string { return s.selfIdentity }

// EnsureDatasetRegistered makes sure the RESIDENT controller for
// objectId (if any) carries the dataset's CURRENT registration. A
// controller built before a runtime dataset was defined lacks its
// handler; one built before a field was added/removed carries a stale
// SchemaRev. Both fix by eviction — the next Get rebuilds through
// buildRegs, which reads the current catalog snapshot. Lazy and
// demand-driven: cost lands only on the first touch per object, never
// as a fleet-wide sweep on schema apply.
func (s *Store) EnsureDatasetRegistered(ctx context.Context, objectId, dataset string) {
	if !s.runtimeDataset(dataset) {
		return
	}
	obj, err := s.resident(ctx, objectId)
	if err != nil || obj == nil {
		return // not resident: the next load registers it naturally
	}
	if obj.Controller() == nil || s.registrationCurrent(obj.Controller(), dataset) {
		return
	}
	s.Drop(objectId)
}

// GetCurrent is Get for a write to dataset. An object's controller is
// built before its load replays the tree, so a load that applies a
// definition of the dataset leaves it out of date: such an object is
// loaded again, once.
func (s *Store) GetCurrent(ctx context.Context, objectId, dataset string) (*object.Object, error) {
	obj, err := s.Get(ctx, objectId)
	if err != nil || obj.Controller() == nil || s.registrationCurrent(obj.Controller(), dataset) {
		return obj, err
	}
	_ = s.cache.RemoveSame(context.Background(), objectId, obj)
	return s.Get(ctx, objectId)
}

// DatasetRegistered reports whether the dataset is currently known to
// any registration source (static catalog or runtime snapshot).
func (s *Store) DatasetRegistered(dataset string) bool {
	if _, static := s.dataVersions[dataset]; static {
		return true
	}
	_, known := s.catalog.lookup(dataset)
	return known
}

// controllerStaleFor reports whether ctrl's registration for dataset is
// missing, out of rev against the current catalog snapshot, or carries
// a runtime dataset the catalog no longer knows (removed definition —
// residents must stop applying what fresh controllers park, or
// replicas diverge).
func (s *Store) controllerStaleFor(ctrl *crdt.Controller, dataset string) bool {
	if ctrl == nil {
		return false
	}
	if !ctrl.HasDataset(dataset) {
		return true
	}
	rev := ctrl.DatasetSchemaRev(dataset)
	snap := s.catalog.snapshot()
	if ds, ok := snap.byName[dataset]; ok {
		if rev != ds.SchemaRev {
			return true
		}
		if reg, rok := snap.regs[dataset]; rok {
			return ctrl.DatasetVersion(dataset) != crdt.NormalizedVersion(reg.Version)
		}
		return false
	}
	// Rev-tracked (runtime-registered) but absent from the catalog:
	// the definition was removed since this controller was built.
	return rev != ""
}

// Allocator returns the shared per-space VersionAllocator. Exposed so
// the space-level service can reuse it for restore-time bumping.
func (s *Store) Allocator() *object.VersionAllocator { return s.alloc }

// Drop evicts the cached *object.Object for objectId, and its reader. Used after
// any-sync DeleteTree fires (so a subsequent Get rebuilds or fails
// with the appropriate any-sync deletion error) and by the
// cold-restore catch-up pass to release Objects ASAP.
//
// Does NOT touch the any-store collections — record rows persist
// until a separate cleanup pass. v1: leave them; queries skip
// tombstones, and a deleted object's id is content-addressable so
// it never reuses.
func (s *Store) Drop(objectId string) {
	_, _, _ = s.cache.Section(context.Background(), objectId, ocache2.Exclusive, nil)
	_ = s.dropReader(context.Background(), objectId)
}

// PutTreeFromPayload binds a tree delivered by a remote peer.
// Used by the SpaceRegistry's PutTree route — any-sync's space-sync
// delivers a TreeStorageCreatePayload for a tree we don't have
// locally yet. Falls back to BuildTree on ErrTreeExists, matching
// the Derive idempotency contract.
func (s *Store) PutTreeFromPayload(ctx context.Context, payload treestorage.TreeStorageCreatePayload) (*object.Object, error) {
	return s.getWithPayload(ctx, payload.RootRawChange.Id, &payload)
}

// headStorage returns the space's head storage; ok is false when the
// space has no storage attached: the tree probes read that as "nothing
// here", CheckDeriveParent as a refusal.
func (s *Store) headStorage(ctx context.Context) (hs headstorage.HeadStorage, ok bool, err error) {
	if s.cs == nil {
		return nil, false, errNoSpace
	}
	st := s.cs.Storage()
	if st == nil {
		return nil, false, nil
	}
	return st.HeadStorage(), true, nil
}

// TreeDeleted reports whether any-sync's head storage records treeId as
// deleted — the permanent, cross-device-authoritative deletion flag
// (set once, never cleared, no inbound path resurrects the tree). Lets
// consumers tell a deleted object (whose local row was hard-removed)
// apart from one that was never materialized.
func (s *Store) TreeDeleted(ctx context.Context, treeId string) (bool, error) {
	e, err := s.TreeEntry(ctx, treeId)
	return e.Deleted, err
}

// TreeIsDerived reports whether treeId is a DERIVED object — the root's
// IsDerived flag, mirrored into head storage at tree-storage creation
// (see objecttree.createTreeStorage) — and whether the tree is present
// in local storage. A tree absent locally reports (false, false, nil):
// its class can't be read, so the caller can't classify it.
//
// Distinguishing a derived owner from a signed one is what lets its
// payloads child pick a derivation: a derived object cannot be a tree
// parent (objecttree.ErrDerivedParent, refused by deriveChildGate), so
// a derived owner's payloads object is derived unparented (see
// payloads.DerivedOwnerSeed) while a signed owner's stays parented.
func (s *Store) TreeIsDerived(ctx context.Context, treeId string) (isDerived bool, present bool, err error) {
	e, err := s.TreeEntry(ctx, treeId)
	return e.Derived, e.Present, err
}

// TreeEntry is what head storage records for one tree.
type TreeEntry struct {
	// Present: head storage has an entry for the tree — a full tree, a
	// heads-only stub (selective sync), or a deleted tree, which keeps
	// its entry.
	Present bool
	// Deleted: deleted or queued for deletion (see TreeDeleted).
	Deleted bool
	// Derived: the root is derived (see TreeIsDerived).
	Derived bool
}

// TreeEntry reads treeId's head entry once: HasTree, TreeDeleted and
// TreeIsDerived in one lookup. A tree absent here is the zero value.
func (s *Store) TreeEntry(ctx context.Context, treeId string) (TreeEntry, error) {
	hs, ok, err := s.headStorage(ctx)
	if err != nil || !ok {
		return TreeEntry{}, err
	}
	return treeEntryOf(ctx, hs, treeId)
}

// HoldsTree reports whether this device stores treeId's content: a
// non-deleted head entry that is not a selective-sync stub. It reads
// only a loaded space — never loads one or waits on a load in flight —
// and a space that is not loaded holds no tree it can vouch for.
func (s *Store) HoldsTree(ctx context.Context, treeId string) bool {
	st, resident := s.peekStorage()
	if !resident || st == nil {
		return false
	}
	e, err := treeEntryOf(ctx, st.HeadStorage(), treeId)
	if err != nil || !e.Present || e.Deleted {
		return false
	}
	skipped, err := s.IsTreeSkipped(ctx, treeId)
	return err == nil && !skipped
}

// peekStorage returns the storage of the store's space. resident is
// false for a store built without one and for a closed store.
func (s *Store) peekStorage() (st spacestorage.SpaceStorage, resident bool) {
	if s.cs == nil || s.closed.Load() {
		return nil, false
	}
	return s.cs.Storage(), true
}

// treeEntryOf reads one head entry; an absent tree is the zero value.
func treeEntryOf(ctx context.Context, hs headstorage.HeadStorage, treeId string) (TreeEntry, error) {
	entry, err := hs.GetEntry(ctx, treeId)
	if err != nil {
		if isDocNotFound(err) {
			return TreeEntry{}, nil
		}
		return TreeEntry{}, err
	}
	return TreeEntry{
		Present: true,
		Deleted: entry.DeletedStatus != headstorage.DeletedStatusNotDeleted,
		Derived: entry.IsDerived,
	}, nil
}

// ErrSpaceStorageUnavailable: the space holds no storage to read head
// entries from (closing, or not fully opened). Not a sync state.
var ErrSpaceStorageUnavailable = errors.New("spaceobjects: space storage unavailable")

// errNoSpace is returned by a store built without a space.
var errNoSpace = errors.New("spaceobjects: store has no space")

// ErrStoreClosed refuses a call on a closed Store.
var ErrStoreClosed = errors.New("spaceobjects: store is closed")

// TreeEntries reads the head entries of several trees over one storage
// handle, in the order given; an absent tree is the zero value. Unlike
// TreeEntry, a space without storage is an error, so a caller that
// acts on absence never mistakes a closed space for trees not synced.
func (s *Store) TreeEntries(ctx context.Context, treeIds []string) ([]TreeEntry, error) {
	hs, ok, err := s.headStorage(ctx)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrSpaceStorageUnavailable
	}
	out := make([]TreeEntry, len(treeIds))
	for i, id := range treeIds {
		if out[i], err = treeEntryOf(ctx, hs, id); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// isDocNotFound matches any-store's document-not-found across BOTH
// major versions: any-sync's storage returns any-store v1's instance,
// the SDK's own DB returns v2's — same text, different error values,
// so a single errors.Is silently misses one of them.
func isDocNotFound(err error) bool {
	return errors.Is(err, anystore.ErrDocNotFound) || errors.Is(err, anystorev1.ErrDocNotFound)
}

// resident returns the cached Object for objectId, nil when there is none,
// and loads nothing. The cache's Pick misses an Object under eviction, which
// may decline to close and stay; resident waits for the eviction's outcome.
func (s *Store) resident(ctx context.Context, objectId string) (*object.Object, error) {
	obj, _, err := s.cache.Section(ctx, objectId, ocache2.IfIdle, func(context.Context) (*object.Object, error) {
		return nil, nil
	})
	return obj, err
}

// PeekLoaded returns the resident, loaded object for objectId without
// loading or waiting: nil when none is loaded, or one is still
// loading or closing. Safe under the subscribe engine's fence, where a
// Get on an object whose load fired the apply would wait on itself.
func (s *Store) PeekLoaded(objectId string) *object.Object {
	if s.Rebuilding(objectId) {
		return nil
	}
	if s.cache == nil {
		return nil
	}
	obj, state := s.cache.Peek(objectId, false)
	if state != ocache2.Hit {
		return nil
	}
	return obj
}

// Rebuilding reports whether a load is rebuilding objectId's rows.
func (s *Store) Rebuilding(objectId string) bool {
	return s.hasLoadFlag(objectId, loadFlagRebuilding)
}

// HasObjectApplyGap reports whether objectId currently has an unapplied-change gap.
func (s *Store) HasObjectApplyGap(ctx context.Context, objectId string) (bool, error) {
	if (s.gaps != nil && s.gaps.Has(objectId)) || s.Rebuilding(objectId) {
		return true, nil
	}
	if s.cache == nil {
		return false, nil
	}
	obj, err := s.resident(ctx, objectId)
	if err != nil {
		return false, err
	}
	if (s.gaps != nil && s.gaps.Has(objectId)) || s.Rebuilding(objectId) {
		return true, nil
	}
	return obj != nil && obj.HasApplyGap(), nil
}

// Get returns the Object for objectId, loading it on first access.
// Concurrent Gets of one id share the load and never see a partial Object.
func (s *Store) Get(ctx context.Context, objectId string) (*object.Object, error) {
	obj, _, err := s.get(ctx, objectId, nil)
	return obj, err
}

// Create makes a new object on the space and returns its bound
// *object.Object. The caller-supplied opts.ChangeType / ChangePayload
// land on the root any-sync change; for the MVP they're informational
// only.
func (s *Store) Create(ctx context.Context, opts CreateOpts) (*object.Object, error) {
	if err := s.CheckWrite(); err != nil {
		return nil, err
	}
	if err := validateEncryptionClass(opts.ChangeType, opts.Unencrypted); err != nil {
		return nil, err
	}
	if s.cs == nil {
		return nil, errNoSpace
	}
	seed := make([]byte, 32)
	if _, err := rand.Read(seed); err != nil {
		return nil, err
	}
	payload, err := s.cs.TreeBuilder().CreateTree(ctx, objecttree.ObjectTreeCreatePayload{
		PrivKey:       s.signKey,
		ChangeType:    opts.ChangeType,
		ChangePayload: opts.ChangePayload,
		SpaceId:       s.spaceId,
		IsEncrypted:   !opts.Unencrypted,
		Seed:          seed,
		// Timestamp is the creation moment baked into the immutable
		// root change. SystemPropertiesHandler reads it back via
		// the tree's stored root to auto-stamp `createdAt` on the
		// object's row at first property write — without setting it
		// here, the root carries 0 and the auto-stamp is silently
		// skipped (see properties.stampAutoFields).
		Timestamp: time.Now().Unix(),
	})
	if err != nil {
		return nil, fmt.Errorf("spaceobjects: CreateTree: %w", err)
	}
	return s.getWithPayload(ctx, payload.RootRawChange.Id, &payload)
}

// DeriveId computes the deterministic objectId Derive(opts) would
// produce, WITHOUT creating or loading anything. Pure: the root change
// is built in memory from SpaceId, ChangeType, ChangePayload and
// ParentId, which are the id. Unencrypted is not in the root; it is pinned per
// ChangeType by validateEncryptionClass. Read paths use this to resolve
// lazily-created objects and treat a missing tree as "no rows yet".
func (s *Store) DeriveId(ctx context.Context, opts DeriveOpts) (string, error) {
	if err := validateEncryptionClass(opts.ChangeType, opts.Unencrypted); err != nil {
		return "", err
	}
	// The id is a pure function of the root; built without the space's
	// TreeBuilder, which also enforces creation rules (a derived parent
	// refuses) that an id lookup must not trip.
	root, err := objecttree.DeriveObjectTreeRoot(objecttree.ObjectTreeDerivePayload{
		ChangeType:    opts.ChangeType,
		ChangePayload: opts.ChangePayload,
		SpaceId:       s.spaceId,
		IsEncrypted:   !opts.Unencrypted,
		ParentId:      opts.ParentId,
	}, nil)
	if err != nil {
		return "", fmt.Errorf("spaceobjects: derive root: %w", err)
	}
	return root.Id, nil
}

// HasTree reports whether the tree exists in local storage (deleted
// trees count as existing — TreeDeleted distinguishes them).
func (s *Store) HasTree(ctx context.Context, treeId string) (bool, error) {
	e, err := s.TreeEntry(ctx, treeId)
	return e.Present, err
}

// TreeIdsByChangeType returns the ids of every materialized tree in
// this space whose root changeType equals changeType. The root is the
// typed source of truth — signed, content-addressed (the tree id is the
// cid of the root bytes) and cleartext, so keyed and keyless readers
// classify identically and a peer can't relabel a tree into the result.
//
// Two-phase like the spacesync catch-up: collect ids while the
// headstorage iterator is open, classify after. Trees whose root can't
// be read are skipped — heads-only stubs (selective sync) have no
// change rows by construction, and an unreadable root is not evidence
// of the requested type.
func (s *Store) TreeIdsByChangeType(ctx context.Context, changeType string) ([]string, error) {
	if s.cs == nil {
		return nil, errNoSpace
	}
	st := s.cs.Storage()
	if st == nil {
		return nil, errors.New("spaceobjects: space storage unavailable")
	}
	var candidates []string
	if err := st.HeadStorage().IterateEntries(ctx, headstorage.IterOpts{}, func(e headstorage.HeadsEntry) (bool, error) {
		if e.DeletedStatus != headstorage.DeletedStatusNotDeleted {
			return true, nil
		}
		candidates = append(candidates, e.Id)
		return true, nil
	}); err != nil {
		return nil, fmt.Errorf("spaceobjects: iterate heads entries: %w", err)
	}
	var out []string
	for _, id := range candidates {
		ts, err := st.TreeStorage(ctx, id)
		if err != nil {
			if errors.Is(err, treestorage.ErrUnknownTreeId) || errors.Is(err, anystorev1.ErrCollectionNotFound) {
				continue
			}
			return nil, fmt.Errorf("spaceobjects: open tree storage %s: %w", id, err)
		}
		rootCh, err := ts.Root(ctx)
		if err != nil {
			return nil, fmt.Errorf("spaceobjects: read tree root %s: %w", id, err)
		}
		root, err := parseVerifiedRoot(rootCh.RawTreeChangeWithId())
		if err != nil {
			continue
		}
		if root.ChangeType == changeType {
			out = append(out, id)
		}
	}
	return out, nil
}

// InspectTreeIdsByChangeType classifies every non-deleted, non-system head
// entry in the space, plus non-deleted _meta rows absent from head storage that
// still carry a payloads dataset collection. Materialized trees matching
// changeType are returned together with their local replay watermark state;
// entries that cannot be proven to be deleted or a different tree type are
// returned in Unresolved.
//
// It reads any-sync storage in one transaction and the SDK db in a second one
// that opens after the first ends. Storage commits a change before the SDK
// replays it, so MaxAddSeq >= MaxStoredAddSeq with clean flags proves every
// change stored at the first read is replayed; a concurrent write can only
// make a tree look incomplete. Add sequences must not be reused: a storage
// file that lost its last commits breaks the proof.
func (s *Store) InspectTreeIdsByChangeType(ctx context.Context, changeType string) (insp space.PayloadsInspection, err error) {
	if s.cs == nil {
		return space.PayloadsInspection{}, errNoSpace
	}
	st := s.cs.Storage()
	if st == nil {
		return space.PayloadsInspection{}, errors.New("spaceobjects: space storage unavailable")
	}
	// Listed before the storage read: a tree is stored before it is
	// projected, so every row listed here has its head entry in the
	// snapshot, and a tree created during the inspection is left out.
	metaIds, err := s.spaceMetaIds(ctx)
	if err != nil {
		return space.PayloadsInspection{}, err
	}
	snap, err := s.inspectStorage(ctx, st, changeType)
	if err != nil {
		return space.PayloadsInspection{}, err
	}
	snap.metaIds = metaIds
	if insp, err = s.inspectProjection(ctx, snap, changeType); err != nil {
		return space.PayloadsInspection{}, err
	}
	return insp, nil
}

// inspectStorage reads the space's head entries, their roots and each
// changeType tree's highest stored add-seq in one any-sync read transaction.
func (s *Store) inspectStorage(ctx context.Context, st spacestorage.SpaceStorage, changeType string) (snap storageSnapshot, err error) {
	tx, err := st.AnyStore().ReadTx(ctx)
	if err != nil {
		return storageSnapshot{}, fmt.Errorf("spaceobjects: storage read tx: %w", err)
	}
	defer func() { _ = tx.Commit() }()
	txCtx := tx.Context()
	hs := st.HeadStorage()

	// The transaction's first read pins the snapshot all later ones see.
	if snap.maxLastAddSeq, err = hs.MaxLastAddSeq(txCtx); err != nil {
		return storageSnapshot{}, fmt.Errorf("spaceobjects: max last add seq: %w", err)
	}
	snap.excluded = s.systemTreeIds(txCtx, st)
	snap.inHeads = make(map[string]struct{})
	if err = hs.IterateEntries(txCtx, headstorage.IterOpts{}, func(e headstorage.HeadsEntry) (bool, error) {
		snap.inHeads[e.Id] = struct{}{}
		if e.DeletedStatus != headstorage.DeletedStatusNotDeleted {
			return true, nil
		}
		if _, skip := snap.excluded[e.Id]; skip {
			return true, nil
		}
		snap.trees = append(snap.trees, storedTree{
			heads:      slices.Clone(e.Heads),
			id:         e.Id,
			lastAddSeq: e.LastAddSeq,
		})
		return true, nil
	}); err != nil {
		return storageSnapshot{}, fmt.Errorf("spaceobjects: iterate heads entries: %w", err)
	}
	// The default listing skips deleted entries.
	if err = hs.IterateEntries(txCtx, headstorage.IterOpts{Deleted: true}, func(e headstorage.HeadsEntry) (bool, error) {
		snap.inHeads[e.Id] = struct{}{}
		return true, nil
	}); err != nil {
		return storageSnapshot{}, fmt.Errorf("spaceobjects: iterate deleted heads entries: %w", err)
	}

	var changes anystorev1.Collection
	kept := snap.trees[:0]
	for _, tree := range snap.trees {
		ts, terr := st.TreeStorage(txCtx, tree.id)
		if terr != nil {
			if errors.Is(terr, treestorage.ErrUnknownTreeId) || errors.Is(terr, anystorev1.ErrCollectionNotFound) {
				tree.root = storedRootMissing
				kept = append(kept, tree)
				continue
			}
			return storageSnapshot{}, fmt.Errorf("spaceobjects: open tree storage %s: %w", tree.id, terr)
		}
		rootCh, rerr := ts.Root(txCtx)
		if rerr != nil {
			return storageSnapshot{}, fmt.Errorf("spaceobjects: read tree root %s: %w", tree.id, rerr)
		}
		raw := rootCh.RawTreeChangeWithId()
		if raw == nil || raw.GetId() != tree.id {
			tree.root = storedRootUnverified
			kept = append(kept, tree)
			continue
		}
		root, perr := parseVerifiedRoot(raw)
		if perr != nil {
			tree.root = storedRootUnverified
			kept = append(kept, tree)
			continue
		}
		if root.ChangeType != changeType {
			continue
		}
		tree.root = storedRootMatch
		if tree.lastAddSeq > 0 {
			if changes == nil {
				if changes, err = st.AnyStore().OpenCollection(txCtx, objecttree.CollName); err != nil {
					return storageSnapshot{}, fmt.Errorf("spaceobjects: open changes: %w", err)
				}
			}
			if tree.maxStoredAddSeq, err = maxStoredAddSeq(txCtx, changes, tree.id, rootCh.OrderId); err != nil {
				return storageSnapshot{}, fmt.Errorf("spaceobjects: max stored add seq %s: %w", tree.id, err)
			}
		}
		kept = append(kept, tree)
	}
	snap.trees = kept
	return snap, nil
}

// inspectProjection reads, in one SDK-db read transaction, how far the SDK
// has projected the trees of snap. Everything that may write or create runs
// before the transaction opens; inside it collections are only opened.
func (s *Store) inspectProjection(ctx context.Context, snap storageSnapshot, changeType string) (insp space.PayloadsInspection, err error) {
	insp.MaxLastAddSeq = snap.maxLastAddSeq
	spec, err := s.staleSpec()
	if err != nil {
		return insp, err
	}
	txCtx := ctx
	if s.db != nil {
		s.WarmWatermark(ctx)
		tx, terr := s.db.ReadTx(ctx)
		if terr != nil {
			return insp, fmt.Errorf("spaceobjects: sdk read tx: %w", terr)
		}
		defer func() { _ = tx.Commit() }()
		txCtx = tx.Context()
		if insp.Generation, insp.MaxApplySeq, err = s.CommittedWatermark(txCtx); err != nil {
			return insp, fmt.Errorf("spaceobjects: committed watermark: %w", err)
		}
	}
	metaColl, err := s.openExisting(txCtx, crdt.MetaCollectionName)
	if err != nil {
		return insp, fmt.Errorf("spaceobjects: open _meta: %w", err)
	}
	skiplist, err := s.openExisting(txCtx, s.spaceId+"_"+skiplistDataset)
	if err != nil {
		return insp, fmt.Errorf("spaceobjects: open skiplist: %w", err)
	}
	parked, err := s.parkedByObject(txCtx)
	if err != nil {
		return insp, fmt.Errorf("spaceobjects: scan detached: %w", err)
	}
	readMeta := func(id string) (crdt.MetaRow, bool, error) {
		if metaColl == nil {
			return crdt.MetaRow{}, false, nil
		}
		row, found, rerr := crdt.ReadMetaRow(txCtx, metaColl, id)
		if rerr != nil {
			return crdt.MetaRow{}, false, fmt.Errorf("spaceobjects: read _meta %s: %w", id, rerr)
		}
		return row, found, nil
	}
	isSkippedOtherType := func(id string) (bool, error) {
		if skiplist == nil {
			return false, nil
		}
		doc, ferr := skiplist.FindId(txCtx, id)
		if ferr != nil {
			if errors.Is(ferr, anystore.ErrDocNotFound) {
				return false, nil
			}
			return false, fmt.Errorf("spaceobjects: read skiplist %s: %w", id, ferr)
		}
		tv := doc.Value().Get(skiplistTypeKey)
		return tv != nil && tv.Type() == anyenc.TypeString && string(tv.GetStringBytes()) != changeType, nil
	}
	var (
		collNames      map[string]struct{}
		collNamesReady bool
	)
	hasDatasetColl := func(id string) (bool, error) {
		if s.db == nil {
			return false, nil
		}
		if !collNamesReady {
			collNamesReady = true
			names, nerr := s.db.GetCollectionNames(txCtx)
			if nerr != nil {
				return false, fmt.Errorf("spaceobjects: list collections: %w", nerr)
			}
			collNames = make(map[string]struct{}, len(names))
			for _, name := range names {
				collNames[name] = struct{}{}
			}
		}
		_, ok := collNames[id+"_"+changeType]
		return ok, nil
	}

	for _, tree := range snap.trees {
		switch tree.root {
		case storedRootUnverified:
			insp.Unresolved = append(insp.Unresolved, tree.id)
		case storedRootMissing:
			skippedOther, serr := isSkippedOtherType(tree.id)
			if serr != nil {
				return insp, serr
			}
			if skippedOther {
				continue
			}
			metaRow, metaFound, merr := readMeta(tree.id)
			if merr != nil {
				return insp, merr
			}
			if metaFound && metaRow.Deleted {
				continue
			}
			if !s.SelectiveMode() && !metaFound {
				hasColl, cerr := hasDatasetColl(tree.id)
				if cerr != nil {
					return insp, cerr
				}
				if !hasColl {
					continue
				}
			}
			insp.Unresolved = append(insp.Unresolved, tree.id)
		case storedRootMatch:
			metaRow, metaFound, merr := readMeta(tree.id)
			if merr != nil {
				return insp, merr
			}
			// Deleted after the storage read.
			if metaFound && metaRow.Deleted {
				continue
			}
			health := space.ObjectHealth{ObjectId: tree.id}
			if metaFound {
				health.UpgradeMarks = crdt.UnsatisfiedUpgradeMarks(metaRow.UpgradeVersions, spec.ProtoVersion, spec.FormatVersions)
			}
			if p, ok := parked[tree.id]; ok {
				health.ParkedCount = p.count
				if p.oldestSec > 0 {
					health.OldestParkedAt = time.Unix(p.oldestSec, 0).UTC()
				}
			}
			insp.Materialized = append(insp.Materialized, space.PayloadsTreeInfo{
				Heads:            tree.heads,
				TreeId:           tree.id,
				Health:           health,
				LastAddSeq:       tree.lastAddSeq,
				MaxAddSeq:        metaRow.MaxAddSeq,
				MaxStoredAddSeq:  tree.maxStoredAddSeq,
				ReindexPending:   metaRow.ReindexPending,
				ReplayWindowOpen: metaRow.Window != nil,
				Stale:            metaFound && crdt.IsMetaRowStale(metaRow, spec),
			})
		}
	}
	for _, id := range snap.metaIds {
		if _, ok := snap.inHeads[id]; ok {
			continue
		}
		if _, ok := snap.excluded[id]; ok {
			continue
		}
		row, found, rerr := readMeta(id)
		if rerr != nil {
			return insp, rerr
		}
		if !found || row.Deleted {
			continue
		}
		has, herr := hasDatasetColl(id)
		if herr != nil {
			return insp, herr
		}
		if has {
			insp.Unresolved = append(insp.Unresolved, id)
		}
	}
	return insp, nil
}

// spaceMetaIds lists the object ids of the space's _meta rows; nil when the
// db is absent or holds no _meta collection.
func (s *Store) spaceMetaIds(ctx context.Context) ([]string, error) {
	metaColl, err := s.openExisting(ctx, crdt.MetaCollectionName)
	if err != nil {
		return nil, fmt.Errorf("spaceobjects: open _meta: %w", err)
	}
	if metaColl == nil {
		return nil, nil
	}
	ids, err := crdt.SpaceMetaObjectIds(ctx, metaColl, s.spaceId)
	if err != nil {
		return nil, fmt.Errorf("spaceobjects: list _meta: %w", err)
	}
	return ids, nil
}

// openExisting opens a collection of the SDK db without creating it; nil when
// the db is absent or holds no such collection.
func (s *Store) openExisting(ctx context.Context, name string) (anystore.Collection, error) {
	if s.db == nil {
		return nil, nil
	}
	coll, err := s.db.OpenCollection(ctx, name)
	if err != nil {
		if errors.Is(err, anystore.ErrCollectionNotFound) && !errors.Is(err, anystore.ErrCollectionClosed) {
			return nil, nil
		}
		return nil, err
	}
	return coll, nil
}

// parkedByObject counts the space's parked changes per object in one scan of
// the detached collection.
func (s *Store) parkedByObject(ctx context.Context) (map[string]parkedChanges, error) {
	// Opened by name, not through the cached handle: a transaction of ctx
	// older than the collection has nothing parked, and the handle fails in it.
	detColl, err := s.openExisting(ctx, s.spaceId+"_"+DetachedCollection)
	if err != nil || detColl == nil {
		return nil, err
	}
	iter, err := detColl.Find(nil).Iter(ctx)
	if err != nil {
		return nil, err
	}
	defer iter.Close()
	out := make(map[string]parkedChanges)
	for iter.Next() {
		doc, derr := iter.Doc()
		if derr != nil {
			return nil, derr
		}
		v := doc.Value()
		if v == nil {
			continue
		}
		p := out[v.GetString("objectId")]
		p.count++
		if ts := int64(v.GetFloat64("timestamp")); ts > 0 && (p.oldestSec == 0 || ts < p.oldestSec) {
			p.oldestSec = ts
		}
		out[v.GetString("objectId")] = p
	}
	return out, iter.Err()
}

// treeTerminal reports a tree that will never be materialized here.
func (s *Store) treeTerminal(treeId string) {
	if s.onTreeTerminal != nil {
		s.onTreeTerminal(treeId)
	}
}

func (s *Store) systemTreeIds(ctx context.Context, st spacestorage.SpaceStorage) map[string]struct{} {
	excluded := make(map[string]struct{}, 4)
	if s.spaceIndexObjId != "" {
		excluded[s.spaceIndexObjId] = struct{}{}
	}
	if ss := st.StateStorage(); ss != nil {
		if id := ss.SettingsId(); id != "" {
			excluded[id] = struct{}{}
		}
		if state, err := ss.GetState(ctx); err == nil {
			if state.SettingsId != "" {
				excluded[state.SettingsId] = struct{}{}
			}
			if state.AclId != "" {
				excluded[state.AclId] = struct{}{}
			}
		}
	}
	if acl := s.cs.Acl(); acl != nil {
		if id := acl.Id(); id != "" {
			excluded[id] = struct{}{}
		}
	}
	if kv := s.cs.KeyValue(); kv != nil {
		if ds := kv.DefaultStore(); ds != nil {
			if id := ds.Id(); id != "" {
				excluded[id] = struct{}{}
			}
		}
	}
	return excluded
}

// Derive makes a deterministic object on the space. Idempotent — a
// second Derive with the same opts.ChangePayload returns the same
// objectId. The cache shares one load among parallel callers;
// getWithPayload retries one it did not run.
//
// A child (opts.ParentId set) that is already stored here is loaded as
// is, whatever its parent's local state: any-sync stores a child in any
// arrival order, so a synced child may precede its parent. Creating a
// child goes through deriveChildGate, which owns the parent rules here;
// the root is built by the pure derivation so no builder-side check
// runs ahead of the gate.
func (s *Store) Derive(ctx context.Context, opts DeriveOpts) (*object.Object, error) {
	if err := validateEncryptionClass(opts.ChangeType, opts.Unencrypted); err != nil {
		return nil, err
	}
	root, err := objecttree.DeriveObjectTreeRoot(objecttree.ObjectTreeDerivePayload{
		ChangeType:    opts.ChangeType,
		ChangePayload: opts.ChangePayload,
		SpaceId:       s.spaceId,
		IsEncrypted:   !opts.Unencrypted,
		ParentId:      opts.ParentId,
	}, nil)
	if err != nil {
		return nil, fmt.Errorf("spaceobjects: derive root: %w", err)
	}
	if opts.ParentId != "" {
		present, err := s.CheckDeriveParent(ctx, root.Id, opts.ParentId)
		if err != nil {
			return nil, err
		}
		if present {
			// The gate saw the child's entry: load it as is, with no
			// create payload, so PutTree's write transaction is not
			// opened just to report ErrTreeExists.
			return s.Get(ctx, root.Id)
		}
	}
	payload := treestorage.TreeStorageCreatePayload{
		RootRawChange: root,
		Changes:       []*treechangeproto.RawTreeChangeWithId{root},
		Heads:         []string{root.Id},
	}
	return s.getWithPayload(ctx, root.Id, &payload)
}

// CheckDeriveParent runs deriveChildGate for the child childId bound to
// parentId against this space's head storage; childPresent reports a
// child already stored here. Derive runs it before creating; a caller
// that must refuse before Derive (Objects.Derive with no type yet) runs
// it first so a missing parent is reported as such.
func (s *Store) CheckDeriveParent(ctx context.Context, childId, parentId string) (childPresent bool, err error) {
	hs, ok, err := s.headStorage(ctx)
	if err != nil {
		return false, fmt.Errorf("spaceobjects: get space: %w", err)
	}
	if !ok {
		return false, fmt.Errorf("spaceobjects: derive under %s: space storage unavailable", parentId)
	}
	return deriveChildGate(ctx, hs.GetEntry, childId, parentId)
}

// deriveChildGate decides whether a child bound to parentId may be
// created or opened here. A child already stored passes (childPresent
// true) whatever its parent's state, unless its own entry is queued or
// deleted: then it is refused with space.ErrObjectNotFound, the
// sentinel every per-object op raises for a deleted tree. Otherwise
// one read of the parent's head entry, as it stands at creation time,
// settles it:
//
//   - absent: refused with space.ErrObjectNotFound. any-sync stores a
//     child of an absent parent, but the derived-parent rule below needs
//     the entry, so with none a child could be minted under a derived
//     parent and its binding would never cascade. A synced parent lifts
//     the refusal.
//   - deleted (queued or done): refused with space.ErrObjectDeleted.
//     any-sync would store the child pre-queued for the deleter, and a
//     live object handed back would be reclaimed under the caller.
//   - derived: refused with objecttree.ErrDerivedParent. A derived
//     object is never deleted, so the binding could never cascade.
func deriveChildGate(ctx context.Context, getEntry func(context.Context, string) (headstorage.HeadsEntry, error), childId, parentId string) (childPresent bool, err error) {
	if child, err := getEntry(ctx, childId); err == nil {
		if child.DeletedStatus != headstorage.DeletedStatusNotDeleted {
			return false, fmt.Errorf("spaceobjects: derive %s: %w", childId, space.ErrObjectNotFound)
		}
		return true, nil
	} else if !isDocNotFound(err) {
		return false, fmt.Errorf("spaceobjects: derive %s: %w", childId, err)
	}
	parent, err := getEntry(ctx, parentId)
	switch {
	case err != nil && isDocNotFound(err):
		return false, fmt.Errorf("spaceobjects: derive under %s: %w", parentId, space.ErrObjectNotFound)
	case err != nil:
		return false, fmt.Errorf("spaceobjects: derive under %s: %w", parentId, err)
	case parent.DeletedStatus != headstorage.DeletedStatusNotDeleted:
		return false, fmt.Errorf("spaceobjects: derive under %s: %w", parentId, space.ErrObjectDeleted)
	case parent.IsDerived:
		return false, fmt.Errorf("spaceobjects: derive under %s: %w", parentId, objecttree.ErrDerivedParent)
	}
	return false, nil
}

// SetGapSet replaces the store's gap set with one the caller owns
// across store rebuilds. Call before the store serves loads.
func (s *Store) SetGapSet(g *GapSet) {
	if g != nil {
		s.gaps = g
	}
}

// Health returns unsatisfied upgrade marks and parked schema-gated change counts across the space without loading object trees.
func (s *Store) Health(ctx context.Context) (out space.SpaceHealth, err error) {
	out = space.SpaceHealth{SpaceId: s.spaceId}
	spec, err := s.staleSpec()
	if err != nil {
		return out, err
	}
	if s.db != nil {
		metaColl, mErr := s.db.OpenCollection(ctx, crdt.MetaCollectionName)
		if mErr == nil {
			iter, iErr := metaColl.Find(query.Key{
				Path:   []string{"sp"},
				Filter: query.NewComp(query.CompOpEq, s.spaceId),
			}).Iter(ctx)
			if iErr != nil {
				return out, iErr
			}
			for iter.Next() {
				doc, dErr := iter.Doc()
				if dErr != nil {
					_ = iter.Close()
					return out, dErr
				}
				row := crdt.DecodeMetaRow(doc.Value())
				if row.Deleted {
					continue
				}
				unsat := crdt.UnsatisfiedUpgradeMarks(row.UpgradeVersions, spec.ProtoVersion, spec.FormatVersions)
				if len(unsat) == 0 {
					continue
				}
				out.UpgradeMarkedObjects++
				if out.UpgradeMarks == nil {
					out.UpgradeMarks = make(map[string]int, len(unsat))
				}
				for k, v := range unsat {
					if prev, had := out.UpgradeMarks[k]; !had || v < prev {
						out.UpgradeMarks[k] = v
					}
				}
			}
			iErr = iter.Err()
			_ = iter.Close()
			if iErr != nil {
				return out, iErr
			}
		} else if !errors.Is(mErr, anystore.ErrCollectionNotFound) {
			return out, mErr
		}
	}

	detColl, dErr := s.detachedIfExists(ctx)
	if dErr != nil {
		return out, dErr
	}
	if detColl == nil {
		return out, nil
	}
	iter, err := detColl.Find(nil).Iter(ctx)
	if err != nil {
		return out, err
	}
	defer iter.Close()
	parkedObjs := make(map[string]struct{})
	var oldestSec int64
	for iter.Next() {
		doc, derr := iter.Doc()
		if derr != nil {
			return out, derr
		}
		v := doc.Value()
		if v == nil {
			continue
		}
		out.ParkedChanges++
		if oid := v.GetString("objectId"); oid != "" {
			parkedObjs[oid] = struct{}{}
		}
		if ts := int64(v.GetFloat64("timestamp")); ts > 0 && (oldestSec == 0 || ts < oldestSec) {
			oldestSec = ts
		}
	}
	if err := iter.Err(); err != nil {
		return out, err
	}
	out.ParkedObjects = len(parkedObjs)
	if oldestSec > 0 {
		out.OldestParkedAt = time.Unix(oldestSec, 0).UTC()
	}
	return out, nil
}

// ObjectHealth returns unsatisfied upgrade marks and parked schema-gated change counts for objectId without loading its tree.
func (s *Store) ObjectHealth(ctx context.Context, objectId string) (out space.ObjectHealth, err error) {
	if objectId == "" {
		return out, errors.New("spaceobjects: objectId required")
	}
	out = space.ObjectHealth{ObjectId: objectId}
	spec, err := s.staleSpec()
	if err != nil {
		return out, err
	}
	if s.db != nil {
		metaColl, mErr := s.db.OpenCollection(ctx, crdt.MetaCollectionName)
		if mErr == nil {
			row, found, rErr := crdt.ReadMetaRow(ctx, metaColl, objectId)
			if rErr != nil {
				return out, rErr
			}
			if found && !row.Deleted && row.SpaceId == s.spaceId {
				out.UpgradeMarks = crdt.UnsatisfiedUpgradeMarks(row.UpgradeVersions, spec.ProtoVersion, spec.FormatVersions)
			}
		} else if !errors.Is(mErr, anystore.ErrCollectionNotFound) {
			return out, mErr
		}
	}

	detColl, dErr := s.detachedIfExists(ctx)
	if dErr != nil {
		return out, dErr
	}
	if detColl == nil {
		return out, nil
	}
	iter, err := detColl.Find(query.Key{
		Path:   []string{"objectId"},
		Filter: query.NewComp(query.CompOpEq, objectId),
	}).Iter(ctx)
	if err != nil {
		return out, err
	}
	defer iter.Close()
	var oldestSec int64
	for iter.Next() {
		doc, derr := iter.Doc()
		if derr != nil {
			return out, derr
		}
		v := doc.Value()
		if v == nil {
			continue
		}
		out.ParkedCount++
		if ts := int64(v.GetFloat64("timestamp")); ts > 0 && (oldestSec == 0 || ts < oldestSec) {
			oldestSec = ts
		}
	}
	if err := iter.Err(); err != nil {
		return out, err
	}
	if oldestSec > 0 {
		out.OldestParkedAt = time.Unix(oldestSec, 0).UTC()
	}
	return out, nil
}

// CollectionParent returns collectionId's cached parent collection id, or "" when none.
func (s *Store) CollectionParent(collectionId string) string {
	if s == nil || collectionId == "" {
		return ""
	}
	s.collectionParentsMu.RLock()
	p := s.collectionParents[collectionId]
	s.collectionParentsMu.RUnlock()
	return p
}

// MaxCollectionSubtreeDepth returns the longest downward parent-pointer chain beneath collectionId (0 when leaf, capped at MaxCollectionAncestors+1).
func (s *Store) MaxCollectionSubtreeDepth(collectionId string) (maxDepth int) {
	if s == nil || collectionId == "" {
		return 0
	}
	s.collectionParentsMu.RLock()
	defer s.collectionParentsMu.RUnlock()
	if len(s.collectionParents) == 0 {
		return 0
	}
	children := make(map[string][]string)
	for cid, pid := range s.collectionParents {
		if pid != "" {
			children[pid] = append(children[pid], cid)
		}
	}
	type item struct {
		id    string
		depth int
	}
	visited := map[string]struct{}{collectionId: {}}
	queue := []item{{id: collectionId, depth: 0}}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if cur.depth > maxDepth {
			maxDepth = cur.depth
		}
		if cur.depth > properties.MaxCollectionAncestors {
			return cur.depth
		}
		for _, ch := range children[cur.id] {
			if _, ok := visited[ch]; ok {
				continue
			}
			visited[ch] = struct{}{}
			queue = append(queue, item{id: ch, depth: cur.depth + 1})
		}
	}
	return maxDepth
}

func (s *Store) beginCollectionPass() bool {
	s.passStateMu.Lock()
	defer s.passStateMu.Unlock()
	if s.passClosed {
		return false
	}
	s.passActive++
	return true
}

func (s *Store) endCollectionPass() {
	s.passStateMu.Lock()
	s.passActive--
	if s.passActive == 0 && s.passCond != nil {
		s.passCond.Broadcast()
	}
	s.passStateMu.Unlock()
}

func (s *Store) isCollectionPassClosed() bool {
	s.passStateMu.Lock()
	closed := s.passClosed
	s.passStateMu.Unlock()
	return closed
}

func (s *Store) closeCollectionPasses() {
	s.passStateMu.Lock()
	if s.passCond == nil {
		s.passCond = sync.NewCond(&s.passStateMu)
	}
	s.passClosed = true
	for s.passActive > 0 {
		s.passCond.Wait()
	}
	s.passStateMu.Unlock()
}

func (s *Store) initCollectionParents(ctx context.Context) {
	if s == nil {
		return
	}
	s.collectionPassMu.Lock()
	defer s.collectionPassMu.Unlock()

	var acked map[string]string
	var dirty map[string]bool
	metaOK := s.db == nil
	if s.db != nil {
		if metaColl, err := s.db.OpenCollection(ctx, crdt.MetaCollectionName); err == nil {
			var rerr error
			acked, dirty, rerr = crdt.ReadAckedCollectionParents(ctx, metaColl, s.spaceId)
			if rerr != nil {
				storeLog.Warn("collections: read acked parents", zap.String("spaceId", s.spaceId), zap.Error(rerr))
			} else {
				metaOK = true
			}
		} else if errors.Is(err, anystore.ErrCollectionNotFound) {
			metaOK = true
		} else {
			storeLog.Warn("collections: open _meta for acked parents", zap.String("spaceId", s.spaceId), zap.Error(err))
		}
	}

	parents := make(map[string]string)
	// The row of a collection whose rebuild a restart cut holds a replay
	// in progress: at open the collection takes the parent its members
	// were last finalized with.
	ackedForCut := func(m map[string]string) {
		for _, cid := range s.rebuildingDefinitions() {
			if ap := acked[cid]; ap != "" {
				m[cid] = ap
			} else {
				delete(m, cid)
			}
		}
	}
	seedFromAckedOnScanErr := func() {
		fallback := make(map[string]string, len(acked)+len(parents))
		for cid, ap := range acked {
			if ap != "" {
				fallback[cid] = ap
			}
		}
		maps.Copy(fallback, parents)
		ackedForCut(fallback)
		s.collectionParentsMu.Lock()
		s.collectionParents = fallback
		s.collectionParentsMu.Unlock()
	}
	if s.db != nil {
		coll, err := s.db.OpenCollection(ctx, s.spaceId+"_"+SpaceObjectsCollection)
		if err != nil {
			if !errors.Is(err, anystore.ErrCollectionNotFound) {
				storeLog.Warn("collections: open objects for initCollectionParents", zap.String("spaceId", s.spaceId), zap.Error(err))
				seedFromAckedOnScanErr()
				return
			}
		} else {
			iter, ierr := coll.Find(LiveCollectionRowsFilter).Iter(ctx)
			if ierr != nil {
				storeLog.Warn("collections: iter objects for initCollectionParents", zap.String("spaceId", s.spaceId), zap.Error(ierr))
				seedFromAckedOnScanErr()
				return
			}
			for iter.Next() {
				doc, derr := iter.Doc()
				if derr != nil {
					_ = iter.Close()
					storeLog.Warn("collections: doc read for initCollectionParents", zap.String("spaceId", s.spaceId), zap.Error(derr))
					seedFromAckedOnScanErr()
					return
				}
				v := doc.Value()
				if v == nil {
					continue
				}
				id := v.GetString(crdt.IdField)
				pid := v.GetString(collectiontype.TypeId, collectiontype.FieldParentIdProp)
				if id != "" && pid != "" {
					parents[id] = pid
				}
			}
			if rerr := iter.Err(); rerr != nil {
				_ = iter.Close()
				storeLog.Warn("collections: iter err for initCollectionParents", zap.String("spaceId", s.spaceId), zap.Error(rerr))
				seedFromAckedOnScanErr()
				return
			}
			_ = iter.Close()
		}
	}
	ackedForCut(parents)
	s.collectionParentsMu.Lock()
	s.collectionParents = parents
	s.collectionParentsMu.Unlock()

	if s.db == nil || !metaOK {
		return
	}
	needSet := make(map[string]struct{})
	for cid, lp := range parents {
		if acked[cid] != lp {
			needSet[cid] = struct{}{}
		}
	}
	for cid, ap := range acked {
		if parents[cid] != ap {
			needSet[cid] = struct{}{}
		}
	}
	for cid := range dirty {
		needSet[cid] = struct{}{}
	}
	if len(needSet) == 0 {
		return
	}
	for _, cid := range slices.Sorted(maps.Keys(needSet)) {
		s.refinalizeCollectionMembersLocked(ctx, cid)
	}
}

func (s *Store) syncCollectionParentFromRow(ctx context.Context, objectId string) {
	if s == nil || s.db == nil || objectId == "" {
		return
	}
	if !s.beginCollectionPass() {
		return
	}
	defer s.endCollectionPass()

	s.collectionPassMu.Lock()
	defer s.collectionPassMu.Unlock()
	if s.isCollectionPassClosed() {
		return
	}
	syncCtx := context.WithoutCancel(ctx)

	coll, err := s.db.OpenCollection(syncCtx, s.spaceId+"_"+SpaceObjectsCollection)
	if err != nil && !errors.Is(err, anystore.ErrCollectionNotFound) {
		return
	}
	var nextParent string
	isCollection := false
	if err == nil {
		doc, ferr := coll.FindId(syncCtx, objectId)
		if ferr != nil && !errors.Is(ferr, anystore.ErrDocNotFound) {
			return
		}
		if ferr == nil {
			v := doc.Value()
			if v != nil && v.Get(crdt.DeletedAtField) == nil &&
				v.GetString(anytype.TypeId, anytype.FieldType) == collectiontype.MetaMarker {
				isCollection = true
				nextParent = v.GetString(collectiontype.TypeId, collectiontype.FieldParentIdProp)
			}
		}
	}
	s.collectionParentsMu.Lock()
	if s.collectionParents == nil {
		s.collectionParents = make(map[string]string)
	}
	prev := s.collectionParents[objectId]
	changed := false
	if !isCollection || nextParent == "" {
		if prev != "" {
			delete(s.collectionParents, objectId)
			changed = true
		}
	} else if prev != nextParent {
		s.collectionParents[objectId] = nextParent
		changed = true
	}
	s.collectionParentsMu.Unlock()
	if changed {
		s.refinalizeCollectionMembersLocked(syncCtx, objectId)
	}
}

type refinalizedMember struct {
	objectId string
	seq      uint64
	lops     []crdt.LandedOp
	postDoc  *anyenc.Value
}

func (s *Store) refinalizeCollectionMembers(ctx context.Context, collectionId string) {
	if s == nil || s.db == nil || collectionId == "" {
		return
	}
	if !s.beginCollectionPass() {
		return
	}
	defer s.endCollectionPass()

	s.collectionPassMu.Lock()
	defer s.collectionPassMu.Unlock()
	if s.isCollectionPassClosed() {
		return
	}
	s.refinalizeCollectionMembersLocked(ctx, collectionId)
}

func (s *Store) refinalizeCollectionMembersLocked(ctx context.Context, collectionId string) {
	if s == nil || s.db == nil || collectionId == "" {
		return
	}

	passCtx := context.WithoutCancel(ctx)
	targetParent := s.CollectionParent(collectionId)
	metaColl, mErr := s.metaCollection(passCtx)
	if mErr != nil {
		storeLog.Warn("collections: open _meta for member refinalize", zap.String("spaceId", s.spaceId), zap.Error(mErr))
		return
	}
	ack := crdt.CollectionParentAck{
		SpaceId:      s.spaceId,
		CollectionId: collectionId,
		ParentId:     targetParent,
	}
	coll, err := s.db.OpenCollection(passCtx, s.spaceId+"_"+SpaceObjectsCollection)
	if err != nil {
		if errors.Is(err, anystore.ErrCollectionNotFound) && s.CollectionParent(collectionId) == targetParent {
			if _, aErr := crdt.AckCollectionParent(passCtx, metaColl, ack); aErr != nil {
				storeLog.Warn("collections: ack parent without objects collection", zap.Error(aErr))
			}
		}
		return
	}
	if s.applySeqs != nil {
		if sErr := s.applySeqs.Seed(passCtx); sErr != nil {
			storeLog.Warn("collections: seed applySeq for member refinalize", zap.Error(sErr))
			return
		}
	}

	// Open the first WriteTx before scanning memberIds so any concurrent member
	// write whose FinalizeCollections read the previous parent has committed.
	tx, txErr := s.db.WriteTx(passCtx)
	if txErr != nil {
		storeLog.Warn("collections: begin tx for member refinalize", zap.Error(txErr))
		return
	}
	memberIds, scanErr := scanCollectionMemberIds(tx.Context(), coll, collectionId)
	if scanErr != nil {
		_ = tx.Rollback()
		storeLog.Warn("collections: scan members for refinalize", zap.String("collectionId", collectionId), zap.Error(scanErr))
		return
	}
	if len(memberIds) == 0 {
		s.finishEmptyMemberPassTx(tx, metaColl, ack)
		return
	}
	slices.Sort(memberIds)

	const refinalizeChunk = 500
	for start := 0; start < len(memberIds); start += refinalizeChunk {
		end := min(start+refinalizeChunk, len(memberIds))
		chunk := memberIds[start:end]
		isLast := end == len(memberIds)
		if start > 0 {
			tx, txErr = s.db.WriteTx(passCtx)
			if txErr != nil {
				storeLog.Warn("collections: begin tx for member refinalize", zap.Error(txErr))
				return
			}
		}
		txCtx := tx.Context()
		captureDocs := s.engine != nil && s.engine.HasSubscribers()
		var updated []refinalizedMember
		abort := false
		for _, mid := range chunk {
			var (
				rowChanged bool
				rowSeq     uint64
				rowLops    []crdt.LandedOp
				rowPostDoc *anyenc.Value
			)
			_, uErr := coll.UpdateId(txCtx, mid, query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
				if v == nil || v.Get(crdt.DeletedAtField) != nil || v.Get(anytype.TypeId, anytype.FieldDirectCollections) == nil {
					return v, false, nil
				}
				lops := properties.FinalizeCollections(a, v, s.CollectionParent)
				if len(lops) == 0 {
					return v, false, nil
				}
				rowChanged = true
				rowLops = lops
				if s.applySeqs != nil {
					seq, nErr := s.applySeqs.Next(txCtx)
					if nErr != nil {
						return nil, false, nErr
					}
					rowSeq = seq
					v.Set(crdt.ApplySeqField, a.NewNumberInt(int(seq)))
				}
				if captureDocs && s.engine.MayMatch(properties.Dataset, mid) {
					rowPostDoc = anyencx.Clone(v)
				}
				return v, true, nil
			}))
			if uErr != nil && !errors.Is(uErr, anystore.ErrDocNotFound) {
				_ = tx.Rollback()
				storeLog.Warn("collections: refinalize member failed", zap.String("objectId", mid), zap.Error(uErr))
				abort = true
				break
			}
			if !rowChanged {
				continue
			}
			if rowSeq > 0 {
				if bErr := crdt.BumpMetaApplySeq(txCtx, metaColl, crdt.ApplySeqBump{
					ObjectId: mid,
					SpaceId:  s.spaceId,
					ApplySeq: rowSeq,
				}); bErr != nil {
					_ = tx.Rollback()
					storeLog.Warn("collections: bump meta applySeq failed", zap.String("objectId", mid), zap.Error(bErr))
					abort = true
					break
				}
			}
			updated = append(updated, refinalizedMember{objectId: mid, seq: rowSeq, lops: rowLops, postDoc: rowPostDoc})
		}
		if abort {
			return
		}
		metaTouched := false
		if isLast {
			if s.CollectionParent(collectionId) == targetParent {
				changed, aErr := crdt.AckCollectionParent(txCtx, metaColl, ack)
				if aErr != nil {
					_ = tx.Rollback()
					storeLog.Warn("collections: ack parent after member refinalize", zap.Error(aErr))
					return
				}
				metaTouched = changed
			}
		} else if len(updated) > 0 {
			if dErr := crdt.MarkCollectionParentDirty(txCtx, metaColl, ack); dErr != nil {
				_ = tx.Rollback()
				storeLog.Warn("collections: mark dirty parent during member refinalize", zap.Error(dErr))
				return
			}
			metaTouched = true
		}
		if len(updated) == 0 && !metaTouched {
			_ = tx.Rollback()
			continue
		}
		if len(updated) > 0 {
			// Raised ahead of the commit: an event built once the rows are
			// visible finds the mark above them.
			s.memberPassMaxSeq.Store(updated[len(updated)-1].seq)
		}
		if cErr := tx.Commit(); cErr != nil {
			storeLog.Warn("collections: commit member refinalize failed", zap.Error(cErr))
			return
		}
		if len(updated) > 0 {
			s.dispatchRefinalizedMembersLocked(passCtx, coll, updated)
			if !isLast && s.CollectionParent(collectionId) != targetParent {
				return
			}
		}
	}
}

func scanCollectionMemberIds(txCtx context.Context, coll anystore.Collection, collectionId string) (memberIds []string, err error) {
	iter, err := coll.Find(query.Key{
		Path:   []string{anytype.TypeId, anytype.FieldCollections},
		Filter: query.NewComp(query.CompOpEq, collectionId),
	}).Iter(txCtx)
	if err != nil {
		return nil, err
	}
	defer iter.Close()
	for iter.Next() {
		doc, derr := iter.Doc()
		if derr != nil {
			return nil, derr
		}
		v := doc.Value()
		if v == nil || v.Get(crdt.DeletedAtField) != nil {
			continue
		}
		if id := v.GetString(crdt.IdField); id != "" {
			memberIds = append(memberIds, id)
		}
	}
	if err = iter.Err(); err != nil {
		return nil, err
	}
	return memberIds, nil
}

func (s *Store) finishEmptyMemberPassTx(tx anystore.WriteTx, metaColl anystore.Collection, ack crdt.CollectionParentAck) {
	if s.CollectionParent(ack.CollectionId) != ack.ParentId {
		_ = tx.Rollback()
		return
	}
	changed, err := crdt.AckCollectionParent(tx.Context(), metaColl, ack)
	if err != nil {
		_ = tx.Rollback()
		storeLog.Warn("collections: ack parent on empty member pass", zap.Error(err))
		return
	}
	if !changed {
		_ = tx.Rollback()
		return
	}
	if cErr := tx.Commit(); cErr != nil {
		storeLog.Warn("collections: commit empty member pass ack", zap.Error(cErr))
	}
}

func (s *Store) dispatchRefinalizedMembersLocked(ctx context.Context, coll anystore.Collection, updated []refinalizedMember) {
	epoch := s.eventStoreEpoch(ctx)
	for _, u := range updated {
		if u.seq > 0 {
			if obj := s.PeekLoaded(u.objectId); obj != nil && obj.Controller() != nil {
				obj.Controller().RaiseMaxApplySeq(u.seq)
			}
		}
		if s.engine != nil && s.engine.HasSubscribers() {
			u := u
			scope := subscribe.EventScope{Dataset: properties.Dataset, ObjectId: u.objectId}
			s.engine.OnApplyLazy(scope, func() (subscribe.Event, subscribe.PostValueFn) {
				docVal := u.postDoc
				liveDoc, fErr := coll.FindId(ctx, u.objectId)
				if fErr != nil {
					if errors.Is(fErr, anystore.ErrDocNotFound) {
						return subscribe.Event{}, nil
					}
				} else if liveDoc.Value() == nil || liveDoc.Value().Get(crdt.DeletedAtField) != nil {
					return subscribe.Event{}, nil
				} else if uint64(liveDoc.Value().GetInt(crdt.ApplySeqField)) > u.seq || docVal == nil {
					docVal = anyencx.Clone(liveDoc.Value())
				}
				postValue := func(recordIndex int) (*anyenc.Value, error) {
					if recordIndex != 0 {
						return nil, nil
					}
					if docVal != nil {
						return docVal, nil
					}
					doc, fErr := coll.FindId(ctx, u.objectId)
					if fErr != nil {
						if errors.Is(fErr, anystore.ErrDocNotFound) {
							return nil, nil
						}
						return nil, fErr
					}
					return anyencx.Clone(doc.Value()), nil
				}
				ch := &crdt.Change{
					SpaceId:  s.spaceId,
					ObjectId: u.objectId,
					Dataset:  properties.Dataset,
					ApplySeq: u.seq,
				}
				applied := []crdt.AppliedRecord{{
					Id:        u.objectId,
					Wrote:     true,
					LandedOps: u.lops,
					PostDoc:   docVal,
				}}
				ev := subscribe.BuildAppliedEvent(ch, applied, postValue)
				ev.ApplySeq = u.seq
				ev.StoreEpoch = epoch
				return ev, postValue
			})
		}
	}
	if s.changeSubs.HasSubscribers() {
		s.dispatchPassChangesUnlocked(ctx, coll, updated)
	}
}

func (s *Store) dispatchPassChangesUnlocked(ctx context.Context, coll anystore.Collection, updated []refinalizedMember) {
	s.collectionPassMu.Unlock()
	defer s.collectionPassMu.Lock()
	for _, u := range updated {
		if u.seq == 0 {
			continue
		}
		s.changeSubs.DispatchIf(ObjectChange{ObjectId: u.objectId, ApplySeq: u.seq}, func() bool {
			return s.isPassMemberLive(ctx, coll, u.objectId)
		})
	}
}

func (s *Store) isPassMemberLive(ctx context.Context, coll anystore.Collection, objectId string) bool {
	if _, deleted := s.deletedDefs.Load(objectId); deleted {
		return false
	}
	if liveDoc, fErr := coll.FindId(ctx, objectId); errors.Is(fErr, anystore.ErrDocNotFound) ||
		(fErr == nil && (liveDoc.Value() == nil || liveDoc.Value().Get(crdt.DeletedAtField) != nil)) {
		return false
	}
	if _, deleted := s.deletedDefs.Load(objectId); deleted {
		return false
	}
	return true
}

// storedRoot classifies a head entry by its stored root change.
type storedRoot uint8

const (
	// storedRootMissing marks an entry with no stored root: a heads-only stub.
	storedRootMissing storedRoot = iota
	// storedRootUnverified marks an entry whose stored root fails verification.
	storedRootUnverified
	// storedRootMatch marks an entry whose root carries the inspected change type.
	storedRootMatch
)

// storedTree is one non-deleted, non-system head entry of a storage snapshot.
type storedTree struct {
	heads           []string
	id              string
	lastAddSeq      uint64
	maxStoredAddSeq uint64
	root            storedRoot
}

// storageSnapshot is what one any-sync read transaction holds for an
// inspection; trees of another change type are left out.
type storageSnapshot struct {
	trees []storedTree
	// metaIds lists the space's _meta rows as they were before the
	// storage read.
	metaIds       []string
	inHeads       map[string]struct{}
	excluded      map[string]struct{}
	maxLastAddSeq uint64
}

// parkedChanges summarizes one object's rows of the detached collection.
type parkedChanges struct {
	oldestSec int64
	count     int
}

// maxStoredAddSeq returns the highest add-seq among treeId's attached non-root
// changes, the set a replay walks; 0 when the tree has none.
func maxStoredAddSeq(txCtx context.Context, changes anystorev1.Collection, treeId, rootOrderId string) (uint64, error) {
	iter, err := maxStoredAddSeqQuery(changes, treeId, rootOrderId).Iter(txCtx)
	if err != nil {
		return 0, err
	}
	defer iter.Close()
	if !iter.Next() {
		return 0, iter.Err()
	}
	doc, err := iter.Doc()
	if err != nil {
		return 0, err
	}
	return uint64(doc.Value().GetInt(objecttree.AddSeqKey)), nil
}

// maxStoredAddSeqQuery is one reverse probe of the changes collection's
// (tree, add-seq, order) index. The order bound leaves out the root and the
// unattached rows, which carry no order id.
func maxStoredAddSeqQuery(changes anystorev1.Collection, treeId, rootOrderId string) anystorev1.Query {
	filter := queryv1.And{
		queryv1.Key{Path: []string{objecttree.TreeKey}, Filter: queryv1.NewComp(queryv1.CompOpEq, treeId)},
		queryv1.Key{Path: []string{objecttree.AddSeqKey}, Filter: queryv1.NewComp(queryv1.CompOpGt, 0)},
		queryv1.Key{Path: []string{objecttree.OrderKey}, Filter: queryv1.NewComp(queryv1.CompOpGt, rootOrderId)},
	}
	return changes.Find(filter).Sort("-" + objecttree.AddSeqKey).Limit(1)
}

// eachWrittenPath calls fn with the first two segments of every path
// ops write: an op's own path, or a dotted key of a multi-field $set /
// $unset payload. For a one-segment path second is "".
func eachWrittenPath(ops []crdt.Op, fn func(first, second string)) {
	for i := range ops {
		op := &ops[i]
		switch {
		case len(op.Path) >= 2:
			fn(op.Path[0], op.Path[1])
		case len(op.Path) == 1:
			fn(op.Path[0], "")
		case op.Payload != nil && (op.Type == crdt.OpSet || op.Type == crdt.OpUnset):
			obj, err := op.Payload.Object()
			if err != nil {
				continue
			}
			obj.Visit(func(k []byte, _ *anyenc.Value) {
				first, rest, _ := strings.Cut(string(k), ".")
				second, _, _ := strings.Cut(rest, ".")
				fn(first, second)
			})
		}
	}
}

// noReadKey adds space.ErrNoReadKey to a load error any-sync raised for
// a missing read key; list.ErrNoReadKey stays in the chain.
func noReadKey(err error) error {
	if err == nil || !errors.Is(err, list.ErrNoReadKey) || errors.Is(err, space.ErrNoReadKey) {
		return err
	}
	return fmt.Errorf("%w: %w", space.ErrNoReadKey, err)
}
