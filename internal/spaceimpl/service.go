package spaceimpl

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-sync/app/logger"
	"github.com/anyproto/any-sync/app/ocache"
	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/object/accountdata"
	"github.com/anyproto/any-sync/commonspace/object/acl/list"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/treechangeproto"
	"github.com/anyproto/any-sync/commonspace/object/tree/treestorage"
	"github.com/anyproto/any-sync/commonspace/spacepayloads"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/util/crypto"
	"go.uber.org/zap"

	"github.com/anyproto/any-sync-sdk/handler"
	"github.com/anyproto/any-sync-sdk/internal/anysyncx"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/files/fetch"
	"github.com/anyproto/any-sync-sdk/internal/files/status"
	filestore "github.com/anyproto/any-sync-sdk/internal/files/store"
	"github.com/anyproto/any-sync-sdk/internal/files/upload"
	"github.com/anyproto/any-sync-sdk/internal/inbox"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/readsync"
	"github.com/anyproto/any-sync-sdk/internal/spaceobjects"
	"github.com/anyproto/any-sync-sdk/internal/subscribe"
	"github.com/anyproto/any-sync-sdk/internal/techspace"
	"github.com/anyproto/any-sync-sdk/internal/types"
	"github.com/anyproto/any-sync-sdk/internal/types/spaceindex"
	"github.com/anyproto/any-sync-sdk/space"
)

var storeLog = logger.NewNamed("sdk.spacestore")

// normalizeSpaceType applies the SpaceType allow-list before
// stamping the value into an immutable space header. The
// any-sync-coordinator rejects anything outside its allow-list with
// "unknown space type: <value>", causing periodic headsync to fail
// forever — and since the type is content-addressable into the
// header, you can't fix the space after the fact. Catch it here.
//
// Create mints any.space, which empty means too, and any.organization.
// A space of an organization comes from CreateChild and a 1-1 space is
// derived, so their types are not accepted here.
func normalizeSpaceType(t string) (string, error) {
	switch t {
	case "", space.SpaceTypeAny:
		return space.SpaceTypeAny, nil
	case space.SpaceTypeOrganization:
		return space.SpaceTypeOrganization, nil
	default:
		return "", fmt.Errorf("spaceimpl: %w: %q (allowed: %s, %s or empty)",
			space.ErrBadSpaceType, t, space.SpaceTypeAny, space.SpaceTypeOrganization)
	}
}

// replicationKeyFromSpaceId extracts the base36-encoded replication
// key suffix from a spaceId. Format: `<cid>.<repKey-base36>`.
// Returns 0 when the suffix is missing or unparseable — a defensive
// fallback that produces the legacy ".0" tail.
func replicationKeyFromSpaceId(spaceId string) uint64 {
	dot := strings.LastIndexByte(spaceId, '.')
	if dot <= 0 || dot == len(spaceId)-1 {
		return 0
	}
	v, err := strconv.ParseUint(spaceId[dot+1:], 36, 64)
	if err != nil {
		return 0
	}
	return v
}

// Service implements space.Service backed by the any-sync app and the
// tech-space's space-index. Held by the SDK for its lifetime.
//
// Per-space state — the spaceobjects.Store with its CRDT controllers
// and shared VersionAllocator — is created lazily on first access
// and held for the life of the SDK. The any-sync side of each space
// goes through the App's space cache and may TTL-evict; our store
// stays loaded so live writes don't pay the controller-build cost
// twice.
var errSpaceOffloading = anysyncx.ErrSpaceClosing

type storeBuildMeta struct {
	rec       techspace.SpaceIndexRecord
	hasLookup bool
	recFound  bool
	closing   bool
}

type storeOnceOpts struct {
	checkBuild      func() (storeBuildMeta, error)
	build           func(spaceId string, meta storeBuildMeta) *spaceobjects.Store
	failFastOffload bool
}

type Service struct {
	app     *anysyncx.App
	tsp     *techspace.Service
	indexer space.Indexer
	db      anystore.DB

	// readSyncSvc is the SDK-level read-state sync service, injected
	// by sdk.Open after construction (it needs the tech space open).
	// Guarded by readSyncMu; nil until SetReadSync.
	readSyncMu  sync.RWMutex
	readSyncSvc *readsync.Service

	// extTypes and modules carry through to every per-space Store
	// created by storeFor — each type's handlers and each module's
	// canonical collection are applied alongside the built-in catalog.
	extTypes        []handler.Type
	extCollections  []handler.Collection
	modules         []handler.Module
	datasetVersions map[string]int
	sweeper         *spaceobjects.ReindexSweeper

	// files/fetch/fstore/fqueue are the SDK-level byte-layer services
	// behind every space's Files() surface. Set once by SetFiles right
	// after construction (sdk.Open); nil only in tests that never
	// touch files.
	files  *upload.Service
	fetch  *fetch.Service
	fstore *filestore.Store
	fqueue *status.Queue

	// fileStatusSubs fans queue transitions + local attach events out
	// to per-space Files().SubscribeStatus callbacks.
	fileStatusSubs fileSubs

	mu     sync.Mutex
	stores map[string]*spaceobjects.Store
	allocs map[string]*object.VersionAllocator
	// gapSets holds each space's apply-gap set across store rebuilds
	// (an evict and reload keeps it); an offload drops it.
	gapSets map[string]*spaceobjects.GapSet
	// building holds the done channel of each store build in flight
	// (storeOnce), closed when the build ends: the store is published,
	// or the build panicked (runBuild).
	building map[string]chan struct{}
	// offloading holds the done channel of each space offload in flight
	// (OffloadSpace), closed once its CRDT collections and per-space DB
	// sweep finishes so storeOnce never builds into a mid-sweep drop.
	offloading map[string]chan struct{}
	// techSpace is the restricted handle over the tech space, built on
	// first Get(techSpaceId). One instance per process: its bundles
	// API holds per-id install locks.
	techSpace *techSpace
	// derivations holds the request behind every space id DeriveId or
	// Derive computed in this process. Get builds missing storage from it.
	derivations map[string]space.DeriveRequest

	// spaceIndexIds caches the deterministic spaceIndex object id per
	// spaceId so SetMetadata / Info-side reads don't re-derive on every
	// call. Populated by ensureSpaceIndexWiring.
	spaceIndexIds map[string]string

	// spaceIndexWatchers holds one watcher per loaded spaceId; the
	// watcher subscribes to the spaceIndex object's properties dataset
	// and forwards converged state into the Indexer. Lifetime: until
	// SDK.Close (mirrors the members-watcher sticky lifecycle).
	spaceIndexWatchers map[string]*spaceIndexWatcher
	// oneToOneKeyWatchers holds one identity-key watcher per loaded
	// one-to-one spaceId (onetoone_keys.go).
	oneToOneKeyWatchers map[string]*oneToOneKeysWatcher
	// oneToOnePublishing holds the spaceIds with an identity-key
	// publish in flight (one per space at a time).
	oneToOnePublishing map[string]struct{}
	// accountMirrors holds one account-values mirror per loaded
	// spaceId — the tech-space → target-space apply side of
	// account-scoped values (see accountmirror.go).
	accountMirrors map[string]*accountMirror

	// memberWatchers holds one members poller per loaded spaceId. Like
	// the spaceIndex/account watchers above it's a Service-level
	// singleton: the SDK mints a fresh spaceImpl (and membersAPI) on
	// every Get/Create/Derive, so without this the first members
	// Subscribe/Query on each handle would spawn its own never-reaped
	// watcher (two goroutines) — they only stop at SDK.Close. Keyed by
	// spaceId so all handles for one space share a single watcher.
	memberWatchers map[string]*memberWatcher

	// aclMirrorWatchers holds one ACL mirror per loaded spaceId
	// (see aclmirror_watcher.go) — ACL state → the tech-space row's
	// `push` + `ownRole` fields. Same sticky Service-level-singleton
	// lifecycle as the watchers above.
	aclMirrorWatchers map[string]*aclMirrorWatcher

	// aclMuxes fans each space's single syncacl AclUpdater slot out to
	// its subscribers (member + ACL mirror watchers) — see aclkick.go.
	aclMuxes map[string]*aclKickMux

	// watchers tracks every active members poller across all loaded
	// spaceImpls so SDK shutdown can drain them deterministically.
	watchers watcherRegistry

	// seedWG / seedCtx track the fire-and-forget background goroutines
	// the service owns: the spaceIndex lazy-seeds (goSeed) and the boot
	// identity-profile resolve (ResolveIdentityProfilesAsync). Close
	// cancels seedCtx and waits on seedWG so no background work is
	// still touching the store / tech space when the SDK tears them
	// down. closing (under mu) stops new work from being spawned
	// during shutdown.
	seedWG     sync.WaitGroup
	seedCtx    context.Context
	seedCancel context.CancelFunc
	closing    bool

	// Deletion reconciler: a background loop that drives locally-deleted
	// spaces to the coordinator (signed SpaceDelete) and offloads spaces
	// the coordinator reports gone. delKick wakes it immediately after a
	// local Delete; otherwise it ticks on deletionReconcileInterval.
	// Started by StartDeletionReconciler once the tech space is open;
	// delCancel/delWG are drained in Close before watchers.stopAll.
	delCancel context.CancelFunc
	delWG     sync.WaitGroup
	delKick   chan struct{}

	// Join controller: a background loop that drives joiner-side
	// post-acceptance loading. For each tech-space row that reads
	// StatusJoining it runs an any-sync ACL waiter; on acceptance it
	// loads the space and flips the row to active, on decline it marks
	// it ended. joinKick wakes it immediately after a local Join /
	// CancelJoin and on every tech-space index change (a joining row
	// synced in from another device); otherwise it ticks on
	// joinReconcileInterval. joinWaiters holds the live waiter per
	// spaceId (guarded by mu), like memberWatchers; joinProbes is the
	// per-row throttle on chain probes a kick-driven pass may run.
	// joinCtx is the loop's context, shared by the background loads it
	// spawns from other goroutines; joinCancel/joinWG are drained in
	// Close.
	joinCtx     context.Context
	joinCancel  context.CancelFunc
	joinWG      sync.WaitGroup
	joinKick    chan struct{}
	joinWaiters map[string]*joinWaiter
	joinProbes  map[string]time.Time

	// pendingLoads dedups the join controller's background load
	// goroutines per spaceId (guarded by mu): the accepted-invite /
	// guest pull-until-available loads (no ACL waiter — the account or
	// the shared guest identity is already a member) and the accepted
	// join loads.
	pendingLoads map[string]struct{}

	// vouches holds the space ids a create or an accepted join lets load
	// before their row says so; see vouch.
	vouches vouchSet

	// pushKeys caches the per-space derived push-notification keys —
	// see push.go (PushKeys).
	pushKeys pushKeyCache

	// onSpaceBorn, when set, is called with the space id after every
	// successful Create/Derive. The SDK marks such spaces clean for the
	// close-time watermark snapshot: the author device materializes its
	// own writes by definition. Guarded by mu; set once from sdk.Open.
	onSpaceBorn func(spaceId string)
	// onSpaceOffloaded, when set, is called with the space id before an
	// offload drops the space's collections. Guarded by mu; set once from
	// sdk.Open.
	onSpaceOffloaded func(spaceId string)

	// One-to-one inbox (Layer-2 discovery, docs/one-to-one-spaces.md). inboxNotifier is the
	// receive worker (coordinator push + poll → RegisterIncoming); the
	// invite* fields drive the send-retry loop that (re)delivers
	// initiated-1-1 notifications. Wired and started by StartOneToOneInbox
	// (from sdk.Open, after the tech space opens); drained in Close. Nil /
	// inert when the inbox transport is unavailable.
	inboxNotifier *inbox.Notifier
	inviteCtx     context.Context
	inviteCancel  context.CancelFunc
	inviteWG      sync.WaitGroup
	inviteKick    chan struct{}
}

// New returns a Service ready to be returned via SDK.Spaces(). The
// db argument is the shared SDK DB where CRDT collections live.
// extTypes must already have been validated by
// spaceobjects.ValidateExternalTypes at the SDK boundary. indexer is
// the seam through which the tech-space mirrors converged in-space
// spaceIndex state into its rows; usually tsp itself (which
// satisfies space.Indexer).
func New(app *anysyncx.App, tsp *techspace.Service, indexer space.Indexer, db anystore.DB, extTypes []handler.Type, extCollections []handler.Collection, modules []handler.Module) *Service {
	s := &Service{
		app:                 app,
		tsp:                 tsp,
		indexer:             indexer,
		db:                  db,
		extTypes:            extTypes,
		extCollections:      extCollections,
		modules:             modules,
		sweeper:             spaceobjects.NewReindexSweeper(),
		stores:              make(map[string]*spaceobjects.Store),
		allocs:              make(map[string]*object.VersionAllocator),
		gapSets:             make(map[string]*spaceobjects.GapSet),
		building:            make(map[string]chan struct{}),
		offloading:          make(map[string]chan struct{}),
		derivations:         make(map[string]space.DeriveRequest),
		spaceIndexIds:       make(map[string]string),
		spaceIndexWatchers:  make(map[string]*spaceIndexWatcher),
		oneToOneKeyWatchers: make(map[string]*oneToOneKeysWatcher),
		oneToOnePublishing:  make(map[string]struct{}),
		accountMirrors:      make(map[string]*accountMirror),
		memberWatchers:      make(map[string]*memberWatcher),
		aclMirrorWatchers:   make(map[string]*aclMirrorWatcher),
		aclMuxes:            make(map[string]*aclKickMux),
		delKick:             make(chan struct{}, 1),
		joinKick:            make(chan struct{}, 1),
		joinWaiters:         make(map[string]*joinWaiter),
		joinProbes:          make(map[string]time.Time),
		pendingLoads:        make(map[string]struct{}),
		inviteKick:          make(chan struct{}, 1),
	}
	s.seedCtx, s.seedCancel = context.WithCancel(context.Background())
	app.OnChildSign(s.childSignAnswered, s.recordedRow)
	app.SetOwnFn(s.ownsOrMayOwn)
	app.OnNodeRound(s.nodeRound)
	app.SetSpaceHooks(s)
	s.startJoinController()
	// Wire the Total source for the sync-status rollup. The rollup
	// loop reads the per-space `objects` row count via the live Store
	// to compute Synced/Total. nil-store cases (querying status for
	// a space before storeFor has run) report 0, which is correct.
	if ss := app.SyncStatus(); ss != nil {
		ss.SetTotalFn(func(spaceId string) int {
			s.mu.Lock()
			store := s.stores[spaceId]
			s.mu.Unlock()
			if store == nil {
				return 0
			}
			return store.RegularObjectCount(context.Background())
		})
		ss.SetHasTreeFn(s.hasLiveTree)
	}
	return s
}

// hasLiveTree reports whether this device stores treeId's content in
// spaceId (Store.HoldsTree). It backs a context-free status read, so it
// never loads a space: a space with no store yet, or not loaded, holds
// no tree it can vouch for.
func (s *Service) hasLiveTree(spaceId, treeId string) bool {
	var store *spaceobjects.Store
	if s.tsp != nil && spaceId == s.tsp.SpaceId() {
		store = s.tsp.Store()
	} else {
		store = s.peekStore(spaceId)
	}
	if store == nil {
		return false
	}
	return store.HoldsTree(context.Background(), treeId)
}

// SetFiles wires the SDK-level files byte-layer services. Called once
// from sdk.Open before any Space handle is handed out.
func (s *Service) SetFiles(up *upload.Service, fe *fetch.Service, st *filestore.Store, q *status.Queue) {
	s.files, s.fetch, s.fstore, s.fqueue = up, fe, st, q
}

// SetDatasetVersions configures runtime dataset version overrides before spaces load.
func (s *Service) SetDatasetVersions(v map[string]int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(v) == 0 {
		s.datasetVersions = nil
		return
	}
	s.datasetVersions = maps.Clone(v)
}

// filesStore returns the local payload store (nil-safe accessor for
// the Files surface).
func (s *Service) filesStore() *filestore.Store { return s.fstore }

// storeFor returns the per-space spaceobjects.Store, building it on
// first access. The allocator is also lazily created and shared
// across all objects in this space. First-touch also triggers a
// drain of the per-space _detached collection — picks up any
// changes whose missing shortIds landed during a previous session.
func (s *Service) storeFor(spaceId string) *spaceobjects.Store {
	return s.storeOnce(spaceId, s.buildStore)
}

func (s *Service) storeForSync(ctx context.Context, spaceId string) (*spaceobjects.Store, error) {
	return s.storeOnceCtx(ctx, spaceId, storeOnceOpts{
		checkBuild:      func() (storeBuildMeta, error) { return s.checkSpaceStoreBuild(ctx, spaceId) },
		build:           s.buildStoreWithMeta,
		failFastOffload: true,
	})
}

// storeOnce returns spaceId's Store, running build once on first
// access. The build does DB work (the store constructor opens the
// read-state collections, the applySeq backfill writes), so it runs
// outside s.mu: one builder per space, callers for the same space
// wait on its done channel (building), every other s.mu user
// proceeds.
func (s *Service) storeOnce(spaceId string, build func(spaceId string, closing bool) *spaceobjects.Store) *spaceobjects.Store {
	st, _ := s.storeOnceCtx(context.Background(), spaceId, storeOnceOpts{
		build: func(id string, meta storeBuildMeta) *spaceobjects.Store {
			return build(id, meta.closing)
		},
	})
	return st
}

func (s *Service) storeOnceCtx(ctx context.Context, spaceId string, opts storeOnceOpts) (*spaceobjects.Store, error) {
	for {
		if opts.failFastOffload {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		s.mu.Lock()
		if opts.failFastOffload && (s.closing || s.offloading[spaceId] != nil) {
			s.mu.Unlock()
			return nil, errSpaceOffloading
		}
		if done, ok := s.offloading[spaceId]; ok {
			s.mu.Unlock()
			select {
			case <-done:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		if st, ok := s.stores[spaceId]; ok {
			s.mu.Unlock()
			return st, nil
		}
		if done, ok := s.building[spaceId]; ok {
			s.mu.Unlock()
			select {
			case <-done:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		done := make(chan struct{})
		s.building[spaceId] = done
		closing := s.closing
		s.mu.Unlock()

		var meta storeBuildMeta
		if opts.checkBuild != nil {
			var buildErr error
			if closing {
				buildErr = errSpaceOffloading
			} else {
				meta, buildErr = opts.checkBuild()
			}
			if buildErr != nil {
				s.mu.Lock()
				delete(s.building, spaceId)
				close(done)
				s.mu.Unlock()
				return nil, buildErr
			}
		}

		meta.closing = closing
		st := s.runBuild(spaceId, done, func() *spaceobjects.Store {
			return opts.build(spaceId, meta)
		})

		s.mu.Lock()
		closed := s.closing
		if closed {
			// Only idle goroutines run on the store, so this is quick;
			// waiters get it closed. Store.Close is idempotent for
			// closeStores' own pass.
			_ = st.Close()
		}
		s.stores[spaceId] = st
		delete(s.building, spaceId)
		close(done)
		s.mu.Unlock()
		if closed {
			if opts.failFastOffload {
				return nil, errSpaceOffloading
			}
			return st, nil
		}
		// Converge any pending re-index in the background instead of waiting
		// for every object to be opened (spaceobjects/reindex.go). No-op when
		// no handler version changed.
		st.StartReindexSweep()
		// Shared datasets' declared indexes missing from a previous run.
		st.StartIndexSync()
		// Kick the drainer once so prior-session parked rows whose
		// dependencies have since landed get picked up on first touch.
		st.NotifyDrainer(types.DataVersionPair{})
		return st, nil
	}
}

// runBuild runs build for spaceId. A panicking build drops its
// building entry and closes done, so its waiters rebuild instead of
// waiting forever; the panic propagates to the builder's caller.
func (s *Service) runBuild(spaceId string, done chan struct{}, build func() *spaceobjects.Store) *spaceobjects.Store {
	built := false
	defer func() {
		if built {
			return
		}
		s.mu.Lock()
		delete(s.building, spaceId)
		close(done)
		s.mu.Unlock()
	}()
	st := build()
	built = true
	return st
}

// waitOffloads blocks until every space offload in flight at the call
// has finished its collection sweep.
func (s *Service) waitOffloads() {
	s.mu.Lock()
	offloading := slices.Collect(maps.Values(s.offloading))
	s.mu.Unlock()
	for _, done := range offloading {
		<-done
	}
}

// waitStoreBuilds blocks until every store build in flight at the call
// has ended (published, or panicked). Builds that start later are not
// covered.
func (s *Service) waitStoreBuilds() {
	s.mu.Lock()
	building := make([]chan struct{}, 0, len(s.building))
	for _, done := range s.building {
		building = append(building, done)
	}
	s.mu.Unlock()
	for _, done := range building {
		<-done
	}
}

// awaitBuildLocked returns once no build of spaceId's store is in
// flight. Called and returns with s.mu held; the lock is dropped while
// waiting.
func (s *Service) awaitBuildLocked(spaceId string) {
	for {
		done, ok := s.building[spaceId]
		if !ok {
			return
		}
		s.mu.Unlock()
		<-done
		s.mu.Lock()
	}
}

// awaitOffloadLocked returns once no offload of spaceId is in flight.
// Called and returns with s.mu held; the lock is dropped while waiting.
func (s *Service) awaitOffloadLocked(spaceId string) {
	for {
		done, ok := s.offloading[spaceId]
		if !ok {
			return
		}
		s.mu.Unlock()
		<-done
		s.mu.Lock()
	}
}

// buildStore constructs spaceId's Store and primes it. Runs outside
// s.mu (storeOnce). closing hands back the store with only the global
// gate set; storeOnce closes it on publish.
func (s *Service) buildStore(spaceId string, closing bool) *spaceobjects.Store {
	return s.buildStoreWithMeta(spaceId, storeBuildMeta{closing: closing})
}

func (s *Service) buildStoreWithMeta(spaceId string, meta storeBuildMeta) *spaceobjects.Store {
	alloc := object.NewVersionAllocator("")
	s.mu.Lock()
	if s.allocs == nil {
		s.allocs = make(map[string]*object.VersionAllocator)
	}
	s.allocs[spaceId] = alloc
	dsVersions := s.datasetVersions
	s.mu.Unlock()
	var (
		selectiveTypes []string
		signKey        crypto.PrivKey
	)
	if s.app != nil {
		selectiveTypes = s.app.SelectiveTreeTypes()
		if keys := s.app.AccountKeys(); keys != nil {
			signKey = keys.SignKey
		}
	}
	st := spaceobjects.NewStore(spaceobjects.StoreConfig{
		App:             s.app,
		DB:              s.db,
		SignKey:         signKey,
		SpaceId:         spaceId,
		Alloc:           alloc,
		ExtTypes:        s.extTypes,
		ExtCollections:  s.extCollections,
		Modules:         s.modules,
		SelectiveTypes:  selectiveTypes,
		Sweeper:         s.sweeper,
		DatasetVersions: dsVersions,
	})
	st.SetGapSet(s.gapSetFor(spaceId))
	// Account-wide gate: once the tech space carries a CRDT version
	// above this SDK's, every synced write fails with
	// space.ErrCRDTVersionNewer (techspace.Service.WriteGate).
	if s.tsp != nil {
		st.SetGlobalGate(s.tsp.WriteGate)
	}
	if meta.closing {
		return st
	}
	// Read-only gate on every user-authored synced write
	// (Object.LocalWrite, Store.Create). Guest-mode is fixed for the
	// store's lifetime — a key refresh tears the runtime down — so it
	// seeds once here; ACL role changes (reader) are maintained
	// event-driven by the per-space ACL mirror (mirrorWriteGate).
	if s.tsp != nil {
		var (
			rec techspace.SpaceIndexRecord
			ok  bool
		)
		if meta.hasLookup {
			rec, ok = meta.rec, meta.recFound
		} else {
			rec, ok = s.tsp.Get(context.Background(), spaceId)
		}
		if ok && rec.GuestKey != "" {
			st.SetWriteGateErr(space.ErrReadOnlySpace)
		}
	}
	st.SetUpgradeHook(func() {
		s.kickAclMirror(spaceId)
	})
	if err := st.InitUpgradeGate(context.Background()); err != nil {
		storeLog.Warn("init upgrade gate failed", zap.String("spaceId", spaceId), zap.Error(err))
	}
	// A purged object's file leftovers (index entries, live file
	// queries) clear with it.
	st.SetPurgeHook(func(ctx context.Context, objectId string) {
		s.purgeFileLeftovers(ctx, spaceId, st, objectId)
	})
	// Resolve the read-sync service lazily: stores can be created
	// before sdk.Open injects it, and untracked spaces never call it.
	st.SetSeedHeadsProvider(func(ctx context.Context, objectId string) ([][]string, error) {
		rs := s.readSync()
		if rs == nil {
			return nil, nil
		}
		return rs.PublishedFrontiers(ctx, spaceId, objectId)
	})
	// Drain the one-off applySeq backfill BEFORE publishing the store, so
	// no apply or consumer read ever triggers the backfill's WriteTx from
	// inside the applySeqMeta sync.Once. That lazy path otherwise
	// lock-order-inverts against any-store's write mutex (an apply holds
	// writeMu then wants the Once; a concurrent ChangedObjects holds the
	// Once then wants writeMu) and deadlocks. storeOnce runs one build
	// per space and its caller never holds the write mutex, so forcing
	// the backfill here is the safe, race-free place. Best-effort: a
	// transient error is cached by the Once and resurfaces on the next
	// feed read.
	if err := st.EnsureApplySeq(context.Background()); err != nil {
		storeLog.Warn("eager applySeq seed failed", zap.String("spaceId", spaceId), zap.Error(err))
	}
	return st
}

// StoreFor returns the per-space spaceobjects.Store, building it on
// first access. Exposed for callers outside the package (e.g. the
// spacesync catch-up driver invoked from SDK.Open) that need the
// store handle without going through Get / Create / Derive.
func (s *Service) StoreFor(spaceId string) *spaceobjects.Store { return s.storeFor(spaceId) }

// HandleForTest returns the handle of spaceId with no load of the
// space and no read of its row. Test seam.
func (s *Service) HandleForTest(spaceId string) space.Space {
	return newSpace(spaceId, s.app, s.tsp, s.storeFor(spaceId), s)
}

// StoreForReadSync returns spaceId's Store for background read-state sync,
// failing fast while spaceId is offloading or deleted so a late KV merge
// never resurrects a dead space's Store after OffloadSpace releases its barrier.
func (s *Service) StoreForReadSync(ctx context.Context, spaceId string) (*spaceobjects.Store, error) {
	return s.storeForSync(ctx, spaceId)
}

// Sweeper returns the shared background ReindexSweeper across stores.
func (s *Service) Sweeper() *spaceobjects.ReindexSweeper { return s.sweeper }

// ApplyGapCount is the number of spaceId's objects with a stored
// change that may be unapplied (spaceobjects.GapSet), 0 for a space
// never loaded this session.
func (s *Service) ApplyGapCount(spaceId string) int {
	s.mu.Lock()
	g := s.gapSets[spaceId]
	s.mu.Unlock()
	if g == nil {
		return 0
	}
	return g.Count()
}

// gapSetFor returns spaceId's gap set, creating it on first use.
func (s *Service) gapSetFor(spaceId string) *spaceobjects.GapSet {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.gapSets == nil {
		s.gapSets = make(map[string]*spaceobjects.GapSet)
	}
	g, ok := s.gapSets[spaceId]
	if !ok {
		g = spaceobjects.NewGapSet()
		s.gapSets[spaceId] = g
	}
	return g
}

// dropGapSet forgets spaceId's gap set: the space's state is gone.
func (s *Service) dropGapSet(spaceId string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.gapSets, spaceId)
}

// peekStore returns spaceId's Store only if already built — never
// constructs. Used by watchers that must not create runtime state.
func (s *Service) peekStore(spaceId string) *spaceobjects.Store {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stores[spaceId]
}

func (s *Service) kickAclMirror(spaceId string) {
	s.mu.Lock()
	w := s.aclMirrorWatchers[spaceId]
	s.mu.Unlock()
	if w != nil {
		w.resetAndKick()
	}
}

// ReconcileUpgradeFlags synchronizes device-local upgradeRequired flags on tech-space rows against persisted space:<id> _meta.uv marks at boot.
func (s *Service) ReconcileUpgradeFlags(ctx context.Context) {
	if s == nil || s.tsp == nil || s.db == nil {
		return
	}
	recs, err := s.tsp.List(ctx)
	if err != nil || len(recs) == 0 {
		return
	}
	metaColl, err := s.db.OpenCollection(ctx, crdt.MetaCollectionName)
	if errors.Is(err, anystore.ErrCollectionNotFound) {
		for _, rec := range recs {
			if rec.UpgradeRequired {
				_, _ = s.tsp.SetUpgradeRequired(ctx, rec.Id, false)
			}
		}
		return
	}
	if err != nil {
		return
	}
	for _, rec := range recs {
		if rec.IsDeleted() {
			continue
		}
		storedUV, lerr := crdt.LoadSpaceUpgradeMarks(ctx, metaColl, rec.Id)
		if lerr != nil {
			continue
		}
		if !rec.UpgradeRequired && len(storedUV) == 0 {
			continue
		}
		st := s.StoreFor(rec.Id)
		if err := st.InitUpgradeGate(ctx); err != nil {
			continue
		}
		want := st.UpgradeRequired()
		if rec.UpgradeRequired != want {
			_, _ = s.tsp.SetUpgradeRequired(ctx, rec.Id, want)
		}
	}
}

// SetOnSpaceBorn registers the successful-Create/Derive hook (see the
// onSpaceBorn field). Called once from sdk.Open.
func (s *Service) SetOnSpaceBorn(fn func(spaceId string)) {
	s.mu.Lock()
	s.onSpaceBorn = fn
	s.mu.Unlock()
}

// SetOnSpaceOffloaded registers the offload hook (see the
// onSpaceOffloaded field). Called once from sdk.Open.
func (s *Service) SetOnSpaceOffloaded(fn func(spaceId string)) {
	s.mu.Lock()
	s.onSpaceOffloaded = fn
	s.mu.Unlock()
}

// spaceOffloaded fires the onSpaceOffloaded hook, if any.
func (s *Service) spaceOffloaded(spaceId string) {
	s.mu.Lock()
	fn := s.onSpaceOffloaded
	s.mu.Unlock()
	if fn != nil {
		fn(spaceId)
	}
}

// spaceBorn fires the onSpaceBorn hook, if any.
func (s *Service) spaceBorn(spaceId string) {
	s.mu.Lock()
	fn := s.onSpaceBorn
	s.mu.Unlock()
	if fn != nil {
		fn(spaceId)
	}
}

// SetReadSync injects the SDK-level read-state sync service. Called
// once from sdk.Open after the tech space is up.
func (s *Service) SetReadSync(rs *readsync.Service) {
	s.readSyncMu.Lock()
	s.readSyncSvc = rs
	s.readSyncMu.Unlock()
}

func (s *Service) readSync() *readsync.Service {
	s.readSyncMu.RLock()
	defer s.readSyncMu.RUnlock()
	return s.readSyncSvc
}

// accountMirror returns the live account-values mirror for spaceId,
// or nil before the space's wiring ran. Used by Properties.Set's
// account route for the inline read-your-writes replay.
func (s *Service) accountMirror(spaceId string) *accountMirror {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.accountMirrors[spaceId]
}

// ensureSpaceIndexWiring is idempotent per spaceId: on first call it
// derives the deterministic spaceIndex object id, caches it, and
// spawns a spaceIndexWatcher that mirrors the converged in-space
// state into the tech-space row through the Indexer. Subsequent
// calls for the same spaceId return the cached id without rewiring.
//
// Called from every load path (Create / Get / Derive / OneToOne).
// Failures to derive the id are returned as errors so the caller
// can surface them — without an id, neither SetMetadata nor the
// mirror can target the right tree.
func (s *Service) ensureSpaceIndexWiring(ctx context.Context, spaceId string) (string, error) {
	s.mu.Lock()
	if id, ok := s.spaceIndexIds[spaceId]; ok {
		s.mu.Unlock()
		return id, nil
	}
	s.mu.Unlock()

	handle, err := s.app.GetSpace(ctx, spaceId)
	if err != nil {
		return "", fmt.Errorf("spaceimpl: ensureSpaceIndexWiring: %w", err)
	}
	objectId, err := spaceIndexTreeId(spaceId)
	if err != nil {
		return "", err
	}

	s.mu.Lock()
	if existing, ok := s.spaceIndexIds[spaceId]; ok {
		s.mu.Unlock()
		return existing, nil
	}
	s.spaceIndexIds[spaceId] = objectId
	store := s.stores[spaceId]
	s.mu.Unlock()

	// Tell the sync-status tracker to ignore this tree — the
	// spaceIndex is a derived per-space metadata object, not a
	// user-visible regular object, so it shouldn't contribute to
	// the Pending count.
	if ss := s.app.SyncStatus(); ss != nil {
		ss.For(spaceId).AddExcluded(objectId)
	}

	// Spawn the watcher outside the lock — newSpaceIndexWatcher does
	// the initial reconcile read which may take any-store latency.
	if store != nil && s.indexer != nil {
		w := newSpaceIndexWatcher(ctx, store, s.indexer, spaceId, objectId)
		s.mu.Lock()
		if _, dup := s.spaceIndexWatchers[spaceId]; dup {
			// Race: another goroutine wired concurrently. Stop the
			// extra one so we don't leak. Cheap — the duplicate's
			// reconcile already ran and is harmless.
			s.mu.Unlock()
			w.stop()
		} else {
			s.spaceIndexWatchers[spaceId] = w
			s.watchers.register(w)
			s.mu.Unlock()
		}
	}

	// One-to-one key exchange: the peer's identityKeys row → the
	// identities directory (onetoone_keys.go). Same dedup dance; the
	// initial pass runs inside newOneToOneKeysWatcher.
	if store != nil && s.tsp != nil && s.isOneToOne(ctx, spaceId) {
		s.mu.Lock()
		_, dup := s.oneToOneKeyWatchers[spaceId]
		s.mu.Unlock()
		if !dup {
			w := newOneToOneKeysWatcher(ctx, s, store, spaceId, objectId)
			s.mu.Lock()
			if _, raced := s.oneToOneKeyWatchers[spaceId]; raced {
				s.mu.Unlock()
				w.stop()
			} else {
				s.oneToOneKeyWatchers[spaceId] = w
				s.watchers.register(w)
				s.mu.Unlock()
			}
		}
	}

	// Account-values mirror: tech-space carrier → this space's objects
	// rows. Same dedup dance; the initial re-mirror runs inside
	// newAccountMirror.
	if store != nil && s.tsp != nil {
		s.mu.Lock()
		_, dup := s.accountMirrors[spaceId]
		s.mu.Unlock()
		if !dup {
			if m := newAccountMirror(ctx, store, s.tsp, spaceId); m != nil {
				s.mu.Lock()
				if _, raced := s.accountMirrors[spaceId]; raced {
					s.mu.Unlock()
					m.stop()
				} else {
					s.accountMirrors[spaceId] = m
					s.watchers.register(m)
					s.mu.Unlock()
				}
			}
		}
	}

	// ACL mirror: ACL state → this space's tech-space row `push` +
	// `ownRole` fields (aclmirror_watcher.go). Unwound when the space
	// was torn down while it was wired (spaceIndexIds entry gone).
	s.ensureAclMirror(spaceId, handle.Inner().Acl(), func() bool {
		_, live := s.spaceIndexIds[spaceId]
		return live
	})
	return objectId, nil
}

// ensureAclMirror starts spaceId's ACL mirror watcher, once per loaded
// lifetime of the space, and registers it on the space's ACL kick
// fan-out so read-key rotations and permission changes land promptly.
// The initial mirror pass is primed inside newAclMirrorWatcher. live is
// asked under s.mu once the watcher is wired: the wiring runs outside
// the lock, and closeSpaceRuntime stops watchers and clears the maps
// under it, so a watcher wired for a space torn down meanwhile is
// unwound.
func (s *Service) ensureAclMirror(spaceId string, acl list.AclList, live func() bool) {
	if s.tsp == nil {
		return
	}
	s.mu.Lock()
	if s.closing || s.offloading[spaceId] != nil || !live() {
		s.mu.Unlock()
		return
	}
	if _, dup := s.aclMirrorWatchers[spaceId]; dup {
		s.mu.Unlock()
		return
	}
	w := newAclMirrorWatcher(s, spaceId)
	s.aclMirrorWatchers[spaceId] = w
	s.watchers.register(w)
	s.mu.Unlock()
	w.start()
	var mux *aclKickMux
	if acl != nil {
		mux = s.aclKickFanout(spaceId, acl)
		mux.add(w)
		// Close the wiring gap: the primed mirror pass may already have
		// read ACL state BEFORE the mux subscription above — an ACL
		// record applied in that window produced no kick, and on a
		// quiet space nothing else ever would. One post-subscribe kick
		// re-mirrors from current state; coalescing makes it free when
		// the primed pass hasn't run yet.
		w.kick()
	}
	s.mu.Lock()
	if !s.closing && s.offloading[spaceId] == nil && live() {
		s.mu.Unlock()
		return
	}
	if s.aclMirrorWatchers[spaceId] == w {
		delete(s.aclMirrorWatchers, spaceId)
	}
	s.mu.Unlock()
	if mux != nil {
		mux.remove(w)
	}
	s.watchers.unregister(w)
	w.stop()
}

// StartAclMirror starts the ACL mirror watcher of a loaded space
// without the rest of the wiring a Get does. The boot pass calls it for
// every space it loads after building its store so OwnRole, push keys,
// and pending child key rotations (rotation.go) stay current without
// waiting for a Get.
func (s *Service) StartAclMirror(ctx context.Context, spaceId string) {
	handle, ok := s.app.PickSpace(ctx, spaceId)
	if !ok {
		return
	}
	s.ensureAclMirror(spaceId, handle.Inner().Acl(), func() bool {
		_, live := s.stores[spaceId]
		return live
	})
}

// effectiveOwnRole returns this account's live ACL permission when
// rec.Id is loaded in memory (for non-guest-key rows), falling back to
// rec.OwnRole when the space is unloaded.
func (s *Service) effectiveOwnRole(rec techspace.SpaceIndexRecord) space.Permission {
	if rec.GuestKey != "" {
		if rec.OwnRole != space.PermissionNone {
			return rec.OwnRole
		}
		return space.PermissionGuest
	}
	if s.app != nil {
		if h, ok := s.app.PeekSpace(rec.Id); ok {
			if acl := h.Inner().Acl(); acl != nil {
				acl.RLock()
				state := acl.AclState()
				role := fromAclPermissions(state.Permissions(state.Identity()))
				acl.RUnlock()
				return role
			}
		}
	}
	return rec.OwnRole
}

// spaceIndexTreeId is the id of spaceId's derived spaceIndex tree, a
// pure function of the space id. An id lookup, not a creation: the
// builder's creation rules do not apply, the pure root derivation does.
func spaceIndexTreeId(spaceId string) (string, error) {
	root, err := objecttree.DeriveObjectTreeRoot(objecttree.ObjectTreeDerivePayload{
		ChangePayload: []byte(spaceindex.WellKnownDeriveSeed),
		SpaceId:       spaceId,
		IsEncrypted:   true,
	}, nil)
	if err != nil {
		return "", fmt.Errorf("spaceimpl: derive spaceIndex tree id: %w", err)
	}
	return root.Id, nil
}

// spaceIndexObjectIdFor returns the cached spaceIndex object id for
// spaceId, deriving on demand if ensureSpaceIndexWiring hasn't run
// yet. Used by SetMetadata to address the spaceIndex tree without
// requiring the caller to have hit a load path that wires first.
func (s *Service) spaceIndexObjectIdFor(ctx context.Context, spaceId string) (string, error) {
	s.mu.Lock()
	id, ok := s.spaceIndexIds[spaceId]
	s.mu.Unlock()
	if ok {
		return id, nil
	}
	return s.ensureSpaceIndexWiring(ctx, spaceId)
}

// Create creates a new space owned by the authenticated account, of
// the type req.SpaceType names, and writes its space-index entry into
// the tech space.
func (s *Service) Create(ctx context.Context, req space.CreateRequest) (space.Space, error) {
	return s.create(ctx, req, "")
}

// create builds a space owned by the authenticated account and its
// space-index entry. With parentSpaceId the space is a child of that
// organization, whatever req.SpaceType says: the header carries the
// child type and names the parent, and the space takes the parent's
// replication key.
func (s *Service) create(ctx context.Context, req space.CreateRequest, parentSpaceId string) (space.Space, error) {
	keys := s.app.AccountKeys()
	if keys == nil {
		return nil, errors.New("spaceimpl: anysyncx app has no account keys")
	}

	readKey, err := crypto.NewRandomAES()
	if err != nil {
		return nil, fmt.Errorf("spaceimpl: random read key: %w", err)
	}
	metadataKey, _, err := crypto.GenerateEd25519Key(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("spaceimpl: metadata key: %w", err)
	}

	spaceType := space.SpaceTypeOrganizationSpace
	if parentSpaceId == "" {
		if spaceType, err = normalizeSpaceType(req.SpaceType); err != nil {
			return nil, err
		}
	}

	// Reuse the tech-space's replication key so all spaces for this
	// account land on the same coordinator shard. The tech space is
	// derived deterministically from the account key, so its repKey
	// is the canonical per-account value (per docs/space.md
	// § "Replication key"). A child lives on its parent's nodes instead.
	replicationKeySource := s.tsp.SpaceId()
	if parentSpaceId != "" {
		replicationKeySource = parentSpaceId
	}
	// Owner metadata in the ACL root is the owner's metadata symkey only,
	// so joiners learn the key and resolve the owner's profile from
	// identityRepo (no inline name/icon on the ACL).
	ownerMeta, err := encodeSelfSymKeyMetadata(keys.SignKey)
	if err != nil {
		return nil, fmt.Errorf("spaceimpl: derive metadata key: %w", err)
	}
	payload := spacepayloads.SpaceCreatePayload{
		SigningKey:  keys.SignKey,
		MasterKey:   keys.SignKey,
		ReadKey:     readKey,
		MetadataKey: metadataKey,
		Metadata:    ownerMeta,
		SpaceType:   spaceType,
		// any.* headers are files-v2 only (coordinator-enforced).
		FileProtoVersion: spacesyncproto.SpaceFileProtoVersion_SpaceFileProtoVersionV2,
		ReplicationKey:   replicationKeyFromSpaceId(replicationKeySource),
		ParentSpaceId:    parentSpaceId,
	}
	spaceId, err := s.app.SpaceService().CreateSpace(ctx, payload)
	if err != nil {
		return nil, fmt.Errorf("spaceimpl: create space: %w", err)
	}

	if _, err := s.tsp.Add(ctx, techspace.SpaceIndexRecord{
		Id:            spaceId,
		Type:          spaceType,
		SpaceType:     spaceType,
		AnySpaceType:  req.AnySpaceType,
		Name:          req.Name,
		Description:   req.Description,
		IconCID:       req.IconCID,
		RemoteStatus:  techspace.StatusActive,
		ParentSpaceId: parentSpaceId,
	}); err != nil {
		return nil, fmt.Errorf("spaceimpl: write index entry: %w", err)
	}

	// Add() can't write localStatus — it's a device-local field set only
	// via the local-set path (see techspace/record.go). Stamp it active
	// now so an owner-created space reports StatusActive consistently
	// instead of sitting at localStatus="" until a join flow heals it.
	// Without this, consumers that filter on the raw localStatus row
	// never match their own freshly-created spaces.
	if _, err := s.tsp.SetLocalStatus(ctx, spaceId, techspace.StatusActive); err != nil {
		return nil, fmt.Errorf("spaceimpl: set local status: %w", err)
	}

	// Eagerly load once so the caller receives a live handle.
	if _, err := s.app.GetSpace(ctx, spaceId); err != nil {
		return nil, err
	}
	store := s.storeFor(spaceId)
	if _, err := s.ensureSpaceIndexWiring(ctx, spaceId); err != nil {
		return nil, err
	}
	if err := s.seedSpaceIndexOnCreate(ctx, store, spaceId, req, spaceType); err != nil {
		return nil, fmt.Errorf("spaceimpl: seed spaceIndex: %w", err)
	}
	s.spaceBorn(spaceId)
	return newSpace(spaceId, s.app, s.tsp, store, s), nil
}

// Get returns a handle to a known space. Eagerly loads the any-sync
// side via the cache so periodic headsync / syncacl start running
// from this point — without this, Get only consults the tech-space
// index and the per-space components stay dormant until the first
// Modify or per-object Query (the cold paths that go through
// store.Get(objectId) → app.GetSpace). QueryObjects and members reads
// satisfied from local storage would otherwise leave a peer unable
// to receive pushed changes for an arbitrarily long stretch.
//
// Mirrors the eager-load that Create / Derive / OneToOne already do.
//
// The tech space id returns the restricted tech handle (no registry
// row, no load, no index wiring) — see space.ErrUnsupported.
func (s *Service) Get(ctx context.Context, spaceId string) (space.Space, error) {
	if id := s.tsp.SpaceId(); id != "" && spaceId == id {
		return s.techHandle(), nil
	}
	rec, ok, err := s.tsp.Lookup(ctx, spaceId)
	if err != nil {
		return nil, fmt.Errorf("spaceimpl: space %q: read row: %w", spaceId, err)
	}
	if !ok {
		return nil, fmt.Errorf("spaceimpl: %w %q", space.ErrSpaceUnknown, spaceId)
	}
	// Deleted rows are refused outright, mirroring the boot eager-load:
	// the storage is offloaded (or was never created), a load would
	// SpacePull a space the account removed, and the node rejects
	// deleted spaces anyway. mapStatus ranks deleted above pending, so
	// without this a deleted-elsewhere pending row would fall through
	// the guard into a pull.
	if rec.IsDeleted() {
		return nil, fmt.Errorf("spaceimpl: space %q: %w", spaceId, space.ErrSpaceDeleted)
	}
	if err := MaterializeBlock(rec); err != nil {
		return nil, err
	}
	// A 1-1 accepted (or initiated) on another of this account's devices:
	// the synced remote=active landed while this device never processed
	// the 1-1 itself — its localStatus is a stale pending (own inbox
	// discovery) or empty (row synced in first). Adopt via the accept
	// path instead of a bare load — AcceptOneToOne derives the 1-1
	// storage locally (load would SpacePull) and stamps local=active, so
	// acceptance stays an account-level decision made once. A local
	// delete (localStatus=deleted) is not adopted — this device removed
	// the space on purpose.
	if rec.Type == space.SpaceTypeOneToOne &&
		rec.RemoteStatus == techspace.StatusActive &&
		(rec.LocalStatus == "" || rec.LocalStatus == oneToOnePendingLocalStatus) {
		return s.AcceptOneToOne(ctx, spaceId)
	}
	// A derived space another of this account's devices created: the row
	// synced in, the storage did not. Build it from the seed — a bare
	// load would wait for a node to pull it from.
	if req, ok := s.derivation(spaceId); ok && !s.app.SpaceExists(spaceId) {
		if _, _, err := s.loadDerived(ctx, req); err != nil {
			return nil, loadFailed(ctx, fmt.Errorf("spaceimpl: load space %q: %w", spaceId, err))
		}
	}
	sp, err := s.load(ctx, spaceId)
	if err != nil {
		return nil, loadFailed(ctx, err)
	}
	return sp, nil
}

// loadFailed marks a failed load in Get as space.ErrSpaceNotAvailable. A
// cancelled caller, a newer CRDT version and a load refused on the row
// keep their own meaning.
func loadFailed(ctx context.Context, err error) error {
	if ctx.Err() != nil || errors.Is(err, space.ErrCRDTVersionNewer) ||
		errors.Is(err, space.ErrSpaceDeleted) || errors.Is(err, space.ErrSpaceUnknown) ||
		errors.Is(err, space.ErrSpaceNotAccepted) {
		return err
	}
	return fmt.Errorf("%w: %w", space.ErrSpaceNotAvailable, err)
}

// techHandle returns the process-wide tech-space handle.
func (s *Service) techHandle() *techSpace {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.techSpace == nil {
		s.techSpace = newTechSpace(s.app, s.tsp, s)
	}
	return s.techSpace
}

// MaterializeBlock reports why rec must not be materialized — loaded,
// and, when local storage is absent, pulled from the responsible nodes
// (any-sync's NewSpace falls back to a SpacePull bootstrap on missing
// storage) — or nil when loading is allowed. "Nothing is downloaded
// until accepted" is the whole materialization gate: it guards every
// pending flavor, not just direct-add invites. Admit applies it to every
// load. An accept path flips its row before it loads, or vouches for
// the load and flips after:
//   - join: the ACL waiter's loadJoinedSpace vouches (the row stays
//     "joining" until the load succeeds);
//   - incoming 1-1: activateOneToOne vouches and flips both statuses
//     to active after the load;
//   - direct-add invite: AcceptInvite flips the row to active before
//     it loads.
//
// Shared with sdk.Open's boot eager-load, which must skip pending rows
// even when storage exists (a pre-guard build may have materialized
// one; eager-loading it would run headsync/treesyncer on a space this
// account can't read yet).
//
// The predicate is the mapStatus classification, not the raw fields, so
// the guard and the surfaced Status can never disagree. In particular
// acceptance is account-scoped: a 1-1 accepted or initiated on ANY of
// the account's devices carries synced remote=active, which mapStatus
// resolves as Active over a stale device-local pending — such a row
// must load, not demand a per-device re-accept. Conversely a bare 1-1
// row synced in before this device set any status classifies as
// pending and blocks.
func MaterializeBlock(rec techspace.SpaceIndexRecord) error {
	switch mapStatus(rec.Type, rec.LocalStatus, rec.RemoteStatus) {
	case space.StatusJoining:
		return fmt.Errorf("spaceimpl: space %q join is pending owner approval: %w", rec.Id, space.ErrSpaceNotAccepted)
	case space.StatusOneToOnePending:
		return fmt.Errorf("spaceimpl: space %q is an incoming 1-1; AcceptOneToOne it first: %w", rec.Id, space.ErrSpaceNotAccepted)
	case space.StatusOneToOneDeclined:
		return fmt.Errorf("spaceimpl: space %q is a declined 1-1; OneToOne the peer to un-decline: %w", rec.Id, space.ErrSpaceNotAccepted)
	case space.StatusInvitePending, space.StatusInviteDeclined:
		return fmt.Errorf("spaceimpl: space %q is a pending direct-add invite; AcceptInvite it first: %w", rec.Id, space.ErrSpaceNotAccepted)
	}
	return nil
}

// load materializes spaceId. The row is checked by Admit inside the
// cache load, not here. Used by Get, and under a vouch by the join
// controller's post-acceptance loaders (loadJoinedSpace /
// loadAcceptedInvite), which run while the row still carries its pending
// status: the flip to active happens only after a successful load.
func (s *Service) load(ctx context.Context, spaceId string) (space.Space, error) {
	if _, err := s.app.GetSpace(ctx, spaceId); err != nil {
		return nil, fmt.Errorf("spaceimpl: load space %q: %w", spaceId, err)
	}
	store := s.storeFor(spaceId)
	if _, err := s.ensureSpaceIndexWiring(ctx, spaceId); err != nil {
		return nil, err
	}
	sp := newSpace(spaceId, s.app, s.tsp, store, s)
	// Background lazy-seed for legacy / never-seeded spaces: only the
	// owner can write the initial spaceIndex properties, and non-
	// owners skip silently (the owner's eventual write propagates).
	s.goSeed(sp)
	s.backfillHeader(ctx, spaceId)
	return sp, nil
}

// backfillHeader fills the set-once tech-space row fields that come
// from the now-loaded space's header: `type` and, for a child space,
// `parentSpaceId`. Rows registered on join/track are created before the
// header is readable and carry neither until the first successful load
// lands here. A row with the child type and no parent id, as a device
// that reads no parent from a header leaves it, takes the parent id.
// Best-effort: a miss retries on the next load, and the handler's
// set-once rule absorbs races.
func (s *Service) backfillHeader(ctx context.Context, spaceId string) {
	rec, ok := s.tsp.Get(ctx, spaceId)
	if !ok {
		return
	}
	lacksParent := rec.Type == space.SpaceTypeOrganizationSpace && rec.ParentSpaceId == ""
	if rec.Type != "" && !lacksParent {
		return
	}
	hdr := s.residentHeader(ctx, spaceId)
	if hdr == nil || hdr.SpaceType == "" {
		return
	}
	// The parent id goes first: a pass cut short after it leaves a row
	// the next load completes.
	if hdr.ParentSpaceId != "" && rec.ParentSpaceId == "" {
		if _, err := s.tsp.SetParentSpaceId(ctx, spaceId, hdr.ParentSpaceId); err != nil {
			return
		}
	}
	if rec.Type == "" {
		// Failure just leaves the row unknown; the next load retries.
		_, _ = s.tsp.SetType(ctx, spaceId, hdr.SpaceType)
	}
}

// SyncSpaceList forces an immediate head-sync round on the tech space
// so spaces added or removed on other devices land in the local index
// without waiting for the periodic headsync timer. Call before List to
// converge on demand.
func (s *Service) SyncSpaceList(ctx context.Context) error {
	return s.tsp.SyncHeads(ctx)
}

// WaitListSynced blocks until the tech space completes a clean
// head-sync round with no parked trees (same convergence test as
// inboxReplayGuard), retrying rounds until ctx expires. SyncHeads
// no-ops (nil) on a not-open tech space — that must read as "not
// ready", not as a clean round. A nil round alone is NOT proof of
// convergence — any-sync's diffsyncer swallows per-peer sync failures
// and returns nil — so the gate also requires the tracker rollup to
// report Synced: that flips only on HeadsApply from a responsible
// peer, stays Syncing on a swallowed failure, and reads Offline with
// no peers, which is exactly the "empty list because nothing was
// fetched" case this gate must not bless.
func (s *Service) WaitListSynced(ctx context.Context) error {
	backoff := time.Second
	for {
		roundStart := time.Now()
		if s.tsp.SpaceId() != "" &&
			s.tsp.SyncHeads(ctx) == nil &&
			s.app.ParkedTreeCount(s.tsp.SpaceId()) == 0 &&
			s.app.ReadConvergedSince(s.tsp.SpaceId(), roundStart) {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		if backoff < 5*time.Second {
			backoff *= 2
		}
	}
}

// List returns the space-index snapshot.
func (s *Service) List(ctx context.Context) ([]space.SpaceInfo, error) {
	rows, err := s.tsp.List(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]space.SpaceInfo, 0, len(rows))
	for _, r := range rows {
		out = append(out, s.recordToInfo(ctx, r))
	}
	return out, nil
}

// recordToInfo maps a tech-space index record to the public SpaceInfo,
// resolving the spaceType / author and folding local+remote status.
// Shared by List and the Subscribe translator so both surface the same
// shape.
func (s *Service) recordToInfo(ctx context.Context, r techspace.SpaceIndexRecord) space.SpaceInfo {
	// The header/ACL peeks below never *trigger* a load (PickSpace),
	// but ocache's Pick waits on a load already in flight — and rows
	// with an empty type are exactly the mid-pull ones. Bound the
	// peeks so a stuck pull can't stall List or the Subscribe
	// translator; a timed-out peek just reports the row as-is.
	peekCtx, cancelPeek := context.WithTimeout(ctx, time.Second)
	defer cancelPeek()
	// A 1-1 space's ACL "owner" is a synthetic shared key nobody holds
	// (see docs/one-to-one-spaces.md), so resolveAuthor returns nothing meaningful. The
	// useful value is the other participant's account identity, recorded
	// on the row as OneToOnePeer; surface it as Author so clients can tell
	// who a 1-1 is with — and resolve their profile — straight from
	// List/Subscribe, without loading or even materializing the space.
	author := r.OneToOnePeer
	if r.Type != space.SpaceTypeOneToOne {
		author = s.resolveAuthor(peekCtx, r.Id)
	}
	// An empty row type (joined/tracked space not yet loaded on any
	// device) falls back to the header when the space happens to be
	// resident, and so does the parent id; the durable backfill happens
	// in load.
	typ, parentSpaceId := r.Type, r.ParentSpaceId
	if typ == "" {
		if hdr := s.residentHeader(peekCtx, r.Id); hdr != nil {
			typ, parentSpaceId = hdr.SpaceType, hdr.ParentSpaceId
		}
	}
	upgradeReq := r.UpgradeRequired
	if st := s.peekStore(r.Id); st != nil && st.UpgradeRequired() {
		upgradeReq = true
	}
	info := space.SpaceInfo{
		Id:              r.Id,
		Type:            typ,
		SpaceType:       s.resolveSpaceType(peekCtx, r.Id, r.SpaceType),
		AnySpaceType:    r.AnySpaceType,
		Author:          author,
		Name:            r.Name,
		Description:     r.Description,
		IconCID:         r.IconCID,
		Status:          mapStatus(r.Type, r.LocalStatus, r.RemoteStatus),
		OwnRole:         r.OwnRole,
		Settings:        r.Settings,
		PushKeys:        r.PushKeys,
		Derived:         r.Derived,
		P2PAdvertise:    r.P2PAdvertise,
		UpgradeRequired: upgradeReq,
		ParentSpaceId:   parentSpaceId,
		Refusal:         r.Refusal,
	}
	// A 1-1 has no space-set name; show the friend's resolved profile from
	// the identities directory (the row's name/icon stays as an out-of-band
	// displayHint fallback when nothing is resolved yet).
	if r.Type == space.SpaceTypeOneToOne && r.OneToOnePeer != "" {
		if id, ok := s.tsp.GetIdentity(ctx, r.OneToOnePeer); ok && id.Name != "" {
			info.Name = id.Name
			info.Description = id.Description
			info.IconCID = id.IconCID
		}
	}
	if r.CreatedAt > 0 {
		info.CreatedAt = time.Unix(r.CreatedAt, 0)
	}
	return info
}

// SetSettings patches the per-space client settings on spaceId's
// tech-space row (see space.Service.SetSettings for the contract).
// The row must exist: the techspace write is a strict (non-upsert)
// modify — on an absent id it would silently no-op — so the unknown-id
// case is turned into an error here. Deleted rows pass: the handler's
// deleted rule guards only status fields, and a tombstone's
// settings staying editable is deliberate (the row remains the
// account's record of the space).
func (s *Service) SetSettings(ctx context.Context, spaceId string, set map[string]any, unset []string) error {
	_, ok, err := s.tsp.Lookup(ctx, spaceId)
	if err != nil {
		return fmt.Errorf("spaceimpl: SetSettings: read row: %w", err)
	}
	if !ok {
		return fmt.Errorf("spaceimpl: %w %q", space.ErrSpaceUnknown, spaceId)
	}
	_, err = s.tsp.SetSettings(ctx, spaceId, set, unset)
	return err
}

// SetAnySpaceType writes the account's use of a space onto its
// tech-space row (see space.Service.SetAnySpaceType for the contract).
// The row must exist: the techspace write is a strict modify.
func (s *Service) SetAnySpaceType(ctx context.Context, spaceId, anySpaceType string) error {
	if anySpaceType == "" {
		return errors.New("spaceimpl: SetAnySpaceType: empty value")
	}
	rec, ok, err := s.tsp.Lookup(ctx, spaceId)
	if err != nil {
		return fmt.Errorf("spaceimpl: SetAnySpaceType: read row: %w", err)
	}
	if !ok {
		return fmt.Errorf("spaceimpl: %w %q", space.ErrSpaceUnknown, spaceId)
	}
	if rec.IsDeleted() {
		return fmt.Errorf("spaceimpl: %w %q", space.ErrSpaceDeleted, spaceId)
	}
	switch rec.AnySpaceType {
	case anySpaceType:
		return nil
	case "":
	default:
		return fmt.Errorf("spaceimpl: %w: %q on %q", space.ErrAnySpaceTypeSet, rec.AnySpaceType, spaceId)
	}
	_, err = s.tsp.SetAnySpaceType(ctx, spaceId, anySpaceType)
	return err
}

// SetDevice upserts this device's row in the devices registry (see
// space.Service.SetDevice for the contract). Thin wrapper — the
// techspace method owns the peer-id resolution and op encoding.
func (s *Service) SetDevice(ctx context.Context, up space.DeviceUpsert) error {
	_, err := s.tsp.SetDevice(ctx, up)
	return err
}

// ClaimActive claims the active role for app on peerId's device, or on
// this device when peerId is "" (see space.Service.ClaimActive for the
// contract).
func (s *Service) ClaimActive(ctx context.Context, app, peerId string) error {
	_, err := s.tsp.ClaimActive(ctx, app, peerId)
	return err
}

// DeleteDevice prunes a device row (see space.Service.DeleteDevice
// for the contract; the techspace method owns the exists-check that
// keeps a typo from minting a permanent tombstone).
func (s *Service) DeleteDevice(ctx context.Context, peerId string) error {
	_, err := s.tsp.DeleteDevice(ctx, peerId)
	return err
}

// ListDevices returns the devices-registry snapshot. Unavailability
// (techspace not open, index object not loadable) surfaces as an
// error — it must never read as an empty registry.
func (s *Service) ListDevices(ctx context.Context) ([]space.Device, error) {
	return s.tsp.ListDevices(ctx)
}

// Delete removes a space. It is offline-first and returns as soon as the
// local work is done — no network round trip on the call path:
//  1. write the SYNCED remoteStatus=deleted tombstone (propagates the
//     delete to the account's other devices, and is the durable intent
//     the reconciler scans; also drives the Subscribe `Removed` event);
//  2. offload all local state immediately (reclaim disk even offline);
//  3. kick the deletion reconciler, which sends the signed SpaceDelete
//     to the coordinator now (if online) or on a later tick (when it
//     reconnects). Only owners' deletes reach the coordinator; for a
//     non-owned space this offloads locally and the reconciler no-ops.
//
// The tech-space row is never physically removed — it stays in List with
// Status = StatusDeleted. Join revives the row of a space the account
// does not own.
//
// 1-1 spaces take a separate path: they are derived (re-creatable) and not
// owned on the network, so deleting one must NOT remove it from the nodes.
// Instead the SYNCED, non-terminal oneToOneDeleted marker propagates the
// delete to the account's other devices — each offloads its local copy —
// while the row stays re-creatable (a later OneToOne(peer) flips it back to
// active). No coordinator SpaceDelete is ever sent.
//
// The tech space (system-owned, never in the list) and seed-derived
// spaces (rows flagged FieldDerived — see space.ErrIsDerivedSpace) are
// refused outright, and so is an organization with children
// (space.ErrSpaceHasChildren). The delete of an organization the account
// owns, or whose owner this device does not know, needs the network:
// the signed delete goes to the coordinator on the call path, and
// nothing is written without an answer that settles it
// (space.ErrOffline).
func (s *Service) Delete(ctx context.Context, spaceId string) error {
	if spaceId == s.tsp.SpaceId() {
		return fmt.Errorf("spaceimpl: Delete: %w", space.ErrIsTechSpace)
	}
	rec, ok, err := s.tsp.Lookup(ctx, spaceId)
	if err != nil {
		return fmt.Errorf("spaceimpl: Delete: read row: %w", err)
	}
	if ok && mapStatus(rec.Type, rec.LocalStatus, rec.RemoteStatus) == space.StatusJoining {
		// Removing a pending join is a withdrawal, not a tombstone: the
		// request would otherwise stay on the ACL chain. CancelJoin leaves
		// the same StatusDeleted the caller asked for. ErrJoinNotPending
		// means the owner accepted meanwhile — a member's space now,
		// deleted below like any other.
		err := s.CancelJoin(ctx, spaceId)
		if err == nil {
			return nil
		}
		if !errors.Is(err, space.ErrJoinNotPending) {
			return fmt.Errorf("spaceimpl: Delete: withdraw pending join: %w", err)
		}
	}
	switch {
	case ok && rec.Type == space.SpaceTypeOneToOne:
		if _, err := s.tsp.SetRemoteStatus(ctx, spaceId, techspace.OneToOneDeletedStatus); err != nil {
			return fmt.Errorf("spaceimpl: mark 1-1 deleted: %w", err)
		}
		_ = s.OffloadDeleted(ctx, spaceId)
		// No coordinator kick: a 1-1 is never node-deleted. Other devices
		// offload via their own reconciler when the synced marker arrives.
		return nil
	case ok && rec.GuestKey != "":
		// Guest-mode space: same shape as the 1-1 delete — synced,
		// NON-terminal marker (a later JoinGuest re-adds), local offload,
		// no coordinator SpaceDelete (the space isn't ours on the
		// network). Other devices offload via their reconciler when the
		// marker arrives.
		if _, err := s.tsp.SetRemoteStatus(ctx, spaceId, techspace.GuestDeletedRemoteStatus); err != nil {
			return fmt.Errorf("spaceimpl: mark guest space deleted: %w", err)
		}
		_ = s.OffloadDeleted(ctx, spaceId)
		return nil
	case ok && rec.Derived:
		return space.ErrIsDerivedSpace
	case !ok:
		// No row = the account doesn't know this space; deleting would
		// silently succeed while writing nothing (strict-skip modify).
		return fmt.Errorf("spaceimpl: Delete: %w", space.ErrSpaceUnknown)
	}
	// The coordinator refuses to delete an organization that has
	// children, and only its owner's delete reaches the coordinator. The
	// tombstone is not taken back, so an organization the account owns,
	// or may own, is settled before it is written: with the index for
	// the children it holds, and with the coordinator. Without an
	// answer that settles the delete nothing is written.
	if s.settlesDelete(rec) {
		child, err := s.heldChildOf(ctx, spaceId)
		if err != nil {
			return fmt.Errorf("spaceimpl: Delete: space %q: read its children from the index: %w", spaceId, err)
		}
		if child != "" {
			return fmt.Errorf("spaceimpl: Delete: space %q has the child space %q: %w", spaceId, child, space.ErrSpaceHasChildren)
		}
		switch err := s.askDelete(ctx, spaceId); {
		case errors.Is(err, coordinatorproto.ErrSpaceHasChildren):
			return fmt.Errorf("spaceimpl: Delete: space %q: %w", spaceId, space.ErrSpaceHasChildren)
		case err == nil:
			// The network delete is under way: the local half follows
			// whatever becomes of the caller's context.
			ctx = context.WithoutCancel(ctx)
		case !nothingToDelete(err):
			return fmt.Errorf("spaceimpl: Delete: space %q: %w: %w", spaceId, space.ErrOffline, err)
		}
	}
	if _, err := s.tsp.SetRemoteStatus(ctx, spaceId, techspace.StatusDeleted); err != nil {
		return fmt.Errorf("spaceimpl: mark deleted: %w", err)
	}
	_ = s.OffloadDeleted(ctx, spaceId)
	s.kickDeletionReconciler()
	return nil
}

// deleteSettleTimeout bounds how long Delete waits for the coordinator's
// answer.
const deleteSettleTimeout = 5 * time.Second

// askDelete sends the signed delete of spaceId to the coordinator on
// the call path.
func (s *Service) askDelete(ctx context.Context, spaceId string) error {
	ctx, cancel := context.WithTimeout(ctx, deleteSettleTimeout)
	defer cancel()
	return s.app.SpaceDelete(ctx, spaceId)
}

// heldChildOf returns a child of parentSpaceId the index holds as a
// live row, "" when it holds none. An index that cannot be read is an
// error, not an index without children.
func (s *Service) heldChildOf(ctx context.Context, parentSpaceId string) (string, error) {
	rows, err := s.tsp.List(ctx)
	if err != nil {
		return "", err
	}
	i := slices.IndexFunc(rows, func(r techspace.SpaceIndexRecord) bool {
		return r.ParentSpaceId == parentSpaceId && !r.IsDeleted()
	})
	if i < 0 {
		return "", nil
	}
	return rows[i].Id, nil
}

// settlesDelete reports a row whose delete is settled with the
// coordinator before it is written: an organization that the account
// owns, or may own: its row shows no role, right after Create and on a
// device that never loaded the space. A
// row whose header was never read (no type) says neither that the
// space is an organization nor, without a mirrored role, whose it is.
// It could be a child of an organization the account owns, which a
// signed delete would delete for all its members, so such a row is
// only removed from the account.
func (s *Service) settlesDelete(rec techspace.SpaceIndexRecord) bool {
	if notAParent(rec) != "" {
		return false
	}
	role := s.effectiveOwnRole(rec)
	if role == space.PermissionOwner {
		return true
	}
	return rec.Type != "" && role == space.PermissionNone
}

// Subscribe delivers live space-list deltas. It registers a sub on the
// tech-space index object's `spaces` dataset (which now projects inbound
// head-sync changes live, since the index object is Store-backed with a
// deferred-updater listener) and translates each engine event into a
// SpaceListEvent. Delta-only: callers seed current state via List.
//
// Mapping: a row in any deleted shape (the synced tombstone, the 1-1 /
// guest offload markers, an ended join) surfaces under Removed
// regardless of whether the engine classified it Added/Updated;
// everything else maps to Added/Updated as the engine saw it. The
// cancel func stops the drain goroutine and closes the sub.
func (s *Service) Subscribe(cb func(space.SpaceListEvent)) (cancel func()) {
	sub, err := s.tsp.SubEngine().Subscribe(subscribe.SubConfig{
		Scope:  subscribe.Scope{ObjectId: s.tsp.IndexObjectId(), Dataset: techspace.SpaceIndexDataset},
		Refill: ObjectRefill(s.tsp.Store(), s.tsp.IndexObjectId(), techspace.SpaceIndexDataset),
	}, func(func(id string, doc *anyenc.Value)) error { return nil })
	if err != nil {
		return func() {}
	}
	ctx, cancelCtx := context.WithCancel(context.Background())
	go func() {
		events := sub.Events()
		for {
			evs, werr := events.Wait(ctx)
			if werr != nil {
				return
			}
			for _, ev := range evs {
				if out, ok := s.toSpaceListEvent(ctx, ev); ok {
					cb(out)
				}
			}
		}
	}()
	return func() {
		cancelCtx()
		_ = sub.Close()
	}
}

// toSpaceListEvent translates a record-level SubscriptionEvent on the
// `spaces` dataset into a SpaceListEvent. Returns ok=false when the
// event carries nothing actionable.
func (s *Service) toSpaceListEvent(ctx context.Context, ev space.SubscriptionEvent) (space.SpaceListEvent, bool) {
	var out space.SpaceListEvent
	classify := func(rec space.SubRecord, updated bool) {
		if rec.Doc == nil {
			return
		}
		r := techspace.DecodeSpaceIndexRecord(rec.Doc)
		if r.IsDeleted() {
			// Every deleted shape leaves the live list: the synced
			// tombstone, the 1-1 and guest offload markers, and the
			// ended join (synced, or the legacy device-local marker). A
			// consumer keying per-space state on this stream drops it
			// here; a later revival (Join on an ended row) re-enters as
			// an Updated row it no longer knows — same as a fresh Added.
			out.Removed = append(out.Removed, r.Id)
			return
		}
		info := s.recordToInfo(ctx, r)
		if updated {
			out.Updated = append(out.Updated, info)
		} else {
			out.Added = append(out.Added, info)
		}
	}
	for _, rec := range ev.Added {
		classify(rec, false)
	}
	for _, rec := range ev.Updated {
		classify(rec, true)
	}
	for _, rec := range ev.Removed {
		out.Removed = append(out.Removed, rec.Id)
	}
	if len(out.Added) == 0 && len(out.Updated) == 0 && len(out.Removed) == 0 {
		return space.SpaceListEvent{}, false
	}
	return out, true
}

// SpaceIndexObjectId returns the well-known id of the tech-space index
// object. Pass it to Query/Subscribe to read the system datasets
// (spaces, profile, devices) generically. Future system objects expose their
// own ids the same way.
func (s *Service) SpaceIndexObjectId() string { return s.tsp.IndexObjectId() }

// Query builds a generic read query over a tech-space system object's
// dataset — same chainable Filter/Sort/Limit/Subscribe surface regular
// spaces use, but bound to the tech Store. Use SpaceIndexObjectId() for
// the spaces / profile datasets.
func (s *Service) Query(objectId, dataset string) space.Query {
	return newQuery(s.tsp.Store(), objectId, dataset)
}

// Datasets returns the JSON-Schema description of the tech-space system
// datasets (spaces, profile, devices, …) for discovery. The tech
// handle's Space.Datasets lists everything the tech Store hosts,
// bundle datasets included.
func (s *Service) Datasets() []space.DatasetSchema {
	return toDatasetSchemas(s.tsp.Store().SystemSchemas())
}

// toDatasetSchemas marshals each dataset's declared schema into a public
// JSON-Schema document for discovery. A schema that fails to marshal is
// skipped (should never happen — the doc is a plain map).
func toDatasetSchemas(named []spaceobjects.NamedSchema) []space.DatasetSchema {
	out := make([]space.DatasetSchema, 0, len(named))
	for _, ns := range named {
		raw, err := json.Marshal(ns.Schema)
		if err != nil {
			continue
		}
		ds := space.DatasetSchema{Name: ns.Name, JSONSchema: raw, Owners: ns.Owners, Module: ns.Module, Shared: ns.Shared}
		for _, idx := range ns.Indexes {
			ds.Indexes = append(ds.Indexes, space.IndexDraft{Key: idx.Key, Fields: idx.Fields, Sparse: idx.Sparse})
		}
		out = append(out, ds)
	}
	return out
}

// Status returns a snapshot of spaceId's rolled-up sync state. Routes
// through the per-account syncstatus.Service on anysyncx.App.
func (s *Service) Status(spaceId string) space.SpaceSyncStatus {
	return s.app.SyncStatus().Status(spaceId)
}

// SubscribeStatus registers cb for SpaceSyncStatus events across
// every known space. Account-wide firehose backed by the syncstatus
// Service's subscriber registry.
func (s *Service) SubscribeStatus(cb func(space.SpaceSyncStatus)) (cancel func()) {
	return s.app.SyncStatus().SubscribeStatus(cb)
}

// Derive creates (or rehydrates) a deterministic space from req.Seed.
// The same (account, seed) pair always produces the same spaceId, so
// repeat calls are idempotent and just return the existing space if
// it already exists locally.
func (s *Service) Derive(ctx context.Context, req space.DeriveRequest) (space.Space, error) {
	// Load (creating storage on first derive) BEFORE writing the active
	// row — an active row without storage is a state Get heals only
	// while this process knows the seed (see activateOneToOne).
	spaceId, created, err := s.loadDerived(ctx, req)
	if err != nil {
		return nil, err
	}
	rec, ok, err := s.tsp.Lookup(ctx, spaceId)
	if err != nil {
		return nil, fmt.Errorf("spaceimpl: Derive: read row: %w", err)
	}
	if !ok {
		if _, err := s.tsp.Add(ctx, techspace.SpaceIndexRecord{
			Id:           spaceId,
			Type:         space.SpaceTypeAny,
			SpaceType:    deriveSpaceTypeTag(req.SpaceType),
			Name:         req.Name,
			LocalStatus:  techspace.StatusActive,
			RemoteStatus: techspace.StatusActive,
			// Synced: every device of the account refuses Delete, not
			// just the device that ran Derive.
			Derived: true,
		}); err != nil {
			return nil, fmt.Errorf("spaceimpl: write index entry: %w", err)
		}
	} else if !rec.Derived {
		// Heal rows that predate the flag (older SDK, or a Track of the
		// derived id): the set-once gate permits the first true write.
		if _, err := s.tsp.SetDerived(ctx, spaceId); err != nil {
			return nil, fmt.Errorf("spaceimpl: flag derived row: %w", err)
		}
	}
	store := s.storeFor(spaceId)
	if _, err := s.ensureSpaceIndexWiring(ctx, spaceId); err != nil {
		return nil, err
	}
	sp := newSpace(spaceId, s.app, s.tsp, store, s)
	s.goSeed(sp)
	if created {
		s.spaceBorn(spaceId)
	}
	return sp, nil
}

// loadDerived loads the space req derives and returns its id and whether storage was newly created.
func (s *Service) loadDerived(ctx context.Context, req space.DeriveRequest) (spaceId string, created bool, err error) {
	keys := s.app.AccountKeys()
	if keys == nil {
		return "", false, errors.New("spaceimpl: anysyncx app has no account keys")
	}
	storageCreate, err := spacepayloads.StoragePayloadForSpaceDeriveV1(s.derivePayload(keys, req))
	if err != nil {
		return "", false, fmt.Errorf("spaceimpl: derive: %w", err)
	}
	spaceId = storageCreate.SpaceHeaderWithId.Id
	existed := s.app.SpaceExists(spaceId)
	s.rememberDerivation(spaceId, req)
	// Storage creation rides the GetSpace cache load (see
	// ctxWithCreatePayload): derived ids are deterministic, so an
	// out-of-band exists-check + create here would let two concurrent
	// loads of the same seed race the storage create.
	// Derive writes the row after this load.
	defer s.vouch(spaceId)()
	if _, err := s.app.GetSpaceCreating(ctxWithCreatePayload(ctx, storageCreate), spaceId); err != nil {
		return "", false, err
	}
	return spaceId, !existed, nil
}

// rememberDerivation records the request spaceId derives from.
func (s *Service) rememberDerivation(spaceId string, req space.DeriveRequest) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.derivations[spaceId]; !ok {
		s.derivations[spaceId] = space.DeriveRequest{Seed: bytes.Clone(req.Seed), SpaceType: req.SpaceType}
	}
}

// derivation returns the request spaceId derives from, when DeriveId or
// Derive computed that id in this process.
func (s *Service) derivation(spaceId string) (space.DeriveRequest, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	req, ok := s.derivations[spaceId]
	return req, ok
}

// DeriveId returns the deterministic spaceId for req without creating
// or loading the space — pure computation over the account keys and
// seed. Same id as Derive(req).Id() for the same request.
func (s *Service) DeriveId(ctx context.Context, req space.DeriveRequest) (string, error) {
	keys := s.app.AccountKeys()
	if keys == nil {
		return "", errors.New("spaceimpl: anysyncx app has no account keys")
	}
	id, err := s.app.SpaceService().DeriveId(ctx, s.derivePayload(keys, req))
	if err != nil {
		return "", fmt.Errorf("spaceimpl: derive id: %w", err)
	}
	s.rememberDerivation(id, req)
	return id, nil
}

// derivePayload builds the any-sync derive payload shared by Derive and
// DeriveId. The on-wire header SpaceType is SpaceTypeAny
// (coordinator-gated, files-v2 only). The app-level SpaceType tag and
// the seed are encoded together into SpaceHeaderPayload, which is part
// of the header (and thus the derived id) and is recoverable from the
// header alone on cold restore. Both Derive and DeriveId build the
// identical payload, so the derived id is stable for a given
// (seed, SpaceType) pair.
func (s *Service) derivePayload(keys *accountdata.AccountKeys, req space.DeriveRequest) spacepayloads.SpaceDerivePayload {
	return spacepayloads.SpaceDerivePayload{
		SigningKey:       keys.SignKey,
		MasterKey:        keys.SignKey,
		SpaceType:        space.SpaceTypeAny,
		FileProtoVersion: spacesyncproto.SpaceFileProtoVersion_SpaceFileProtoVersionV2,
		SpacePayload:     encodeDerivePayload(req.Seed, deriveSpaceTypeTag(req.SpaceType)),
	}
}

// deriveSpaceTypeTag resolves the app-level SpaceType tag, defaulting
// an empty request value to SpaceTypeAny.
func deriveSpaceTypeTag(t string) string {
	if t == "" {
		return space.SpaceTypeAny
	}
	return t
}

// oneToOnePendingLocalStatus is the DEVICE-LOCAL localStatus stamped on
// an incoming 1-1 row awaiting approval. Like joiningLocalStatus,
// discovery is per-device so the prompt is per-device — only the decline
// is synced. Maps to space.StatusOneToOnePending.
const oneToOnePendingLocalStatus = "oneToOnePending"

// oneToOneDeclinedRemoteStatus is the SYNCED remoteStatus value written
// when a 1-1 is declined. Sticky account-wide but — unlike
// techspace.StatusDeleted — NOT terminal, so an explicit OneToOne(peer)
// flips it back to active (un-decline). Maps to
// space.StatusOneToOneDeclined.
const oneToOneDeclinedRemoteStatus = "oneToOneDeclined"

// ctxWithCreatePayload arms ctx so the space cache load can CREATE the
// missing storage instead of pull-bootstrapping it: NewSpace, running
// inside the ocache's per-id single-flight, builds the storage from the
// AddSpaceCtxKey description — the same path inbound SpacePush uses.
// This is the only sanctioned way to create storage for a
// deterministic id: CreateSpaceStorage is concurrency-safe only under
// that single-flight (its husk sweep and error cleanup delete the db
// file), so calling SpaceService Derive*/Create* directly for an id
// two callers can compute (1-1 derive, seed derive) races
// destructively. Random-id Create doesn't need this.
func ctxWithCreatePayload(ctx context.Context, p spacestorage.SpaceStorageCreatePayload) context.Context {
	return context.WithValue(ctx, commonspace.AddSpaceCtxKey, commonspace.SpaceDescription{
		SpaceHeader:          p.SpaceHeaderWithId,
		AclId:                p.AclWithId.Id,
		AclPayload:           p.AclWithId.Payload,
		SpaceSettingsId:      p.SpaceSettingsWithId.Id,
		SpaceSettingsPayload: p.SpaceSettingsWithId.RawChange,
	})
}

// OneToOne reaches out to — or explicitly accepts / un-declines — the 1-1
// space shared with otherIdentity. Derives the shared space, materializes
// its storage, and activates it locally (implicit self-approval). Same id
// regardless of which side called first; idempotent. Overrides a prior
// local decline.
func (s *Service) OneToOne(ctx context.Context, otherIdentity string) (space.Space, error) {
	keys := s.app.AccountKeys()
	if keys == nil {
		return nil, errors.New("spaceimpl: anysyncx app has no account keys")
	}
	if otherIdentity == keys.SignKey.GetPublic().Account() {
		return nil, fmt.Errorf("spaceimpl: OneToOne: %w", space.ErrSelfPair)
	}
	otherPk, err := decodeIdentity(otherIdentity)
	if err != nil {
		return nil, fmt.Errorf("spaceimpl: OneToOne: %w", err)
	}
	payload, err := spacepayloads.StoragePayloadForOneToOneSpaceWithType(keys.SignKey, otherPk, space.SpaceTypeOneToOne)
	if err != nil {
		return nil, fmt.Errorf("spaceimpl: derive 1-1: %w", err)
	}
	spaceId := payload.SpaceHeaderWithId.Id
	// Storage creation rides the activate's cache load (see
	// ctxWithCreatePayload); no-op when storage already exists.
	sp, err := s.activateOneToOne(ctxWithCreatePayload(ctx, payload), spaceId, otherIdentity)
	if err != nil {
		return nil, err
	}
	// Initiate path only: notify the peer via the inbox so their device
	// surfaces the incoming 1-1 without an out-of-band exchange. Durable +
	// retried (best-effort); Accept deliberately does NOT notify back.
	s.markOneToOneInviteToSend(ctx, spaceId)
	return sp, nil
}

// AcceptOneToOne approves an incoming pending 1-1 by space id: materializes
// its storage and activates it. The peer identity is read off the row, so
// the caller only needs the id surfaced in the space list. Also un-declines
// a previously declined 1-1 (an explicit accept overrides the sticky
// marker).
func (s *Service) AcceptOneToOne(ctx context.Context, spaceId string) (space.Space, error) {
	keys := s.app.AccountKeys()
	if keys == nil {
		return nil, errors.New("spaceimpl: anysyncx app has no account keys")
	}
	rec, ok, err := s.tsp.Lookup(ctx, spaceId)
	if err != nil {
		return nil, fmt.Errorf("spaceimpl: AcceptOneToOne: read row: %w", err)
	}
	if !ok {
		return nil, fmt.Errorf("spaceimpl: AcceptOneToOne: %w %q", space.ErrSpaceUnknown, spaceId)
	}
	if rec.Type != space.SpaceTypeOneToOne {
		return nil, fmt.Errorf("spaceimpl: AcceptOneToOne: %q is not a 1-1 space", spaceId)
	}
	if rec.OneToOnePeer == "" {
		return nil, fmt.Errorf("spaceimpl: AcceptOneToOne: row %q carries no peer identity", spaceId)
	}
	otherPk, err := decodeIdentity(rec.OneToOnePeer)
	if err != nil {
		return nil, fmt.Errorf("spaceimpl: AcceptOneToOne: %w", err)
	}
	// Pending rows carry no storage — the activate's cache load creates
	// it from the derived payload (see ctxWithCreatePayload).
	payload, err := spacepayloads.StoragePayloadForOneToOneSpaceWithType(keys.SignKey, otherPk, space.SpaceTypeOneToOne)
	if err != nil {
		return nil, fmt.Errorf("spaceimpl: materialize 1-1: %w", err)
	}
	return s.activateOneToOne(ctxWithCreatePayload(ctx, payload), spaceId, rec.OneToOnePeer)
}

// DeclineOneToOne rejects an incoming 1-1. Writes the synced, sticky
// oneToOneDeclined marker so the request is suppressed on every device; an
// explicit OneToOne(peer) later overrides it. Pending rows carry no
// storage, so there is nothing to offload.
func (s *Service) DeclineOneToOne(ctx context.Context, spaceId string) error {
	rec, ok, err := s.tsp.Lookup(ctx, spaceId)
	if err != nil {
		return fmt.Errorf("spaceimpl: DeclineOneToOne: read row: %w", err)
	}
	if !ok {
		return fmt.Errorf("spaceimpl: DeclineOneToOne: %w %q", space.ErrSpaceUnknown, spaceId)
	}
	if rec.Type != space.SpaceTypeOneToOne {
		return fmt.Errorf("spaceimpl: DeclineOneToOne: %q is not a 1-1 space", spaceId)
	}
	if _, err := s.tsp.SetRemoteStatus(ctx, spaceId, oneToOneDeclinedRemoteStatus); err != nil {
		return fmt.Errorf("spaceimpl: DeclineOneToOne: %w", err)
	}
	return nil
}

// RegisterIncoming records an incoming 1-1 request learned out-of-band (no
// coordinator) as a device-local pending row for the user to approve. No
// storage is materialized until AcceptOneToOne. displayHint is an optional
// name/icon snapshot for the UI. No-op if a row for the derived space
// already exists — respecting an active space or a sticky decline.
func (s *Service) RegisterIncoming(ctx context.Context, peerIdentity string, displayHint space.AccountMetadata) error {
	keys := s.app.AccountKeys()
	if keys == nil {
		return errors.New("spaceimpl: anysyncx app has no account keys")
	}
	if peerIdentity == keys.SignKey.GetPublic().Account() {
		return fmt.Errorf("spaceimpl: RegisterIncoming: %w", space.ErrSelfPair)
	}
	otherPk, err := decodeIdentity(peerIdentity)
	if err != nil {
		return fmt.Errorf("spaceimpl: RegisterIncoming: %w", err)
	}
	// Pure id derivation — must NOT create storage (pending is not
	// materialized until accept).
	spaceId, err := deriveOneToOneId(keys.SignKey, otherPk)
	if err != nil {
		return fmt.Errorf("spaceimpl: RegisterIncoming: %w", err)
	}
	rec, ok, err := s.tsp.Lookup(ctx, spaceId)
	if err != nil {
		return fmt.Errorf("spaceimpl: RegisterIncoming: read row: %w", err)
	}
	if ok {
		// Existing row: respect an active space or sticky decline (no-op).
		// For a still-pending row, (re)try resolving the peer's name — an
		// earlier attempt may have run before the peer's symkey arrived.
		if rec.LocalStatus == oneToOnePendingLocalStatus {
			s.goResolveOneToOnePeerName(peerIdentity)
		}
		return nil
	}
	if _, err := s.tsp.Add(ctx, techspace.SpaceIndexRecord{
		Id:           spaceId,
		Type:         space.SpaceTypeOneToOne,
		SpaceType:    space.SpaceTypeOneToOne,
		Name:         displayHint.Name,
		Description:  displayHint.Description,
		IconCID:      displayHint.IconCID,
		OneToOnePeer: peerIdentity,
	}); err != nil {
		return fmt.Errorf("spaceimpl: RegisterIncoming: write index entry: %w", err)
	}
	if _, err := s.tsp.SetLocalStatus(ctx, spaceId, oneToOnePendingLocalStatus); err != nil {
		return fmt.Errorf("spaceimpl: RegisterIncoming: mark pending: %w", err)
	}
	// Resolve the peer's display name from identityRepo in the background:
	// with symkey-only invites the pending row starts identity-only, so we
	// fetch + decrypt the peer's profile and write name/icon onto the row.
	s.goResolveOneToOnePeerName(peerIdentity)
	return nil
}

// goResolveOneToOnePeerName runs resolveOneToOnePeerName in the
// background, tracked by seedWG and bound to seedCtx like goSeed: Close
// cancels the coordinator round-trip and drains the goroutine before
// the tech space is torn down. No-op once closing.
func (s *Service) goResolveOneToOnePeerName(peerIdentity string) {
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		return
	}
	s.seedWG.Add(1)
	s.mu.Unlock()
	go func() {
		defer s.seedWG.Done()
		s.resolveOneToOnePeerName(s.seedCtx, peerIdentity)
	}()
}

// resolveOneToOnePeerName best-effort resolves a 1-1 peer's identityRepo
// profile (decrypted with the cached metadata symkey) into the identities
// directory and records the 1-1 space as a sighting, so the space list
// (via recordToInfo) shows the friend by name rather than identity-only.
// No-op when the symkey isn't cached yet, the coordinator is offline, the
// profile is empty, or the row is no longer a non-declined 1-1.
// Best-effort: runs through goResolveOneToOnePeerName; all failures are
// dropped (a later RegisterIncoming or key-watcher reconcile retries).
func (s *Service) resolveOneToOnePeerName(ctx context.Context, peerIdentity string) {
	keys := s.app.AccountKeys()
	if keys == nil {
		return
	}
	otherPk, err := decodeIdentity(peerIdentity)
	if err != nil {
		return
	}
	spaceId, err := deriveOneToOneId(keys.SignKey, otherPk)
	if err != nil {
		return
	}
	rec, ok := s.tsp.Get(ctx, spaceId)
	if !ok || rec.Type != space.SpaceTypeOneToOne || rec.RemoteStatus == oneToOneDeclinedRemoteStatus {
		return
	}
	// Record the sighting regardless of whether the profile resolves.
	_ = s.tsp.AddIdentitySpace(ctx, peerIdentity, spaceId)

	key := s.metadataSymKeyFor(ctx, peerIdentity)
	if key == nil {
		return
	}
	prof, ok := s.fetchIdentityProfile(ctx, peerIdentity, key)
	if !ok || prof.IsEmpty() {
		return
	}
	s.setIdentityProfile(ctx, peerIdentity, prof)
}

// activateOneToOne loads (creating storage from the armed ctx when
// missing — see ctxWithCreatePayload) and wires a 1-1, then flips its
// index row to active, clearing any pending (device-local) or declined
// (synced) state. Shared by OneToOne (initiate) and AcceptOneToOne.
// The load runs BEFORE the flips — same rule as the join loaders: a
// row must never say active while storage doesn't exist, or a crash in
// between strands a state plain Get can't heal (its adopt branch keys
// on pending, and an unarmed load can only SpacePull). A crash after
// the load leaves storage + a pending row, which the accept paths and
// Get's adoption both recover.
// peerIdentity is recorded on a freshly-created row so any of the account's
// devices can re-derive the space.
func (s *Service) activateOneToOne(ctx context.Context, spaceId, peerIdentity string) (space.Space, error) {
	// The row turns active after the load.
	defer s.vouch(spaceId)()
	if _, err := s.app.GetSpaceCreating(ctx, spaceId); err != nil {
		return nil, err
	}
	rec, ok, err := s.tsp.Lookup(ctx, spaceId)
	if err != nil {
		return nil, fmt.Errorf("spaceimpl: activate 1-1: read row: %w", err)
	}
	if ok {
		// SetRemoteStatus(active) overrides a synced decline
		// (oneToOneDeclined is non-terminal); SetLocalStatus clears a
		// device-local pending. Both no-op if already active.
		if rec.RemoteStatus != techspace.StatusActive {
			if _, err := s.tsp.SetRemoteStatus(ctx, spaceId, techspace.StatusActive); err != nil {
				return nil, fmt.Errorf("spaceimpl: activate 1-1 remote: %w", err)
			}
		}
		if rec.LocalStatus != techspace.StatusActive {
			if _, err := s.tsp.SetLocalStatus(ctx, spaceId, techspace.StatusActive); err != nil {
				return nil, fmt.Errorf("spaceimpl: activate 1-1 local: %w", err)
			}
		}
	} else if _, err := s.tsp.Add(ctx, techspace.SpaceIndexRecord{
		Id:           spaceId,
		Type:         space.SpaceTypeOneToOne,
		SpaceType:    space.SpaceTypeOneToOne,
		RemoteStatus: techspace.StatusActive,
		OneToOnePeer: peerIdentity,
	}); err != nil {
		return nil, fmt.Errorf("spaceimpl: write index entry: %w", err)
	}
	store := s.storeFor(spaceId)
	if _, err := s.ensureSpaceIndexWiring(ctx, spaceId); err != nil {
		return nil, err
	}
	sp := newSpace(spaceId, s.app, s.tsp, store, s)
	s.goSeed(sp)
	// Resolve the friend's name onto the active 1-1 row so the space list
	// shows it (no-op until we hold their symkey; best-effort).
	s.goResolveOneToOnePeerName(peerIdentity)
	return sp, nil
}

// deriveOneToOneId computes the derived 1-1 space id from the account sign
// key and the peer pubkey WITHOUT creating storage — unlike
// SpaceService.DeriveOneToOneSpace, which materializes it. Used by
// RegisterIncoming to record a pending row before the user accepts.
func deriveOneToOneId(mySignKey crypto.PrivKey, peerPub crypto.PubKey) (string, error) {
	payload, err := spacepayloads.StoragePayloadForOneToOneSpaceWithType(mySignKey, peerPub, space.SpaceTypeOneToOne)
	if err != nil {
		return "", err
	}
	return payload.SpaceHeaderWithId.Id, nil
}

// ErrJoinPending wraps the public space.ErrJoinPending for errors.Is.
var ErrJoinPending = fmt.Errorf("spaceimpl: %w", space.ErrJoinPending)

// goneInviteRow reports a row whose gone invite is settled on the network
// ACL: active (a member asking again) or joining (accepted elsewhere).
func goneInviteRow(rec techspace.SpaceIndexRecord) bool {
	st := mapStatus(rec.Type, rec.LocalStatus, rec.RemoteStatus)
	return st == space.StatusActive || st == space.StatusJoining
}

// Join implements space.Service.Join. v1 only supports RequestToJoin
// invites — AnyoneCanJoin is deferred until any-sync ships v2 of that
// invite type.
func (s *Service) Join(ctx context.Context, req space.JoinRequest) (space.Space, error) {
	if req.Invite == "" {
		return nil, errors.New("spaceimpl: Join: Invite required")
	}
	inv, err := space.DecodeInvite(req.Invite)
	if err != nil {
		return nil, fmt.Errorf("spaceimpl: Join: %w", err)
	}
	jc := s.app.JoiningClient()
	if jc == nil {
		return nil, errors.New("spaceimpl: Join: joining client unavailable")
	}
	keys := s.app.AccountKeys()
	if keys == nil {
		return nil, errors.New("spaceimpl: Join: anysyncx app has no account keys")
	}
	// The join record carries our metadata symkey only, not inline
	// name/icon: co-members cache it and read our profile from
	// identityRepo (which our account republishes on boot / UpdateMetadata).
	// req.Metadata no longer flows into the ACL.
	joinMeta, err := encodeSelfSymKeyMetadata(keys.SignKey)
	if err != nil {
		return nil, fmt.Errorf("spaceimpl: Join: derive metadata key: %w", err)
	}
	// An existing row decides whether a request may be posted at all —
	// checked before the RPC so a refused Join leaves no dangling request
	// on the chain.
	rec, exists, err := s.tsp.Lookup(ctx, inv.SpaceId)
	if err != nil {
		return nil, fmt.Errorf("spaceimpl: Join: read row: %w", err)
	}
	if exists && rec.IsDeleted() && !rec.Rejoinable() {
		return nil, fmt.Errorf("spaceimpl: Join: space %q was deleted on this account: %w",
			inv.SpaceId, space.ErrSpaceDeleted)
	}
	if exists && rec.GuestKey != "" {
		// A guest row's storage is opened under the shared guest
		// identity; a member upgrade in place is not a supported path,
		// and a request posted for it would sit on the chain with no row
		// state behind it.
		return nil, fmt.Errorf("spaceimpl: Join: space %q is a guest-mode space on this account; a member upgrade in place is %w",
			inv.SpaceId, space.ErrUnsupported)
	}
	aclHeadId, err := jc.RequestJoin(ctx, inv.SpaceId, list.RequestJoinPayload{
		InviteKey: inv.InviteKey,
		Metadata:  joinMeta,
	})
	if err != nil {
		// The record builder refuses a request from an identity the ACL
		// already grants permissions, but checks the invite first: for a
		// gone invite one more snapshot says whether the account is a
		// member. Decided by the network ACL, never the device's mirror
		// (stale for a member removed offline). Only active and joining rows
		// take it: the ACL also grants a direct add, a 1-1, and an ended join
		// the owner later added directly, which a gone invite never accepts.
		member := errors.Is(err, list.ErrInsufficientPermissions)
		if !member && exists && goneInviteRow(rec) && errors.Is(err, list.ErrNoSuchInvite) {
			res := s.resolveJoin(ctx, inv.SpaceId)
			if res.err != nil {
				return nil, unreachable(ctx, fmt.Errorf("spaceimpl: Join: read ACL: %w", res.err))
			}
			member = res.granted
		}
		if !member || !exists {
			err = translateACLError(err)
			// The mirrored role only names the refusal here: the network
			// gave no answer about the membership.
			if rec.RemoteStatus == techspace.StatusDeleted && rec.OwnRole == space.PermissionOwner {
				return nil, fmt.Errorf("spaceimpl: RequestJoin: %w: %w", space.ErrSpaceDeleted, err)
			}
			return nil, unreachable(ctx, fmt.Errorf("spaceimpl: RequestJoin: %w", err))
		}
		// An active row is a member asking again.
		if mapStatus(rec.Type, rec.LocalStatus, rec.RemoteStatus) == space.StatusActive {
			return nil, fmt.Errorf("spaceimpl: Join: space %q: %w", inv.SpaceId, space.ErrAlreadyMember)
		}
		if rec.RemoteStatus == techspace.StatusDeleted {
			return nil, s.rejoinDeleted(ctx, rec)
		}
		// Any other row: the account became a member by another route —
		// accepted after a join from another device, or added directly —
		// while this device's row still reads ended or pending. Nothing
		// watches the ACL of an unloaded space, so this is the moment to
		// notice: the space loads now and the row flips to active after the
		// load — no request, no waiter, and no synced "joining" that would
		// briefly misreport a member on the account's other devices.
		s.clearLegacyJoinMarker(ctx, rec)
		s.stopJoinWaiter(inv.SpaceId)
		s.startJoinLoad(inv.SpaceId)
		return nil, ErrJoinPending
	}
	// Nothing posted for an active row: the node that answered lists our
	// request. A member (the node is behind the accept) is not demoted to
	// joining; otherwise the request stands and the row records it below.
	if aclHeadId == "" && exists && mapStatus(rec.Type, rec.LocalStatus, rec.RemoteStatus) == space.StatusActive {
		res := s.resolveJoin(ctx, inv.SpaceId)
		if res.err != nil {
			return nil, unreachable(ctx, fmt.Errorf("spaceimpl: Join: read ACL: %w", res.err))
		}
		if res.granted {
			return nil, fmt.Errorf("spaceimpl: Join: space %q: %w", inv.SpaceId, space.ErrAlreadyMember)
		}
		aclHeadId = res.head
	}
	// Record the pending join in the tech space — SYNCED, so every
	// device of the account reads the row as joining: List shows
	// StatusJoining, nothing materializes the space, and the verdict
	// observed on any device converges the rest. A request stood (posted
	// or deduped) for an identity that is not an active member here, so
	// whatever the row carried — nothing, an ended join, a tracked row —
	// it reads joining from now on. Written even when the cached row
	// already reads joining: the write stamps a fresh version, so a
	// verdict for the PREVIOUS request still in flight from another
	// device (a withdrawal, a decline) cannot land over this request
	// under last-writer-wins and leave it orphaned on the chain.
	if !exists {
		// Type is unknown at join time (the header isn't readable until
		// the space loads) — left empty, backfilled set-once by load.
		if _, err := s.tsp.Add(ctx, techspace.SpaceIndexRecord{
			Id:           inv.SpaceId,
			RemoteStatus: techspace.JoiningRemoteStatus,
		}); err != nil {
			return nil, fmt.Errorf("spaceimpl: write index entry: %w", err)
		}
	} else {
		if _, err := s.tsp.SetRemoteStatus(ctx, inv.SpaceId, techspace.JoiningRemoteStatus); err != nil {
			return nil, fmt.Errorf("spaceimpl: mark joining: %w", err)
		}
		s.clearLegacyJoinMarker(ctx, rec)
	}
	// Persist the ACL head so the post-acceptance waiter can detect a
	// decline (a request gone from the chain at-or-after this record).
	// An empty head means the joining client posted nothing — our
	// request is already on the chain (a repeat, or a join from another
	// device: the head is device-local, so this device has none) — and
	// the current chain head serves the same probe.
	if aclHeadId == "" && (!exists || rec.AclHeadId == "") {
		if recs, gErr := jc.AclGetRecords(ctx, inv.SpaceId, ""); gErr == nil && len(recs) > 0 {
			aclHeadId = recs[len(recs)-1].Id
		}
	}
	if aclHeadId != "" {
		if _, err := s.tsp.SetAclHeadId(ctx, inv.SpaceId, aclHeadId); err != nil {
			return nil, fmt.Errorf("spaceimpl: record acl head: %w", err)
		}
	}
	// A waiter left over from the previous attempt is bound to the
	// previous request: dropping it makes the kick below rebuild one on
	// the head just stored, so a late verdict on the old request cannot
	// land on the revived row.
	s.stopJoinWaiter(inv.SpaceId)
	s.kickJoinController()
	return nil, ErrJoinPending
}

// rejoinDeleted revives the deleted row of a space whose ACL still grants
// the account: no request, the space loads. The synced joining comes
// first: the load flips only a row that left deleted, and any device
// resumes from it. An owner's delete is the network's to finish, so that
// row stays deleted.
func (s *Service) rejoinDeleted(ctx context.Context, rec techspace.SpaceIndexRecord) error {
	res := s.resolveJoin(ctx, rec.Id)
	switch {
	case res.err != nil:
		return unreachable(ctx, fmt.Errorf("spaceimpl: Join: read ACL: %w", res.err))
	case res.owner:
		return fmt.Errorf("spaceimpl: Join: space %q was deleted by this account, its owner: %w",
			rec.Id, space.ErrSpaceDeleted)
	case !res.granted:
		// Removed since the refused request: the next Join posts one.
		return fmt.Errorf("spaceimpl: Join: space %q: the account was just removed from the ACL", rec.Id)
	}
	if _, err := s.tsp.SetRemoteStatus(ctx, rec.Id, techspace.JoiningRemoteStatus); err != nil {
		return fmt.Errorf("spaceimpl: mark joining: %w", err)
	}
	s.clearLegacyJoinMarker(ctx, rec)
	s.stopJoinWaiter(rec.Id)
	s.startJoinLoad(rec.Id)
	return ErrJoinPending
}

// CancelJoin withdraws this account's pending join request — see
// space.Service.CancelJoin. Rides the joining client, never the space:
// a pending join holds no local storage and must not materialize one
// (the guard Get enforces), while the request record lives on the ACL
// chain the nodes serve directly.
func (s *Service) CancelJoin(ctx context.Context, spaceId string) error {
	rec, ok, err := s.tsp.Lookup(ctx, spaceId)
	if err != nil {
		return fmt.Errorf("spaceimpl: CancelJoin: read row: %w", err)
	}
	if !ok {
		return fmt.Errorf("spaceimpl: CancelJoin: %w %q", space.ErrSpaceUnknown, spaceId)
	}
	if mapStatus(rec.Type, rec.LocalStatus, rec.RemoteStatus) != space.StatusJoining {
		return fmt.Errorf("spaceimpl: CancelJoin: space %q: %w", spaceId, space.ErrJoinNotPending)
	}
	jc := s.app.JoiningClient()
	if jc == nil {
		return errors.New("spaceimpl: CancelJoin: joining client unavailable")
	}
	// The joining client snapshots the chain, then posts. A snapshot
	// with no pending request of ours reads as ErrNoSuchRecord; an
	// owner verdict landing between the snapshot and the post makes the
	// node reject the record instead, with an opaque transport error —
	// one re-snapshot tells the two apart, so a benign race never
	// surfaces as a hard failure.
	err = translateACLError(jc.CancelJoin(ctx, spaceId))
	if err != nil && !errors.Is(err, list.ErrNoSuchRecord) && !errors.Is(err, space.ErrPlanRequired) && ctx.Err() == nil {
		err = translateACLError(jc.CancelJoin(ctx, spaceId))
	}
	if err != nil {
		if errors.Is(err, list.ErrNoSuchRecord) {
			return s.cancelJoinWithoutRequest(ctx, spaceId)
		}
		return unreachable(ctx, fmt.Errorf("spaceimpl: CancelJoin: %w", err))
	}
	// The cancel is on the chain. A waiter holding a head would read it
	// as a decline on its next poll and stamp the same marker; stamp it
	// now so the caller observes the end state synchronously, and so a
	// device with no head (one that learned of the join from the synced
	// row) converges too. The write outlives the caller's ctx: the
	// network side is done, and a row left joining with no request
	// behind it would sit until the waiter's next poll — so on a failed
	// write the waiter is kept (kicked) as the fallback, and only after
	// a successful write is it dropped rather than left polling a request
	// that no longer exists.
	if wErr := s.markJoinEnded(context.WithoutCancel(ctx), spaceId); wErr != nil {
		s.kickJoinController()
		return fmt.Errorf("spaceimpl: CancelJoin: mark ended: %w", wErr)
	}
	s.stopJoinWaiter(spaceId)
	s.kickJoinController()
	return nil
}

// cancelJoinWithoutRequest settles a CancelJoin whose chain snapshot
// held no pending request of ours. Consensus is linear, so exactly one
// of accept / decline / cancel landed first — but the error does not say
// which, and a device that learned of the join from the synced row holds
// no head to tell a decline from a request that never existed. One more
// snapshot decides: permissions granted means the owner accepted (the
// space loads now, the request cannot be withdrawn); a request still on
// the chain means the first snapshot was stale (the waiter settles it);
// neither means the request is gone — declined, or withdrawn on another
// device whose marker has not synced yet — and the caller asked for
// exactly that end state, so the row is marked ended here.
func (s *Service) cancelJoinWithoutRequest(ctx context.Context, spaceId string) error {
	notPending := fmt.Errorf("spaceimpl: CancelJoin: space %q: %w", spaceId, space.ErrJoinNotPending)
	res := s.resolveJoin(ctx, spaceId)
	switch {
	case res.err != nil:
		// Nothing was decided: the row is left as it is (the waiter or
		// the requesting device's synced verdict settles it) and the
		// caller sees the transport failure, not a verdict.
		return unreachable(ctx, fmt.Errorf("spaceimpl: CancelJoin: space %q: read chain: %w", spaceId, res.err))
	case res.granted:
		s.stopJoinWaiter(spaceId)
		s.startJoinLoad(spaceId)
		return notPending
	case res.head != "":
		s.kickJoinController()
		return notPending
	}
	if err := s.markJoinEnded(context.WithoutCancel(ctx), spaceId); err != nil {
		s.kickJoinController()
		return fmt.Errorf("spaceimpl: CancelJoin: mark ended: %w", err)
	}
	s.stopJoinWaiter(spaceId)
	s.kickJoinController()
	return nil
}

// joiningLocalStatus is the LEGACY device-local localStatus the old Join
// stamped while a RequestToJoin was pending. Still read — mapStatus maps
// it to space.StatusJoining and the controller runs a waiter for it, so
// a join left pending across the upgrade completes — never written: the
// pending join lives in the synced techspace.JoiningRemoteStatus now.
const joiningLocalStatus = "joining"

// clearLegacyJoinMarker drops the device-local join marker of the
// pre-synced lifecycle ("joining", or the "deleted" of an ended join)
// off a row that now carries its lifecycle in the synced field. A local
// set — no DAG change; the synced state outranks the marker anyway
// (mapStatus, LocalDeleteStands), so this is hygiene, not correctness:
// a failure is logged, never returned — no caller may fail a join or a
// verdict the network already holds over it. Guest rows never carry one.
func (s *Service) clearLegacyJoinMarker(ctx context.Context, rec techspace.SpaceIndexRecord) {
	if rec.GuestKey != "" || (rec.LocalStatus != joiningLocalStatus && rec.LocalStatus != techspace.StatusDeleted) {
		return
	}
	if _, err := s.tsp.SetLocalStatus(ctx, rec.Id, ""); err != nil {
		joinLog.Warn("clear legacy join marker", zap.String("spaceId", rec.Id), zap.Error(err))
	}
}

// markJoinEnded records that the account's join ended without
// membership — the synced techspace.JoinEndedRemoteStatus every device
// converges on (Get refuses it, the eager-loader skips it, Subscribe
// emits Removed, Join revives it). Written by the waiter's decline path
// and by CancelJoin. The stored ACL head is dropped with it: it belongs
// to the request that just ended, and a later re-request must resolve
// its own.
func (s *Service) markJoinEnded(ctx context.Context, spaceId string) error {
	if _, err := s.tsp.SetRemoteStatus(ctx, spaceId, techspace.JoinEndedRemoteStatus); err != nil {
		return err
	}
	if rec, ok := s.tsp.Get(ctx, spaceId); ok {
		s.clearLegacyJoinMarker(ctx, rec)
		s.clearJoinHead(ctx, rec)
	}
	return nil
}

// clearJoinHead drops the device-local ACL head off a row that has left
// joining. A head is a credential for ONE request — the any-sync waiter
// reports a decline whenever the request is gone and the head it was
// given exists on the chain, so a head kept across requests would turn a
// lagging replica that has not seen the next request yet into a synced
// decline over it. Best-effort: a failure leaves the head for the next
// reconcile pass to clear.
func (s *Service) clearJoinHead(ctx context.Context, rec techspace.SpaceIndexRecord) {
	if rec.AclHeadId == "" {
		return
	}
	if _, err := s.tsp.SetAclHeadId(ctx, rec.Id, ""); err != nil {
		joinLog.Warn("clear acl head", zap.String("spaceId", rec.Id), zap.Error(err))
	}
}

// guestLoadingLocalStatus is the DEVICE-LOCAL localStatus stamped by
// JoinGuest while this device is still pulling the guest space's
// content. Crash-recoverable exactly like inviteLoading: the join
// controller's boot/tick pass resumes the load (no ACL waiter — the
// shared guest identity is already an ACL member); the load-complete
// flip clears it to active.
const guestLoadingLocalStatus = "guestLoading"

// guestRevokedLocalStatus is the DEVICE-LOCAL localStatus the ACL
// mirror stamps on a guest-mode row when the shared guest identity has
// been removed from the ACL (owner revoked public access). Maps to
// space.StatusGuestRevoked. Non-terminal: the mirror flips it back to
// active if a fresh ACL shows the identity active again.
const guestRevokedLocalStatus = "guestRevoked"

// JoinGuest adds a space via a guest invite — see space.Service.JoinGuest.
// No ACL write and no approval: the invite key IS the shared read-only
// guest identity, already an active ACL member. The row is recorded
// durably (synced guest key + device-local loading marker) before the
// single bounded load attempt, so a crash or offline start resumes in
// the join controller.
func (s *Service) JoinGuest(ctx context.Context, invite string) (space.Space, error) {
	if invite == "" {
		return nil, errors.New("spaceimpl: JoinGuest: invite required")
	}
	inv, err := space.DecodeInvite(invite)
	if err != nil {
		return nil, fmt.Errorf("spaceimpl: JoinGuest: %w", err)
	}
	if inv.Kind != space.InviteKindGuest {
		return nil, errors.New("spaceimpl: JoinGuest: not a guest invite — use Join")
	}
	encoded, err := crypto.EncodeKeyToString(inv.InviteKey)
	if err != nil {
		return nil, fmt.Errorf("spaceimpl: JoinGuest: encode guest key: %w", err)
	}
	rec, ok, err := s.tsp.Lookup(ctx, inv.SpaceId)
	if err != nil {
		return nil, fmt.Errorf("spaceimpl: JoinGuest: read row: %w", err)
	}
	if ok {
		rejoin := rec.GuestKey != "" && rec.RemoteStatus == techspace.GuestDeletedRemoteStatus &&
			rec.LocalStatus != techspace.StatusDeleted
		if rec.IsDeleted() && !rejoin {
			return nil, fmt.Errorf("spaceimpl: JoinGuest: space %q was deleted on this account (tombstones are sticky): %w",
				inv.SpaceId, space.ErrSpaceDeleted)
		}
		if rec.GuestKey == "" {
			if mapStatus(rec.Type, rec.LocalStatus, rec.RemoteStatus) == space.StatusJoining {
				return nil, fmt.Errorf("spaceimpl: JoinGuest: space %q has a member join request pending on this account: %w",
					inv.SpaceId, space.ErrJoinPending)
			}
			return nil, fmt.Errorf("spaceimpl: JoinGuest: space %q is already tracked by this account — guest access would demote it: %w",
				inv.SpaceId, space.ErrAlreadyMember)
		}
		// Guest row already exists (another device joined, a prior
		// attempt, or a guestDeleted row being re-added) — refresh the
		// key when the invite carries a rotated one (owner revoked +
		// re-created), then (re)drive the load.
		if rec.GuestKey != encoded {
			if _, err := s.tsp.SetGuestKey(ctx, inv.SpaceId, encoded); err != nil {
				return nil, fmt.Errorf("spaceimpl: JoinGuest: refresh guest key: %w", err)
			}
			// The loaded runtime (commonspace AND the Store's cached
			// objects/trees) still signs and decrypts as the old
			// identity; tear it all down so the next load rebuilds with
			// the fresh key. Disk state stays.
			if err := s.closeSpaceRuntime(ctx, inv.SpaceId); err != nil {
				return nil, fmt.Errorf("spaceimpl: JoinGuest: reset runtime: %w", err)
			}
		}
		if rejoin {
			// Un-delete AFTER the loading marker is durable, mirroring
			// AcceptInvite: a crash between the two writes must leave a
			// resumable marker, never an account-wide un-delete nobody
			// finishes. loadAcceptedInvite completes the flip when it
			// finds the marker with the row still guestDeleted.
			if _, err := s.tsp.SetLocalStatus(ctx, inv.SpaceId, guestLoadingLocalStatus); err != nil {
				return nil, fmt.Errorf("spaceimpl: JoinGuest: mark loading: %w", err)
			}
			if _, err := s.tsp.SetRemoteStatus(ctx, inv.SpaceId, techspace.StatusActive); err != nil {
				return nil, fmt.Errorf("spaceimpl: JoinGuest: un-delete: %w", err)
			}
		}
	} else {
		// Type unknown until the guest space loads; backfilled by load.
		if _, err := s.tsp.Add(ctx, techspace.SpaceIndexRecord{
			Id:           inv.SpaceId,
			RemoteStatus: techspace.StatusActive,
			GuestKey:     encoded,
		}); err != nil {
			return nil, fmt.Errorf("spaceimpl: JoinGuest: write index entry: %w", err)
		}
	}
	if _, err := s.tsp.SetLocalStatus(ctx, inv.SpaceId, guestLoadingLocalStatus); err != nil {
		return nil, fmt.Errorf("spaceimpl: JoinGuest: mark loading: %w", err)
	}
	sp, err := s.load(ctx, inv.SpaceId)
	if err != nil {
		// Content not pullable yet (or offline). The join controller owns
		// the retry; the guest row itself is already durable.
		s.kickJoinController()
		return nil, space.ErrGuestJoinPending
	}
	if _, err := s.tsp.SetLocalStatus(ctx, inv.SpaceId, techspace.StatusActive); err != nil {
		return nil, fmt.Errorf("spaceimpl: JoinGuest: flip active: %w", err)
	}
	s.kickJoinController() // reap any pending-load bookkeeping
	return sp, nil
}

// inviteLoadingLocalStatus is the DEVICE-LOCAL localStatus stamped by
// AcceptInvite while this device is still pulling the accepted space's
// content. Crash-recoverable: the join controller's boot/tick pass
// resumes the load (no ACL waiter — the account is already a member);
// loadJoinedSpace clears it to active. Maps to StatusActive via
// mapStatus' default — the synced accept already happened, loading is a
// device detail, and the account's other devices show Active too.
const inviteLoadingLocalStatus = "inviteLoading"

// AcceptInvite approves a direct-add invite by space id: flips the
// SYNCED row status to active (every device converges — declined is
// non-terminal, so this also un-declines) and loads the space. The
// account is already an ACL member, so unlike Join there is nothing to
// wait for on the ACL — just a pull-until-available load. One bounded
// synchronous attempt is made; if the content isn't pullable yet
// (add still propagating, offline) it returns (nil,
// ErrInviteAcceptPending) and the join controller finishes the load
// durably in the background.
func (s *Service) AcceptInvite(ctx context.Context, spaceId string) (space.Space, error) {
	rec, ok, err := s.tsp.Lookup(ctx, spaceId)
	if err != nil {
		return nil, fmt.Errorf("spaceimpl: AcceptInvite: read row: %w", err)
	}
	if !ok {
		return nil, fmt.Errorf("spaceimpl: AcceptInvite: %w %q", space.ErrSpaceUnknown, spaceId)
	}
	if rec.Type == space.SpaceTypeOneToOne {
		return nil, fmt.Errorf("spaceimpl: AcceptInvite: %q %w — use AcceptOneToOne", spaceId, space.ErrIsOneToOne)
	}
	if rec.IsDeleted() {
		return nil, fmt.Errorf("spaceimpl: AcceptInvite: space %q is deleted", spaceId)
	}
	if rec.RemoteStatus == techspace.JoiningRemoteStatus || rec.LocalStatus == joiningLocalStatus {
		// A token-join awaiting owner approval: accepting it here would
		// clobber the joining state and tear down its ACL waiter,
		// silencing an eventual owner decline. (The legacy device-local
		// marker rides a remote=active row, which the switch below would
		// otherwise take for an idempotent re-accept.)
		return nil, fmt.Errorf("spaceimpl: AcceptInvite: space %q is awaiting join approval, not a direct-add invite", spaceId)
	}
	switch rec.RemoteStatus {
	case techspace.InvitePendingRemoteStatus, techspace.InviteDeclinedRemoteStatus:
	case techspace.StatusActive:
		// Idempotent re-accept / resume of an interrupted load — but only
		// from a plain active/loading row; any other device-local
		// lifecycle (offloaded, …) is not this API's business.
		switch rec.LocalStatus {
		case "", techspace.StatusActive, inviteLoadingLocalStatus:
		default:
			return nil, fmt.Errorf("spaceimpl: AcceptInvite: space %q is %w", spaceId, space.ErrNotInvitePending)
		}
	default:
		return nil, fmt.Errorf("spaceimpl: AcceptInvite: space %q is %w", spaceId, space.ErrNotInvitePending)
	}
	// Persist the loading obligation BEFORE the synced accept flip: a
	// crash between the two writes must leave a resumable marker, never a
	// durable account-wide accept nobody finishes. loadAcceptedInvite
	// completes the remote flip when it finds the marker with the row
	// still invite-pending.
	if rec.LocalStatus != techspace.StatusActive {
		if _, err := s.tsp.SetLocalStatus(ctx, spaceId, inviteLoadingLocalStatus); err != nil {
			return nil, fmt.Errorf("spaceimpl: AcceptInvite: mark loading: %w", err)
		}
	}
	if rec.RemoteStatus != techspace.StatusActive {
		if _, err := s.tsp.SetRemoteStatus(ctx, spaceId, techspace.StatusActive); err != nil {
			return nil, fmt.Errorf("spaceimpl: AcceptInvite: %w", err)
		}
	}
	sp, err := s.Get(ctx, spaceId)
	if err != nil {
		// Content not pullable yet (or offline). The join controller owns
		// the retry; the accept itself is already durable.
		s.kickJoinController()
		return nil, ErrInviteAcceptPending
	}
	if _, err := s.tsp.SetLocalStatus(ctx, spaceId, techspace.StatusActive); err != nil {
		return nil, fmt.Errorf("spaceimpl: AcceptInvite: flip active: %w", err)
	}
	s.kickJoinController() // reap any pending-load bookkeeping
	return sp, nil
}

// ErrInviteAcceptPending is returned by AcceptInvite when the accept was
// recorded but the space content is not pullable yet. Wraps the public
// space.ErrInviteAcceptPending for errors.Is.
var ErrInviteAcceptPending = fmt.Errorf("spaceimpl: %w", space.ErrInviteAcceptPending)

// DeclineInvite rejects a direct-add invite. Writes the synced, sticky
// InviteDeclined marker so the request is suppressed on every device; a
// later AcceptInvite overrides it (non-terminal). No ACL write happens —
// the account stays a member on the space's ACL — and nothing was
// materialized, so there is nothing to offload.
func (s *Service) DeclineInvite(ctx context.Context, spaceId string) error {
	rec, ok, err := s.tsp.Lookup(ctx, spaceId)
	if err != nil {
		return fmt.Errorf("spaceimpl: DeclineInvite: read row: %w", err)
	}
	if !ok {
		return fmt.Errorf("spaceimpl: DeclineInvite: %w %q", space.ErrSpaceUnknown, spaceId)
	}
	if rec.Type == space.SpaceTypeOneToOne {
		return fmt.Errorf("spaceimpl: DeclineInvite: %q %w — use DeclineOneToOne", spaceId, space.ErrIsOneToOne)
	}
	switch rec.RemoteStatus {
	case techspace.InviteDeclinedRemoteStatus:
		return nil // idempotent
	case techspace.InvitePendingRemoteStatus:
	default:
		return fmt.Errorf("spaceimpl: DeclineInvite: space %q is %w", spaceId, space.ErrNotInvitePending)
	}
	if _, err := s.tsp.SetRemoteStatus(ctx, spaceId, techspace.InviteDeclinedRemoteStatus); err != nil {
		return fmt.Errorf("spaceimpl: DeclineInvite: %w", err)
	}
	return nil
}

// Close stops what the SDK owns per space: the background goroutines,
// the inbox, the deletion and join controllers, every watcher, then
// each loaded space's Store. The any-sync side of each space is owned
// by the App's space cache and torn down separately by App.Close.
func (s *Service) Close(_ context.Context) error {
	// Stop spawning new lazy-seed goroutines, cancel any in flight, and
	// wait for them to return before the caller tears down the store /
	// tech space — otherwise a background seed can race teardown
	// (techspace.Service.Get vs Close, store use-after-close).
	s.mu.Lock()
	s.closing = true
	s.mu.Unlock()
	s.seedCancel()
	s.seedWG.Wait()
	// Stop the 1-1 inbox notifier + send-retry loop before draining the
	// rest — both write the tech space, which Close tears down after this.
	s.stopOneToOneInbox()
	// Stop the deletion reconciler before draining watchers — it may
	// otherwise kick off an OffloadSpace (which stops watchers) during
	// shutdown.
	if s.delCancel != nil {
		s.delCancel()
	}
	s.delWG.Wait()
	// Stop the join controller and close any live ACL waiters before
	// draining members watchers — onFinish loads a space (which starts
	// watchers), so it must not run during shutdown.
	if s.joinCancel != nil {
		s.joinCancel()
	}
	s.joinWG.Wait()
	s.stopJoinWaiters()
	s.watchers.stopAll()
	s.closeStores()
	_ = s.sweeper.Close()
	return nil
}

// closeStores closes every loaded space's Store: its drainer, read-state
// materializer and reindex sweep write the SDK db, which the caller
// closes next. Offload closes a store on its own; this covers the
// spaces still loaded at shutdown. The closed stores stay in the map,
// and storeOnce publishes only closed ones from here on (closing is
// set), so a sync message during app teardown starts nothing new.
// Builds in flight at the end of the pass are waited out: the
// constructor writes the db, and the caller closes it once Close
// returns. Concurrent: a store waits out its sweep's tree replay and
// in-flight applies.
func (s *Service) closeStores() {
	s.mu.Lock()
	stores := maps.Clone(s.stores)
	s.mu.Unlock()
	var wg sync.WaitGroup
	for id, st := range stores {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := st.Close(); err != nil {
				offloadLog.Warn("close store", zap.String("spaceId", id), zap.Error(err))
			}
		}()
	}
	wg.Wait()
	s.waitOffloads()
	s.waitStoreBuilds()
}

// goSeed launches the spaceIndex lazy-seed in the background, tracked by
// seedWG and bound to seedCtx so Close can drain it. No-op once closing —
// keeps the WaitGroup from gaining work during shutdown.
func (s *Service) goSeed(sp *spaceImpl) {
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		return
	}
	s.seedWG.Add(1)
	s.mu.Unlock()
	go func() {
		defer s.seedWG.Done()
		sp.maybeLazySeedSpaceIndex(s.seedCtx)
		sp.publishOneToOneKey(s.seedCtx)
	}()
}

// ResolveIdentityProfilesAsync runs ResolveIdentityProfiles in the
// background, tracked by seedWG and bound to seedCtx so Close cancels
// and drains it — the goroutine can never race teardown of the tech
// space or the coordinator client. No-op once closing. Called from
// sdk.Open on every boot.
func (s *Service) ResolveIdentityProfilesAsync() {
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		return
	}
	s.seedWG.Add(1)
	s.mu.Unlock()
	go func() {
		defer s.seedWG.Done()
		s.ResolveIdentityProfiles(s.seedCtx)
	}()
}

// KickProfiles queues an identityRepo refetch on every running members
// watcher's profile loop. Called by the SDK after the caller publishes
// their own profile via Account.UpdateMetadata so the self-view
// propagates without waiting for the slow tick.
func (s *Service) KickProfiles() {
	s.watchers.kickProfiles()
}

// SpaceRegistry implementation. Routes between the tech-space (which
// owns its own one-tree index) and regular spaces (which route
// through their per-space Store).

func (s *Service) isClosing() bool {
	s.mu.Lock()
	closing := s.closing
	s.mu.Unlock()
	return closing
}

func (s *Service) isClosingOrOffloading(spaceId string) bool {
	s.mu.Lock()
	busy := s.closing || s.offloading[spaceId] != nil
	s.mu.Unlock()
	return busy
}

func (s *Service) checkSpaceStoreBuild(ctx context.Context, spaceId string) (storeBuildMeta, error) {
	if err := ctx.Err(); err != nil {
		return storeBuildMeta{}, err
	}
	if s.isClosingOrOffloading(spaceId) {
		return storeBuildMeta{}, errSpaceOffloading
	}
	if s.app != nil && !s.app.SpaceExists(spaceId) {
		return storeBuildMeta{}, errSpaceOffloading
	}
	if s.tsp != nil && spaceId != s.tsp.SpaceId() {
		rec, ok, err := s.tsp.Lookup(ctx, spaceId)
		if err != nil {
			if ctx.Err() != nil {
				return storeBuildMeta{}, ctx.Err()
			}
			return storeBuildMeta{}, err
		}
		if ok && rec.IsDeleted() && !rec.JoinEnded() {
			return storeBuildMeta{}, errSpaceOffloading
		}
		return storeBuildMeta{rec: rec, hasLookup: true, recFound: ok}, nil
	}
	return storeBuildMeta{}, nil
}

func (s *Service) canRetryClosedStore(ctx context.Context, spaceId string, prev *spaceobjects.Store) (*spaceobjects.Store, bool) {
	if _, err := s.checkSpaceStoreBuild(ctx, spaceId); err != nil {
		return nil, false
	}
	next, err := s.storeForSync(ctx, spaceId)
	if err != nil || next == nil {
		return nil, false
	}
	return next, next != prev
}

// GetTree resolves a tree by (spaceId, treeId). Tech-space lookups
// route to techspace.Service; everything else loads via the
// per-space Store, which builds the listener-bound *object.Object
// so inbound changes flow into the controller.
func (s *Service) GetTree(ctx context.Context, spaceId, treeId string) (objecttree.ObjectTree, error) {
	if spaceId == s.tsp.SpaceId() {
		return s.tsp.GetTree(ctx, spaceId, treeId)
	}
	store, err := s.storeForSync(ctx, spaceId)
	if err != nil {
		return nil, err
	}
	obj, err := store.Get(ctx, treeId)
	if errors.Is(err, ocache.ErrClosed) {
		if next, ok := s.canRetryClosedStore(ctx, spaceId, store); ok {
			obj, err = next.Get(ctx, treeId)
		}
	}
	if err != nil {
		return nil, err
	}
	tree := obj.Tree()
	if tree == nil {
		return nil, fmt.Errorf("spaceimpl: tree %s/%s has no bound any-sync tree", spaceId, treeId)
	}
	return tree, nil
}

// HasTree reports whether (spaceId, treeId) is already in local storage.
func (s *Service) HasTree(ctx context.Context, spaceId, treeId string) (bool, error) {
	if spaceId == s.tsp.SpaceId() {
		return s.tsp.HasTree(ctx, spaceId, treeId)
	}
	store, err := s.storeForSync(ctx, spaceId)
	if err != nil {
		return false, err
	}
	return store.HasTree(ctx, treeId)
}

// PutTree binds a remote-delivered tree payload. Tech-space's
// index tree is locally created, never put from the network — the
// tech-space's adapter rejects this, which is the correct behavior.
func (s *Service) PutTree(ctx context.Context, spaceId string, payload treestorage.TreeStorageCreatePayload) error {
	if spaceId == s.tsp.SpaceId() {
		return s.tsp.PutTree(ctx, spaceId, payload)
	}
	store, err := s.storeForSync(ctx, spaceId)
	if err != nil {
		return err
	}
	if _, err := store.PutTreeFromPayload(ctx, payload); err != nil {
		return err
	}
	return nil
}

// MarkTreeDeleted is the soft-delete hook fired when the settings
// tree announces a deletion for a tree not present in local storage.
// Reflects the deletion in local materialized state and drops the
// cached object so a future load reflects the deleted state.
// Tech-space defers to its own adapter (the index tree itself is
// never marked deleted).
func (s *Service) MarkTreeDeleted(ctx context.Context, spaceId, treeId string) error {
	if spaceId == s.tsp.SpaceId() {
		return s.tsp.MarkTreeDeleted(ctx, spaceId, treeId)
	}
	store, err := s.storeForSync(ctx, spaceId)
	if err != nil {
		return err
	}
	return store.MarkTreeDeleted(ctx, treeId)
}

// DeleteTree performs the per-tree cleanup the deletion-manager
// drives: marks the any-sync tree storage deleted via tree.Delete()
// and drops our cached *object.Object. Tech-space defers to its
// own adapter (the index tree is never explicitly deleted).
func (s *Service) DeleteTree(ctx context.Context, spaceId, treeId string) error {
	if spaceId == s.tsp.SpaceId() {
		return s.tsp.DeleteTree(ctx, spaceId, treeId)
	}
	store, err := s.storeForSync(ctx, spaceId)
	if err != nil {
		return err
	}
	return store.DeleteTree(ctx, treeId)
}

// ShouldPullTree is the selective-sync pull decision for a
// locally-missing tree announced by a head update. The tech space is
// always fully synced; regular spaces delegate to their Store, which
// classifies by the update's root changeType and, when declining,
// refreshes the tree's heads-only stub so the sync diff converges.
func (s *Service) ShouldPullTree(ctx context.Context, spaceId, treeId string, root *treechangeproto.RawTreeChangeWithId, heads []string) bool {
	if spaceId == s.tsp.SpaceId() {
		return true
	}
	store, err := s.storeForSync(ctx, spaceId)
	if err != nil {
		return false
	}
	return store.ShouldPullTree(ctx, treeId, root, heads)
}

// PullFirst lists the trees a sync round handles before the rest, in a
// regular space: the spaceIndex, so the space name reaches a joiner
// before the rest of the space, and then the definitions this device
// already knows of —
//
//   - the bundle roots the spaceIndex lists, the register and every
//     root claimed: a bundle that declares a type or a collection does
//     it on its root, whose changeType is a plain object's, so
//     PullFirstTypes cannot find it;
//   - the type and collection objects that are local: a device that
//     holds the space pushes its trees to a peer that lacks them, and
//     this puts the definitions at the front of that push. A joiner
//     has none of them yet and finds them among the trees it fetches
//     (PullFirstTypes).
//
// The tech space has none.
//
// Reads rows only, from collections that exist: the spaceIndex id is
// derived from the space id, and nothing here builds a store, loads an
// object or creates a collection. A round can run while the space is
// being offloaded, and resolving through storeFor would rebuild the
// store the offload just closed.
func (s *Service) PullFirst(ctx context.Context, spaceId string) []string {
	if spaceId == s.tsp.SpaceId() {
		return nil
	}
	indexId, err := spaceIndexTreeId(spaceId)
	if err != nil {
		return nil
	}
	ids := []string{indexId}
	if s.db == nil {
		return ids
	}
	ids = append(ids, s.rowStrings(ctx, indexId+"_"+spaceindex.BundlesDataset, nil, bundleRowRoots)...)
	objects := spaceId + "_" + spaceobjects.SpaceObjectsCollection
	ids = append(ids, s.rowStrings(ctx, objects, spaceobjects.LiveTypeRowsFilter, rowId)...)
	ids = append(ids, s.rowStrings(ctx, objects, spaceobjects.LiveCollectionRowsFilter, rowId)...)
	return ids
}

func rowId(row *anyenc.Value) []string { return []string{row.GetString("id")} }

// bundleRowRoots returns every root a bundle row names: the register
// and each root ever claimed. Which of them wins is the read path's
// decision (a claimed canonical root beats the register); naming them
// all needs none.
func bundleRowRoots(row *anyenc.Value) []string {
	out := []string{row.GetString(spaceindex.FieldBundleRootId)}
	for _, v := range row.GetArray(spaceindex.FieldBundleRoots) {
		if b, err := v.StringBytes(); err == nil {
			out = append(out, string(b))
		}
	}
	return out
}

// rowStrings returns what pick takes from every live row of an existing
// collection that matches filter; nothing when the collection does not
// exist.
func (s *Service) rowStrings(ctx context.Context, collection string, filter any, pick func(row *anyenc.Value) []string) []string {
	coll, err := s.db.OpenCollection(ctx, collection)
	if err != nil {
		return nil
	}
	iter, err := coll.Find(filter).Iter(ctx)
	if err != nil {
		return nil
	}
	defer iter.Close()
	var out []string
	for iter.Next() {
		doc, err := iter.Doc()
		if err != nil {
			continue
		}
		v := doc.Value()
		if v == nil || v.Get(crdt.DeletedAtField) != nil {
			continue
		}
		for _, str := range pick(v) {
			if str != "" {
				out = append(out, str)
			}
		}
	}
	return out
}

// pullFirstTypes are the root changeTypes of definition objects: a
// type (typesAPI.Create) and a collection (collectionsAPI.Create).
var pullFirstTypes = []string{typeChangeType, collectionChangeType}

// PullFirstTypes lists the root changeTypes the sync job materializes
// ahead of the other trees it fetched: types and collections, so the
// objects that follow apply at once instead of parking until their
// definition arrives. None for the tech space, whose rounds a caller
// reads right after, and none under selective sync, whose fetch path
// classifies every tree on its own.
func (s *Service) PullFirstTypes(spaceId string) []string {
	if spaceId == s.tsp.SpaceId() {
		return nil
	}
	if s.app != nil && len(s.app.SelectiveTreeTypes()) > 0 {
		return nil
	}
	return pullFirstTypes
}

// ReleaseTree hands a tree the sync job materialized to its store's
// release (Store.Release). A space with no store holds nothing to
// release, and none is built for it.
func (s *Service) ReleaseTree(spaceId, treeId string) {
	s.mu.Lock()
	st := s.stores[spaceId]
	s.mu.Unlock()
	if st != nil {
		st.Release(treeId)
	}
}

// Compile-time check that we satisfy the registry contract.
var _ anysyncx.SpaceRegistry = (*Service)(nil)

// mapStatus collapses (type, localStatus, remoteStatus) into the public
// space.Status enum.
func mapStatus(typ, local, remote string) space.Status {
	switch {
	case remote == techspace.StatusDeleted:
		// Account-wide delete (synced) — propagated to every device.
		return space.StatusDeleted
	case remote == techspace.OneToOneDeletedStatus:
		// 1-1 delete (synced, non-terminal): offloaded everywhere but
		// re-creatable. Surfaced as Deleted; checked before the
		// declined/pending 1-1 cases.
		return space.StatusDeleted
	case remote == techspace.GuestDeletedRemoteStatus:
		// Guest-space delete (synced, non-terminal): offloaded
		// everywhere, re-addable via JoinGuest. Surfaced as Deleted.
		return space.StatusDeleted
	case remote == techspace.JoinEndedRemoteStatus:
		// Ended join (synced, non-terminal): the owner declined or the
		// account withdrew, observed on any device. Surfaced as Deleted;
		// Join revives it.
		return space.StatusDeleted
	case remote == techspace.JoiningRemoteStatus:
		// Pending join (synced): the account-wide truth, ranked above the
		// device-local cases so a legacy ended-join marker left on this
		// device cannot hide a join re-requested from another one.
		return space.StatusJoining
	case local == techspace.StatusDeleted && (remote == "" || remote == techspace.StatusActive):
		// Device-local deleted marker — the legacy ended join (declined
		// or withdrawn before the lifecycle was synced). Must report
		// Deleted even though remote is still active, else it surfaces as
		// Active and clients trusting the mapped status adopt a space the
		// account is not a member of. No current writer stamps it; it
		// stays readable until a synced lifecycle state lands over it —
		// a re-request from another device, a direct add — which is the
		// newer account-wide truth and reads through (LocalDeleteStands).
		return space.StatusDeleted
	case remote == oneToOneDeclinedRemoteStatus:
		// Synced, sticky 1-1 decline — account-wide (could be declined on
		// another device). Checked before the pending/active cases.
		return space.StatusOneToOneDeclined
	case remote == techspace.InviteDeclinedRemoteStatus:
		// Synced, sticky direct-add decline — account-wide, non-terminal
		// (AcceptInvite overrides).
		return space.StatusInviteDeclined
	case typ == space.SpaceTypeOneToOne && remote == techspace.StatusActive:
		// Account-scoped resolution wins over a device-local pending. A 1-1
		// processed (accepted/initiated) on ANY device carries synced
		// remote=active; a stale pending — e.g. an old inbox invite replayed
		// on another/new device before the active row synced in — must not
		// shadow it. "Processed is account-scoped": the synced row is the
		// truth, the local pending is just this device's unresolved view.
		return space.StatusActive
	case local == oneToOnePendingLocalStatus:
		return space.StatusOneToOnePending
	case remote == techspace.InvitePendingRemoteStatus:
		// Synced direct-add pending: the account was added to the space's
		// ACL and no device has accepted or declined yet. Before the
		// joining/local cases — until the accept commits the synced active
		// flip, the account-wide truth is still "pending".
		return space.StatusInvitePending
	case local == joiningLocalStatus:
		// Legacy device-local pending join — see joiningLocalStatus.
		return space.StatusJoining
	case local == guestRevokedLocalStatus:
		// Guest-mode space whose shared identity was removed from the
		// ACL. Device-local (each device's mirror detects it) and
		// non-terminal — the mirror self-heals back to active.
		return space.StatusGuestRevoked
	case typ == space.SpaceTypeOneToOne && local != techspace.StatusActive && remote != techspace.StatusActive:
		// A 1-1 row that exists but carries no active/declined signal and no
		// device-local pending: the row synced from the device that
		// registered the request before this device set its own status.
		// Surface it as an incoming request rather than Unknown.
		return space.StatusOneToOnePending
	case local == "" && remote == "":
		// localStatus is device-local and absent means active; remote
		// absent too means we have no info yet.
		return space.StatusUnknown
	default:
		return space.StatusActive
	}
}

// nothingToDelete reports an answer of the coordinator to a signed
// delete that leaves this account nothing to delete on the network: the
// coordinator does not know the space, holds it as another account's,
// or holds it as in deletion or deleted. Any other error settles
// nothing: the coordinator was not reached, or failed.
func nothingToDelete(err error) bool {
	return errors.Is(err, coordinatorproto.ErrSpaceNotExists) ||
		errors.Is(err, coordinatorproto.ErrSpaceIsCreated) ||
		errors.Is(err, coordinatorproto.ErrSpaceDeletionPending) ||
		errors.Is(err, coordinatorproto.ErrSpaceIsDeleted)
}
