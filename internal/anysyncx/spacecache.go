package anysyncx

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/anyproto/any-sync/app/logger"
	"github.com/anyproto/any-sync/app/ocache2"
	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/object/accountdata"
	"github.com/anyproto/any-sync/commonspace/spacepayloads"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"go.uber.org/zap"
)

var cacheLog = logger.NewNamed("anysyncx.spacecache")

// SpaceHandle is the handle returned by App.GetSpace. Callers operate
// on it for the duration of a logical operation; the underlying
// commonspace.Space is reachable via Inner. A loaded space stays loaded
// until it is evicted, offloaded or the App closes.
type SpaceHandle interface {
	Id() string
	Inner() commonspace.Space
	// SyncHeads forces an immediate head-sync (diff) round on this
	// space, rather than waiting for the periodic timer. Blocks until
	// the round completes and returns its error verbatim.
	SyncHeads(ctx context.Context) error
	// Attachment is the upper layer's part of the space, nil when no
	// hooks were wired at load.
	Attachment() SpaceAttachment
}

// SpaceHooks is the upper layer's part of a space load.
type SpaceHooks interface {
	// Admit refuses the load of a space that must not be opened, or
	// pulled, on this device now. A load is shared by its callers, so the
	// answer depends on shared state only, never on who asks.
	Admit(ctx context.Context, spaceId string) error
	// Attach builds the upper layer's part of the space over its
	// initialised commonspace. The space is not in the cache yet: Attach
	// and the attachment's Start must not get the space from the App.
	Attach(ctx context.Context, sp commonspace.Space) (SpaceAttachment, error)
}

// bareCtx is a ctx with its values hidden.
type bareCtx struct{ context.Context }

// Value reports no value for any key.
func (bareCtx) Value(any) any { return nil }

// spaceCache holds the loaded runtimes by space id. A load takes no
// input: what it needs is the App's.
type spaceCache = ocache2.Cache[string, struct{}, *spaceRuntime]

// SpaceSeed describes a load that can build its space's storage locally.
type SpaceSeed struct {
	// Prepare runs while the space cannot load, before the load. build
	// creates the storage when the space has none. Unset, the section
	// only builds. A loaded space is left alone: Prepare does not run.
	Prepare func(ctx context.Context, build func() (created bool, err error)) error
	Payload spacestorage.SpaceStorageCreatePayload
}

// loadSet counts the space loads in flight, per id.
type loadSet struct {
	ids map[string]int
	mu  sync.Mutex
}

func newLoadSet() *loadSet { return &loadSet{ids: make(map[string]int)} }

// begin enters one load of id; end leaves it.
func (l *loadSet) begin(id string) (end func()) {
	l.mu.Lock()
	l.ids[id]++
	l.mu.Unlock()
	return func() {
		l.mu.Lock()
		if l.ids[id]--; l.ids[id] <= 0 {
			delete(l.ids, id)
		}
		l.mu.Unlock()
	}
}

// list returns the ids with a load in flight.
func (l *loadSet) list() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Collect(maps.Keys(l.ids))
}

// newSpaceCache builds the cache. The loader fully wires a space —
// NewSpace, Init, register — so callers reach a ready Space straight
// from Get. A load belongs to the cache: it runs under the cache's
// context and ends when its last waiter leaves.
//
// The cache has no TTL: once a commonspace.Space is loaded it stays
// loaded for the SDK lifetime. Loaded spaces own only headsync
// + syncacl + a small set of tree handles per active object — the
// per-space memory floor is bounded and well below what auto-eviction
// was designed to claw back. Keeping spaces resident lets headsync /
// syncacl stay subscribed at all times so a peer that wakes up offline
// receives ACL updates and pushed changes without anyone touching the
// space first. Eviction also broke the inverse case: if no caller
// referenced a space for the TTL after boot, periodic headsync
// never fired at all (the per-space components only start on first
// app.GetSpace), so an idle peer would silently fall behind.
func (a *App) newSpaceCache() *spaceCache {
	return ocache2.New(a.loadSpaceForCache, ocache2.Options{})
}

// admit asks the wired hooks whether spaceId may load. Nothing wired
// admits. The hooks get the ctx's cancellation without its values.
func (a *App) admit(ctx context.Context, spaceId string) error {
	h := a.spaceHooks.Load()
	if h == nil {
		return nil
	}
	return (*h).Admit(bareCtx{ctx}, spaceId)
}

// loadSpaceForCache is the cache's loader. Independent of "is this a
// regular space or the tech space" — both flow through here. Admission
// comes first: a refused load opens and pulls nothing. Missing storage
// is pulled; a create builds it before the load (LoadSeeded). The
// runtime is built part by part and published last; a load that fails
// once the commonspace exists closes what it built.
func (a *App) loadSpaceForCache(ctx context.Context, id string, _ struct{}) (*spaceRuntime, error) {
	defer a.loads.begin(id)()
	if err := a.admit(ctx, id); err != nil {
		return nil, err
	}
	guestKey, err := a.guestKeyFor(id)
	if err != nil {
		return nil, fmt.Errorf("anysyncx: guest key %s: %w", id, err)
	}
	// The Tracker is constructed lazily and reused across reloads of
	// the same spaceId; we wire it as commonspace.Deps.SyncStatus so
	// any-sync dispatches HeadsChange / ObjectReceive / HeadsApply
	// straight into it.
	tracker := a.syncStatus.For(id)

	rt := newSpaceRuntime(a, id)
	rt.ts = a.buildTreeSyncerForSpace(id)
	deps := commonspace.Deps{
		SyncStatus: tracker,
		TreeSyncer: rt.ts,
		Indexer:    a.newKVDispatcher(id),
	}
	// Guest-mode space: override the space app's account service so the
	// commonspace signs (and resolves ACL keys) as the shared guest
	// identity instead of this account. The device peer key stays real —
	// network auth is peer-level; space-level identity is what the ACL
	// checks. commonspace registers Deps.AccountService into the
	// per-space app when set.
	if guestKey != nil {
		deps.AccountService = newAccount(accountdata.New(a.keys.PeerKey, guestKey))
	}
	ctx, storeRefs := withLoadScope(ctx)
	cs, err := a.spaceService.NewSpace(ctx, id, deps)
	if err != nil {
		rt.cancel()
		storeRefs.releaseExcept(ctx, nil)
		if errors.Is(err, spacestorage.ErrSpaceStorageMissing) {
			return nil, fmt.Errorf("anysyncx: space %s not found locally: %w", id, err)
		}
		return nil, fmt.Errorf("anysyncx: NewSpace %s: %w", id, err)
	}
	// The space owns its storage reference and the runtime takes one of
	// its own; nothing else the load took has an owner. Wire the
	// StateStorage observer BEFORE cs.Init starts headsync's headUpdater
	// goroutine, which reads the observer in SetHash.
	rt.cs = cs
	rt.storage = a.storage.hold(cs.Storage())
	storeRefs.releaseExcept(ctx, cs.Storage())
	if state, stErr := cs.Storage().StateStorage().GetState(ctx); stErr == nil && state.NewHash != "" {
		a.headCache.Set(id, state.NewHash)
	}
	cs.Storage().StateStorage().SetObserver(a.headCache.observerFor(id))
	loadSnap := a.sampleAuthLoad(id)
	// Init starts loops that call back before it returns: they find the
	// runtime in the table and wait for its publish.
	a.sync.put(rt)
	// A load that fails or panics past this point closes what it built.
	loaded, inInit := false, true
	defer func() {
		if !loaded {
			_ = rt.close(inInit)
		}
	}()
	if err := cs.Init(ctx); err != nil {
		return nil, fmt.Errorf("anysyncx: Init %s: %w", id, err)
	}
	inInit = false
	if err := a.attach(ctx, rt); err != nil {
		return nil, err
	}
	if !a.registerTreeSyncer(id, rt.ts) {
		return nil, fmt.Errorf("anysyncx: load %s: %w", id, ErrSpaceClosing)
	}

	// Register system trees the rollup must ignore. ACL fires only
	// HeadsReceive (which the tracker no-ops anyway), but the settings
	// tree is a regular synctree that fires HeadsChange / HeadsApply —
	// excluding it keeps the Pending count tied to user-visible trees.
	// The spaceIndex object id is registered by the attachment.
	if acl := cs.Acl(); acl != nil {
		tracker.AddExcluded(acl.Id())
	}
	if st := cs.Storage(); st != nil {
		if state := st.StateStorage(); state != nil {
			tracker.AddExcluded(state.SettingsId())
		}
	}

	close(rt.ready)
	a.noteAuthSpaceLoaded(id, loadSnap, cs)

	// Global p2p follows the space's key-value records and publishes
	// this device's own. Local-only spaces never reach the network and
	// guest-mode spaces sign as a shared identity, so neither takes part.
	if a.global != nil && !a.localOnly.has(id) && guestKey == nil {
		a.global.SpaceLoaded(id, globalSpaceKV{cs: cs})
	}

	// A handshake that asked for this space's key while it loaded gets
	// its answer.
	if a.discoveryKeys != nil && a.discoveryKeys.takeSkipped(id) {
		a.storage.notifySetChange()
	}
	loaded = true
	return rt, nil
}

// attach builds and starts the upper layer's part of the runtime. The
// hooks get the ctx's cancellation without its values, bounded by the
// runtime's lifetime.
func (a *App) attach(ctx context.Context, rt *spaceRuntime) error {
	h := a.spaceHooks.Load()
	if h == nil {
		return nil
	}
	ctx = bareCtx{ctx}
	att, err := (*h).Attach(ctx, rt.cs)
	if err != nil {
		return fmt.Errorf("anysyncx: attach %s: %w", rt.id, err)
	}
	rt.att = att
	if att == nil {
		return nil
	}
	if err := att.Start(ctx, rt.ctx); err != nil {
		return fmt.Errorf("anysyncx: start %s: %w", rt.id, err)
	}
	return nil
}

// resident returns id's runtime when it serves calls. closing reports a
// runtime that is being closed.
func (a *App) resident(id string) (r *spaceRuntime, closing bool) {
	if a.sync == nil {
		return nil, false
	}
	r = a.sync.runtime(id)
	switch {
	case r == nil:
		return nil, false
	case r.closing.Load():
		return nil, true
	case !r.published():
		return nil, false
	}
	return r, false
}

// GetSpace returns a handle for the given space id, loading it through
// the cache if necessary. A space whose runtime is closing fails with
// ErrSpaceClosing: the close may be waiting for the caller. A space
// held by an exclusive section loads when the section ends.
func (a *App) GetSpace(ctx context.Context, id string) (SpaceHandle, error) {
	if a.spaceCache == nil {
		return nil, errors.New("anysyncx: space cache not initialised")
	}
	// Only the cache serves a runtime: one its load has built is the
	// cache's to keep or to close until the load returns.
	if _, closing := a.resident(id); closing {
		return nil, ErrSpaceClosing
	}
	if rt, state := a.spaceCache.Peek(id, true); state == ocache2.Hit {
		return rt, nil
	}
	// A built runtime the cache does not hold is on its way in or out.
	// The wait ends when it starts to close: a section takes it out of
	// the cache before the close marks it, and waits for its callers.
	getCtx, r := ctx, a.builtRuntime(id)
	if r != nil {
		var cancel context.CancelFunc
		getCtx, cancel = context.WithCancel(ctx)
		defer cancel()
		defer context.AfterFunc(r.ctx, cancel)()
	}
	rt, err := a.spaceCache.Get(getCtx, id, struct{}{})
	switch {
	case err == nil:
		return rt, nil
	case getCtx.Err() != nil && ctx.Err() == nil:
		return nil, ErrSpaceClosing
	}
	return nil, err
}

// builtRuntime returns id's runtime once its load has built it.
func (a *App) builtRuntime(id string) *spaceRuntime {
	if a.sync == nil {
		return nil
	}
	r := a.sync.runtime(id)
	if r == nil {
		return nil
	}
	select {
	case <-r.ready:
		return r
	default:
		return nil
	}
}

// seededLoadRounds bounds the sections LoadSeeded tries on a space that
// keeps closing under it.
const seededLoadRounds = 3

// LoadSeeded prepares seed's space in an exclusive section and loads
// it. The section cancels a pull of the space in flight, and the load
// finds the storage the section built. A loaded space is returned as it
// is. prepared reports that the section ran.
func (a *App) LoadSeeded(ctx context.Context, seed SpaceSeed) (h SpaceHandle, prepared bool, err error) {
	if a.spaceCache == nil {
		return nil, false, errors.New("anysyncx: space cache not initialised")
	}
	// A peer's push is a seed too: nothing unchecked reaches storage.
	if err := spacepayloads.ValidateSpaceStorageCreatePayload(seed.Payload); err != nil {
		return nil, false, fmt.Errorf("anysyncx: seed: %w", err)
	}
	id := seed.Payload.SpaceHeaderWithId.Id
	prepare := func(ctx context.Context) error {
		build := func() (bool, error) { return a.storage.seed(ctx, seed.Payload) }
		if seed.Prepare == nil {
			_, err := build()
			return err
		}
		return seed.Prepare(ctx, build)
	}
	for skipped, rebuilt := 0, false; ; {
		loaded, ran, err := a.section(ctx, id, ocache2.IfAbsent, prepare)
		prepared = prepared || ran
		if err != nil {
			return nil, prepared, err
		}
		if !ran {
			// A loaded space that is closing is tried through the
			// section again, never through a plain load.
			if !loaded.closing.Load() {
				return loaded, prepared, nil
			}
			if err := ctx.Err(); err != nil {
				return nil, prepared, err
			}
			if skipped++; skipped == seededLoadRounds {
				return nil, prepared, fmt.Errorf("anysyncx: seeded load %s: %w", id, ErrSpaceClosing)
			}
			continue
		}
		h, err = a.GetSpace(ctx, id)
		// The load removes a file a killed create left and fails: the
		// section then builds the storage.
		if rebuilt || !errors.Is(err, errStorageHusk) {
			return h, prepared, err
		}
		rebuilt = true
	}
}

// WithSpaceOpen runs fn while spaceId's loaded runtime is held open: a
// close of the space, and so an exclusive section of it, waits for fn
// up to sealTimeout. For a space that is not loaded fn does not run and
// held is false.
func (a *App) WithSpaceOpen(ctx context.Context, spaceId string, fn func() error) (held bool, err error) {
	r, _ := a.resident(spaceId)
	if r == nil {
		return false, nil
	}
	release, err := r.hold(ctx, false)
	if err != nil {
		return false, nil
	}
	defer release()
	return true, fn()
}

// WithSpaceClosed runs fn while spaceId has no runtime and cannot load:
// a load in flight is cancelled, a loaded space is closed first. Loads
// of the space wait for fn. fn must not get the space from the App.
func (a *App) WithSpaceClosed(ctx context.Context, spaceId string, fn func(ctx context.Context) error) error {
	if a.spaceCache == nil {
		return fn(ctx)
	}
	_, _, err := a.section(ctx, spaceId, ocache2.Exclusive, fn)
	return err
}

// section runs fn while it owns id's cache entry and leaves the entry
// empty. Exclusive closes a loaded space first; the other modes return
// it as loaded, and fn does not run. ran reports that fn ran.
func (a *App) section(ctx context.Context, id string, mode ocache2.Mode, fn func(ctx context.Context) error) (loaded *spaceRuntime, ran bool, err error) {
	return a.spaceCache.Section(ctx, id, mode, func(ctx context.Context) (*spaceRuntime, error) {
		return nil, fn(ctx)
	})
}

// errSpaceBusy reports a space that is loading, closing or held by a
// section.
var errSpaceBusy = errors.New("anysyncx: space is busy")

// readStorage runs fn on id's storage without loading the space. A
// loaded space is read through its runtime, which stays open for the
// call; an absent one is held unloaded while fn reads the file. A load
// in flight is waited for, never cancelled.
func (a *App) readStorage(ctx context.Context, id string, fn func(st spacestorage.SpaceStorage) error) error {
	return a.readStorageMode(ctx, id, true, fn)
}

// tryReadStorage is readStorage that fails with errSpaceBusy for a
// space it sees loading, closing or held, instead of waiting for it.
func (a *App) tryReadStorage(ctx context.Context, id string, fn func(st spacestorage.SpaceStorage) error) error {
	return a.readStorageMode(ctx, id, false, fn)
}

func (a *App) readStorageMode(ctx context.Context, id string, wait bool, fn func(st spacestorage.SpaceStorage) error) error {
	if a.spaceCache == nil {
		return a.storage.read(ctx, id, fn)
	}
	mode := ocache2.IfIdle
	if !wait {
		mode = ocache2.TryIfIdle
	}
	for range 3 {
		r, _ := a.resident(id)
		if r == nil {
			var (
				ran bool
				err error
			)
			r, ran, err = a.section(ctx, id, mode, func(ctx context.Context) error {
				return a.storage.read(ctx, id, fn)
			})
			switch {
			case errors.Is(err, ocache2.ErrBusy):
				return errSpaceBusy
			case ran || err != nil:
				return err
			}
		}
		// Loaded: the runtime stays open for the read, unless it closes
		// first.
		if release, err := r.hold(ctx, false); err == nil {
			defer release()
			return fn(r.cs.Storage())
		}
		if !wait {
			return errSpaceBusy
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return fmt.Errorf("%w: %s", errSpaceBusy, id)
}

// PickSpace returns a handle only if the space is already resident in
// the cache; it never triggers a load. It waits for a load in flight
// and for nothing else: a space that is closing or held by an exclusive
// section is not loaded. Cheap read paths such as Spaces().List must
// use this rather than GetSpace: a commonspace.Init can block
// indefinitely when the responsible sync-node is unreachable, and a
// per-row List load would hang the whole call.
func (a *App) PickSpace(ctx context.Context, id string) (SpaceHandle, bool) {
	if a.spaceCache == nil {
		return nil, false
	}
	if _, closing := a.resident(id); closing {
		return nil, false
	}
	rt, err := a.spaceCache.Pick(ctx, id)
	if err != nil {
		return nil, false
	}
	return rt, true
}

// PeekSpace returns the handle of a loaded space without loading or
// waiting: ok is false while the space is absent, still loading or
// closing. PickSpace waits on a load in flight; this never does, so a
// caller holding a lock can use it.
func (a *App) PeekSpace(id string) (SpaceHandle, bool) {
	if a.spaceCache == nil {
		return nil, false
	}
	rt, state := a.spaceCache.Peek(id, false)
	if state != ocache2.Hit {
		return nil, false
	}
	return rt, true
}

// SyncHeads loads the space (through the cache) and forces an immediate
// head-sync (diff) round on it. Used to converge on demand instead of
// waiting for the periodic headsync timer.
func (a *App) SyncHeads(ctx context.Context, id string) error {
	h, err := a.GetSpace(ctx, id)
	if err != nil {
		return err
	}
	return h.SyncHeads(ctx)
}

// LoadedSpaces snapshots the loaded spaces.
func (a *App) LoadedSpaces() []SpaceHandle {
	if a.spaceCache == nil {
		return nil
	}
	var out []SpaceHandle
	for _, rt := range a.spaceCache.Snapshot() {
		out = append(out, rt)
	}
	return out
}

// closeSpacesWorkers bounds the runtimes CloseSpaces closes at once.
const closeSpacesWorkers = 8

// loadCancelWait bounds CloseSpaces' wait for a load it cancelled: a load
// that ignores its ctx is left to the cache's close. Var: test seam.
var loadCancelWait = 5 * time.Second

// CloseSpaces closes every loaded space but keep, several at a time,
// cancels the loads in flight, and returns the first error.
func (a *App) CloseSpaces(ctx context.Context, keep string) error {
	if a.spaceCache == nil {
		return nil
	}
	loading := a.loads.list()
	// A load between its end and the cache's publish is in neither list:
	// the runtime table has it.
	ids := slices.Concat(loading, a.sync.runtimeIds())
	for _, h := range a.LoadedSpaces() {
		ids = append(ids, h.Id())
	}
	slices.Sort(ids)
	ids = slices.DeleteFunc(slices.Compact(ids), func(id string) bool { return id == keep })
	var (
		mu    sync.Mutex
		first error
	)
	eachOf(ids, closeSpacesWorkers, func(id string) {
		evictCtx := ctx
		if slices.Contains(loading, id) {
			var cancel context.CancelFunc
			evictCtx, cancel = context.WithTimeout(ctx, loadCancelWait)
			defer cancel()
		}
		err := a.EvictSpace(evictCtx, id)
		if err == nil {
			return
		}
		if ctx.Err() == nil && evictCtx.Err() != nil {
			cacheLog.Warn("close spaces: gave up waiting for a loading space", zap.String("spaceId", id))
			return
		}
		mu.Lock()
		if first == nil {
			first = fmt.Errorf("anysyncx: close space %s: %w", id, err)
		}
		mu.Unlock()
	})
	return first
}

// EvictSpace closes spaceId's runtime and cancels its load in flight;
// ctx bounds only the wait to take the id. A Get that waited loads the
// space again.
func (a *App) EvictSpace(ctx context.Context, id string) error {
	if a.spaceCache == nil {
		return nil
	}
	_, _, err := a.spaceCache.Section(ctx, id, ocache2.Exclusive, nil)
	return err
}

// spaceCacheCloseTimeout bounds the wait of closeSpaceCache.
const spaceCacheCloseTimeout = 30 * time.Second

// closeSpaceCache closes the cache and waits for its runtimes to close:
// what the App closes next is still in use by a runtime that has not. A
// load or a close that outlasts the wait is left running.
func (a *App) closeSpaceCache() {
	ctx, cancel := context.WithTimeout(context.Background(), spaceCacheCloseTimeout)
	defer cancel()
	if errors.Is(a.spaceCache.Close(ctx), ocache2.ErrIncomplete) {
		cacheLog.Warn("close: spaces still closing")
	}
}
