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
	"github.com/anyproto/any-sync/app/ocache"
	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/object/accountdata"
	"github.com/anyproto/any-sync/commonspace/spacepayloads"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"go.uber.org/zap"
)

var cacheLog = logger.NewNamed("anysyncx.spacecache")

// Space cache TTL is disabled: once a commonspace.Space is loaded it
// stays loaded for the SDK lifetime. Loaded spaces own only headsync
// + syncacl + a small set of tree handles per active object — the
// per-space memory floor is bounded and well below what auto-eviction
// was designed to claw back. Keeping spaces resident lets headsync /
// syncacl stay subscribed at all times so a peer that wakes up offline
// receives ACL updates and pushed changes without anyone touching the
// space first. Eviction also broke the inverse case: if no caller
// referenced a space for spaceLoaderTTL after boot, periodic headsync
// never fired at all (the per-space components only start on first
// app.GetSpace), so an idle peer would silently fall behind.
//
// Passing 0 to either WithTTL or WithGCPeriod disables the ocache
// ticker entirely (see app/ocache/ocache.go: `if c.ttl != 0 && c.gc != 0`).
const (
	spaceLoaderTTL = 0
	spaceLoaderGC  = 0
)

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

// spaceCache is the ocache plus its non-blocking Peek and its per-id
// exclusive sections.
type spaceCache interface {
	ocache.OCache
	ocache.Peeker
	ocache.Exclusive
}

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
func (a *App) newSpaceCache() spaceCache {
	return ocache.New(
		a.loadSpaceForCache,
		ocache.WithTTL(spaceLoaderTTL),
		ocache.WithGCPeriod(spaceLoaderGC),
		ocache.WithCacheOwnedLoad(),
	).(spaceCache)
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

// loadSpaceForCache is the ocache LoadFunc. Independent of "is this a
// regular space or the tech space" — both flow through here. Admission
// comes first: a refused load opens and pulls nothing. Missing storage
// is pulled; a create builds it before the load (LoadSeeded). The
// runtime is built part by part and published last; a load that fails
// once the commonspace exists closes what it built.
func (a *App) loadSpaceForCache(ctx context.Context, id string) (ocache.Object, error) {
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
	a.noteBackgroundSpaceLoaded(id)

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
// the cache if necessary. A loaded space is returned without the cache,
// and a space whose runtime is closing fails with ErrSpaceClosing: the
// close may be waiting for the caller. A space held by an exclusive
// section loads when the section ends.
func (a *App) GetSpace(ctx context.Context, id string) (SpaceHandle, error) {
	if a.spaceCache == nil {
		return nil, errors.New("anysyncx: space cache not initialised")
	}
	r, closing := a.resident(id)
	switch {
	case closing:
		return nil, ErrSpaceClosing
	case r != nil:
		return r, nil
	}
	v, err := a.spaceCache.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return v.(SpaceHandle), nil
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
		ran, err := a.section(ctx, id, false, prepare)
		prepared = prepared || ran
		if err != nil && (ran || !errors.Is(err, ocache.ErrExists)) {
			return nil, prepared, err
		}
		if !ran {
			// A space that closed since the section saw it loaded is
			// tried through the section again, never through a plain
			// load.
			if h, ok := a.PickSpace(ctx, id); ok {
				return h, prepared, nil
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
	_, err := a.section(ctx, spaceId, true, fn)
	return err
}

// section runs fn in an exclusive section of id's cache entry; take
// closes a loaded space first, and without it a loaded space fails with
// ocache.ErrExists. ran reports that fn ran. The close error of the
// runtime it closed is logged.
func (a *App) section(ctx context.Context, id string, take bool, fn func(ctx context.Context) error) (ran bool, err error) {
	run := a.spaceCache.ExclusiveIfAbsent
	if take {
		run = a.spaceCache.Exclusive
	}
	var fnErr error
	err = run(ctx, id, func(ctx context.Context) error {
		ran = true
		if fn != nil {
			fnErr = fn(ctx)
		}
		return fnErr
	})
	if !ran {
		return false, err
	}
	if fnErr == nil && err != nil {
		cacheLog.Warn("close space", zap.String("spaceId", id), zap.Error(err))
	}
	return true, fnErr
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
	for range 3 {
		if r, _ := a.resident(id); r != nil {
			if release, err := r.hold(ctx, false); err == nil {
				defer release()
				return fn(r.cs.Storage())
			}
		}
		if !wait {
			if _, state := a.spaceCache.Peek(id, false); state == ocache.PeekBusy {
				return errSpaceBusy
			}
		}
		err := a.spaceCache.ExclusiveIfIdle(ctx, id, func(ctx context.Context) error {
			return a.storage.read(ctx, id, fn)
		})
		if !errors.Is(err, ocache.ErrExists) {
			return err
		}
		if !wait {
			return errSpaceBusy
		}
		// A load is in flight: wait for it to end.
		_, _ = a.spaceCache.Pick(ctx, id)
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return fmt.Errorf("%w: %s", errSpaceBusy, id)
}

// PickSpace returns a handle only if the space is already resident in
// the cache; it never triggers a load (ocache.Pick does not call the
// LoadFunc). ok is false when the space is not loaded. Cheap read
// paths such as Spaces().List must use this rather than GetSpace: a
// commonspace.Init can block indefinitely when the responsible
// sync-node is unreachable, and a per-row List load would hang the
// whole call.
func (a *App) PickSpace(ctx context.Context, id string) (SpaceHandle, bool) {
	if a.spaceCache == nil {
		return nil, false
	}
	r, closing := a.resident(id)
	switch {
	case closing:
		return nil, false
	case r != nil:
		return r, true
	}
	v, err := a.spaceCache.Pick(ctx, id)
	if err != nil {
		return nil, false
	}
	return v.(SpaceHandle), true
}

// PeekSpace returns the handle of a loaded space without loading or
// waiting: ok is false while the space is absent, still loading or
// closing. PickSpace waits on a load in flight; this never does, so a
// caller holding a lock can use it.
func (a *App) PeekSpace(id string) (SpaceHandle, bool) {
	if a.spaceCache == nil {
		return nil, false
	}
	v, state := a.spaceCache.Peek(id, false)
	if state != ocache.PeekHit {
		return nil, false
	}
	return v.(SpaceHandle), true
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
	a.spaceCache.ForEach(func(obj ocache.Object) bool {
		if h, ok := obj.(SpaceHandle); ok {
			out = append(out, h)
		}
		return true
	})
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
	_, err := a.section(ctx, id, true, nil)
	return err
}
