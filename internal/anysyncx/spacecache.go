package anysyncx

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/anyproto/any-sync/app/logger"
	"github.com/anyproto/any-sync/app/ocache"
	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/object/accountdata"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/anyproto/any-sync/util/crypto"
	"go.uber.org/zap"
)

var cacheLog = logger.NewNamed("anysyncx.spacecache")

// ErrSpaceClosing reports that the target space is currently closing,
// evicting, or offloading and cannot accept new loads or re-entrant lookups.
var ErrSpaceClosing = errors.New("anysyncx: space is closing")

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
// commonspace.Space is reachable via Inner. The cache TTL releases
// idle spaces in the background — callers don't refcount manually.
type SpaceHandle interface {
	Id() string
	Inner() commonspace.Space
	// HoldStorage acquires a reference on the space's underlying storage
	// DB so concurrent eviction/offload waits until release() runs before
	// closing sqlite handles.
	HoldStorage() (st spacestorage.SpaceStorage, release func(), ok bool)
	// SyncHeads forces an immediate head-sync (diff) round on this
	// space, rather than waiting for the periodic timer. Blocks until
	// the round completes and returns its error verbatim.
	SyncHeads(ctx context.Context) error
}

// spaceWrapper implements ocache.Object and SpaceHandle. Holds the
// commonspace.Space and tags itself for sync-handler register /
// unregister on load / close.
type spaceWrapper struct {
	guestKey crypto.PrivKey
	cs       commonspace.Space
	id       string
	ts       *treeSyncerAdapter
	app      *App
}

func (s *spaceWrapper) Id() string               { return s.id }
func (s *spaceWrapper) Inner() commonspace.Space { return s.cs }

func (s *spaceWrapper) HoldStorage() (st spacestorage.SpaceStorage, release func(), ok bool) {
	if s.cs == nil {
		return nil, nil, false
	}
	st = s.cs.Storage()
	if st == nil {
		return nil, nil, false
	}
	r, isRef := st.(*storeRef)
	if !isRef {
		return st, func() {}, true
	}
	release, ok = r.hold()
	if !ok {
		return nil, nil, false
	}
	return st, release, true
}

func (s *spaceWrapper) SyncHeads(ctx context.Context) error { return s.cs.SyncHeads(ctx) }

// Close drains this space's sync job, unregisters its inbound sync
// handler, and closes the commonspace while holding the fail-fast space
// closing fence so re-entrant GetSpace/storeFor calls return ErrSpaceClosing
// instead of blocking in ocache waitClose.
func (s *spaceWrapper) Close() error {
	endClose := s.app.BeginSpaceClose(s.id)
	defer endClose()
	if s.ts != nil {
		s.ts.job.close()
	}
	if s.app.sync != nil {
		s.app.sync.UnregisterSpace(s.id)
	}
	s.app.snapshotClosingPubSubPeers(s.id)
	if s.app.global != nil {
		s.app.global.SpaceUnloaded(s.id)
	}
	err := s.cs.Close()
	if s.ts != nil {
		s.ts.releaseClosed()
	}
	return err
}

// TryClose refuses idle TTL eviction while the space's sync job has an
// active worker or inline round, and otherwise delegates to
// commonspace.Space under the fail-fast space closing fence.
func (s *spaceWrapper) TryClose(ttl time.Duration) (bool, error) {
	if s.ts != nil && !s.ts.job.beginTryClose() {
		return false, nil
	}
	endClose := s.app.BeginSpaceClose(s.id)
	defer endClose()
	closed, err := s.cs.TryClose(ttl)
	if s.ts != nil {
		s.ts.job.endTryClose(closed)
	}
	if closed {
		if s.app.sync != nil {
			s.app.sync.UnregisterSpace(s.id)
		}
		s.app.snapshotClosingPubSubPeers(s.id)
		if s.app.global != nil {
			s.app.global.SpaceUnloaded(s.id)
		}
		if s.ts != nil {
			s.ts.releaseClosed()
		}
	}
	return closed, err
}

// spaceCache is the ocache plus its non-blocking Peek.
type spaceCache interface {
	ocache.OCache
	ocache.Peeker
}

// loadToken tells a GetSpaceCreating call whether the space cache ran
// the load on its ctx: the cache runs one load per id, on the ctx of the
// caller that started it, and hands the result to every caller.
type loadToken struct{ ran atomic.Bool }

type loadTokenKey struct{}

// BeginSpaceClose marks space id as closing until the returned release
// function is called. Concurrent or re-entrant GetSpace calls for id fail
// fast with ErrSpaceClosing while the fence is held.
func (a *App) BeginSpaceClose(id string) func() {
	if a == nil || id == "" {
		return func() {}
	}
	a.closingMu.Lock()
	if a.closingSpaces == nil {
		a.closingSpaces = make(map[string]int)
	}
	a.closingSpaces[id]++
	a.closingMu.Unlock()

	var released atomic.Bool
	return func() {
		if !released.CompareAndSwap(false, true) {
			return
		}
		a.closingMu.Lock()
		if n := a.closingSpaces[id] - 1; n > 0 {
			a.closingSpaces[id] = n
		} else {
			delete(a.closingSpaces, id)
		}
		a.closingMu.Unlock()
	}
}

// IsSpaceClosing reports whether space id (or the whole App) is currently
// tearing down.
func (a *App) IsSpaceClosing(id string) bool {
	if a == nil {
		return false
	}
	if a.appClosing.Load() {
		return true
	}
	if id == "" {
		return false
	}
	a.closingMu.RLock()
	closing := a.closingSpaces[id] > 0
	a.closingMu.RUnlock()
	return closing
}

// newSpaceCache builds the cache. The loader fully wires a space —
// NewSpace, Init, register — so callers reach a ready Space straight
// from Get.
func (a *App) newSpaceCache() spaceCache {
	return ocache.New(
		a.loadSpaceForCache,
		ocache.WithTTL(spaceLoaderTTL),
		ocache.WithGCPeriod(spaceLoaderGC),
	).(spaceCache)
}

// loadSpaceForCache is the ocache LoadFunc. Independent of "is this a
// regular space or the tech space" — both flow through here. Storage
// must already exist (caller is expected to Create / Derive first if
// the space is new).
func (a *App) loadSpaceForCache(ctx context.Context, id string) (ocache.Object, error) {
	if tok, ok := ctx.Value(loadTokenKey{}).(*loadToken); ok {
		tok.ran.Store(true)
	}
	if a.IsSpaceClosing(id) {
		return nil, ErrSpaceClosing
	}
	a.pubsubPeers.clearClosingGlobalPeers(id)
	// The Tracker is constructed lazily and reused across reloads of
	// the same spaceId; we wire it as commonspace.Deps.SyncStatus so
	// any-sync dispatches HeadsChange / ObjectReceive / HeadsApply
	// straight into it.
	tracker := a.syncStatus.For(id)

	ts := a.buildTreeSyncerForSpace(id)
	deps := commonspace.Deps{
		SyncStatus: tracker,
		TreeSyncer: ts,
		Indexer:    a.newKVDispatcher(id),
	}
	// Guest-mode space: override the space app's account service so the
	// commonspace signs (and resolves ACL keys) as the shared guest
	// identity instead of this account. The device peer key stays real —
	// network auth is peer-level; space-level identity is what the ACL
	// checks. commonspace registers Deps.AccountService into the
	// per-space app when set.
	guestKey := a.guestKeyFor(id)
	if guestKey != nil {
		deps.AccountService = newAccount(accountdata.New(a.keys.PeerKey, guestKey))
	}
	ctx, storeRefs := withLoadScope(ctx)
	cs, err := a.spaceService.NewSpace(ctx, id, deps)
	if err != nil {
		a.discardTreeSyncer(ts)
		storeRefs.releaseExcept(ctx, nil)
		if errors.Is(err, spacestorage.ErrSpaceStorageMissing) {
			return nil, fmt.Errorf("anysyncx: space %s not found locally: %w", id, err)
		}
		return nil, fmt.Errorf("anysyncx: NewSpace %s: %w", id, err)
	}
	// The space owns its storage reference; nothing else the load took
	// has an owner.
	storeRefs.releaseExcept(ctx, cs.Storage())
	if err := cs.Init(ctx); err != nil {
		a.discardTreeSyncer(ts)
		// Bounded cleanup: the space app's Close can wedge under
		// unreachable nodes — its deletion loop joins an in-flight
		// delete call that ignores ctx (any-sync bug; pre-existing at
		// shutdown, but Close now routinely cancels in-flight loads,
		// which lands exactly here). A synchronous Close would then
		// wedge the loader's caller — the bootstrap goroutine, and
		// through it SDK.Close — until any-sync's close watchdog
		// panics the process. Wait a bound, then log and LEAK the
		// close goroutine instead (the process is usually shutting
		// down anyway) — the watchdog's philosophy, minus the panic.
		closeErrored := make(chan struct{})
		go func() {
			defer close(closeErrored)
			_ = cs.Close()
		}()
		select {
		case <-closeErrored:
		case <-time.After(10 * time.Second):
			cacheLog.Warn("init-error cleanup: space close timed out; leaking close goroutine",
				zap.String("spaceId", id))
		}
		return nil, fmt.Errorf("anysyncx: Init %s: %w", id, err)
	}
	a.registerTreeSyncer(id, ts)
	a.sync.RegisterSpace(id, cs)

	// Register system trees the rollup must ignore. ACL fires only
	// HeadsReceive (which the tracker no-ops anyway), but the settings
	// tree is a regular synctree that fires HeadsChange / HeadsApply —
	// excluding it keeps the Pending count tied to user-visible trees.
	// The spaceIndex object id is registered separately by the space
	// layer when ensureSpaceIndexWiring derives it.
	if acl := cs.Acl(); acl != nil {
		tracker.AddExcluded(acl.Id())
	}
	if st := cs.Storage(); st != nil {
		if state := st.StateStorage(); state != nil {
			tracker.AddExcluded(state.SettingsId())
		}
	}

	// Hash cache: seed from current state and subscribe to future
	// changes. The observer is owned by the StateStorage and lives
	// for the duration of the SpaceStorage instance — survives our
	// spaceWrapper.Close (any-sync re-creates StateStorage on the
	// next NewSpace).
	if state, stErr := cs.Storage().StateStorage().GetState(ctx); stErr == nil && state.NewHash != "" {
		a.headCache.Set(id, state.NewHash)
	}
	cs.Storage().StateStorage().SetObserver(a.headCache.observerFor(id))

	// Global p2p follows the space's key-value records and publishes
	// this device's own. Local-only spaces never reach the network and
	// guest-mode spaces sign as a shared identity, so neither takes part.
	if a.global != nil && !a.localOnly.has(id) && guestKey == nil {
		a.global.SpaceLoaded(id, globalSpaceKV{cs: cs})
	}

	return &spaceWrapper{id: id, cs: cs, ts: ts, guestKey: guestKey, app: a}, nil
}

// GetSpace returns a handle for the given space id, loading it through
// the cache if necessary. The handle is valid for the duration of the
// operation; the cache TTL evicts idle spaces in the background.
func (a *App) GetSpace(ctx context.Context, id string) (SpaceHandle, error) {
	if a.spaceCache == nil {
		return nil, errors.New("anysyncx: space cache not initialised")
	}
	if a.IsSpaceClosing(id) {
		return nil, ErrSpaceClosing
	}
	v, err := a.spaceCache.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return v.(SpaceHandle), nil
}

// createLoadAttempts bounds the loads GetSpaceCreating runs.
const createLoadAttempts = 3

// GetSpaceCreating is GetSpace for a caller whose ctx carries the
// space's create description (commonspace's AddSpaceCtxKey): Derive and
// OneToOne, whose load builds missing storage locally and never asks the
// nodes. Such a caller can join a load another caller started without
// the description — the index follower pulling a space another device
// of the account has just derived — and get that load's failure: "space
// is missing" while the nodes lack the space, a network error while
// they are unreachable. A failure of a load it did not run is retried,
// up to createLoadAttempts loads; the failed load has left the cache, so
// the next one is likely its own. A failure of its own load, or a
// closed cache, is final.
func (a *App) GetSpaceCreating(ctx context.Context, id string) (SpaceHandle, error) {
	for attempt := 1; ; attempt++ {
		tok := &loadToken{}
		h, err := a.GetSpace(context.WithValue(ctx, loadTokenKey{}, tok), id)
		if err == nil || tok.ran.Load() || attempt == createLoadAttempts || errors.Is(err, ocache.ErrClosed) || errors.Is(err, ErrSpaceClosing) || ctx.Err() != nil {
			return h, err
		}
	}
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

// LoadedGuestKeyMatches reports whether any currently resident space
// wrapper for id was loaded with key (returns true only when id is absent
// from cache; an in-flight PeekBusy load returns false so JoinGuest waits
// it out or evicts it).
func (a *App) LoadedGuestKeyMatches(id string, key crypto.PrivKey) bool {
	if a.spaceCache == nil {
		return true
	}
	val, state := a.spaceCache.Peek(id, false)
	if state == ocache.PeekMiss {
		return true
	}
	if state != ocache.PeekHit {
		return false
	}
	sw, ok := val.(*spaceWrapper)
	if !ok {
		return true
	}
	if sw.guestKey == nil || key == nil {
		return sw.guestKey == nil && key == nil
	}
	return sw.guestKey.Equals(key)
}

// EvictSpace closes and removes id from the space cache, returning nil
// once no entry for id remains resident, loading, or closing. Re-entrant
// GetSpace calls triggered while spaceWrapper.Close drains sync rounds or
// commonspace components fail fast with ErrSpaceClosing instead of
// deadlocking in ocache waitClose.
func (a *App) EvictSpace(ctx context.Context, id string) error {
	if a.spaceCache == nil {
		return nil
	}
	for {
		if _, st := a.spaceCache.Peek(id, false); st != ocache.PeekMiss {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		ok, err := a.spaceCache.Remove(ctx, id)
		if ok {
			if err != nil {
				cacheLog.Warn("evict space: close", zap.String("spaceId", id), zap.Error(err))
			}
		} else if errors.Is(err, ocache.ErrClosed) {
			return err
		} else if errors.Is(err, ocache.ErrNotExists) {
			return nil
		} else if err != nil {
			if cErr := ctx.Err(); cErr != nil {
				if _, st := a.spaceCache.Peek(id, false); st != ocache.PeekMiss {
					return cErr
				}
			}
			continue
		}
		if err := a.spaceCache.WaitClosing(ctx, id); err != nil {
			return err
		}
		if _, st := a.spaceCache.Peek(id, false); st == ocache.PeekMiss {
			return nil
		}
	}
}
