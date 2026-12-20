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
// commonspace.Space is reachable via Inner. The cache TTL releases
// idle spaces in the background — callers don't refcount manually.
type SpaceHandle interface {
	Id() string
	Inner() commonspace.Space
	// SyncHeads forces an immediate head-sync (diff) round on this
	// space, rather than waiting for the periodic timer. Blocks until
	// the round completes and returns its error verbatim.
	SyncHeads(ctx context.Context) error
}

// spaceWrapper implements ocache.Object and SpaceHandle. Holds the
// commonspace.Space and tags itself for sync-handler register /
// unregister on load / close.
type spaceWrapper struct {
	id  string
	cs  commonspace.Space
	ts  *treeSyncerAdapter
	app *App
}

func (s *spaceWrapper) Id() string               { return s.id }
func (s *spaceWrapper) Inner() commonspace.Space { return s.cs }

func (s *spaceWrapper) SyncHeads(ctx context.Context) error { return s.cs.SyncHeads(ctx) }

// Close aborts this space's sync job without blocking under ocache's
// closing state and unregisters it from the inbound sync handler before
// closing the commonspace. EvictSpace and App.Close drain active sync
// jobs beforehand while the cache entry is still reachable.
func (s *spaceWrapper) Close() error {
	if s.ts != nil {
		s.ts.job.abort()
		s.app.unregisterTreeSyncer(s.id, s.ts)
	}
	s.app.sync.UnregisterSpace(s.id)
	s.app.noteAuthSpaceClosed(s.id, s.cs)
	if s.app.global != nil {
		s.app.global.SpaceUnloaded(s.id)
	}
	return s.cs.Close()
}

// TryClose forwards to commonspace.Space — it knows whether the space
// has unfinished sync work and refuses to close while busy. Unused while
// spaceLoaderTTL == 0; enabling background TTL eviction requires draining
// s.ts.job outside ocache's closing state before TryClose can abort it.
func (s *spaceWrapper) TryClose(ttl time.Duration) (bool, error) {
	closed, err := s.cs.TryClose(ttl)
	if closed {
		if s.ts != nil {
			s.ts.job.abort()
			s.app.unregisterTreeSyncer(s.id, s.ts)
		}
		s.app.sync.UnregisterSpace(s.id)
		s.app.noteAuthSpaceClosed(s.id, s.cs)
		if s.app.global != nil {
			s.app.global.SpaceUnloaded(s.id)
		}
	}
	return closed, err
}

// SpaceHooks is the upper layer's part of a space load.
type SpaceHooks interface {
	// Admit refuses the load of a space that must not be opened, or
	// pulled, on this device now. A load is shared by its callers, so the
	// answer depends on shared state only, never on who asks.
	Admit(ctx context.Context, spaceId string) error
}

// bareCtx is a ctx with its values hidden.
type bareCtx struct{ context.Context }

// Value reports no value for any key.
func (bareCtx) Value(any) any { return nil }

// spaceCache is the ocache plus its non-blocking Peek.
type spaceCache interface {
	ocache.OCache
	ocache.Peeker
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

// admit asks the wired hooks whether spaceId may load. Nothing wired
// admits. The hooks get the ctx's cancellation without its values: what
// one caller attached to its load is not theirs to read.
func (a *App) admit(ctx context.Context, spaceId string) error {
	h := a.spaceHooks.Load()
	if h == nil {
		return nil
	}
	return (*h).Admit(bareCtx{ctx}, spaceId)
}

// loadSpaceForCache is the ocache LoadFunc. Independent of "is this a
// regular space or the tech space" — both flow through here. Admission
// comes first: a refused load opens, creates and pulls nothing. Missing
// storage is created from the ctx's space description, or pulled.
func (a *App) loadSpaceForCache(ctx context.Context, id string) (ocache.Object, error) {
	if tok, ok := ctx.Value(loadTokenKey{}).(*loadToken); ok {
		tok.ran.Store(true)
	}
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
	if guestKey != nil {
		deps.AccountService = newAccount(accountdata.New(a.keys.PeerKey, guestKey))
	}
	ctx, storeRefs := withLoadScope(ctx)
	cs, err := a.spaceService.NewSpace(ctx, id, deps)
	if err != nil {
		storeRefs.releaseExcept(ctx, nil)
		if errors.Is(err, spacestorage.ErrSpaceStorageMissing) {
			return nil, fmt.Errorf("anysyncx: space %s not found locally: %w", id, err)
		}
		return nil, fmt.Errorf("anysyncx: NewSpace %s: %w", id, err)
	}
	// The space owns its storage reference; nothing else the load took
	// has an owner. Wire the StateStorage observer BEFORE cs.Init starts
	// headsync's headUpdater goroutine, which reads the observer in SetHash.
	storeRefs.releaseExcept(ctx, cs.Storage())
	if state, stErr := cs.Storage().StateStorage().GetState(ctx); stErr == nil && state.NewHash != "" {
		a.headCache.Set(id, state.NewHash)
	}
	cs.Storage().StateStorage().SetObserver(a.headCache.observerFor(id))
	loadSnap := a.sampleAuthLoad(id)
	if err := cs.Init(ctx); err != nil {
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
	a.noteAuthSpaceLoaded(id, loadSnap, cs)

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

	// Global p2p follows the space's key-value records and publishes
	// this device's own. Local-only spaces never reach the network and
	// guest-mode spaces sign as a shared identity, so neither takes part.
	if a.global != nil && !a.localOnly.has(id) && guestKey == nil {
		a.global.SpaceLoaded(id, globalSpaceKV{cs: cs})
	}

	return &spaceWrapper{id: id, cs: cs, ts: ts, app: a}, nil
}

// GetSpace returns a handle for the given space id, loading it through
// the cache if necessary. The handle is valid for the duration of the
// operation; the cache TTL evicts idle spaces in the background.
func (a *App) GetSpace(ctx context.Context, id string) (SpaceHandle, error) {
	if a.spaceCache == nil {
		return nil, errors.New("anysyncx: space cache not initialised")
	}
	v, err := a.spaceCache.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return v.(SpaceHandle), nil
}

// createLoadAttempts bounds the loads GetSpaceCreating runs.
const createLoadAttempts = 3

// loadToken tells a GetSpaceCreating call whether the space cache ran
// the load on its ctx: the cache runs one load per id, on the ctx of the
// caller that started it, and hands the result to every caller.
type loadToken struct{ ran atomic.Bool }

type loadTokenKey struct{}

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
		if err == nil || tok.ran.Load() || attempt == createLoadAttempts || errors.Is(err, ocache.ErrClosed) || ctx.Err() != nil {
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

// EvictSpace forces immediate close + remove from cache, returning nil
// once no entry for id remains resident, loading, or closing in the
// cache. Drains the space's sync job BEFORE entering ocache removal so
// sync workers and selective-sync validators calling GetSpace never
// deadlock on ocache's closing state. Returns an error when ctx expires
// while an in-flight load, sync pass, or close is still active (leaving
// a still-loaded cached space live), or when the cache itself is closed.
func (a *App) EvictSpace(ctx context.Context, id string) error {
	if a.spaceCache == nil {
		return nil
	}
	for {
		val, state := a.spaceCache.Peek(id, false)
		switch state {
		case ocache.PeekMiss:
			if _, err := a.spaceCache.RemoveSame(ctx, id, nil); errors.Is(err, ocache.ErrClosed) {
				return err
			}
			if _, st := a.spaceCache.Peek(id, false); st == ocache.PeekMiss {
				return nil
			}
			continue
		case ocache.PeekHit:
			if err := ctx.Err(); err != nil {
				return err
			}
			var releaseDrain func()
			if sw, ok := val.(*spaceWrapper); ok && sw.ts != nil {
				var err error
				releaseDrain, err = sw.ts.job.drainForEvict(ctx)
				if err != nil {
					return err
				}
			}
			ok, err := a.spaceCache.RemoveSame(ctx, id, val)
			if releaseDrain != nil {
				releaseDrain()
			}
			if ok && err != nil {
				cacheLog.Warn("evict space: close", zap.String("spaceId", id), zap.Error(err))
			} else if !ok && errors.Is(err, ocache.ErrClosed) {
				return err
			}
		case ocache.PeekBusy:
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := a.spaceCache.WaitClosing(ctx, id); err != nil {
				return err
			}
			_, err := a.spaceCache.Pick(ctx, id)
			if errors.Is(err, ocache.ErrClosed) {
				return err
			}
			if _, st := a.spaceCache.Peek(id, false); st == ocache.PeekMiss {
				return nil
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			continue
		}
		if _, st := a.spaceCache.Peek(id, false); st == ocache.PeekMiss {
			return nil
		}
	}
}
