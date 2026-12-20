package anysyncx

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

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
// storage is created from the ctx's space description, or pulled. The
// runtime is built part by part and published last; a load that fails
// once the commonspace exists closes what it built.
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
	if err := cs.Init(ctx); err != nil {
		_ = rt.close(true)
		return nil, fmt.Errorf("anysyncx: Init %s: %w", id, err)
	}
	if err := a.attach(ctx, rt); err != nil {
		_ = rt.close(false)
		return nil, err
	}
	if !a.registerTreeSyncer(id, rt.ts) {
		_ = rt.close(false)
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

// spaceClosing reports whether a closer is taking id's runtime out of
// the cache.
func (a *App) spaceClosing(id string) bool {
	if a.sync == nil {
		return false
	}
	r := a.sync.runtime(id)
	return r != nil && r.closing.Load()
}

// GetSpace returns a handle for the given space id, loading it through
// the cache if necessary. A space whose runtime is closing fails with
// ErrSpaceClosing instead of waiting: the close may be waiting for the
// caller.
func (a *App) GetSpace(ctx context.Context, id string) (SpaceHandle, error) {
	if a.spaceCache == nil {
		return nil, errors.New("anysyncx: space cache not initialised")
	}
	if a.spaceClosing(id) {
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
	if a.spaceCache == nil || a.spaceClosing(id) {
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

// CloseSpaces closes every loaded space but keep, several at a time,
// and returns the first error.
func (a *App) CloseSpaces(ctx context.Context, keep string) error {
	if a.spaceCache == nil {
		return nil
	}
	var ids []string
	for _, h := range a.LoadedSpaces() {
		if h.Id() != keep {
			ids = append(ids, h.Id())
		}
	}
	var (
		mu    sync.Mutex
		first error
	)
	eachOf(ids, closeSpacesWorkers, func(id string) {
		if err := a.EvictSpace(ctx, id); err != nil {
			mu.Lock()
			if first == nil {
				first = fmt.Errorf("anysyncx: close space %s: %w", id, err)
			}
			mu.Unlock()
		}
	})
	return first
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
			rt, _ := val.(*spaceRuntime)
			if rt != nil && rt.ts != nil {
				var err error
				releaseDrain, err = rt.ts.job.drainForEvict(ctx)
				if err != nil {
					return err
				}
			}
			if rt != nil {
				rt.closing.Store(true)
			}
			ok, err := a.spaceCache.RemoveSame(ctx, id, val)
			if !ok && rt != nil {
				rt.closing.Store(false)
			}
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
