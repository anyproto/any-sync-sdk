// Package gc is the local-cache reclamation of the files subsystem
// (SYN-26). Eviction is embedder-triggered: Offload (per file, on the
// space surface) and FreeUp (an LRU sweep toward a byte budget) — the
// SDK never decides on its own to drop refetchable bytes. The only
// automatic work is the safety sweep: CARs no live row references
// (deleted files) past a grace period, and stale partials of durable
// files past a TTL.
//
// The safety rule everywhere: bytes are dropped ONLY when they are
// refetchable (a referencing row carries a network receipt, or the file
// is a contact's avatar) or unreferenced. Received-not-durable bytes are
// retained regardless of budget — dropping them could strand the only
// copy.
//
// Scale contract: the cache can hold hundreds of thousands of files,
// so every pass STREAMS the metadata (IterateAll/IterateLRU) and never
// materializes the full set; only the rows that will actually be acted
// on are collected (mutations are applied after the iteration closes).
package gc

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/anyproto/any-sync/app/logger"
	"github.com/ipfs/go-cid"
	"go.uber.org/zap"

	"github.com/anyproto/any-sync-sdk/internal/files/store"
)

var log = logger.NewNamed("sdk.files.gc")

// Reclamation clocks. Vars so tests shrink them.
var (
	// UnreferencedGrace protects a CAR whose last live ref just
	// disappeared: deletion (and its sync) may still be settling, and a
	// racing Attach may be about to re-ref it.
	UnreferencedGrace = 24 * time.Hour
	// StalePartialTTL sweeps partials of durable files that nobody read
	// for a long time — interrupted downloads that were never resumed.
	// They are pure cache (refetchable from their first byte).
	StalePartialTTL = 7 * 24 * time.Hour
)

// AvatarRefPrefix starts the ref a contact's cached avatar is held under.
const AvatarRefPrefix = "identity/"

// ErrForeignSpace is returned by RowResolver.SpaceFiles for a space the account
// neither lists nor stores: no file row of it can exist on this device.
var ErrForeignSpace = errors.New("files gc: space does not belong to the account")

// RowResolver is the space layer's row surface for GC. Conservative
// errors (space not loadable) make the passes retain.
type RowResolver interface {
	// SpaceFiles returns live file rows grouped by rootCid in one pass over the
	// space's payloads objects. Live rows decide liveness and durability; stored
	// CAR refs do not. ErrForeignSpace marks a space that has no rows to read.
	SpaceFiles(ctx context.Context, spaceId string) (map[string]RootRows, error)
	// ResolveIntent lists the live rows of ownerId whose rootCid is
	// root — the heal for the attach crash window (row written, ref/job
	// not). Empty when no such row exists (the crash preceded the row).
	ResolveIntent(ctx context.Context, spaceId, ownerId string, root cid.Cid) (fileIds []string, err error)
}

// RootRows describes the live file rows referencing one rootCid.
type RootRows struct {
	FileIds []string
	Durable bool
}

// Enqueue schedules a drive-toward-durable job for a healed row
// (wired to the files work queue; nil in tests that don't care).
type Enqueue func(ctx context.Context, spaceId, fileId string) error

// BlockedSpacesError reports spaces whose live file rows could not be resolved
// during a cache reclamation pass. Cached bytes in those spaces were retained;
// any returned freed byte count still reflects bytes reclaimed from healthy
// spaces.
type BlockedSpacesError struct {
	SpaceIds []string
}

func (e *BlockedSpacesError) Error() string {
	return fmt.Sprintf("files gc: retained cached files for %d unresolvable spaces: %s",
		len(e.SpaceIds), strings.Join(e.SpaceIds, ", "))
}

type rowsEntry struct {
	files map[string]RootRows
	err   error
}

// rowsCache memoizes SpaceFiles per GC run (one lookup per space per pass,
// caching both successes and failures so a broken space is neither retried nor
// logged per CAR) and collects the spaces whose files were retained for it.
type rowsCache struct {
	rows    RowResolver
	m       map[string]rowsEntry
	blocked []string
}

func (c *rowsCache) space(ctx context.Context, spaceId string) (map[string]RootRows, error) {
	if entry, ok := c.m[spaceId]; ok {
		return entry.files, entry.err
	}
	files, err := c.rows.SpaceFiles(ctx, spaceId)
	if ctx.Err() != nil {
		if err != nil {
			return nil, err
		}
		return nil, ctx.Err()
	}
	c.m[spaceId] = rowsEntry{files: files, err: err}
	return files, err
}

// block records a space whose files are retained because of err.
func (c *rowsCache) block(spaceId string, err error) {
	if slices.Contains(c.blocked, spaceId) {
		return
	}
	c.blocked = append(c.blocked, spaceId)
	log.Warn("space files unavailable; retaining cached files",
		zap.String("spaceId", spaceId), zap.Error(err))
}

func (c *rowsCache) blockedError() error {
	if len(c.blocked) == 0 {
		return nil
	}
	slices.Sort(c.blocked)
	return &BlockedSpacesError{SpaceIds: c.blocked}
}

func newRowsCache(rows RowResolver) *rowsCache {
	return &rowsCache{rows: rows, m: make(map[string]rowsEntry)}
}

type actionKind uint8

const (
	actPrune actionKind = iota
	actOffload
	actDelete
	actHeal
)

type action struct {
	info     store.Info
	deadRefs []string
	intents  []store.Intent
	kind     actionKind
	live     bool
}

type usage struct {
	dead    []string
	live    bool
	durable bool
}

// Service owns cache accounting, the budget sweep and the safety GC.
// One per SDK.
type Service struct {
	mu      sync.Mutex
	store   *store.Store
	rows    RowResolver
	enqueue Enqueue
	cancel  context.CancelFunc
	done    chan struct{}
}

// New builds the Service. Nothing runs automatically: reclamation is
// embedder-driven (Sweep / FreeUp / per-file Offload); Run starts the
// periodic sweep only when the embedder configured a cadence.
func New(st *store.Store, rows RowResolver, enqueue Enqueue) *Service {
	return &Service{store: st, rows: rows, enqueue: enqueue}
}

// Run starts the periodic safety sweep at the given cadence. No-op
// for interval <= 0 (the default mode — manual only).
func (s *Service) Run(interval time.Duration) {
	if interval <= 0 {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel
	s.done = make(chan struct{})
	go func() {
		defer close(s.done)
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(interval):
				if err := s.Sweep(ctx); err != nil && !errors.Is(err, context.Canceled) {
					log.Warn("safety sweep", zap.Error(err))
				}
			}
		}
	}()
}

// Close stops the periodic sweep.
func (s *Service) Close() {
	if s.cancel != nil {
		s.cancel()
		<-s.done
	}
}

// CacheSize returns the local bytes held by file CARs (complete and
// partial; offloaded rows hold none). Streaming aggregation.
func (s *Service) CacheSize(ctx context.Context) (int64, error) {
	var total int64
	err := s.store.IterateAll(ctx, func(info store.Info) (bool, error) {
		if info.State == store.StateComplete || info.State == store.StatePartial {
			total += info.Size
		}
		return true, nil
	})
	return total, err
}

// FreeUp drops local bytes until at least want bytes are reclaimed,
// least-recently-used first, touching only CARs that are safe to drop
// (every live ref durable → offload; no live refs → delete). Returns
// the bytes actually freed — less than want when nothing else is
// evictable — together with a *BlockedSpacesError when any consulted
// space could not be resolved (freed still reflects bytes reclaimed
// from healthy spaces).
func (s *Service) FreeUp(ctx context.Context, want int64) (freed int64, err error) {
	now := time.Now()
	// Read intents before IterateLRU: writers update LastAccess (Touch/Finalize)
	// before setting the KV marker, so any observed marker pairs with its
	// post-update LastAccess rather than a stale pre-Touch snapshot.
	allIntents, err := s.store.AllIntents(ctx)
	if err != nil {
		return 0, err
	}
	var candidates []store.Info
	err = s.store.IterateLRU(ctx, func(info store.Info) (bool, error) {
		if hasBytes(info) {
			candidates = append(candidates, info)
		}
		return true, ctx.Err()
	})
	if err != nil {
		return 0, err
	}
	cache := newRowsCache(s.rows)
	var (
		planned int64
		actions []action
	)
	for _, info := range candidates {
		if planned >= want {
			break
		}
		use, uerr := s.usage(ctx, cache, info)
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		if uerr != nil {
			continue
		}
		intents := allIntents[info.SpaceId+"/"+info.Root.String()]
		act := action{info: info, deadRefs: use.dead, intents: intents, kind: actOffload, live: use.live}
		switch {
		case use.live && !use.durable:
			continue
		case len(intents) > 0 && (!use.live || now.Sub(info.LastAccess) <= UnreferencedGrace):
			// An attach may be in flight; a crashed one on a durable file pins nothing.
			continue
		case !use.live:
			if now.Sub(info.LastAccess) <= UnreferencedGrace {
				continue
			}
			act.kind = actDelete
		}
		actions = append(actions, act)
		planned += info.Size
	}
	for _, act := range actions {
		if ctx.Err() != nil {
			return freed, ctx.Err()
		}
		freed += s.apply(ctx, act, now)
	}
	return freed, cache.blockedError()
}

// Sweep is the automatic safety pass: prune refs whose rows are gone,
// delete CARs unreferenced past the grace period, and drop stale
// durable partials past the TTL. Never touches referenced complete
// CARs and never drops non-durable bytes.
func (s *Service) Sweep(ctx context.Context) error {
	now := time.Now()
	// Read intents before IterateAll: writers update LastAccess (Touch/Finalize)
	// before setting the KV marker, so any observed marker is paired with its
	// post-update LastAccess rather than a stale pre-Touch snapshot.
	allIntents, err := s.store.AllIntents(ctx)
	if err != nil {
		return err
	}
	var infos []store.Info
	err = s.store.IterateAll(ctx, func(info store.Info) (bool, error) {
		infos = append(infos, info)
		return true, ctx.Err()
	})
	if err != nil {
		return err
	}
	cache := newRowsCache(s.rows)
	var actions []action
	for _, info := range infos {
		use, uerr := s.usage(ctx, cache, info)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if uerr != nil {
			continue
		}
		idle := now.Sub(info.LastAccess)
		intents := allIntents[info.SpaceId+"/"+info.Root.String()]
		act := action{info: info, deadRefs: use.dead, kind: actPrune, live: use.live}
		switch {
		case len(intents) > 0 && idle > UnreferencedGrace:
			act.kind = actHeal
			act.intents = intents
		case !use.live && idle > UnreferencedGrace:
			act.kind = actDelete
		case use.live && use.durable && info.State == store.StatePartial && len(intents) == 0 && idle > StalePartialTTL:
			act.kind = actOffload
		case len(use.dead) == 0:
			continue
		}
		actions = append(actions, act)
	}
	for _, act := range actions {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		s.apply(ctx, act, now)
	}
	return nil
}

func (s *Service) usage(ctx context.Context, cache *rowsCache, info store.Info) (use usage, err error) {
	roots, err := cache.space(ctx, info.SpaceId)
	if errors.Is(err, ErrForeignSpace) && !slices.ContainsFunc(info.Refs, notAvatarRef) {
		// Only a contact's avatar comes from a foreign space, and it is
		// published once backed up.
		held := len(info.Refs) > 0
		return usage{live: held, durable: held}, nil
	}
	if err != nil {
		if ctx.Err() == nil {
			cache.block(info.SpaceId, err)
		}
		return usage{}, err
	}
	rows, live := roots[info.Root.String()]
	use = usage{live: live, durable: rows.Durable}
	for _, ref := range info.Refs {
		if !slices.Contains(rows.FileIds, ref) {
			use.dead = append(use.dead, ref)
		}
	}
	return use, nil
}

func (s *Service) apply(ctx context.Context, act action, now time.Time) (freed int64) {
	spaceId, root := act.info.SpaceId, act.info.Root
	if act.kind == actHeal {
		s.healIntents(ctx, act, now)
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var err error
	switch act.kind {
	case actDelete:
		freed, err = s.store.DeleteUnreferenced(ctx, store.Unreferenced{
			SpaceId:    spaceId,
			Root:       root,
			DeadRefs:   act.deadRefs,
			IdleBefore: now.Add(-UnreferencedGrace),
		})
	case actOffload:
		freed, err = s.store.OffloadIf(ctx, store.OffloadCond{
			SpaceId:          spaceId,
			Root:             root,
			SeenRefs:         act.info.Refs,
			SeenIntents:      act.intents,
			NotAccessedAfter: act.info.LastAccess,
			ExpectedState:    act.info.State,
		})
	}
	if err != nil {
		log.Warn("reclaim failed", zap.String("root", root.String()), zap.Error(err))
		return 0
	}
	if act.kind != actDelete {
		for _, fileId := range act.deadRefs {
			if _, err = s.store.RemoveRef(ctx, spaceId, root, fileId); err != nil {
				log.Warn("ref prune failed", zap.String("root", root.String()), zap.Error(err))
			}
		}
	}
	return freed
}

// healIntents resolves a root's stale attach intents: the process died
// between an attach's row write and its ref/job writes. Every row of a
// marking owner that holds root gets its durable job and its ref, and
// the markers are cleared; when no owner has such a row, every crash
// preceded its row — the markers go, then the orphaned CAR. Nothing is
// referenced until every owner resolved and every job landed, so any
// failure leaves the CAR unreferenced and marked for the next sweep.
func (s *Service) healIntents(ctx context.Context, act action, now time.Time) {
	spaceId, root, intents := act.info.SpaceId, act.info.Root, act.intents
	resolved := map[string]struct{}{}
	var fileIds []string
	for _, in := range intents {
		if _, done := resolved[in.OwnerId]; done {
			continue
		}
		resolved[in.OwnerId] = struct{}{}
		ids, err := s.rows.ResolveIntent(ctx, spaceId, in.OwnerId, root)
		if err != nil {
			return // conservative: retry next sweep
		}
		fileIds = append(fileIds, ids...)
	}
	if s.enqueue != nil && len(fileIds) > 0 {
		for _, fileId := range fileIds {
			if err := s.enqueue(ctx, spaceId, fileId); err != nil {
				log.Warn("intent heal: enqueue failed", zap.String("fileId", fileId), zap.Error(err))
				return
			}
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.store.AddRefs(ctx, spaceId, root, fileIds...); err != nil {
		log.Warn("intent heal: re-ref failed", zap.String("root", root.String()), zap.Error(err))
		return
	}
	for _, fileId := range fileIds {
		log.Info("intent heal: re-linked crash-orphaned file",
			zap.String("fileId", fileId), zap.String("root", root.String()))
	}
	keys := make([]string, len(intents))
	for i, in := range intents {
		keys[i] = in.Key
	}
	if err := s.store.DeleteKVs(ctx, keys); err != nil {
		log.Warn("intent heal: clear markers failed", zap.String("root", root.String()), zap.Error(err))
		return
	}
	if !act.live && len(fileIds) == 0 {
		// An attach that marked the root since the sweep listed it pins it.
		if _, err := s.store.DeleteUnreferenced(ctx, store.Unreferenced{
			SpaceId:    spaceId,
			Root:       root,
			DeadRefs:   act.deadRefs,
			IdleBefore: now.Add(-UnreferencedGrace),
		}); err != nil {
			log.Warn("intent heal: delete failed", zap.String("root", root.String()), zap.Error(err))
		}
		return
	}
	for _, fileId := range act.deadRefs {
		if _, err := s.store.RemoveRef(ctx, spaceId, root, fileId); err != nil {
			log.Warn("ref prune failed", zap.String("root", root.String()), zap.Error(err))
		}
	}
}

func notAvatarRef(ref string) bool { return !strings.HasPrefix(ref, AvatarRefPrefix) }

func hasBytes(info store.Info) bool {
	return info.State == store.StateComplete || info.State == store.StatePartial
}
