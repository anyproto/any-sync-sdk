// Package gc is the local-cache reclamation of the files subsystem
// (SYN-26). Eviction is embedder-triggered: Offload (per file, on the
// space surface) and FreeUp (an LRU sweep toward a byte budget) — the
// SDK never decides on its own to drop refetchable bytes. The only
// automatic work is the safety sweep: CARs no live row references
// (deleted files) past a grace period, and stale partials of durable
// files past a TTL.
//
// The safety rule everywhere: bytes are dropped ONLY when they are
// refetchable (a referencing row carries a network receipt) or
// unreferenced. Received-not-durable bytes are retained regardless of
// budget — dropping them could strand the only copy.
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

// RowResolver is the space layer's row surface for GC. Conservative
// errors (space not loadable) make the passes retain.
type RowResolver interface {
	// SpaceFiles returns fileId → durable (receipt present) for every
	// live file row of the space, in ONE pass over its payloads
	// objects. GC resolves refs against this map — a per-fileId lookup
	// would cost a full tree scan for every dead ref.
	SpaceFiles(ctx context.Context, spaceId string) (map[string]bool, error)
	// ResolveIntent lists the live rows of ownerId whose rootCid is
	// root — the heal for the attach crash window (row written, ref/job
	// not). Empty when no such row exists (the crash preceded the row).
	ResolveIntent(ctx context.Context, spaceId, ownerId string, root cid.Cid) (fileIds []string, err error)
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
	files map[string]bool
	err   error
}

// rowsCache memoizes SpaceFiles per GC run (one lookup per space per pass,
// caching both successes and failures so a broken space is neither retried nor
// logged per CAR).
type rowsCache struct {
	rows RowResolver
	m    map[string]rowsEntry
}

func (c *rowsCache) space(ctx context.Context, spaceId string) (map[string]bool, error) {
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
	if err != nil {
		log.Warn("space files unavailable; retaining cached files",
			zap.String("spaceId", spaceId), zap.Error(err))
	}
	return files, err
}

func (c *rowsCache) blockedError() error {
	var blocked []string
	for spaceId, entry := range c.m {
		if entry.err != nil {
			blocked = append(blocked, spaceId)
		}
	}
	if len(blocked) == 0 {
		return nil
	}
	slices.Sort(blocked)
	return &BlockedSpacesError{SpaceIds: blocked}
}

func newRowsCache(rows RowResolver) *rowsCache {
	return &rowsCache{rows: rows, m: make(map[string]rowsEntry)}
}

// evictAction is one planned reclamation (collected while streaming,
// applied after the iteration closes — no writes under an open iter).
type evictAction struct {
	seenRefs   []string
	spaceId    string
	root       cid.Cid
	size       int64
	referenced bool // live durable refs remain → offload; none → delete
}

// sweepAction is one planned safety-GC mutation.
type sweepAction struct {
	seenRefs  []string
	deadRefs  []string // refs whose rows are gone → prune
	intents   []store.Intent
	spaceId   string
	root      cid.Cid
	remove    bool // unreferenced past grace → delete the CAR + row
	stalePart bool // durable partial past TTL → offload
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
	var (
		planned    int64
		candidates []store.Info
		actions    []evictAction
	)
	now := time.Now()
	err = s.store.IterateLRU(ctx, func(info store.Info) (bool, error) {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		if info.State == store.StateComplete || info.State == store.StatePartial {
			candidates = append(candidates, info)
		}
		return true, nil
	})
	if err != nil {
		return 0, err
	}
	cache := newRowsCache(s.rows)
	for _, info := range candidates {
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		evictable, referenced, rerr := s.classify(ctx, cache, info)
		if rerr != nil {
			if ctx.Err() != nil {
				return 0, ctx.Err()
			}
			continue
		}
		if !evictable {
			continue
		}
		if !referenced {
			if now.Sub(info.LastAccess) <= UnreferencedGrace {
				continue
			}
			if intents, kerr := s.store.Intents(ctx, info.SpaceId, info.Root); kerr != nil || len(intents) > 0 {
				continue
			}
		}
		actions = append(actions, evictAction{
			seenRefs:   slices.Clone(info.Refs),
			spaceId:    info.SpaceId,
			root:       info.Root,
			size:       info.Size,
			referenced: referenced,
		})
		planned += info.Size
		if planned >= want {
			break
		}
	}
	for _, a := range actions {
		if ctx.Err() != nil {
			return freed, ctx.Err()
		}
		freed += s.applyEvict(ctx, a, now)
	}
	return freed, cache.blockedError()
}

func (s *Service) applyEvict(ctx context.Context, a evictAction, now time.Time) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, err := s.store.Info(ctx, a.spaceId, a.root)
	if err != nil {
		return 0
	}
	if hasUnexpectedRef(cur.Refs, a.seenRefs) {
		return 0
	}
	if a.referenced {
		err = s.store.Offload(ctx, a.spaceId, a.root)
	} else {
		if now.Sub(cur.LastAccess) <= UnreferencedGrace {
			return 0
		}
		if intents, kerr := s.store.Intents(ctx, a.spaceId, a.root); kerr != nil || len(intents) > 0 {
			return 0
		}
		err = s.store.Delete(ctx, a.spaceId, a.root)
	}
	if err != nil {
		log.Warn("evict failed", zap.String("root", a.root.String()), zap.Error(err))
		return 0
	}
	return a.size
}

// Sweep is the automatic safety pass: prune refs whose rows are gone,
// delete CARs unreferenced past the grace period, and drop stale
// durable partials past the TTL. Never touches referenced complete
// CARs and never drops non-durable bytes.
func (s *Service) Sweep(ctx context.Context) error {
	now := time.Now()
	var infos []store.Info
	err := s.store.IterateAll(ctx, func(info store.Info) (bool, error) {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		infos = append(infos, info)
		return true, nil
	})
	if err != nil {
		return err
	}
	cache := newRowsCache(s.rows)
	var actions []sweepAction
	for _, info := range infos {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		files, rerr := cache.space(ctx, info.SpaceId)
		if rerr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			continue // conservative: unresolvable space retains
		}
		var (
			act        = sweepAction{seenRefs: slices.Clone(info.Refs), spaceId: info.SpaceId, root: info.Root}
			live       int
			allDurable = true
		)
		for _, fileId := range info.Refs {
			durable, exists := files[fileId]
			if !exists {
				act.deadRefs = append(act.deadRefs, fileId)
				continue
			}
			live++
			if !durable {
				allDurable = false
			}
		}
		switch {
		case live == 0 && now.Sub(info.LastAccess) > UnreferencedGrace:
			if intents, kerr := s.store.Intents(ctx, info.SpaceId, info.Root); kerr == nil && len(intents) > 0 {
				act.intents = intents
			} else if kerr == nil {
				act.remove = true
			}
		case info.State == store.StatePartial && live > 0 && allDurable &&
			now.Sub(info.LastAccess) > StalePartialTTL:
			act.stalePart = true
		}
		if act.remove || act.stalePart || len(act.intents) > 0 || len(act.deadRefs) > 0 {
			actions = append(actions, act)
		}
	}
	for _, act := range actions {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		s.applySweepAction(ctx, act, now)
	}
	return nil
}

func (s *Service) applySweepAction(ctx context.Context, act sweepAction, now time.Time) {
	if len(act.deadRefs) > 0 {
		s.mu.Lock()
		for _, fileId := range act.deadRefs {
			if _, err := s.store.RemoveRef(ctx, act.spaceId, act.root, fileId); err != nil {
				log.Warn("ref prune failed", zap.String("root", act.root.String()), zap.Error(err))
			}
		}
		s.mu.Unlock()
	}
	switch {
	case len(act.intents) > 0:
		s.healIntents(ctx, act.spaceId, act.root, act.intents)
	case act.remove:
		s.mu.Lock()
		defer s.mu.Unlock()
		cur, err := s.store.Info(ctx, act.spaceId, act.root)
		if err != nil || len(cur.Refs) > 0 || now.Sub(cur.LastAccess) <= UnreferencedGrace {
			return
		}
		if left, kerr := s.store.Intents(ctx, act.spaceId, act.root); kerr != nil || len(left) > 0 {
			return
		}
		if err := s.store.Delete(ctx, act.spaceId, act.root); err != nil {
			log.Warn("gc delete failed", zap.String("root", act.root.String()), zap.Error(err))
		}
	case act.stalePart:
		s.mu.Lock()
		defer s.mu.Unlock()
		cur, err := s.store.Info(ctx, act.spaceId, act.root)
		if err != nil || cur.State != store.StatePartial || hasUnexpectedRef(cur.Refs, act.seenRefs) {
			return
		}
		if err := s.store.Offload(ctx, act.spaceId, act.root); err != nil {
			log.Warn("gc stale-partial offload failed", zap.String("root", act.root.String()), zap.Error(err))
		}
	}
}

// healIntents resolves a root's stale attach intents: the process died
// between an attach's row write and its ref/job writes. Every row of a
// marking owner that holds root gets its durable job and its ref, and
// the markers are cleared; when no owner has such a row, every crash
// preceded its row — the markers go, then the orphaned CAR. Nothing is
// referenced until every owner resolved and every job landed, so any
// failure leaves the CAR unreferenced and marked for the next sweep.
func (s *Service) healIntents(ctx context.Context, spaceId string, root cid.Cid, intents []store.Intent) {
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
	if len(fileIds) > 0 {
		return
	}
	cur, err := s.store.Info(ctx, spaceId, root)
	if err != nil || len(cur.Refs) > 0 {
		return
	}
	// An attach that marked the root since the sweep listed it pins it.
	if left, err := s.store.Intents(ctx, spaceId, root); err != nil || len(left) > 0 {
		return
	}
	if err := s.store.Delete(ctx, spaceId, root); err != nil {
		log.Warn("intent heal: delete failed", zap.String("root", root.String()), zap.Error(err))
	}
}

// classify resolves a CAR's live refs: evictable when every live ref
// is durable (refetchable) or none are left; referenced reports
// whether any live ref remains (offload vs delete).
func (s *Service) classify(ctx context.Context, cache *rowsCache, info store.Info) (evictable, referenced bool, err error) {
	files, err := cache.space(ctx, info.SpaceId)
	if err != nil {
		return false, true, err
	}
	live := 0
	for _, fileId := range info.Refs {
		durable, exists := files[fileId]
		if !exists {
			continue
		}
		live++
		if !durable {
			return false, true, nil // a live not-yet-durable ref pins the bytes
		}
	}
	return true, live > 0, nil
}

func hasUnexpectedRef(current, seen []string) bool {
	for _, ref := range current {
		if !slices.Contains(seen, ref) {
			return true
		}
	}
	return false
}
