package spaceimpl

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-sync/app/logger"
	"github.com/ipfs/go-cid"
	"go.uber.org/zap"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/readstate"
	"github.com/anyproto/any-sync-sdk/internal/spaceobjects"
)

var gcLog = logger.NewNamed("sdk.collectiongc")

// SweepOrphanCollections is the startup orphan-collection GC: it drops
// every SDK CRDT collection whose owner — the `<spaceId>_` or
// `<objectId>_` name prefix — is positively dead: a tombstoned
// (deleted/offloaded) space, or an object no kept space claims.
// Offload and object purge are best-effort, so a crash mid-teardown
// (or a deletion from a build that predated the per-object drop) can
// leak per-object collections in the shared DB forever; this sweep
// turns every such leak, past or future, into a self-healing
// condition.
//
// A space's tech-space row is never physically removed (sticky
// tombstone), so a deleted space is always enumerable — no positive
// tombstone means keep, however orphaned a shell may look.
//
// Call once at SDK open, after the tech space is up and BEFORE any
// other space loads — with no applies running, the liveness reads
// below can't race an in-flight object materialization. This is why
// the sweep stays synchronous in Open while the eager space-loading
// loop runs on the background bootstrap pass: only the pre-return,
// pre-bootstrap spot guarantees "no space loads, no caller holds the
// handle", and on a healthy DB the sweep is one catalog listing plus
// one read transaction of point lookups. Best-effort: a failed sweep
// is logged and boot continues.
//
// The sweep is scoped to one DB: names, rosters and meta rows are all
// read from s.db. If storage ever moves to per-space DBs (dbRouter,
// docs/data-structure.md § Storage Topology), space offload becomes a file delete and
// this same per-DB pass — run against each space DB — keeps healing
// object-purge leaks inside live spaces.
func (s *Service) SweepOrphanCollections(ctx context.Context) {
	rows, lerr := s.tsp.List(ctx)
	if lerr != nil {
		// An errored list carries no tombstones: nothing could be
		// positively swept, and a meta row scoped to a then-unlisted
		// live space would read as dead.
		gcLog.Debug("skip sweep: space list", zap.Error(lerr))
		return
	}
	if len(rows) == 0 {
		// A fresh account has nothing to sweep.
		gcLog.Debug("skip sweep: empty space list")
		return
	}
	liveSpaces := map[string]struct{}{s.tsp.SpaceId(): {}}
	deadSpaces := map[string]struct{}{}
	for _, r := range rows {
		// Pending rows (joining / incoming 1-1 / pending invite) count
		// live: pre-guard builds may have materialized their storage,
		// and the eager-loader's contract is that acceptance loads it
		// as-is (see sdk.Open) — the sweep must honor the same rule. So
		// does an ended join: storage under it is the accept-vs-cancel
		// race, which the boot pass keeps and the join controller
		// reloads when the ACL grants membership.
		if r.IsDeleted() && !r.JoinEnded() {
			deadSpaces[r.Id] = struct{}{}
		} else {
			liveSpaces[r.Id] = struct{}{}
		}
	}
	if err := s.sweepOrphans(ctx, liveSpaces, deadSpaces); err != nil {
		gcLog.Warn("orphan-collection sweep aborted", zap.Error(err))
	}
}

// sweepOrphans runs one sweep against the given space classification.
//
// Space collections drop only on the POSITIVE tombstone — a tech-space
// row in a deleted/offloaded state. A space-shaped owner with no row
// at all is absence of evidence, not evidence of deletion (a partially
// replayed index, or state this build doesn't understand), so it is
// kept, and its roster keeps protecting its objects like a live one.
//
// Sized for millions of objects: no live-object roster is ever
// materialized. Candidates come from the collection catalog alone;
// liveness is decided per unique owner with POINT reads, all in one
// read transaction — the `_meta` row first (one FindId resolves every
// scoped object), the kept spaces' `objects` rosters as FindId
// fallback for meta-less objects. Names are sorted so an owner's
// collections are adjacent and the decision runs once per owner, and
// every read errs toward "live" — a collection is only ever dropped on
// positive evidence of a dead owner.
func (s *Service) sweepOrphans(ctx context.Context, liveSpaces, deadSpaces map[string]struct{}) error {
	names, err := s.db.GetCollectionNames(ctx)
	if err != nil {
		return fmt.Errorf("list collections: %w", err)
	}
	slices.Sort(names)
	owned := classifyCollections(names)

	// keptSpaces = live rows + space-shaped owners with no row: both
	// shield their objects from the sweep; only tombstones don't.
	keptSpaces := make(map[string]struct{}, len(liveSpaces))
	for id := range liveSpaces {
		keptSpaces[id] = struct{}{}
	}
	for _, c := range owned {
		if c.kind != ownerSpace {
			continue
		}
		if _, dead := deadSpaces[c.owner]; dead {
			continue
		}
		if _, kept := keptSpaces[c.owner]; !kept {
			gcLog.Info("keeping collections of unknown space", zap.String("spaceId", c.owner))
			keptSpaces[c.owner] = struct{}{}
		}
	}

	var metaColl anystore.Collection
	if coll, merr := s.db.OpenCollection(ctx, crdt.MetaCollectionName); merr == nil {
		metaColl = coll
		// The per-space purge below scans on sp; without the index each
		// dead space costs a pass over every row. A failed build only
		// loses the speed-up.
		if ierr := crdt.EnsureMetaIndexes(ctx, metaColl); ierr != nil {
			gcLog.Warn("ensure meta indexes", zap.Error(ierr))
		}
	} else if !errors.Is(merr, anystore.ErrCollectionNotFound) {
		return fmt.Errorf("open meta: %w", merr)
	}

	// Meta dies BEFORE collections, always: a stale watermark on a
	// re-materializable owner makes the rebuilt controllers skip the
	// cold-restore replay (see PurgeSpaceMeta) — synced trees, zero
	// rows — while the reverse crash (meta purged, collections
	// leaked) re-flags the owner on the next boot and converges.
	// Dead tombstone rows are also purged UNCONDITIONALLY, not just
	// when collections still exist: a crash between an offload's (or
	// this sweep's) collection drops and its meta purge leaves
	// meta-only leaks nothing else would ever revisit.
	if metaColl != nil {
		for spaceId := range deadSpaces {
			if perr := crdt.PurgeSpaceMeta(ctx, metaColl, spaceId, nil); perr != nil {
				gcLog.Warn("purge space meta", zap.String("spaceId", spaceId), zap.Error(perr))
			}
		}
	}
	// Read-state rows of dead spaces go the same way, unconditionally:
	// an offload interrupted after its read-state chunk leaves rows
	// nothing else revisits, and a re-materialized space would take
	// their stale frontiers for the all-read seed.
	for spaceId := range deadSpaces {
		if _, perr := readstate.PurgeSpace(ctx, s.db, spaceId); perr != nil {
			gcLog.Warn("purge space read state", zap.String("spaceId", spaceId), zap.Error(perr))
		}
		if perr := crdt.PurgeSpaceReindexLocal(ctx, s.db, spaceId, nil); perr != nil {
			gcLog.Warn("purge space reindex local", zap.String("spaceId", spaceId), zap.Error(perr))
		}
	}

	deadObjects, err := s.deadObjects(ctx, metaColl, owned, keptSpaces)
	if err != nil {
		return err
	}

	var dropped int
	sweptSpaces := map[string]struct{}{}
	sweptObjects := map[string]struct{}{}
	for i, c := range owned {
		switch c.kind {
		case ownerSpace:
			if _, dead := deadSpaces[c.owner]; !dead {
				continue
			}
			// Positive tombstone; its meta was purged above.
			sweptSpaces[c.owner] = struct{}{}
		case ownerObject:
			keepMeta, dead := deadObjects[c.owner]
			if !dead {
				continue
			}
			if i == 0 || owned[i-1].owner != c.owner {
				if perr := crdt.PurgeObjectReindexLocal(ctx, s.db, c.owner); perr != nil {
					gcLog.Warn("purge object reindex local", zap.String("objectId", c.owner), zap.Error(perr))
				}
				if !keepMeta {
					// keepMeta exempts purged-object rows in live
					// spaces: the sticky del marker is the
					// change-feed deletion signal.
					sweptObjects[c.owner] = struct{}{}
					if metaColl != nil {
						if derr := metaColl.DeleteId(ctx, c.owner); derr != nil && !errors.Is(derr, anystore.ErrDocNotFound) {
							gcLog.Warn("purge object meta", zap.String("objectId", c.owner), zap.Error(derr))
						}
					}
				}
			}
		default:
			continue
		}
		_ = s.dropCollection(ctx, c.name) // GC stays best-effort; error logged inside
		dropped++
	}

	if dropped > 0 {
		gcLog.Info("orphan collections swept",
			zap.Int("collections", dropped),
			zap.Int("spaces", len(sweptSpaces)),
			zap.Int("objects", len(sweptObjects)))
	}
	s.sweepOrphanReindexLocal(ctx, metaColl, keptSpaces)
	return nil
}

func (s *Service) sweepOrphanReindexLocal(ctx context.Context, metaColl anystore.Collection, keptSpaces map[string]struct{}) {
	owners, err := crdt.ReindexLocalOwners(ctx, s.db)
	if err != nil {
		gcLog.Warn("scan orphan reindex local", zap.Error(err))
		return
	}
	if len(owners) == 0 {
		return
	}
	tx, err := s.db.ReadTx(ctx)
	if err != nil {
		gcLog.Warn("orphan reindex local read tx", zap.Error(err))
		return
	}
	rosters := newRosterCache(s.db, keptSpaces)
	parser := &anyenc.Parser{}
	var dead []string
	for _, owner := range owners {
		if isDead, _ := objectDead(tx.Context(), parser, metaColl, rosters, owner, keptSpaces); isDead {
			dead = append(dead, owner)
		}
	}
	_ = tx.Commit()
	if len(dead) > 0 {
		if perr := crdt.PurgeObjectReindexLocal(ctx, s.db, dead...); perr != nil {
			gcLog.Warn("purge orphan reindex local", zap.Error(perr))
		}
	}
}

// deadObjects decides every object owner's fate in one read
// transaction, before anything is dropped: dead owner → keepMeta.
func (s *Service) deadObjects(ctx context.Context, metaColl anystore.Collection, owned []ownedCollection, keptSpaces map[string]struct{}) (map[string]bool, error) {
	tx, err := s.db.ReadTx(ctx)
	if err != nil {
		return nil, fmt.Errorf("read tx: %w", err)
	}
	defer func() { _ = tx.Commit() }()
	txCtx := tx.Context()
	rosters := newRosterCache(s.db, keptSpaces)
	parser := &anyenc.Parser{}
	dead := map[string]bool{}
	for i, c := range owned {
		if c.kind != ownerObject || (i > 0 && owned[i-1].owner == c.owner) {
			continue
		}
		if isDead, keepMeta := objectDead(txCtx, parser, metaColl, rosters, c.owner, keptSpaces); isDead {
			dead[c.owner] = keepMeta
		}
	}
	return dead, nil
}

// objectDead decides one object owner's fate. dead: no kept space —
// live row or unknown space-shaped owner — claims the object, or its
// meta positively marks it purged. keepMeta: the `_meta` row carries
// the sticky purge marker for a kept space (a pre-drop purge leak) —
// the collections go but the row stays as the change-feed deletion
// signal.
//
// Read order matters for the (tiny, boot-time) concurrency window: the
// candidate came from a catalog listing taken earlier, and both reads
// here happen after it — an object materializing in between is seen
// live. Any read error also resolves to live: never drop on
// uncertainty. parser is reused across calls; the meta doc is read
// before the next lookup.
func objectDead(ctx context.Context, parser *anyenc.Parser, metaColl anystore.Collection, rosters *rosterCache, owner string, keptSpaces map[string]struct{}) (dead, keepMeta bool) {
	if metaColl != nil {
		doc, err := metaColl.FindIdWithParser(ctx, parser, owner)
		switch {
		case err == nil:
			spaceId, deleted := crdt.MetaOwnership(doc.Value())
			if spaceId == "" {
				// Pre-scoping row: no ownership evidence either way,
				// and base-dataset-only objects legitimately have no
				// roster row — uncertainty resolves live. The row
				// backfills `sp` on the object's next change.
				return false, false
			}
			if _, kept := keptSpaces[spaceId]; kept {
				return deleted, deleted
			}
			// Scoped to a dead space — dead, unless a kept roster
			// still claims it (fall through to be safe).
		case !errors.Is(err, anystore.ErrDocNotFound):
			gcLog.Warn("read object meta", zap.String("objectId", owner), zap.Error(err))
			return false, false
		}
	}
	// Meta-less objects (and dead-`sp` fall-through): point lookup in
	// each kept space's objects roster.
	return !rosters.contains(ctx, owner), false
}

// rosterCache lazily opens the kept spaces' `<spaceId>_objects`
// collections for point membership lookups. Handles are cached; a
// space that never created its roster resolves to "not a member".
type rosterCache struct {
	db     anystore.DB
	spaces []string
	colls  map[string]anystore.Collection
}

func newRosterCache(db anystore.DB, keptSpaces map[string]struct{}) *rosterCache {
	spaces := slices.Sorted(maps.Keys(keptSpaces))
	return &rosterCache{db: db, spaces: spaces, colls: map[string]anystore.Collection{}}
}

// contains reports whether any kept space's roster has an objectId row.
// Open/read errors count as membership — never drop on uncertainty.
func (r *rosterCache) contains(ctx context.Context, objectId string) bool {
	claimed, _ := r.containsChecked(ctx, objectId)
	return claimed
}

// containsChecked is contains reporting real DB/ctx failures while
// tolerating a sibling space concurrently dropping its `<spaceId>_objects`
// collection (reopening once on ErrCollectionClosed).
func (r *rosterCache) containsChecked(ctx context.Context, objectId string) (bool, error) {
	for _, spaceId := range r.spaces {
		coll, ok := r.colls[spaceId]
		if !ok {
			opened, err := r.openRoster(ctx, spaceId)
			if err != nil {
				return true, err
			}
			coll = opened
		}
		if coll == nil {
			continue
		}
		_, err := coll.FindId(ctx, objectId)
		if err == nil {
			return true, nil
		}
		if errors.Is(err, anystore.ErrCollectionClosed) {
			reopened, oErr := r.openRoster(ctx, spaceId)
			if oErr != nil {
				return true, oErr
			}
			if reopened == nil {
				continue
			}
			_, err = reopened.FindId(ctx, objectId)
			if err == nil {
				return true, nil
			}
		}
		if !errors.Is(err, anystore.ErrDocNotFound) {
			gcLog.Warn("read objects roster", zap.String("spaceId", spaceId), zap.Error(err))
			return true, err
		}
	}
	return false, nil
}

func (r *rosterCache) openRoster(ctx context.Context, spaceId string) (anystore.Collection, error) {
	opened, err := r.db.OpenCollection(ctx, spaceId+"_"+spaceobjects.SpaceObjectsCollection)
	if err != nil {
		if errors.Is(err, anystore.ErrCollectionNotFound) && !errors.Is(err, anystore.ErrCollectionClosed) {
			r.colls[spaceId] = nil
			return nil, nil
		}
		gcLog.Warn("open objects roster", zap.String("spaceId", spaceId), zap.Error(err))
		return nil, err
	}
	r.colls[spaceId] = opened
	return opened, nil
}

// ownerKind classifies a collection-name owner prefix.
type ownerKind int

const (
	// ownerNone — shared/fixed collection (`_meta`, `files_local`,
	// `_history_traces`, …); never swept.
	ownerNone ownerKind = iota
	ownerSpace
	ownerObject
)

// ownedCollection is one collection name with its classified owner.
type ownedCollection struct {
	name  string
	owner string
	kind  ownerKind
}

// classifyCollections classifies sorted names; a name sharing the
// previous one's prefix reuses its verdict.
func classifyCollections(names []string) []ownedCollection {
	out := make([]ownedCollection, len(names))
	var (
		prefix string
		kind   ownerKind
	)
	for i, name := range names {
		p, _, ok := strings.Cut(name, "_")
		if !ok || p == "" {
			out[i] = ownedCollection{name: name}
			continue
		}
		if p != prefix {
			prefix = p
			_, kind = collectionOwner(name)
		}
		out[i] = ownedCollection{name: name, kind: kind}
		if kind != ownerNone {
			out[i].owner = p
		}
	}
	return out
}

// collectionOwner splits a collection name at its first `_` and
// classifies the prefix by shape: `<cid>.<repKey>` → space,
// bare cid → object, anything else → none. The shape check is what
// keeps the sweep structurally unable to touch a shared collection,
// present or future — their prefixes are never valid content ids.
func collectionOwner(name string) (owner string, kind ownerKind) {
	i := strings.IndexByte(name, '_')
	if i <= 0 {
		return "", ownerNone
	}
	owner = name[:i]
	if isSpaceId(owner) {
		return owner, ownerSpace
	}
	if _, err := cid.Decode(owner); err == nil {
		return owner, ownerObject
	}
	return "", ownerNone
}
