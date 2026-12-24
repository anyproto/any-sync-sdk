package spaceobjects

import (
	"context"
	"errors"

	anystore "github.com/anyproto/any-store/v2"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/readstate"
)

// ObjectChange is the payload of the change-index live feed: an object
// in this space applied a change that advanced its per-space applySeq
// watermark. Consumers use it to mark the object dirty for re-indexing.
// ApplySeq covers every apply source — DAG changes, the account
// mirror's injected applies, device-local writes.
//
// Deleted is true when the object was purged (object deletion): the entry
// carries a fresh applySeq strictly greater than the object's last content
// change, so the consumer evicts it in the same ordered stream as edits.
type ObjectChange struct {
	ObjectId string
	ApplySeq uint64
	Deleted  bool
}

// SubscribeChanges registers cb on the change-index feed; it fires once
// per applied change in this space with (objectId, applySeq). cb runs
// synchronously on the apply or collection-reparent pass path while
// holding the applying tree's lock — keep it small or hand off, and
// never synchronously read or write the object whose change is in
// progress (including the collection being reparented), invoke
// SweepFileCache/FreeUpFileCache, or close the space/store. The
// returned cancel is idempotent.
//
// The feed is best-effort live notification, not a durable queue: a
// consumer that misses events (crash, slow cb, was offline) recovers by
// re-running ChangedObjects from its last persisted cursor.
func (s *Store) SubscribeChanges(cb func(ObjectChange)) (cancel func()) {
	if cb == nil {
		return func() {}
	}
	return s.changeSubs.Add(func(oc ObjectChange) {
		if !oc.Deleted {
			if _, deleted := s.deletedDefs.Load(oc.ObjectId); deleted {
				return
			}
		}
		cb(oc)
	})
}

// ChangedObjects returns objects in this space whose persisted max
// applySeq exceeds `since`, ascending, capped at limit (0 = no cap).
// Page by passing the last returned ApplySeq as the next `since`. Backs
// the change-index pull / catch-up path.
func (s *Store) ChangedObjects(ctx context.Context, since uint64, limit int) ([]ObjectChange, error) {
	coll, err := s.applySeqMeta(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := crdt.QueryChangedObjects(ctx, coll, crdt.ChangedObjectsQuery{
		SpaceId: s.spaceId,
		Since:   since,
		Limit:   limit,
	})
	if err != nil {
		return nil, err
	}
	out := make([]ObjectChange, len(rows))
	for i, r := range rows {
		out[i] = ObjectChange{ObjectId: r.ObjectId, ApplySeq: r.ApplySeq, Deleted: r.Deleted}
	}
	return out, nil
}

// MaxApplySeq returns the highest per-object applySeq persisted in this
// space — the current upper bound of the change-index cursor.
func (s *Store) MaxApplySeq(ctx context.Context) (uint64, error) {
	coll, err := s.applySeqMeta(ctx)
	if err != nil {
		return 0, err
	}
	return crdt.MaxObjectApplySeq(ctx, coll, s.spaceId)
}

// applySeqMeta opens the _meta collection AND guarantees the one-off
// legacy backfill (applySeq := addSeq on pre-applySeq rows) has run, so
// every feed read and the allocator seed observe a complete axis.
func (s *Store) applySeqMeta(ctx context.Context) (anystore.Collection, error) {
	coll, err := s.metaCollection(ctx)
	if err != nil {
		return nil, err
	}
	s.applySeqBackfill.Do(func() {
		s.applySeqBackfillErr = crdt.BackfillApplySeq(ctx, coll, s.spaceId)
	})
	if s.applySeqBackfillErr != nil {
		return nil, s.applySeqBackfillErr
	}
	return coll, nil
}

// seedApplySeq is the per-space allocator's seed: the highest apply
// sequence persisted anywhere in this space. Applies and purges persist
// theirs as the object's _meta watermark; read marks persist theirs as
// the object's read-state stateSeq and nowhere else, so both tables are
// read — a seed below a persisted stateSeq would stamp later changes
// under a consumer's read-state cursor.
func (s *Store) seedApplySeq(ctx context.Context) (uint64, error) {
	coll, err := s.applySeqMeta(ctx)
	if err != nil {
		return 0, err
	}
	seed, err := crdt.MaxObjectApplySeq(ctx, coll, s.spaceId)
	if err != nil {
		return 0, err
	}
	stateSeq, err := readstate.MaxStateSeq(ctx, s.db, s.spaceId)
	if err != nil {
		return 0, err
	}
	return max(seed, stateSeq), nil
}

// EnsureApplySeq forces the one-off applySeq backfill eagerly. The
// backfill takes a WriteTx, and applySeqMeta runs it inside a sync.Once.
// Two code paths reach that Once with opposite lock orders: an apply
// (Controller.ApplyChangeWithResult) already holds any-store's write
// mutex and then calls the allocator's seed → applySeqMeta (wants the
// Once); the consumer feed (ChangedObjects) takes the Once and then the
// backfill's WriteTx wants the write mutex. Concurrently that
// writeMu<->Once inversion deadlocks. Running the backfill here — once,
// single-threaded at store load, before any apply holds the write mutex
// or the feed reads concurrently — drains the Once so neither runtime
// path ever performs the backfill WriteTx under a held lock.
func (s *Store) EnsureApplySeq(ctx context.Context) error {
	coll, err := s.applySeqMeta(ctx)
	if err != nil {
		return err
	}
	// Drain the allocator seed now (single-threaded at store load) so the
	// purge path can allocate a fresh applySeq inside its WriteTx without
	// ever running seedFn (which would open collections / take locks) under
	// a held write tx.
	if err := s.applySeqs.Seed(ctx); err != nil {
		return err
	}
	// Mint the per-space generation eagerly so `space:<id>.gen` exists before
	// any consumer reads it and before the first purge.
	gen, err := crdt.LoadOrInitGeneration(ctx, coll, s.spaceId)
	if err == nil && gen != "" {
		s.storeEpoch.Store(gen)
	}
	return err
}

// Generation returns the per-space rebuild epoch (minted at store load via
// EnsureApplySeq). A consumer whose stored generation differs must reset its
// cursor to 0 and full-reindex — an sdk.db rebuild renumbered the applySeq
// axis, so deletions are re-established by absence from a live snapshot.
func (s *Store) Generation(ctx context.Context) (string, error) {
	if s.closed.Load() {
		return "", ErrStoreClosed
	}
	coll, err := s.metaCollection(ctx)
	if err != nil {
		return "", err
	}
	gen, err := crdt.LoadOrInitGeneration(ctx, coll, s.spaceId)
	if err == nil && gen != "" {
		s.storeEpoch.Store(gen)
	}
	return gen, err
}

// ReadTx begins a read transaction on the SDK store database.
func (s *Store) ReadTx(ctx context.Context) (anystore.ReadTx, error) {
	return s.db.ReadTx(ctx)
}

// CachedStoreEpoch returns the in-memory cached per-space rebuild epoch, or "" if not yet loaded.
func (s *Store) CachedStoreEpoch() string {
	if s == nil {
		return ""
	}
	v, _ := s.storeEpoch.Load().(string)
	return v
}

// WarmWatermark ensures the _meta handle and cached StoreEpoch are initialized outside fenced ReadTx paths.
func (s *Store) WarmWatermark(ctx context.Context) {
	if s == nil || s.db == nil {
		return
	}
	s.mu.Lock()
	hasMeta := s.metaColl != nil
	s.mu.Unlock()
	if hasMeta && s.CachedStoreEpoch() != "" {
		return
	}
	_, _ = s.Generation(ctx)
}

// CommittedWatermark reads the space's StoreEpoch and highest committed applySeq within txCtx without opening a WriteTx.
func (s *Store) CommittedWatermark(txCtx context.Context) (epoch string, applySeq uint64, err error) {
	if s == nil || s.db == nil {
		return "", 0, nil
	}
	epoch = s.CachedStoreEpoch()
	s.mu.Lock()
	coll := s.metaColl
	s.mu.Unlock()
	if coll == nil {
		var oerr error
		coll, oerr = s.db.OpenCollection(txCtx, crdt.MetaCollectionName)
		if errors.Is(oerr, anystore.ErrCollectionNotFound) {
			return epoch, 0, nil
		}
		if oerr != nil {
			return "", 0, oerr
		}
		s.mu.Lock()
		if s.metaColl == nil {
			s.metaColl = coll
		} else {
			coll = s.metaColl
		}
		s.mu.Unlock()
	}
	applySeq, err = crdt.MaxObjectApplySeq(txCtx, coll, s.spaceId)
	if err != nil {
		return "", 0, err
	}
	if epoch == "" {
		gen, gerr := crdt.ReadGeneration(txCtx, coll, s.spaceId)
		if gerr != nil {
			return "", 0, gerr
		}
		if gen != "" {
			s.storeEpoch.Store(gen)
			epoch = gen
		}
	}
	return epoch, applySeq, nil
}

// metaCollection opens and caches the shared _meta collection handle.
func (s *Store) metaCollection(ctx context.Context) (anystore.Collection, error) {
	s.mu.Lock()
	if s.metaColl != nil {
		coll := s.metaColl
		s.mu.Unlock()
		return coll, nil
	}
	s.mu.Unlock()
	coll, err := s.db.Collection(ctx, crdt.MetaCollectionName)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	if s.metaColl == nil {
		s.metaColl = coll
	} else {
		coll = s.metaColl
	}
	s.mu.Unlock()
	return coll, nil
}

// RowEvent notifies a structural transition of one row in the
// per-space `objects` collection: Created fires when a change first
// materialises the row, Deleted when it tombstones. The account mirror
// keys its replay (carrier values waiting for the row) and its GC
// (drop carrier records of deleted objects) off these.
type RowEvent struct {
	ObjectId string
	Deleted  bool
}

// SubscribeRowEvents registers cb for objects-collection row
// creations and deletions. cb runs synchronously on the apply path.
// The returned cancel is idempotent.
func (s *Store) SubscribeRowEvents(cb func(RowEvent)) (cancel func()) {
	return s.rowEvents.Add(cb)
}
