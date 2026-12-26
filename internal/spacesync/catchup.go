// Package spacesync runs the SDK's space-level catch-up against
// any-sync's head store at startup.
//
// The per-object Controller.maxAddSeq watermark only advances when an
// object is loaded (ColdRestore reads from it). Trees that a peer
// updated while the SDK was offline — or trees the SDK has never
// opened — stay invisible to derived/queryable surfaces until the
// user happens to call Get(treeId). This package closes that gap.
//
// Mechanism: persist a single per-space "highest LastAddSeq we have
// seen" in the SDK DB; on startup, query any-sync's head store for
// trees whose LastAddSeq exceeds it and force-load each (the existing
// per-object ColdRestore path then catches them up). Persist the
// snapshot at the end so the fast path no-ops on the next boot.
//
// The watermark is also snapshotted WITHOUT a replay on clean SDK
// Close (SnapshotWatermark): everything the head store accepted during
// a session was applied live as it arrived, so at close time the
// projection is current and only the persisted number lags. Without
// that snapshot every tree touched during a session sits above the
// boot-persisted watermark and the NEXT boot force-loads all of them
// for nothing.
//
// Run covers only CREATES/UPDATES (force-load trees whose head advanced).
// The deletion-reconcile backstop for the SDK-DB rebuild case lives in
// ReconcileDeletions (reconcile.go): a settings-head-gated pass that purges
// any local row for a tree any-sync has flipped to Deleted.
package spacesync

import (
	"cmp"
	"context"
	"errors"
	"fmt"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-sync/commonspace/headsync/headstorage"
	"github.com/anyproto/any-sync/commonspace/spacestorage"

	"github.com/anyproto/any-sync-sdk/internal/anysyncx"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/spaceobjects"
)

// Run executes one catch-up pass for store's space. A tree that fails to
// load does not stop the pass, but the space watermark stays below it, so the
// next boot offers it again, and Run returns an error: the space is not caught
// up. Steady-state restart with no missed changes costs two point reads and
// returns.
func Run(ctx context.Context, app *anysyncx.App, db anystore.DB, store *spaceobjects.Store) error {
	if store == nil {
		return errors.New("spacesync: nil store")
	}
	spaceId := store.SpaceId()
	if store.Closed() {
		return fmt.Errorf("spacesync: %s: %w", spaceId, spaceobjects.ErrStoreClosed)
	}
	metaColl, err := db.Collection(ctx, crdt.MetaCollectionName)
	if err != nil {
		return fmt.Errorf("spacesync: open _meta: %w", err)
	}
	sdkSeq, err := crdt.LoadSpaceMaxAddSeq(ctx, metaColl, spaceId)
	if err != nil {
		return fmt.Errorf("spacesync: load watermark: %w", err)
	}

	// The pass reads the loaded space and loads none.
	handle, ok := app.PickSpace(ctx, spaceId)
	if !ok {
		return fmt.Errorf("spacesync: %s: %w", spaceId, spaceobjects.ErrStoreClosed)
	}
	storage := handle.Inner().Storage()
	hs := storage.HeadStorage()
	settingsId := storage.StateStorage().SettingsId()

	// Snapshot the head-store max BEFORE iterating so any changes that
	// land mid-pass don't get marked as caught-up. They flow in via
	// the live sync path and update per-object _meta on their own; the
	// next boot will pick up the residue.
	snapshot, err := hs.MaxLastAddSeq(ctx)
	if err != nil {
		return fmt.Errorf("spacesync: MaxLastAddSeq: %w", err)
	}
	if snapshot <= sdkSeq {
		return nil
	}

	// Two-phase: collect ids while the iterator is open, then load.
	// Holding the any-store cursor across spaceobjects.Store.Get would
	// risk deadlocks (Get takes its own locks and may block on
	// network-backed BuildTree).
	type staleTree struct {
		id     string
		addSeq uint64
	}
	var toLoad []staleTree
	iterErr := hs.IterateEntries(ctx, headstorage.IterOpts{MinLastAddSeq: sdkSeq}, func(e headstorage.HeadsEntry) (bool, error) {
		if e.DeletedStatus != headstorage.DeletedStatusNotDeleted || e.Id == settingsId {
			return true, nil
		}
		toLoad = append(toLoad, staleTree{id: e.Id, addSeq: e.LastAddSeq})
		return true, nil
	})
	if iterErr != nil {
		return fmt.Errorf("spacesync: IterateEntries: %w", iterErr)
	}

	var failed int
	var firstErr error
	for _, tree := range toLoad {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if store.Closed() {
			break
		}
		// Selective mode: skip-marked trees exist only as heads-only
		// stubs — there is nothing to restore, and Get would fire a
		// pointless remote probe.
		if skipped, serr := store.IsTreeSkipped(ctx, tree.id); serr == nil && skipped {
			continue
		}
		// A failure here (no read key yet, a storage error) does NOT halt
		// the pass. A change whose schema is not here yet is no failure:
		// it parks in _detached and the drainer picks it up.
		//
		// Drop the cached Object as soon as the restore completes —
		// the catch-up pass can touch thousands of trees, and we
		// don't want to retain them all in RAM until the cache TTL
		// expires. Subsequent live accesses re-load on demand. NOTE:
		// Drop hard-closes the object even if a concurrent caller
		// still holds a handle — the same hazard class as TTL-GC
		// eviction, amplified here because the pass touches every
		// stale tree in one sweep and (post boot-rework) runs
		// concurrently with user reads. Holders must tolerate a
		// closed handle and re-Get, as they already must for GC.
		_, err := store.Get(ctx, tree.id)
		if err == nil {
			store.Release(tree.id)
			store.Drop(tree.id)
			continue
		}
		// The ACL and key-value entries are no objects and carry no AddSeq.
		if tree.addSeq == 0 {
			continue
		}
		failed++
		firstErr = cmp.Or(firstErr, err)
		snapshot = min(snapshot, tree.addSeq-1)
	}
	if snapshot > sdkSeq {
		if err := persistWatermark(ctx, app, metaColl, store, snapshot); err != nil {
			return err
		}
	}
	if failed > 0 {
		return fmt.Errorf("spacesync: %s: %d of %d trees did not load: %w", spaceId, failed, len(toLoad), firstErr)
	}
	return nil
}

// persistWatermark saves seq as the catch-up watermark of store's space.
func persistWatermark(ctx context.Context, app *anysyncx.App, metaColl anystore.Collection, store *spaceobjects.Store, seq uint64) error {
	spaceId := store.SpaceId()
	// The watermark is saved with the runtime held open. A space that
	// started to close under the pass restored nothing more: the
	// watermark stays and the next boot replays.
	held, err := app.WithSpaceOpen(ctx, spaceId, func() error {
		if store.Closed() {
			return spaceobjects.ErrStoreClosed
		}
		return crdt.PersistSpaceMaxAddSeq(ctx, metaColl, spaceId, seq)
	})
	if err == nil && !held {
		err = spaceobjects.ErrStoreClosed
	}
	if err != nil {
		return fmt.Errorf("spacesync: persist watermark %s: %w", spaceId, err)
	}
	return nil
}

// SnapshotWatermark persists spaceId's current head-store MaxLastAddSeq
// as its catch-up watermark without force-loading anything. Called on
// clean SDK Close for allowlisted spaces only (SDK.caughtUp — caught
// up by a boot Run or created/derived this session): everything the
// head store accepted DURING the session was applied to the projection
// live as it arrived (or parked durably in _detached, which the
// drainer resumes — the same tolerance Run itself has), so the
// snapshot is valid and the next boot's Run fast-path no-ops instead
// of force-loading every tree the session touched. A crash skips this
// persist and the boot replay remains the fallback. Same
// snapshot-before-teardown property as Run: anything landing after the
// read stays above the persisted watermark and replays next boot. The
// caller must additionally skip spaces with a non-empty treesyncer
// parked set (App.ParkedTreeCount) — parked trees are
// storage-committed but never materialized, and the boot replay is
// their only cross-restart recovery.
func SnapshotWatermark(ctx context.Context, db anystore.DB, st spacestorage.SpaceStorage, spaceId string) error {
	metaColl, err := db.Collection(ctx, crdt.MetaCollectionName)
	if err != nil {
		return fmt.Errorf("spacesync: open _meta: %w", err)
	}
	snapshot, err := st.HeadStorage().MaxLastAddSeq(ctx)
	if err != nil {
		return fmt.Errorf("spacesync: MaxLastAddSeq: %w", err)
	}
	_, err = persistWatermarkIfAhead(ctx, metaColl, spaceId, snapshot)
	return err
}

// persistWatermarkIfAhead advances the stored space watermark to
// snapshot iff it is strictly ahead; the watermark never regresses.
// Split out of SnapshotWatermark so the monotonic guard is testable
// without a live commonspace handle.
func persistWatermarkIfAhead(ctx context.Context, metaColl anystore.Collection, spaceId string, snapshot uint64) (advanced bool, err error) {
	sdkSeq, err := crdt.LoadSpaceMaxAddSeq(ctx, metaColl, spaceId)
	if err != nil {
		return false, fmt.Errorf("spacesync: load watermark: %w", err)
	}
	if snapshot <= sdkSeq {
		return false, nil
	}
	if err := crdt.PersistSpaceMaxAddSeq(ctx, metaColl, spaceId, snapshot); err != nil {
		return false, fmt.Errorf("spacesync: persist watermark: %w", err)
	}
	return true, nil
}
