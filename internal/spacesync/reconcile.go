package spacesync

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-sync/commonspace/headsync/headstorage"

	"github.com/anyproto/any-sync-sdk/internal/anysyncx"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/spaceobjects"
)

// reconcileVersion is the anytype-heart ForceIdxRerunCounter analog: bump it
// to force one reconcile sweep per space on the next boot when the
// purge/reconcile logic changes, independently of the settings-tree head
// content signal. Compared with `storedVer < reconcileVersion` (monotone),
// so a binary downgrade does not re-trigger a full-space rescan.
const reconcileVersion = 1

// ReconcileDeletions purges surviving local projections for objects any-sync
// marked DeletedStatusDeleted — independent of Run, which skips deleted trees,
// and needed after an sdk.db rebuild since any-sync only re-fires Queued ids.
// Gated on the sorted settings-tree heads on space:<id> (two point reads when unchanged).
func ReconcileDeletions(ctx context.Context, app *anysyncx.App, db anystore.DB, store *spaceobjects.Store) error {
	if store == nil {
		return errors.New("spacesync: nil store")
	}
	spaceId := store.SpaceId()
	metaColl, err := db.Collection(ctx, crdt.MetaCollectionName)
	if err != nil {
		return fmt.Errorf("spacesync: reconcile open _meta: %w", err)
	}
	storedHead, storedVer, err := crdt.LoadSpaceDeletedGate(ctx, metaColl, spaceId)
	if err != nil {
		return fmt.Errorf("spacesync: load deleted gate: %w", err)
	}

	handle, err := app.GetSpace(ctx, spaceId)
	if err != nil {
		return fmt.Errorf("spacesync: reconcile get space: %w", err)
	}
	storage, releaseStorage, ok := handle.HoldStorage()
	if !ok || storage == nil {
		return anysyncx.ErrSpaceClosing
	}
	defer releaseStorage()
	hs := storage.HeadStorage()
	settingsId := storage.StateStorage().SettingsId()

	entry, err := hs.GetEntry(ctx, settingsId)
	if err != nil {
		if errors.Is(err, anystore.ErrDocNotFound) {
			return nil // uninitialized space: nothing to reconcile
		}
		return fmt.Errorf("spacesync: reconcile settings head: %w", err)
	}
	cur := settingsHeadChecksum(entry.Heads)

	// Steady-state skip: no version bump AND settings head unchanged.
	if storedVer >= reconcileVersion && storedHead == cur {
		return nil
	}

	// Phase 1: collect Deleted ids while the <spaceId>.db head cursor is
	// open. Filter to DeletedStatusDeleted — Queued ids are any-sync's
	// deleteLoop's job (its initial pass runs on space load and re-fires
	// them every boot); reconciling them here only races that loop.
	var deleted []string
	iterErr := hs.IterateEntries(ctx, headstorage.IterOpts{Deleted: true}, func(e headstorage.HeadsEntry) (bool, error) {
		if e.DeletedStatus == headstorage.DeletedStatusDeleted {
			deleted = append(deleted, e.Id)
		}
		return true, nil
	})
	if iterErr != nil {
		return fmt.Errorf("spacesync: iterate deleted: %w", iterErr)
	}

	// Phase 2: batch-purge, head cursor closed. PurgeObjects FindId-gates
	// each id (never-materialized ids are cheap no-ops) and lists collection
	// names once, so the O(all-collections) drop cost is paid at most once
	// regardless of how many ids survived.
	if err := store.PurgeObjects(ctx, deleted); err != nil {
		return fmt.Errorf("spacesync: reconcile purge: %w", err)
	}

	// Persist the START-of-pass head only after a fully successful sweep; a
	// deletion landing mid-pass advances the live head so the next boot
	// re-runs.
	if err := crdt.PersistSpaceDeletedGate(ctx, metaColl, spaceId, crdt.SpaceDeletedGate{
		Head:    cur,
		Version: reconcileVersion,
	}); err != nil {
		return fmt.Errorf("spacesync: persist deleted gate: %w", err)
	}
	return nil
}

// settingsHeadChecksum sorts (mandatory — .Heads is a set that can hold >1
// element after concurrent merges) then joins, so peers with identical CRDT
// state compute the same checksum.
func settingsHeadChecksum(heads []string) string {
	s := slices.Clone(heads)
	slices.Sort(s)
	return strings.Join(s, ",")
}
