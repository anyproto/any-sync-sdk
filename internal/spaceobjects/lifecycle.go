package spaceobjects

import (
	"context"
	"errors"
	"fmt"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/headsync/headstorage"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/synctree/updatelistener"
	"github.com/anyproto/any-sync/commonspace/object/tree/treestorage"
	"github.com/anyproto/any-sync/commonspace/objecttreebuilder"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/anyproto/any-sync/net/peer"
	"go.uber.org/zap"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/history"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/payloads"
	"github.com/anyproto/any-sync-sdk/internal/properties"
	"github.com/anyproto/any-sync-sdk/internal/schema"
	"github.com/anyproto/any-sync-sdk/internal/types"
	anytype "github.com/anyproto/any-sync-sdk/internal/types/any"
	"github.com/anyproto/any-sync-sdk/internal/types/spaceindex"
	typetype "github.com/anyproto/any-sync-sdk/internal/types/type"
	"github.com/anyproto/any-sync-sdk/space"
)

// storedAbove reports that objectId's head entry is past addSeq; a
// heads-only stub holds no change. The load's ctx may be done: the read
// runs without it.
func (s *Store) storedAbove(ctx context.Context, objectId string, addSeq uint64) bool {
	st := s.cs.Storage()
	if st == nil {
		return false
	}
	ctx = context.WithoutCancel(ctx)
	entry, err := st.HeadStorage().GetEntry(ctx, objectId)
	if err != nil || entry.DeletedStatus != headstorage.DeletedStatusNotDeleted || entry.LastAddSeq <= addSeq {
		return false
	}
	skipped, err := s.IsTreeSkipped(ctx, objectId)
	return err == nil && !skipped
}

// slowLoadThreshold bounds loadObject duration before logging a phase breakdown.
var slowLoadThreshold = 150 * time.Millisecond

func (s *Store) loadObject(ctx context.Context, objectId string, payload *treestorage.TreeStorageCreatePayload) (loaded *object.Object, err error) {
	loadStart := time.Now()
	var (
		ctrlDur, openTreeDur, coldRestoreDur time.Duration
		firstRestore, rebuilding             bool
	)
	defer func() {
		totalDur := time.Since(loadStart)
		if totalDur < slowLoadThreshold {
			return
		}
		fields := []zap.Field{
			zap.String("spaceId", s.spaceId),
			zap.String("objectId", objectId),
			zap.Bool("firstRestore", firstRestore),
			zap.Bool("rebuilding", rebuilding),
			zap.Duration("ctrl", ctrlDur),
			zap.Duration("openTree", openTreeDur),
			zap.Duration("coldRestore", coldRestoreDur),
			zap.Duration("total", totalDur),
		}
		if err != nil {
			fields = append(fields, zap.Error(err))
		}
		storeLog.Info("loadObject slow", fields...)
	}()
	if s.cs == nil {
		return nil, errNoSpace
	}
	ls := s.beginLoad(objectId)
	defer s.endLoad(objectId, ls)
	// A reader's handles are the ones the object is about to use.
	if err = s.dropReader(ctx, objectId); err != nil {
		return nil, err
	}
	ctrlStart := time.Now()
	ctrl, err := s.newController(ctx, objectId)
	ctrlDur = time.Since(ctrlStart)
	if err != nil {
		return nil, err
	}
	stale := ctrl.StaleDatasets()
	pending := ctrl.ReindexPending()
	needWipe := len(stale) > 0 || (pending && !ctrl.ReindexWiped())
	resume := !needWipe && pending
	rebuilding = needWipe || resume
	wasGapped := s.gaps != nil && s.gaps.Has(objectId)
	if rebuilding && s.gaps != nil {
		s.gaps.Set(objectId, true)
	}
	// A rebuild skips read tracking until its baseline tells which changes
	// it applies for the first time (readState survives the wipe);
	// in-flight rebuilds also mark rebuilding up front before any seed probe.
	firstRestore = ctrl.MaxAddSeq() == 0 || rebuilding
	if pending {
		ls.addFlags(loadFlagRebuilding | loadFlagSkipReadTrack)
	} else if len(stale) > 0 {
		ls.addFlags(loadFlagSkipReadTrack)
	}
	if firstRestore {
		ls.addFlags(loadFlagSkipHistory)
	}

	seedPending := false
	var publishedSets [][]string
	if s.readSeedable() {
		if seeded, sErr := s.readState.Seeded(ctx, objectId); sErr == nil && !seeded {
			seedPending = true
			ls.addFlags(loadFlagSeedPending)
			publishedSets = s.publishedSeedHeads(ctx, objectId)
			if len(publishedSets) == 0 {
				// First-sight seed covers everything restored; skip per-change tracking.
				ls.addFlags(loadFlagSkipReadTrack)
			} else {
				ls.clearFlags(loadFlagSkipReadTrack)
			}
		}
	}

	if resume {
		ls.trackFromBaseline(ctrl.ReindexBaseline())
	}

	// Opening the tree is the slow part. Reads go on through ctrl meanwhile
	// when the rows are already current.
	if last, ok := s.storedHead(ctx, objectId); ok && last <= ctrl.MaxAddSeq() && s.rowsComplete(ctx, ctrl) {
		ls.publish(&rowReader{ctrl: ctrl, maxAddSeq: ctrl.MaxAddSeq()})
	} else {
		ls.publish(nil)
	}

	gate := s.gateFor(objectId, ctrl)
	obj, err := object.New(object.Config{
		SpaceId:        s.spaceId,
		SignKey:        s.signKey,
		Controller:     ctrl,
		Allocator:      s.alloc,
		Gate:           gate,
		WarmGate:       s.warmGateFor(ctrl),
		CatalogChange:  s.catalogChangeFor(objectId),
		AfterApply:     s.afterApplyFor(),
		AfterReplay:    s.afterReplayFor(),
		WriteGate:      s.CheckWrite,
		PlaintextSpecs: plaintextSpecs,
		OnClose: func() {
			s.releaseHistoryHandle(objectId)
			s.stampPending.Delete(objectId)
		},
		AccountScopedUpgrade: s.accountScopedUpgrade,
		ApplyGap:             wasGapped,
		OnGap: func(gap bool) {
			if s.gaps == nil {
				return
			}
			if !gap && s.hasLoadFlag(objectId, loadFlagRebuilding) {
				return
			}
			s.gaps.Set(objectId, gap)
		},
	}, func(listener updatelistener.UpdateListener) (objecttree.ObjectTree, error) {
		openStart := time.Now()
		tree, openErr := s.openTree(ctx, openTreeParams{
			cs:       s.cs,
			objectId: objectId,
			payload:  payload,
			listener: listener,
		})
		openTreeDur = time.Since(openStart)
		return tree, openErr
	})
	if err != nil {
		// No object owns the handles that reads opened meanwhile.
		ls.reader.Store(nil)
		if cErr := ctrl.CloseOwnedCollections(); cErr != nil {
			storeLog.Warn("close handles of a failed load", zap.String("objectId", objectId), zap.Error(cErr))
		}
		gone := treeDeleted(err) || errors.Is(err, space.ErrObjectNotFound)
		if treeDeleted(err) {
			s.unfreezeDefinition(objectId)
		} else if ctrl.ReindexPending() && !gone {
			s.enqueueObjectForSweep(objectId)
		}
		switch {
		case s.gaps == nil:
		case !gone && s.storedAbove(ctx, objectId, ctrl.MaxAddSeq()):
			// The tree is in storage and out of the projection, as a
			// pull cut off after its first batch leaves it.
			s.gaps.Set(objectId, true)
		case gone || (!wasGapped && !ctrl.ReindexPending()):
			s.gaps.Set(objectId, false)
		}
		return nil, err
	}
	closeOnErr := true
	defer func() {
		if closeOnErr {
			ls.reader.Store(nil)
			hasGap := obj.HasApplyGap()
			_ = obj.Close()
			if rebuilding && !wasGapped && !ctrl.ReindexPending() && !hasGap && s.gaps != nil &&
				!s.storedAbove(ctx, objectId, ctrl.MaxAddSeq()) {
				s.gaps.Set(objectId, false)
			}
			if ctrl.ReindexPending() {
				s.enqueueObjectForSweep(objectId)
			}
		}
	}()
	// Wipe only after the tree is open so a failed open never drops materialized rows.
	var reindexLeaves []localLeaf
	if needWipe {
		ls.addFlags(loadFlagRebuilding)
		// The tree lock keeps a change that arrives now out of the wipe.
		tree := obj.Tree()
		tree.Lock()
		reindexLeaves, err = s.reindexPrepare(ctx, objectId, ctrl, stale)
		tree.Unlock()
		if err != nil {
			return nil, err
		}
	} else if resume {
		storeLog.Info("reindex: resuming interrupted rebuild", zap.String("objectId", objectId))
		reindexLeaves = ctrl.ReindexLocalLeaves()
	}
	// Cold restore from 0 (or resumed window/rebuild) skips per-change history writes and marks stale in the first apply tx.
	if firstRestore && !s.disableHistory {
		_, _ = s.HistoryIndex(ctx)
	}
	// A live change applies under the tree lock from the open on.
	addSeq := func() uint64 {
		tree := obj.Tree()
		tree.Lock()
		defer tree.Unlock()
		return ctrl.MaxAddSeq()
	}
	startAddSeq, startApplySeq := addSeq(), ctrl.MaxApplySeq()
	coldStart := time.Now()
	cErr := obj.ColdRestore(ctx)
	coldRestoreDur = time.Since(coldStart)
	if cErr != nil {
		return nil, fmt.Errorf("spaceobjects: cold restore %s: %w", objectId, cErr)
	}
	if rebuilding {
		if err := s.reindexFinish(ctx, obj, ctrl, reindexLeaves); err != nil {
			return nil, err
		}
		if s.gaps != nil && !obj.HasApplyGap() {
			s.gaps.Set(objectId, false)
		}
		if s.engine != nil {
			s.engine.Resync(objectId, obj)
		}
	} else {
		s.restoreDeferredIfPresent(ctx, obj, objectId)
		// Listed with nothing to rebuild: another run finished it.
		s.settleDefinitionRebuild(ctx, objectId)
	}
	// A replay that consumed stored changes and wrote no row leaves the
	// object's last feed entry where a reader that could not open the
	// object has already passed. A resumed rebuild may have consumed
	// them in an earlier run.
	if startApplySeq > 0 && ctrl.MaxApplySeq() == startApplySeq && (resume || addSeq() > startAddSeq) {
		s.nameInFeed(ctx, objectId, ctrl)
	}
	closeOnErr = false
	markStale := firstRestore && !s.hasLoadFlag(objectId, loadFlagMarkedStale)
	if markStale {
		// A live change can apply from here on: it holds the tree lock.
		tree := obj.Tree()
		tree.Lock()
		markStale = ctrl.MaxAddSeq() > 0
		tree.Unlock()
	}
	if markStale {
		if ix, ixErr := s.HistoryIndex(ctx); ixErr == nil {
			if mErr := ix.MarkStale(ctx, objectId); mErr != nil {
				storeLog.Warn("history: mark stale failed", zap.String("objectId", objectId), zap.Error(mErr))
				s.historyPendingStale.Store(objectId, struct{}{})
			}
		} else if !errors.Is(ixErr, ErrHistoryUnavailable) {
			s.historyPendingStale.Store(objectId, struct{}{})
		}
	}
	if seedPending {
		if len(publishedSets) > 0 {
			s.seedFromPublished(ctx, objectId, publishedSets)
		} else {
			s.seedReadState(ctx, obj, objectId)
		}
	}
	return obj, nil
}

// releaseHistoryHandle closes the registry handle of the object's
// `<objectId>__history` collection on eviction — the history index
// opens it by name per write/read (never caching), but any-store keeps
// every opened handle in its registry, so without this the handle (and
// its planner sketch + caches) outlives the object's residency, one
// per object ever applied. Best-effort: a collection that was never
// materialised (ErrCollectionNotFound) or a concurrent close are both
// fine — the next history write/read re-opens by name.
//
// Serialization mirrors the controller handles: the only `__history`
// writer inside an apply runs under this object's tree.Lock, which the
// Object close path holds/held before firing OnClose. The lazy history
// backfill iterates a separate history tree without that lock — it can
// race this close, fail one flush with ErrCollectionClosed, and be
// retried by the next history query (the stale flag only clears on a
// completed backfill).
func (s *Store) releaseHistoryHandle(objectId string) {
	if s.disableHistory {
		return
	}
	coll, err := s.db.OpenCollection(context.Background(), objectId+history.HistoryCollectionSuffix)
	if err != nil {
		return
	}
	if err := coll.Close(); err != nil {
		storeLog.Warn("close history handle", zap.String("objectId", objectId), zap.Error(err))
	}
}

type openTreeParams struct {
	cs       commonspace.Space
	objectId string
	payload  *treestorage.TreeStorageCreatePayload
	listener updatelistener.UpdateListener
}

// openTree opens or creates the any-sync tree with selective-sync probing and SetDeferredUpdater(true)
// (so storage.AddAll persists inbound changes before the listener scans via IterateAfterAddSeq).
func (s *Store) openTree(ctx context.Context, p openTreeParams) (tree objecttree.ObjectTree, err error) {
	objectId, payload, listener := p.objectId, p.payload, p.listener
	tb := p.cs.TreeBuilder()
	if _, err := peer.CtxPeerId(ctx); err == nil && payload == nil {
		// Only a fetch is bounded: the replay of what it stores is not.
		// BuildTree fetches a tree that TreeStorage does not know.
		if _, err := p.cs.Storage().TreeStorage(ctx, objectId); errors.Is(err, treestorage.ErrUnknownTreeId) {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, remoteLoadTimeout)
			defer cancel()
		}
	}
	if payload != nil {
		tree, err := tb.PutTree(ctx, *payload, listener)
		if err == nil {
			deferIfSyncTree(tree)
			return tree, nil
		}
		if !errors.Is(err, treestorage.ErrTreeExists) {
			// PutTree checks the deleted status first, so a re-created
			// id whose tree was deleted here reports it on this branch.
			return nil, treeOpenError("PutTree", objectId, err)
		}
		// fall through to BuildTree on ErrTreeExists
	}
	opts := objecttreebuilder.BuildTreeOpts{Listener: listener}
	if s.SelectiveMode() {
		// Probe-first: a remote fetch of an unknown tree asks for root +
		// heads only; the validator classifies by root changeType before
		// anything is persisted. Local trees are unaffected (probe only
		// applies when tree storage misses).
		opts.Probe = true
		opts.TreeValidator = s.selectiveTreeValidator(true)
	}
	build := func(o objecttreebuilder.BuildTreeOpts) (objecttree.ObjectTree, error) {
		return buildTreeOrStored(func() (objecttree.ObjectTree, error) {
			return tb.BuildTree(ctx, objectId, o)
		})
	}
	tree, err = build(opts)
	if errors.Is(err, errProbeSelectedType) {
		// Selected type — fetch for real. The validator re-checks the
		// type (a different peer may serve this request) and then
		// delegates to any-sync's default validation.
		tree, err = build(objecttreebuilder.BuildTreeOpts{
			Listener:      listener,
			TreeValidator: s.selectiveTreeValidator(false),
		})
	}
	if err != nil {
		return nil, treeOpenError("BuildTree", objectId, err)
	}
	deferIfSyncTree(tree)
	return tree, nil
}

// buildTreeOrStored runs build, and once more when it reports
// treestorage.ErrTreeExists. BuildTree fetches a tree missing from
// storage from a peer, and the sync job's storage fetcher
// (anysyncx.storageFetcher) stores trees outside the object cache's
// per-id load lock: when it stores this tree while the request is out,
// any-sync refuses the peer's answer with ErrTreeExists instead of
// opening the stored copy. The tree is in storage by then, so the second
// build takes the local path, which never reports ErrTreeExists; one
// retry is enough, and any other error is returned as is.
func buildTreeOrStored(build func() (objecttree.ObjectTree, error)) (objecttree.ObjectTree, error) {
	tree, err := build()
	if errors.Is(err, treestorage.ErrTreeExists) {
		tree, err = build()
	}
	return tree, err
}

// treeOpenError wraps a failure to open an object's tree, joining
// space.ErrObjectNotFound when the tree is unknown here or already
// deleted — the two ways an object is not addressable on this device.
// Both tree-open routes go through it: BuildTree reports a missing or
// deleted tree, and PutTree reports a deleted one (it checks the
// deleted status before creating storage).
//
// Consumers match that one sentinel at the API boundary instead of
// any-sync's storage errors; the underlying error stays in the chain,
// so callers branching on treestorage.ErrUnknownTreeId still match.
func treeOpenError(op, objectId string, err error) error {
	if errors.Is(err, treestorage.ErrUnknownTreeId) || errors.Is(err, spacestorage.ErrTreeStorageAlreadyDeleted) {
		return fmt.Errorf("spaceobjects: %s %s: %w: %w", op, objectId, space.ErrObjectNotFound, err)
	}
	return fmt.Errorf("spaceobjects: %s %s: %w", op, objectId, err)
}

// deferIfSyncTree flips the SyncTree into deferred-updater mode (see
// openTree's docstring for the rationale). No-op when the returned
// objecttree implementation isn't a SyncTree (defensive — every
// production path returns a SyncTree, but tests may stub).
func deferIfSyncTree(tree objecttree.ObjectTree) {
	type deferredSetter interface {
		SetDeferredUpdater(deferred bool)
	}
	if d, ok := tree.(deferredSetter); ok {
		d.SetDeferredUpdater(true)
	}
}

// objectsDatasetSchema is the per-space `objects` (properties) dataset
// schema: Dynamic (user props are `{typeId}.{propId}`, allowed as
// synced) with the derived row-root fields (id/author/spaceId/
// createdAt/modifiedAt/modifiedBy) declared handler-only.
//
// Only TOP-LEVEL field heads can be declared, and the synced `any`
// values (name/description/icon/types/tags) are not heads — they live
// under the dynamic `any` namespace, described by the `any` type's
// properties (Types().Properties), so declaring them here would
// advertise a root path nothing accepts. Per-PROPERTY scope
// (synced/account/local on a user propId) is enforced by
// SystemPropertiesHandler against the type Registry — the dataset
// schema can't see second path segments.
func objectsDatasetSchema() schema.Dataset {
	fields := make([]schema.Field, 0, len(anytype.Properties))
	for _, p := range anytype.Properties {
		if p.Scope != schema.ScopeDerived || p.Id == anytype.FieldCollections {
			continue
		}
		fields = append(fields, schema.Field{
			Id: p.Id, Name: p.Name, Schema: schema.Leaf(p.Kind), Scope: p.Scope,
			Description: p.Description, XFormat: types.CloneXFormat(p.XFormat),
		})
	}
	return schema.Dataset{Fields: fields, Dynamic: true}
}

// newController builds the per-object Controller, wiring the shared `objects` and keyed collections.
func (s *Store) newController(ctx context.Context, objectId string) (*crdt.Controller, error) {
	regs, sharedNames, err := s.buildRegsFor(objectId)
	if err != nil {
		return nil, err
	}
	// Open the history index eagerly, outside any apply tx, so the
	// apply hook only ever reads the atomic pointer (see HistoryIndex
	// for why opening in-tx is unsafe). A failure here is tolerated —
	// the hook defers to the stale/backfill path and the next open
	// retries.
	if !s.disableHistory {
		if _, ixErr := s.HistoryIndex(ctx); ixErr != nil {
			storeLog.Warn("history index open failed; deferring to backfill", zap.Error(ixErr))
		}
	}
	shared := crdt.SharedCollections{}
	for _, name := range sharedNames {
		coll, cerr := s.SharedObjects(ctx)
		if cerr != nil {
			return nil, cerr
		}
		shared[name] = coll
	}
	for _, name := range crdt.KeyedNames(regs) {
		coll, cerr := s.keyedCollection(ctx, name)
		if cerr != nil {
			return nil, cerr
		}
		shared[name] = coll
	}
	ctrl, err := crdt.NewControllerWithShared(ctx, objectId, s.db, shared, regs...)
	if err != nil {
		return nil, err
	}
	ctrl.SetSpaceId(s.spaceId)
	ctrl.SetUpgradeHook(s.onObjectUpgradeMark)
	ctrl.SetApplySeqAllocator(s.applySeqs)
	ctrl.SetApplyHook(s.composedApplyHook(ctrl))
	if s.engine != nil {
		ctrl.SetPostDocFilter(s.engine.MayMatch)
	}
	return ctrl, nil
}

// buildRegs returns the handler registrations every controller in this
// store runs, plus the dataset names that project into a per-space
// shared collection (row id = ObjectId). Shared collections are NOT
// opened here — the live path opens the space one (SharedObjects), the
// history replay path opens scratch ones (docs/version-history.md §4.1).
func (s *Store) buildRegs() (regs []crdt.HandlerReg, shared []string, err error) {
	return s.buildRegsFor("")
}

func (s *Store) buildRegsFor(objectId string) (regs []crdt.HandlerReg, shared []string, err error) {
	objH := s.objectsHandler(objectId)
	regs = []crdt.HandlerReg{
		// DynamicScopeByKey: undeclared heads (`any`, typeIds) carry
		// per-PROPERTY scopes resolved from the type registry — the
		// handler enforces them on the DAG route, Properties.Set on
		// the local/account routes. Declared derived heads (author /
		// createdAt / spaceId) stay controller-enforced. Module
		// namespaces are granted off the catalog's owner sets.
		{
			Name:              properties.Dataset,
			Handler:           objH,
			Schema:            objectsDatasetSchema(),
			DynamicScopeByKey: true,
			Version:           properties.LocalVersion,
			FormatVersion:     properties.FormatVersion,
			NormalizeChange:   properties.NormalizeChange,
			FinalizeRecord:    objH.FinalizeRecord,
		},
		// `properties` defs + `shortIds` carry content-addressed / dynamic
		// keyspaces — declared Dynamic (synced).
		{Name: typetype.DatasetPropertyDefs, Handler: typetype.PropertyHandler{}, Schema: schema.Dataset{Dynamic: true}, Version: typetype.PropertyHandlerLocalVersion},
		// The `_ver.id` index serves LatestShortId and WriteShortIds.
		{Name: typetype.ShortIdsDataset, Handler: crdt.DefaultHandler{}, Schema: schema.Dataset{Dynamic: true}, Indexes: []anystore.IndexInfo{{Name: "idx__ver_id", Fields: []string{"_ver.id"}}}},
		// `datasets` — runtime dataset definitions on type objects
		// (docs/user-datasets.md). Dynamic keyspace; the handler pins the
		// schema-bearing fields and projects shortId rows so the
		// DataVersion gate covers dataset-def state too.
		{Name: typetype.DatasetDefs, Handler: typetype.DatasetDefsHandler{}, Schema: schema.Dataset{Dynamic: true}, Version: typetype.DatasetDefsLocalVersion},
		// `payloads` — the node-readable per-file index. Registered on
		// every controller (uniform handler set), but only payloads
		// objects (plaintext class, see plaintextSpecs) ever write it:
		// LocalWrite on a regular object could technically carry it,
		// which is harmless (encrypted change, empty collection) and
		// fenced off at the public Modify API anyway.
		{Name: payloads.Dataset, Handler: payloads.Handler{}, Schema: payloads.Schema()},
		// `bundles` — the per-space installed-bundles registry.
		// Registered on every controller (uniform handler set); only the
		// spaceIndex object carries rows by convention — the typed
		// Bundles API always targets it.
		{Name: spaceindex.BundlesDataset, Handler: spaceindex.BundlesHandler{}, Schema: spaceindex.BundlesSchema()},
		// `identityKeys` — the one-to-one participants' metadata symkey
		// exchange. Same footing as bundles: registered everywhere, rows
		// only on a 1-1's spaceIndex object; the handler admits a row
		// only from the identity it is keyed by.
		{Name: spaceindex.IdentityKeysDataset, Handler: spaceindex.IdentityKeysHandler{}, Schema: spaceindex.IdentityKeysSchema()},
	}
	// Per-store system datasets: same footing as payloads/bundles.
	regs = append(regs, s.systemRegs...)
	for _, t := range s.extTypes {
		for _, d := range t.Datasets {
			h := d.Handler
			if h == nil {
				// Declared-schema dataset with no bespoke behavior: the
				// generic schema handler enforces the declaration.
				// Memoized at store open (SchemaHandler is read-only
				// after construction — sharing across controllers and
				// history scratch replays is safe).
				if h = s.staticSchemaHandlers[d.Name]; h == nil {
					sh, err := crdt.NewSchemaHandler(datasetSchema(d))
					if err != nil {
						return nil, nil, fmt.Errorf("spaceobjects: dataset %q: %w", d.Name, err)
					}
					h = sh
				}
			}
			version := crdt.NormalizedVersion(d.HandlerVersion)
			if d.Handler == nil {
				// Declared-schema dataset: the SDK owns the apply logic,
				// so its version participates too. Encoded as a pair
				// rather than summed — a sum lets a consumer bump cancel
				// an SDK bump and suppress the rebuild both asked for.
				version = crdt.ComposeVersion(crdt.SchemaHandlerVersion, version)
			}
			regs = append(regs, crdt.HandlerReg{
				Name: d.Name, Handler: h, Indexes: d.Indexes, Schema: datasetSchema(d),
				Version:               version,
				FormatVersion:         d.FormatVersion,
				NormalizeChange:       d.NormalizeChange,
				FinalizeRecord:        d.FinalizeRecord,
				ReadTracking:          d.ReadTracking,
				SkipHistory:           d.SkipHistory,
				DisableFilteredReplay: d.DisableFilteredReplay,
			})
		}
	}
	// Module canonical collections and the namespaced instances
	// registered types declare statically: on every controller, built
	// once at store open.
	regs = append(regs, s.canonicalRegs...)
	regs = append(regs, s.staticInstanceRegs...)
	// Namespaced runtime datasets: one pre-built reg per catalog entry
	// (the generic schema handler for records, a module instance
	// otherwise). One atomic snapshot load — no storage reads or
	// declaration compiles on the controller-construction path.
	snap := s.catalog.snapshot()
	for _, name := range sortedCatalogNames(snap) {
		if reg, ok := snap.regs[name]; ok {
			regs = append(regs, reg)
		}
	}
	return regs, []string{properties.Dataset}, nil
}

// HistoryReplayRegs returns a fresh handler-reg set plus the shared
// dataset names for a history scratch replay (history.ViewParams).
// Fresh per call: handlers like properties.New hold registry pointers
// and must not be shared with live controllers' mutable state.
func (s *Store) HistoryReplayRegs() (regs []crdt.HandlerReg, shared []string, err error) {
	return s.buildRegs()
}

// ErrHistoryUnavailable — this store has no history index
// (DisableHistory: the tech space carries internal bookkeeping only,
// no history surface).
var ErrHistoryUnavailable = errors.New("spaceobjects: history index unavailable for this store")

// HistoryIndex returns the per-space version-history index, opening it
// on first use. The skip list is derived from the registered datasets'
// SkipHistory flags. Open failures are returned but NOT cached — the
// next call retries. Every successful call also flushes pending stale
// marks and deferred history purges recorded while the index was
// unavailable.
//
// Never call this from inside an apply WriteTx (the collection DDL
// would nest in — and be reverted with — the apply tx while the opened
// handles survive in memory); the apply hook reads the atomic pointer
// instead and defers indexing via historyPendingStale until an
// out-of-tx caller (newController, a history query) has opened it.
func (s *Store) HistoryIndex(ctx context.Context) (*history.Index, error) {
	if s.disableHistory {
		return nil, ErrHistoryUnavailable
	}
	ix := s.historyIx.Load()
	if ix == nil {
		s.historyMu.Lock()
		if ix = s.historyIx.Load(); ix == nil {
			regs, _, err := s.buildRegs()
			if err != nil {
				s.historyMu.Unlock()
				return nil, err
			}
			var skip []string
			for _, reg := range regs {
				if reg.SkipHistory {
					skip = append(skip, reg.Name)
				}
			}
			ix, err = history.OpenIndex(ctx, s.db, s.spaceId, skip)
			if err != nil {
				s.historyMu.Unlock()
				return nil, err
			}
			s.historyIx.Store(ix)
		}
		s.historyMu.Unlock()
	}
	s.flushPendingStale(ctx, ix)
	s.flushPendingPurge(ctx, ix)
	return ix, nil
}

// flushPendingStale marks every deferred object stale so the lazy
// backfill repairs rows the warm path could not write. Entries that
// fail to mark stay queued for the next flush.
func (s *Store) flushPendingStale(ctx context.Context, ix *history.Index) {
	s.historyPendingStale.Range(func(key, _ any) bool {
		objectId := key.(string)
		if err := ix.MarkStale(ctx, objectId); err != nil {
			storeLog.Warn("history: pending stale mark failed",
				zap.String("objectId", objectId), zap.Error(err))
			return true
		}
		s.historyPendingStale.Delete(objectId)
		return true
	})
}

// purgeHistoryRows removes a deleted object's space-level history rows
// (trace rows, _history_meta), queueing a retry when the index is
// unavailable or the purge fails. A queued purge supersedes any queued
// stale mark — a deleted object must not be re-marked for backfill.
func (s *Store) purgeHistoryRows(ctx context.Context, objectId string) {
	if s.disableHistory {
		return
	}
	s.historyPendingStale.Delete(objectId)
	ix := s.historyIx.Load()
	if ix == nil {
		s.historyPendingPurge.Store(objectId, struct{}{})
		return
	}
	if err := ix.PurgeObject(ctx, objectId); err != nil {
		storeLog.Warn("purge: history index cleanup", zap.String("treeId", objectId), zap.Error(err))
		s.historyPendingPurge.Store(objectId, struct{}{})
		return
	}
	s.historyPendingPurge.Delete(objectId)
}

// flushPendingPurge retries deferred history purges. Runs AFTER
// flushPendingStale so a pending purge also removes any meta row a
// stale flush just (re)wrote for the same object. Entries that fail
// stay queued.
func (s *Store) flushPendingPurge(ctx context.Context, ix *history.Index) {
	s.historyPendingPurge.Range(func(key, _ any) bool {
		objectId := key.(string)
		if err := ix.PurgeObject(ctx, objectId); err != nil {
			storeLog.Warn("history: pending purge failed",
				zap.String("objectId", objectId), zap.Error(err))
			return true
		}
		s.historyPendingPurge.Delete(objectId)
		return true
	})
}

// composedApplyHook chains the read-tracking hook and the history-index
// hook. Nil when both are disabled so untracked spaces keep paying a
// single nil check per apply.
func (s *Store) composedApplyHook(ctrl *crdt.Controller) crdt.ApplyHook {
	read := s.readApplyHook(ctrl)
	hist := s.historyApplyHook()
	switch {
	case read == nil && hist == nil:
		return nil
	case hist == nil:
		return read
	case read == nil:
		return hist
	}
	return func(txCtx context.Context, ch *crdt.Change, recordIds []string, res *crdt.ApplyResult) error {
		if err := read(txCtx, ch, recordIds, res); err != nil {
			return err
		}
		return hist(txCtx, ch, recordIds, res)
	}
}

// historyApplyHook writes warm-path history-index rows in the apply tx
// (docs/version-history.md §4.4). Nil under DisableHistory (tech space): its objects
// are internal bookkeeping with no history surface, and indexing them
// would grow a permanent index nobody can query. Objects mid-cold-
// restore are skipped — they're marked stale and lazily backfilled
// instead. Index failures never fail the apply (history is best-effort
// metadata; a genuine storage fault surfaces through the apply tx
// itself) but they DO mark the object stale so the lazy backfill
// closes the gap instead of it becoming permanent.
func (s *Store) historyApplyHook() crdt.ApplyHook {
	if s.disableHistory {
		return nil
	}
	return func(txCtx context.Context, ch *crdt.Change, recordIds []string, _ *crdt.ApplyResult) error {
		if ch.ChangeId == "" || !ch.IsSynced() {
			return nil
		}
		if s.hasLoadFlag(ch.ObjectId, loadFlagSkipHistory) {
			if !s.hasLoadFlag(ch.ObjectId, loadFlagMarkedStale) {
				if v, ok := s.loads.Load(ch.ObjectId); ok {
					v.(*loadState).clearFlags(loadFlagStaleInTx)
				}
				if ix := s.historyIx.Load(); ix != nil {
					if mErr := ix.MarkStale(txCtx, ch.ObjectId); mErr != nil {
						s.historyPendingStale.Store(ch.ObjectId, struct{}{})
					} else if v, ok := s.loads.Load(ch.ObjectId); ok {
						v.(*loadState).addFlags(loadFlagStaleInTx)
					}
				} else {
					s.historyPendingStale.Store(ch.ObjectId, struct{}{})
				}
			}
			return nil
		}
		// Atomic read only — never open the index from inside the
		// apply tx (see HistoryIndex). Not open yet: defer to the
		// stale/backfill path.
		ix := s.historyIx.Load()
		if ix == nil {
			s.historyPendingStale.Store(ch.ObjectId, struct{}{})
			return nil
		}
		if err := ix.IndexChange(txCtx, ch, recordIds); err != nil {
			storeLog.Warn("history index row failed; marking object stale",
				zap.String("changeId", ch.ChangeId), zap.Error(err))
			// In-tx mark: atomic with the apply. If the tx is already
			// poisoned this fails too — queue for the next flush (a
			// poisoned tx also rolls back the apply, which re-replays
			// and re-indexes the change anyway).
			if mErr := ix.MarkStale(txCtx, ch.ObjectId); mErr != nil {
				s.historyPendingStale.Store(ch.ObjectId, struct{}{})
			}
		}
		return nil
	}
}

// nameInFeed gives objectId a fresh apply seq without touching its rows,
// so the change feed names it again. Best-effort: a failure is logged.
func (s *Store) nameInFeed(ctx context.Context, objectId string, ctrl *crdt.Controller) {
	if s.applySeqs == nil || s.db == nil {
		return
	}
	seq, err := s.bumpApplySeq(ctx, objectId)
	if err != nil {
		storeLog.Warn("feed entry of a replayed object", zap.String("objectId", objectId), zap.Error(err))
		return
	}
	ctrl.RaiseMaxApplySeq(seq)
	if s.changeSubs.HasSubscribers() {
		s.changeSubs.Dispatch(ObjectChange{ObjectId: objectId, ApplySeq: seq})
	}
}

func (s *Store) bumpApplySeq(ctx context.Context, objectId string) (seq uint64, err error) {
	metaColl, err := s.metaCollection(ctx)
	if err != nil {
		return 0, err
	}
	// The seed opens a write tx of its own.
	if err = s.applySeqs.Seed(ctx); err != nil {
		return 0, err
	}
	tx, err := s.db.WriteTx(ctx)
	if err != nil {
		return 0, err
	}
	if seq, err = s.applySeqs.Next(tx.Context()); err == nil {
		err = crdt.BumpMetaApplySeq(tx.Context(), metaColl, crdt.ApplySeqBump{
			ObjectId: objectId,
			SpaceId:  s.spaceId,
			ApplySeq: seq,
		})
	}
	if err != nil {
		_ = tx.Rollback()
		return 0, err
	}
	return seq, tx.Commit()
}
