package spaceimpl

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/object/acl/syncacl"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/treechangeproto"
	"github.com/anyproto/any-sync/commonspace/object/tree/treestorage"
	"github.com/anyproto/any-sync/util/crypto"
	"go.uber.org/zap"

	"github.com/anyproto/any-sync-sdk/internal/anysyncx"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/spaceobjects"
	"github.com/anyproto/any-sync-sdk/internal/types"
	"github.com/anyproto/any-sync-sdk/internal/types/spaceindex"
	"github.com/anyproto/any-sync-sdk/space"
)

// spaceAttachment is the SDK's part of one loaded space: its Store and
// the watchers over it. The space cache's load builds it over the
// initialised commonspace (Service.Attach), starts it before the space
// is published and closes it after the commonspace. Its parts hold the
// commonspace and the Store directly and never get the space from the
// App: that would wait on the load or the close they run in.
type spaceAttachment struct {
	s  *Service
	id string
	cs commonspace.Space
	// store is the space's only Store, built at Attach.
	store *spaceobjects.Store
	// sp is the handle the attachment's own work goes through.
	sp *spaceImpl
	// indexId is the space's spaceIndex object id.
	indexId string
	// ctx ends when the space's runtime starts to close; set by Start.
	// The watchers and the background writes live under it.
	ctx context.Context
	// mux fans the ACL's single updater slot out to the watchers.
	mux *aclKickMux

	mu sync.Mutex
	// watchers are stopped at Close, last started first.
	watchers      []stopper
	aclMirror     *aclMirrorWatcher
	accountMirror *accountMirror
	members       *memberWatcher
	oneToOneKeys  *oneToOneKeysWatcher
	// seeding is the slot of the spaceIndex seed in flight, seedAgain
	// a seed asked for meanwhile.
	seeding, seedAgain bool
	// publishing is the slot of the identity-key publish in flight.
	publishing bool
	closed     bool
	// seeds counts the background writes started for this runtime.
	seeds sync.WaitGroup
}

// buildStore constructs the Store and installs its gates and hooks.
func (a *spaceAttachment) buildStore(ctx context.Context) error {
	s := a.s
	s.mu.Lock()
	dsVersions := s.datasetVersions
	s.mu.Unlock()
	var (
		selectiveTypes []string
		signKey        crypto.PrivKey
	)
	if s.app != nil {
		selectiveTypes = s.app.SelectiveTreeTypes()
		if keys := s.app.AccountKeys(); keys != nil {
			signKey = keys.SignKey
		}
	}
	st := spaceobjects.NewStore(spaceobjects.StoreConfig{
		Space:           a.cs,
		DB:              s.db,
		SignKey:         signKey,
		SpaceId:         a.id,
		Alloc:           object.NewVersionAllocator(""),
		ExtTypes:        s.extTypes,
		ExtCollections:  s.extCollections,
		Modules:         s.modules,
		SelectiveTypes:  selectiveTypes,
		Sweeper:         s.sweeper,
		DatasetVersions: dsVersions,
		OnTreeTerminal:  a.clearParkedTree,
	})
	a.store = st
	st.SetGapSet(s.gapSetFor(a.id))
	if s.tsp != nil {
		// Account-wide gate: once the tech space carries a CRDT version
		// above this SDK's, every synced write fails with
		// space.ErrCRDTVersionNewer (techspace.Service.WriteGate).
		st.SetGlobalGate(s.tsp.WriteGate)
		// Read-only gate on every user-authored synced write. Guest mode
		// is fixed for the runtime's lifetime (a key refresh closes it),
		// so it seeds once here; ACL role changes are maintained by the
		// ACL mirror (mirrorWriteGate).
		rec, ok, err := s.tsp.Lookup(ctx, a.id)
		if err != nil {
			_ = st.Close()
			return fmt.Errorf("spaceimpl: attach %s: read row: %w", a.id, err)
		}
		if ok && rec.GuestKey != "" {
			st.SetWriteGateErr(space.ErrReadOnlySpace)
		}
	}
	st.SetUpgradeHook(a.kickAclMirror)
	if err := st.InitUpgradeGate(context.Background()); err != nil {
		storeLog.Warn("init upgrade gate failed", zap.String("spaceId", a.id), zap.Error(err))
	}
	// A purged object's file leftovers (index entries, live file
	// queries) clear with it.
	st.SetPurgeHook(func(ctx context.Context, objectId string) {
		s.purgeFileLeftovers(ctx, a.id, st, objectId)
	})
	// The read-sync service is resolved per call: it is injected after
	// the first loads, and untracked spaces never ask.
	st.SetSeedHeadsProvider(func(ctx context.Context, objectId string) ([][]string, error) {
		rs := s.readSync()
		if rs == nil {
			return nil, nil
		}
		return rs.PublishedFrontiers(ctx, a.id, objectId)
	})
	// The one-off applySeq backfill runs before any apply or consumer
	// read: taken lazily inside the applySeqMeta sync.Once it
	// lock-order-inverts against any-store's write mutex. Best-effort: a
	// transient error is cached by the Once and resurfaces on the next
	// feed read.
	if err := st.EnsureApplySeq(context.Background()); err != nil {
		storeLog.Warn("eager applySeq seed failed", zap.String("spaceId", a.id), zap.Error(err))
	}
	// A definition rebuild cut by a restart finishes before anything
	// reads the definitions.
	st.ResumePendingDefinitions(ctx)
	return nil
}

// Start runs the Store's background work and the space's watchers:
// spaceIndex → tech row, account values → objects rows, ACL → tech
// row, and for a one-to-one space the peer's identity keys.
func (a *spaceAttachment) Start(ctx, life context.Context) error {
	a.ctx = life
	s := a.s
	// Converge a pending re-index, build declared indexes a previous
	// run missed, and drain rows parked for dependencies that landed.
	a.store.StartReindexSweep()
	a.store.StartIndexSync()
	a.store.NotifyDrainer(types.DataVersionPair{})
	// The spaceIndex is derived per-space metadata, not a user-visible
	// object: it stays out of the sync-status Pending count.
	if s.app != nil {
		if ss := s.app.SyncStatus(); ss != nil {
			ss.For(a.id).AddExcluded(a.indexId)
		}
	}
	if su, ok := a.cs.Acl().(syncacl.SyncAcl); ok {
		if s.app != nil {
			a.mux.add(&pubsubAclWatcher{spaceId: a.id, app: s.app})
			a.mux.add(keyRetryKick{a: a})
		}
		su.SetAclUpdater(a.mux)
	}
	if s.indexer != nil {
		a.watch(newSpaceIndexWatcher(ctx, a.store, s.indexer, a.id, a.indexId))
	}
	if s.tsp == nil {
		return nil
	}
	a.wireOneToOne(ctx)
	if m := newAccountMirror(ctx, a.store, s.tsp, a.id); m != nil {
		a.mu.Lock()
		a.accountMirror = m
		a.mu.Unlock()
		a.watch(m)
	}
	w := newAclMirrorWatcher(a)
	a.mu.Lock()
	a.aclMirror = w
	a.mu.Unlock()
	w.start()
	a.watch(w)
	a.mux.add(w)
	// The primed mirror pass may have read ACL state before the mux
	// subscription: an ACL record applied in between produced no kick.
	w.kick()
	return nil
}

// watch records a started watcher for Close; a watcher that arrives
// after Close is stopped at once.
func (a *spaceAttachment) watch(w stopper) bool {
	a.mu.Lock()
	if !a.closed {
		a.watchers = append(a.watchers, w)
		a.mu.Unlock()
		return true
	}
	a.mu.Unlock()
	w.stop()
	return false
}

// wireOneToOne starts the identity-key watcher of a one-to-one space,
// once. An activation calls it again: the space may have loaded before
// its row said what it is.
func (a *spaceAttachment) wireOneToOne(ctx context.Context) {
	a.mu.Lock()
	wired := a.oneToOneKeys != nil || a.closed
	a.mu.Unlock()
	if wired || !a.s.isOneToOne(ctx, a.id) {
		return
	}
	w := newOneToOneKeysWatcher(a.ctx, a.s, a.store, a.id, a.indexId)
	a.mu.Lock()
	if a.oneToOneKeys != nil || a.closed {
		a.mu.Unlock()
		w.stop()
		return
	}
	a.oneToOneKeys = w
	a.watchers = append(a.watchers, w)
	a.mu.Unlock()
}

// memberWatcher returns the space's members watcher, starting it for
// api on first use. nil when it cannot start or the runtime closed.
func (a *spaceAttachment) memberWatcher(api *membersAPI) *memberWatcher {
	a.mu.Lock()
	if w := a.members; w != nil || a.closed {
		a.mu.Unlock()
		return w
	}
	a.mu.Unlock()
	// Built outside the lock: the constructor opens the collection and
	// seeds it from the ACL.
	w, err := newMemberWatcher(a.ctx, api, a)
	if err != nil {
		return nil
	}
	a.mu.Lock()
	if cur := a.members; cur != nil || a.closed {
		a.mu.Unlock()
		w.stop()
		a.mux.remove(w)
		return cur
	}
	a.members = w
	a.watchers = append(a.watchers, w)
	a.mu.Unlock()
	return w
}

func (a *spaceAttachment) kickAclMirror() {
	a.mu.Lock()
	w := a.aclMirror
	a.mu.Unlock()
	if w != nil {
		w.resetAndKick()
	}
}

// goSeed runs the lazy seed of the spaceIndex and the identity-key
// publish in the background, under the runtime's lifetime. Only the
// owner can write the initial spaceIndex properties; others skip.
func (a *spaceAttachment) goSeed() {
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return
	}
	a.seeds.Add(1)
	a.mu.Unlock()
	go func() {
		defer a.seeds.Done()
		for run := a.beginSeed(); run; run = a.endSeed() {
			a.sp.maybeLazySeedSpaceIndex(a.ctx)
		}
		a.sp.publishOneToOneKey(a.ctx)
	}()
}

// beginSeed claims the spaceIndex seed slot. While a seed is in flight
// it returns false and asks that one to run again: each Get starts a
// seed, and each seed runs sync rounds.
func (a *spaceAttachment) beginSeed() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.seedAgain = a.seeding
	if a.seeding {
		return false
	}
	a.seeding = true
	return true
}

// endSeed frees the slot, or keeps it and returns true when a seed was
// asked for meanwhile.
func (a *spaceAttachment) endSeed() (again bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	again, a.seedAgain = a.seedAgain, false
	a.seeding = again
	return again
}

// beginPublish claims the identity-key publish slot; false when a
// publish is in flight.
func (a *spaceAttachment) beginPublish() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.publishing {
		return false
	}
	a.publishing = true
	return true
}

func (a *spaceAttachment) endPublish() {
	a.mu.Lock()
	a.publishing = false
	a.mu.Unlock()
}

// Close joins the watchers and the background writes, closes the Store
// and, on SDK close, saves the catch-up watermark. The commonspace is
// closed. A close that is not drained can have a gated call inside the
// Store and saves no watermark: the boot replay covers what that call
// stored.
func (a *spaceAttachment) Close(drained bool) error {
	a.mu.Lock()
	a.closed = true
	watchers := a.watchers
	a.watchers = nil
	a.mu.Unlock()
	for _, w := range slices.Backward(watchers) {
		w.stop()
	}
	a.seeds.Wait()
	err := a.store.Close()
	if drained {
		a.s.saveWatermark(a)
	}
	a.s.pruneGapSet(a.id)
	return err
}

// GetTree returns the tree of the listener-bound object, so inbound
// changes flow into its controller.
func (a *spaceAttachment) GetTree(ctx context.Context, treeId string) (objecttree.ObjectTree, error) {
	obj, err := a.store.Get(ctx, treeId)
	if err != nil {
		return nil, err
	}
	tree := obj.Tree()
	if tree == nil {
		return nil, fmt.Errorf("spaceimpl: tree %s/%s has no bound any-sync tree", a.id, treeId)
	}
	return tree, nil
}

func (a *spaceAttachment) HasTree(ctx context.Context, treeId string) (bool, error) {
	return a.store.HasTree(ctx, treeId)
}

func (a *spaceAttachment) PutTree(ctx context.Context, payload treestorage.TreeStorageCreatePayload) error {
	_, err := a.store.PutTreeFromPayload(ctx, payload)
	return err
}

// MarkTreeDeleted reflects a deletion the settings tree announced in
// the materialized state and drops the cached object.
func (a *spaceAttachment) MarkTreeDeleted(ctx context.Context, treeId string) error {
	return a.store.MarkTreeDeleted(ctx, treeId)
}

// DeleteTree marks the tree storage deleted and drops the cached object.
func (a *spaceAttachment) DeleteTree(ctx context.Context, treeId string) error {
	return a.store.DeleteTree(ctx, treeId)
}

// ShouldPullTree is the selective-sync pull decision: the Store
// classifies by the root's change type and, when it declines, refreshes
// the tree's heads-only stub so the sync diff converges.
func (a *spaceAttachment) ShouldPullTree(ctx context.Context, treeId string, root *treechangeproto.RawTreeChangeWithId, heads []string) bool {
	return a.store.ShouldPullTree(ctx, treeId, root, heads)
}

// PullFirst lists the trees a sync round handles before the rest: the
// spaceIndex, so the space name reaches a joiner before the rest of
// the space, and then the definitions this device already knows of —
//
//   - the bundle roots the spaceIndex lists, the register and every
//     root claimed: a bundle that declares a type or a collection does
//     it on its root, whose changeType is a plain object's, so
//     PullFirstTypes cannot find it;
//   - the type and collection objects that are local: a device that
//     holds the space pushes its trees to a peer that lacks them, and
//     this puts the definitions at the front of that push. A joiner
//     has none of them yet and finds them among the trees it fetches
//     (PullFirstTypes).
//
// Reads rows only, from collections that exist.
func (a *spaceAttachment) PullFirst(ctx context.Context) []string {
	ids := []string{a.indexId}
	if a.s.db == nil {
		return ids
	}
	ids = append(ids, a.s.rowStrings(ctx, a.indexId+"_"+spaceindex.BundlesDataset, nil, bundleRowRoots)...)
	objects := a.id + "_" + spaceobjects.SpaceObjectsCollection
	ids = append(ids, a.s.rowStrings(ctx, objects, spaceobjects.LiveTypeRowsFilter, rowId)...)
	ids = append(ids, a.s.rowStrings(ctx, objects, spaceobjects.LiveCollectionRowsFilter, rowId)...)
	return ids
}

// clearParkedTree unparks a tree the Store will never materialize.
func (a *spaceAttachment) clearParkedTree(treeId string) {
	if a.s.app != nil {
		a.s.app.ClearParkedTree(a.id, treeId)
	}
}

// PullFirstTypes lists the root changeTypes the sync job materializes
// ahead of the other trees it fetched: types and collections, so the
// objects that follow apply at once instead of parking until their
// definition arrives. None under selective sync, whose fetch path
// classifies every tree on its own.
func (a *spaceAttachment) PullFirstTypes() []string {
	if a.s.app != nil && len(a.s.app.SelectiveTreeTypes()) > 0 {
		return nil
	}
	return pullFirstTypes
}

// ReleaseTree hands a tree the sync job materialized to the Store's
// release (Store.Release).
func (a *spaceAttachment) ReleaseTree(treeId string) { a.store.Release(treeId) }

// pullFirstTypes are the root changeTypes of definition objects: a
// type (typesAPI.Create) and a collection (collectionsAPI.Create).
var pullFirstTypes = []string{typeChangeType, collectionChangeType}

func rowId(row *anyenc.Value) []string { return []string{row.GetString("id")} }

// bundleRowRoots returns every root a bundle row names: the register
// and each root ever claimed. Which of them wins is the read path's
// decision (a claimed canonical root beats the register); naming them
// all needs none.
func bundleRowRoots(row *anyenc.Value) []string {
	out := []string{row.GetString(spaceindex.FieldBundleRootId)}
	for _, v := range row.GetArray(spaceindex.FieldBundleRoots) {
		if b, err := v.StringBytes(); err == nil {
			out = append(out, string(b))
		}
	}
	return out
}

// Attach builds the SDK's part of a space over its initialised
// commonspace: the tech store for the tech space, a Store with its
// gates and hooks for any other.
func (s *Service) Attach(ctx context.Context, sp commonspace.Space) (anysyncx.SpaceAttachment, error) {
	spaceId := sp.Id()
	if s.tsp != nil && spaceId == s.tsp.SpaceId() {
		return s.tsp.Attach(ctx, sp)
	}
	indexId, err := spaceIndexTreeId(spaceId)
	if err != nil {
		return nil, err
	}
	a := &spaceAttachment{s: s, id: spaceId, cs: sp, indexId: indexId, mux: &aclKickMux{}}
	if err := a.buildStore(ctx); err != nil {
		return nil, err
	}
	a.sp = newSpace(spaceId, s.app, s.tsp, a.store, s)
	return a, nil
}

// attached returns the attachment of spaceId's loaded space. nil while
// the space is absent, loading or closing: it never loads or waits.
func (s *Service) attached(spaceId string) *spaceAttachment {
	if s.app == nil {
		return nil
	}
	h, ok := s.app.PeekSpace(spaceId)
	if !ok {
		return nil
	}
	a, _ := h.Attachment().(*spaceAttachment)
	return a
}

// attachment loads spaceId when it is not loaded and returns its
// attachment.
func (s *Service) attachment(ctx context.Context, spaceId string) (*spaceAttachment, error) {
	if s.app == nil {
		return nil, errors.New("spaceimpl: no any-sync app")
	}
	h, err := s.app.GetSpace(ctx, spaceId)
	if err != nil {
		return nil, err
	}
	return attachmentOf(h)
}

// attachments snapshots the attachments of the loaded spaces.
func (s *Service) attachments() []*spaceAttachment {
	if s.app == nil {
		return nil
	}
	var out []*spaceAttachment
	for _, h := range s.app.LoadedSpaces() {
		if a, ok := h.Attachment().(*spaceAttachment); ok {
			out = append(out, a)
		}
	}
	return out
}

// rowStrings returns what pick takes from every live row of an existing
// collection that matches filter; nothing when the collection does not
// exist.
func (s *Service) rowStrings(ctx context.Context, collection string, filter any, pick func(row *anyenc.Value) []string) []string {
	coll, err := s.db.OpenCollection(ctx, collection)
	if err != nil {
		return nil
	}
	iter, err := coll.Find(filter).Iter(ctx)
	if err != nil {
		return nil
	}
	defer iter.Close()
	var out []string
	for iter.Next() {
		doc, err := iter.Doc()
		if err != nil {
			continue
		}
		v := doc.Value()
		if v == nil || v.Get(crdt.DeletedAtField) != nil {
			continue
		}
		for _, str := range pick(v) {
			if str != "" {
				out = append(out, str)
			}
		}
	}
	return out
}

// saveWatermark hands a closed space to the SDK's watermark saver
// while the SDK closes: the commonspace and the Store have stopped, so
// nothing stores or applies a tree past what the saver reads.
func (s *Service) saveWatermark(a *spaceAttachment) {
	s.mu.Lock()
	fn, closing := s.onWatermark, s.closing
	s.mu.Unlock()
	if fn == nil || !closing {
		return
	}
	fn(a.id, a.cs.Storage())
}

// attachmentOf returns the attachment of a space handle.
func attachmentOf(h anysyncx.SpaceHandle) (*spaceAttachment, error) {
	a, ok := h.Attachment().(*spaceAttachment)
	if !ok {
		return nil, fmt.Errorf("spaceimpl: space %q has no store", h.Id())
	}
	return a, nil
}
