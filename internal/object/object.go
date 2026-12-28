package object

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/anyproto/any-sync/app/logger"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/synctree"
	"github.com/anyproto/any-sync/commonspace/object/tree/synctree/updatelistener"
	"github.com/anyproto/any-sync/util/crypto"
	"go.uber.org/zap"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/space"
)

var log = logger.NewNamed("sdk.object")

// ErrTreeNotSet is retained for callers that historically distinguished
// "tree not yet bound" from other errors. The current constructor
// guarantees tree-on-construction, so this only surfaces if an Object
// is somehow zeroed out (defensive).
var ErrTreeNotSet = errors.New("object: tree not set")

// ErrClosed rejects writes on a closed (evicted) Object. Callers that
// resolved the Object before an eviction (e.g. the lazy schema-refresh
// Drop) retry with a fresh Store.Get.
var ErrClosed = errors.New("object: closed")

// ErrDeleted rejects writes on an Object whose tree is being deleted
// (see MarkDeleted). Wraps space.ErrObjectDeleted so API callers match
// the public sentinel.
var ErrDeleted = fmt.Errorf("object: %w", space.ErrObjectDeleted)

// GateVerdict describes how replay handles one inbound change at the schema gate; ParkInTx and BeforeApplyTx run inside the WriteTx, OnParked runs post-commit.
type GateVerdict struct {
	Park          bool
	Skip          bool
	ParkInTx      func(txCtx context.Context) error
	OnParked      func(ctx context.Context)
	BeforeApplyTx func(txCtx context.Context) error
}

// ApplyGate inspects an inbound change before replay applies it and returns a GateVerdict.
type ApplyGate func(ctx context.Context, ch *crdt.Change, rawPayload []byte) (GateVerdict, error)

// AfterApply fires after a successful ApplyChange — both the replay
// path and LocalWrite. Used by the space layer to drain parked
// changes whose missing shortIds may have just landed and to dispatch
// the change to subscribers.
//
// The Object firing the hook is passed in so the space layer can
// reach the Controller directly without going through a cache
// lookup. That matters because afterApply runs from inside the
// LoadFunc on a fresh joiner (synctree's afterBuild → Rebuild →
// replayLocked → applyDecodedLocked → afterApply); any cache.Pick
// on the same id would block on the load channel that hasn't
// closed yet, producing a self-recursive deadlock.
//
// res carries the per-record extras the apply path stamped beyond
// the input ops (handler-derived ops, _ver.id creation marker).
// Subscribers consume DerivedOps so a viewer can reconstruct a fresh
// record uniformly — no distinction between "user-supplied" and
// "auto" fields on the wire.
type AfterApply func(ctx context.Context, o *Object, ch *crdt.Change, res *crdt.ApplyResult)

// AfterReplay fires once after replayLocked finishes a batch of
// inbound/replayed changes of which at least one applied — every
// per-change AfterApply of the batch has run. The space layer flushes
// work it coalesced per batch (object-stamp events for live queries).
// Runs under the same tree lock as the applies.
type AfterReplay func(ctx context.Context, o *Object)

// PlaintextSpec declares a plaintext (node-readable) object class: an
// object whose tree changes are written UNencrypted at the any-sync
// level (ShouldBeEncrypted:false → ReadKeyId=="" on the wire), so a
// reader without the space read key — e.g. a filenode-v2 broker —
// can materialize them. Field-level secrecy inside such changes is
// the dataset layer's job (an SDK-sealed field, see internal/payloads).
//
// Datasets is the write allowlist. LocalWrite hard-errors on any other
// dataset (nothing leaks into the DAG); the inbound replay path
// tolerantly skips them (a peer can't smuggle rows into `objects`
// etc. through a plaintext tree).
type PlaintextSpec struct {
	Datasets map[string]struct{}
}

// Object binds one any-sync object tree to one crdt.Controller; all apply and write paths serialize under tree.Lock.
type Object struct {
	signKey       crypto.PrivKey
	account       string // of signKey
	codec         *Codec
	alloc         *VersionAllocator
	ctrl          *crdt.Controller
	gate          ApplyGate
	warmGate      func(ctx context.Context, ch *crdt.Change)
	catalogChange func(dataset string) bool
	afterApply    AfterApply
	afterReplay   AfterReplay
	// onGap reports every flip of applyGap to the store, which keeps
	// the set of gapped objects across evictions. Optional.
	onGap func(gap bool)
	// writeGate, when set, is consulted at the top of LocalWrite — the
	// sole entry for user-authored DAG changes. A non-nil error rejects
	// the write (read-only guest spaces). Local-set and inbound apply
	// paths are never gated.
	writeGate func() error
	// plaintextSpecs maps a tree-root ChangeType to its plaintext
	// class declaration. The root's ChangeType is immutable, signed,
	// and cleartext, so keyed and keyless readers resolve the same
	// class. Empty/nil map = every object is a regular encrypted one.
	plaintextSpecs map[string]PlaintextSpec
	// onClose is the store's per-object resource-release seam, fired
	// exactly once from the close path (after the closed flag is set)
	// — releases handles the controller doesn't own (the object's
	// `__history` collection). Optional.
	onClose func()

	// tree's own lock (synctree.Lock) is the single mutex guarding
	// all writes into the Controller: LocalWrite, replayLocked (via
	// Update/Rebuild/ColdRestore), and ApplyDecoded (drain path).
	// Don't add a separate Object-level mutex — sync.Mutex is non-
	// reentrant, so any path that's already under tree.Lock (the
	// synchandler-driven Update) must NOT try to re-lock.
	tree objecttree.ObjectTree

	// catchUpWait is the pause after the last failed CatchUp and
	// catchUpAt its end; both are zero without one since the gap
	// appeared. Guarded by tree.Lock.
	catchUpAt     time.Time
	spaceId       string
	snapshotBase  string
	catchUpWait   time.Duration
	batchApplySeq uint64
	// snapshotEvery is the number of loaded changes that makes the next
	// local write a snapshot, 0 while not picked. snapshotBase and
	// snapshotLen are the root and the length of the loaded tree at the
	// last one. Guarded by tree.Lock.
	snapshotEvery int64
	snapshotLen   int64

	accountScopedUpgrade bool
	closed               bool
	batchNotifyMore      bool
	pendingParentSync    bool
	// replaying is true while replayLocked iterates a batch. Read by
	// the AfterApply hook (same lock) to tell a bulk replay from a
	// single local write. See Replaying.
	replaying bool
	// applyGap is set when a change may be in the tree's storage above
	// the controller's watermark with its apply not committed: a local
	// write whose AddContent or post-AddContent apply failed, or a
	// replay that halted. While set, the next LocalWrite replays from
	// the watermark before it writes, so its own apply cannot move the
	// watermark past the unapplied change. Cleared by a replay that
	// runs to the end. Guarded by tree.Lock.
	applyGap bool
	// deleted is set by MarkDeleted under tree.Lock before the store
	// purges the object's projection. Every write entry point checks
	// it, so no apply can land between the purge and the eviction.
	deleted bool
}

// Config carries the dependencies object.New wires onto a new
// Object. Gate and AfterApply are optional (nil = disabled).
type Config struct {
	SpaceId       string
	SignKey       crypto.PrivKey
	Controller    *crdt.Controller
	Allocator     *VersionAllocator
	Gate          ApplyGate
	WarmGate      func(ctx context.Context, ch *crdt.Change)
	CatalogChange func(dataset string) bool
	AfterApply    AfterApply
	// AfterReplay runs once per replay batch after its applies (see
	// the AfterReplay type). Optional.
	AfterReplay AfterReplay
	// ApplyGap seeds Object.applyGap: true for an object the store
	// recorded a gap for before it was evicted, so the replay that
	// closes the gap reports it closed. Optional.
	ApplyGap bool
	// OnGap runs under the tree lock whenever the object's apply gap
	// appears (true) or closes (false); see Object.applyGap. Optional.
	OnGap func(gap bool)
	// WriteGate rejects user-authored DAG writes when it returns a
	// non-nil error (read-only guest spaces). Optional — nil means
	// writable.
	WriteGate func() error
	// PlaintextSpecs declares which tree-root ChangeTypes are plaintext
	// object classes and which datasets they may carry. Optional — nil
	// means every object writes encrypted changes.
	PlaintextSpecs map[string]PlaintextSpec
	// OnClose runs once when the Object is closed (eviction or cache
	// shutdown), after the controller's own collection handles are
	// released. The store hooks per-object resources the controller
	// doesn't own (the `__history` collection handle). Optional.
	OnClose func()
	// AccountScopedUpgrade omits SpaceId on per-object CRDTVersionNewerError (tech space).
	AccountScopedUpgrade bool
}

// TreeFunc constructs the any-sync ObjectTree for the new Object,
// receiving the Object (as its UpdateListener) as input. Called
// exactly once from inside object.New; the returned tree is wired
// into the Object before New returns. Typical implementations call
// TreeBuilder.PutTree (creation/derivation path) and/or
// TreeBuilder.BuildTree (existing-tree path) with the listener
// passed straight through.
type TreeFunc func(listener updatelistener.UpdateListener) (objecttree.ObjectTree, error)

// New constructs a fully-initialised Object with its any-sync tree
// bound. The TreeFunc closure runs with the partially-built Object
// as its update listener; the returned tree is wired in atomically
// before New returns, so the Object is never observable to callers
// without a tree.
//
// During TreeFunc execution any synctree listener callbacks
// (Update / Rebuild fired by BuildSyncTreeOrGetRemote's initial
// rebuild) see o.tree == nil — replayLocked handles that by
// stamping ObjectAuthor / Creator from the explicit tree arg it
// receives rather than from o.tree.
func New(cfg Config, treeFunc TreeFunc) (*Object, error) {
	if cfg.Controller == nil {
		return nil, errors.New("object: New: nil Controller")
	}
	if treeFunc == nil {
		return nil, errors.New("object: New: nil TreeFunc")
	}
	o := &Object{
		signKey:              cfg.SignKey,
		codec:                NewCodec(),
		alloc:                cfg.Allocator,
		ctrl:                 cfg.Controller,
		spaceId:              cfg.SpaceId,
		gate:                 cfg.Gate,
		warmGate:             cfg.WarmGate,
		catalogChange:        cfg.CatalogChange,
		afterApply:           cfg.AfterApply,
		afterReplay:          cfg.AfterReplay,
		applyGap:             cfg.ApplyGap,
		onGap:                cfg.OnGap,
		writeGate:            cfg.WriteGate,
		plaintextSpecs:       cfg.PlaintextSpecs,
		onClose:              cfg.OnClose,
		accountScopedUpgrade: cfg.AccountScopedUpgrade,
	}
	if o.signKey != nil {
		o.account = o.signKey.GetPublic().Account()
	}
	tree, err := treeFunc(o)
	if err != nil {
		return nil, err
	}
	if tree == nil {
		return nil, errors.New("object: New: TreeFunc returned nil tree")
	}
	o.tree = tree
	return o, nil
}

// Close detaches the tree listener, marks the Object closed, and
// closes the underlying tree. Blocks on tree.Lock — that's the same
// lock LocalWrite, the synchandler-driven Update, and the drain path
// all serialize on, so waiting here is the natural "let in-flight
// applies finish" barrier. Idempotent — second call is a no-op.
// The object cache calls this on removal and on shutdown.
//
// The listener is replaced before the tree closes so any Update /
// Rebuild that races the close (any-sync's tree may still hold this
// *Object in memory via SyncAll iteration past eviction) marks the
// gap instead of driving a stale apply against a freshly-loaded peer
// Object.
//
// tree.Close drives any-sync's OnClose hook
// (objecttreebuilder.onClose → syncService.CloseReceiveQueue), which
// reaps the per-object multiqueue receive-queue goroutine. Without
// it that goroutine leaks for the process lifetime — eviction alone
// never reaches the synctree. tree.Close re-acquires tree.Lock
// internally, so it must run after the Unlock; the closed flag set
// under the lock guarantees exactly one caller reaches it.
//
// The close path also releases the controller's per-object collection
// handles (and fires cfg.OnClose for store-owned extras) — each open
// any-store handle pins planner sketches and caches, so a TTL-evicted
// object must not keep its `<objectId>_<dataset>` handles pinned for
// the process lifetime. Safe here: applies serialize on tree.Lock and
// check o.closed, so once the flag is set under the lock no apply can
// touch the controller's collections; unlocked readers re-open by
// name (see Controller.CloseOwnedCollections).
func (o *Object) Close() error {
	if o.tree == nil {
		if !o.closed {
			o.closed = true
			o.releaseResources()
		}
		return nil
	}
	o.tree.Lock()
	if o.closed {
		o.tree.Unlock()
		return nil
	}
	o.detachListenerLocked()
	o.closed = true
	o.tree.Unlock()
	o.releaseResources()
	return o.tree.Close()
}

// IsIdleForDrain reports under tree.Lock whether o is open, non-deleted, and not mid-rebuild.
func (o *Object) IsIdleForDrain() bool {
	if o == nil || o.tree == nil {
		return false
	}
	o.tree.Lock()
	defer o.tree.Unlock()
	return !o.closed && !o.deleted && o.ctrl.ReplayReady() && !o.ctrl.ReindexPending()
}

// LocalSetFn applies a device-local change while tree.Lock is already held by IfIdleForDrainWithLocalSet.
type LocalSetFn func(ctx context.Context, ch crdt.Change) (WriteResult, error)

// IfIdleForDrain runs fn while holding tree.Lock when o is open, non-deleted, and not mid-rebuild.
func (o *Object) IfIdleForDrain(fn func() error) (bool, error) {
	return o.IfIdleForDrainWithLocalSet(func(LocalSetFn) error {
		return fn()
	})
}

// IfIdleForDrainWithLocalSet runs fn under tree.Lock when o is idle, providing a lock-reusing LocalSet callback for deferred leaf restoration.
func (o *Object) IfIdleForDrainWithLocalSet(fn func(localSet LocalSetFn) error) (bool, error) {
	if o == nil || o.tree == nil {
		return false, nil
	}
	o.tree.Lock()
	defer o.tree.Unlock()
	if o.closed || o.deleted || !o.ctrl.ReplayReady() || o.ctrl.ReindexPending() {
		return false, nil
	}
	return true, fn(func(ctx context.Context, ch crdt.Change) (WriteResult, error) {
		return o.localSetLocked(ctx, ch, true)
	})
}

// HasApplyGap reports under tree.Lock whether o currently has an unapplied-change gap.
func (o *Object) HasApplyGap() bool {
	if o == nil || o.tree == nil {
		return false
	}
	o.tree.Lock()
	defer o.tree.Unlock()
	return o.applyGap
}

// TryClose is Close for the cache's GC: it returns false when a handler
// holds the tree lock, and the cache tries again on its next tick.
func (o *Object) TryClose(_ time.Duration) (bool, error) {
	if o.tree == nil {
		if !o.closed {
			if o.ctrl != nil && o.ctrl.ReindexPending() {
				return false, nil
			}
			o.closed = true
			o.releaseResources()
		}
		return true, nil
	}
	if !o.tree.TryLock() {
		return false, nil
	}
	if o.closed {
		o.tree.Unlock()
		return true, nil
	}
	if o.ctrl != nil && o.ctrl.ReindexPending() {
		o.tree.Unlock()
		return false, nil
	}
	o.detachListenerLocked()
	o.closed = true
	o.tree.Unlock()
	o.releaseResources()
	return true, o.tree.Close()
}

// RetireForRebuild runs prepare under tree.Lock, then closes and detaches this Object so no further writes can land before eviction.
func (o *Object) RetireForRebuild(prepare func() error) error {
	if o.tree == nil {
		return ErrTreeNotSet
	}
	o.tree.Lock()
	if o.closed {
		o.tree.Unlock()
		return ErrClosed
	}
	if o.deleted {
		o.tree.Unlock()
		return ErrDeleted
	}
	if err := prepare(); err != nil {
		o.tree.Unlock()
		return err
	}
	o.detachListenerLocked()
	o.closed = true
	o.tree.Unlock()
	o.releaseResources()
	return o.tree.Close()
}

// MarkDeleted flags the Object as deleted. Taken under tree.Lock, so
// an in-flight apply (inbound replay, drain, local write) finishes
// first and none can start after: every write entry point returns
// ErrDeleted (replay callbacks no-op) once the flag is set. The store
// calls it before purging the object's projection, so a parked change
// drained between the purge and the cache eviction cannot resurrect
// rows. Idempotent.
func (o *Object) MarkDeleted() {
	if o.tree == nil {
		o.deleted = true
		return
	}
	o.tree.Lock()
	o.deleted = true
	o.tree.Unlock()
}

// releaseResources drops the per-object any-store state the Object's
// residency pins: the controller's cached `<objectId>_<dataset>`
// collection handles, then the store's OnClose extras. Runs exactly
// once, from whichever close path flipped o.closed. Errors are logged,
// not returned — a failed handle close must not abort the eviction
// (the tree close and cache removal still have to happen).
func (o *Object) releaseResources() {
	if err := o.ctrl.CloseOwnedCollections(); err != nil {
		log.Warn("close owned collections", zap.String("objectId", o.Id()), zap.Error(err))
	}
	if o.onClose != nil {
		o.onClose()
	}
}

// detachListenerLocked replaces the synctree listener with one that
// applies nothing and marks the gap. Caller must hold o.tree's lock. No-op when the
// underlying tree is not a synctree (e.g. tests with a plain
// objecttree mock).
func (o *Object) detachListenerLocked() {
	if setter, ok := o.tree.(synctree.ListenerSetter); ok {
		setter.SetListener(closedListener{o: o})
	}
}

// ReplayBatchChunk bounds the number of stored changes replayed per WriteTx chunk.
const ReplayBatchChunk = 64

type deferredAfterApply struct {
	ch  crdt.Change
	res crdt.ApplyResult
}

func (o *Object) isCatalogChange(dataset string) bool {
	if o.catalogChange != nil {
		return o.catalogChange(dataset)
	}
	return dataset == "properties" || dataset == "datasets" || dataset == "bundles"
}

// ClaimedChange pairs a pre-decoded parked Change with its in-transaction _detached claim callback.
type ClaimedChange struct {
	Change    crdt.Change
	ClaimInTx func(txCtx context.Context) (bool, error)
}

// ApplyDecoded applies a pre-stamped Change to the controller without advancing the replay cursor.
func (o *Object) ApplyDecoded(ctx context.Context, ch crdt.Change) error {
	return o.ApplyClaimed(ctx, ch, nil)
}

// ApplyClaimed applies a parked Change inside a WriteTx gated by claimInTx; if claimInTx returns false, the apply is skipped.
func (o *Object) ApplyClaimed(ctx context.Context, ch crdt.Change, claimInTx func(txCtx context.Context) (bool, error)) error {
	o.tree.Lock()
	defer o.tree.Unlock()
	_, err := o.applyClaimedLocked(ctx, ClaimedChange{Change: ch, ClaimInTx: claimInTx})
	return err
}

func (o *Object) applyClaimedLocked(ctx context.Context, item ClaimedChange) (bool, error) {
	if o.closed {
		return false, ErrClosed
	}
	if o.deleted {
		return false, ErrDeleted
	}
	if err := checkPlaintextDataset(o.plaintextSpecFor(o.tree), item.Change.Dataset); err != nil {
		return false, err
	}
	_, applied, err := o.applyWithOptionsLocked(ctx, item.Change, crdt.ApplyOptions{
		PreserveCursor: true,
		ClaimInTx:      item.ClaimInTx,
	})
	return applied, err
}

// ApplyClaimedBatch applies parked Changes for this object in savepoint-isolated WriteTx chunks under tree.Lock.
func (o *Object) ApplyClaimedBatch(ctx context.Context, items []ClaimedChange) (committedTotal int, err error) {
	o.tree.Lock()
	defer o.tree.Unlock()
	if o.closed {
		return 0, ErrClosed
	}
	if o.deleted {
		return 0, ErrDeleted
	}
	if len(items) == 0 {
		return 0, nil
	}
	spec := o.plaintextSpecFor(o.tree)
	protoMark := crdt.UpgradeMark{Key: crdt.ProtoUpgradeKey, Version: crdt.SupportedProtoVersion}
	for start := 0; start < len(items); {
		end := min(start+ReplayBatchChunk, len(items))
		actualEnd := start
		for actualEnd < end {
			actualEnd++
			if o.isCatalogChange(items[actualEnd-1].Change.Dataset) {
				break
			}
		}
		if actualEnd-start == 1 {
			applied, cErr := o.applyClaimedLocked(ctx, items[start])
			switch {
			case cErr == nil:
				if applied {
					committedTotal++
				}
			case errors.Is(cErr, crdt.ErrInvalidChange):
				isProto := errors.Is(cErr, crdt.ErrUnsupportedProtoVersion)
				if items[start].ClaimInTx != nil {
					if _, cerr := o.ctrl.RunBatch(ctx, func(step func(crdt.BatchStepFn) error) error {
						return step(func(stepCtx context.Context) error {
							claimed, claimErr := items[start].ClaimInTx(stepCtx)
							if claimErr != nil {
								return claimErr
							}
							if claimed && isProto {
								return o.ctrl.MarkUpgradeInTx(stepCtx, protoMark)
							}
							return nil
						})
					}); cerr != nil {
						return committedTotal, cerr
					}
				} else if isProto {
					if cerr := o.ctrl.AdvanceCursorWithUpgradeMark(ctx, crdt.CursorPos{
						MaxAddSeq: o.ctrl.MaxAddSeq(),
						Window:    o.ctrl.ReplayWindow(),
					}, protoMark, nil); cerr != nil {
						return committedTotal, cerr
					}
				}
			default:
				return committedTotal, cErr
			}
			start = actualEnd
			continue
		}
		chunk := make([]ClaimedChange, actualEnd-start)
		for i := range chunk {
			chunk[i] = items[start+i]
			if sErr := o.stampObjectMeta(&chunk[i].Change); sErr != nil {
				return committedTotal, sErr
			}
		}
		var deferred []deferredAfterApply
		chunkApplied := 0
		committed, batchErr := o.ctrl.RunBatch(ctx, func(step func(crdt.BatchStepFn) error) error {
			for i := range chunk {
				var (
					stepApply  *deferredAfterApply
					didApplyIt bool
				)
				sErr := step(func(stepCtx context.Context) error {
					ch := chunk[i].Change
					if ch.VersionId == "" {
						return errors.New("object: ApplyClaimedBatch requires pre-stamped VersionId")
					}
					if pErr := checkPlaintextDataset(spec, ch.Dataset); pErr != nil {
						return pErr
					}
					res, applied, aErr := o.ctrl.ApplyChangeWithOptions(stepCtx, ch, crdt.ApplyOptions{
						PreserveCursor: true,
						ClaimInTx:      chunk[i].ClaimInTx,
					})
					if errors.Is(aErr, crdt.ErrInvalidChange) {
						isProto := errors.Is(aErr, crdt.ErrUnsupportedProtoVersion)
						if chunk[i].ClaimInTx != nil {
							claimed, cerr := chunk[i].ClaimInTx(stepCtx)
							if cerr != nil {
								return cerr
							}
							if claimed && isProto {
								return o.ctrl.MarkUpgradeInTx(stepCtx, protoMark)
							}
							return nil
						}
						if isProto {
							return o.ctrl.MarkUpgradeInTx(stepCtx, protoMark)
						}
						return nil
					}
					if aErr != nil {
						return aErr
					}
					if applied {
						didApplyIt = true
						if o.afterApply != nil {
							evCh := ch
							if res.NormalizedChange != nil {
								evCh = *res.NormalizedChange
							}
							stepApply = &deferredAfterApply{ch: evCh, res: res}
						}
					}
					return nil
				})
				if sErr != nil {
					return sErr
				}
				if didApplyIt {
					chunkApplied++
				}
				if stepApply != nil {
					deferred = append(deferred, *stepApply)
				}
			}
			return nil
		})
		if committed > 0 {
			committedTotal += chunkApplied
			o.notifyDeferredBatch(context.WithoutCancel(ctx), deferred)
		}
		if batchErr != nil {
			return committedTotal, batchErr
		}
		start = actualEnd
	}
	return committedTotal, nil
}

func (o *Object) notifyDeferredBatch(ctx context.Context, deferred []deferredAfterApply) {
	o.pendingParentSync = false
	o.batchApplySeq = 0
	for i := range deferred {
		o.batchApplySeq = max(o.batchApplySeq, deferred[i].res.ApplySeq)
	}
	defer func() {
		o.batchApplySeq = 0
		o.batchNotifyMore = false
		o.pendingParentSync = false
	}()
	for i := range deferred {
		o.batchNotifyMore = i+1 < len(deferred)
		o.afterApply(ctx, o, &deferred[i].ch, &deferred[i].res)
	}
}

// BatchApplySeq is the highest apply sequence of the committed chunk being
// notified, 0 outside one. Only safe to call from the AfterApply hook, which
// runs under tree.Lock.
func (o *Object) BatchApplySeq() uint64 {
	if o == nil {
		return 0
	}
	return o.batchApplySeq
}

// DeferOrConsumeParentSync defers collection-parent synchronization while later notifications in a committed chunk remain, returning true once on the chunk's final notification.
func (o *Object) DeferOrConsumeParentSync(triggered bool) bool {
	if o == nil {
		return triggered
	}
	if triggered {
		o.pendingParentSync = true
	}
	if o.batchNotifyMore {
		return false
	}
	run := o.pendingParentSync
	o.pendingParentSync = false
	return run
}

// applyDecodedLocked is the unified per-change apply primitive.
// LocalWrite, replayLocked, and the drain path all reduce to this
// after they've prepared a Change with envelope filled (especially
// VersionId, which must come from any-sync's OrderId — see lexid.go
// docs). Caller must hold tree.Lock — that's the single mutex
// guarding every write into the Controller.
func (o *Object) applyDecodedLocked(ctx context.Context, ch crdt.Change) (crdt.ApplyResult, error) {
	res, _, err := o.applyWithOptionsLocked(ctx, ch, crdt.ApplyOptions{})
	return res, err
}

func (o *Object) applyWithOptionsLocked(ctx context.Context, ch crdt.Change, opts crdt.ApplyOptions) (res crdt.ApplyResult, applied bool, err error) {
	if ch.VersionId == "" {
		return crdt.ApplyResult{}, false, errors.New("object: applyDecodedLocked requires pre-stamped VersionId (any-sync OrderId)")
	}
	if err = o.stampObjectMeta(&ch); err != nil {
		return crdt.ApplyResult{}, false, err
	}
	res, applied, err = o.ctrl.ApplyChangeWithOptions(ctx, ch, opts)
	if err != nil || !applied {
		return res, applied, err
	}
	// The change is committed: the dispatch that follows (live
	// windows, the type catalog, read state) runs on a context the
	// caller cannot end, or a committed change would go unreported.
	if o.afterApply != nil {
		evCh := ch
		if res.NormalizedChange != nil {
			evCh = *res.NormalizedChange
		}
		o.afterApply(context.WithoutCancel(ctx), o, &evCh, &res)
	}
	return res, true, nil
}

// setApplyGap flips the gap mark and reports the flip. Caller holds
// tree.Lock.
func (o *Object) setApplyGap(gap bool) {
	if o.applyGap == gap {
		return
	}
	o.applyGap = gap
	if !gap {
		o.catchUpWait, o.catchUpAt = 0, time.Time{}
	}
	if o.onGap != nil {
		o.onGap(gap)
	}
}

// stampObjectMeta fills what the change's envelope and the object's root tell
// a handler: ch.ObjectAuthor and ch.ObjectCreatedAt (stampRootMeta), and
// ch.Creator and ch.PrevIds from the change itself. Creator is the signer of
// this change; in a shared object it differs from ObjectAuthor.
//
// A change the tree does not have (hand-built in tests) keeps what it came
// with. Any other failed lookup is an error: applied without its creator, the
// change would lose its author and the edits only the author may make.
func (o *Object) stampObjectMeta(ch *crdt.Change) error {
	if o.tree == nil || o.tree.UnmarshalledHeader() == nil {
		return nil
	}
	stampRootMeta(ch, o.tree)
	if (ch.Creator != "" && ch.PrevIds != nil) || ch.ChangeId == "" {
		return nil
	}
	tc, err := treeChange(o.tree, ch.ChangeId)
	if err != nil {
		return fmt.Errorf("object: author of change %s: %w", ch.ChangeId, err)
	}
	if tc == nil {
		return nil
	}
	if ch.Creator == "" && tc.Identity != nil {
		ch.Creator = tc.Identity.Account()
	}
	if ch.PrevIds == nil {
		ch.PrevIds = tc.PreviousIds
	}
	return nil
}

// plaintextSpecFor resolves the object's plaintext class from the
// tree root's ChangeType. The tree is passed explicitly (not read from
// o.tree) because inbound replay may fire from the synctree build
// listener before o.tree is wired — same reason as
// stampRootMeta. Returns nil for regular encrypted objects,
// a nil tree, or a root without change info (defensive: an
// unresolvable root must never silently downgrade to plaintext).
func (o *Object) plaintextSpecFor(tree objecttree.ObjectTree) *PlaintextSpec {
	if len(o.plaintextSpecs) == 0 || tree == nil {
		return nil
	}
	info := tree.ChangeInfo()
	if info == nil {
		return nil
	}
	if spec, ok := o.plaintextSpecs[info.ChangeType]; ok {
		return &spec
	}
	return nil
}

// checkPlaintextDataset returns the allowlist violation for writing
// dataset on a plaintext object, or nil when the write is fine (also
// for regular encrypted objects, spec == nil).
func checkPlaintextDataset(spec *PlaintextSpec, dataset string) error {
	if spec == nil {
		return nil
	}
	if _, ok := spec.Datasets[dataset]; ok {
		return nil
	}
	return fmt.Errorf("object: dataset %q is not allowed on a plaintext object — its changes ship unencrypted", dataset)
}

// Tree returns the bound tree, or nil if SetTree hasn't run.
func (o *Object) Tree() objecttree.ObjectTree { return o.tree }

// Controller returns the bound CRDT controller. Used for read paths
// that bypass the write-side locks (e.g. PropertiesAPI.Get hitting
// the controller's any-store collection directly).
func (o *Object) Controller() *crdt.Controller { return o.ctrl }

// Id returns the underlying tree id (= objectId), or "" if not set.
func (o *Object) Id() string {
	if o.tree == nil {
		return ""
	}
	return o.tree.Id()
}

// WriteResult bundles the identifiers a local write produces.
//
//   - VersionId is the peer-local lexid stamped onto the records.
//   - ChangeId is any-sync's content-addressable DAG change hash.
//   - RecordIds is the resolved id per record (post empty-id
//     resolution); for empty-id records it equals
//     base58(xxh3-64(ChangeId)) — the propId / shortId convention.
//   - Rejections lists per-op handler rejections — ops that the
//     change carries but the handler refused to apply (kind
//     mismatch, terminal status, immutable field, etc.). The change
//     still committed with a fresh VersionId, but those ops did
//     not land. Empty list means everything applied.
//
// The exception is a record refused because it does not exist here: the
// change leaves it out. When that is every record there is no change, and
// VersionId, ChangeId and ApplySeq are empty.
type WriteResult struct {
	VersionId  crdt.VersionId
	ChangeId   string
	RecordIds  []string
	Rejections []crdt.OpRejection
	ApplySeq   uint64
	TraceIds   []string
}

// LocalWrite applies a CRDT batch as a new tree change. Encodes the
// payload, signs and stores it via tree.AddContent, then runs the
// same per-change apply primitive the parked-replay drain uses
// (applyDecodedLocked) so there's a single apply path: any-sync
// generates the ChangeId/OrderId/AddSeq, the SDK stamps them onto
// the Change, and applyDecodedLocked lands it.
//
// Returns VersionId (= any-sync OrderId), ChangeId, and the resolved
// record ids. Errors from encode/AddContent/apply propagate; partial
// state is impossible because AddContent and ApplyChange each run in
// their own atomic step.
//
// Locking: tree.Lock is the single mutex guarding every write into
// the Controller. The sync-receiver path (synctree.AddRawChanges →
// Update/Rebuild → replayLocked) already runs under tree.Lock at
// the synctree layer; ColdRestore and ApplyDecoded acquire it
// themselves; LocalWrite acquires it here. tree.AddContent also
// requires the caller to hold tree.Lock — without it, any-sync
// logs "use tree when unlocked" at ERROR.
func (o *Object) LocalWrite(ctx context.Context, ch crdt.Change) (WriteResult, error) {
	return o.LocalWriteIf(ctx, ch, nil)
}

// LocalWriteIf is LocalWrite conditional, when ifUnchangedSince is
// non-nil, on the change's dataset being unchanged since that apply
// sequence (crdt.Controller.ChangedSince). The check runs under
// tree.Lock, which every apply takes, so nothing lands between it and
// the write; a dataset that changed is crdt.ErrPreconditionFailed with
// nothing written.
func (o *Object) LocalWriteIf(ctx context.Context, ch crdt.Change, ifUnchangedSince *uint64) (out WriteResult, err error) {
	if o.tree == nil {
		return WriteResult{}, ErrTreeNotSet
	}
	if o.writeGate != nil {
		if err := o.writeGate(); err != nil {
			return WriteResult{}, err
		}
	}
	if ch.Route != crdt.RouteSynced {
		return WriteResult{}, fmt.Errorf("object: validate: %w: LocalWrite requires synced route", crdt.ErrInvalidChange)
	}

	// Pre-validate against the controller's structural rules
	// (dataset known, path syntax legal, record-id resolution viable).
	// Barrier datasets (PreserveDataVersion) always ship in baseline
	// wire form (p=1, fv=1) so every older release decodes them.
	if o.ctrl != nil && o.ctrl.PreserveDataVersion(ch.Dataset) {
		ch.ProtoVersion = 1
		ch.FormatVersion = 1
	} else {
		ch.ProtoVersion = crdt.SupportedProtoVersion
		if fv := o.ctrl.FormatVersion(ch.Dataset); fv > 0 {
			ch.FormatVersion = fv
		}
	}
	if err := o.ctrl.ValidateChange(ch); err != nil {
		return WriteResult{}, fmt.Errorf("object: validate: %w", err)
	}

	o.tree.Lock()
	defer o.tree.Unlock()
	if o.closed {
		return WriteResult{}, ErrClosed
	}
	if o.deleted {
		return WriteResult{}, ErrDeleted
	}
	if !o.ctrl.ReplayReady() {
		return WriteResult{}, errors.New("object: rebuild pending")
	}

	// Plaintext-class objects ship their changes UNencrypted, so only
	// the class's allowlisted datasets may enter the DAG — a write to
	// any other dataset (`objects` properties, an app dataset) would
	// leak its cleartext to the nodes. Hard error BEFORE AddContent:
	// nothing leaks and nothing junk syncs.
	spec := o.plaintextSpecFor(o.tree)
	if err := checkPlaintextDataset(spec, ch.Dataset); err != nil {
		return WriteResult{}, err
	}

	// A stored change the watermark has not passed is applied first:
	// the pre-flight below reads the state it belongs to, and the
	// apply of this write would otherwise set the watermark above it,
	// hiding it from every later replay. Nothing is in the DAG yet, so
	// a failure here, the caller's cancellation included, fails only
	// this write and leaves the gap marked.
	if o.applyGap || o.ctrl.ReplayWindow() != nil {
		if err := o.replayLocked(ctx, o.tree); err != nil {
			return WriteResult{}, fmt.Errorf("object: catch up: %w", err)
		}
	}
	if o.ctrl.HasUnsatisfiedUpgradeMarks() {
		spaceId := o.spaceId
		stored := 0
		if o.accountScopedUpgrade {
			spaceId = ""
			stored = space.CRDTVersion + 1
		}
		return WriteResult{}, &space.CRDTVersionNewerError{
			SpaceId:   spaceId,
			Stored:    stored,
			Supported: space.CRDTVersion,
		}
	}

	// The precondition runs before the state-dependent pre-flight: a
	// write built on a stale read is a precondition failure (re-read
	// and retry), not a validation error against state it never saw.
	if ifUnchangedSince != nil {
		changed, err := o.ctrl.ChangedSince(ctx, ch.Dataset, *ifUnchangedSince)
		if err != nil {
			return WriteResult{}, fmt.Errorf("object: precondition: %w", err)
		}
		if changed {
			return WriteResult{}, crdt.ErrPreconditionFailed
		}
	}

	// Writer-side schema pre-flight: strict validation against the
	// current record state, BEFORE the change enters the DAG. A failure
	// here returns an agent-readable error and keeps the malformed
	// change out of any-sync entirely (no AddContent). Runs under
	// tree.Lock so the pre-state read and the apply below are
	// consistent with concurrent local writers. No-op for datasets
	// whose handler doesn't implement LocalPreValidator.
	if err := o.ctrl.PreValidateLocal(ctx, &ch); err != nil {
		return WriteResult{}, err
	}

	// The handler of a refused delete sees the envelope it gets at apply, less
	// the ids any-sync assigns. ts() preserves caller-supplied positive values.
	ch.SpaceId = o.spaceId
	ch.ObjectId = o.tree.Id()
	ch.Creator = o.account
	ch.Timestamp = ts(ch.Timestamp)
	stampRootMeta(&ch, o.tree)
	// A peer that has the record would apply such a write, so it isn't stored.
	absent, err := o.ctrl.RejectAbsent(ctx, &ch)
	if err != nil {
		return WriteResult{}, fmt.Errorf("object: pre-flight: %w", err)
	}
	if len(absent) > 0 {
		ch.Records = slices.Clone(ch.Records)
		for _, rej := range slices.Backward(absent) {
			ch.Records = slices.Delete(ch.Records, rej.RecordIndex, rej.RecordIndex+1)
		}
		if len(ch.Records) == 0 {
			return mergeAbsent(WriteResult{TraceIds: slices.Clone(ch.TraceIds)}, absent), nil
		}
	}

	if !isSchemaRefDataVersion(ch.DataVersion) && (o.ctrl == nil || !o.ctrl.PreserveDataVersion(ch.Dataset)) {
		ch.DataVersion = ""
	}

	// Encode under tree.Lock — the codec's arena is shared with the
	// replay/Decode path and is not safe for concurrent use. Concurrent
	// LocalWrite callers (e.g. the background spaceIndex seeder racing
	// a foreground Modify) would otherwise corrupt the arena cache.
	payload, err := o.codec.Encode(&ch)
	if err != nil {
		return WriteResult{}, fmt.Errorf("object: encode: %w", err)
	}

	// Plaintext-class changes go out with ShouldBeEncrypted:false —
	// any-sync stamps ReadKeyId=="" and writes Data verbatim, which is
	// what lets a keyless reader (filenode-v2 broker) materialize them.
	//
	// AddContent can store the change and still fail (the head update
	// after the store): the heads tell a stored change from one that
	// never reached the storage, and only the former leaves a gap.
	headsBefore := o.tree.Heads()
	dataType := ""
	if spec != nil {
		dataType = ch.Dataset
	}
	res, err := o.tree.AddContent(ctx, objecttree.SignableChangeContent{
		Data:              payload,
		Key:               o.signKey,
		ShouldBeEncrypted: spec == nil,
		DataType:          dataType,
		Timestamp:         ch.Timestamp,
		IsSnapshot:        o.snapshotDue(),
	})
	if err != nil {
		if headsMoved(headsBefore, o.tree.Heads()) {
			o.setApplyGap(true)
		}
		return WriteResult{}, fmt.Errorf("object: AddContent: %w", err)
	}
	if len(res.Added) == 0 {
		if headsMoved(headsBefore, o.tree.Heads()) {
			o.setApplyGap(true)
		}
		return WriteResult{}, errors.New("object: AddContent returned no changes")
	}

	// Fill envelope from any-sync's StorageChange. VersionId comes from
	// any-sync's own per-tree OrderId (lexid-monotonic, persisted by
	// any-sync) — NOT from the local allocator, which is reserved for
	// the future device-scope path. Using OrderId is what survives
	// process restart: any-sync owns the watermark.
	added := res.Added[0]
	ch.ChangeId = added.Id
	ch.AddSeq = added.AddSeq
	ch.VersionId = crdt.VersionId(added.OrderId)
	// ObjectAuthor / ObjectCreatedAt are stamped from the tree root in
	// applyDecodedLocked, so all paths (local write, inbound replay,
	// drain) agree on the same canonical values.

	// Resolve record ids before apply so the caller can correlate the
	// returned RecordIds with the input batch order even when the
	// apply itself produces no extra side effects.
	recordIds, idErr := crdt.ResolveRecordIds(ch)
	if idErr != nil {
		o.setApplyGap(true)
		return WriteResult{}, fmt.Errorf("object: resolve record ids: %w", idErr)
	}
	// The caller reads records back by the id they are stored under.
	o.ctrl.StoreIds(ch.Dataset, recordIds)

	// Apply through the same per-change primitive the drain path uses
	// — no gate (we own this change), no re-decode (we have it in
	// hand), no GetAfterAddSeq scan ("rebuild only this changeId").
	//
	// The change is signed, stored and broadcast: the apply, and the
	// afterApply dispatch inside it, run on a context the request's
	// deadline or disconnect cannot end. any-store ends a lock wait
	// and a running scan with the context's error, and a request that
	// ends here would leave the change in the DAG and out of the
	// local store. A wait for the writer lock here ends when its
	// holder releases it, as before v2.4.2: the objects close before
	// the store does.
	applyRes, applyErr := o.applyDecodedLocked(context.WithoutCancel(ctx), ch)
	if applyErr != nil {
		// Stored above the watermark and not applied: the next
		// LocalWrite, inbound update, reload or boot replays it.
		o.setApplyGap(true)
		log.Warn("local change stored but not applied; replayed before the next write",
			zap.String("objectId", ch.ObjectId),
			zap.String("changeId", ch.ChangeId),
			zap.Uint64("addSeq", ch.AddSeq),
			zap.Error(applyErr))
		return WriteResult{}, fmt.Errorf("object: apply local: %w", applyErr)
	}
	return mergeAbsent(WriteResult{
		VersionId:  ch.VersionId,
		ChangeId:   ch.ChangeId,
		RecordIds:  recordIds,
		Rejections: applyRes.Rejections,
		ApplySeq:   applyRes.ApplySeq,
		TraceIds:   slices.Clone(ch.TraceIds),
	}, absent), nil
}

// LocalSet applies a device-local materialization: it writes only
// reserved local-namespace (crdt.LocalFieldPrefix) fields straight into
// the controller's materialised row — NO tree.AddContent, so nothing
// enters the any-sync DAG and nothing syncs to other devices. Each
// device computes its own value. The version is locally allocated
// (NextVersion of the field's current version), which is safe because
// no synced change ever writes a local-namespace path. Fires afterApply
// so Query/Subscribe see the change live, exactly like a synced write.
//
// Caller passes a Change with Dataset + Records (explicit ids, $set/$unset
// ops on local-prefixed paths). VersionId/ChangeId/AddSeq are ignored on
// input — VersionId is assigned here; the change never gets a ChangeId.
func (o *Object) LocalSet(ctx context.Context, ch crdt.Change) (WriteResult, error) {
	if o.tree == nil {
		return WriteResult{}, ErrTreeNotSet
	}
	o.tree.Lock()
	defer o.tree.Unlock()
	return o.localSetLocked(ctx, ch, false)
}

func (o *Object) localSetLocked(ctx context.Context, ch crdt.Change, keepReindexLocal bool) (WriteResult, error) {
	if o.closed {
		return WriteResult{}, ErrClosed
	}
	if o.deleted {
		return WriteResult{}, ErrDeleted
	}
	if !o.ctrl.ReplayReady() {
		return WriteResult{}, errors.New("object: rebuild pending")
	}
	ch.Route = crdt.RouteLocal
	ch.SpaceId = o.spaceId
	ch.ObjectId = o.tree.Id()
	ch.Timestamp = ts(ch.Timestamp)
	ch.VersionId = o.ctrl.NextLocalVersion(ctx, &ch)

	res, _, err := o.applyWithOptionsLocked(ctx, ch, crdt.ApplyOptions{KeepReindexLocal: keepReindexLocal})
	if err != nil {
		return WriteResult{}, fmt.Errorf("object: local set: %w", err)
	}
	recordIds, _ := crdt.ResolveRecordIds(ch)
	o.ctrl.StoreIds(ch.Dataset, recordIds)
	return WriteResult{
		VersionId:  ch.VersionId,
		RecordIds:  recordIds,
		Rejections: res.Rejections,
		ApplySeq:   res.ApplySeq,
		TraceIds:   slices.Clone(ch.TraceIds),
	}, nil
}

// InjectedSet applies an account-mirror materialization: ops on
// account-class fields (or per-key-scoped dynamic heads) written
// straight into the controller's materialised row — NO tree.AddContent,
// nothing enters THIS object's any-sync DAG. Unlike LocalSet the
// VersionId is CALLER-SUPPLIED: the tech-space carrier tree's orderId
// for the change that produced the value, so per-path gating replays
// the carrier's converged order exactly. Safe because account paths
// have exactly one writer per device (the mirror) sourcing one tech
// tree. Fires afterApply so Query/Subscribe and the applySeq feed see
// the change live, exactly like every other apply.
//
// Caller passes a Change with Dataset + VersionId + Records (explicit
// ids, $set/$unset ops). ChangeId/AddSeq stay zero — the change never
// gets a DAG identity here; its provenance is the carrier change.
func (o *Object) InjectedSet(ctx context.Context, ch crdt.Change) (WriteResult, error) {
	if o.tree == nil {
		return WriteResult{}, ErrTreeNotSet
	}
	if ch.VersionId == "" {
		return WriteResult{}, errors.New("object: injected set requires a caller-supplied VersionId")
	}
	o.tree.Lock()
	defer o.tree.Unlock()
	if o.closed {
		return WriteResult{}, ErrClosed
	}
	if o.deleted {
		return WriteResult{}, ErrDeleted
	}
	if !o.ctrl.ReplayReady() {
		return WriteResult{}, errors.New("object: rebuild pending")
	}
	ch.Route = crdt.RouteInjected
	ch.SpaceId = o.spaceId
	ch.ObjectId = o.tree.Id()
	ch.Timestamp = ts(ch.Timestamp)

	res, err := o.applyDecodedLocked(ctx, ch)
	if err != nil {
		return WriteResult{}, fmt.Errorf("object: injected set: %w", err)
	}
	recordIds, _ := crdt.ResolveRecordIds(ch)
	o.ctrl.StoreIds(ch.Dataset, recordIds)
	return WriteResult{
		VersionId:  ch.VersionId,
		RecordIds:  recordIds,
		Rejections: res.Rejections,
		ApplySeq:   res.ApplySeq,
		TraceIds:   slices.Clone(ch.TraceIds),
	}, nil
}

// Update implements updatelistener.UpdateListener. Fired by synctree
// from inside AddRawChanges / buildSyncTree, with the tree lock
// already held — we must NOT re-lock here.
//
// The tree must be opened with SetDeferredUpdater(true) — see
// spaceobjects/lifecycle.go:openTree. Without it, any-sync's default
// AddRawChangesWithUpdater order fires this listener BEFORE
// storage.AddAll, so replayLocked's IterateAfterAddSeq scan finds
// nothing new in storage and silently no-ops; tree heads advance
// while the controller stays out of sync.
func (o *Object) Update(tree objecttree.ObjectTree) error {
	if o.tree == nil {
		return nil
	}
	// A rebuild in flight replays the tree itself.
	if !o.ctrl.ReplayReady() || o.ctrl.ReindexPending() {
		o.setApplyGap(true)
		return nil
	}
	return o.replayLocked(context.Background(), tree)
}

// Rebuild fires when synctree had to rescan from a snapshot, also
// with the tree lock held by the caller.
func (o *Object) Rebuild(tree objecttree.ObjectTree) error {
	if o.tree == nil {
		return nil
	}
	if !o.ctrl.ReplayReady() || o.ctrl.ReindexPending() {
		o.setApplyGap(true)
		return nil
	}
	return o.replayLocked(context.Background(), tree)
}

// ColdRestore replays everything from controller.MaxAddSeq forward.
// Run once at Open after SetTree. Acquires the tree lock — caller
// must NOT hold it.
func (o *Object) ColdRestore(ctx context.Context) error {
	if o.tree == nil {
		return ErrTreeNotSet
	}
	o.tree.Lock()
	defer o.tree.Unlock()
	return o.replayLocked(ctx, o.tree)
}

// CatchUp closes the apply gap of an open Object: it replays the stored
// changes a halted apply left above the watermark. It does nothing
//
//   - when ctx is over: such a replay cannot finish;
//   - while the tree lock is taken: the holder may be an apply whose
//     hook asked for this Object, so CatchUp never waits, and one replay
//     runs at a time;
//   - during the pause after a failed CatchUp, which grows by retry with
//     each failure and ends with the gap: it bounds the replays of an
//     object that keeps failing, however many callers ask. A replay cut
//     short by ctx is no failure of the object and starts no pause.
func (o *Object) CatchUp(ctx context.Context, retry RetryPause) error {
	if ctx.Err() != nil || o.tree == nil || !o.tree.TryLock() {
		return nil
	}
	defer o.tree.Unlock()
	if !o.applyGap || !o.ctrl.ReplayReady() || o.ctrl.ReindexPending() || time.Now().Before(o.catchUpAt) {
		return nil
	}
	err := o.replayLocked(ctx, o.tree)
	if err != nil && ctx.Err() == nil {
		o.catchUpWait = retry.next(o.catchUpWait)
		o.catchUpAt = time.Now().Add(o.catchUpWait)
	}
	return err
}

// replayLocked walks any-sync changes with AddSeq >
// controller.MaxAddSeq, decoding each payload, stamping its VersionId
// from any-sync's StorageChange.OrderId, and applying through the
// controller. The caller must hold tree.Lock — that's the single
// mutex guarding every write into the Controller, and it's already
// held by the synchandler-driven Update/Rebuild path and by
// ColdRestore (which takes it explicitly).
//
// Skips the root change (objectId == change.Id) — it carries no CRDT
// payload, just the tree header. Non-CRDT data types (e.g. settings
// changes injected by any-sync itself) and empty payloads decode-fail
// and skip silently: no op is applied and the cursor moves past them.
//
// Uses tree.IterateAfterAddSeq so any-sync handles ReadKeyId-based
// decryption for us — going through the bare storage and reading
// Change.Data directly returns the encrypted payload, which the SDK
// codec can't parse (manifests as "unknown type N" anyenc errors and,
// crucially, silent drops of every inbound change on a fresh joiner /
// new device). The convert callback receives the already-decrypted
// bytes; a copy reaches the iterate callback via Change.Model.
func (o *Object) replayLocked(ctx context.Context, tree objecttree.ObjectTree) (err error) {
	if o.closed || o.deleted {
		// Stale callback after Close (listener detach race) or a
		// callback racing a deletion — no-op. The freshly-loaded peer
		// Object owns subsequent applies; a deleted tree has none.
		return nil
	}

	rootId := tree.Id()
	from := o.ctrl.MaxAddSeq()

	// Inbound side of the plaintext-class dataset allowlist: changes
	// on non-allowlisted datasets are skipped tolerantly (WARN, keep
	// iterating) — a peer must not be able to smuggle rows into
	// `objects` etc. through a plaintext tree. Local writes are the
	// strict side (LocalWrite hard-errors before AddContent).
	spec := o.plaintextSpecFor(tree)

	// Changes are buffered while the storage cursor is open and applied
	// after it closes: the cursor holds one of the space db's pooled
	// read connections, and an apply waits for the SDK db writer, whose
	// holder may itself be waiting for such a connection.
	var (
		batch    []*replayItem
		fatalErr error
		applied  int
	)

	convert := func(ch *objecttree.Change, decrypted []byte) (any, error) {
		// root has no CRDT payload by construction.
		if ch.Id == rootId {
			return nil, nil
		}
		// An empty payload stays an item: it decodes to no change, and
		// skipping it moves the cursor past its add-seq.
		// any-sync reuses `decrypted` across iterations.
		return &replayItem{raw: slices.Clone(decrypted)}, nil
	}

	collect := func(ch *objecttree.Change) bool {
		// The cursor itself does not watch ctx.
		if err := ctx.Err(); err != nil {
			fatalErr = err
			return false
		}
		item, ok := ch.Model.(*replayItem)
		if !ok || item == nil {
			return true
		}
		item.changeId = ch.Id
		item.orderId = ch.OrderId
		item.addSeq = ch.AddSeq
		item.timestamp = ch.Timestamp
		item.prevIds = ch.PreviousIds
		if ch.Identity != nil {
			item.creator = ch.Identity.Account()
		}
		batch = append(batch, item)
		return true
	}

	type preparedItem struct {
		item      *replayItem
		nextPos   crdt.CursorPos
		decoded   crdt.Change
		decodeErr error
	}

	// warm is false for a change known to be applied alone: its gate runs before its transaction opens.
	prepareReplayItem := func(codec *Codec, item *replayItem, nextPos crdt.CursorPos, warm bool) preparedItem {
		decoded, decodeErr := codec.Decode(item.raw)
		if decodeErr != nil {
			return preparedItem{item: item, nextPos: nextPos, decodeErr: decodeErr}
		}
		decoded.SpaceId = o.spaceId
		decoded.ObjectId = rootId
		decoded.ChangeId = item.changeId
		decoded.AddSeq = item.addSeq
		decoded.Timestamp = item.timestamp
		decoded.VersionId = crdt.VersionId(item.orderId)
		decoded.Creator = item.creator
		decoded.PrevIds = item.prevIds
		if decoded.ProtoVersion <= crdt.SupportedProtoVersion && checkPlaintextDataset(spec, decoded.Dataset) == nil {
			stampRootMeta(&decoded, tree)
			if warm && o.warmGate != nil {
				o.warmGate(ctx, &decoded)
			}
		}
		return preparedItem{item: item, nextPos: nextPos, decoded: decoded}
	}

	// applyPreparedSingle runs one prepared item in its own WriteTx (single-change fast path and batch fallback).
	applyPreparedSingle := func(prep preparedItem) {
		item, nextPos := prep.item, prep.nextPos
		if prep.decodeErr != nil {
			if errors.Is(prep.decodeErr, crdt.ErrInvalidChange) {
				log.Warn("skipping malformed inbound change envelope",
					zap.String("objectId", rootId),
					zap.String("changeId", item.changeId),
					zap.Error(prep.decodeErr))
			}
			if err := o.ctrl.AdvanceCursor(ctx, nextPos, nil); err != nil {
				fatalErr = fmt.Errorf("object: skip decode %s: %w", item.changeId, err)
			}
			return
		}
		decoded := prep.decoded
		if decoded.ProtoVersion > crdt.SupportedProtoVersion {
			if err := o.ctrl.AdvanceCursorWithUpgradeMark(ctx, nextPos, crdt.UpgradeMark{
				Key:     crdt.ProtoUpgradeKey,
				Version: crdt.SupportedProtoVersion,
			}, nil); err != nil {
				fatalErr = fmt.Errorf("object: skip proto %s: %w", item.changeId, err)
			}
			return
		}
		if err := checkPlaintextDataset(spec, decoded.Dataset); err != nil {
			log.Warn("skipping inbound change on plaintext object",
				zap.String("objectId", rootId),
				zap.String("changeId", item.changeId),
				zap.String("dataset", decoded.Dataset))
			if cerr := o.ctrl.AdvanceCursor(ctx, nextPos, nil); cerr != nil {
				fatalErr = fmt.Errorf("object: skip plaintext %s: %w", item.changeId, cerr)
			}
			return
		}

		var verdict GateVerdict
		if o.gate != nil {
			var gateErr error
			verdict, gateErr = o.gate(ctx, &decoded, item.raw)
			if gateErr != nil {
				fatalErr = fmt.Errorf("object: gate %s: %w", item.changeId, gateErr)
				return
			}
			if verdict.Park {
				if err := o.ctrl.AdvanceCursor(ctx, nextPos, verdict.ParkInTx); err != nil {
					fatalErr = fmt.Errorf("object: park %s: %w", item.changeId, err)
					return
				}
				if verdict.OnParked != nil {
					verdict.OnParked(ctx)
				}
				return
			}
			if verdict.Skip {
				if err := o.ctrl.AdvanceCursor(ctx, nextPos, verdict.BeforeApplyTx); err != nil {
					fatalErr = fmt.Errorf("object: skip %s: %w", item.changeId, err)
				}
				return
			}
		}

		if decoded.VersionId == "" {
			fatalErr = fmt.Errorf("object: apply %s: empty VersionId", item.changeId)
			return
		}
		res, didApply, applyErr := o.ctrl.ApplyChangeWithOptions(ctx, decoded, crdt.ApplyOptions{
			Cursor:       &nextPos,
			BeforeMetaTx: verdict.BeforeApplyTx,
		})
		if applyErr != nil {
			if errors.Is(applyErr, crdt.ErrInvalidChange) {
				log.Warn("skipping invalid inbound change",
					zap.String("objectId", rootId),
					zap.String("changeId", item.changeId),
					zap.String("dataset", decoded.Dataset),
					zap.Error(applyErr))
				if cerr := o.ctrl.AdvanceCursor(ctx, nextPos, nil); cerr != nil {
					fatalErr = fmt.Errorf("object: skip invalid %s: %w", item.changeId, cerr)
				}
				return
			}
			fatalErr = fmt.Errorf("object: apply %s: %w", item.changeId, applyErr)
			return
		}
		if didApply && o.afterApply != nil {
			evCh := decoded
			if res.NormalizedChange != nil {
				evCh = *res.NormalizedChange
			}
			o.afterApply(context.WithoutCancel(ctx), o, &evCh, &res)
		}
		applied++
	}

	type windowSpec struct {
		baseSeq    uint64
		targetSeq  uint64
		resumed    bool
		incomplete bool
	}

	computeWindowPositions := func(items []*replayItem, wspec windowSpec) []crdt.CursorPos {
		positions := make([]crdt.CursorPos, len(items))
		sufMin := make([]uint64, len(items))
		sufMin[len(items)-1] = items[len(items)-1].addSeq
		for i := len(items) - 2; i >= 0; i-- {
			if items[i].addSeq < sufMin[i+1] {
				sufMin[i] = items[i].addSeq
			} else {
				sufMin[i] = sufMin[i+1]
			}
		}
		maxDone := wspec.baseSeq
		if wspec.resumed {
			maxDone = wspec.targetSeq
		}
		for i, item := range items {
			if item.addSeq > maxDone {
				maxDone = item.addSeq
			}
			switch {
			case i == len(items)-1 && !wspec.incomplete:
				positions[i] = crdt.CursorPos{MaxAddSeq: wspec.targetSeq}
			case i < len(items)-1:
				completed := wspec.baseSeq
				if !wspec.incomplete && sufMin[i+1] > 0 && sufMin[i+1]-1 > completed {
					completed = sufMin[i+1] - 1
				}
				if maxDone <= completed && !wspec.incomplete {
					positions[i] = crdt.CursorPos{MaxAddSeq: completed}
				} else {
					positions[i] = crdt.CursorPos{
						MaxAddSeq: completed,
						Window:    &crdt.ReplayWindow{Target: wspec.targetSeq, OrderId: item.orderId},
					}
				}
			default:
				positions[i] = crdt.CursorPos{
					MaxAddSeq: wspec.baseSeq,
					Window:    &crdt.ReplayWindow{Target: wspec.targetSeq, OrderId: item.orderId},
				}
			}
		}
		return positions
	}

	applyWindow := func(items []*replayItem, wspec windowSpec) {
		if len(items) == 0 {
			return
		}
		positions := computeWindowPositions(items, wspec)
		if len(items) == 1 {
			prep := prepareReplayItem(o.codec, items[0], positions[0], false)
			items[0] = nil
			applyPreparedSingle(prep)
			return
		}

		for start := 0; start < len(items) && fatalErr == nil; {
			end := min(start+ReplayBatchChunk, len(items))
			prepared := make([]preparedItem, 0, end-start)
			chunkCodecs := make([]*Codec, 0, end-start)
			chunkRawLens := make([]int, 0, end-start)
			for k := start; k < end; k++ {
				c := AcquireCodec()
				p := prepareReplayItem(c, items[k], positions[k], end-start > 1)
				prepared = append(prepared, p)
				chunkCodecs = append(chunkCodecs, c)
				chunkRawLens = append(chunkRawLens, len(items[k].raw))
				if p.decodeErr == nil && o.isCatalogChange(p.decoded.Dataset) {
					break
				}
			}
			actualEnd := start + len(prepared)
			if len(prepared) == 1 {
				items[start] = nil
				applyPreparedSingle(prepared[0])
				ReleaseCodec(chunkCodecs[0], chunkRawLens[0])
				start = actualEnd
				continue
			}

			var (
				deferredApplies []deferredAfterApply
				deferredParks   []func(context.Context)
				chunkApplied    int
			)
			committed, batchErr := o.ctrl.RunBatch(ctx, func(step func(crdt.BatchStepFn) error) error {
				for i := range prepared {
					var (
						stepApply  *deferredAfterApply
						stepParked func(context.Context)
						didApply   bool
					)
					sErr := step(func(stepCtx context.Context) error {
						p := &prepared[i]
						item, nextPos := p.item, p.nextPos
						if p.decodeErr != nil {
							if errors.Is(p.decodeErr, crdt.ErrInvalidChange) {
								log.Warn("skipping malformed inbound change envelope",
									zap.String("objectId", rootId),
									zap.String("changeId", item.changeId),
									zap.Error(p.decodeErr))
							}
							if err := o.ctrl.AdvanceCursor(stepCtx, nextPos, nil); err != nil {
								return fmt.Errorf("object: skip decode %s: %w", item.changeId, err)
							}
							return nil
						}
						decoded := p.decoded
						if decoded.ProtoVersion > crdt.SupportedProtoVersion {
							if err := o.ctrl.AdvanceCursorWithUpgradeMark(stepCtx, nextPos, crdt.UpgradeMark{
								Key:     crdt.ProtoUpgradeKey,
								Version: crdt.SupportedProtoVersion,
							}, nil); err != nil {
								return fmt.Errorf("object: skip proto %s: %w", item.changeId, err)
							}
							return nil
						}
						if checkPlaintextDataset(spec, decoded.Dataset) != nil {
							log.Warn("skipping inbound change on plaintext object",
								zap.String("objectId", rootId),
								zap.String("changeId", item.changeId),
								zap.String("dataset", decoded.Dataset))
							if cerr := o.ctrl.AdvanceCursor(stepCtx, nextPos, nil); cerr != nil {
								return fmt.Errorf("object: skip plaintext %s: %w", item.changeId, cerr)
							}
							return nil
						}
						var verdict GateVerdict
						if o.gate != nil {
							var gateErr error
							verdict, gateErr = o.gate(stepCtx, &decoded, item.raw)
							if gateErr != nil {
								return fmt.Errorf("object: gate %s: %w", item.changeId, gateErr)
							}
							if verdict.Park {
								if err := o.ctrl.AdvanceCursor(stepCtx, nextPos, verdict.ParkInTx); err != nil {
									return fmt.Errorf("object: park %s: %w", item.changeId, err)
								}
								stepParked = verdict.OnParked
								return nil
							}
							if verdict.Skip {
								if err := o.ctrl.AdvanceCursor(stepCtx, nextPos, verdict.BeforeApplyTx); err != nil {
									return fmt.Errorf("object: skip %s: %w", item.changeId, err)
								}
								return nil
							}
						}
						if decoded.VersionId == "" {
							return fmt.Errorf("object: apply %s: empty VersionId", item.changeId)
						}
						res, appliedItem, applyErr := o.ctrl.ApplyChangeWithOptions(stepCtx, decoded, crdt.ApplyOptions{
							Cursor:       &nextPos,
							BeforeMetaTx: verdict.BeforeApplyTx,
						})
						if applyErr != nil {
							if errors.Is(applyErr, crdt.ErrInvalidChange) {
								log.Warn("skipping invalid inbound change",
									zap.String("objectId", rootId),
									zap.String("changeId", item.changeId),
									zap.String("dataset", decoded.Dataset),
									zap.Error(applyErr))
								if cerr := o.ctrl.AdvanceCursor(stepCtx, nextPos, nil); cerr != nil {
									return fmt.Errorf("object: skip invalid %s: %w", item.changeId, cerr)
								}
								return nil
							}
							return fmt.Errorf("object: apply %s: %w", item.changeId, applyErr)
						}
						if appliedItem && o.afterApply != nil {
							evCh := decoded
							if res.NormalizedChange != nil {
								evCh = *res.NormalizedChange
							}
							stepApply = &deferredAfterApply{ch: evCh, res: res}
						}
						didApply = true
						return nil
					})
					if sErr != nil {
						return sErr
					}
					if stepParked != nil {
						deferredParks = append(deferredParks, stepParked)
					}
					if stepApply != nil {
						deferredApplies = append(deferredApplies, *stepApply)
					}
					if didApply {
						chunkApplied++
					}
				}
				return nil
			})
			for k := start; k < start+committed && k < actualEnd; k++ {
				items[k] = nil
			}
			if committed > 0 {
				applied += chunkApplied
				for _, onParked := range deferredParks {
					onParked(ctx)
				}
				o.notifyDeferredBatch(context.WithoutCancel(ctx), deferredApplies)
			}
			for i, c := range chunkCodecs {
				ReleaseCodec(c, chunkRawLens[i])
			}
			if batchErr != nil {
				fatalErr = batchErr
				break
			}
			start = actualEnd
		}
	}

	o.replaying = true
	iterErr := func() error {
		defer func() { o.replaying = false }()
		scanErr := tree.IterateAfterAddSeq(ctx, from, convert, collect)
		if fatalErr != nil {
			return fatalErr
		}
		incomplete := scanErr != nil
		if win := o.ctrl.ReplayWindow(); win != nil {
			var inWin, afterWin []*replayItem
			for _, item := range batch {
				switch {
				case item.addSeq <= win.Target && item.orderId > win.OrderId:
					inWin = append(inWin, item)
				case item.addSeq > win.Target:
					afterWin = append(afterWin, item)
				}
			}
			if len(inWin) == 0 && !incomplete {
				if err := o.ctrl.AdvanceCursor(ctx, crdt.CursorPos{MaxAddSeq: win.Target}, nil); err != nil {
					fatalErr = fmt.Errorf("object: close window: %w", err)
					return fatalErr
				}
			} else if len(inWin) > 0 {
				applyWindow(inWin, windowSpec{
					baseSeq:    from,
					targetSeq:  win.Target,
					resumed:    true,
					incomplete: incomplete,
				})
				if fatalErr != nil {
					return fatalErr
				}
			}
			if incomplete {
				return scanErr
			}
			from = win.Target
			batch = afterWin
		}
		if len(batch) > 0 {
			var target uint64
			for _, item := range batch {
				if item.addSeq > target {
					target = item.addSeq
				}
			}
			applyWindow(batch, windowSpec{
				baseSeq:    from,
				targetSeq:  target,
				incomplete: incomplete,
			})
		}
		return scanErr
	}()
	// Applied changes are committed whatever ended the iteration, so
	// the batch hook runs on the error paths too, on a context the
	// caller cannot end.
	if applied > 0 && o.afterReplay != nil {
		o.afterReplay(context.WithoutCancel(ctx), o)
	}
	// The error that halted the applies outranks the cursor's.
	if fatalErr != nil {
		iterErr = fatalErr
	}
	// A halted replay leaves stored changes above the watermark; a
	// finished one has applied, parked or skipped every stored change.
	o.setApplyGap(iterErr != nil)
	return iterErr
}

// Replaying reports whether the caller is inside a replayLocked batch
// (inbound sync, cold restore, re-index rebuild) as opposed to a
// single LocalWrite / drained change. Meaningful only from the
// AfterApply hook, which runs under the same lock.
func (o *Object) Replaying() bool { return o.replaying }

// snapshotDue reports whether the next local write is a snapshot, and counts
// it as written when it is.
func (o *Object) snapshotDue() bool {
	n := SnapshotInterval.Load()
	l := int64(o.tree.Len())
	if n <= 0 || l < n {
		return false
	}
	if o.snapshotEvery == 0 {
		o.snapshotEvery = n + rand.Int64N(max(min(SnapshotJitter.Load(), n/2), 0)+1)
	}
	at, base := o.snapshotEvery, o.tree.Root().Id
	if base == o.snapshotBase {
		// Concurrent changes keep the tree on the base it had before the
		// last snapshot, or bring it back there.
		at += o.snapshotLen
	}
	if l < at {
		return false
	}
	o.snapshotEvery, o.snapshotLen, o.snapshotBase = 0, l, base
	return true
}

// replayItem is one stored change buffered by a replay: its
// envelope and its decrypted payload, which the schema gate parks.
type replayItem struct {
	changeId  string
	orderId   string
	creator   string
	prevIds   []string
	raw       []byte
	addSeq    uint64
	timestamp int64
}

// DefaultSnapshotInterval is the minimum loaded-tree length at which a local
// write can be marked as a tree snapshot. Zeroing SnapshotInterval
// stops only new snapshots; snapshots already written stay in the tree.
const DefaultSnapshotInterval int64 = 1000

// DefaultSnapshotJitter bounds the random extra changes [0, DefaultSnapshotJitter]
// added above DefaultSnapshotInterval per object so concurrent writers do not
// snapshot at the same height.
const DefaultSnapshotJitter int64 = 500

// SnapshotInterval is the minimum loaded-tree length at which a local write also
// becomes a tree snapshot: later loads and full syncs start from it. Zero or
// negative writes none; initialized to DefaultSnapshotInterval.
var SnapshotInterval atomic.Int64

// SnapshotJitter bounds the random extra changes [0, min(SnapshotJitter, SnapshotInterval/2)]
// added above SnapshotInterval before flagging a snapshot. Zero or negative
// disables jitter; initialized to DefaultSnapshotJitter.
var SnapshotJitter atomic.Int64

func init() {
	SnapshotInterval.Store(DefaultSnapshotInterval)
	SnapshotJitter.Store(DefaultSnapshotJitter)
}

// stampRootMeta fills ch.ObjectAuthor and ch.ObjectCreatedAt, the same for
// every change of the object, from its root. The tree is passed in because a
// replay may run before the Object owns it. A derived root has no author.
func stampRootMeta(ch *crdt.Change, tree objecttree.ObjectTree) {
	// Not tree.Root(): the loaded tree starts at its last common snapshot.
	root := tree.UnmarshalledHeader()
	if root == nil {
		return
	}
	if ch.ObjectCreatedAt == 0 {
		ch.ObjectCreatedAt = root.Timestamp
	}
	if ch.ObjectAuthor == "" && root.Identity != nil {
		ch.ObjectAuthor = root.Identity.Account()
	}
}

// treeChange returns the change with id, without its payload, or nil when the
// tree does not have it. A change below the snapshot the tree is loaded from
// is read from storage; the caller holds the tree's lock.
func treeChange(tree objecttree.ObjectTree, id string) (*objecttree.Change, error) {
	ch, err := tree.GetChange(id)
	if !errors.Is(err, objecttree.ErrNoChangeInTree) {
		return ch, err
	}
	ctx := context.Background()
	if has, err := tree.Storage().Has(ctx, id); err != nil || !has {
		return nil, err
	}
	stored, err := tree.Storage().Get(ctx, id)
	if err != nil {
		return nil, err
	}
	builder := objecttree.NewEmptyDataChangeBuilder(crypto.NewKeyStorage(), tree.Header())
	return builder.Unmarshall(stored.RawTreeChangeWithId(), false)
}

// RetryPause is the pause after a failed attempt: Min after the first,
// doubled by each further one up to Max.
type RetryPause struct{ Min, Max time.Duration }

// next is the pause that follows prev, zero before the first failure.
func (r RetryPause) next(prev time.Duration) time.Duration {
	return max(r.Min, min(2*prev, r.Max))
}

// headsMoved reports whether the tree's heads differ from before: a
// change reached the storage.
func headsMoved(before, after []string) bool {
	if len(before) != len(after) {
		return true
	}
	set := make(map[string]struct{}, len(before))
	for _, h := range before {
		set[h] = struct{}{}
	}
	for _, h := range after {
		if _, ok := set[h]; !ok {
			return true
		}
	}
	return false
}

// mergeAbsent puts the refused records, in batch order, back into the result
// of the others, so its indices are those of the caller's batch.
func mergeAbsent(res WriteResult, absent []crdt.OpRejection) WriteResult {
	if len(absent) == 0 {
		return res
	}
	res.Rejections = slices.Clone(res.Rejections)
	for _, rej := range absent {
		res.RecordIds = slices.Insert(res.RecordIds, rej.RecordIndex, rej.RecordId)
		for i := range res.Rejections {
			if res.Rejections[i].RecordIndex >= rej.RecordIndex {
				res.Rejections[i].RecordIndex++
			}
		}
	}
	res.Rejections = append(res.Rejections, absent...)
	return res
}

// ts replaces a zero/negative timestamp with time.Now — matches the
// behavior any-sync's changeBuilder applies internally.
func ts(t int64) int64 {
	if t > 0 {
		return t
	}
	return time.Now().Unix()
}

func isSchemaRefDataVersion(s string) bool {
	if s == "" {
		return false
	}
	for _, p := range strings.Split(s, ";") {
		colon := strings.IndexByte(p, ':')
		if colon <= 0 || colon == len(p)-1 || strings.IndexByte(p[colon+1:], ':') >= 0 || strings.ContainsAny(p, " \t\r\n") {
			return false
		}
	}
	return true
}

// closedListener is the listener of a closed Object's tree. A change
// the tree stores between the Object's close and its own is applied by
// no one: the gap mark makes the next load replay it. The tree calls
// it under its lock.
type closedListener struct{ o *Object }

func (l closedListener) Update(objecttree.ObjectTree) error {
	l.markGap()
	return nil
}

func (l closedListener) Rebuild(objecttree.ObjectTree) error {
	l.markGap()
	return nil
}

func (l closedListener) markGap() {
	if !l.o.deleted && l.o.onGap != nil {
		l.o.onGap(true)
	}
}
