package anysyncx

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	anystorev1 "github.com/anyproto/any-store"
	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/app/logger"
	"github.com/anyproto/any-sync/app/ocache"
	"github.com/anyproto/any-sync/app/ocache2"
	"github.com/anyproto/any-sync/commonspace/object/acl/list"
	"github.com/anyproto/any-sync/commonspace/object/acl/syncacl"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/synctree"
	"github.com/anyproto/any-sync/commonspace/object/tree/treechangeproto"
	"github.com/anyproto/any-sync/commonspace/object/treesyncer"
	"github.com/anyproto/any-sync/commonspace/spacestate"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	commonsync "github.com/anyproto/any-sync/commonspace/sync"
	"github.com/anyproto/any-sync/net/peer"
	"go.uber.org/zap"

	"github.com/anyproto/any-sync-sdk/internal/logx"
)

var tsLog = logger.NewNamed("anysyncx.treesyncer")

// treeSyncWorkers bounds the fetched trees one pass materializes at
// once (syncjob.go). One: a replay is a write transaction on the
// space's projection store, which has a single writer, so wider replay
// queues on that lock and only adds CPU — measured the same wall time
// at one and at six workers, on a desktop and on a phone with two large
// spaces replaying side by side. A var so a store with another writer
// model can widen it, and so tests can pin the order.
var treeSyncWorkers = 1

// getTreeRetries is how often a round asks again for a tree the peer
// turned away as busy, and getTreeBackoff the first wait, doubled per
// attempt. parkedRetryBase and parkedRetryMax bound cross-round retries
// of parked trees on repeated or closed-store failures. Vars so tests
// don't wait on them.
var (
	getTreeRetries  = 4
	getTreeBackoff  = 50 * time.Millisecond
	parkedRetryBase = 5 * time.Second
	parkedRetryMax  = 5 * time.Minute
)

// ErrTreeTypeSkipped is a tree fetch declined by selective sync before
// any tree-storage write. The registry records a heads-only stub in its
// place (or finds the entry already deleted), so the diff converges
// with nothing to materialize and the syncer never parks it.
var ErrTreeTypeSkipped = errors.New("anysyncx: tree type not selected for sync")

// PeerSyncSnapshot is the latest per-peer headsync result the
// adapter has observed. Returned by Stats() — debug surface only.
type PeerSyncSnapshot struct {
	LastSyncAt     time.Time
	LastComparedAt time.Time
	PeerId         string
	LastErr        string
	Round          uint64
	New            int
	Changed        int
	// Pending is the space-wide parked-tree count at the time of this
	// round (see treeSyncerAdapter.pending) — nonzero means some trees'
	// GetTree failed and is awaiting retry. Same value on every peer's
	// row of the same round; kept per-row so the debug surface needs no
	// second query.
	Pending int
	// ReadSettled reports that the round completed with no unread
	// objects remaining on the peer and no parked trees locally.
	ReadSettled bool
	// Gated reports that the round ran under GatedSyncer (SyncGated or
	// SyncUnchanged) rather than writable SyncAll.
	Gated bool
}

// treeSyncerAdapter is registered by anysyncx as the per-space
// commonspace.Deps.TreeSyncer. On SyncAll it hands the round's trees
// to the space's sync job (syncjob.go), which fetches the missing ones
// and pushes the changed ones via SyncWithPeer. Trees are not closed
// here — they stay in ocache2 for the async exchange to land.
//
// Materialization routes through SpaceRegistry.GetTree (NOT through the
// per-space TreeBuilder directly): the registry's per-space
// implementation is the only place that wires our SDK-side
// UpdateListener onto the tree, so that inbound changes fan out to
// the CRDT controller. A bare TreeBuilder.BuildTree call sets no
// listener, which silently breaks cold sync — the tree storage
// receives changes but our controller never sees them. See
// docs/sync-listener-wiring or the cold-sync e2e for the trail. The
// fetch stage writes storage only and leaves the build to the
// registry.
//
// PeerRoundOutcome reports the result of one SyncAll, SyncGated, or
// SyncUnchanged round against a peer.
type PeerRoundOutcome struct {
	StartedAt   time.Time
	Err         error
	PeerId      string
	Round       uint64
	Seq         uint64
	New         int
	Changed     int
	Compared    bool
	ReadSettled bool
	Gated       bool
}

// PeerRoundCallback fires after every round completes. Wired by the App
// to route 0/0 compared success rounds into the syncstatus tracker for
// the space-level "all synced" sweep.
type PeerRoundCallback func(PeerRoundOutcome)

// TreeFetchedCallback fires after a tree missing locally was fetched
// from a peer during SyncAll, with the heads it now holds: the tree is
// in sync with that peer by construction.
type TreeFetchedCallback func(peerId, treeId string, heads []string)

type parkedTree struct {
	retryAt  time.Time
	failures int
	missing  bool
}

// parkedSet is a space's trees that may be in storage without being in
// the projection. The any-sync fetch may write a tree's changes to
// storage before GetTree materializes it (round deadline, transient
// build error); every later headsync diff then sees converged heads
// and never offers the id again. Rounds retry the parked ids. An id
// clears on the first successful GetTree, or once a fetch is declined
// by selective sync; any other failure keeps it.
//
// trees maps an id to its retry state: missing locally when parked (a
// recovered fetch still reports through onFetched), the failure count
// and the next-retry deadline.
type parkedSet struct {
	mu    sync.Mutex
	trees map[string]parkedTree
}

func newParkedSet() *parkedSet { return &parkedSet{trees: map[string]parkedTree{}} }

func (p *parkedSet) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.trees)
}

// park adds a tree that is in storage and not in the projection.
func (p *parkedSet) park(id string) {
	p.mu.Lock()
	if _, parked := p.trees[id]; !parked {
		p.trees[id] = parkedTree{}
	}
	p.mu.Unlock()
}

// retryNow lets every parked tree retry on the next round, whatever
// backoff it holds.
func (p *parkedSet) retryNow() {
	p.mu.Lock()
	for id, cur := range p.trees {
		p.trees[id] = parkedTree{missing: cur.missing}
	}
	p.mu.Unlock()
}

type syncOneOpts struct {
	mayFetch bool
	first    bool
}

type syncOneResult struct {
	tree        objecttree.ObjectTree
	storeClosed error
	fetched     bool
	handled     bool
	// settled: nothing of the tree is left to sync, as it is not selected
	// for sync or was deleted on this device.
	settled bool
}

type inlineRound struct {
	activeCtx context.Context
	peer      peer.Peer
	existing  []string
	missing   []string
	// named holds the ids of existing and missing, each once. The round
	// counts them as syncing from its start; syncInline releases each as
	// it is handled.
	named map[string]struct{}
}

type roundSpec struct {
	existing    []string
	missing     []string
	round       uint64
	withheld    int
	compared    bool
	readSettled bool
	gated       bool
}

type treeSyncerAdapter struct {
	spaceId string
	// registry is shared across all per-space treeSyncerAdapters; it
	// routes each call to the attachment of the space's runtime.
	registry SpaceRegistry

	// statsMu guards stats and withheld. Both maps key by peer.Id() and
	// hold the latest snapshot / withheld count per peer (one row per
	// peer ever seen since boot). In-memory only; cleared on SDK restart.
	statsMu       sync.Mutex
	stats         map[string]PeerSyncSnapshot
	withheld      map[string]int
	gatedMaxRound map[string]uint64
	peerSeq       map[string]uint64

	// onRound is the optional space-level "round done" callback —
	// fires on every SyncAll. nil-safe.
	onRound PeerRoundCallback
	// onFetched reports a tree fetched whole from a peer. nil-safe.
	onFetched TreeFetchedCallback
	// allowPush reports whether outbound writes to a peer are currently
	// allowed for this space; nil skips regime filtering in standalone tests.
	allowPush func(peerId string) bool

	// parked holds the tree ids whose GetTree failed during a SyncAll
	// round; see parkedSet. The App keeps one per space across reloads.
	parked *parkedSet
	// noKeyLog and busyLog hold the parked-tree lines to one a minute:
	// the retry sweep parks the same trees every round.
	noKeyLog logx.Every
	busyLog  logx.Every
	// syncing counts the trees a round has named and not yet handed to
	// the job or handled inline; see syncingCount.
	syncing atomic.Int64
	// keepPeer reports a peer whose per-peer rows are worth keeping: a
	// responsible node or a known direct peer. nil keeps every row.
	keepPeer func(peerId string) bool

	// limits is the request budget this adapter's fetches take from,
	// per peer and shared with every other space's adapter.
	limits *peerLimits

	// job syncs the trees of the rounds that queue on it; see
	// syncjob.go.
	job *syncJob
	// fetcher fetches a missing tree into storage (treefetch.go). nil
	// until Init: rounds then sync one tree at a time, inline.
	fetcher treeFetcher

	now func() time.Time
	log logger.CtxLogger
}

// Compile-time checks: the adapter implements any-sync's optional
// PullFilter and GatedSyncer extensions.
var (
	_ treesyncer.PullFilter  = (*treeSyncerAdapter)(nil)
	_ treesyncer.GatedSyncer = (*treeSyncerAdapter)(nil)
)

func newTreeSyncer(spaceId string, registry SpaceRegistry, onRound PeerRoundCallback) *treeSyncerAdapter {
	t := &treeSyncerAdapter{
		spaceId:       spaceId,
		registry:      registry,
		stats:         map[string]PeerSyncSnapshot{},
		withheld:      map[string]int{},
		gatedMaxRound: map[string]uint64{},
		peerSeq:       map[string]uint64{},
		onRound:       onRound,
		parked:        newParkedSet(),
		limits:        newPeerLimits(),
		log:           tsLog,
	}
	t.job = newSyncJob(t)
	return t
}

func (t *treeSyncerAdapter) Init(a *app.App) error {
	// spaceId is pre-bound at construction (App.newTreeSyncerForSpace).
	// Cross-check against spacestate in case any-sync constructs the
	// per-space app for a different id — a wiring bug we want to fail
	// loudly on rather than silently mis-record stats.
	state := a.MustComponent(spacestate.CName).(*spacestate.SpaceState)
	if t.spaceId == "" {
		t.spaceId = state.SpaceId
	}
	t.fetcher = &storageFetcher{
		syncClient:  synctree.NewSyncClient(t.spaceId, a.MustComponent(commonsync.CName).(commonsync.SyncService)),
		storage:     a.MustComponent(spacestorage.CName).(spacestorage.SpaceStorage),
		acl:         a.MustComponent(syncacl.CName).(syncacl.SyncAcl),
		remoteLoads: state.RemoteLoads,
	}
	return nil
}

func (t *treeSyncerAdapter) Name() string { return treesyncer.CName }

func (t *treeSyncerAdapter) Run(_ context.Context) error { return nil }

// Close ends the space's sync job and waits for its workers: nothing
// fetches or replays once the space's components close. The runtime and
// App.CloseSyncJobs close the job earlier; a second close is a no-op.
func (t *treeSyncerAdapter) Close(_ context.Context) error {
	t.job.close()
	return nil
}

func (t *treeSyncerAdapter) StartSync()               {}
func (t *treeSyncerAdapter) StopSync()                {}
func (t *treeSyncerAdapter) ShouldSync(_ string) bool { return true }

// ShouldPull implements any-sync's optional treesyncer.PullFilter: it is
// consulted by objectsync when a head update arrives for a tree that
// does not exist locally, and delegates the decision to the registry
// (selective sync by tree type). A nil registry pulls as usual; the
// fetch path re-checks via its tree validator.
func (t *treeSyncerAdapter) ShouldPull(ctx context.Context, objectId string, root *treechangeproto.RawTreeChangeWithId, heads []string) bool {
	if t.registry == nil {
		return true
	}
	return t.registry.ShouldPullTree(ctx, t.spaceId, objectId, root, heads)
}

// SyncAll hands a round's trees to the space's sync job and waits for
// them: it returns nil once every one is handled, or the caller's
// error once its context ends — the job goes on (syncjob.go). A space
// the registry names no pull-first types for (the tech space,
// selective sync) syncs within the round instead, one tree at a time,
// so a caller that reads the space after the round reads what the
// round discovered.
//
// We deliberately do NOT fall back to TreeBuilder.BuildTree on
// registry errors: a missing registry would mean we have a bug in
// SDK boot ordering, and silently bypassing it would re-create the
// listener-loss bug this method exists to fix.
func (t *treeSyncerAdapter) SyncAll(ctx context.Context, p peer.Peer, existing, missing []string) error {
	return t.syncRound(ctx, p, roundSpec{
		existing:    existing,
		missing:     missing,
		compared:    true,
		readSettled: len(existing) == 0 && len(missing) == 0,
	})
}

// SyncGated implements any-sync's optional treesyncer.GatedSyncer for peers
// that refuse writes from this account, pulling existing and missing trees
// while accounting for withheld local-only trees so the round does not report
// false convergence.
func (t *treeSyncerAdapter) SyncGated(ctx context.Context, p peer.Peer, round treesyncer.GatedRound) error {
	return t.syncRound(ctx, p, roundSpec{
		existing:    round.Existing,
		missing:     round.Missing,
		round:       round.Number,
		withheld:    len(round.Withheld),
		compared:    true,
		readSettled: len(round.Existing) == 0 && len(round.Missing) == 0 && !round.OtherUnread,
		gated:       true,
	})
}

// SyncUnchanged handles a gated periodic round that skipped object comparison
// because the peer holds nothing this side lacks: parked trees still retry and
// round callbacks replay the last round's withheld count without marking
// uncompared local edits as synced.
func (t *treeSyncerAdapter) SyncUnchanged(ctx context.Context, p peer.Peer, round uint64) error {
	return t.syncRound(ctx, p, roundSpec{
		round:       round,
		compared:    false,
		readSettled: true,
		gated:       true,
	})
}

func (t *treeSyncerAdapter) syncRound(ctx context.Context, p peer.Peer, spec roundSpec) (err error) {
	startedAt := t.nowTime()
	coll := syncRoundFrom(ctx)
	if !t.job.enterRound() {
		if coll != nil {
			coll.record(peerRound{peerId: p.Id(), err: ErrSpaceClosing})
		}
		return nil
	}
	defer t.job.leaveRound()
	named := namedIds(spec.existing, spec.missing)
	// Counted before the registry is asked anything: a reader never
	// finds a named tree in no counter.
	held := int64(len(named))
	t.syncing.Add(held)
	settled := 0
	defer func() {
		t.syncing.Add(-held)
		// A job that closes under the round ends the round's wait or its
		// inline pass early, without an error; the end of the round's
		// context does so to the inline pass.
		var closing error
		if t.job.isClosed() {
			closing = ErrSpaceClosing
		}
		roundErr := cmp.Or(err, closing, ctx.Err())
		if coll != nil {
			res := peerRound{peerId: p.Id(), err: roundErr, compared: spec.compared}
			res.unsettled = len(named) + spec.withheld - settled
			_, res.namesTree = named[coll.treeId]
			coll.record(res)
		}
		t.record(PeerRoundOutcome{
			StartedAt:   startedAt,
			Err:         roundErr,
			PeerId:      p.Id(),
			Round:       spec.round,
			New:         len(spec.missing),
			Changed:     len(spec.existing) + spec.withheld,
			Compared:    spec.compared,
			ReadSettled: spec.readSettled && closing == nil,
			Gated:       spec.gated,
		})
	}()
	if t.registry == nil {
		return ErrSpaceRegistryUnset
	}
	if t.fetcher == nil || t.registry.PullFirstTypes(t.spaceId) == nil {
		if !t.job.enterInline() {
			return nil
		}
		defer t.job.leaveInline()
		// syncInline releases the named trees one by one.
		held = 0
		settled = t.syncInline(ctx, inlineRound{
			activeCtx: t.job.ctx,
			peer:      p,
			existing:  spec.existing,
			missing:   spec.missing,
			named:     named,
		})
		return nil
	}
	// The job counts its queue: the round's own count ends with the handoff.
	items := t.job.add(p, spec.existing, spec.missing, t.pendingIds())
	t.syncing.Add(-held)
	held = 0
	return t.job.wait(ctx, items)
}

// syncInline syncs a round's trees within the round, one at a time, in
// groups: the trees the registry names first, the missing ones, the
// changed ones, the retries. Once the round's context ends, unreached
// trees are parked for the next round; once the syncer itself closes,
// the round parks the tree it is on and exits. It reports how many of
// the named trees needed no sync.
func (t *treeSyncerAdapter) syncInline(ctx context.Context, r inlineRound) (settled int) {
	roundCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(r.activeCtx, cancel)
	// A named tree counts as syncing until it is handled; the ones the
	// round never reaches are released when it returns.
	left := int64(len(r.named))
	defer func() {
		t.syncing.Add(-left)
		stop()
		cancel()
	}()

	isMissing := make(map[string]struct{}, len(r.missing))
	for _, id := range r.missing {
		isMissing[id] = struct{}{}
	}
	pending := t.pendingIds()
	seen := make(map[string]struct{}, len(r.missing)+len(r.existing)+len(pending))
	var storeClosedErr error
	stopped := false
	handle := func(ids []string, first bool) {
		for _, id := range ids {
			if stopped || t.job.ctx.Err() != nil {
				stopped = true
				return
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			_, wasMissing := isMissing[id]
			_, named := r.named[id]
			// done ends the tree's time in the syncing count, after it was
			// parked where it had to be.
			done := func() {
				if named {
					left--
				}
				t.syncing.Add(-1)
			}
			if !named {
				t.syncing.Add(1)
			}
			if t.isBackedOff(id, t.nowTime()) {
				t.markPending(id, wasMissing)
				done()
				continue
			}
			if storeClosedErr != nil {
				t.failPending(id, wasMissing, storeClosedErr)
				done()
				continue
			}
			if roundCtx.Err() != nil {
				if t.job.ctx.Err() != nil {
					done()
					stopped = true
					return
				}
				// Round budget exhausted: park everything unresolved for
				// the next round instead of burning through the rest
				// with guaranteed failures.
				t.markPending(id, wasMissing)
				done()
				continue
			}
			res := t.syncOne(roundCtx, r.peer, id, syncOneOpts{
				mayFetch: wasMissing || t.parkedMissing(id),
				first:    first,
			})
			if !res.handled {
				// A tree the closing syncer was on is parked too: it can be
				// in storage without being in the projection.
				t.markPending(id, wasMissing)
				if t.job.ctx.Err() != nil {
					done()
					stopped = true
					return
				}
			} else if res.storeClosed != nil {
				storeClosedErr = res.storeClosed
			} else if res.tree != nil {
				t.synced(roundCtx, r.peer, []peer.Peer{r.peer}, id, res.tree, res.fetched)
			} else if res.settled && named {
				settled++
			}
			done()
		}
	}
	// Asked again after an answer was handled: handling the first (the
	// spaceIndex) can add to the second (the bundle roots it lists).
	for i := 0; i < 2 && !stopped; i++ {
		first := t.roundFirst(roundCtx, seen, r.missing, r.existing, pending)
		if len(first) == 0 {
			break
		}
		handle(first, true)
	}
	handle(r.missing, false)
	handle(r.existing, false)
	handle(pending, false)
	return settled
}

// syncOne resolves one tree through the registry, which fetches it
// when opts.mayFetch says it is missing locally — on the budget's
// reserved slot when opts.first — and reports the tree and whether it
// was fetched from the peer. A failure parks the id with backoff for a
// future round; handled is false when ctx ended before the tree was
// handled either way.
func (t *treeSyncerAdapter) syncOne(ctx context.Context, p peer.Peer, id string, opts syncOneOpts) syncOneResult {
	// The diff names as missing a tree this device holds as its root
	// alone; the peer may hold changes to it.
	local := false
	if opts.mayFetch {
		if has, err := t.registry.HasTree(ctx, t.spaceId, id); err == nil {
			local = has
		}
	}
	tree, err := t.getTree(ctx, p.Id(), id, opts)
	switch {
	case errors.Is(err, ErrTreeTypeSkipped):
		// Declined by selective sync before any tree-storage
		// write; the stub it recorded converges the diff. A park
		// would re-probe the peer every round and hold
		// ParkedTreeCount above zero for the process lifetime.
		if recovered, _ := t.clearPending(id); recovered {
			t.log.Info("parked tree skipped by selective sync",
				zap.String("spaceId", t.spaceId), zap.String("treeId", id),
				zap.String("peerId", p.Id()))
		}
		return syncOneResult{handled: true, settled: true}
	case treeGone(err):
		t.gone(p.Id(), id)
		return syncOneResult{handled: true, settled: true}
	case err != nil:
		if ctx.Err() != nil {
			return syncOneResult{}
		}
		// See the pending field doc: the fetch may already have
		// landed in storage, so this id may never show up in a
		// diff again — park it or the controller replay is lost
		// for the process lifetime.
		t.failPending(id, opts.mayFetch, err)
		t.logParked(p.Id(), id, err)
		var storeClosed error
		if isClosedStoreErr(err) {
			storeClosed = err
		}
		return syncOneResult{handled: true, storeClosed: storeClosed}
	}
	t.recovered(p.Id(), id)
	return syncOneResult{tree: tree, fetched: opts.mayFetch && !local, handled: true}
}

// synced settles a tree a round resolved: one fetched from p is
// reported as in sync with it; one that was local is pinged with a
// full-sync request on every peer whose round named it — the answer is
// routed by the peer to the tree's own handler, the space settings
// tree's included, which is how a device that holds it as its root
// alone learns of deletions. The tree is not closed: the async exchange
// may still need it.
func (t *treeSyncerAdapter) synced(ctx context.Context, p peer.Peer, peers []peer.Peer, id string, tree objecttree.ObjectTree, fetched bool) {
	if fetched {
		t.reportFetched(p.Id(), id, tree)
		return
	}
	st, ok := tree.(synctree.SyncTree)
	if !ok {
		return
	}
	for _, q := range peers {
		_ = st.SyncWithPeer(ctx, q)
	}
}

// gone settles a tree deleted while it was queued: a park would retry
// it every round for nothing.
func (t *treeSyncerAdapter) gone(peerId, id string) {
	t.clearPending(id)
	t.log.Debug("tree deleted meanwhile; nothing to sync",
		zap.String("spaceId", t.spaceId), zap.String("treeId", id), zap.String("peerId", peerId))
}

// logParked logs a tree parked for retry at the level its failure
// deserves.
func (t *treeSyncerAdapter) logParked(peerId, id string, err error) {
	fields := []zap.Field{zap.String("spaceId", t.spaceId), zap.String("treeId", id), zap.String("peerId", peerId)}
	switch {
	case errors.Is(err, list.ErrNoReadKey):
		// Expected long-lived state, not a failure: the tree's
		// changes are stored but this account holds no read key
		// yet (access pending or revoked). Recovery logs "parked
		// tree recovered" once the key arrives.
		if held, ok := t.noKeyLog.Allow(); ok {
			t.log.Info("tree parked: no read key", append(fields, logx.Held(held))...)
		}
	case peerBusy(err):
		// The peer is still turning requests away after the
		// retries; nothing is wrong with the tree.
		if held, ok := t.busyLog.Allow(); ok {
			t.log.Info("tree parked: peer busy", append(fields, logx.Held(held), zap.Error(err))...)
		}
	default:
		t.log.Warn("tree sync failed; parked for retry", append(fields, zap.Error(err))...)
	}
}

// recovered clears a parked id and logs the recovery.
func (t *treeSyncerAdapter) recovered(peerId, id string) {
	if recovered, _ := t.clearPending(id); recovered {
		t.log.Info("parked tree recovered",
			zap.String("spaceId", t.spaceId), zap.String("treeId", id),
			zap.String("peerId", peerId))
	}
}

// reportFetched reports a tree fetched from peerId with its heads.
func (t *treeSyncerAdapter) reportFetched(peerId, id string, tree objecttree.ObjectTree) {
	if t.onFetched == nil || tree == nil {
		return
	}
	tree.Lock()
	heads := slices.Clone(tree.Heads())
	tree.Unlock()
	t.onFetched(peerId, id, heads)
}

// logPass logs what a pass of the sync job did.
func (t *treeSyncerAdapter) logPass(msg string, n int, start time.Time, fields ...zap.Field) {
	t.log.Info(msg, append(fields, zap.String("spaceId", t.spaceId), zap.Int("trees", n), zap.Duration("dur", time.Since(start)))...)
}

// askPeer runs ask under a slot of peerId's request budget, shared with
// the rounds of every other space; first takes the budget's reserved
// slot when the rest are in use (peerLimit.acquire). A peer that turns
// the request away without looking at the tree — over its request cap,
// or already serving this tree to us — is asked again after a short
// wait, the slot returned meanwhile.
func (t *treeSyncerAdapter) askPeer(ctx context.Context, peerId string, first bool, ask func() error) error {
	limit := t.limits.of(peerId)
	backoff := getTreeBackoff
	for attempt := 0; ; attempt++ {
		slot, err := limit.acquire(ctx, first)
		if err != nil {
			return err
		}
		err = ask()
		limit.release(slot, peerTooMany(err))
		if !peerBusy(err) || attempt >= getTreeRetries {
			return err
		}
		select {
		case <-time.After(backoff):
			backoff *= 2
		case <-ctx.Done():
			return err
		}
		// Both may have been ready: a finished round asks nothing more.
		if ctx.Err() != nil {
			return err
		}
	}
}

// getTree resolves a tree through the registry, which fetches it when
// it is missing locally. A tree that may be fetched holds a slot of the
// peer's request budget until it is fetched and replayed (the registry
// does both in one step), the reserved slot when first; a tree known
// to be local takes none.
func (t *treeSyncerAdapter) getTree(ctx context.Context, peerId, id string, opts syncOneOpts) (tree objecttree.ObjectTree, err error) {
	peerCtx := peer.CtxWithPeerId(ctx, peerId)
	if !opts.mayFetch {
		return t.registry.GetTree(peerCtx, t.spaceId, id)
	}
	err = t.askPeer(ctx, peerId, opts.first, func() error {
		tree, err = t.registry.GetTree(peerCtx, t.spaceId, id)
		return err
	})
	return tree, err
}

// fetchTree fetches a missing tree into storage under the peer's
// request budget and reports its root changeType, and whether it was
// in storage already.
func (t *treeSyncerAdapter) fetchTree(ctx context.Context, peerId, id string) (changeType string, local bool, err error) {
	err = t.askPeer(ctx, peerId, false, func() error {
		fctx, cancel := context.WithTimeout(ctx, fetchTimeout)
		defer cancel()
		changeType, local, err = t.fetcher.fetch(fctx, peerId, id)
		return err
	})
	return changeType, local, err
}

// roundFirst picks, from the ids a round works on and has not handled
// yet, the ones the registry wants handled before the rest; the round's
// dedup then skips them at their own position. The diff orders ids by
// hash, so on a large space a tree needed early (the spaceIndex, which
// carries the space name) would otherwise wait behind an arbitrary
// share of the whole space — whether it is missing, changed or parked.
// An id outside the round's lists is left out: the order changes, the
// work does not.
func (t *treeSyncerAdapter) roundFirst(ctx context.Context, seen map[string]struct{}, lists ...[]string) []string {
	total := 0
	for _, ids := range lists {
		total += len(ids)
	}
	if total < 2 {
		return nil
	}
	first := t.registry.PullFirst(ctx, t.spaceId)
	if len(first) == 0 {
		return nil
	}
	// A device that holds the space names every definition it has; the
	// lists it is matched against can be the whole space.
	inRound := make(map[string]struct{}, total)
	for _, ids := range lists {
		for _, id := range ids {
			inRound[id] = struct{}{}
		}
	}
	var out []string
	for _, id := range first {
		if _, done := seen[id]; done {
			continue
		}
		if _, ok := inRound[id]; ok {
			out = append(out, id)
		}
	}
	return out
}

func (t *treeSyncerAdapter) nowTime() time.Time {
	if t.now != nil {
		return t.now()
	}
	return time.Now()
}

// pendingIds snapshots the parked-tree ids eligible for retry right now
// (no active backoff, or backoff elapsed).
func (t *treeSyncerAdapter) pendingIds() []string {
	now := t.nowTime()
	t.parked.mu.Lock()
	defer t.parked.mu.Unlock()
	if len(t.parked.trees) == 0 {
		return nil
	}
	out := make([]string, 0, len(t.parked.trees))
	for id, entry := range t.parked.trees {
		if entry.retryAt.IsZero() || !now.Before(entry.retryAt) {
			out = append(out, id)
		}
	}
	return out
}

// pendingCount reports the parked-set size.
func (t *treeSyncerAdapter) pendingCount() int { return t.parked.count() }

// syncingCount reports the trees queued on the sync job, plus the ones
// a round has named and not yet handed over or handled inline: a
// fetched tree is in storage before its replay ends, so until then it
// is as unmaterialized as a parked one. The round's own count is read
// first: a round queues its trees on the job before it stops counting
// them.
func (t *treeSyncerAdapter) syncingCount() int {
	held := int(t.syncing.Load())
	return held + t.job.count()
}

// parkedMissing reports whether id is parked as missing locally: its
// retry may fetch.
func (t *treeSyncerAdapter) parkedMissing(id string) bool {
	t.parked.mu.Lock()
	defer t.parked.mu.Unlock()
	return t.parked.trees[id].missing
}

// isBackedOff reports whether id is currently parked with an active
// retry backoff deadline after now.
func (t *treeSyncerAdapter) isBackedOff(id string, now time.Time) bool {
	t.parked.mu.Lock()
	defer t.parked.mu.Unlock()
	cur, ok := t.parked.trees[id]
	return ok && !cur.retryAt.IsZero() && now.Before(cur.retryAt)
}

// markPending parks id without changing its failure count or backoff
// (used when a round stops before reaching id, or when a diff re-offers
// a backed-off id); an id already marked missing stays so.
func (t *treeSyncerAdapter) markPending(id string, missing bool) {
	t.parked.mu.Lock()
	cur := t.parked.trees[id]
	cur.missing = cur.missing || missing
	t.parked.trees[id] = cur
	t.parked.mu.Unlock()
}

// failPending parks id after a fetch or materialization error, backing
// off exponentially across rounds (immediately on closed-store errors,
// from the second consecutive failure on transient errors).
func (t *treeSyncerAdapter) failPending(id string, missing bool, err error) {
	closedStore := isClosedStoreErr(err)
	now := t.nowTime()
	t.parked.mu.Lock()
	cur := t.parked.trees[id]
	cur.missing = cur.missing || missing
	cur.failures++
	if wait := parkedBackoff(cur.failures, closedStore); wait > 0 {
		cur.retryAt = now.Add(wait)
	}
	t.parked.trees[id] = cur
	t.parked.mu.Unlock()
}

// clearPending removes id from the parked set, reporting whether it
// was there (a recovery, worth logging) and whether it was missing
// locally when parked.
func (t *treeSyncerAdapter) clearPending(id string) (recovered, missing bool) {
	t.parked.mu.Lock()
	defer t.parked.mu.Unlock()
	cur, recovered := t.parked.trees[id]
	if recovered {
		delete(t.parked.trees, id)
	}
	return recovered, cur.missing
}

// parkUnfinished parks the missing trees the closed sync job still
// holds: a tree fetched and not materialized is in storage without being
// in the projection, and no later diff names it.
func (t *treeSyncerAdapter) parkUnfinished() {
	for _, id := range t.job.unfinishedMissing() {
		t.markPending(id, true)
	}
}

// record stores the latest per-peer snapshot and fires the
// onRound callback. Overwrites any prior row for peerId — only
// the most recent round is retained.
func (t *treeSyncerAdapter) record(out PeerRoundOutcome) {
	if out.PeerId == "" {
		return
	}
	t.parked.mu.Lock()
	pendingCount := len(t.parked.trees)
	t.parked.mu.Unlock()
	now := t.nowTime()
	readSettled := out.Err == nil && out.ReadSettled && pendingCount == 0

	t.statsMu.Lock()
	if t.allowPush != nil {
		allowed := t.allowPush(out.PeerId)
		if out.Gated == allowed {
			if !allowed {
				if prev, ok := t.stats[out.PeerId]; ok && !prev.Gated {
					prev.ReadSettled = false
					prev.LastComparedAt = time.Time{}
					t.stats[out.PeerId] = prev
				}
			}
			t.statsMu.Unlock()
			return
		}
	}
	prev := t.stats[out.PeerId]
	if out.Gated && out.Round > 0 && out.Round < t.gatedMaxRound[out.PeerId] {
		t.statsMu.Unlock()
		return
	}
	if t.withheld == nil {
		t.withheld = make(map[string]int)
	}
	if t.gatedMaxRound == nil {
		t.gatedMaxRound = make(map[string]uint64)
	}
	if t.peerSeq == nil {
		t.peerSeq = make(map[string]uint64)
	}
	if out.Gated {
		if out.Round > t.gatedMaxRound[out.PeerId] {
			t.gatedMaxRound[out.PeerId] = out.Round
		}
		if out.Compared {
			t.withheld[out.PeerId] = out.Changed
		} else {
			out.Changed = t.withheld[out.PeerId]
		}
	} else {
		t.withheld[out.PeerId] = 0
		out.Round = 0
	}
	t.peerSeq[out.PeerId]++
	out.Seq = t.peerSeq[out.PeerId]
	snap := PeerSyncSnapshot{
		LastSyncAt:  now,
		PeerId:      out.PeerId,
		Round:       out.Round,
		New:         out.New,
		Changed:     out.Changed,
		Pending:     pendingCount,
		ReadSettled: readSettled,
		Gated:       out.Gated,
	}
	if out.Compared {
		if readSettled {
			if !out.StartedAt.IsZero() {
				snap.LastComparedAt = out.StartedAt
			} else {
				snap.LastComparedAt = now
			}
		}
	} else if !out.Gated || prev.Gated {
		snap.LastComparedAt = prev.LastComparedAt
	}
	if out.Err != nil {
		snap.LastErr = out.Err.Error()
	}
	t.stats[out.PeerId] = snap
	t.pruneStatsLocked(out.PeerId)
	t.statsMu.Unlock()
	if t.onRound != nil {
		t.onRound(out)
	}
}

// maxPeerStats caps the peers the syncer keeps rows for.
const maxPeerStats = 64

// pruneStatsLocked drops the rows of peers keepPeer no longer names,
// then the least recently synced rows over maxPeerStats. current, the
// peer just recorded, stays.
func (t *treeSyncerAdapter) pruneStatsLocked(current string) {
	if t.keepPeer != nil {
		for id := range t.stats {
			if id != current && !t.keepPeer(id) {
				t.dropPeerLocked(id)
			}
		}
	}
	if len(t.stats) <= maxPeerStats {
		return
	}
	rows := slices.SortedFunc(maps.Values(t.stats), func(a, b PeerSyncSnapshot) int {
		return a.LastSyncAt.Compare(b.LastSyncAt)
	})
	for _, row := range rows[:len(rows)-maxPeerStats] {
		if row.PeerId != current {
			t.dropPeerLocked(row.PeerId)
		}
	}
}

func (t *treeSyncerAdapter) dropPeerLocked(peerId string) {
	delete(t.stats, peerId)
	delete(t.withheld, peerId)
	delete(t.gatedMaxRound, peerId)
	delete(t.peerSeq, peerId)
}

func (t *treeSyncerAdapter) isCurrentRound(out PeerRoundOutcome) bool {
	t.statsMu.Lock()
	defer t.statsMu.Unlock()
	if t.peerSeq[out.PeerId] != out.Seq {
		return false
	}
	if t.allowPush != nil && t.allowPush(out.PeerId) == out.Gated {
		return false
	}
	return true
}

// Stats returns a copy of the per-peer snapshot map. Cheap: the map
// holds at most maxPeerStats rows.
func (t *treeSyncerAdapter) Stats() []PeerSyncSnapshot {
	t.statsMu.Lock()
	defer t.statsMu.Unlock()
	if len(t.stats) == 0 {
		return nil
	}
	out := make([]PeerSyncSnapshot, 0, len(t.stats))
	for _, s := range t.stats {
		if t.allowPush != nil && !s.Gated && !t.allowPush(s.PeerId) {
			s.ReadSettled = false
			s.LastComparedAt = time.Time{}
		}
		out = append(out, s)
	}
	return out
}

// namedIds returns the ids of the lists, each once.
func namedIds(lists ...[]string) map[string]struct{} {
	n := 0
	for _, ids := range lists {
		n += len(ids)
	}
	out := make(map[string]struct{}, n)
	for _, ids := range lists {
		for _, id := range ids {
			out[id] = struct{}{}
		}
	}
	return out
}

// treeGone reports a tree deleted on this device: nothing to sync.
func treeGone(err error) bool {
	return errors.Is(err, spacestorage.ErrTreeStorageAlreadyDeleted)
}

func isClosedStoreErr(err error) bool {
	return errors.Is(err, ErrSpaceClosing) ||
		errors.Is(err, anystore.ErrCollectionClosed) ||
		errors.Is(err, anystore.ErrDBIsClosed) ||
		errors.Is(err, anystorev1.ErrDBIsClosed) ||
		errors.Is(err, ocache.ErrClosed) ||
		errors.Is(err, ocache2.ErrClosed) ||
		errors.Is(err, errStorageClosed)
}

func parkedBackoff(failures int, closedStore bool) time.Duration {
	step := failures - 2
	if closedStore {
		step = failures - 1
	}
	if step < 0 || parkedRetryBase <= 0 {
		return 0
	}
	d := parkedRetryBase
	for range step {
		if d >= parkedRetryMax {
			return parkedRetryMax
		}
		d *= 2
	}
	return min(d, parkedRetryMax)
}

// eachOf runs fn over items, in order, on up to workers goroutines, and
// returns when every call has returned.
func eachOf[T any](items []T, workers int, fn func(T)) {
	workers = min(workers, len(items))
	if workers <= 1 {
		for _, it := range items {
			fn(it)
		}
		return
	}
	var (
		wg   sync.WaitGroup
		next atomic.Int64
	)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1)) - 1
				if i >= len(items) {
					return
				}
				fn(items[i])
			}
		}()
	}
	wg.Wait()
}
