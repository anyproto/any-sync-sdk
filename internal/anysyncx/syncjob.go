package anysyncx

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/anyproto/any-sync/net/peer"
	"go.uber.org/zap"
)

// The sync job: one loop per space syncs the trees its headsync rounds
// name, in passes, under the space's lifetime.
//
// A round (SyncAll) finds the trees missing or changed against a peer.
// Handled within the round, the work was paced by the caller: a
// periodic round is time-boxed to a minute, so a backlog of thousands
// spanned many rounds with an idle diff between each, and a round a
// caller kicked with a short context parked every tree it had not
// reached when the context ended. So a round queues its trees on the
// space's job and waits for them for as long as its caller lets it;
// the job goes on until the queue is empty.
//
// A pass handles the queue in groups, each done before the next starts:
//
//  1. the trees the registry names first (SpaceRegistry.PullFirst) —
//     the spaceIndex, the bundle roots it lists, the local definitions
//     — one at a time, each fetched and materialized in one step. Asked
//     twice: handling the spaceIndex can add bundle roots to the answer.
//  2. the other missing trees, fetched into storage (treefetch.go)
//     treeFetchWorkers at a time, nothing materialized. The root read on
//     the way in says what each tree is.
//  3. the fetched trees whose root is a type or a collection
//     (SpaceRegistry.PullFirstTypes), materialized one at a time.
//  4. the other fetched trees, materialized treeSyncWorkers (one) at a
//     time: a replay is a write transaction on the projection store,
//     whose single writer serializes them anyway.
//  5. the changed trees, loaded and pinged with a full-sync request.
//  6. the retries of trees parked by earlier failures.
//
// Within a pass no object the pass fetched replays ahead of a type or
// collection it fetched, and no such definition replays next to a tree
// that may look it up: that is what keeps the apply gate's parking
// (crdt.md § Datasets) for the cases the job cannot see — a tree a
// peer's head update pulls on its own, a definition arriving in a
// later pass, a bundle root (an object that declares a type) handled
// in group 1 or, when the spaceIndex does not list it yet, in group 4.

// treeFetchWorkers bounds the trees one pass fetches at once. A fetch is
// a round trip to the peer and a storage write, nothing else, so the
// peer's request budget (peerLimits) is what paces it; this only caps
// the goroutines.
var treeFetchWorkers = 8

// fetchTimeout bounds one tree request. A tree cut short keeps what
// arrived: its storage was created on the first answer, so a later
// pass finds it local and the ping completes it.
var fetchTimeout = 2 * time.Minute

// syncKind is why a round queued a tree.
type syncKind uint8

const (
	// syncMissing: the diff found the tree on the peer only.
	syncMissing syncKind = iota
	// syncChanged: both sides have it with different heads.
	syncChanged
	// syncRetry: an earlier round parked it.
	syncRetry
)

// syncItem is one queued tree. One per id: rounds that overlap queue
// much the same trees, and each waits for the same item.
type syncItem struct {
	id string
	// peer is the one the tree is fetched from: the latest round's,
	// until the fetch starts. peers are every round's, the ones a local
	// tree is pinged with.
	peer  peer.Peer
	peers []peer.Peer
	// seq orders the items the way rounds queued them.
	seq uint64
	// changeType is the root's change type once fetched.
	changeType string
	// done is closed when the item is handled: materialized, parked or
	// skipped. finished says so.
	done     chan struct{}
	finished bool

	kind syncKind
	// busy: a worker is on it. first: the registry named it first.
	busy, first bool
	// fetched: the tree is in storage, not yet materialized (with
	// changeType set). local: it was in storage before the pass looked —
	// a tree the diff names as missing that this device holds as its
	// root alone — so the peer may hold changes to pull.
	fetched, local bool
}

type passState struct {
	storeClosed error
	mu          sync.Mutex
}

func (p *passState) closedErr() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.storeClosed
}

func (p *passState) noteClosed(err error) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.storeClosed != nil {
		return false
	}
	p.storeClosed = err
	return true
}

type syncItemSnap struct {
	peer  peer.Peer
	peers []peer.Peer
	kind  syncKind
	first bool
	local bool
}

type roundGate struct {
	inlineCtx context.Context
	waitCtx   context.Context
}

type syncJob struct {
	ctx          context.Context
	inlineCtx    context.Context
	waitCtx      context.Context
	t            *treeSyncerAdapter
	cancel       context.CancelFunc
	inlineCancel context.CancelFunc
	waitCancel   context.CancelFunc
	passCancel   context.CancelFunc
	wake         chan struct{}
	drainCh      chan struct{}
	drainSem     chan struct{}
	items        map[string]*syncItem
	seq          uint64
	roundActive  int
	inlineActive int
	mu           sync.Mutex
	running      bool
	paused       bool
	closed       bool
}

func newSyncJob(t *treeSyncerAdapter) *syncJob {
	ctx, cancel := context.WithCancel(context.Background())
	inlineCtx, inlineCancel := context.WithCancel(ctx)
	waitCtx, waitCancel := context.WithCancel(ctx)
	return &syncJob{
		ctx:          ctx,
		inlineCtx:    inlineCtx,
		waitCtx:      waitCtx,
		t:            t,
		cancel:       cancel,
		inlineCancel: inlineCancel,
		waitCancel:   waitCancel,
		wake:         make(chan struct{}, 1),
		drainSem:     make(chan struct{}, 1),
		items:        map[string]*syncItem{},
	}
}

// add queues a round's trees — in the order given, missing and changed
// ids first, then the parked ones, an id once — and returns the items
// the round waits for: the whole queue, in queue order. A tree in
// storage but not yet in the projection is one the diff no longer
// names, so a round that waited for its own trees alone would report
// a space synced while the job still holds its trees. A tree already
// queued is shared; a queued retry the diff now offers becomes a fetch
// or a ping, and a tree not yet being fetched is fetched from the
// latest round's peer.
func (j *syncJob) add(p peer.Peer, existing, missing, parked []string) []*syncItem {
	now := j.t.nowTime()
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return nil
	}
	seen := make(map[string]struct{}, len(existing)+len(missing)+len(parked))
	queue := func(ids []string, kind syncKind) {
		for _, id := range ids {
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			if j.t.isBackedOff(id, now) {
				j.t.markPending(id, kind == syncMissing)
				continue
			}
			it, ok := j.items[id]
			if !ok {
				j.seq++
				it = &syncItem{id: id, kind: kind, peer: p, peers: []peer.Peer{p}, seq: j.seq, done: make(chan struct{})}
				j.items[id] = it
				continue
			}
			if !slices.ContainsFunc(it.peers, func(q peer.Peer) bool { return q.Id() == p.Id() }) {
				it.peers = append(it.peers, p)
			}
			if !it.busy && !it.fetched {
				it.peer = p
				if it.kind == syncRetry {
					it.kind = kind
				}
			}
		}
	}
	queue(missing, syncMissing)
	queue(existing, syncChanged)
	queue(parked, syncRetry)
	out := make([]*syncItem, 0, len(j.items))
	for _, it := range j.items {
		out = append(out, it)
	}
	slices.SortFunc(out, func(a, b *syncItem) int { return int(a.seq - b.seq) })
	if len(out) == 0 || j.closed || j.paused {
		return out
	}
	if !j.running {
		j.startLoopLocked()
	}
	select {
	case j.wake <- struct{}{}:
	default:
	}
	return out
}

func (j *syncJob) startLoopLocked() {
	passCtx, passCancel := context.WithCancel(j.ctx)
	j.passCancel = passCancel
	j.running = true
	go j.loop(passCtx, passCancel)
}

// wait returns once every item is handled, or the caller's context
// ends (its error), or the active round/job closes (nil: the space is going away).
func (j *syncJob) wait(ctx, roundCtx context.Context, items []*syncItem) error {
	for _, it := range items {
		select {
		case <-it.done:
		case <-ctx.Done():
			return ctx.Err()
		case <-roundCtx.Done():
			return nil
		}
	}
	return nil
}

// count reports the queued trees, the ones in flight included.
func (j *syncJob) count() int {
	j.mu.Lock()
	defer j.mu.Unlock()
	return len(j.items)
}

// unfinishedMissing lists the queued trees the diff named as missing
// that were not handled.
func (j *syncJob) unfinishedMissing() []string {
	j.mu.Lock()
	defer j.mu.Unlock()
	var out []string
	for id, it := range j.items {
		if it.kind == syncMissing && !it.finished {
			out = append(out, id)
		}
	}
	return out
}

// abort marks the job closed and cancels its context without blocking.
func (j *syncJob) abort() {
	j.mu.Lock()
	j.closed = true
	j.mu.Unlock()
	j.cancel()
}

func (j *syncJob) notifyDrainLocked() {
	if j.drainCh != nil {
		close(j.drainCh)
		j.drainCh = nil
	}
}

func (j *syncJob) waitDrain(ctx context.Context, readyLocked func() bool) error {
	for {
		j.mu.Lock()
		if readyLocked() {
			j.mu.Unlock()
			return nil
		}
		ch := j.drainCh
		if ch == nil {
			ch = make(chan struct{})
			j.drainCh = ch
		}
		j.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// drainForEvict pauses new work, cancels the active pass/round, and
// waits for running workers and SyncAll rounds to finish while the space
// remains reachable in ocache. It returns a release func to run after
// ocache removal: if RemoveSame closed the wrapper, abort() has sealed
// the job; if RemoveSame did not close it (e.g. ctx expired first),
// release unpauses and resumes the job so the cached space stays healthy.
func (j *syncJob) drainForEvict(ctx context.Context) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case j.drainSem <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	j.mu.Lock()
	if !j.closed {
		j.paused = true
	}
	passCancel := j.passCancel
	inlineCancel := j.inlineCancel
	j.mu.Unlock()

	if passCancel != nil {
		passCancel()
	}
	if inlineCancel != nil {
		inlineCancel()
	}

	resumeIfLive := func() {
		j.mu.Lock()
		j.paused = false
		if !j.closed {
			if j.inlineCtx.Err() != nil {
				j.inlineCtx, j.inlineCancel = context.WithCancel(j.ctx)
			}
			if j.waitCtx.Err() != nil {
				j.waitCtx, j.waitCancel = context.WithCancel(j.ctx)
			}
			if !j.running && len(j.items) > 0 {
				j.startLoopLocked()
			}
		}
		j.mu.Unlock()
		<-j.drainSem
	}

	if err := j.waitDrain(ctx, func() bool {
		return !j.running && j.inlineActive == 0
	}); err != nil {
		resumeIfLive()
		return nil, err
	}

	j.mu.Lock()
	waitCancel := j.waitCancel
	j.mu.Unlock()
	if waitCancel != nil {
		waitCancel()
	}

	if err := j.waitDrain(ctx, func() bool {
		return j.roundActive == 0
	}); err != nil {
		resumeIfLive()
		return nil, err
	}

	var once sync.Once
	return func() { once.Do(resumeIfLive) }, nil
}

// close ends the job and waits for its workers and any active SyncAll rounds.
// Items left in the queue stay counted: a tree fetched and not
// materialized is in storage without being in the projection, and the
// close-time watermark gate reads the count (App.SyncingTreeCount).
func (j *syncJob) close() {
	j.mu.Lock()
	j.closed = true
	j.mu.Unlock()
	j.cancel()
	_ = j.waitDrain(context.Background(), func() bool {
		return !j.running && j.inlineActive == 0 && j.roundActive == 0
	})
}

func (j *syncJob) enterRound() (roundGate, bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed || j.paused {
		return roundGate{}, false
	}
	j.roundActive++
	return roundGate{
		inlineCtx: j.inlineCtx,
		waitCtx:   j.waitCtx,
	}, true
}

func (j *syncJob) leaveRound() {
	j.mu.Lock()
	j.roundActive--
	if j.roundActive == 0 {
		j.notifyDrainLocked()
	}
	j.mu.Unlock()
}

func (j *syncJob) enterInline() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed || j.paused {
		return false
	}
	j.inlineActive++
	return true
}

func (j *syncJob) leaveInline() {
	j.mu.Lock()
	j.inlineActive--
	if j.inlineActive == 0 {
		j.notifyDrainLocked()
	}
	j.mu.Unlock()
}

func (j *syncJob) loop(passCtx context.Context, passCancel context.CancelFunc) {
	defer func() {
		passCancel()
		j.mu.Lock()
		j.running = false
		j.passCancel = nil
		if !j.closed && !j.paused && len(j.items) > 0 {
			j.startLoopLocked()
		}
		if !j.running {
			j.notifyDrainLocked()
		}
		j.mu.Unlock()
	}()
	for passCtx.Err() == nil {
		if j.pass(passCtx) {
			continue
		}
		select {
		case <-j.wake:
		case <-passCtx.Done():
		}
	}
}

// pass works through what is queued, group by group, and reports
// whether there was anything.
func (j *syncJob) pass(passCtx context.Context) (worked bool) {
	t := j.t
	ps := &passState{}
	for i := 0; i < 2; i++ {
		first := j.takeFirst(passCtx)
		if len(first) == 0 {
			break
		}
		worked = true
		j.each(passCtx, first, 1, func(it *syncItem) { j.handle(passCtx, it, ps) })
	}
	if missing := j.take(func(it *syncItem) bool { return it.kind == syncMissing && !it.fetched }); len(missing) > 0 {
		worked = true
		start := time.Now()
		j.each(passCtx, missing, treeFetchWorkers, func(it *syncItem) { j.fetch(passCtx, it, ps) })
		t.logPass("fetched missing trees", len(missing), start)
	}
	if fetched := j.take(func(it *syncItem) bool { return it.fetched }); len(fetched) > 0 {
		worked = true
		start := time.Now()
		types := t.registry.PullFirstTypes(t.spaceId)
		var defs, rest []*syncItem
		for _, it := range fetched {
			if slices.Contains(types, it.changeType) {
				defs = append(defs, it)
			} else {
				rest = append(rest, it)
			}
		}
		j.each(passCtx, defs, 1, func(it *syncItem) { j.materialize(passCtx, it, false, ps) })
		j.each(passCtx, rest, treeSyncWorkers, func(it *syncItem) { j.materialize(passCtx, it, true, ps) })
		t.logPass("materialized fetched trees", len(fetched), start, zap.Int("definitions", len(defs)))
	}
	for _, kind := range []syncKind{syncChanged, syncRetry} {
		if items := j.take(func(it *syncItem) bool { return it.kind == kind }); len(items) > 0 {
			worked = true
			j.each(passCtx, items, 1, func(it *syncItem) { j.handle(passCtx, it, ps) })
		}
	}
	return worked
}

// take snapshots the queued items pick accepts, in queue order.
func (j *syncJob) take(pick func(*syncItem) bool) []*syncItem {
	j.mu.Lock()
	defer j.mu.Unlock()
	var out []*syncItem
	for _, it := range j.items {
		if pick(it) {
			out = append(out, it)
		}
	}
	slices.SortFunc(out, func(a, b *syncItem) int { return int(a.seq - b.seq) })
	return out
}

// takeFirst picks the queued items the registry names first, in its
// order, each once (a bundle root can be named as the register's and
// as a claimed one). A queue of one has nothing to order and asks
// nothing.
func (j *syncJob) takeFirst(passCtx context.Context) []*syncItem {
	if j.count() < 2 {
		return nil
	}
	first := j.t.registry.PullFirst(passCtx, j.t.spaceId)
	if len(first) == 0 {
		return nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	var out []*syncItem
	seen := make(map[string]struct{}, len(first))
	for _, id := range first {
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		if it, ok := j.items[id]; ok {
			it.first = true
			out = append(out, it)
		}
	}
	return out
}

// each runs fn over items on up to workers goroutines and returns when
// every call has returned; a closing or paused pass runs nothing more.
func (j *syncJob) each(passCtx context.Context, items []*syncItem, workers int, fn func(*syncItem)) {
	eachOf(items, workers, func(it *syncItem) {
		if passCtx.Err() != nil {
			return
		}
		j.mu.Lock()
		it.busy = true
		j.mu.Unlock()
		fn(it)
	})
}

func (j *syncJob) clearBusy(it *syncItem) {
	j.mu.Lock()
	it.busy = false
	j.mu.Unlock()
}

func (j *syncJob) snapshotItem(it *syncItem) syncItemSnap {
	j.mu.Lock()
	defer j.mu.Unlock()
	return syncItemSnap{
		peer:  it.peer,
		peers: slices.Clone(it.peers),
		kind:  it.kind,
		first: it.first,
		local: it.local,
	}
}

// finish takes the item off the queue and releases the rounds waiting
// for it.
func (j *syncJob) finish(it *syncItem) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if it.finished {
		return
	}
	it.finished = true
	delete(j.items, it.id)
	close(it.done)
}

// handle syncs one tree in one step, the way a round did on its own:
// fetched when missing, loaded and pinged otherwise.
func (j *syncJob) handle(passCtx context.Context, it *syncItem, ps *passState) {
	snap := j.snapshotItem(it)
	mayFetch := snap.kind == syncMissing || j.t.parkedMissing(it.id)
	if err := ps.closedErr(); err != nil {
		j.t.failPending(it.id, mayFetch, err)
		j.finish(it)
		return
	}
	res := j.t.syncOne(passCtx, snap.peer, it.id, syncOneOpts{
		mayFetch: mayFetch,
		first:    snap.first,
	})
	if !res.handled {
		j.clearBusy(it)
		return
	}
	if res.storeClosed != nil {
		ps.noteClosed(res.storeClosed)
	} else if res.tree != nil {
		j.t.synced(passCtx, snap.peer, snap.peers, it.id, res.tree, res.fetched)
	}
	j.finish(it)
}

// fetch brings one missing tree into storage. A failure parks the tree
// for a retry; a tree deleted meanwhile has nothing to sync; success
// leaves the item queued as fetched.
func (j *syncJob) fetch(passCtx context.Context, it *syncItem, ps *passState) {
	t := j.t
	snap := j.snapshotItem(it)
	if err := ps.closedErr(); err != nil {
		t.failPending(it.id, true, err)
		j.finish(it)
		return
	}
	changeType, local, err := t.fetchTree(passCtx, snap.peer.Id(), it.id)
	if err != nil {
		if passCtx.Err() != nil {
			j.clearBusy(it)
			return
		}
		if treeGone(err) {
			t.gone(snap.peer.Id(), it.id)
		} else {
			t.failPending(it.id, true, err)
			if !isClosedStoreErr(err) || ps.noteClosed(err) {
				t.logParked(snap.peer.Id(), it.id, err)
			}
		}
		j.finish(it)
		return
	}
	j.mu.Lock()
	it.fetched, it.local, it.changeType, it.busy = true, local, changeType, false
	j.mu.Unlock()
}

// materialize replays one fetched tree into the projection. The load
// takes no request slot and names no peer: the tree is local, and one
// that is not any more (deleted meanwhile) fails and parks rather than
// fetch outside the budget. A tree that was local before the pass is
// pinged like a changed one and stays loaded for the answer; a fetched
// tree is in sync with the peer by construction and is reported as
// such. A fetched object tree is released when release is set: the
// replay was all the job loaded it for. Definitions are not: the
// registry and the type APIs read their collections by name, through
// handles a close would close under them.
func (j *syncJob) materialize(passCtx context.Context, it *syncItem, release bool, ps *passState) {
	t := j.t
	snap := j.snapshotItem(it)
	if err := ps.closedErr(); err != nil {
		t.failPending(it.id, false, err)
		j.finish(it)
		return
	}
	tree, err := t.registry.GetTree(passCtx, t.spaceId, it.id)
	if err != nil {
		if passCtx.Err() != nil {
			j.clearBusy(it)
			return
		}
		if treeGone(err) {
			t.gone(snap.peer.Id(), it.id)
		} else {
			t.failPending(it.id, false, err)
			if !isClosedStoreErr(err) || ps.noteClosed(err) {
				t.logParked(snap.peer.Id(), it.id, err)
			}
		}
		j.finish(it)
		return
	}
	t.recovered(snap.peer.Id(), it.id)
	t.synced(passCtx, snap.peer, snap.peers, it.id, tree, !snap.local)
	if release && !snap.local {
		t.registry.ReleaseTree(t.spaceId, it.id)
	}
	j.finish(it)
}
