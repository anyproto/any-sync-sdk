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

type syncItemSnap struct {
	primary peer.Peer
	peers   []peer.Peer
	kind    syncKind
	first   bool
	fetched bool
	local   bool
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

type syncJob struct {
	ctx           context.Context
	t             *treeSyncerAdapter
	cancel        context.CancelFunc
	wake          chan struct{}
	drained       chan struct{}
	items         map[string]*syncItem
	seq           uint64
	inlineActive  int
	retainedCount int
	mu            sync.Mutex
	running       bool
	closed        bool
	tryClosing    bool
}

func newSyncJob(t *treeSyncerAdapter) *syncJob {
	ctx, cancel := context.WithCancel(context.Background())
	return &syncJob{
		t:      t,
		ctx:    ctx,
		cancel: cancel,
		wake:   make(chan struct{}, 1),
		items:  map[string]*syncItem{},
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
	if j.items == nil {
		j.items = make(map[string]*syncItem)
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
	if len(out) == 0 || j.closed || j.tryClosing {
		return out
	}
	if !j.running {
		j.running = true
		go j.loop()
	}
	select {
	case j.wake <- struct{}{}:
	default:
	}
	return out
}

// wait returns once every item is handled, or the caller's context
// ends (its error), or the job closes (nil: the space is going away).
func (j *syncJob) wait(ctx context.Context, items []*syncItem) error {
	for _, it := range items {
		select {
		case <-it.done:
		case <-ctx.Done():
			return ctx.Err()
		case <-j.ctx.Done():
			return nil
		}
	}
	return nil
}

// count reports the queued trees, the ones in flight and any retained
// count from an interrupted job close included.
func (j *syncJob) count() int {
	j.mu.Lock()
	defer j.mu.Unlock()
	return len(j.items) + j.retainedCount
}

// close ends the job and waits for its workers and any inline rounds.
// Items left in the queue stay counted via retainedCount while their
// peer/item pointers are released (App.SyncingTreeCount).
func (j *syncJob) close() {
	j.mu.Lock()
	j.closed = true
	var wait <-chan struct{}
	if j.running || j.inlineActive > 0 {
		if j.drained == nil {
			j.drained = make(chan struct{})
		}
		wait = j.drained
	}
	j.mu.Unlock()
	j.cancel()
	if wait != nil {
		<-wait
	}
	j.mu.Lock()
	if len(j.items) > 0 {
		j.retainedCount += len(j.items)
		j.items = nil
	}
	j.mu.Unlock()
}

// stopNewWork marks the job closed and cancels its context without
// suppressing close()'s drain wait (used to pre-close syncers created
// during shutdown while CloseSyncJobs joins their workers).
func (j *syncJob) stopNewWork() {
	j.mu.Lock()
	j.closed = true
	j.mu.Unlock()
	j.cancel()
}

// beginTryClose fences new sync work while an idle TTL TryClose checks
// whether commonspace can close; returns false immediately when a worker
// or inline round is active so ocache restores entryStateActive without
// blocking in-flight rounds.
func (j *syncJob) beginTryClose() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.running || j.inlineActive > 0 || j.tryClosing {
		return false
	}
	j.tryClosing = true
	return true
}

func (j *syncJob) endTryClose(closed bool) {
	j.mu.Lock()
	j.tryClosing = false
	if closed {
		j.closed = true
		if len(j.items) > 0 {
			j.retainedCount += len(j.items)
			j.items = nil
		}
	}
	j.mu.Unlock()
	if closed {
		j.cancel()
	}
}

func (j *syncJob) enterInline() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed || j.tryClosing {
		return false
	}
	j.inlineActive++
	return true
}

func (j *syncJob) leaveInline() {
	j.mu.Lock()
	j.inlineActive--
	if j.inlineActive == 0 && !j.running && j.drained != nil {
		close(j.drained)
		j.drained = nil
	}
	j.mu.Unlock()
}

func (j *syncJob) loop() {
	defer func() {
		j.mu.Lock()
		j.running = false
		if j.inlineActive == 0 && j.drained != nil {
			close(j.drained)
			j.drained = nil
		}
		j.mu.Unlock()
	}()
	for j.ctx.Err() == nil {
		if j.pass() {
			continue
		}
		select {
		case <-j.wake:
		case <-j.ctx.Done():
		}
	}
}

// pass works through what is queued, group by group, and reports
// whether there was anything.
func (j *syncJob) pass() (worked bool) {
	t := j.t
	ps := &passState{}
	for i := 0; i < 2; i++ {
		first := j.takeFirst()
		if len(first) == 0 {
			break
		}
		worked = true
		j.each(first, 1, func(it *syncItem) { j.handle(it, ps) })
	}
	if missing := j.take(func(it *syncItem) bool { return it.kind == syncMissing && !it.fetched }); len(missing) > 0 {
		worked = true
		start := time.Now()
		j.each(missing, treeFetchWorkers, func(it *syncItem) { j.fetch(it, ps) })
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
		j.each(defs, 1, func(it *syncItem) { j.materialize(it, false, ps) })
		j.each(rest, treeSyncWorkers, func(it *syncItem) { j.materialize(it, true, ps) })
		t.logPass("materialized fetched trees", len(fetched), start, zap.Int("definitions", len(defs)))
	}
	for _, kind := range []syncKind{syncChanged, syncRetry} {
		if items := j.take(func(it *syncItem) bool { return it.kind == kind }); len(items) > 0 {
			worked = true
			j.each(items, 1, func(it *syncItem) { j.handle(it, ps) })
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
func (j *syncJob) takeFirst() []*syncItem {
	if j.count() < 2 {
		return nil
	}
	first := j.t.registry.PullFirst(j.ctx, j.t.spaceId)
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
// every call has returned; a closing job runs nothing more.
func (j *syncJob) each(items []*syncItem, workers int, fn func(*syncItem)) {
	eachOf(items, workers, func(it *syncItem) {
		if j.ctx.Err() != nil {
			return
		}
		j.mu.Lock()
		it.busy = true
		j.mu.Unlock()
		fn(it)
	})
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

func (j *syncJob) snapshotItem(it *syncItem) syncItemSnap {
	j.mu.Lock()
	snap := syncItemSnap{
		primary: it.peer,
		peers:   slices.Clone(it.peers),
		kind:    it.kind,
		first:   it.first,
		fetched: it.fetched,
		local:   it.local,
	}
	j.mu.Unlock()
	return snap
}

// handle syncs one tree in one step, the way a round did on its own:
// fetched when missing, loaded and pinged otherwise.
func (j *syncJob) handle(it *syncItem, ps *passState) {
	snap := j.snapshotItem(it)
	mayFetch := snap.kind == syncMissing || j.t.parkedMissing(it.id)
	if err := ps.closedErr(); err != nil {
		j.t.failPending(it.id, mayFetch, err)
		j.finish(it)
		return
	}
	res := j.t.syncOne(j.ctx, snap.primary, it.id, syncOneOpts{
		mayFetch: mayFetch,
		first:    snap.first,
	})
	if !res.handled {
		return
	}
	if res.storeClosed != nil {
		ps.noteClosed(res.storeClosed)
	} else if res.tree != nil {
		after := j.snapshotItem(it)
		j.t.synced(j.ctx, after.primary, after.peers, it.id, res.tree, res.fetched || after.fetched)
	}
	j.finish(it)
}

// fetch brings one missing tree into storage. A failure parks the tree
// for a retry; a tree deleted meanwhile has nothing to sync; success
// leaves the item queued as fetched.
func (j *syncJob) fetch(it *syncItem, ps *passState) {
	t := j.t
	if err := ps.closedErr(); err != nil {
		t.failPending(it.id, true, err)
		j.finish(it)
		return
	}
	peerId := j.snapshotItem(it).primary.Id()
	changeType, local, err := t.fetchTree(j.ctx, peerId, it.id)
	if err != nil {
		if j.ctx.Err() != nil {
			return
		}
		if treeGone(err) {
			t.gone(peerId, it.id)
		} else {
			t.failPending(it.id, true, err)
			if !isClosedStoreErr(err) || ps.noteClosed(err) {
				t.logParked(peerId, it.id, err)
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
func (j *syncJob) materialize(it *syncItem, release bool, ps *passState) {
	t := j.t
	if err := ps.closedErr(); err != nil {
		t.failPending(it.id, false, err)
		j.finish(it)
		return
	}
	snap := j.snapshotItem(it)
	peerId := snap.primary.Id()
	tree, err := t.registry.GetTree(j.ctx, t.spaceId, it.id)
	if err != nil {
		if j.ctx.Err() != nil {
			return
		}
		if treeGone(err) {
			t.gone(peerId, it.id)
		} else {
			t.failPending(it.id, false, err)
			if !isClosedStoreErr(err) || ps.noteClosed(err) {
				t.logParked(peerId, it.id, err)
			}
		}
		j.finish(it)
		return
	}
	t.recovered(peerId, it.id)
	after := j.snapshotItem(it)
	wasFetched := !after.local && !snap.local
	t.synced(j.ctx, after.primary, after.peers, it.id, tree, wasFetched)
	if release && wasFetched {
		t.registry.ReleaseTree(t.spaceId, it.id)
	}
	j.finish(it)
}
