package anysyncx

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/nodeconf"
	"github.com/cheggaaa/mb/v3"
	"storj.io/drpc"
)

const (
	reconnectAttemptTimeout    = 10 * time.Second
	reconnectOpenWait          = 3 * time.Second
	reconnectStreamDrainBudget = 50 * time.Millisecond
	reconnectRescanInterval    = 100 * time.Millisecond
)

// reconnector runs sync-node stream recovery on one background worker
// that App.Close cancels and joins.
type reconnector struct {
	app                *App
	wake               *mb.MB[struct{}]
	ctx                context.Context
	cancelCtx          context.CancelFunc
	done               chan struct{}
	ramp               []time.Duration
	maxAttempts        int
	attemptTimeout     time.Duration
	streamDrainTimeout time.Duration
	rescanInterval     time.Duration

	flushMu          sync.Mutex
	mu               sync.Mutex
	minGen           uint64
	wakeSeq          uint64
	handledSeq       uint64
	flushing         bool
	passScanning     bool
	rescanNeeded     bool
	lastPassHadNodes bool
	passCancel       context.CancelFunc
	closed           bool
	started          bool
	joinOnce         sync.Once
}

func newReconnector(a *App) *reconnector {
	ctx, cancel := context.WithCancel(context.Background())
	return &reconnector{
		app:                a,
		wake:               mb.New[struct{}](1),
		ctx:                ctx,
		cancelCtx:          cancel,
		done:               make(chan struct{}),
		ramp:               subscribeRamp,
		maxAttempts:        len(subscribeRamp) + 2,
		attemptTimeout:     reconnectAttemptTimeout,
		streamDrainTimeout: reconnectStreamDrainBudget,
		rescanInterval:     reconnectRescanInterval,
	}
}

func (r *reconnector) start() {
	r.mu.Lock()
	if r.started || r.closed {
		r.mu.Unlock()
		return
	}
	r.started = true
	r.mu.Unlock()
	go r.loop()
}

func (r *reconnector) cancel() {
	r.mu.Lock()
	r.closed = true
	if r.passCancel != nil {
		r.passCancel()
		r.passCancel = nil
	}
	started := r.started
	r.mu.Unlock()
	r.cancelCtx()
	_ = r.wake.Close()
	if !started {
		r.joinOnce.Do(func() { close(r.done) })
	}
}

func (r *reconnector) join() {
	r.cancel()
	<-r.done
}

func (r *reconnector) flushAndReconnect() {
	r.flushMu.Lock()
	defer r.flushMu.Unlock()

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	r.flushing = true
	if r.passCancel != nil {
		r.passCancel()
		r.passCancel = nil
	}
	r.mu.Unlock()

	_ = r.app.Pool().Flush(r.ctx)

	r.mu.Lock()
	r.flushing = false
	if r.closed {
		r.mu.Unlock()
		return
	}
	gen := r.app.stream.nextFlushGen()
	r.minGen = gen
	r.wakeSeq++
	r.mu.Unlock()

	r.app.closeStreamsBefore(r.ctx, gen, r.streamDrainTimeout)
	_ = r.wake.TryAdd(struct{}{})
}

func (r *reconnector) wakeReconnect() {
	r.mu.Lock()
	if r.closed || r.flushing {
		r.mu.Unlock()
		return
	}
	r.minGen = r.app.stream.currentFlushGen()
	r.wakeSeq++
	if r.passCancel != nil {
		r.passCancel()
		r.passCancel = nil
	}
	r.mu.Unlock()
	_ = r.wake.TryAdd(struct{}{})
}

func (r *reconnector) wakeReconnectIfIdle(skipIfHadNodes bool) {
	r.mu.Lock()
	if r.closed || r.flushing || r.wakeSeq > r.handledSeq {
		r.mu.Unlock()
		return
	}
	if r.passScanning {
		r.rescanNeeded = true
		r.mu.Unlock()
		return
	}
	if skipIfHadNodes && r.lastPassHadNodes {
		r.mu.Unlock()
		return
	}
	r.minGen = r.app.stream.currentFlushGen()
	r.wakeSeq++
	r.mu.Unlock()
	_ = r.wake.TryAdd(struct{}{})
}

func (r *reconnector) isIdle() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return !r.flushing && r.passCancel == nil && r.wakeSeq <= r.handledSeq
}

func (r *reconnector) loop() {
	defer r.joinOnce.Do(func() { close(r.done) })
	for {
		if _, err := r.wake.WaitOne(r.ctx); err != nil {
			return
		}
		r.mu.Lock()
		if r.closed {
			r.mu.Unlock()
			return
		}
		if r.flushing || r.wakeSeq <= r.handledSeq {
			r.mu.Unlock()
			continue
		}
		seq := r.wakeSeq
		gen := r.minGen
		r.handledSeq = seq
		r.passScanning = true
		r.rescanNeeded = false
		r.lastPassHadNodes = false
		passCtx, passCancel := context.WithCancel(r.ctx)
		r.passCancel = passCancel
		r.mu.Unlock()

		r.runPass(passCtx, gen)
		passCancel()

		r.mu.Lock()
		r.passScanning = false
		if r.wakeSeq == seq {
			r.passCancel = nil
		}
		r.mu.Unlock()
	}
}

func (r *reconnector) runPass(passCtx context.Context, gen uint64) {
	r.app.closeStreamsBefore(passCtx, gen, r.streamDrainTimeout)

	started := make(map[string]struct{})
	nodeDone := make(chan struct{}, 1)
	var (
		active   atomic.Int32
		wg       sync.WaitGroup
		hadNodes bool
	)
	spawnMissing := func() {
		for _, nodeId := range r.app.targetSyncNodes() {
			hadNodes = true
			if _, ok := started[nodeId]; ok {
				continue
			}
			if r.app.hasLiveNodeStream(nodeId, gen) {
				started[nodeId] = struct{}{}
				continue
			}
			started[nodeId] = struct{}{}
			active.Add(1)
			wg.Add(1)
			go func(id string) {
				defer wg.Done()
				defer func() {
					active.Add(-1)
					select {
					case nodeDone <- struct{}{}:
					default:
					}
				}()
				r.reconnectNode(passCtx, id, gen)
			}(nodeId)
		}
	}

	ticker := time.NewTicker(r.rescanInterval)
	defer ticker.Stop()
	for passCtx.Err() == nil {
		spawnMissing()
		if active.Load() == 0 {
			r.mu.Lock()
			if r.rescanNeeded {
				r.rescanNeeded = false
				r.mu.Unlock()
				continue
			}
			r.passScanning = false
			r.lastPassHadNodes = hadNodes
			r.mu.Unlock()
			break
		}
		select {
		case <-passCtx.Done():
		case <-nodeDone:
		case <-ticker.C:
		}
	}
	if passCtx.Err() != nil {
		r.mu.Lock()
		r.passScanning = false
		r.lastPassHadNodes = hadNodes
		r.mu.Unlock()
	}
	wg.Wait()
}

func (r *reconnector) reconnectNode(passCtx context.Context, nodeId string, gen uint64) {
	r.mu.Lock()
	maxAttempts := r.maxAttempts
	r.mu.Unlock()
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if passCtx.Err() != nil || r.app.hasLiveNodeStream(nodeId, gen) {
			return
		}
		if attempt > 0 {
			timer := time.NewTimer(r.retryDelay(attempt - 1))
			select {
			case <-passCtx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
		if passCtx.Err() != nil || r.app.hasLiveNodeStream(nodeId, gen) {
			return
		}
		if r.openNodeStreamOnce(passCtx, nodeId, gen) {
			return
		}
	}
}

func (r *reconnector) openNodeStreamOnce(passCtx context.Context, nodeId string, gen uint64) bool {
	dialCtx, dialCancel := context.WithTimeout(passCtx, r.attemptTimeout)
	p, err := r.app.Pool().Get(dialCtx, nodeId)
	dialCancel()
	if err != nil {
		return false
	}
	if r.app.hasLiveNodeStream(nodeId, gen) {
		return true
	}
	if len(r.app.spacesForNode(nodeId)) == 0 {
		return true
	}
	openCtx, openCancel := context.WithTimeout(passCtx, min(r.attemptTimeout, reconnectOpenWait))
	defer openCancel()
	return r.app.stream.ensureNodeStream(openCtx, p, gen)
}

func (r *reconnector) retryDelay(index int) time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	if index >= 0 && index < len(r.ramp) {
		return r.ramp[index]
	}
	if len(r.ramp) > 0 {
		return r.ramp[len(r.ramp)-1]
	}
	return subscribeChurn
}

// FlushAndReconnect flushes the connection pool and closes pre-flush
// streams before returning, then wakes the background worker to reopen
// one stream per sync node used by any loaded space.
func (a *App) FlushAndReconnect() {
	if a == nil || a.reconnect == nil {
		return
	}
	a.peerManagers.clearPendingBgReconnect()
	a.reconnect.flushAndReconnect()
	a.ArmBackgroundReconnectIfNoSpaces()
}

// WakeReconnect wakes the background worker to open missing sync-node
// streams without flushing existing connections.
func (a *App) WakeReconnect() {
	if a == nil || a.reconnect == nil {
		return
	}
	a.peerManagers.clearPendingBgReconnect()
	a.reconnect.wakeReconnect()
	a.ArmBackgroundReconnectIfNoSpaces()
}

// CancelReconnect cancels any in-flight stream drain or reconnect pass
// without waiting for the worker goroutine to exit.
func (a *App) CancelReconnect() {
	if a == nil || a.reconnect == nil {
		return
	}
	a.reconnect.cancel()
}

// StopReconnect cancels and joins the reconnect worker goroutine.
func (a *App) StopReconnect() {
	if a == nil || a.reconnect == nil {
		return
	}
	a.reconnect.join()
}

// NeedsWakeFlush reports whether any loaded non-local-only space has no
// open connection to any of its sync nodes, or, with no syncable space
// loaded yet, whether no coordinator peer has an open connection.
func (a *App) NeedsWakeFlush() bool {
	if a == nil || a.a == nil || a.sync == nil || a.nodeConf == nil {
		return false
	}
	pl := a.Pool()
	spaceIds := a.sync.RegisteredSpaceIds()
	if len(spaceIds) == 0 {
		coords := a.nodeConf.CoordinatorPeers()
		if len(coords) == 0 {
			return false
		}
		return !slices.ContainsFunc(coords, func(id string) bool {
			return pickNow(pl, id)
		})
	}
	for _, spaceId := range spaceIds {
		nodes := a.nodeConf.NodeIds(spaceId)
		if len(nodes) == 0 {
			continue
		}
		if !slices.ContainsFunc(nodes, func(id string) bool {
			return pickNow(pl, id)
		}) {
			return true
		}
	}
	return false
}

func (a *App) isSyncNode(peerId string) bool {
	return a != nil && a.nodeConf != nil &&
		slices.Contains(a.nodeConf.NodeTypes(peerId), nodeconf.NodeTypeTree)
}

func (a *App) isUsablePeer(p peer.Peer) bool {
	if p == nil || p.IsClosed() {
		return false
	}
	if !a.isSyncNode(p.Id()) {
		return true
	}
	if a == nil || a.a == nil {
		return true
	}
	return pickPeerNow(a.Pool(), p.Id()) == p
}

func (a *App) closeStreamsBefore(ctx context.Context, minGen uint64, budget time.Duration) {
	if a.streamPool == nil {
		return
	}
	current := a.streamPool.Streams(nodeStreamTag, p2pStreamTag)
	stale := make([]drpc.Stream, 0, len(current))
	for _, st := range current {
		if cs, ok := st.(*connStream); ok && cs.gen >= minGen && (cs.peer == nil || a.isUsablePeer(cs.peer)) {
			continue
		}
		stale = append(stale, st)
	}
	if len(stale) == 0 {
		return
	}
	for _, st := range stale {
		if cs, ok := st.(*connStream); ok {
			cs.abort()
			continue
		}
		go func(s drpc.Stream) { _ = s.Close() }(st)
	}
	if allStreamsDrained(a.streamPool.Streams(nodeStreamTag, p2pStreamTag), stale) {
		return
	}
	waitCtx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	ticker := time.NewTicker(250 * time.Microsecond)
	defer ticker.Stop()
	for {
		select {
		case <-waitCtx.Done():
			return
		case <-ticker.C:
			if allStreamsDrained(a.streamPool.Streams(nodeStreamTag, p2pStreamTag), stale) {
				return
			}
		}
	}
}

func (a *App) hasLiveNodeStream(nodeId string, minGen uint64) bool {
	if a.streamPool == nil {
		return false
	}
	for _, st := range a.streamPool.Streams(nodePeerStreamTag(nodeId)) {
		if st.Context().Err() != nil {
			continue
		}
		if cs, ok := st.(*connStream); ok {
			if cs.gen < minGen {
				continue
			}
			if cs.peer != nil && !a.isUsablePeer(cs.peer) {
				continue
			}
		}
		return true
	}
	return false
}

func (a *App) targetSyncNodes() []string {
	spaceIds := a.sync.RegisteredSpaceIds()
	seen := make(map[string]struct{})
	var out []string
	for _, spaceId := range spaceIds {
		for _, nodeId := range a.nodeConf.NodeIds(spaceId) {
			if _, ok := seen[nodeId]; ok {
				continue
			}
			seen[nodeId] = struct{}{}
			out = append(out, nodeId)
		}
	}
	return out
}

func (a *App) spacesForNode(nodeId string) []string {
	spaceIds := a.sync.RegisteredSpaceIds()
	var out []string
	for _, spaceId := range spaceIds {
		if slices.Contains(a.nodeConf.NodeIds(spaceId), nodeId) {
			out = append(out, spaceId)
		}
	}
	return out
}

// SetDeviceInBackground records whether the host is currently in
// DeviceBackground (including during the background pause grace window).
func (a *App) SetDeviceInBackground(inBg bool) {
	if a == nil || a.peerManagers == nil {
		return
	}
	a.peerManagers.setInBackground(inBg)
}

// DeviceInBackground reports whether the host is currently in
// DeviceBackground.
func (a *App) DeviceInBackground() bool {
	return a != nil && a.peerManagers != nil && a.peerManagers.deviceInBackground()
}

// SetBackgroundNodePaused pauses or resumes background sync-node
// subscription retries and periodic head-sync node dials.
func (a *App) SetBackgroundNodePaused(paused bool) {
	if a == nil || a.peerManagers == nil {
		return
	}
	a.peerManagers.setBackgroundPaused(paused)
}

// BackgroundNodePaused reports whether background pause is active; when
// active and no sync-node stream is open, subscription retries park and
// periodic head-sync and KeepAlive avoid dialing sync nodes.
func (a *App) BackgroundNodePaused() bool {
	return a != nil && a.peerManagers != nil && a.peerManagers.backgroundPaused()
}

// WakeBackgroundNodeLoops wakes parked space subscription loops after a
// sync-node stream opens in the background.
func (a *App) WakeBackgroundNodeLoops() {
	if a == nil || a.peerManagers == nil {
		return
	}
	a.peerManagers.wakeBackgroundLoops()
}

// EnsureBackgroundReconnect triggers one bounded reconnect pass when
// background pause activates with no sync-node stream up and no
// reconnect pass ran on entry.
func (a *App) EnsureBackgroundReconnect() {
	if a == nil || a.reconnect == nil || a.peerManagers == nil {
		return
	}
	if !a.peerManagers.armPendingBgReconnectIfPaused() {
		return
	}
	if len(a.targetSyncNodes()) == 0 {
		return
	}
	if !a.peerManagers.consumePendingBgReconnect() {
		return
	}
	if !a.hasAnyLiveNodeStream() {
		a.reconnect.wakeReconnectIfIdle(false)
	}
}

// ArmBackgroundReconnectIfNoSpaces arms a deferred background reconnect
// pass when background pause is active and no syncable space has been
// covered by a reconnect pass yet.
func (a *App) ArmBackgroundReconnectIfNoSpaces() {
	if a == nil || a.reconnect == nil || a.peerManagers == nil || !a.peerManagers.backgroundPaused() {
		return
	}
	if len(a.targetSyncNodes()) > 0 {
		if !a.hasAnyLiveNodeStream() {
			a.reconnect.wakeReconnectIfIdle(true)
		}
		return
	}
	if !a.peerManagers.armPendingBgReconnectIfPaused() {
		return
	}
	if len(a.targetSyncNodes()) == 0 {
		return
	}
	if !a.peerManagers.consumePendingBgReconnect() {
		return
	}
	if !a.hasAnyLiveNodeStream() {
		a.reconnect.wakeReconnectIfIdle(true)
	}
}

// SetReconnectRampForTest overrides the reconnect retry schedule for tests.
func (a *App) SetReconnectRampForTest(ramp []time.Duration, maxAttempts int) {
	if a == nil || a.reconnect == nil {
		return
	}
	a.reconnect.mu.Lock()
	a.reconnect.ramp = slices.Clone(ramp)
	a.reconnect.maxAttempts = maxAttempts
	a.reconnect.mu.Unlock()
}

// ReconnectIdleForTest reports whether the reconnect worker has no active
// or queued pass.
func (a *App) ReconnectIdleForTest() bool {
	return a == nil || a.reconnect == nil || a.reconnect.isIdle()
}

func (a *App) noteBackgroundSpaceLoaded(spaceId string) {
	if a == nil || a.IsLocalOnly(spaceId) || a.peerManagers == nil {
		return
	}
	if a.peerManagers.consumePendingBgReconnect() {
		a.EnsureBackgroundReconnect()
	}
}

func (a *App) hasAnyLiveNodeStream() bool {
	if a == nil || a.streamPool == nil {
		return false
	}
	var minGen uint64
	if a.stream != nil {
		minGen = a.stream.currentFlushGen()
	}
	return slices.ContainsFunc(a.streamPool.Streams(nodeStreamTag), func(st drpc.Stream) bool {
		if st.Context().Err() != nil {
			return false
		}
		if cs, ok := st.(*connStream); ok {
			if cs.gen < minGen {
				return false
			}
			if cs.peer != nil && !a.isUsablePeer(cs.peer) {
				return false
			}
		}
		return true
	})
}

func allStreamsDrained(cur, stale []drpc.Stream) bool {
	return !slices.ContainsFunc(cur, func(s drpc.Stream) bool {
		return slices.Contains(stale, s)
	})
}
