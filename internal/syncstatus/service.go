package syncstatus

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anyproto/any-sync-sdk/internal/fanout"
	"github.com/anyproto/any-sync-sdk/space"
)

// DefaultTickInterval is the cadence the rollup loop runs at when
// Service.Run is called without a custom interval. Matches heart's
// spacesyncstatus loop and keeps event volume low while still feeling
// live in a UI.
const DefaultTickInterval = time.Second

// presenceRecheckTicks is how many ticks with a subscriber re-read
// presence after PresenceChanged: the second covers a connection the
// pool publishes after the first has read.
const presenceRecheckTicks = 2

// presenceBackstopTicks bounds how long a presence move with no event
// goes unseen while someone subscribes.
const presenceBackstopTicks = 30

// NodeIdsFn resolves the responsible-node id list for spaceId. Wired
// from anysyncx — the Service doesn't import nodeconf directly so
// tests can stub it.
type NodeIdsFn func(spaceId string) []string

// TotalFn returns the count of regular objects known locally in
// spaceId. Wired from spaceobjects.Store via the space layer.
// nil means "not wired yet" — the rollup reports Total=0 in that
// case (matches a freshly-created space and is harmless for v1).
type TotalFn func(spaceId string) int

// HasTreeFn reports whether treeId is a tree in spaceId's local
// storage that is not deleted. Wired from the space layer.
type HasTreeFn func(spaceId, treeId string) bool

// PeerCountsFn reports live-connection counts for spaceId: responsible
// sync nodes, local-network peers and global peers sharing the space.
// Wired from anysyncx (non-dialing pool.Pick reads). nil ⇒ all report
// 0, which the rollup reads as Offline.
type PeerCountsFn func(spaceId string) (networkPeers, localPeers, globalPeers int)

// NetworkIncompatibleFn reports whether the network refused this
// client's protocol version at the handshake (nodeconf compatibility
// Incompatible; a network that merely needs an update still syncs).
// Wired from anysyncx. nil ⇒ compatible.
type NetworkIncompatibleFn func() bool

// CanWriteFn reports whether sync writes to spaceId are currently
// permitted by the account's sync grants. nil ⇒ writable.
type CanWriteFn func(spaceId string) bool

// P2PStateFn resolves the per-space local-network state. Wired from
// anysyncx over discovery possibility + the p2p peer store. nil ⇒
// P2PStateUnknown.
type P2PStateFn func(spaceId string) space.P2PState

// Service is the per-account sync-status registry. Owns one Tracker
// per space (lazy via For) plus the account-wide subscriber registry
// fed by Service.SubscribeStatus.
//
// Construct once in anysyncx.New; expose via App.SyncStatus(). The
// Service is safe for concurrent use.
type Service struct {
	mu       sync.Mutex
	closed   bool
	trackers map[string]*Tracker

	// nodeIds resolves the responsible-node list per space. Read by
	// each Tracker via Service.isResponsibleSender. May be nil in
	// tests; then every sender is treated as responsible.
	nodeIds NodeIdsFn

	// localPeerIds resolves the connected direct peers (LAN and global)
	// per space.
	// Local peers are responsible senders too (a space synced purely
	// over the LAN must still drain pending heads and advance to
	// Synced). nil ⇒ no local peers considered.
	localPeerIds NodeIdsFn

	// totalFn supplies the per-space regular-object count for the
	// rollup. May be nil in tests; then Total reports 0.
	totalFn TotalFn

	// hasTreeFn gates the space-level synced state a tree with no
	// per-tree row inherits. nil ⇒ no tree is known to be local.
	hasTreeFn HasTreeFn

	// peerCountsFn / p2pStateFn supply the peer-presence slice of the
	// rollup. May be nil in tests — counts then read 0 / Unknown.
	peerCountsFn PeerCountsFn
	p2pStateFn   P2PStateFn

	// networkIncompatible supplies the rollup's Error state. nil ⇒
	// compatible.
	networkIncompatible NetworkIncompatibleFn

	// canWrite supplies the rollup's PlanRequired state. nil ⇒ writable.
	canWrite CanWriteFn

	// spaceSubs is the account-wide subscriber registry for
	// SpaceSyncStatus events. Fired by the rollup loop.
	spaceSubs *fanout.Registry[space.SpaceSyncStatus]

	// exclude is the set of tree ids the trackers should ignore.
	// Names are space-relative: the spaceImpl injects its
	// non-user-visible tree ids (ACL, spaceIndex, settings, members
	// system) per space via excludedTreesFn. nil → never exclude.
	excludedTreesFn func(spaceId string) []string

	// dirty is the set of spaceIds whose rollup has changed since the
	// last tick. refresh() inserts; tick() drains. lastEvent holds the
	// rollup last recorded per tracked space. dirtyMu may be held while
	// taking mu, never the reverse, and no callback runs under either.
	dirtyMu   sync.Mutex
	dirty     map[string]struct{}
	lastEvent map[string]space.SpaceSyncStatus

	// presenceRechecks counts the ticks with a subscriber that still
	// re-read presence. Atomic: PresenceChanged runs on the dial path.
	presenceRechecks atomic.Int32

	// runCancel stops the rollup loop. nil when not running (e.g.
	// tests that call Tick directly).
	runMu     sync.Mutex
	runCancel context.CancelFunc

	// tickMu serializes Tick: two ticks interleaving would let an
	// older rollup overwrite a newer one in lastEvent.
	tickMu sync.Mutex
	// seenIncompatible is the compatibility verdict the last tick read;
	// ticksSinceReread counts the ticks since presence was last re-read.
	// Under tickMu.
	seenIncompatible bool
	ticksSinceReread int
}

// NewService constructs an empty Service. Wire NodeIdsFn / TotalFn /
// excluded-trees via the setter methods before tracker construction;
// they're snapshotted into each tracker at construction time.
//
// The rollup loop is not started here — call Run(ctx) to start
// dispatching account-wide events on the configured ticker. Tests
// can skip Run and call Tick() directly for determinism.
func NewService() *Service {
	return &Service{
		trackers:  map[string]*Tracker{},
		spaceSubs: fanout.New[space.SpaceSyncStatus](),
		dirty:     map[string]struct{}{},
		lastEvent: map[string]space.SpaceSyncStatus{},
	}
}

// Run starts the rollup loop on a 1s ticker. The loop drains the
// dirty set, recomputes each space's rollup, and dispatches
// SpaceSyncStatus events to account-wide subscribers when the
// rollup transitioned from the last-emitted snapshot.
//
// ctx controls the loop lifetime; cancelling it stops the loop.
// Close() also stops the loop via its own internal cancel. Calling
// Run more than once is a no-op — the existing loop keeps running.
func (s *Service) Run(ctx context.Context) {
	s.runMu.Lock()
	defer s.runMu.Unlock()
	if s.runCancel != nil {
		return
	}
	loopCtx, cancel := context.WithCancel(ctx)
	s.runCancel = cancel
	go s.runLoop(loopCtx)
}

// Tick drains the dirty set once and dispatches changed rollups.
// Exposed for tests; the production path uses the goroutine started
// by Run. Safe to call from any goroutine; ticks run one at a time.
//
// Presence moves with no tracker event. PresenceChanged, a compatibility
// verdict that differs from the last tick's, and a rollup recorded for
// the first time or with its presence moved arm a re-read: the next
// ticks with a subscriber re-read the presence of every tracked space
// with a recorded rollup and dirty the ones that moved. With none
// armed, a tick with a subscriber re-reads every presenceBackstopTicks.
// Status reads presence live.
func (s *Service) Tick() {
	s.tickMu.Lock()
	defer s.tickMu.Unlock()
	type emitted struct {
		spaceId string
		ev      space.SpaceSyncStatus
	}
	hasSubs := s.spaceSubs.HasSubscribers()
	// nodeconf sets the verdict with no hook: one account-wide read a
	// tick, with or without a subscriber, as rollups record it either way
	if inc := s.incompatible(); inc != s.seenIncompatible {
		s.seenIncompatible = inc
		s.PresenceChanged()
	}
	s.ticksSinceReread++
	rereadNow := hasSubs && (s.takePresenceRecheck() || s.ticksSinceReread >= presenceBackstopTicks)
	if rereadNow {
		s.ticksSinceReread = 0
	}
	s.dirtyMu.Lock()
	dirty := s.dirty
	s.dirty = map[string]struct{}{}
	var reread []emitted
	if rereadNow {
		reread = make([]emitted, 0, len(s.lastEvent))
		for spaceId, ev := range s.lastEvent {
			if _, ok := dirty[spaceId]; !ok {
				reread = append(reread, emitted{spaceId, ev})
			}
		}
	}
	s.dirtyMu.Unlock()
	for _, p := range reread {
		if s.trackerNoCreate(p.spaceId) != nil && s.presenceMoved(p.spaceId, p.ev) {
			dirty[p.spaceId] = struct{}{}
		}
	}
	if len(dirty) == 0 {
		return
	}

	for spaceId := range dirty {
		// Only a tracked space is recorded and emitted: an id that was
		// merely refreshed leaves no baseline behind, and the rollup
		// read from a tracker forgotten or replaced meanwhile is
		// dropped (the replacement is dirty and reads on the next
		// tick). Checked under dirtyMu, where Forget removes the
		// tracker and the baseline together.
		t := s.trackerNoCreate(spaceId)
		if t == nil {
			continue
		}
		cur := s.Status(spaceId)
		s.dirtyMu.Lock()
		if s.trackerNoCreate(spaceId) != t {
			s.dirtyMu.Unlock()
			continue
		}
		prev, had := s.lastEvent[spaceId]
		s.lastEvent[spaceId] = cur
		s.dirtyMu.Unlock()
		// a first or moved presence is watched on: a read that caught
		// a connection mid-close is corrected on the next tick
		if !had || !presenceEqual(prev, cur) {
			s.PresenceChanged()
		}
		if hasSubs && (!had || !rollupsEqual(prev, cur)) {
			s.spaceSubs.Dispatch(cur)
		}
	}
}

// runLoop is the ticker-driven dispatcher. Exits when ctx is done.
func (s *Service) runLoop(ctx context.Context) {
	t := time.NewTicker(DefaultTickInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.Tick()
		}
	}
}

// SetNodeIdsFn wires the responsible-node resolver. Pass the
// nodeconf.Service.NodeIds method bound to the running app.
func (s *Service) SetNodeIdsFn(fn NodeIdsFn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nodeIds = fn
}

// SetLocalPeerIdsFn wires the connected direct-peer (LAN and global)
// resolver so those peers count as responsible senders. Pass the p2p peer store's
// LocalPeerIds method.
func (s *Service) SetLocalPeerIdsFn(fn NodeIdsFn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.localPeerIds = fn
}

// SetTotalFn wires the per-space regular-object count source. Pass
// a closure over spaceobjects.Store from the space layer.
func (s *Service) SetTotalFn(fn TotalFn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.totalFn = fn
}

// SetHasTreeFn wires the local tree lookup. Pass a closure over the
// space's head storage from the space layer.
func (s *Service) SetHasTreeFn(fn HasTreeFn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hasTreeFn = fn
}

// hasTree reports whether treeId is a live tree in spaceId's local
// storage; false while no lookup is wired.
func (s *Service) hasTree(spaceId, treeId string) bool {
	s.mu.Lock()
	fn := s.hasTreeFn
	s.mu.Unlock()
	return fn != nil && fn(spaceId, treeId)
}

// SetPeerCountsFn wires the live-connection counters (nodes + local
// peers). Pass a closure over pool.Pick from anysyncx.
func (s *Service) SetPeerCountsFn(fn PeerCountsFn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.peerCountsFn = fn
}

// SetP2PStateFn wires the per-space local-network state resolver.
func (s *Service) SetP2PStateFn(fn P2PStateFn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.p2pStateFn = fn
}

// SetNetworkIncompatibleFn wires the network compatibility verdict.
// Pass a closure over nodeconf.Service.NetworkCompatibilityStatus.
func (s *Service) SetNetworkIncompatibleFn(fn NetworkIncompatibleFn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.networkIncompatible = fn
}

// SetCanWriteFn wires the per-space sync-grant writability check.
func (s *Service) SetCanWriteFn(fn CanWriteFn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.canWrite = fn
}

// canWriteFor reads the configured CanWriteFn. Writable when unwired.
func (s *Service) canWriteFor(spaceId string) bool {
	s.mu.Lock()
	fn := s.canWrite
	s.mu.Unlock()
	return fn == nil || fn(spaceId)
}

// incompatible reads the configured NetworkIncompatibleFn. Compatible
// when unwired.
func (s *Service) incompatible() bool {
	s.mu.Lock()
	fn := s.networkIncompatible
	s.mu.Unlock()
	return fn != nil && fn()
}

// presenceMoved reports whether spaceId's presence slice — peer
// counts, P2P state, compatibility verdict, or grant state — differs
// from the rollup last emitted for it.
func (s *Service) presenceMoved(spaceId string, prev space.SpaceSyncStatus) bool {
	n, l, g := s.peerCountsFor(spaceId)
	if n != prev.NetworkPeers || l != prev.LocalPeers || g != prev.GlobalPeers {
		return true
	}
	if s.p2pStateFor(spaceId) != prev.P2P {
		return true
	}
	inc := s.incompatible()
	if inc != (prev.State == space.SyncStateError) {
		return true
	}
	planReq := !inc && n+l+g > 0 && !s.canWriteFor(spaceId)
	return planReq != (prev.State == space.SyncStatePlanRequired)
}

// SetExcludedTreesFn wires the per-space non-user-visible tree
// id list (ACL / spaceIndex / settings / members system). nil ⇒ the
// tracker tracks every tree.
func (s *Service) SetExcludedTreesFn(fn func(spaceId string) []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.excludedTreesFn = fn
}

// For returns the Tracker for spaceId, constructing one on first
// access. The same Tracker is returned on every call until Close.
//
// The space cache wires the returned Tracker into
// commonspace.Deps.SyncStatus when the space loads.
func (s *Service) For(spaceId string) *Tracker {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return newTracker(spaceId, nil, nil) // detached; safe but never observed
	}
	t, ok := s.trackers[spaceId]
	if ok {
		s.mu.Unlock()
		return t
	}
	// The callback runs outside mu: a resolver that reaches back into
	// the service must not deadlock it.
	exclFn := s.excludedTreesFn
	s.mu.Unlock()
	var excl []string
	if exclFn != nil {
		excl = exclFn(spaceId)
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return newTracker(spaceId, nil, nil)
	}
	if t, ok = s.trackers[spaceId]; ok {
		s.mu.Unlock()
		return t
	}
	t = newTracker(spaceId, s, excl)
	s.trackers[spaceId] = t
	s.mu.Unlock()
	// The space's first rollup goes out on the next tick to whoever
	// subscribes by then, and a presence re-read has its baseline.
	s.refresh(spaceId)
	return t
}

// Status returns a snapshot of spaceId's rollup, composed inline on
// every call from the tracker state, peer counts, P2P state and the
// Total source. Cheap.
func (s *Service) Status(spaceId string) space.SpaceSyncStatus {
	t := s.trackerNoCreate(spaceId)
	out := space.SpaceSyncStatus{SpaceId: spaceId}
	out.NetworkPeers, out.LocalPeers, out.GlobalPeers = s.peerCountsFor(spaceId)
	out.P2P = s.p2pStateFor(spaceId)
	if t == nil {
		// Unknown space — return the presence fields with the id
		// stamped. State stays Unknown until somebody touches the
		// tracker.
		return out
	}
	out.LastSyncedAt = t.LastSyncedAt()
	pending := t.PendingCount()
	out.Total = s.totalFor(spaceId)
	if pending > out.Total {
		// Defensive: pending heads counted from trees the Total
		// source hasn't catalogued yet (cold restore window).
		// Showing Synced<0 would be worse than clamping.
		out.Synced = 0
	} else {
		out.Synced = out.Total - pending
	}
	out.State = computeRollup(out, pending, s.incompatible(), !s.canWriteFor(spaceId))
	return out
}

// Converged reports whether spaceId has confirmed convergence with at
// least one connected peer in this run (no pending heads, LastSyncedAt
// set, and compatible network), even when outbound sync-node writes are
// gated by SyncStatePlanRequired.
func (s *Service) Converged(spaceId string) bool {
	t := s.trackerNoCreate(spaceId)
	if t == nil || t.PendingCount() > 0 || t.LastSyncedAt().IsZero() || s.incompatible() {
		return false
	}
	n, l, g := s.peerCountsFor(spaceId)
	return n+l+g > 0
}

// peerCountsFor reads the configured PeerCountsFn. Zeros when unwired.
func (s *Service) peerCountsFor(spaceId string) (networkPeers, localPeers, globalPeers int) {
	s.mu.Lock()
	fn := s.peerCountsFn
	s.mu.Unlock()
	if fn == nil {
		return 0, 0, 0
	}
	return fn(spaceId)
}

// p2pStateFor reads the configured P2PStateFn. Unknown when unwired.
func (s *Service) p2pStateFor(spaceId string) space.P2PState {
	s.mu.Lock()
	fn := s.p2pStateFn
	s.mu.Unlock()
	if fn == nil {
		return space.P2PStateUnknown
	}
	return fn(spaceId)
}

// SubscribeStatus registers cb for SpaceSyncStatus transitions.
// Account-wide; one cb sees every space.
func (s *Service) SubscribeStatus(cb func(space.SpaceSyncStatus)) func() {
	if cb == nil {
		return func() {}
	}
	return s.spaceSubs.Add(cb)
}

// Close drops every Tracker, stops the rollup loop, and rejects
// future For / Subscribe calls. Idempotent.
func (s *Service) Close() {
	s.runMu.Lock()
	if s.runCancel != nil {
		s.runCancel()
		s.runCancel = nil
	}
	s.runMu.Unlock()

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	trackers := s.trackers
	s.trackers = map[string]*Tracker{}
	s.mu.Unlock()
	for _, t := range trackers {
		t.close()
	}
	s.spaceSubs.Close()
}

// refresh is called by Trackers on every state transition. Adds
// spaceId to the dirty set; the rollup loop (or Tick) will compose
// and dispatch a SpaceSyncStatus event on the next pass if anything
// transitioned since the previous dispatch.
//
// We dirty the space even when there are no current subscribers so
// the lastEvent baseline stays current — a late subscriber's first
// real transition still fires correctly.
func (s *Service) refresh(spaceId string) {
	s.dirtyMu.Lock()
	s.dirty[spaceId] = struct{}{}
	s.dirtyMu.Unlock()
}

// Refresh marks spaceId dirty from outside the tracker path — used by
// the p2p wiring when a local peer's space set or the discovery
// possibility changes, so subscribers get a presence event without a
// tree transition.
func (s *Service) Refresh(spaceId string) { s.refresh(spaceId) }

// RefreshAll marks every tracked space dirty. Used on account-wide
// presence changes (discovery possibility flips).
func (s *Service) RefreshAll() {
	s.mu.Lock()
	ids := make([]string, 0, len(s.trackers))
	for id := range s.trackers {
		ids = append(ids, id)
	}
	s.mu.Unlock()
	for _, id := range ids {
		s.refresh(id)
	}
}

// PresenceChanged has the next presenceRecheckTicks ticks with a
// subscriber re-read every tracked space's presence. Called on each
// event that can move presence; it takes no lock.
func (s *Service) PresenceChanged() {
	s.presenceRechecks.Store(presenceRecheckTicks)
}

// takePresenceRecheck spends one pending re-read, if any.
func (s *Service) takePresenceRecheck() bool {
	for {
		n := s.presenceRechecks.Load()
		if n <= 0 {
			return false
		}
		if s.presenceRechecks.CompareAndSwap(n, n-1) {
			return true
		}
	}
}

// Forget drops spaceId's tracker, its emitted rollup and its dirty
// mark. For a space whose local state is being dropped (deleted or
// left): it is no longer re-read or emitted. A space merely evicted
// keeps its tracker, so its rollup stays reported.
func (s *Service) Forget(spaceId string) {
	s.dirtyMu.Lock()
	s.mu.Lock()
	t := s.trackers[spaceId]
	delete(s.trackers, spaceId)
	s.mu.Unlock()
	delete(s.dirty, spaceId)
	delete(s.lastEvent, spaceId)
	s.dirtyMu.Unlock()
	if t != nil {
		t.close()
	}
}

// isResponsibleSender reports whether senderId is in spaceId's
// nodeconf-resolved responsible-node set. No NodeIdsFn wired ⇒ true
// (test-friendly default).
func (s *Service) isResponsibleSender(spaceId, senderId string) bool {
	s.mu.Lock()
	nodeFn := s.nodeIds
	localFn := s.localPeerIds
	s.mu.Unlock()
	// No node resolver wired = test mode: every sender responsible.
	if nodeFn == nil {
		return true
	}
	if slices.Contains(nodeFn(spaceId), senderId) {
		return true
	}
	// A connected direct peer (LAN or global) sharing this space is also
	// a responsible sender — otherwise a space synced only over the LAN never drains
	// pending heads and sync status is stuck "syncing" forever.
	if localFn != nil && slices.Contains(localFn(spaceId), senderId) {
		return true
	}
	return false
}

// trackerNoCreate returns the existing tracker or nil. Used by
// Status and Tick — readers shouldn't create trackers as a side
// effect (that would mark every queried space as "tracked" even if it
// never sees a hook).
func (s *Service) trackerNoCreate(spaceId string) *Tracker {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.trackers[spaceId]
}

// totalFor reads the configured TotalFn for spaceId. Zero when
// unwired: the counts then read 0/0, and the state comes from
// presence and confirmations alone.
func (s *Service) totalFor(spaceId string) int {
	s.mu.Lock()
	fn := s.totalFn
	s.mu.Unlock()
	if fn == nil {
		return 0
	}
	return fn(spaceId)
}

// computeRollup picks the SyncState for a SpaceSyncStatus given its
// counts. Synced needs a confirmation from this run: a responsible
// node or a direct peer applied or acknowledged the space's heads
// (LastSyncedAt), which only a connected peer can give. A space
// synced over the LAN alone is never Offline — its peers count.
//
// Priority:
//   - network refuses this client     → Error
//   - no node and no direct peer live → Offline
//   - sync grant required             → PlanRequired
//   - pending > 0                     → Syncing
//   - LastSyncedAt set                → Synced
//   - default                         → Unknown (nothing confirmed yet)
func computeRollup(s space.SpaceSyncStatus, pending int, incompatible, planRequired bool) space.SyncState {
	switch {
	case incompatible:
		return space.SyncStateError
	case s.NetworkPeers+s.LocalPeers+s.GlobalPeers == 0:
		return space.SyncStateOffline
	case planRequired:
		return space.SyncStatePlanRequired
	case pending > 0:
		return space.SyncStateSyncing
	case !s.LastSyncedAt.IsZero():
		return space.SyncStateSynced
	default:
		return space.SyncStateUnknown
	}
}

// presenceEqual reports whether a and b carry the same presence slice:
// peer counts, P2P state, compatibility verdict, and grant state.
func presenceEqual(a, b space.SpaceSyncStatus) bool {
	return a.NetworkPeers == b.NetworkPeers && a.LocalPeers == b.LocalPeers &&
		a.GlobalPeers == b.GlobalPeers && a.P2P == b.P2P &&
		(a.State == space.SyncStateError) == (b.State == space.SyncStateError) &&
		(a.State == space.SyncStatePlanRequired) == (b.State == space.SyncStatePlanRequired)
}

// rollupsEqual reports whether two SpaceSyncStatus values would
// project to the same wire event. Excludes LastSyncedAt — that's a
// continuously-moving timestamp that would force a dispatch on every
// HeadsApply even when nothing else changed.
func rollupsEqual(a, b space.SpaceSyncStatus) bool {
	return a.SpaceId == b.SpaceId &&
		a.State == b.State &&
		a.Synced == b.Synced &&
		a.Total == b.Total &&
		a.NetworkPeers == b.NetworkPeers &&
		a.LocalPeers == b.LocalPeers &&
		a.GlobalPeers == b.GlobalPeers &&
		a.P2P == b.P2P
}
