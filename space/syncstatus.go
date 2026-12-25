package space

import (
	"context"
	"errors"
	"time"
)

// SyncState is the high-level state of a space or single object. Used
// in both SpaceSyncStatus.State and ObjectSyncStatus.State.
//
// Rollup priority (highest match wins, see Service.Status):
//
//  1. Error        — the network refuses this client's protocol version
//  2. Offline      — no responsible node and no direct peer connected
//  3. PlanRequired — network writes require a sync grant the account lacks
//  4. Syncing      — at least one tracked tree has pending heads
//  5. Synced       — a responsible node or direct peer confirmed heads of
//     this space in this run and nothing is pending
//  6. Unknown      — a peer is connected but none has confirmed yet
//
// A space this device does not track reads Unknown whatever the
// presence.
type SyncState uint8

const (
	SyncStateUnknown SyncState = iota
	SyncStateOffline
	SyncStateSyncing
	SyncStateSynced
	SyncStateError
	SyncStatePlanRequired
)

// String returns a stable lowercase token for logging / wire mapping.
func (s SyncState) String() string {
	switch s {
	case SyncStateOffline:
		return "offline"
	case SyncStateSyncing:
		return "syncing"
	case SyncStateSynced:
		return "synced"
	case SyncStateError:
		return "error"
	case SyncStatePlanRequired:
		return "plan_required"
	default:
		return "unknown"
	}
}

// P2PState is the direct-peer sync state of a space: whether this
// device is connected to LAN or global peers that share it.
type P2PState uint8

const (
	P2PStateUnknown P2PState = iota
	// P2PStateNotPossible — p2p is disabled in config, the device has
	// no usable network interface, or local discovery is switched off
	// with no LAN peer known and no global layer to find one.
	P2PStateNotPossible
	// P2PStateNotConnected — a p2p layer is on but no direct peer
	// sharing this space is connected.
	P2PStateNotConnected
	// P2PStateConnected — at least one direct peer (LAN or global)
	// sharing this space has a live connection.
	P2PStateConnected
	// P2PStateRestricted — the OS denies local-network access (e.g.
	// iOS Local Network permission).
	P2PStateRestricted
)

// String returns a stable lowercase token for logging / wire mapping.
func (s P2PState) String() string {
	switch s {
	case P2PStateNotPossible:
		return "notpossible"
	case P2PStateNotConnected:
		return "notconnected"
	case P2PStateConnected:
		return "connected"
	case P2PStateRestricted:
		return "restricted"
	default:
		return "unknown"
	}
}

// ErrSyncRoundIncomplete is a sync round that does not prove the space
// complete: a node did not answer, named a tree to sync, or the space
// is not settled.
var ErrSyncRoundIncomplete = errors.New("space: sync round incomplete")

// SyncQuorum is how many of a space's responsible sync nodes a sync
// round must compare with.
type SyncQuorum int

const (
	// SyncQuorumOne compares with one responsible node.
	SyncQuorumOne SyncQuorum = iota
	// SyncQuorumMajority compares with more than half of them.
	SyncQuorumMajority
	// SyncQuorumAll compares with every one.
	SyncQuorumAll
)

// Required returns how many of nodes responsible nodes the quorum needs.
func (q SyncQuorum) Required(nodes int) int {
	switch q {
	case SyncQuorumAll:
		return nodes
	case SyncQuorumMajority:
		return nodes/2 + 1
	default:
		return min(nodes, 1)
	}
}

// LocalSyncState is one reading of the work the space's sync rounds
// hold. The counters are read in the order Syncing, Parked, ApplyGaps:
// a tree a round holds leaves a counter only after it entered the next,
// so a reading never misses one that moves between them.
//
// A zero reading is not proof that every stored change is applied. It
// does not cover a changed tree whose pull is still in flight, a change
// that arrived outside a round and is being replayed, or a tree stored
// before a crash and not replayed since. A later sync round that names
// nothing confirms what is stored (SyncCompleteness.RunSyncRound); the
// projection has its own check (PayloadsTreeInfo.Complete).
type LocalSyncState struct {
	// Syncing counts the trees a sync round holds: named by a diff and
	// not yet fetched, replayed or parked.
	Syncing int
	// Parked counts the trees that may be in storage without being in
	// the projection.
	Parked int
	// ApplyGaps counts the objects with a stored change that may be
	// unapplied.
	ApplyGaps int
	// Loaded reports that the space is loaded and not closing. The
	// counters of a space that is not loaded say nothing.
	Loaded bool
}

// Settled reports a loaded space whose sync rounds hold nothing.
func (s LocalSyncState) Settled() bool {
	return s.Loaded && s.Syncing == 0 && s.Parked == 0 && s.ApplyGaps == 0
}

// SyncCompleteness is implemented by spaces that can prove their local
// storage holds every object tree their sync nodes store. Reached by a
// type assertion on Space.
//
// It proves what is stored, not what is applied: a caller that acts on
// the rows of the stored trees also checks the projection after the
// round (PayloadsInspector.InspectObjects, PayloadsTreeInfo.Complete).
type SyncCompleteness interface {
	// RunSyncRound compares the space with its responsible sync nodes
	// and returns nil only if the quorum took part, every node that
	// took part named no new and no changed tree, and the space is
	// settled afterwards. A tree the round had to fetch or pull fails
	// it: the next round confirms.
	RunSyncRound(ctx context.Context, quorum SyncQuorum) error
	// LocalSyncState reads the space's counters.
	LocalSyncState() LocalSyncState
}

// SpaceSyncStatus is the per-space rolled-up sync state. Returned by
// Service.Status and delivered on Service.SubscribeStatus events.
//
// Counts:
//   - Total  = number of regular objects known locally (the per-space
//     `objects` collection), the spaceIndex row included. Excludes the
//     ACL and settings trees.
//   - Synced = Total - count of trees the tracker currently holds in
//     SyncStateSyncing. A tree that has never produced a status hook
//     is treated as Synced — no evidence of work needed.
//   - NetworkPeers = responsible sync nodes with a live connection.
//   - LocalPeers = local-network (LAN) peers sharing this space with a
//     live connection.
//   - GlobalPeers = internet-wide (relay / hole-punched) peers sharing
//     this space with a live connection. P2P summarizes LocalPeers and
//     GlobalPeers as one state.
type SpaceSyncStatus struct {
	SpaceId      string
	LastSyncedAt time.Time
	Synced       int
	Total        int
	NetworkPeers int
	LocalPeers   int
	GlobalPeers  int
	State        SyncState
	P2P          P2PState
}

// ObjectSyncStatus is the per-object sync state. Returned by
// SyncStatusAPI.Object and delivered on SubscribeObject events.
//
// Unknown objectIds return State == SyncStateUnknown. ObjectId always
// matches the request (or the tracked id for an event).
type ObjectSyncStatus struct {
	ObjectId   string
	State      SyncState
	LastSyncAt time.Time
}

// SyncStatusAPI exposes per-space sync state and per-object
// subscriptions for one space. Obtained via Space.SyncStatus().
//
// Account-wide subscription lives on space.Service (SubscribeStatus)
// — middleware rendering a space list should subscribe there, not
// loop over per-space handles.
type SyncStatusAPI interface {
	// Space returns the rolled-up state for this space. Cheap; safe
	// to call on every UI render.
	Space() SpaceSyncStatus

	// Object returns the state for a specific objectId. An id with no
	// sync activity this run returns ObjectSyncStatus{State:
	// SyncStateUnknown} unless its tree is stored locally (not
	// deleted) and a responsible peer has confirmed the space.
	Object(objectId string) ObjectSyncStatus

	// SubscribeObject delivers an ObjectSyncStatus event for
	// objectId on every state flip. cb runs synchronously on the
	// dispatcher goroutine — keep it small or hand off.
	SubscribeObject(objectId string, cb func(ObjectSyncStatus)) (cancel func())
}
