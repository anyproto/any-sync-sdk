package syncstatus

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/space"
)

// The rollup table. With no node and no direct peer connected a space
// reads Offline whatever its trees did; with a peer connected, pending
// heads read Syncing, a confirmation from this run Synced, nothing
// confirmed yet Unknown; the network refusing this client reads Error
// over everything.
func TestRollup_States(t *testing.T) {
	const spaceId, node, lan, global = "space-1", "node-1", "lan-1", "global-1"
	heads := []string{"h1"}
	newSvc := func(peers PeerCountsFn, total int) (*Service, *Tracker) {
		svc := NewService()
		t.Cleanup(svc.Close)
		svc.SetNodeIdsFn(func(string) []string { return []string{node} })
		svc.SetLocalPeerIdsFn(func(string) []string { return []string{lan, global} })
		svc.SetPeerCountsFn(peers)
		svc.SetTotalFn(func(string) int { return total })
		return svc, svc.For(spaceId)
	}
	none := func(string) (int, int, int) { return 0, 0, 0 }
	nodeOnly := func(string) (int, int, int) { return 1, 0, 0 }
	lanOnly := func(string) (int, int, int) { return 0, 1, 0 }
	globalOnly := func(string) (int, int, int) { return 0, 0, 1 }
	state := func(svc *Service) space.SyncState { return svc.Status(spaceId).State }

	t.Run("no node and no peer", func(t *testing.T) {
		svc, _ := newSvc(none, 0)
		assert.Equal(t, space.SyncStateOffline, state(svc), "empty space")

		svc, tr := newSvc(none, 3)
		got := svc.Status(spaceId)
		assert.Equal(t, space.SyncStateOffline, got.State, "after a restart with no writes")
		assert.Equal(t, 3, got.Synced, "stored trees have nothing pending")
		tr.HeadsChange("obj", heads)
		got = svc.Status(spaceId)
		assert.Equal(t, space.SyncStateOffline, got.State, "after a write in this run")
		assert.Equal(t, 2, got.Synced, "the written tree is pending")
	})

	t.Run("node connected", func(t *testing.T) {
		svc, tr := newSvc(nodeOnly, 0)
		assert.Equal(t, space.SyncStateUnknown, state(svc), "empty space, nothing confirmed")
		tr.HeadsChange("obj", heads)
		assert.Equal(t, space.SyncStateSyncing, state(svc), "after a write")
		tr.HeadsApply("stranger", "obj", heads, true)
		assert.Equal(t, space.SyncStateSyncing, state(svc), "a non-responsible sender confirms nothing")
		tr.HeadsApply(node, "obj", heads, true)
		assert.Equal(t, space.SyncStateSynced, state(svc), "the node applied the heads")

		svc, tr = newSvc(nodeOnly, 3)
		assert.Equal(t, space.SyncStateUnknown, state(svc), "after a restart, before any round")
		tr.BulkSyncedFromPeer(node)
		assert.Equal(t, space.SyncStateSynced, state(svc), "a zero-diff round confirms the space")
	})

	t.Run("direct peer only", func(t *testing.T) {
		svc, tr := newSvc(lanOnly, 1)
		assert.Equal(t, space.SyncStateUnknown, state(svc))
		tr.HeadsChange("obj", heads)
		assert.Equal(t, space.SyncStateSyncing, state(svc))
		tr.HeadsApply(lan, "obj", heads, true)
		assert.Equal(t, space.SyncStateSynced, state(svc), "a LAN peer confirms like a node")

		svc, tr = newSvc(globalOnly, 3)
		tr.BulkSyncedFromPeer(global)
		assert.Equal(t, space.SyncStateSynced, state(svc), "a global peer confirms like a node")
	})

	t.Run("network incompatible", func(t *testing.T) {
		svc, tr := newSvc(nodeOnly, 1)
		svc.SetNetworkIncompatibleFn(func() bool { return true })
		tr.HeadsChange("obj", heads)
		assert.Equal(t, space.SyncStateError, state(svc), "over Syncing")
		svc, _ = newSvc(none, 0)
		svc.SetNetworkIncompatibleFn(func() bool { return true })
		assert.Equal(t, space.SyncStateError, state(svc), "over Offline")
	})
}

// A peer event re-reads presence: a node connection dropping flips an
// emitted Synced rollup to Offline on the next tick and its return
// flips it back, one event each. A compatibility verdict that moves
// is read with no event. A tick with nothing moved emits nothing.
func TestTick_PresenceMovesOnPeerEvent(t *testing.T) {
	svc := NewService()
	defer svc.Close()
	var nodes atomic.Int32
	nodes.Store(1)
	svc.SetPeerCountsFn(func(string) (int, int, int) { return int(nodes.Load()), 0, 0 })
	svc.SetTotalFn(func(string) int { return 1 })
	var incompatible atomic.Bool
	svc.SetNetworkIncompatibleFn(incompatible.Load)

	var mu sync.Mutex
	var seen []space.SyncState
	svc.SubscribeStatus(func(ev space.SpaceSyncStatus) {
		mu.Lock()
		seen = append(seen, ev.State)
		mu.Unlock()
	})
	states := func() []space.SyncState {
		mu.Lock()
		defer mu.Unlock()
		return append([]space.SyncState(nil), seen...)
	}

	tr := svc.For("space-1")
	tr.HeadsChange("obj", []string{"h"})
	tr.HeadsApply("node", "obj", []string{"h"}, true)
	svc.Tick()
	svc.Tick()
	require.Equal(t, []space.SyncState{space.SyncStateSynced}, states(), "one event for the confirmed space; a quiet tick adds none")

	nodes.Store(0)
	svc.PresenceChanged()
	svc.Tick()
	assert.Equal(t, []space.SyncState{space.SyncStateSynced, space.SyncStateOffline}, states(), "the node dropped")
	assert.Equal(t, 0, svc.Status("space-1").NetworkPeers)

	nodes.Store(1)
	svc.PresenceChanged()
	svc.Tick()
	assert.Equal(t, []space.SyncState{space.SyncStateSynced, space.SyncStateOffline, space.SyncStateSynced}, states(), "the node is back; this run's confirmation stands")
	svc.Tick() // spends the re-reads the move armed
	svc.Tick()

	incompatible.Store(true)
	svc.Tick()
	assert.Equal(t, space.SyncStateError, states()[len(states())-1], "the network refused the client")
	incompatible.Store(false)
	svc.Tick()
	assert.Equal(t, space.SyncStateSynced, states()[len(states())-1])
	assert.Len(t, states(), 5)
}

// A loaded space emits its first rollup on the next tick, so
// subscribers see it at all and a presence re-read has a baseline.
func TestFor_EmitsBaselineRollup(t *testing.T) {
	svc := NewService()
	defer svc.Close()
	svc.SetPeerCountsFn(func(string) (int, int, int) { return 0, 0, 0 })
	var mu sync.Mutex
	var seen []space.SpaceSyncStatus
	svc.SubscribeStatus(func(ev space.SpaceSyncStatus) {
		mu.Lock()
		seen = append(seen, ev)
		mu.Unlock()
	})
	svc.For("space-1")
	svc.Tick()
	mu.Lock()
	defer mu.Unlock()
	require.Len(t, seen, 1)
	assert.Equal(t, "space-1", seen[0].SpaceId)
	assert.Equal(t, space.SyncStateOffline, seen[0].State)
}

// Only tracked spaces are recorded, emitted and re-read: an id that was
// merely refreshed emits nothing and leaves no baseline behind.
func TestTick_RereadsTrackedSpacesOnly(t *testing.T) {
	svc := NewService()
	defer svc.Close()
	var nodes atomic.Int32
	nodes.Store(1)
	svc.SetPeerCountsFn(func(string) (int, int, int) { return int(nodes.Load()), 0, 0 })
	var mu sync.Mutex
	seen := map[string][]space.SyncState{}
	svc.SubscribeStatus(func(ev space.SpaceSyncStatus) {
		mu.Lock()
		seen[ev.SpaceId] = append(seen[ev.SpaceId], ev.State)
		mu.Unlock()
	})

	svc.For("tracked")
	svc.Refresh("refreshed-only")
	svc.Tick()
	nodes.Store(0)
	svc.PresenceChanged()
	svc.Tick()

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []space.SyncState{space.SyncStateUnknown, space.SyncStateOffline}, seen["tracked"])
	assert.Empty(t, seen["refreshed-only"], "no tracker, no rollup")
	svc.dirtyMu.Lock()
	defer svc.dirtyMu.Unlock()
	assert.Len(t, svc.lastEvent, 1, "no baseline for an untracked id")
}

// A verdict that moves while nobody subscribes is caught up on: the
// first subscriber sees the rollup ticks recorded meanwhile corrected,
// then the network refusing the client again.
func TestTick_VerdictMovesWithoutSubscriber(t *testing.T) {
	svc := NewService()
	defer svc.Close()
	svc.SetPeerCountsFn(func(string) (int, int, int) { return 1, 0, 0 })
	var incompatible atomic.Bool
	svc.SetNetworkIncompatibleFn(incompatible.Load)
	tr := svc.For("space-1")
	tr.HeadsChange("obj", []string{"h"})
	tr.HeadsApply("node", "obj", []string{"h"}, true)
	svc.Tick()

	incompatible.Store(true)
	tr.HeadsChange("obj", []string{"h2"})
	tr.HeadsApply("node", "obj", []string{"h2"}, true)
	svc.Tick()
	incompatible.Store(false)
	svc.Tick()

	var mu sync.Mutex
	var seen []space.SyncState
	svc.SubscribeStatus(func(ev space.SpaceSyncStatus) {
		mu.Lock()
		seen = append(seen, ev.State)
		mu.Unlock()
	})
	states := func() []space.SyncState {
		mu.Lock()
		defer mu.Unlock()
		return append([]space.SyncState(nil), seen...)
	}
	svc.Tick()
	assert.Equal(t, []space.SyncState{space.SyncStateSynced}, states(), "the Error recorded unheard is corrected")
	svc.Tick()
	svc.Tick()
	incompatible.Store(true)
	svc.Tick()
	assert.Equal(t, []space.SyncState{space.SyncStateSynced, space.SyncStateError}, states())
}

// Without a subscriber a peer event's re-read waits; the first tick
// after one subscribes catches up on the presence that moved meanwhile.
func TestTick_RereadsOnlyWithSubscribers(t *testing.T) {
	svc := NewService()
	defer svc.Close()
	var nodes atomic.Int32
	nodes.Store(1)
	var reads atomic.Int32
	svc.SetPeerCountsFn(func(string) (int, int, int) {
		reads.Add(1)
		return int(nodes.Load()), 0, 0
	})
	svc.For("space-1")
	svc.Tick()
	before := reads.Load()
	nodes.Store(0)
	svc.PresenceChanged()
	svc.Tick()
	assert.Equal(t, before, reads.Load(), "nobody listens: presence is not read")

	var mu sync.Mutex
	var seen []space.SyncState
	svc.SubscribeStatus(func(ev space.SpaceSyncStatus) {
		mu.Lock()
		seen = append(seen, ev.State)
		mu.Unlock()
	})
	svc.Tick()
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []space.SyncState{space.SyncStateOffline}, seen)
}

// A peer event re-reads presence on the next two ticks, and a move a
// re-read finds re-arms two more: a connection the pool publishes after
// the first re-read is still seen, and quiet ticks read nothing.
func TestTick_PeerEventRereadsForRecheckTicks(t *testing.T) {
	svc := NewService()
	defer svc.Close()
	var nodes atomic.Int32
	var reads atomic.Int32
	svc.SetPeerCountsFn(func(string) (int, int, int) {
		reads.Add(1)
		return int(nodes.Load()), 0, 0
	})
	var mu sync.Mutex
	var seen []space.SyncState
	svc.SubscribeStatus(func(ev space.SpaceSyncStatus) {
		mu.Lock()
		seen = append(seen, ev.State)
		mu.Unlock()
	})
	states := func() []space.SyncState {
		mu.Lock()
		defer mu.Unlock()
		return append([]space.SyncState(nil), seen...)
	}
	tr := svc.For("space-1")
	tr.HeadsChange("obj", []string{"h"})
	tr.HeadsApply("node", "obj", []string{"h"}, true)
	svc.Tick()
	require.Equal(t, []space.SyncState{space.SyncStateOffline}, states())
	svc.Tick() // spends the re-reads the first rollup armed
	svc.Tick()

	quiet := reads.Load()
	svc.Tick()
	assert.Equal(t, quiet, reads.Load(), "no event: presence is not read")

	svc.PresenceChanged()
	svc.Tick()
	assert.Equal(t, []space.SyncState{space.SyncStateOffline}, states(), "the connection is not published yet")
	nodes.Store(1)
	svc.Tick()
	assert.Equal(t, []space.SyncState{space.SyncStateOffline, space.SyncStateSynced}, states(), "the last re-read sees it")
	svc.Tick()
	svc.Tick()

	done := reads.Load()
	nodes.Store(0)
	svc.Tick()
	assert.Equal(t, done, reads.Load(), "the re-reads are spent")
	assert.Len(t, states(), 2)
}

// A presence read that caught a connection mid-close is corrected on
// the next tick, with no event.
func TestTick_PresenceMisreadIsCorrected(t *testing.T) {
	svc := NewService()
	defer svc.Close()
	var nodes atomic.Int32
	nodes.Store(1)
	svc.SetPeerCountsFn(func(string) (int, int, int) { return int(nodes.Load()), 0, 0 })
	var mu sync.Mutex
	var seen []space.SyncState
	svc.SubscribeStatus(func(ev space.SpaceSyncStatus) {
		mu.Lock()
		seen = append(seen, ev.State)
		mu.Unlock()
	})
	tr := svc.For("space-1")
	tr.HeadsChange("obj", []string{"h"})
	tr.HeadsApply("node", "obj", []string{"h"}, true)
	svc.Tick()
	svc.Tick() // spends the re-reads the first rollup armed
	svc.Tick()

	nodes.Store(0)
	tr.HeadsChange("obj", []string{"h2"})
	tr.HeadsApply("node", "obj", []string{"h2"}, true)
	svc.Tick()
	nodes.Store(1)
	svc.Tick()
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []space.SyncState{space.SyncStateSynced, space.SyncStateOffline, space.SyncStateSynced}, seen)
}

// A space's first rollup arms a re-read too: a baseline read that caught
// a connection mid-close is corrected on the next tick.
func TestTick_FirstRollupMisreadIsCorrected(t *testing.T) {
	svc := NewService()
	defer svc.Close()
	var nodes atomic.Int32
	svc.SetPeerCountsFn(func(string) (int, int, int) { return int(nodes.Load()), 0, 0 })
	var mu sync.Mutex
	var seen []space.SyncState
	svc.SubscribeStatus(func(ev space.SpaceSyncStatus) {
		mu.Lock()
		seen = append(seen, ev.State)
		mu.Unlock()
	})
	svc.For("space-1")
	svc.Tick()
	nodes.Store(1)
	svc.Tick()
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []space.SyncState{space.SyncStateOffline, space.SyncStateUnknown}, seen)
}

// With no event, presence is still re-read every presenceBackstopTicks
// ticks while someone subscribes.
func TestTick_BackstopRereads(t *testing.T) {
	svc := NewService()
	defer svc.Close()
	var nodes atomic.Int32
	var reads atomic.Int32
	svc.SetPeerCountsFn(func(string) (int, int, int) {
		reads.Add(1)
		return int(nodes.Load()), 0, 0
	})
	var mu sync.Mutex
	var seen []space.SyncState
	svc.SubscribeStatus(func(ev space.SpaceSyncStatus) {
		mu.Lock()
		seen = append(seen, ev.State)
		mu.Unlock()
	})
	svc.For("space-1")
	svc.Tick()
	svc.Tick() // spends the re-reads the first rollup armed
	svc.Tick()
	nodes.Store(1)
	quiet := reads.Load()
	for range presenceBackstopTicks - 1 {
		svc.Tick()
	}
	assert.Equal(t, quiet, reads.Load(), "no event: presence is not read before the backstop")
	svc.Tick()
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []space.SyncState{space.SyncStateOffline, space.SyncStateUnknown}, seen, "the backstop sees the node")
}

// A forgotten space is no longer re-read or emitted and reads Unknown;
// For starts it afresh.
func TestForget_StopsRereadsAndEvents(t *testing.T) {
	svc := NewService()
	defer svc.Close()
	var nodes atomic.Int32
	nodes.Store(1)
	svc.SetPeerCountsFn(func(string) (int, int, int) { return int(nodes.Load()), 0, 0 })
	var mu sync.Mutex
	var seen []space.SyncState
	svc.SubscribeStatus(func(ev space.SpaceSyncStatus) {
		mu.Lock()
		seen = append(seen, ev.State)
		mu.Unlock()
	})
	states := func() []space.SyncState {
		mu.Lock()
		defer mu.Unlock()
		return append([]space.SyncState(nil), seen...)
	}

	tr := svc.For("space-1")
	tr.HeadsChange("obj", []string{"h"})
	tr.HeadsApply("node", "obj", []string{"h"}, true)
	svc.Tick()
	require.Equal(t, []space.SyncState{space.SyncStateSynced}, states())

	svc.Forget("space-1")
	nodes.Store(0)
	svc.PresenceChanged()
	svc.Tick()
	assert.Equal(t, []space.SyncState{space.SyncStateSynced}, states(), "forgotten: nothing emitted")
	assert.Equal(t, space.SyncStateUnknown, svc.Status("space-1").State)

	svc.For("space-1")
	svc.Tick()
	assert.Equal(t, []space.SyncState{space.SyncStateSynced, space.SyncStateOffline}, states(), "a fresh tracker starts over")
}

// A space forgotten while the tick reads its status leaves no event
// and no baseline; one recreated in the same window is not stamped
// with the old tracker's rollup and reads on the next tick instead.
func TestTick_ForgetDuringStatusLeavesNothing(t *testing.T) {
	svc := NewService()
	defer svc.Close()
	var during atomic.Value
	during.Store(func() {})
	svc.SetPeerCountsFn(func(string) (int, int, int) {
		during.Swap(func() {}).(func())()
		return 1, 0, 0
	})
	var mu sync.Mutex
	var seen []space.SyncState
	svc.SubscribeStatus(func(ev space.SpaceSyncStatus) {
		mu.Lock()
		seen = append(seen, ev.State)
		mu.Unlock()
	})
	states := func() []space.SyncState {
		mu.Lock()
		defer mu.Unlock()
		return append([]space.SyncState(nil), seen...)
	}
	baselines := func() int {
		svc.dirtyMu.Lock()
		defer svc.dirtyMu.Unlock()
		return len(svc.lastEvent)
	}

	tr := svc.For("space-1")
	tr.HeadsChange("obj", []string{"h"})
	during.Store(func() { svc.Forget("space-1") })
	svc.Tick()
	assert.Empty(t, states(), "forgotten mid-read: nothing emitted")
	assert.Zero(t, baselines())

	tr = svc.For("space-1")
	tr.HeadsChange("obj", []string{"h"})
	during.Store(func() {
		svc.Forget("space-1")
		svc.For("space-1")
	})
	svc.Tick()
	assert.Empty(t, states(), "replaced mid-read: the old rollup is dropped")
	svc.Tick()
	assert.Equal(t, []space.SyncState{space.SyncStateUnknown}, states(), "the new tracker reads on the next tick")
	assert.Equal(t, 1, baselines())
}

func TestRollup_PlanRequiredPriorityAndTransitions(t *testing.T) {
	svc := NewService()
	defer svc.Close()

	var (
		nodes        atomic.Int32
		incompatible atomic.Bool
		canWrite     atomic.Bool
	)
	nodes.Store(1)
	canWrite.Store(false)

	svc.SetNodeIdsFn(func(string) []string { return []string{"node"} })
	svc.SetPeerCountsFn(func(string) (int, int, int) { return int(nodes.Load()), 0, 0 })
	svc.SetNetworkIncompatibleFn(incompatible.Load)
	svc.SetCanWriteFn(func(string) bool { return canWrite.Load() })
	svc.SetTotalFn(func(string) int { return 2 })

	var mu sync.Mutex
	var seen []space.SyncState
	svc.SubscribeStatus(func(ev space.SpaceSyncStatus) {
		mu.Lock()
		seen = append(seen, ev.State)
		mu.Unlock()
	})
	states := func() []space.SyncState {
		mu.Lock()
		defer mu.Unlock()
		return append([]space.SyncState(nil), seen...)
	}

	assert.Equal(t, "plan_required", space.SyncStatePlanRequired.String())

	tr := svc.For("space-1")
	// PlanRequired wins over Unknown, Syncing, and Synced; Converged reflects actual peer convergence.
	assert.Equal(t, space.SyncStatePlanRequired, svc.Status("space-1").State)
	assert.False(t, svc.Converged("space-1"))
	tr.HeadsChange("obj", []string{"h1"})
	assert.Equal(t, space.SyncStatePlanRequired, svc.Status("space-1").State, "PlanRequired wins over Syncing")
	assert.False(t, svc.Converged("space-1"))
	tr.BulkSyncedFromPeer("node")
	assert.Equal(t, space.SyncStatePlanRequired, svc.Status("space-1").State, "PlanRequired wins over Synced")
	assert.True(t, svc.Converged("space-1"))

	svc.Tick()
	assert.Equal(t, []space.SyncState{space.SyncStatePlanRequired}, states())

	// Offline wins over PlanRequired.
	nodes.Store(0)
	svc.PresenceChanged()
	assert.Equal(t, space.SyncStateOffline, svc.Status("space-1").State)
	assert.False(t, svc.Converged("space-1"))
	svc.Tick()
	assert.Equal(t, []space.SyncState{space.SyncStatePlanRequired, space.SyncStateOffline}, states())

	// Error wins over Offline and PlanRequired.
	incompatible.Store(true)
	assert.Equal(t, space.SyncStateError, svc.Status("space-1").State)
	nodes.Store(1)
	assert.Equal(t, space.SyncStateError, svc.Status("space-1").State)
	assert.False(t, svc.Converged("space-1"))
	incompatible.Store(false)
	assert.True(t, svc.Converged("space-1"))
	svc.PresenceChanged()
	svc.Tick()
	assert.Equal(t, []space.SyncState{
		space.SyncStatePlanRequired,
		space.SyncStateOffline,
		space.SyncStatePlanRequired,
	}, states())

	// Grant acquired flips PlanRequired -> Synced and emits on SubscribeStatus.
	canWrite.Store(true)
	svc.RefreshAll()
	svc.PresenceChanged()
	svc.Tick()
	assert.Equal(t, []space.SyncState{
		space.SyncStatePlanRequired,
		space.SyncStateOffline,
		space.SyncStatePlanRequired,
		space.SyncStateSynced,
	}, states())
}

func TestTracker_BulkSyncedFromPeerSince_PreservesEditAtExactRoundStartedAt(t *testing.T) {
	svc := NewService()
	defer svc.Close()

	tr := svc.For("space-1")
	tr.HeadsChange("before", []string{"h1"})
	tr.HeadsChange("exact", []string{"h2"})
	tr.HeadsChange("after", []string{"h3"})

	roundStartedAt := time.Unix(1_700_500_000, 123456789)
	tr.mu.Lock()
	tr.trees["before"].lastChanged = roundStartedAt.Add(-time.Nanosecond)
	tr.trees["exact"].lastChanged = roundStartedAt
	tr.trees["after"].lastChanged = roundStartedAt.Add(time.Nanosecond)
	tr.mu.Unlock()

	tr.BulkSyncedFromPeerSince("node-1", roundStartedAt)
	assert.Equal(t, space.SyncStateSynced, tr.Object("before").State)
	assert.Equal(t, space.SyncStateSyncing, tr.Object("exact").State, "edit at t == roundStartedAt must not be swept")
	assert.Equal(t, space.SyncStateSyncing, tr.Object("after").State)
}
