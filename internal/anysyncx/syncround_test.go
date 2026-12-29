package anysyncx

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/treesyncer"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/syncstatus"
	"github.com/anyproto/any-sync-sdk/space"
)

func TestSyncQuorumRequired(t *testing.T) {
	for _, tc := range []struct {
		quorum space.SyncQuorum
		nodes  int
		want   int
	}{
		{space.SyncQuorumOne, 0, 0},
		{space.SyncQuorumOne, 3, 1},
		{space.SyncQuorumMajority, 1, 1},
		{space.SyncQuorumMajority, 2, 2},
		{space.SyncQuorumMajority, 3, 2},
		{space.SyncQuorumMajority, 5, 3},
		{space.SyncQuorumAll, 3, 3},
	} {
		assert.Equal(t, tc.want, tc.quorum.Required(tc.nodes), "quorum %d of %d", tc.quorum, tc.nodes)
	}
}

// The verdict needs the quorum of nodes clean and no answering node
// that is not: a node that named a tree or failed fails the round even
// when the others make the quorum.
func TestSyncRoundCollectorVerdict(t *testing.T) {
	nodes := []string{"n1", "n2", "n3"}
	clean := func(id string) peerRound { return peerRound{peerId: id, compared: true} }
	for _, tc := range []struct {
		name   string
		quorum space.SyncQuorum
		rounds []peerRound
		ok     bool
	}{
		{name: "one of three", quorum: space.SyncQuorumOne, rounds: []peerRound{clean("n2")}, ok: true},
		{name: "nobody answered", quorum: space.SyncQuorumOne},
		{name: "majority", quorum: space.SyncQuorumMajority, rounds: []peerRound{clean("n1"), clean("n3")}, ok: true},
		{name: "majority short", quorum: space.SyncQuorumMajority, rounds: []peerRound{clean("n1")}},
		{name: "all", quorum: space.SyncQuorumAll, rounds: []peerRound{clean("n1"), clean("n2"), clean("n3")}, ok: true},
		{name: "all, one missing", quorum: space.SyncQuorumAll, rounds: []peerRound{clean("n1"), clean("n2")}},
		{
			name:   "quorum met, third named a tree",
			quorum: space.SyncQuorumMajority,
			rounds: []peerRound{clean("n1"), clean("n2"), {peerId: "n3", compared: true, unsettled: 1}},
		},
		{
			name:   "quorum met, third failed",
			quorum: space.SyncQuorumMajority,
			rounds: []peerRound{clean("n1"), clean("n2"), {peerId: "n3", err: ErrSpaceClosing}},
		},
		{
			name:   "quorum met, third unreachable",
			quorum: space.SyncQuorumMajority,
			rounds: []peerRound{clean("n1"), clean("n2"), {peerId: "n3", err: errPeerUnreachable, unreached: true}},
			ok:     true,
		},
		{
			name:   "all, third unreachable",
			quorum: space.SyncQuorumAll,
			rounds: []peerRound{clean("n1"), clean("n2"), {peerId: "n3", err: errPeerUnreachable, unreached: true}},
		},
		{
			name:   "not compared",
			quorum: space.SyncQuorumOne,
			rounds: []peerRound{{peerId: "n1"}},
		},
		{
			name:   "a peer that is not a node does not count",
			quorum: space.SyncQuorumOne,
			rounds: []peerRound{clean("local1")},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newSyncRoundCollector(tc.quorum)
			for _, r := range tc.rounds {
				c.record(r)
			}
			err := c.verdict(nodes)
			if tc.ok {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, space.ErrSyncRoundIncomplete)
		})
	}
}

// A peer compared twice in one round keeps the result that is not
// clean, whichever came first.
func TestSyncRoundCollectorKeepsTheUncleanResult(t *testing.T) {
	for _, order := range [][]peerRound{
		{{peerId: "n1", compared: true, unsettled: 2}, {peerId: "n1", compared: true}},
		{{peerId: "n1", compared: true}, {peerId: "n1", compared: true, unsettled: 2}},
	} {
		c := newSyncRoundCollector(space.SyncQuorumOne)
		for _, r := range order {
			c.record(r)
		}
		require.ErrorIs(t, c.verdict([]string{"n1"}), space.ErrSyncRoundIncomplete)
	}
}

// flightPool holds every Get until want of them overlap.
type flightPool struct {
	*fakePool
	f *flight
}

func (p *flightPool) Get(ctx context.Context, id string) (peer.Peer, error) {
	p.f.hold(ctx, id)
	return p.fakePool.Get(ctx, id)
}

// A round that needs more than one node dials every responsible node at
// once, returns the reachable ones and reports the others as failed.
func TestRoundDialsEveryNodeInParallel(t *testing.T) {
	m := newTestManager([]string{"n1", "n2", "n3"}, &fakeLocalPeers{ids: []string{"local1"}}, nil)
	reachable := &fakePool{peers: map[string]peer.Peer{
		"n1":     fakePeer{id: "n1"},
		"n3":     fakePeer{id: "n3"},
		"local1": fakePeer{id: "local1"},
	}}
	for _, quorum := range []space.SyncQuorum{space.SyncQuorumMajority, space.SyncQuorumAll} {
		f := newFlight(3, 5*time.Second)
		m.pool = &flightPool{fakePool: reachable, f: f}
		c := newSyncRoundCollector(quorum)
		peers, err := m.GetResponsiblePeers(withSyncRound(context.Background(), c))
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{"n1", "n3"}, peerIds(peers), "nodes only")
		assert.Equal(t, int64(3), f.peak.Load(), "dials overlap")
		assert.ErrorIs(t, c.peers["n2"].err, errPeerUnreachable)
		assert.True(t, c.peers["n2"].unreached)
	}
}

func TestRoundWithNoReachableNodeFails(t *testing.T) {
	m := newTestManager([]string{"n1", "n2"}, &fakeLocalPeers{}, nil)
	c := newSyncRoundCollector(space.SyncQuorumAll)
	_, err := m.GetResponsiblePeers(withSyncRound(context.Background(), c))
	require.ErrorIs(t, err, space.ErrSyncRoundIncomplete)
	require.ErrorIs(t, c.verdict([]string{"n1", "n2"}), space.ErrSyncRoundIncomplete)
}

// A round that needs one node picks its peers the way every other round
// does.
func TestRoundQuorumOneKeepsTheUsualPeers(t *testing.T) {
	reachable := map[string]peer.Peer{"n2": fakePeer{id: "n2"}, "local1": fakePeer{id: "local1"}}
	m := newTestManager([]string{"n1", "n2"}, &fakeLocalPeers{ids: []string{"local1"}}, reachable)
	usual, err := m.GetResponsiblePeers(context.Background())
	require.NoError(t, err)
	c := newSyncRoundCollector(space.SyncQuorumOne)
	peers, err := m.GetResponsiblePeers(withSyncRound(context.Background(), c))
	require.NoError(t, err)
	assert.Equal(t, peerIds(usual), peerIds(peers))
}

// collected runs one SyncAll under a collector and returns what the
// peer's round recorded.
func collected(t *testing.T, ts *treeSyncerAdapter, existing, missing []string) peerRound {
	t.Helper()
	c := newSyncRoundCollector(space.SyncQuorumOne)
	require.NoError(t, ts.SyncAll(withSyncRound(context.Background(), c), fakePeer{id: "n1"}, existing, missing))
	r, ok := c.peers["n1"]
	require.True(t, ok, "round recorded")
	return r
}

// A round is clean when the diff names nothing, or only trees that need
// no sync: ones selective sync declines and ones deleted meanwhile. A
// tree it fetched, pulled or parked leaves the round unsettled.
func TestSyncRoundReportsWhatTheDiffNamed(t *testing.T) {
	skipped := fmt.Errorf("build tree: %w", ErrTreeTypeSkipped)
	t.Run("empty diff", func(t *testing.T) {
		ts := newTreeSyncer("space1", &scriptedRegistry{}, nil)
		assert.True(t, collected(t, ts, nil, nil).clean())
	})
	t.Run("skipped trees", func(t *testing.T) {
		reg := &scriptedRegistry{fail: map[string]error{"new": skipped, "changed": skipped}}
		ts := newTreeSyncer("space1", reg, nil)
		assert.True(t, collected(t, ts, []string{"changed"}, []string{"new"}).clean())
	})
	t.Run("changed tree pulled", func(t *testing.T) {
		tree := &pingTree{}
		reg := &scriptedRegistry{
			trees: map[string]objecttree.ObjectTree{"changed": tree},
			has:   map[string]bool{"changed": true},
			fail:  map[string]error{"new": skipped},
		}
		ts := newTreeSyncer("space1", reg, nil)
		r := collected(t, ts, []string{"changed"}, []string{"new"})
		assert.Equal(t, 1, r.unsettled)
		assert.False(t, r.clean())
		assert.Equal(t, int64(1), tree.pings.Load())
		// The pull is in flight: only a round that names nothing confirms it.
		assert.True(t, collected(t, ts, nil, nil).clean())
	})
	t.Run("missing tree fetched", func(t *testing.T) {
		reg := &scriptedRegistry{trees: map[string]objecttree.ObjectTree{"new": headsTree{}}}
		ts := newTreeSyncer("space1", reg, nil)
		assert.Equal(t, 1, collected(t, ts, nil, []string{"new"}).unsettled)
	})
	t.Run("parked tree", func(t *testing.T) {
		reg := &scriptedRegistry{fail: map[string]error{"new": errors.New("boom")}}
		ts := newTreeSyncer("space1", reg, nil)
		assert.Equal(t, 1, collected(t, ts, nil, []string{"new"}).unsettled)
	})
	t.Run("sync job", func(t *testing.T) {
		ts := jobSyncer(t, &scriptedRegistry{}, &scriptedFetcher{})
		assert.Equal(t, 2, collected(t, ts, nil, []string{"a", "b"}).unsettled)
		assert.True(t, collected(t, ts, nil, nil).clean())
	})
	t.Run("closing syncer", func(t *testing.T) {
		ts := newTreeSyncer("space1", &scriptedRegistry{}, nil)
		require.NoError(t, ts.Close(context.Background()))
		assert.ErrorIs(t, collected(t, ts, nil, nil).err, ErrSpaceClosing)
	})
	t.Run("round context ended", func(t *testing.T) {
		ts := newTreeSyncer("space1", &scriptedRegistry{}, nil)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		c := newSyncRoundCollector(space.SyncQuorumOne)
		require.NoError(t, ts.SyncAll(withSyncRound(ctx, c), fakePeer{id: "n1"}, nil, nil))
		assert.ErrorIs(t, c.peers["n1"].err, context.Canceled)
		stats := ts.Stats()
		require.Len(t, stats, 1)
		assert.Equal(t, context.Canceled.Error(), stats[0].LastErr)
	})
}

// A job that closes under a round leaves trees unhandled: the round is
// neither clean nor read-settled, even when its own diff named nothing.
func TestSyncRoundCutShortByAClosingJob(t *testing.T) {
	check := func(t *testing.T, ts *treeSyncerAdapter, c *syncRoundCollector) {
		t.Helper()
		assert.ErrorIs(t, c.peers["n1"].err, ErrSpaceClosing)
		assert.False(t, c.peers["n1"].clean())
		require.ErrorIs(t, c.verdict([]string{"n1"}), space.ErrSyncRoundIncomplete)
		stats := ts.Stats()
		require.Len(t, stats, 1)
		assert.False(t, stats[0].ReadSettled)
		assert.Equal(t, ErrSpaceClosing.Error(), stats[0].LastErr)
	}
	t.Run("waiting for an earlier round's tree", func(t *testing.T) {
		fetching := make(chan struct{})
		f := &scriptedFetcher{onFetch: func(ctx context.Context, _ string) {
			close(fetching)
			<-ctx.Done()
		}}
		ts := jobSyncer(t, &scriptedRegistry{}, f)
		earlier, cancel := context.WithCancel(context.Background())
		earlierDone := make(chan error, 1)
		go func() { earlierDone <- ts.SyncAll(earlier, fakePeer{id: "n2"}, nil, []string{"a"}) }()
		<-fetching
		cancel()
		require.ErrorIs(t, <-earlierDone, context.Canceled)
		ts.statsMu.Lock()
		clear(ts.stats)
		ts.statsMu.Unlock()

		c := newSyncRoundCollector(space.SyncQuorumOne)
		done := make(chan error, 1)
		go func() { done <- ts.SyncAll(withSyncRound(context.Background(), c), fakePeer{id: "n1"}, nil, nil) }()
		require.Eventually(t, func() bool {
			ts.job.mu.Lock()
			defer ts.job.mu.Unlock()
			return ts.job.roundActive == 1
		}, 5*time.Second, time.Millisecond)
		ts.job.abort()
		require.NoError(t, <-done)
		check(t, ts, c)
	})
	t.Run("inline, on a parked tree", func(t *testing.T) {
		reg := &scriptedRegistry{}
		ts := newTreeSyncer("space1", reg, nil)
		ts.parked.trees["a"], ts.parked.trees["b"] = parkedTree{}, parkedTree{}
		reg.onGet = func(context.Context, string) { ts.job.abort() }
		c := newSyncRoundCollector(space.SyncQuorumOne)
		require.NoError(t, ts.SyncAll(withSyncRound(context.Background(), c), fakePeer{id: "n1"}, nil, nil))
		assert.Len(t, reg.got(), 1, "the round stops at the close")
		check(t, ts, c)
	})
}

// Only a compared round that ran to its end with an empty diff marks the
// trees of the space's sync status synced: the status outlives the
// runtime, so a round cut short by a closing job or by the end of its
// context leaves it alone.
func TestCutShortRoundLeavesTheSyncStatus(t *testing.T) {
	reg := &scriptedRegistry{}
	svc := syncstatus.NewService()
	svc.SetNodeIdsFn(func(string) []string { return []string{"n1"} })
	svc.SetPeerCountsFn(func(string) (int, int, int) { return 1, 0, 0 })
	a := &App{syncStatus: svc, parked: map[string]*parkedSet{}, tree: &treeManagerAdapter{registry: reg}}
	tracker := svc.For("space1")
	tracker.HeadsChange("local", []string{"h1"})

	ts := a.buildTreeSyncerForSpace("space1")
	ts.parked.trees["parked"] = parkedTree{}
	reg.onGet = func(context.Context, string) { ts.job.abort() }
	require.NoError(t, ts.SyncAll(context.Background(), fakePeer{id: "n1"}, nil, nil))
	require.Equal(t, []string{"parked"}, reg.got())
	assert.Equal(t, 1, tracker.PendingCount(), "the round of a closing job swept the status")

	ts = a.buildTreeSyncerForSpace("space1")
	ts.parked.trees["parked"] = parkedTree{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reg.onGet = func(context.Context, string) { cancel() }
	require.NoError(t, ts.SyncAll(ctx, fakePeer{id: "n1"}, nil, nil))
	require.Equal(t, []string{"parked", "parked"}, reg.got())
	assert.Equal(t, 1, tracker.PendingCount(), "the round of an ended context swept the status")

	reg.onGet = nil
	ts = a.buildTreeSyncerForSpace("space1")
	require.NoError(t, ts.SyncAll(context.Background(), fakePeer{id: "n1"}, nil, nil))
	assert.Zero(t, tracker.PendingCount(), "a finished round sweeps it")
}

// countingRegistry records the syncing count each time the syncer asks
// which sync path to take and each time it loads a tree.
type countingRegistry struct {
	*scriptedRegistry
	ts      *treeSyncerAdapter
	mu      sync.Mutex
	atStart []int
	atGet   []int
}

func (r *countingRegistry) PullFirstTypes(spaceId string) []string {
	r.mu.Lock()
	r.atStart = append(r.atStart, r.ts.syncingCount())
	r.mu.Unlock()
	return r.scriptedRegistry.PullFirstTypes(spaceId)
}

func (r *countingRegistry) GetTree(ctx context.Context, spaceId, treeId string) (objecttree.ObjectTree, error) {
	r.mu.Lock()
	r.atGet = append(r.atGet, r.ts.syncingCount())
	r.mu.Unlock()
	return r.scriptedRegistry.GetTree(ctx, spaceId, treeId)
}

// Every tree a diff names counts as syncing from the start of the
// round, before the first is handled, and a tree leaves the count only
// when it is handled: the count never dips between trees.
func TestSyncingCountCoversTheWholeRound(t *testing.T) {
	t.Run("inline", func(t *testing.T) {
		reg := &countingRegistry{scriptedRegistry: &scriptedRegistry{}}
		ts := newTreeSyncer("space1", reg, nil)
		reg.ts = ts
		require.NoError(t, ts.SyncAll(context.Background(), fakePeer{id: "n1"}, []string{"c"}, []string{"a", "b", "a"}))
		assert.Equal(t, []int{3, 2, 1}, reg.atGet, "named trees counted once each before any is handled")
		assert.Zero(t, ts.syncingCount())
	})
	t.Run("inline, parked retry", func(t *testing.T) {
		reg := &countingRegistry{scriptedRegistry: &scriptedRegistry{fail: map[string]error{"a": errors.New("boom")}}}
		ts := newTreeSyncer("space1", reg, nil)
		ts.now = func() time.Time { return time.Unix(0, 0) }
		reg.ts = ts
		require.NoError(t, ts.SyncAll(context.Background(), fakePeer{id: "n1"}, nil, []string{"a"}))
		assert.Zero(t, ts.syncingCount())
		assert.Equal(t, 1, ts.parked.count())
		reg.reset(nil)
		reg.atGet = nil
		ts.now = func() time.Time { return time.Unix(0, 0).Add(24 * time.Hour) }
		require.NoError(t, ts.SyncAll(context.Background(), fakePeer{id: "n1"}, nil, []string{"b"}))
		assert.Equal(t, []int{1, 1}, reg.atGet, "the named tree, then the retry")
		assert.Zero(t, ts.syncingCount())
	})
	t.Run("sync job", func(t *testing.T) {
		reg := &countingRegistry{scriptedRegistry: &scriptedRegistry{}}
		ts := jobSyncer(t, reg.scriptedRegistry, &scriptedFetcher{})
		ts.registry = reg
		reg.ts = ts
		require.NoError(t, ts.SyncAll(context.Background(), fakePeer{id: "n1"}, nil, []string{"a", "b"}))
		require.NotEmpty(t, reg.atStart)
		assert.Equal(t, 2, reg.atStart[0], "counted before the round reaches the job")
		require.NotEmpty(t, reg.atGet)
		for _, n := range reg.atGet {
			assert.Positive(t, n)
		}
		assert.Zero(t, ts.syncingCount())
	})
}

// A reader that takes Syncing before Parked never finds a failing tree
// in neither: the tree is parked before it stops counting as syncing,
// and a round queues its trees on the job before it stops counting
// them.
func TestLocalSyncStateNeverMissesATreeBeingParked(t *testing.T) {
	const trees = 50
	boom := errors.New("boom")
	failAll := func() map[string]error {
		fail := map[string]error{}
		for _, id := range backlog(trees) {
			fail[id] = boom
		}
		return fail
	}
	for name, build := range map[string]func(t *testing.T, onTree func()) *treeSyncerAdapter{
		"inline": func(_ *testing.T, onTree func()) *treeSyncerAdapter {
			reg := &scriptedRegistry{fail: failAll()}
			reg.onGet = func(context.Context, string) { onTree() }
			return newTreeSyncer("space1", reg, nil)
		},
		"sync job": func(t *testing.T, onTree func()) *treeSyncerAdapter {
			f := &scriptedFetcher{fail: failAll()}
			f.onFetch = func(context.Context, string) { onTree() }
			return jobSyncer(t, &scriptedRegistry{}, f)
		},
	} {
		t.Run(name, func(t *testing.T) {
			a := &App{
				sync:    newSpaceSyncHandler(),
				syncers: map[string]*treeSyncerAdapter{},
				parked:  map[string]*parkedSet{},
			}
			// The first tree waits for one reading taken with it in flight.
			inFlight, sampled := make(chan struct{}), make(chan struct{})
			ts := build(t, sync.OnceFunc(func() {
				close(inFlight)
				<-sampled
			}))
			ts.parked = a.parkedFor("space1")
			require.True(t, a.registerTreeSyncer("space1", ts))
			publishSpace(a.sync, &fakeResumeSpace{id: "space1"})

			var done atomic.Bool
			go func() {
				defer done.Store(true)
				_ = ts.SyncAll(context.Background(), fakePeer{id: "n1"}, nil, backlog(trees))
			}()
			<-inFlight
			st := a.LocalSyncState("space1")
			close(sampled)
			for {
				require.True(t, st.Loaded)
				require.Positive(t, st.Syncing+st.Parked, "a tree of the round is in no counter")
				if done.Load() {
					break
				}
				st = a.LocalSyncState("space1")
			}
			st = a.LocalSyncState("space1")
			assert.Zero(t, st.Syncing)
			assert.Equal(t, trees, st.Parked)
		})
	}
}

// A round hands its trees to the sync job before it stops counting
// them, and the count reads the round's share first: no reading between
// the two finds the trees in neither.
func TestSyncingCountAcrossTheHandoffToTheJob(t *testing.T) {
	hold := make(chan struct{})
	f := &scriptedFetcher{onFetch: func(context.Context, string) { <-hold }}
	ts := jobSyncer(t, &scriptedRegistry{}, f)
	for range 2000 {
		ctx, cancel := context.WithCancel(context.Background())
		round := make(chan struct{})
		go func() {
			defer close(round)
			_ = ts.SyncAll(ctx, fakePeer{id: "n1"}, nil, []string{"a"})
		}()
		// The tree stays queued behind the held fetch: from the first
		// non-zero reading on, every reading is non-zero. The loop spins:
		// a pause would step over the handoff.
		for ts.syncingCount() == 0 {
		}
		lowest := 1
		for range 50 {
			lowest = min(lowest, ts.syncingCount())
		}
		hold <- struct{}{}
		cancel()
		<-round
		for ts.job.count() > 0 {
			runtime.Gosched()
		}
		require.Equal(t, 1, lowest, "a queued tree is in no counter")
	}
	close(hold)
}

// The counters of a space that is not loaded, or is closing, say
// nothing: the state is not Loaded and never Settled.
func TestLocalSyncStateLoaded(t *testing.T) {
	a := &App{
		sync:    newSpaceSyncHandler(),
		syncers: map[string]*treeSyncerAdapter{},
		parked:  map[string]*parkedSet{},
	}
	assert.False(t, a.LocalSyncState("space1").Loaded, "never loaded")
	assert.False(t, (&App{}).LocalSyncState("space1").Loaded, "no sync handler")

	// Loading: the runtime is in the table, not published.
	rt := newSpaceRuntime(nil, "space1")
	rt.cs = &fakeResumeSpace{id: "space1"}
	a.sync.put(rt)
	ts := newTreeSyncer("space1", &scriptedRegistry{}, nil)
	require.True(t, a.registerTreeSyncer("space1", ts))
	assert.False(t, a.LocalSyncState("space1").Loaded, "loading")

	close(rt.ready)
	st := a.LocalSyncState("space1")
	assert.True(t, st.Loaded)
	assert.True(t, st.Settled())

	rt.closing.Store(true)
	st = a.LocalSyncState("space1")
	assert.False(t, st.Loaded, "closing")
	assert.False(t, st.Settled())

	// The SDK closes the sync jobs before the runtimes.
	rt.closing.Store(false)
	require.True(t, a.LocalSyncState("space1").Loaded)
	a.CloseSyncJobs()
	assert.False(t, a.LocalSyncState("space1").Loaded, "sync job closed")
}

// Loaded is read after the counters: a space that closes, or reloads
// under another tree syncer, while they are being read is not Loaded.
func TestLocalSyncStateReadsLoadedLast(t *testing.T) {
	newApp := func(t *testing.T) (*App, *spaceRuntime) {
		a := &App{
			sync:    newSpaceSyncHandler(),
			syncers: map[string]*treeSyncerAdapter{},
			parked:  map[string]*parkedSet{},
		}
		rt := newSpaceRuntime(nil, "space1")
		rt.cs = &fakeResumeSpace{id: "space1"}
		a.sync.put(rt)
		close(rt.ready)
		require.True(t, a.registerTreeSyncer("space1", newTreeSyncer("space1", &scriptedRegistry{}, nil)))
		require.True(t, a.LocalSyncState("space1").Settled())
		return a, rt
	}
	for name, during := range map[string]func(a *App, rt *spaceRuntime){
		"runtime closes":  func(_ *App, rt *spaceRuntime) { rt.closing.Store(true) },
		"sync job closes": func(a *App, _ *spaceRuntime) { a.CloseSyncJobs() },
		"space reloads": func(a *App, _ *spaceRuntime) {
			a.syncersMu.Lock()
			a.syncers["space1"] = newTreeSyncer("space1", &scriptedRegistry{}, nil)
			a.syncersMu.Unlock()
		},
	} {
		t.Run(name, func(t *testing.T) {
			a, rt := newApp(t)
			st := a.LocalSyncStateWith("space1", func() int {
				during(a, rt)
				return 0
			})
			assert.False(t, st.Loaded)
			assert.False(t, st.Settled())
		})
	}

	a, _ := newApp(t)
	st := a.LocalSyncStateWith("space1", func() int { return 2 })
	assert.True(t, st.Loaded)
	assert.Equal(t, 2, st.ApplyGaps)
	assert.False(t, st.Settled())
}

// peerDiff is what a peer's diff names in a roundSpace.
type peerDiff struct {
	existing, missing []string
	// skip leaves the peer out, the way a failed diff does.
	skip bool
}

// roundSpace runs a head sync the way the diff syncer does: it asks the
// peer manager for the round's peers and hands each one's diff to the
// tree syncer; a peer whose diff fails is skipped without an error.
type roundSpace struct {
	commonspace.Space
	id   string
	pm   *spacePeerManager
	ts   *treeSyncerAdapter
	diff map[string]peerDiff
	// after runs once every peer was compared.
	after func()
}

func (s *roundSpace) Id() string { return s.id }

func (s *roundSpace) SyncHeads(ctx context.Context) error {
	peers, err := s.pm.GetResponsiblePeers(ctx)
	if err != nil {
		return err
	}
	for _, p := range peers {
		d := s.diff[p.Id()]
		if d.skip {
			continue
		}
		// The diff syncer logs a peer's error and goes on.
		_ = s.ts.SyncAll(ctx, p, d.existing, d.missing)
	}
	if s.after != nil {
		s.after()
	}
	return nil
}

type roundFixture struct {
	a   *App
	sp  *roundSpace
	rt  *spaceRuntime
	reg *scriptedRegistry
}

func newRoundFixture(t *testing.T, nodes []string, reachable ...string) *roundFixture {
	t.Helper()
	peers := map[string]peer.Peer{}
	for _, id := range reachable {
		peers[id] = fakePeer{id: id}
	}
	m := newTestManager(nodes, &fakeLocalPeers{}, peers)
	a := &App{
		sync:     newSpaceSyncHandler(),
		syncers:  map[string]*treeSyncerAdapter{},
		parked:   map[string]*parkedSet{},
		nodeConf: m.nodeConf,
	}
	reg := &scriptedRegistry{fail: map[string]error{}}
	ts := newTreeSyncer("space1", reg, nil)
	ts.parked = a.parkedFor("space1")
	require.True(t, a.registerTreeSyncer("space1", ts))
	sp := &roundSpace{id: "space1", pm: m, ts: ts, diff: map[string]peerDiff{}}
	rt := publishSpace(a.sync, sp)
	rt.ts = ts
	return &roundFixture{a: a, sp: sp, rt: rt, reg: reg}
}

func (f *roundFixture) run(quorum space.SyncQuorum) error {
	return f.a.syncRound(context.Background(), syncRoundSpec{rt: f.rt, quorum: quorum})
}

// reload replaces the space's runtime with a fresh one that compared
// nothing.
func (f *roundFixture) reload(t *testing.T) {
	t.Helper()
	f.sp.ts.job.close()
	f.a.unregisterTreeSyncer("space1", f.sp.ts)
	ts := newTreeSyncer("space1", f.reg, nil)
	ts.parked = f.a.parkedFor("space1")
	require.True(t, f.a.registerTreeSyncer("space1", ts))
	publishSpace(f.a.sync, &roundSpace{id: "space1", pm: f.sp.pm, ts: ts}).ts = ts
}

func TestRunSyncRound(t *testing.T) {
	nodes := []string{"n1", "n2", "n3"}
	t.Run("every node clean", func(t *testing.T) {
		f := newRoundFixture(t, nodes, nodes...)
		require.NoError(t, f.run(space.SyncQuorumAll))
		require.NoError(t, f.run(space.SyncQuorumMajority))
		require.NoError(t, f.run(space.SyncQuorumOne))
	})
	t.Run("one node down", func(t *testing.T) {
		f := newRoundFixture(t, nodes, "n1", "n3")
		require.NoError(t, f.run(space.SyncQuorumMajority))
		require.ErrorIs(t, f.run(space.SyncQuorumAll), space.ErrSyncRoundIncomplete)
	})
	t.Run("two nodes down", func(t *testing.T) {
		f := newRoundFixture(t, nodes, "n2")
		require.ErrorIs(t, f.run(space.SyncQuorumMajority), space.ErrSyncRoundIncomplete)
	})
	t.Run("a node's diff failed", func(t *testing.T) {
		f := newRoundFixture(t, nodes, nodes...)
		f.sp.diff["n2"] = peerDiff{skip: true}
		require.NoError(t, f.run(space.SyncQuorumMajority))
		require.ErrorIs(t, f.run(space.SyncQuorumAll), space.ErrSyncRoundIncomplete)
	})
	t.Run("a row on one node only", func(t *testing.T) {
		f := newRoundFixture(t, nodes, nodes...)
		f.sp.diff["n3"] = peerDiff{missing: []string{"t"}}
		// The quorum is met without n3, and the round still fails.
		require.ErrorIs(t, f.run(space.SyncQuorumMajority), space.ErrSyncRoundIncomplete)
		f.sp.diff["n3"] = peerDiff{}
		require.NoError(t, f.run(space.SyncQuorumAll), "the next round confirms")
	})
	t.Run("only unselected trees named", func(t *testing.T) {
		f := newRoundFixture(t, nodes, nodes...)
		f.reg.fail["t"] = fmt.Errorf("build tree: %w", ErrTreeTypeSkipped)
		f.sp.diff["n1"] = peerDiff{existing: []string{"t"}}
		require.NoError(t, f.run(space.SyncQuorumAll))
	})
	t.Run("parked tree", func(t *testing.T) {
		f := newRoundFixture(t, nodes, nodes...)
		f.a.parkedFor("space1").trees["t"] = parkedTree{}
		f.reg.fail["t"] = errors.New("boom")
		require.ErrorIs(t, f.run(space.SyncQuorumAll), space.ErrSyncRoundIncomplete)
	})
	t.Run("no responsible nodes", func(t *testing.T) {
		f := newRoundFixture(t, nil)
		require.ErrorIs(t, f.run(space.SyncQuorumOne), space.ErrSyncRoundIncomplete)
	})
	t.Run("closing space", func(t *testing.T) {
		f := newRoundFixture(t, nodes, nodes...)
		f.rt.mu.Lock()
		f.rt.sealed = true
		f.rt.mu.Unlock()
		require.ErrorIs(t, f.run(space.SyncQuorumAll), ErrSpaceClosing)
	})
	t.Run("closing syncer", func(t *testing.T) {
		f := newRoundFixture(t, nodes, nodes...)
		f.sp.ts.job.abort()
		require.ErrorIs(t, f.run(space.SyncQuorumAll), space.ErrSyncRoundIncomplete)
	})
	t.Run("space reloaded after the comparison", func(t *testing.T) {
		f := newRoundFixture(t, nodes, nodes...)
		f.sp.after = func() { f.reload(t) }
		require.ErrorIs(t, f.run(space.SyncQuorumAll), space.ErrSyncRoundIncomplete)
		assert.True(t, f.a.LocalSyncState("space1").Settled(), "the new runtime alone looks settled")
	})
	t.Run("apply gaps", func(t *testing.T) {
		f := newRoundFixture(t, nodes, nodes...)
		gaps := 1
		spec := syncRoundSpec{rt: f.rt, applyGaps: func() int { return gaps }, quorum: space.SyncQuorumAll}
		require.ErrorIs(t, f.a.syncRound(context.Background(), spec), space.ErrSyncRoundIncomplete)
		gaps = 0
		require.NoError(t, f.a.syncRound(context.Background(), spec))
	})
}

// The syncer keeps per-peer rows for the peers it may sync with again
// and at most maxPeerStats of them.
func TestPeerStatsArePruned(t *testing.T) {
	known := map[string]bool{"n1": true, "gone": true}
	ts := newTreeSyncer("space1", &scriptedRegistry{}, nil)
	ts.keepPeer = func(peerId string) bool { return known[peerId] }
	clock := time.Unix(0, 0)
	ts.now = func() time.Time { clock = clock.Add(time.Second); return clock }
	sync1 := func(id string) {
		require.NoError(t, ts.SyncGated(context.Background(), fakePeer{id: id}, treesyncer.GatedRound{Number: 1, Withheld: []string{"w"}}))
	}
	sync1("n1")
	sync1("gone")
	require.Len(t, ts.Stats(), 2)

	delete(known, "gone")
	sync1("n1")
	require.Len(t, ts.Stats(), 1)
	ts.statsMu.Lock()
	assert.NotContains(t, ts.withheld, "gone")
	assert.NotContains(t, ts.gatedMaxRound, "gone")
	assert.NotContains(t, ts.peerSeq, "gone")
	ts.statsMu.Unlock()

	// A peer keepPeer does not name keeps its row for the round it is in.
	sync1("stranger")
	assert.Len(t, ts.Stats(), 2)

	ts.keepPeer = nil
	for i := range maxPeerStats + 10 {
		sync1(fmt.Sprintf("p%03d", i))
	}
	stats := ts.Stats()
	require.Len(t, stats, maxPeerStats)
	ids := make([]string, 0, len(stats))
	for _, s := range stats {
		ids = append(ids, s.PeerId)
	}
	assert.Contains(t, ids, fmt.Sprintf("p%03d", maxPeerStats+9), "the latest stays")
	assert.NotContains(t, ids, "n1", "the oldest goes")
}

// A closed space leaves no empty parked set behind; one that holds
// trees stays for the next load.
func TestUnregisterTreeSyncerPrunesTheEmptyParkedSet(t *testing.T) {
	a := &App{syncers: map[string]*treeSyncerAdapter{}, parked: map[string]*parkedSet{}}
	for _, tc := range []struct {
		spaceId string
		parked  int
	}{{"empty", 0}, {"holding", 1}} {
		ts := newTreeSyncer(tc.spaceId, &scriptedRegistry{}, nil)
		ts.parked = a.parkedFor(tc.spaceId)
		if tc.parked > 0 {
			ts.parked.trees["t"] = parkedTree{}
		}
		require.True(t, a.registerTreeSyncer(tc.spaceId, ts))
		a.unregisterTreeSyncer(tc.spaceId, ts)
		assert.Nil(t, syncerOf(a, tc.spaceId))
		assert.Equal(t, tc.parked, a.ParkedTreeCount(tc.spaceId))
	}
	assert.NotContains(t, a.parked, "empty")
	assert.Contains(t, a.parked, "holding")
}

func TestClearParkedTree(t *testing.T) {
	a := &App{syncers: map[string]*treeSyncerAdapter{}, parked: map[string]*parkedSet{}}
	a.ClearParkedTree("never", "t")
	p := a.parkedFor("space1")
	p.trees["t"], p.trees["u"] = parkedTree{}, parkedTree{}
	a.ClearParkedTree("space1", "t")
	assert.Equal(t, 1, a.ParkedTreeCount("space1"))
	assert.Contains(t, p.trees, "u")
}

// A tree is absent once every reached peer compared the space in full
// without naming it, or a node that takes writes did.
func TestConfirmTreeAbsent(t *testing.T) {
	const tree = "index"
	node, lan := []string{"n1"}, []string{"lan1"}
	names := peerDiff{missing: []string{tree}}
	other := peerDiff{missing: []string{"other"}}
	for _, tc := range []struct {
		name string
		// nodes are the space's sync nodes, lan its LAN peers.
		nodes, lan []string
		// down peers cannot be dialed.
		down   []string
		diff   map[string]peerDiff
		absent bool
	}{
		{name: "node compared", nodes: node, absent: true},
		{name: "node names other trees only", nodes: node, diff: map[string]peerDiff{"n1": other}, absent: true},
		{name: "node names the tree as missing", nodes: node, diff: map[string]peerDiff{"n1": names}},
		{name: "node names the tree as changed", nodes: node, diff: map[string]peerDiff{"n1": {existing: []string{tree}}}},
		{name: "node's diff failed", nodes: node, diff: map[string]peerDiff{"n1": {skip: true}}},
		{name: "node down, nobody else", nodes: node, down: node},
		{name: "LAN peer names the tree", nodes: node, lan: lan, diff: map[string]peerDiff{"lan1": names}},
		{name: "LAN peer's diff failed, node compared", nodes: node, lan: lan, diff: map[string]peerDiff{"lan1": {skip: true}}, absent: true},
		{name: "LAN peer compared, node's diff failed", nodes: node, lan: lan, diff: map[string]peerDiff{"n1": {skip: true}}},
		{name: "LAN peer compared, node down", nodes: node, lan: lan, down: node, absent: true},
		{name: "LAN peer's diff failed, node down", nodes: node, lan: lan, down: node, diff: map[string]peerDiff{"lan1": {skip: true}}},
		{name: "nobody to ask", absent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reachable := slices.DeleteFunc(slices.Concat(tc.nodes, tc.lan), func(id string) bool { return slices.Contains(tc.down, id) })
			f := newRoundFixture(t, tc.nodes, reachable...)
			f.sp.pm.localPeers = &fakeLocalPeers{ids: tc.lan}
			for id, d := range tc.diff {
				f.sp.diff[id] = d
			}
			err := f.a.confirmTreeAbsent(context.Background(), f.rt, tree)
			if tc.absent {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
		})
	}

	// A node that lacks the space and is not given it reports nothing.
	t.Run("space missing on every node", func(t *testing.T) {
		f := newRoundFixture(t, node, node...)
		f.sp.diff["n1"] = peerDiff{skip: true}
		f.a.localOnly = newLocalOnlySpaces()
		for _, writable := range []bool{true, false} {
			f.a.auth = &fakeAuthClient{writable: writable}
			f.a.nodes = stubSpacePullNode{err: spacesyncproto.ErrSpaceMissing}
			require.NoError(t, f.a.confirmTreeAbsent(context.Background(), f.rt, tree), "writable %v", writable)
			f.a.nodes = stubSpacePullNode{err: errors.New("unreachable")}
			require.ErrorIs(t, f.a.confirmTreeAbsent(context.Background(), f.rt, tree), space.ErrSyncRoundIncomplete, "writable %v", writable)
			f.a.nodes = stubSpacePullNode{}
			require.ErrorIs(t, f.a.confirmTreeAbsent(context.Background(), f.rt, tree), space.ErrSyncRoundIncomplete, "a node has the space, writable %v", writable)
		}
	})

	// A node that refuses writes can lack what the LAN peer holds.
	t.Run("LAN peer's diff failed, refusing node compared", func(t *testing.T) {
		f := newRoundFixture(t, node, "n1", "lan1")
		f.sp.pm.localPeers = &fakeLocalPeers{ids: lan}
		f.sp.diff["lan1"] = peerDiff{skip: true}
		f.a.localOnly = newLocalOnlySpaces()
		f.a.nodes = stubSpacePullNode{err: spacesyncproto.ErrSpaceMissing}
		f.a.auth = &fakeAuthClient{writable: false}
		require.ErrorIs(t, f.a.confirmTreeAbsent(context.Background(), f.rt, tree), space.ErrSyncRoundIncomplete)
		f.sp.diff["lan1"] = peerDiff{}
		require.NoError(t, f.a.confirmTreeAbsent(context.Background(), f.rt, tree))
	})
}
