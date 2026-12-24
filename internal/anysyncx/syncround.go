package anysyncx

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/anyproto/any-sync/net/peer"

	"github.com/anyproto/any-sync-sdk/space"
)

// roundDialTimeout bounds the dial of one responsible node in a round
// that compares with several: an unreachable node does not hold the
// others back for longer.
var roundDialTimeout = 15 * time.Second

// peerRound is what one peer's part of a sync round established.
type peerRound struct {
	err    error
	peerId string
	// unsettled counts the trees the diff named and the round had to
	// fetch, pull or park.
	unsettled int
	// compared: the object lists were compared in full.
	compared bool
	// unreached: the peer could not be dialed, so it took no part.
	unreached bool
}

// clean reports a full comparison that named nothing to sync.
func (r peerRound) clean() bool {
	return r.err == nil && r.compared && r.unsettled == 0
}

// syncRoundCollector gathers the per-peer results of one sync round. It
// travels in the round's context: the peer manager reads the quorum
// from it and the tree syncer reports into it.
type syncRoundCollector struct {
	peers  map[string]peerRound
	quorum space.SyncQuorum
	mu     sync.Mutex
}

func newSyncRoundCollector(quorum space.SyncQuorum) *syncRoundCollector {
	return &syncRoundCollector{peers: map[string]peerRound{}, quorum: quorum}
}

// record keeps a peer's result. A peer compared twice in one round
// keeps the result that is not clean.
func (c *syncRoundCollector) record(r peerRound) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if prev, ok := c.peers[r.peerId]; ok && !prev.clean() {
		return
	}
	c.peers[r.peerId] = r
}

// verdict checks the results against the nodes responsible for the
// space: every node that took part is clean, and they make the quorum.
// A node that could not be dialed or left no result took no part.
func (c *syncRoundCollector) verdict(nodeIds []string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	clean := 0
	for _, id := range nodeIds {
		r, ok := c.peers[id]
		switch {
		case !ok || r.unreached:
		case r.err != nil:
			return fmt.Errorf("%w: node %s: %w", space.ErrSyncRoundIncomplete, id, r.err)
		case !r.compared:
			return fmt.Errorf("%w: node %s: not compared", space.ErrSyncRoundIncomplete, id)
		case r.unsettled > 0:
			return fmt.Errorf("%w: node %s: %d trees to sync", space.ErrSyncRoundIncomplete, id, r.unsettled)
		default:
			clean++
		}
	}
	if need := c.quorum.Required(len(nodeIds)); clean < need || clean == 0 {
		return fmt.Errorf("%w: %d of %d nodes compared, need %d", space.ErrSyncRoundIncomplete, clean, len(nodeIds), need)
	}
	return nil
}

type syncRoundKey struct{}

func withSyncRound(ctx context.Context, c *syncRoundCollector) context.Context {
	return context.WithValue(ctx, syncRoundKey{}, c)
}

// syncRoundFrom returns the collector of the round ctx belongs to, nil
// for a round nobody collects.
func syncRoundFrom(ctx context.Context) *syncRoundCollector {
	c, _ := ctx.Value(syncRoundKey{}).(*syncRoundCollector)
	return c
}

// RunSyncRound compares spaceId with its responsible sync nodes and
// returns nil only if the quorum answered, every node that answered
// named no tree to sync, and no tree is syncing or parked afterwards.
// The set of responsible nodes must be the same before and after.
func (a *App) RunSyncRound(ctx context.Context, spaceId string, quorum space.SyncQuorum) error {
	h, err := a.GetSpace(ctx, spaceId)
	if err != nil {
		return err
	}
	return a.syncRound(ctx, syncRoundSpec{spaceId: spaceId, quorum: quorum, syncHeads: h.SyncHeads})
}

// syncRoundSpec is one sync round: the space, the quorum and the call
// that runs its head sync.
type syncRoundSpec struct {
	syncHeads func(ctx context.Context) error
	spaceId   string
	quorum    space.SyncQuorum
}

func (a *App) syncRound(ctx context.Context, spec syncRoundSpec) error {
	nodeIds := a.responsibleNodeIds(spec.spaceId)
	if len(nodeIds) == 0 {
		return fmt.Errorf("%w: no responsible nodes", space.ErrSyncRoundIncomplete)
	}
	coll := newSyncRoundCollector(spec.quorum)
	if err := spec.syncHeads(withSyncRound(ctx, coll)); err != nil {
		return err
	}
	if !slices.Equal(nodeIds, a.responsibleNodeIds(spec.spaceId)) {
		return fmt.Errorf("%w: responsible nodes changed", space.ErrSyncRoundIncomplete)
	}
	if err := coll.verdict(nodeIds); err != nil {
		return err
	}
	if st := a.LocalSyncState(spec.spaceId); !st.Loaded || st.Syncing > 0 || st.Parked > 0 {
		return fmt.Errorf("%w: loaded=%t syncing=%d parked=%d", space.ErrSyncRoundIncomplete, st.Loaded, st.Syncing, st.Parked)
	}
	return nil
}

// responsibleNodeIds returns the sorted ids of spaceId's sync nodes.
func (a *App) responsibleNodeIds(spaceId string) []string {
	if a.nodeConf == nil {
		return nil
	}
	ids := slices.Clone(a.nodeConf.NodeIds(spaceId))
	slices.Sort(ids)
	return ids
}

// LocalSyncState reads spaceId's tree counters, Syncing before Parked:
// a tree is parked before it stops counting as syncing. ApplyGaps is
// the upper layer's to add. A space whose sync job is closed is not
// Loaded: its rounds drop the trees they have not reached.
func (a *App) LocalSyncState(spaceId string) space.LocalSyncState {
	r, _ := a.resident(spaceId)
	a.syncersMu.Lock()
	ts := a.syncers[spaceId]
	p := a.parked[spaceId]
	a.syncersMu.Unlock()
	st := space.LocalSyncState{Loaded: r != nil && ts != nil && !ts.job.isClosed()}
	if ts != nil {
		st.Syncing = ts.syncingCount()
	}
	if p != nil {
		st.Parked = p.count()
	}
	return st
}

// roundNodePeers connects to every responsible node at once for a round
// that compares with several, and reports the ones it cannot reach to
// the collector.
func (m *spacePeerManager) roundNodePeers(ctx context.Context, c *syncRoundCollector) ([]peer.Peer, error) {
	nodeIds := m.nodeConf.NodeIds(m.spaceId)
	if len(nodeIds) == 0 {
		return nil, fmt.Errorf("%w: no responsible nodes", space.ErrSyncRoundIncomplete)
	}
	peers := make([]peer.Peer, len(nodeIds))
	var wg sync.WaitGroup
	for i, id := range nodeIds {
		wg.Add(1)
		go func() {
			defer wg.Done()
			dialCtx, cancel := context.WithTimeout(ctx, roundDialTimeout)
			defer cancel()
			p, err := m.pool.Get(dialCtx, id)
			if err != nil {
				c.record(peerRound{peerId: id, err: err, unreached: true})
				return
			}
			peers[i] = p
		}()
	}
	wg.Wait()
	peers = slices.DeleteFunc(peers, func(p peer.Peer) bool { return p == nil })
	if len(peers) == 0 {
		return nil, fmt.Errorf("%w: no responsible node reachable", space.ErrSyncRoundIncomplete)
	}
	return peers, nil
}
