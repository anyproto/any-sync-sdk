package anysyncx

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/anyproto/any-sync/auth/authproto"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/net/rpc/rpcerr"
	"storj.io/drpc"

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
	// namesTree: the diff named the tree the round looks for.
	namesTree bool
}

// clean reports a full comparison that named nothing to sync.
func (r peerRound) clean() bool {
	return r.err == nil && r.compared && r.unsettled == 0
}

// syncRoundCollector gathers the per-peer results of one sync round. It
// travels in the round's context: the peer manager reads the quorum
// from it and the tree syncer reports into it.
type syncRoundCollector struct {
	peers map[string]peerRound
	// treeId is the tree the round looks for, empty for none.
	treeId string
	// asked holds the peers the round set out to compare with.
	asked  []peer.Peer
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

// ask keeps the peers the round starts with; a tree fetched within the
// round asks for peers again.
func (c *syncRoundCollector) ask(peers []peer.Peer) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.asked == nil {
		c.asked = append([]peer.Peer{}, peers...)
	}
}

// treeAbsent fails if an asked peer named the tree. Otherwise it returns
// the asked peers whose comparison did not end well, and whether one of
// nodeIds compared in full.
func (c *syncRoundCollector) treeAbsent(nodeIds []string) (failed []peer.Peer, nodeCompared bool, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, p := range c.asked {
		r := c.peers[p.Id()]
		if r.namesTree {
			return nil, false, fmt.Errorf("%w: peer %s names tree %s", space.ErrSyncRoundIncomplete, p.Id(), c.treeId)
		}
		if r.err != nil || !r.compared {
			failed = append(failed, p)
			continue
		}
		nodeCompared = nodeCompared || slices.Contains(nodeIds, p.Id())
	}
	return failed, nodeCompared, nil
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

// syncRoundSpec is one sync round: the runtime it runs on, the quorum and
// the upper layer's count of apply gaps (nil for none).
type syncRoundSpec struct {
	rt        *spaceRuntime
	applyGaps func() int
	quorum    space.SyncQuorum
}

// RunSyncRound compares spaceId with its responsible sync nodes and
// returns nil only if the quorum answered, every node that answered
// named no tree to sync, and the space is settled afterwards, applyGaps
// included. The runtime the round ran on must still be the space's
// runtime, and the set of responsible nodes the same as before.
func (a *App) RunSyncRound(ctx context.Context, spaceId string, quorum space.SyncQuorum, applyGaps func() int) error {
	h, err := a.GetSpace(ctx, spaceId)
	if err != nil {
		return err
	}
	rt, ok := h.(*spaceRuntime)
	if !ok {
		return fmt.Errorf("%w: no runtime", space.ErrSyncRoundIncomplete)
	}
	return a.syncRound(ctx, syncRoundSpec{rt: rt, applyGaps: applyGaps, quorum: quorum})
}

func (a *App) syncRound(ctx context.Context, spec syncRoundSpec) error {
	spaceId := spec.rt.id
	nodeIds := a.responsibleNodeIds(spaceId)
	if len(nodeIds) == 0 {
		return fmt.Errorf("%w: no responsible nodes", space.ErrSyncRoundIncomplete)
	}
	coll := newSyncRoundCollector(spec.quorum)
	if err := spec.rt.SyncHeads(withSyncRound(ctx, coll)); err != nil {
		return err
	}
	if !slices.Equal(nodeIds, a.responsibleNodeIds(spaceId)) {
		return fmt.Errorf("%w: responsible nodes changed", space.ErrSyncRoundIncomplete)
	}
	if err := coll.verdict(nodeIds); err != nil {
		return err
	}
	// Read for the syncer that ran the round: a space reloaded meanwhile
	// has one that compared nothing, over storage that may be another.
	if st := a.syncerState(spaceId, spec.rt.ts, spec.applyGaps); !st.Settled() {
		return fmt.Errorf("%w: %+v", space.ErrSyncRoundIncomplete, st)
	}
	return nil
}

// ConfirmTreeAbsent runs one sync round and returns nil only if no peer
// it reached named treeId and every one compared spaceId in full; a node
// that did, and takes this account's writes, is enough. SyncHeads alone
// returns nil also when a comparison or the fetch of the tree failed. A
// round with nobody to ask, as on a local-only space, confirms.
func (a *App) ConfirmTreeAbsent(ctx context.Context, spaceId, treeId string) error {
	h, err := a.GetSpace(ctx, spaceId)
	if err != nil {
		return err
	}
	return a.confirmTreeAbsent(ctx, h, treeId)
}

func (a *App) confirmTreeAbsent(ctx context.Context, h SpaceHandle, treeId string) error {
	coll := newSyncRoundCollector(space.SyncQuorumOne)
	coll.treeId = treeId
	if err := h.SyncHeads(withSyncRound(ctx, coll)); err != nil {
		return err
	}
	spaceId := h.Id()
	nodeIds := a.responsibleNodeIds(spaceId)
	failed, nodeCompared, err := coll.treeAbsent(nodeIds)
	if err != nil || len(failed) == 0 {
		return err
	}
	// A node that refuses this account's writes can lack what a direct
	// peer holds.
	if nodeCompared && a.CanWrite(authproto.Permission_SyncWrite, spaceId) {
		return nil
	}
	// A node that lacks the space and is not given it, for want of a
	// grant or of the coordinator's receipt, reports nothing to the round.
	// A direct peer refuses a space it stores and has not loaded too, so
	// its refusal proves nothing.
	for _, p := range failed {
		if !slices.Contains(nodeIds, p.Id()) || !lacksSpace(ctx, p, spaceId) {
			return fmt.Errorf("%w: not compared with %s", space.ErrSyncRoundIncomplete, p.Id())
		}
	}
	return nil
}

// lacksSpace reports that node p answers that it does not hold spaceId.
func lacksSpace(ctx context.Context, p peer.Peer, spaceId string) bool {
	ctx, cancel := context.WithTimeout(ctx, nodePullTimeout)
	defer cancel()
	err := p.DoDrpc(ctx, func(conn drpc.Conn) error {
		_, err := spacesyncproto.NewDRPCSpaceSyncClient(conn).HeadSync(ctx, &spacesyncproto.HeadSyncRequest{
			SpaceId:  spaceId,
			DiffType: spacesyncproto.DiffType_V3,
			Ranges:   []*spacesyncproto.HeadSyncRange{{To: math.MaxUint64}},
		})
		return err
	})
	return errors.Is(rpcerr.Unwrap(err), spacesyncproto.ErrSpaceMissing)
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

// LocalSyncState reads spaceId's tree counters; ApplyGaps is zero.
func (a *App) LocalSyncState(spaceId string) space.LocalSyncState {
	return a.LocalSyncStateWith(spaceId, nil)
}

// LocalSyncStateWith reads spaceId's counters in the order a tree moves
// through them: Syncing, Parked, applyGaps (the upper layer's count,
// nil for none), Loaded last. A tree is parked before it stops counting
// as syncing, and a closing space closes its sync job before its rounds
// drop the trees they have not reached, so a reading across either step
// is not settled. Loaded needs the syncer the counters were read from to
// be the space's current one, with its job open.
func (a *App) LocalSyncStateWith(spaceId string, applyGaps func() int) space.LocalSyncState {
	a.syncersMu.Lock()
	ts := a.syncers[spaceId]
	a.syncersMu.Unlock()
	return a.syncerState(spaceId, ts, applyGaps)
}

// syncerState is LocalSyncStateWith for the tree syncer ts: Loaded only
// while ts is the space's current one.
func (a *App) syncerState(spaceId string, ts *treeSyncerAdapter, applyGaps func() int) (st space.LocalSyncState) {
	if ts != nil {
		st.Syncing = ts.syncingCount()
	}
	st.Parked = a.ParkedTreeCount(spaceId)
	if applyGaps != nil {
		st.ApplyGaps = applyGaps()
	}
	st.Loaded = ts != nil && a.syncLoaded(spaceId, ts)
	return st
}

// syncLoaded reports that spaceId is resident and not closing, ts is
// still its tree syncer and the sync job is open.
func (a *App) syncLoaded(spaceId string, ts *treeSyncerAdapter) bool {
	if r, _ := a.resident(spaceId); r == nil {
		return false
	}
	a.syncersMu.Lock()
	current := a.syncers[spaceId]
	a.syncersMu.Unlock()
	return current == ts && !ts.job.isClosed()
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
