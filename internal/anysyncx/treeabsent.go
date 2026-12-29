package anysyncx

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/anyproto/any-sync/auth/authproto"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/net/pool"
	"github.com/anyproto/any-sync/net/rpc/rpcerr"
	"github.com/cespare/xxhash/v2"
	"storj.io/drpc"

	"github.com/anyproto/any-sync-sdk/internal/p2p"
	"github.com/anyproto/any-sync-sdk/space"
)

// absentGrace is how long the peers still being dialed are waited for
// once a majority of the nodes has answered.
const absentGrace = 2 * time.Second

// treeQuery asks the peers of one space what they list for one tree.
type treeQuery struct {
	pool pool.Pool
	req  *spacesyncproto.HeadSyncRequest
	// nodeIds and lanIds are dialed, globalIds only used while connected.
	nodeIds, lanIds, globalIds []string
	// ownHead is this device's entry of the tree, empty for none.
	ownHead, treeId string
	// writable: the nodes take this account's writes.
	writable bool
}

// treeAnswer is one peer's answer to a treeQuery.
type treeAnswer struct {
	err    error
	peerId string
	head   string
	node   bool
	// unreached: there is no connection to the peer.
	unreached bool
}

func (q treeQuery) confirmAbsent(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, roundDialTimeout)
	defer cancel()
	answers := make(chan treeAnswer)
	asked := 0
	ask := func(ids []string, node bool, connect func(context.Context, string) (peer.Peer, error)) {
		for _, id := range ids {
			asked++
			go func() {
				ans := q.ask(ctx, id, connect)
				ans.node = node
				answers <- ans
			}()
		}
	}
	ask(q.nodeIds, true, q.pool.Get)
	ask(q.lanIds, false, q.pool.Get)
	ask(slices.DeleteFunc(slices.Clone(q.globalIds), func(id string) bool { return slices.Contains(q.lanIds, id) }),
		false, func(ctx context.Context, id string) (peer.Peer, error) { return p2p.PickLive(ctx, q.pool, id) })

	var (
		holding, lacking, direct int
		nodeErr, directErr, held error
		majority                 = space.SyncQuorumMajority.Required(len(q.nodeIds))
		grace                    *time.Timer
	)
	for range asked {
		ans := <-answers
		switch {
		case ans.unreached:
		case ans.err == nil && ans.head != "" && ans.head != q.ownHead:
			held = fmt.Errorf("%w: peer %s lists tree %s", space.ErrSyncRoundIncomplete, ans.peerId, q.treeId)
			cancel()
		case ans.err == nil && ans.node:
			holding++
		case ans.err == nil:
			direct++
		case ans.node && errors.Is(ans.err, spacesyncproto.ErrSpaceMissing):
			lacking++
		case ans.node:
			nodeErr = fmt.Errorf("%w: node %s: %w", space.ErrSyncRoundIncomplete, ans.peerId, ans.err)
		default:
			// A direct peer refuses a space it stores and has not loaded
			// like one it lacks.
			directErr = fmt.Errorf("%w: peer %s: %w", space.ErrSyncRoundIncomplete, ans.peerId, ans.err)
		}
		if grace == nil && majority > 0 && holding+lacking >= majority {
			grace = time.AfterFunc(absentGrace, cancel)
			defer grace.Stop()
		}
	}
	answered := holding + lacking
	switch {
	case held != nil:
		return held
	case nodeErr != nil:
		return nodeErr
	case len(q.nodeIds) > 0 && answered < majority && (answered > 0 || direct == 0):
		return fmt.Errorf("%w: %d of %d nodes answered", space.ErrSyncRoundIncomplete, answered, len(q.nodeIds))
	case directErr != nil && (!q.writable || len(q.nodeIds) == 0 || holding < majority):
		return directErr
	}
	return nil
}

func (q treeQuery) ask(ctx context.Context, id string, connect func(context.Context, string) (peer.Peer, error)) treeAnswer {
	ans := treeAnswer{peerId: id}
	p, err := connect(ctx, id)
	if err != nil {
		ans.err, ans.unreached = err, true
		return ans
	}
	err = p.DoDrpc(ctx, func(conn drpc.Conn) error {
		resp, err := spacesyncproto.NewDRPCSpaceSyncClient(conn).HeadSync(ctx, q.req)
		if err != nil {
			return err
		}
		if len(resp.Results) != len(q.req.Ranges) || resp.DiffType != q.req.DiffType {
			return spacesyncproto.ErrUnexpected
		}
		ans.head = entryHead(resp, q.treeId)
		return nil
	})
	ans.err = rpcerr.Unwrap(err)
	return ans
}

// ConfirmTreeAbsent asks the sync nodes of spaceId and its direct peers,
// all at once, what they list for treeId. It returns nil if no peer it
// reached lists heads this device lacks, and:
//   - a majority of the nodes answered, or none could be reached and a
//     direct peer answered. A node may answer that it lacks the space;
//   - every peer it reached answered. Direct peers may fail when a
//     majority of the nodes holds the space and takes this account's
//     writes.
//
// Anything else is space.ErrSyncRoundIncomplete. A space with nobody to
// ask, as a local-only one, confirms.
func (a *App) ConfirmTreeAbsent(ctx context.Context, spaceId, treeId string) error {
	h, err := a.GetSpace(ctx, spaceId)
	if err != nil {
		return err
	}
	rt, ok := h.(*spaceRuntime)
	if !ok {
		return fmt.Errorf("%w: no runtime", space.ErrSyncRoundIncomplete)
	}
	if a.IsLocalOnly(spaceId) {
		return nil
	}
	ctx, release, err := rt.enter(ctx, false)
	if err != nil {
		return err
	}
	defer release()
	// Read before the peers are asked: a tree that arrives meanwhile must
	// not make their entry look known.
	own, err := rt.cs.HandleRangeRequest(ctx, treeEntryRequest(spaceId, treeId))
	if err != nil {
		return err
	}
	q := treeQuery{
		pool:     a.Pool(),
		req:      treeEntryRequest(spaceId, treeId),
		nodeIds:  a.responsibleNodeIds(spaceId),
		ownHead:  entryHead(own, treeId),
		treeId:   treeId,
		writable: a.CanWrite(authproto.Permission_SyncWrite, spaceId),
	}
	if src := a.peerManagers.localPeers; src != nil {
		q.lanIds = src.LocalPeerIds(spaceId)
	}
	if src := a.peerManagers.globalPeers; src != nil {
		q.globalIds = src.GlobalPeerIds(spaceId)
	}
	return q.confirmAbsent(ctx)
}

// treeEntryRequest asks for the one entry of treeId in the list of the
// space's trees and their heads.
func treeEntryRequest(spaceId, treeId string) *spacesyncproto.HeadSyncRequest {
	at := xxhash.Sum64String(treeId)
	return &spacesyncproto.HeadSyncRequest{
		SpaceId:  spaceId,
		DiffType: spacesyncproto.DiffType_V3,
		Ranges:   []*spacesyncproto.HeadSyncRange{{From: at, To: at, Elements: true}},
	}
}

func entryHead(resp *spacesyncproto.HeadSyncResponse, treeId string) string {
	for _, r := range resp.Results {
		for _, e := range r.Elements {
			if e.Id == treeId {
				return e.Head
			}
		}
	}
	return ""
}
