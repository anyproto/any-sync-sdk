package anysyncx

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/anyproto/any-sync/app/ldiff"
	"github.com/anyproto/any-sync/commonspace/headsync"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/net/rpc/rpctest"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/space"
)

// listNode answers with a fixed object list, or an error.
type listNode struct {
	spacesyncproto.DRPCSpaceSyncUnimplementedServer
	trees map[string]string
	err   error
}

func (n *listNode) HeadSync(ctx context.Context, req *spacesyncproto.HeadSyncRequest) (*spacesyncproto.HeadSyncResponse, error) {
	if n.err != nil {
		return nil, n.err
	}
	d := ldiff.New(32, 256)
	for id, head := range n.trees {
		d.Set(ldiff.Element{Id: id, Head: head})
	}
	return headsync.HandleRangeRequest(ctx, d, req)
}

// connectNodes returns a pool that is connected to nodes by their keys.
func connectNodes(t *testing.T, nodes map[string]*listNode) *rpctest.TestPool {
	t.Helper()
	pool := rpctest.NewTestPool()
	for id, n := range nodes {
		server := rpctest.NewTestServer()
		require.NoError(t, spacesyncproto.DRPCRegisterSpaceSync(server, n))
		p, err := server.Dial(id)
		require.NoError(t, err)
		t.Cleanup(func() { _ = p.Close() })
		require.NoError(t, pool.AddPeer(context.Background(), p))
	}
	return pool
}

func TestTreeQuery_ConfirmAbsent(t *testing.T) {
	const tree = "index"
	var (
		without = &listNode{trees: map[string]string{"other": "h"}}
		theirs  = &listNode{trees: map[string]string{"other": "h", tree: "theirs"}}
		ours    = &listNode{trees: map[string]string{tree: "ours"}}
		lacks   = &listNode{err: spacesyncproto.ErrSpaceMissing}
		fails   = &listNode{err: errors.New("not registered")}
	)
	type peers map[string]*listNode
	nodes := []string{"n1", "n2", "n3"}
	for _, tc := range []struct {
		// peers are the reachable ones: nodes n*, LAN peers l*, global g*.
		peers   peers
		name    string
		ownHead string
		// readOnly: the nodes refuse this account's writes.
		readOnly bool
		absent   bool
	}{
		{name: "no node lists it", peers: peers{"n1": without, "n2": without, "n3": without}, absent: true},
		{name: "one node lists it", peers: peers{"n1": without, "n2": theirs, "n3": without}},
		{name: "two nodes hold it, one lacks the space", peers: peers{"n1": theirs, "n2": theirs, "n3": lacks}},
		{name: "one node holds it, one lacks the space, one is down", peers: peers{"n1": theirs, "n3": lacks}},
		{name: "one node is down", peers: peers{"n1": without, "n3": without}, absent: true},
		{name: "two nodes are down", peers: peers{"n3": without}},
		{name: "two nodes are down, one lacks the space", peers: peers{"n3": lacks}},
		{name: "every node lacks the space", peers: peers{"n1": lacks, "n2": lacks, "n3": lacks}, absent: true},
		{name: "one node is down, two lack the space, no write access", peers: peers{"n1": lacks, "n2": lacks}, readOnly: true, absent: true},
		{name: "one node fails", peers: peers{"n1": without, "n2": without, "n3": fails}},
		{name: "nobody is reachable", peers: peers{}},

		{name: "only this device's own heads are listed", ownHead: "ours", peers: peers{"n1": ours, "n2": without, "n3": lacks}, absent: true},
		{name: "a node lists other heads than this device", ownHead: "ours", peers: peers{"n1": ours, "n2": theirs, "n3": ours}},

		{name: "LAN peer lists it", peers: peers{"n1": without, "n2": without, "n3": without, "l1": theirs}},
		{name: "global peer lists it", peers: peers{"n1": without, "n2": without, "n3": without, "g1": without, "g2": theirs}},
		{name: "LAN peer fails", peers: peers{"n1": without, "n2": without, "n3": without, "l1": fails}, absent: true},
		{name: "LAN peer fails, no write access", peers: peers{"n1": without, "n2": without, "n3": without, "l1": fails}, readOnly: true},
		{name: "LAN peer refuses, no write access", peers: peers{"n1": without, "n2": without, "n3": without, "l1": lacks}, readOnly: true},
		{name: "LAN peer fails, the nodes lack the space", peers: peers{"n1": lacks, "n2": lacks, "n3": without, "l1": fails}},
		{name: "every node is down, LAN peer answers", peers: peers{"l1": without}, absent: true},
		{name: "every node is down, LAN peer fails", peers: peers{"l1": fails}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			err := treeQuery{
				pool:      connectNodes(t, tc.peers),
				req:       treeEntryRequest("space.1", tree),
				nodeIds:   nodes,
				lanIds:    []string{"l1"},
				globalIds: []string{"l1", "g1", "g2"},
				ownHead:   tc.ownHead,
				treeId:    tree,
				writable:  !tc.readOnly,
			}.confirmAbsent(ctx)
			if tc.absent {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, space.ErrSyncRoundIncomplete)
		})
	}

	t.Run("nobody to ask", func(t *testing.T) {
		require.NoError(t, treeQuery{pool: rpctest.NewTestPool(), req: treeEntryRequest("space.1", tree), treeId: tree}.confirmAbsent(context.Background()))
	})

	// A node whose dial hangs is not waited for once the others answered.
	t.Run("silent node", func(t *testing.T) {
		pool := connectNodes(t, peers{"n1": without, "n3": without})
		startedAt := time.Now()
		require.NoError(t, treeQuery{
			pool: silentPool{Pool: pool, silent: "n2"}, req: treeEntryRequest("space.1", tree), nodeIds: nodes, treeId: tree, writable: true,
		}.confirmAbsent(context.Background()))
		require.Less(t, time.Since(startedAt), roundDialTimeout/2)
	})
}
