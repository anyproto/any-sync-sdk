package anysyncx

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	anynet "github.com/anyproto/any-sync/net"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/net/pool"
	"github.com/anyproto/any-sync/net/rpc/rpctest"
	"github.com/anyproto/any-sync/nodeconf"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// pullNode answers SpacePull with the header it holds, and that any
// other space is missing. With stalled set it takes the request and
// does not answer until stalled is closed.
type pullNode struct {
	spacesyncproto.DRPCSpaceSyncUnimplementedServer
	header  *spacesyncproto.RawSpaceHeaderWithId
	stalled chan struct{}
	asked   atomic.Int32
}

func (n *pullNode) SpacePull(ctx context.Context, req *spacesyncproto.SpacePullRequest) (*spacesyncproto.SpacePullResponse, error) {
	n.asked.Add(1)
	if n.stalled != nil {
		select {
		case <-n.stalled:
		case <-ctx.Done():
		}
		return nil, ctx.Err()
	}
	if n.header == nil || n.header.Id != req.Id {
		return nil, spacesyncproto.ErrSpaceMissing
	}
	return &spacesyncproto.SpacePullResponse{Payload: &spacesyncproto.SpacePayload{SpaceHeader: n.header}}, nil
}

type responsibleNodes struct {
	nodeconf.Service
	ids []string
}

func (n responsibleNodes) NodeIds(string) []string { return n.ids }

// The header comes from the first responsible node that holds the
// space: a node out of reach, and one the space has not reached, are
// passed over. The space is missing when every responsible node says
// so, and the nodes are out of reach when one that could hold it is.
func TestNodeClient_SpaceHeader(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	header := &spacesyncproto.RawSpaceHeaderWithId{Id: "space.1", RawHeader: []byte("header")}

	peers := rpctest.NewTestPool()
	// connect puts node in the pool and returns its peer id.
	connect := func(name string, node *pullNode) string {
		server := rpctest.NewTestServer()
		require.NoError(t, spacesyncproto.DRPCRegisterSpaceSync(server, node))
		p, err := server.Dial(name)
		require.NoError(t, err)
		t.Cleanup(func() { _ = p.Close() })
		require.NoError(t, peers.AddPeer(ctx, p))
		return p.Id()
	}
	without, holder, last := &pullNode{}, &pullNode{header: header}, &pullNode{header: header}
	inReach := []string{connect("without", without), connect("holder", holder), connect("last", last)}
	client := &nodeClient{
		pool:     peers,
		nodeConf: responsibleNodes{ids: append([]string{"out of reach"}, inReach...)},
		turn:     nodePullTimeout,
	}

	got, err := client.SpaceHeader(ctx, header.Id)
	require.NoError(t, err)
	assert.Equal(t, header.RawHeader, got.GetRawHeader())
	assert.EqualValues(t, 1, without.asked.Load())
	assert.EqualValues(t, 1, holder.asked.Load())
	assert.Zero(t, last.asked.Load())

	// No node in reach holds the space, and one is out of reach.
	_, err = client.SpaceHeader(ctx, "other.1")
	require.ErrorIs(t, err, anynet.ErrUnableToConnect)

	// No responsible node holds the space.
	client.nodeConf = responsibleNodes{ids: inReach}
	_, err = client.SpaceHeader(ctx, "other.1")
	require.ErrorIs(t, err, spacesyncproto.ErrSpaceMissing)

	// No responsible node is in reach.
	client.nodeConf = responsibleNodes{ids: []string{"out of reach"}}
	_, err = client.SpaceHeader(ctx, header.Id)
	require.ErrorIs(t, err, anynet.ErrUnableToConnect)
}

// silentPool is a pool in which the dial of one node runs until its
// context ends: the node is down, and nothing resets the connection.
type silentPool struct {
	pool.Pool
	silent string
}

func (p silentPool) Get(ctx context.Context, id string) (peer.Peer, error) {
	if id == p.silent {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return p.Pool.Get(ctx, id)
}

// Each node has its own turn. The first responsible node is silent and
// the second holds the space: the silent one costs its turn only, the
// header comes from the second, and a parent asked for this way reads
// as held.
func TestNodeClient_SpaceHeader_SilentNodeCostsItsTurnOnly(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	header := &spacesyncproto.RawSpaceHeaderWithId{Id: "space.1", RawHeader: []byte("header")}

	peers := rpctest.NewTestPool()
	holder := &pullNode{header: header}
	server := rpctest.NewTestServer()
	require.NoError(t, spacesyncproto.DRPCRegisterSpaceSync(server, holder))
	p, err := server.Dial("holder")
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })
	require.NoError(t, peers.AddPeer(ctx, p))

	const turn = 100 * time.Millisecond
	client := &nodeClient{
		pool:     silentPool{Pool: peers, silent: "silent"},
		nodeConf: responsibleNodes{ids: []string{"silent", p.Id()}},
		turn:     turn,
	}
	started := time.Now()
	got, err := client.SpaceHeader(ctx, header.Id)
	require.NoError(t, err)
	assert.Equal(t, header.RawHeader, got.GetRawHeader())
	assert.GreaterOrEqual(t, time.Since(started), turn, "the silent node had its turn")
	assert.EqualValues(t, 1, holder.asked.Load())

	cred := newCredentialProvider(newLocalOnlySpaces())
	cred.nodes = client
	assert.NoError(t, cred.askNodes(ctx, header.Id), "the parent reads as held")
	assert.ErrorIs(t, cred.askNodes(ctx, "other.1"), anynet.ErrUnableToConnect,
		"a space the node in reach misses may be on the silent one")
}

// The caller's context ends while a node is dialled: the error reads as
// no connection and keeps the context's error in its chain.
func TestNodeClient_SpaceHeader_CallerEndsInTheDial(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// The node's turn outlasts the caller.
	client := &nodeClient{
		pool:     silentPool{Pool: rpctest.NewTestPool(), silent: "silent"},
		nodeConf: responsibleNodes{ids: []string{"silent"}},
		turn:     30 * time.Second,
	}

	callCtx, cancelCall := context.WithCancel(ctx)
	defer cancelCall()
	time.AfterFunc(20*time.Millisecond, cancelCall)
	_, err := client.SpaceHeader(callCtx, "space.1")
	require.ErrorIs(t, err, anynet.ErrUnableToConnect)
	require.ErrorIs(t, err, context.Canceled)

	cred := newCredentialProvider(newLocalOnlySpaces())
	cred.nodes = client
	err = cred.askNodes(callCtx, "space.1")
	require.ErrorIs(t, err, anynet.ErrUnableToConnect)
	require.ErrorIs(t, err, context.Canceled)

	// A node's turn that ends is not the caller's.
	client.turn = 20 * time.Millisecond
	_, err = client.SpaceHeader(ctx, "space.1")
	require.ErrorIs(t, err, anynet.ErrUnableToConnect)
	require.NotErrorIs(t, err, context.DeadlineExceeded)
}

// stall is a node that takes SpacePull and does not answer.
func stall() *pullNode { return &pullNode{stalled: make(chan struct{})} }

// pullFixture is a signFixture whose parents the account owns, over
// these responsible nodes, each of them connected.
func pullFixture(t *testing.T, ctx context.Context, turn time.Duration, nodes ...*pullNode) *signFixture {
	t.Helper()
	peers := rpctest.NewTestPool()
	ids := make([]string, 0, len(nodes))
	for i, node := range nodes {
		server := rpctest.NewTestServer()
		require.NoError(t, spacesyncproto.DRPCRegisterSpaceSync(server, node))
		p, err := server.Dial(fmt.Sprintf("node %d", i))
		require.NoError(t, err)
		t.Cleanup(func() { _ = p.Close() })
		require.NoError(t, peers.AddPeer(ctx, p))
		if node.stalled != nil {
			t.Cleanup(func() { close(node.stalled) })
		}
		ids = append(ids, p.Id())
	}
	f := newSignFixture()
	own := func(string) bool { return true }
	f.own.Store(&own)
	f.nodes = &nodeClient{pool: peers, nodeConf: responsibleNodes{ids: ids}, turn: turn}
	return f
}

// A node that accepts the connection and does not answer within its
// turn says nothing about the parent: the sign fails with the connect
// error, also when another node answers that it misses the parent. The
// coordinator is not asked and no refusal is recorded.
func TestCredentialProvider_StalledNodeIsNotAMissingParent(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	child := testSpaceHeader(t, "parent.1")

	for name, nodes := range map[string][]*pullNode{
		"alone":                           {stall()},
		"after a node that says missing":  {{}, stall()},
		"before a node that says missing": {stall(), {}},
	} {
		t.Run(name, func(t *testing.T) {
			f := pullFixture(t, ctx, 100*time.Millisecond, nodes...)
			for _, now := range []bool{false, true} {
				_, err := f.sign(ctx, child, now)
				require.ErrorIs(t, err, anynet.ErrUnableToConnect)
				require.NotErrorIs(t, err, coordinatorproto.ErrParentSpaceNotAvailable)
			}
			for _, node := range nodes {
				assert.Positive(t, node.asked.Load(), "each node got the request")
			}
			assert.Zero(t, f.coord.calls, "the coordinator is not asked")
			assert.Empty(t, f.answers, "and no refusal is recorded")
		})
	}
}

// The caller's cancellation during the pull is not an answer of the
// nodes: the sign returns the context's error, read as no connection.
func TestCredentialProvider_CancelledPullIsNotAMissingParent(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	child := testSpaceHeader(t, "parent.1")
	stalled := stall()
	// The node's turn outlasts the caller.
	f := pullFixture(t, ctx, 30*time.Second, &pullNode{}, stalled)

	callCtx, cancelCall := context.WithCancel(ctx)
	defer cancelCall()
	go func() {
		for stalled.asked.Load() == 0 && ctx.Err() == nil {
			time.Sleep(5 * time.Millisecond)
		}
		cancelCall()
	}()
	_, err := f.sign(callCtx, child, true)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, err, anynet.ErrUnableToConnect)
	require.NotErrorIs(t, err, coordinatorproto.ErrParentSpaceNotAvailable)
	assert.Zero(t, f.coord.calls, "the coordinator is not asked")
}
