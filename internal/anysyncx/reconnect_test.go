package anysyncx

import (
	"context"
	"fmt"
	"io"
	"maps"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/commonspace/object/accountdata"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/net/peerservice"
	"github.com/anyproto/any-sync/net/pool"
	"github.com/anyproto/any-sync/net/rpc"
	rpcserver "github.com/anyproto/any-sync/net/rpc/server"
	"github.com/anyproto/any-sync/net/secureservice"
	"github.com/anyproto/any-sync/net/transport/yamux"
	"github.com/anyproto/any-sync/nodeconf"
	"github.com/anyproto/any-sync/testutil/accounttest"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/config"
)

type gateMode uint8

const (
	gateUp gateMode = iota
	gateRefuse
	gateHang
	gateBlackhole
)

// tcpGate proxies 127.0.0.1 connections to a local yamux node and can
// switch between accepting, refusing, hanging dials, blackholing live
// streams, and dropping active sessions without touching any external
// network.
type tcpGate struct {
	lis       net.Listener
	backend   string
	mode      atomic.Uint32
	hungDials atomic.Int32
	closedCh  chan struct{}
	mu        sync.Mutex
	closed    bool
	conns     map[net.Conn]struct{}
	hungConns map[net.Conn]struct{}
	wg        sync.WaitGroup
}

func newTCPGate(t *testing.T, backend string) *tcpGate {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	g := &tcpGate{
		lis:       lis,
		backend:   backend,
		closedCh:  make(chan struct{}),
		conns:     make(map[net.Conn]struct{}),
		hungConns: make(map[net.Conn]struct{}),
	}
	g.wg.Add(1)
	go g.acceptLoop()
	t.Cleanup(g.close)
	return g
}

func (g *tcpGate) addr() string { return "yamux://" + g.lis.Addr().String() }

func (g *tcpGate) setMode(m gateMode) { g.mode.Store(uint32(m)) }

func (g *tcpGate) dropActive() {
	g.mu.Lock()
	conns := slices.Collect(maps.Keys(g.conns))
	clear(g.conns)
	g.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}

func (g *tcpGate) close() {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return
	}
	g.closed = true
	close(g.closedCh)
	conns := slices.Concat(slices.Collect(maps.Keys(g.conns)), slices.Collect(maps.Keys(g.hungConns)))
	clear(g.conns)
	clear(g.hungConns)
	g.mu.Unlock()
	_ = g.lis.Close()
	for _, c := range conns {
		_ = c.Close()
	}
	g.wg.Wait()
}

func (g *tcpGate) acceptLoop() {
	defer g.wg.Done()
	for {
		client, err := g.lis.Accept()
		if err != nil {
			return
		}
		switch gateMode(g.mode.Load()) {
		case gateRefuse:
			_ = client.Close()
		case gateHang, gateBlackhole:
			g.mu.Lock()
			if g.closed {
				g.mu.Unlock()
				_ = client.Close()
				return
			}
			g.hungConns[client] = struct{}{}
			g.mu.Unlock()
			g.hungDials.Add(1)
		default:
			g.wg.Add(1)
			go g.proxy(client)
		}
	}
}

func (g *tcpGate) copyLoop(dst io.Writer, src io.Reader) {
	buf := make([]byte, 32*1024)
	for {
		n, err := src.Read(buf)
		if gateMode(g.mode.Load()) == gateBlackhole {
			<-g.closedCh
			return
		}
		if n > 0 {
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

func (g *tcpGate) proxy(client net.Conn) {
	defer g.wg.Done()
	back, err := net.DialTimeout("tcp", g.backend, 2*time.Second)
	if err != nil {
		_ = client.Close()
		return
	}
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		_ = client.Close()
		_ = back.Close()
		return
	}
	g.conns[client] = struct{}{}
	g.conns[back] = struct{}{}
	g.mu.Unlock()

	defer func() {
		g.mu.Lock()
		delete(g.conns, client)
		delete(g.conns, back)
		g.mu.Unlock()
		_ = client.Close()
		_ = back.Close()
	}()

	done := make(chan struct{}, 2)
	go func() {
		g.copyLoop(back, client)
		done <- struct{}{}
	}()
	go func() {
		g.copyLoop(client, back)
		done <- struct{}{}
	}()
	<-done
	_ = client.Close()
	_ = back.Close()
	<-done
}

type localNodeConfig struct {
	nodeConf nodeconf.Configuration
}

func (c *localNodeConfig) Init(*app.App) error                 { return nil }
func (c *localNodeConfig) Name() string                        { return "config" }
func (c *localNodeConfig) GetNodeConf() nodeconf.Configuration { return c.nodeConf }
func (c *localNodeConfig) GetDrpc() rpc.Config {
	return rpc.Config{Stream: rpc.StreamConfig{MaxMsgSizeMb: 1}}
}
func (c *localNodeConfig) GetYamux() yamux.Config {
	return yamux.Config{WriteTimeoutSec: 10, DialTimeoutSec: 10}
}

type noopNodeConfSource struct{}

func (noopNodeConfSource) Init(*app.App) error { return nil }
func (noopNodeConfSource) Name() string        { return nodeconf.CNameSource }
func (noopNodeConfSource) GetLast(context.Context, string) (nodeconf.Configuration, error) {
	return nodeconf.Configuration{}, nodeconf.ErrConfigurationNotFound
}
func (noopNodeConfSource) IsNetworkNeedsUpdate(context.Context) (bool, error) { return false, nil }

type noopNodeConfStore struct{}

func (noopNodeConfStore) Init(*app.App) error { return nil }
func (noopNodeConfStore) Name() string        { return nodeconf.CNameStore }
func (noopNodeConfStore) GetLast(context.Context, string) (nodeconf.Configuration, error) {
	return nodeconf.Configuration{}, nodeconf.ErrConfigurationNotFound
}
func (noopNodeConfStore) SaveLast(context.Context, nodeconf.Configuration) error { return nil }

type mockSyncNode struct {
	spacesyncproto.DRPCSpaceSyncUnimplementedServer

	peerId   string
	gate     *tcpGate
	streams  atomic.Int32
	headSync atomic.Int32
	mu       sync.Mutex
	subIds   map[string]int
}

func (n *mockSyncNode) Name() string { return "test.mockSyncNode" }

func (n *mockSyncNode) Init(a *app.App) error {
	srv := a.MustComponent(rpcserver.CName).(rpcserver.DRPCServer)
	return spacesyncproto.DRPCRegisterSpaceSync(srv, n)
}

func (n *mockSyncNode) ObjectSyncStream(stream spacesyncproto.DRPCSpaceSync_ObjectSyncStreamStream) error {
	n.streams.Add(1)
	for {
		msg, err := stream.Recv()
		if err != nil {
			return err
		}
		if msg.SpaceId == "" && len(msg.Payload) > 0 {
			var sub spacesyncproto.SpaceSubscription
			if err := sub.UnmarshalVT(msg.Payload); err == nil && sub.Action == spacesyncproto.SpaceSubscriptionAction_Subscribe {
				n.mu.Lock()
				for _, id := range sub.SpaceIds {
					n.subIds[id]++
				}
				n.mu.Unlock()
			}
		}
	}
}

func (n *mockSyncNode) HeadSync(context.Context, *spacesyncproto.HeadSyncRequest) (*spacesyncproto.HeadSyncResponse, error) {
	n.headSync.Add(1)
	return &spacesyncproto.HeadSyncResponse{DiffType: spacesyncproto.DiffType_V3}, nil
}

func (n *mockSyncNode) subscribedCount(spaceId string) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.subIds[spaceId]
}

type localCluster struct {
	coord    *mockSyncNode
	nodes    map[string]*mockSyncNode
	nodeYAML []byte
}

func startLocalCluster(t *testing.T, treeCount int) *localCluster {
	t.Helper()
	netKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	_, fileNetPub, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)

	type nodeSpec struct {
		keys  *accountdata.AccountKeys
		lis   net.Listener
		gate  *tcpGate
		types []nodeconf.NodeType
		node  *mockSyncNode
	}

	specs := make([]nodeSpec, 0, treeCount+1)
	for i := 0; i < treeCount+1; i++ {
		peerKey, _, err := crypto.GenerateRandomEd25519KeyPair()
		require.NoError(t, err)
		keys := accountdata.New(peerKey, netKey)
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		gate := newTCPGate(t, lis.Addr().String())
		types := []nodeconf.NodeType{nodeconf.NodeTypeTree}
		if i == 0 {
			types = []nodeconf.NodeType{nodeconf.NodeTypeCoordinator}
		}
		specs = append(specs, nodeSpec{
			keys:  keys,
			lis:   lis,
			gate:  gate,
			types: types,
			node:  &mockSyncNode{peerId: keys.PeerId, gate: gate, subIds: make(map[string]int)},
		})
	}

	confNodes := make([]nodeconf.Node, 0, len(specs))
	var yamlBuf strings.Builder
	fmt.Fprintf(&yamlBuf, "id: conf1\nnetworkId: %s\nfileNetworkId: %s\nnodes:\n",
		netKey.GetPublic().Network(), fileNetPub.Network())
	for _, sp := range specs {
		confNodes = append(confNodes, nodeconf.Node{
			PeerId:    sp.keys.PeerId,
			Addresses: []string{sp.gate.addr()},
			Types:     sp.types,
		})
		typeName := "tree"
		if sp.types[0] == nodeconf.NodeTypeCoordinator {
			typeName = "coordinator"
		}
		fmt.Fprintf(&yamlBuf, "  - peerId: %s\n    addresses: [%q]\n    types: [%s]\n",
			sp.keys.PeerId, sp.gate.addr(), typeName)
	}
	nc := nodeconf.Configuration{
		Id:           "conf1",
		NetworkId:    netKey.GetPublic().Network(),
		CreationTime: time.Now(),
		Nodes:        confNodes,
	}

	cluster := &localCluster{
		nodes:    make(map[string]*mockSyncNode, treeCount),
		nodeYAML: []byte(yamlBuf.String()),
	}
	for i, sp := range specs {
		y := yamux.New()
		a := new(app.App)
		a.Register(&localNodeConfig{nodeConf: nc}).
			Register(accounttest.NewWithAcc(sp.keys)).
			Register(noopNodeConfSource{}).
			Register(noopNodeConfStore{}).
			Register(nodeconf.New()).
			Register(secureservice.New()).
			Register(rpcserver.New()).
			Register(pool.New()).
			Register(peerservice.New()).
			Register(sp.node).
			Register(y)
		require.NoError(t, a.Start(context.Background()))
		y.AddListener(sp.lis)
		t.Cleanup(func() { _ = a.Close(context.Background()) })
		if i == 0 {
			cluster.coord = sp.node
		} else {
			cluster.nodes[sp.keys.PeerId] = sp.node
		}
	}
	return cluster
}

func newClusterApp(t *testing.T, cluster *localCluster) *App {
	t.Helper()
	off := false
	a, err := New(context.Background(), config.Config{
		Storage:  config.Storage{DataDir: t.TempDir(), Topology: config.StorageShared},
		Network:  config.Network{NodeConfYAML: cluster.nodeYAML},
		P2P:      config.P2P{Enabled: &off},
		Headless: true,
	}, newTestSeedProvider(t))
	require.NoError(t, err)
	a.stream.resyncWait = 15 * time.Millisecond
	a.reconnect.ramp = []time.Duration{
		30 * time.Millisecond,
		50 * time.Millisecond,
		80 * time.Millisecond,
		100 * time.Millisecond,
		150 * time.Millisecond,
	}
	a.reconnect.maxAttempts = 8
	a.reconnect.attemptTimeout = 1500 * time.Millisecond
	t.Cleanup(func() { _ = a.Close(context.Background()) })
	return a
}

func findDisjointSpacePair(t *testing.T, nc nodeconf.Service) (idA, idB string) {
	t.Helper()
	idA = "bafyreidisjoint0.s0"
	nodesA := nc.NodeIds(idA)
	require.Len(t, nodesA, 3)
	for i := 1; i < 500; i++ {
		cand := fmt.Sprintf("bafyreidisjoint%d.s%d", i, i)
		nodesB := nc.NodeIds(cand)
		if len(nodesB) == 3 && !slices.ContainsFunc(nodesB, func(id string) bool {
			return slices.Contains(nodesA, id)
		}) {
			return idA, cand
		}
	}
	require.FailNow(t, "could not find two spaces on disjoint node groups")
	return "", ""
}

func TestReconnect_ClosesPreFlushStreamsAndRecoversDisjointNodeGroups(t *testing.T) {
	for _, tc := range []struct {
		name     string
		downMode gateMode
	}{
		{name: "down node refuses", downMode: gateRefuse},
		{name: "down node hangs dial", downMode: gateHang},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cluster := startLocalCluster(t, 8)
			a := newClusterApp(t, cluster)

			idA, idB := findDisjointSpacePair(t, a.nodeConf)
			spA := &countingSyncSpace{id: idA}
			spB := &countingSyncSpace{id: idB}
			publishSpace(a.sync, spA)
			publishSpace(a.sync, spB)

			nodesA := a.nodeConf.NodeIds(idA)
			nodesB := a.nodeConf.NodeIds(idB)

			// Open initial streams on both groups.
			a.FlushAndReconnect()
			require.Eventually(t, func() bool {
				for _, id := range slices.Concat(nodesA, nodesB) {
					if !a.hasLiveNodeStream(id, 1) {
						return false
					}
				}
				return true
			}, 5*time.Second, 20*time.Millisecond, "initial streams should open")

			preFlushStreams := a.streamPool.Streams(nodeStreamTag)
			require.Len(t, preFlushStreams, 6)

			// Simulate network loss: A[2] stays down, group B recovers late.
			downNode := nodesA[2]
			cluster.nodes[downNode].gate.setMode(tc.downMode)
			for _, id := range nodesB {
				cluster.nodes[id].gate.setMode(gateRefuse)
			}
			for _, id := range slices.Concat(nodesA, nodesB) {
				cluster.nodes[id].gate.dropActive()
			}
			require.Eventually(t, a.NeedsWakeFlush, 5*time.Second, 10*time.Millisecond)

			syncsABefore := spA.calls.Load()
			syncsBBefore := spB.calls.Load()
			subBeforeB := make(map[string]int, len(nodesB))
			for _, id := range nodesB {
				subBeforeB[id] = cluster.nodes[id].subscribedCount(idB)
			}

			a.FlushAndReconnect()

			// Pre-flush streams must be evicted from streamPool right after FlushAndReconnect returns.
			curStreams := a.streamPool.Streams(nodeStreamTag, p2pStreamTag)
			for _, old := range preFlushStreams {
				assert.False(t, slices.Contains(curStreams, old), "pre-flush stream lingered after flush")
			}

			// Group A's two live nodes reconnect even while downNode stays down.
			require.Eventually(t, func() bool {
				return a.hasLiveNodeStream(nodesA[0], 2) &&
					a.hasLiveNodeStream(nodesA[1], 2) &&
					spA.calls.Load() > syncsABefore
			}, 5*time.Second, 20*time.Millisecond, "group A should recover despite one node staying down")

			// Bring group B back late (after wave 1 already ran).
			time.Sleep(80 * time.Millisecond)
			syncsBAfterWave1 := spB.calls.Load()
			for _, id := range nodesB {
				cluster.nodes[id].gate.setMode(gateUp)
			}

			require.Eventually(t, func() bool {
				for _, id := range nodesB {
					if !a.hasLiveNodeStream(id, 2) {
						return false
					}
				}
				return spB.calls.Load() > syncsBBefore && spB.calls.Load() > syncsBAfterWave1
			}, 5*time.Second, 20*time.Millisecond, "late group B should reconnect and trigger a follow-up resync")

			assert.False(t, a.hasLiveNodeStream(downNode, 2), "down node must not have a live post-flush stream")
			for _, id := range nodesB {
				assert.Greater(t, cluster.nodes[id].subscribedCount(idB), subBeforeB[id])
			}
		})
	}
}

func TestReconnect_BlackholedStreamsDrainWithinBudget(t *testing.T) {
	cluster := startLocalCluster(t, 3)
	a := newClusterApp(t, cluster)

	spaceId := "bafyreiblackhole0.s0"
	sp := &countingSyncSpace{id: spaceId}
	publishSpace(a.sync, sp)
	nodes := a.nodeConf.NodeIds(spaceId)
	require.Len(t, nodes, 3)

	a.FlushAndReconnect()
	require.Eventually(t, func() bool {
		for _, id := range nodes {
			if !a.hasLiveNodeStream(id, 1) {
				return false
			}
		}
		return true
	}, 5*time.Second, 20*time.Millisecond, "initial streams should open")

	preFlushStreams := a.streamPool.Streams(nodeStreamTag)
	require.Len(t, preFlushStreams, 3)

	// Silently blackhole all live sockets (no FIN/RST) and stall new dials.
	for _, id := range nodes {
		cluster.nodes[id].gate.setMode(gateBlackhole)
	}
	subBefore := make(map[string]int, len(nodes))
	for _, id := range nodes {
		subBefore[id] = cluster.nodes[id].subscribedCount(spaceId)
	}
	syncsBefore := sp.calls.Load()

	start := time.Now()
	a.FlushAndReconnect()
	elapsed := time.Since(start)
	assert.Less(t, elapsed, 300*time.Millisecond, "flush on blackholed streams must not wait for transport write timeout")

	curStreams := a.streamPool.Streams(nodeStreamTag, p2pStreamTag)
	for _, old := range preFlushStreams {
		assert.False(t, slices.Contains(curStreams, old), "blackholed pre-flush stream must be evicted from streamPool")
	}

	// Restore network and verify fresh post-flush streams recover every node.
	for _, id := range nodes {
		cluster.nodes[id].gate.setMode(gateUp)
	}
	require.Eventually(t, func() bool {
		for _, id := range nodes {
			if !a.hasLiveNodeStream(id, 2) {
				return false
			}
			if cluster.nodes[id].subscribedCount(spaceId) <= subBefore[id] {
				return false
			}
		}
		return sp.calls.Load() > syncsBefore
	}, 5*time.Second, 20*time.Millisecond, "all nodes should recover after blackhole ends")
}

func TestNeedsWakeFlush_PerSpaceAndCoordinatorFallback(t *testing.T) {
	ctx := context.Background()
	cluster := startLocalCluster(t, 8)
	a := newClusterApp(t, cluster)

	// No syncable space loaded yet: coordinator connection decides.
	assert.True(t, a.NeedsWakeFlush(), "no coordinator connection yet")
	_, err := a.Pool().Get(ctx, cluster.coord.peerId)
	require.NoError(t, err)
	assert.False(t, a.NeedsWakeFlush(), "open coordinator connection covers zero-space state")

	// Local-only spaces are skipped and keep coordinator fallback.
	localId := "bafyreilocalonly.l0"
	a.MarkSpaceLocalOnly(localId)
	publishSpace(a.sync, &countingSyncSpace{id: localId})
	assert.False(t, a.NeedsWakeFlush(), "local-only space is skipped")

	// Two syncable spaces on disjoint node groups: every loaded space needs >= 1 open node.
	idA, idB := findDisjointSpacePair(t, a.nodeConf)
	publishSpace(a.sync, &countingSyncSpace{id: idA})
	publishSpace(a.sync, &countingSyncSpace{id: idB})
	assert.True(t, a.NeedsWakeFlush(), "neither space has an open sync node")

	nodesA := a.nodeConf.NodeIds(idA)
	nodesB := a.nodeConf.NodeIds(idB)

	_, err = a.Pool().Get(ctx, nodesA[0])
	require.NoError(t, err)
	assert.True(t, a.NeedsWakeFlush(), "space A is covered but space B has no open node")

	_, err = a.Pool().Get(ctx, nodesB[0])
	require.NoError(t, err)
	assert.False(t, a.NeedsWakeFlush(), "both spaces have an open sync node")
}
