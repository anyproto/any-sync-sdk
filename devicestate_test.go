package anysyncsdk

import (
	"context"
	"fmt"
	"io"
	"maps"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/commonspace/object/accountdata"
	"github.com/anyproto/any-sync/commonspace/spacepayloads"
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
	"storj.io/drpc"

	"github.com/anyproto/any-sync-sdk/config"
	"github.com/anyproto/any-sync-sdk/handler"
	"github.com/anyproto/any-sync-sdk/internal/techspace"
	"github.com/anyproto/any-sync-sdk/space"
)

type deviceGateMode uint8

const (
	deviceGateUp deviceGateMode = iota
	deviceGateRefuse
	deviceGateHang
)

type deviceTCPGate struct {
	lis       net.Listener
	backend   string
	mode      atomic.Uint32
	hungDials atomic.Int32
	mu        sync.Mutex
	closed    bool
	conns     map[net.Conn]struct{}
	hungConns map[net.Conn]struct{}
	wg        sync.WaitGroup
}

func newDeviceTCPGate(t *testing.T, backend string) *deviceTCPGate {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	g := &deviceTCPGate{
		lis:       lis,
		backend:   backend,
		conns:     make(map[net.Conn]struct{}),
		hungConns: make(map[net.Conn]struct{}),
	}
	g.wg.Add(1)
	go g.acceptLoop()
	t.Cleanup(g.close)
	return g
}

func (g *deviceTCPGate) addr() string { return "yamux://" + g.lis.Addr().String() }

func (g *deviceTCPGate) setMode(m deviceGateMode) { g.mode.Store(uint32(m)) }

func (g *deviceTCPGate) dropActive() {
	g.mu.Lock()
	conns := slices.Collect(maps.Keys(g.conns))
	clear(g.conns)
	g.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}

func (g *deviceTCPGate) close() {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return
	}
	g.closed = true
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

func (g *deviceTCPGate) acceptLoop() {
	defer g.wg.Done()
	for {
		client, err := g.lis.Accept()
		if err != nil {
			return
		}
		switch deviceGateMode(g.mode.Load()) {
		case deviceGateRefuse:
			_ = client.Close()
		case deviceGateHang:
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

func (g *deviceTCPGate) proxy(client net.Conn) {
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
		_, _ = io.Copy(back, client)
		done <- struct{}{}
	}()
	go func() {
		_, _ = io.Copy(client, back)
		done <- struct{}{}
	}()
	<-done
	_ = client.Close()
	_ = back.Close()
	<-done
}

type deviceNodeConfig struct {
	nodeConf nodeconf.Configuration
}

func (c *deviceNodeConfig) Init(*app.App) error                 { return nil }
func (c *deviceNodeConfig) Name() string                        { return "config" }
func (c *deviceNodeConfig) GetNodeConf() nodeconf.Configuration { return c.nodeConf }
func (c *deviceNodeConfig) GetDrpc() rpc.Config {
	return rpc.Config{Stream: rpc.StreamConfig{MaxMsgSizeMb: 1}}
}
func (c *deviceNodeConfig) GetYamux() yamux.Config {
	return yamux.Config{WriteTimeoutSec: 10, DialTimeoutSec: 10}
}

type deviceNoopSource struct{}

func (deviceNoopSource) Init(*app.App) error { return nil }
func (deviceNoopSource) Name() string        { return nodeconf.CNameSource }
func (deviceNoopSource) GetLast(context.Context, string) (nodeconf.Configuration, error) {
	return nodeconf.Configuration{}, nodeconf.ErrConfigurationNotFound
}
func (deviceNoopSource) IsNetworkNeedsUpdate(context.Context) (bool, error) { return false, nil }

type deviceNoopStore struct{}

func (deviceNoopStore) Init(*app.App) error { return nil }
func (deviceNoopStore) Name() string        { return nodeconf.CNameStore }
func (deviceNoopStore) GetLast(context.Context, string) (nodeconf.Configuration, error) {
	return nodeconf.Configuration{}, nodeconf.ErrConfigurationNotFound
}
func (deviceNoopStore) SaveLast(context.Context, nodeconf.Configuration) error { return nil }

type deviceSyncNode struct {
	spacesyncproto.DRPCSpaceSyncUnimplementedServer

	peerId   string
	gate     *deviceTCPGate
	streams  atomic.Int32
	mu       sync.Mutex
	subIds   map[string]int
	updates  map[string]int
	headSync map[string]int
}

func (n *deviceSyncNode) Name() string { return "test.deviceSyncNode" }

func (n *deviceSyncNode) Init(a *app.App) error {
	srv := a.MustComponent(rpcserver.CName).(rpcserver.DRPCServer)
	return spacesyncproto.DRPCRegisterSpaceSync(srv, n)
}

func (n *deviceSyncNode) ObjectSyncStream(stream spacesyncproto.DRPCSpaceSync_ObjectSyncStreamStream) error {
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
			continue
		}
		if msg.SpaceId != "" {
			n.mu.Lock()
			n.updates[msg.SpaceId]++
			n.mu.Unlock()
		}
	}
}

func (n *deviceSyncNode) HeadSync(_ context.Context, req *spacesyncproto.HeadSyncRequest) (*spacesyncproto.HeadSyncResponse, error) {
	n.mu.Lock()
	n.headSync[req.SpaceId]++
	n.mu.Unlock()
	return &spacesyncproto.HeadSyncResponse{DiffType: spacesyncproto.DiffType_V3}, nil
}

func (n *deviceSyncNode) subCount(spaceId string) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.subIds[spaceId]
}

func (n *deviceSyncNode) updateCount(spaceId string) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.updates[spaceId]
}

func (n *deviceSyncNode) headSyncCount(spaceId string) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.headSync[spaceId]
}

type disjointSpaces struct {
	spA    space.Space
	spB    space.Space
	nodesA []string
	nodesB []string
}

type deviceTestCluster struct {
	coord     *deviceSyncNode
	nodes     map[string]*deviceSyncNode
	nodeConf  nodeconf.Service
	nodeYAML  []byte
	apps      []*app.App
	gates     []*deviceTCPGate
	closeOnce sync.Once
}

func startDeviceTestCluster(t *testing.T, treeCount int) *deviceTestCluster {
	t.Helper()
	netKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	_, fileNetPub, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)

	type spec struct {
		keys  *accountdata.AccountKeys
		lis   net.Listener
		gate  *deviceTCPGate
		types []nodeconf.NodeType
		node  *deviceSyncNode
	}

	specs := make([]spec, 0, treeCount+1)
	for i := 0; i < treeCount+1; i++ {
		peerKey, _, err := crypto.GenerateRandomEd25519KeyPair()
		require.NoError(t, err)
		keys := accountdata.New(peerKey, netKey)
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		gate := newDeviceTCPGate(t, lis.Addr().String())
		types := []nodeconf.NodeType{nodeconf.NodeTypeTree}
		if i == 0 {
			types = []nodeconf.NodeType{nodeconf.NodeTypeCoordinator}
		}
		specs = append(specs, spec{
			keys:  keys,
			lis:   lis,
			gate:  gate,
			types: types,
			node: &deviceSyncNode{
				peerId:   keys.PeerId,
				gate:     gate,
				subIds:   make(map[string]int),
				updates:  make(map[string]int),
				headSync: make(map[string]int),
			},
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

	cluster := &deviceTestCluster{
		nodes:    make(map[string]*deviceSyncNode, treeCount),
		nodeYAML: []byte(yamlBuf.String()),
	}
	for i, sp := range specs {
		y := yamux.New()
		a := new(app.App)
		a.Register(&deviceNodeConfig{nodeConf: nc}).
			Register(accounttest.NewWithAcc(sp.keys)).
			Register(deviceNoopSource{}).
			Register(deviceNoopStore{}).
			Register(nodeconf.New()).
			Register(secureservice.New()).
			Register(rpcserver.New()).
			Register(pool.New()).
			Register(peerservice.New()).
			Register(sp.node).
			Register(y)
		require.NoError(t, a.Start(context.Background()))
		y.AddListener(sp.lis)
		cluster.apps = append(cluster.apps, a)
		cluster.gates = append(cluster.gates, sp.gate)
		if i == 0 {
			cluster.coord = sp.node
			cluster.nodeConf = a.MustComponent(nodeconf.CName).(nodeconf.Service)
		} else {
			cluster.nodes[sp.keys.PeerId] = sp.node
		}
	}
	t.Cleanup(cluster.close)
	return cluster
}

func (c *deviceTestCluster) close() {
	c.closeOnce.Do(func() {
		for _, g := range c.gates {
			g.close()
		}
		for _, a := range c.apps {
			_ = a.Close(context.Background())
		}
	})
}

func (c *deviceTestCluster) config(dataDir string, headless bool) config.Config {
	p2pOff := false
	return config.Config{
		Storage:  config.Storage{DataDir: dataDir, Topology: config.StorageShared},
		Network:  config.Network{NodeConfYAML: c.nodeYAML},
		P2P:      config.P2P{Enabled: &p2pOff},
		Headless: headless,
		Types: []handler.Type{{
			Id:   "wm-blocks-type",
			Name: "WMBlocks",
			Datasets: []handler.Dataset{{
				Name:        wmDataset,
				DataVersion: "wm-v1",
				Handler:     handler.DefaultHandler{},
			}},
		}},
	}
}

func (c *deviceTestCluster) openSDK(t *testing.T, ctx context.Context, headless bool) (*SDK, func() error) {
	t.Helper()
	dir := t.TempDir()
	sdk, closeSDK := openConfigured(t, ctx, dir, c.config(dir, headless))
	if !headless {
		waitBoot(t, ctx, sdk)
	}
	return sdk, closeSDK
}

func (c *deviceTestCluster) createDisjointSpaces(t *testing.T, ctx context.Context, sdk *SDK) disjointSpaces {
	t.Helper()
	first, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "ShardA"})
	require.NoError(t, err)
	nodesA := c.nodeConf.NodeIds(first.Id())
	require.Len(t, nodesA, 3)

	var replKey uint64
	for cand := uint64(1); cand <= 10000; cand++ {
		candNodes := c.nodeConf.NodeIds("probe." + strconv.FormatUint(cand, 36))
		if len(candNodes) == 3 && !slices.ContainsFunc(candNodes, func(id string) bool {
			return slices.Contains(nodesA, id)
		}) {
			replKey = cand
			break
		}
	}
	require.NotZero(t, replKey, "could not find a disjoint replication key")

	keys := sdk.app.AccountKeys()
	readKey, err := crypto.NewRandomAES()
	require.NoError(t, err)
	metaKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	idB, err := sdk.app.SpaceService().CreateSpace(ctx, spacepayloads.SpaceCreatePayload{
		SigningKey:       keys.SignKey,
		MasterKey:        keys.SignKey,
		ReadKey:          readKey,
		MetadataKey:      metaKey,
		ReplicationKey:   replKey,
		SpaceType:        space.SpaceTypeAny,
		FileProtoVersion: spacesyncproto.SpaceFileProtoVersion_SpaceFileProtoVersionV2,
	})
	require.NoError(t, err)
	addRow(t, ctx, sdk, techspace.SpaceIndexRecord{
		Id:           idB,
		RemoteStatus: techspace.StatusActive,
		LocalStatus:  techspace.StatusActive,
	})
	second, err := sdk.Spaces().Get(ctx, idB)
	require.NoError(t, err)
	nodesB := c.nodeConf.NodeIds(second.Id())
	require.Len(t, nodesB, 3)
	require.False(t, slices.ContainsFunc(nodesB, func(id string) bool {
		return slices.Contains(nodesA, id)
	}))
	return disjointSpaces{
		spA:    first,
		spB:    second,
		nodesA: nodesA,
		nodesB: nodesB,
	}
}

type fakeWallClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeWallClock(start time.Time) *fakeWallClock {
	return &fakeWallClock{now: start.Round(0)}
}

func (c *fakeWallClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeWallClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func allNodesSubscribed(cluster *deviceTestCluster, nodeIds []string, spaceId string) bool {
	for _, id := range nodeIds {
		if cluster.nodes[id].subCount(spaceId) == 0 {
			return false
		}
	}
	return true
}

func snapshotSubs(cluster *deviceTestCluster, nodeIds []string, spaceId string) map[string]int {
	out := make(map[string]int, len(nodeIds))
	for _, id := range nodeIds {
		out[id] = cluster.nodes[id].subCount(spaceId)
	}
	return out
}

func allSubsIncreased(cluster *deviceTestCluster, before map[string]int, spaceId string) bool {
	for id, prev := range before {
		if cluster.nodes[id].subCount(spaceId) <= prev {
			return false
		}
	}
	return true
}

func totalHeadSyncs(cluster *deviceTestCluster, nodeIds []string, spaceId string) int {
	sum := 0
	for _, id := range nodeIds {
		sum += cluster.nodes[id].headSyncCount(spaceId)
	}
	return sum
}

func totalUpdates(cluster *deviceTestCluster, nodeIds []string, spaceId string) int {
	sum := 0
	for _, id := range nodeIds {
		sum += cluster.nodes[id].updateCount(spaceId)
	}
	return sum
}

func TestSetDeviceState_DisjointNodeGroupsLateAndDownNode(t *testing.T) {
	for _, tc := range []struct {
		name     string
		downMode deviceGateMode
	}{
		{name: "down node refuses", downMode: deviceGateRefuse},
		{name: "down node hangs dial", downMode: deviceGateHang},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()

			cluster := startDeviceTestCluster(t, 8)
			dir := t.TempDir()
			cfg := cluster.config(dir, true)
			cfg.Sync.DialTimeout = 4 * time.Second
			sdk, _ := openConfigured(t, ctx, dir, cfg)
			clock := newFakeWallClock(time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC))
			sdk.setWallClockForTest(clock.Now)

			ds := cluster.createDisjointSpaces(t, ctx, sdk)
			spA, spB, nodesA, nodesB := ds.spA, ds.spB, ds.nodesA, ds.nodesB

			// Wait until both groups have initial streams and subscriptions.
			require.Eventually(t, func() bool {
				return allNodesSubscribed(cluster, nodesA, spA.Id()) &&
					allNodesSubscribed(cluster, nodesB, spB.Id())
			}, 10*time.Second, 20*time.Millisecond)

			// Enter background, drop all sockets, keep A[2] permanently down and bring group B back late.
			sdk.SetDeviceState(DeviceBackground, false)
			downNode := nodesA[2]
			liveA := nodesA[:2]
			cluster.nodes[downNode].gate.setMode(tc.downMode)
			for _, id := range nodesB {
				cluster.nodes[id].gate.setMode(deviceGateRefuse)
			}
			for _, id := range slices.Concat(nodesA, nodesB) {
				cluster.nodes[id].gate.dropActive()
			}
			require.Eventually(t, sdk.app.NeedsWakeFlush, 5*time.Second, 10*time.Millisecond)

			subsABefore := snapshotSubs(cluster, liveA, spA.Id())
			subsBBefore := snapshotSubs(cluster, nodesB, spB.Id())
			headABefore := totalHeadSyncs(cluster, liveA, spA.Id())
			headBBefore := totalHeadSyncs(cluster, nodesB, spB.Id())

			clock.Advance(10 * time.Second)
			wakeStart := time.Now()
			sdk.SetDeviceState(DeviceForeground, false)

			// Group A's live nodes recover even while downNode stays down or hangs.
			require.Eventually(t, func() bool {
				return allSubsIncreased(cluster, subsABefore, spA.Id()) &&
					totalHeadSyncs(cluster, liveA, spA.Id()) > headABefore
			}, 5*time.Second, 20*time.Millisecond, "space A should recover while one node stays down")
			assert.Less(t, time.Since(wakeStart), 2500*time.Millisecond, "group A recovery must not wait on downNode dial timeout")
			if tc.downMode == deviceGateHang {
				require.Eventually(t, func() bool {
					return cluster.nodes[downNode].gate.hungDials.Load() > 0
				}, 5*time.Second, 10*time.Millisecond, "down node dial should actually be hung in flight")
			}

			// Bring group B up late; the reconnect loop retries its nodes and resyncs space B.
			time.Sleep(150 * time.Millisecond)
			for _, id := range nodesB {
				cluster.nodes[id].gate.setMode(deviceGateUp)
			}
			require.Eventually(t, func() bool {
				return allSubsIncreased(cluster, subsBBefore, spB.Id()) &&
					totalHeadSyncs(cluster, nodesB, spB.Id()) > headBBefore
			}, 5*time.Second, 20*time.Millisecond, "late group B should recover")

			// Live writes push over recovered streams on both spaces.
			updABefore := totalUpdates(cluster, liveA, spA.Id())
			updBBefore := totalUpdates(cluster, nodesB, spB.Id())
			wmWrite(t, ctx, spA, 1)
			wmWrite(t, ctx, spB, 1)
			require.Eventually(t, func() bool {
				return totalUpdates(cluster, liveA, spA.Id()) > updABefore &&
					totalUpdates(cluster, nodesB, spB.Id()) > updBBefore
			}, 8*time.Second, 20*time.Millisecond, "live writes on both spaces should push over recovered streams")
		})
	}
}

func TestSetDeviceState_HungDialsAndImmediateRequest(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	cluster := startDeviceTestCluster(t, 3)
	sdk, _ := cluster.openSDK(t, ctx, false)
	clock := newFakeWallClock(time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC))
	sdk.setWallClockForTest(clock.Now)

	sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "HungDial"})
	require.NoError(t, err)
	nodeIds := cluster.nodeConf.NodeIds(sp.Id())
	require.Len(t, nodeIds, 3)

	require.Eventually(t, func() bool {
		return allNodesSubscribed(cluster, nodeIds, sp.Id())
	}, 10*time.Second, 20*time.Millisecond)

	// Enter background, cut existing sockets, park targetNode's dial, and refuse the other two so
	// NeedsWakeFlush stays deterministically true until the wake flush runs.
	sdk.SetDeviceState(DeviceBackground, false)
	targetNode := nodeIds[0]
	cluster.nodes[targetNode].gate.setMode(deviceGateHang)
	for _, id := range nodeIds[1:] {
		cluster.nodes[id].gate.setMode(deviceGateRefuse)
	}
	for _, id := range nodeIds {
		cluster.nodes[id].gate.dropActive()
	}
	require.Eventually(t, sdk.app.NeedsWakeFlush, 5*time.Second, 10*time.Millisecond)

	hungDialCtx, hungDialCancel := context.WithCancel(ctx)
	defer hungDialCancel()
	hungDone := make(chan error, 1)
	go func() {
		_, err := sdk.PoolInternal().Get(hungDialCtx, targetNode)
		hungDone <- err
	}()
	require.Eventually(t, func() bool {
		return cluster.nodes[targetNode].gate.hungDials.Load() > 0
	}, 5*time.Second, 10*time.Millisecond, "dial should be hung in flight before wake")

	// Allow new dials to targetNode while its already-accepted hung TCP socket stays stalled.
	cluster.nodes[targetNode].gate.setMode(deviceGateUp)
	require.True(t, sdk.app.NeedsWakeFlush())
	select {
	case err := <-hungDone:
		require.FailNowf(t, "hung dial finished before wake", "err=%v", err)
	default:
	}
	clock.Advance(10 * time.Second)

	start := time.Now()
	sdk.SetDeviceState(DeviceForeground, false)
	assert.Less(t, time.Since(start), 500*time.Millisecond, "SetDeviceState must return promptly after flush")
	_ = recvBefore(t, hungDone, 2*time.Second, "hung dial unblocked by flush")

	for _, id := range nodeIds[1:] {
		cluster.nodes[id].gate.setMode(deviceGateUp)
	}

	// A request started right after SetDeviceState returns must not wait on the 10s hung dial.
	reqCtx, reqCancel := context.WithTimeout(ctx, 2*time.Second)
	defer reqCancel()
	p, err := sdk.PoolInternal().Get(reqCtx, targetNode)
	require.NoError(t, err, "post-wake Pool.Get must succeed immediately")
	require.NoError(t, p.DoDrpc(reqCtx, func(conn drpc.Conn) error {
		_, callErr := spacesyncproto.NewDRPCSpaceSyncClient(conn).HeadSync(reqCtx, &spacesyncproto.HeadSyncRequest{
			SpaceId:  sp.Id(),
			DiffType: spacesyncproto.DiffType_V3,
		})
		return callErr
	}), "immediate post-wake RPC must succeed")

	// A write started right after return lands on a fresh stream, not a dying one.
	updBefore := totalUpdates(cluster, nodeIds, sp.Id())
	wmWrite(t, reqCtx, sp, 1)
	require.Eventually(t, func() bool {
		return totalUpdates(cluster, nodeIds, sp.Id()) > updBefore
	}, 5*time.Second, 20*time.Millisecond, "immediate post-wake write should push to sync nodes")
}

func TestSetDeviceState_FlickerAndWallClockRules(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	cluster := startDeviceTestCluster(t, 8)
	sdk, _ := cluster.openSDK(t, ctx, true)
	clock := newFakeWallClock(time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC))
	sdk.setWallClockForTest(clock.Now)

	// With no syncable space loaded yet, coordinator connection decides for 3s..60s wakes.
	coordPeer, err := sdk.PoolInternal().Get(ctx, cluster.coord.peerId)
	require.NoError(t, err)
	sdk.SetDeviceState(DeviceBackground, false)
	assert.False(t, coordPeer.IsClosed(), "first background with sockets intact must not flush")
	clock.Advance(10 * time.Second)
	sdk.SetDeviceState(DeviceForeground, false)
	assert.False(t, coordPeer.IsClosed(), "open coordinator prevents 10s wake flush with zero syncable spaces")

	// Two spaces on disjoint node groups.
	ds := cluster.createDisjointSpaces(t, ctx, sdk)
	spA, spB, nodesA, nodesB := ds.spA, ds.spB, ds.nodesA, ds.nodesB
	peerA, err := sdk.PoolInternal().Get(ctx, nodesA[0])
	require.NoError(t, err)
	peerB, err := sdk.PoolInternal().Get(ctx, nodesB[0])
	require.NoError(t, err)

	// Flicker under 3s does not flush, even when one space lost all its nodes.
	for _, id := range nodesB {
		cluster.nodes[id].gate.setMode(deviceGateRefuse)
		cluster.nodes[id].gate.dropActive()
	}
	require.Eventually(t, peerB.IsClosed, 5*time.Second, 10*time.Millisecond)
	require.Eventually(t, sdk.app.NeedsWakeFlush, 5*time.Second, 10*time.Millisecond)
	sdk.SetDeviceState(DeviceBackground, false)
	clock.Advance(2900 * time.Millisecond)
	sdk.SetDeviceState(DeviceForeground, false)
	assert.False(t, peerA.IsClosed(), "flicker under 3s must not flush")

	// At >= 3s, missing coverage on space B triggers a flush even while space A has an open node.
	subsBeforeFlushA := snapshotSubs(cluster, nodesA, spA.Id())
	subsBeforeFlushB := snapshotSubs(cluster, nodesB, spB.Id())
	sdk.SetDeviceState(DeviceBackground, false)
	clock.Advance(3 * time.Second)
	sdk.SetDeviceState(DeviceForeground, false)
	require.Eventually(t, peerA.IsClosed, 5*time.Second, 10*time.Millisecond, "uncovered space B must trigger flush at 3s")
	for _, id := range nodesB {
		cluster.nodes[id].gate.setMode(deviceGateUp)
	}

	// Wait until the 3s flush pass finishes recovering every node of both spaces.
	require.Eventually(t, func() bool {
		return allSubsIncreased(cluster, subsBeforeFlushA, spA.Id()) &&
			allSubsIncreased(cluster, subsBeforeFlushB, spB.Id())
	}, 10*time.Second, 20*time.Millisecond)
	peerA, err = sdk.PoolInternal().Get(ctx, nodesA[0])
	require.NoError(t, err)
	peerB, err = sdk.PoolInternal().Get(ctx, nodesB[0])
	require.NoError(t, err)
	droppedNode := nodesA[1]
	droppedPeer, err := sdk.PoolInternal().Get(ctx, droppedNode)
	require.NoError(t, err)
	cluster.nodes[droppedNode].gate.setMode(deviceGateRefuse)
	cluster.nodes[droppedNode].gate.dropActive()
	require.Eventually(t, droppedPeer.IsClosed, 5*time.Second, 10*time.Millisecond)
	require.False(t, sdk.app.NeedsWakeFlush())
	droppedSubBefore := cluster.nodes[droppedNode].subCount(spA.Id())
	cluster.nodes[droppedNode].gate.setMode(deviceGateUp)

	sdk.SetDeviceState(DeviceBackground, false)
	clock.Advance(15 * time.Second)
	sdk.SetDeviceState(DeviceForeground, false)
	assert.False(t, peerA.IsClosed(), "covered spaces must not flush at 15s")
	assert.False(t, peerB.IsClosed(), "covered spaces must not flush at 15s")
	require.Eventually(t, func() bool {
		return cluster.nodes[droppedNode].subCount(spA.Id()) > droppedSubBefore
	}, 5*time.Second, 20*time.Millisecond, "non-flush >= 3s wake should reopen missing node stream")

	// Wall-clock sleep >= 60s flushes unconditionally, even when real monotonic time barely moved
	// and every space still has an apparently open pooled peer.
	sdk.SetDeviceState(DeviceBackground, false)
	clock.Advance(20 * time.Minute)
	sdk.SetDeviceState(DeviceForeground, false)
	require.Eventually(t, func() bool {
		return peerA.IsClosed() && peerB.IsClosed()
	}, 5*time.Second, 10*time.Millisecond, "wall-clock sleep >= 60s must flush")

	// socketsLost flushes immediately on any call, including first background and < 3s.
	peerA, err = sdk.PoolInternal().Get(ctx, nodesA[0])
	require.NoError(t, err)
	sdk.SetDeviceState(DeviceBackground, true)
	require.Eventually(t, peerA.IsClosed, 5*time.Second, 10*time.Millisecond, "socketsLost on first background must flush")

	// Ensure space A and space B remain usable after the flushes.
	wmWrite(t, ctx, spA, 1)
	wmWrite(t, ctx, spB, 1)
}

func TestSetDeviceState_RepeatedBackgroundRecoversWithoutResuming(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	cluster := startDeviceTestCluster(t, 3)
	sdk, _ := cluster.openSDK(t, ctx, true)
	t0 := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	clock := newFakeWallClock(t0)
	sdk.setWallClockForTest(clock.Now)

	sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "SilentPush"})
	require.NoError(t, err)
	nodeIds := cluster.nodeConf.NodeIds(sp.Id())
	require.Len(t, nodeIds, 3)

	require.Eventually(t, func() bool {
		return allNodesSubscribed(cluster, nodeIds, sp.Id())
	}, 10*time.Second, 20*time.Millisecond)

	// First background does not flush.
	initialPeer, err := sdk.PoolInternal().Get(ctx, nodeIds[0])
	require.NoError(t, err)
	coordPeer, err := sdk.PoolInternal().Get(ctx, cluster.coord.peerId)
	require.NoError(t, err)
	sdk.SetDeviceState(DeviceBackground, false)
	assert.False(t, initialPeer.IsClosed())
	assert.False(t, coordPeer.IsClosed())
	assert.True(t, sdk.inBackgroundForTest())

	// Drop node sockets and wake on a repeated background (silent push) after 10s.
	for _, id := range nodeIds {
		cluster.nodes[id].gate.setMode(deviceGateRefuse)
		cluster.nodes[id].gate.dropActive()
	}
	require.Eventually(t, sdk.app.NeedsWakeFlush, 5*time.Second, 10*time.Millisecond)
	subsBefore := snapshotSubs(cluster, nodeIds, sp.Id())
	headBefore := totalHeadSyncs(cluster, nodeIds, sp.Id())
	clock.Advance(10 * time.Second)
	sdk.SetDeviceState(DeviceBackground, false)
	require.Eventually(t, coordPeer.IsClosed, 5*time.Second, 10*time.Millisecond, "repeated background must flush the pool")
	for _, id := range nodeIds {
		cluster.nodes[id].gate.setMode(deviceGateUp)
	}

	require.Eventually(t, func() bool {
		return allSubsIncreased(cluster, subsBefore, sp.Id()) &&
			totalHeadSyncs(cluster, nodeIds, sp.Id()) > headBefore
	}, 10*time.Second, 20*time.Millisecond, "repeated background must flush and reconnect")

	// Repeated background must NOT mark the device as resumed.
	assert.True(t, sdk.inBackgroundForTest(), "repeated background must stay in background state")

	// A second repeated background after another 5s drop is still treated as a wake (not first background).
	coordPeer, err = sdk.PoolInternal().Get(ctx, cluster.coord.peerId)
	require.NoError(t, err)
	for _, id := range nodeIds {
		cluster.nodes[id].gate.setMode(deviceGateRefuse)
		cluster.nodes[id].gate.dropActive()
	}
	require.Eventually(t, sdk.app.NeedsWakeFlush, 5*time.Second, 10*time.Millisecond)
	subsBefore = snapshotSubs(cluster, nodeIds, sp.Id())
	clock.Advance(5 * time.Second)
	sdk.SetDeviceState(DeviceBackground, false)
	require.Eventually(t, coordPeer.IsClosed, 5*time.Second, 10*time.Millisecond, "second repeated background must flush the pool")
	for _, id := range nodeIds {
		cluster.nodes[id].gate.setMode(deviceGateUp)
	}
	require.Eventually(t, func() bool {
		return allSubsIncreased(cluster, subsBefore, sp.Id())
	}, 10*time.Second, 20*time.Millisecond, "second repeated background must still act as a wake")
	assert.True(t, sdk.inBackgroundForTest())

	// A later foreground wake after 65s still knows the device was in background and flushes.
	peerBeforeFg, err := sdk.PoolInternal().Get(ctx, nodeIds[0])
	require.NoError(t, err)
	clock.Advance(65 * time.Second)
	sdk.SetDeviceState(DeviceForeground, false)
	require.Eventually(t, peerBeforeFg.IsClosed, 5*time.Second, 10*time.Millisecond, "foreground after repeated background must still flush")
	assert.False(t, sdk.inBackgroundForTest())
}

func TestDeviceTracker_EdgeCases(t *testing.T) {
	t.Run("strips monotonic reading", func(t *testing.T) {
		var d deviceTracker
		assert.Equal(t, deviceNoAction, d.updateLocked(DeviceBackground, false, func() bool { return true }))
		assert.False(t, strings.Contains(d.awaySince.String(), "m="), "awaySince must store wall clock only")
	})

	t.Run("backward wall clock jump runs wake check", func(t *testing.T) {
		base := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
		now := base
		d := deviceTracker{nowFn: func() time.Time { return now }}

		assert.Equal(t, deviceNoAction, d.updateLocked(DeviceBackground, false, func() bool { return true }))
		now = base.Add(-10 * time.Second)
		assert.Equal(t, deviceReconnectOnly, d.updateLocked(DeviceBackground, false, func() bool { return false }))
		assert.Equal(t, now, d.awaySince, "backward jump should reset awaySince to current wall time")

		now = now.Add(-5 * time.Second)
		assert.Equal(t, deviceFlushAndReconnect, d.updateLocked(DeviceBackground, false, func() bool { return true }))

		now = now.Add(-5 * time.Second)
		assert.Equal(t, deviceFlushAndReconnect, d.updateLocked(DeviceForeground, false, func() bool { return true }))
		assert.False(t, d.inBackground())

		assert.Equal(t, deviceNoAction, d.updateLocked(DeviceBackground, false, func() bool { return false }))
		now = now.Add(-5 * time.Second)
		assert.Equal(t, deviceReconnectOnly, d.updateLocked(DeviceForeground, false, func() bool { return false }))
	})

	t.Run("repeated background updates awaySince only on flush", func(t *testing.T) {
		base := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
		now := base
		d := deviceTracker{nowFn: func() time.Time { return now }}

		assert.Equal(t, deviceNoAction, d.updateLocked(DeviceBackground, false, func() bool { return true }))

		// Repeated background under 3s keeps awaySince so wake at t=3s checks needsWakeFlush.
		now = base.Add(2 * time.Second)
		assert.Equal(t, deviceNoAction, d.updateLocked(DeviceBackground, false, func() bool { return true }))
		assert.Equal(t, base, d.awaySince)

		// Repeated background >= 3s without flush returns reconnect-only and keeps awaySince.
		now = base.Add(4 * time.Second)
		assert.Equal(t, deviceReconnectOnly, d.updateLocked(DeviceBackground, false, func() bool { return false }))
		assert.Equal(t, base, d.awaySince)

		now = base.Add(5 * time.Second)
		assert.Equal(t, deviceFlushAndReconnect, d.updateLocked(DeviceBackground, false, func() bool { return true }))
		assert.Equal(t, now, d.awaySince)

		// Foreground 2s after a background flush is under 3s and does not flush.
		now = now.Add(2 * time.Second)
		assert.Equal(t, deviceNoAction, d.updateLocked(DeviceForeground, false, func() bool { return true }))

		// Re-enter background, flush after 3s, then foreground 5s later checks needsWakeFlush.
		assert.Equal(t, deviceNoAction, d.updateLocked(DeviceBackground, false, func() bool { return false }))
		now = now.Add(3 * time.Second)
		assert.Equal(t, deviceFlushAndReconnect, d.updateLocked(DeviceBackground, false, func() bool { return true }))
		now = now.Add(5 * time.Second)
		assert.Equal(t, deviceFlushAndReconnect, d.updateLocked(DeviceForeground, false, func() bool { return true }))
	})

	t.Run("repeated background >= 60s flushes unconditionally", func(t *testing.T) {
		base := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
		now := base
		d := deviceTracker{nowFn: func() time.Time { return now }}

		assert.Equal(t, deviceNoAction, d.updateLocked(DeviceBackground, false, func() bool { return false }))
		now = base.Add(60 * time.Second)
		assert.Equal(t, deviceFlushAndReconnect, d.updateLocked(DeviceBackground, false, func() bool { return false }))
	})

	t.Run("repeated foreground only acts on socketsLost", func(t *testing.T) {
		base := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
		d := deviceTracker{nowFn: func() time.Time { return base }}

		assert.Equal(t, deviceNoAction, d.updateLocked(DeviceForeground, false, func() bool { return true }))
		assert.Equal(t, deviceFlushAndReconnect, d.updateLocked(DeviceForeground, true, func() bool { return false }))
	})
}

func TestSetDeviceState_ConcurrentRacesAndClose(t *testing.T) {
	before := goroutineIds()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	cluster := startDeviceTestCluster(t, 3)
	sdk, closeSDK := cluster.openSDK(t, ctx, false)
	clock := newFakeWallClock(time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC))
	sdk.setWallClockForTest(clock.Now)

	spaceIds := make([]string, 3)
	for i := range spaceIds {
		sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: fmt.Sprintf("Race-%d", i)})
		require.NoError(t, err)
		wmWrite(t, ctx, sp, 1)
		spaceIds[i] = sp.Id()
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		worker := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			for step := 0; ; step++ {
				select {
				case <-stop:
					return
				default:
				}
				switch (step + worker) % 4 {
				case 0:
					sdk.SetDeviceState(DeviceBackground, false)
				case 1:
					clock.Advance(4 * time.Second)
					sdk.SetDeviceState(DeviceBackground, false)
				case 2:
					clock.Advance(65 * time.Second)
					sdk.SetDeviceState(DeviceForeground, false)
				case 3:
					sdk.SetDeviceState(DeviceForeground, true)
				}
			}
		}()
	}

	for _, id := range spaceIds {
		spaceId := id
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				sp, err := sdk.Spaces().Get(ctx, spaceId)
				if err != nil {
					return
				}
				_, _ = sp.Objects().Create(ctx, space.CreateObjectOpts{Type: "wm-blocks-type"})
				if err := sdk.Spaces().Evict(ctx, spaceId); err != nil {
					return
				}
			}
		}()
	}

	time.Sleep(300 * time.Millisecond)

	closed := goErr(closeSDK)
	require.NoError(t, recvBefore(t, closed, inFlightCloseBound, "Close during concurrent SetDeviceState"))
	close(stop)

	workersDone := make(chan struct{})
	go func() {
		wg.Wait()
		close(workersDone)
	}()
	recvBefore(t, workersDone, closeBound, "concurrent SetDeviceState workers")

	// Post-Close calls must be safe no-ops.
	sdk.SetDeviceState(DeviceBackground, true)
	sdk.SetDeviceState(DeviceForeground, true)

	// Close cluster nodes so goroutine check verifies zero SDK/any-sync leftovers.
	cluster.close()
	var left []string
	if !assert.Eventually(t, func() bool {
		left = goroutinesSince(before, "github.com/anyproto/any-sync")
		return len(left) == 0
	}, 20*time.Second, 100*time.Millisecond) {
		t.Logf("goroutines left after Close:\n%s", strings.Join(left, "\n\n"))
	}
}
