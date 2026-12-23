package anysyncsdk

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/commonspace/object/accountdata"
	"github.com/anyproto/any-sync/commonspace/objecttreebuilder"
	"github.com/anyproto/any-sync/commonspace/spacepayloads"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/net/peer"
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
	"github.com/tmc/go-iroh/dnsserver"
	"github.com/tmc/go-iroh/relayserver"
	"storj.io/drpc"

	"github.com/anyproto/any-sync-sdk/config"
	"github.com/anyproto/any-sync-sdk/handler"
	"github.com/anyproto/any-sync-sdk/internal/techspace"
	sdkp2p "github.com/anyproto/any-sync-sdk/p2p"
	"github.com/anyproto/any-sync-sdk/space"
)

type deviceGateMode uint8

const (
	deviceGateUp deviceGateMode = iota
	deviceGateRefuse
	deviceGateHang
)

type deviceTCPGate struct {
	lis          net.Listener
	backend      string
	mode         atomic.Uint32
	hungDials    atomic.Int32
	refusedDials atomic.Int32
	mu           sync.Mutex
	closed       bool
	conns        map[net.Conn]struct{}
	hungConns    map[net.Conn]struct{}
	wg           sync.WaitGroup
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
			g.refusedDials.Add(1)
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
	treeReqs atomic.Int32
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

func (n *deviceSyncNode) ObjectSyncRequestStream(*spacesyncproto.ObjectSyncMessage, spacesyncproto.DRPCSpaceSync_ObjectSyncRequestStreamStream) error {
	n.treeReqs.Add(1)
	return spacesyncproto.ErrUnexpected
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
		assert.Zero(t, d.reopenSeq)
		assert.Equal(t, deviceFlushAndReconnect, d.updateLocked(DeviceForeground, true, func() bool { return false }))
		assert.Equal(t, uint64(1), d.reopenSeq)
	})

	t.Run("enteredBgAt preserved across repeated background flushes and tracks pause/reopen", func(t *testing.T) {
		base := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
		now := base
		d := deviceTracker{nowFn: func() time.Time { return now }}

		// Entering background with sockets intact starts grace; pauseImmediate is false.
		assert.Equal(t, deviceNoAction, d.updateLocked(DeviceBackground, false, func() bool { return false }))
		assert.Equal(t, base, d.enteredBgAt)
		assert.Equal(t, uint64(1), d.bgSeq)
		assert.False(t, d.pauseImmediate)

		// Repeated background past grace marks pauseImmediate and preserves enteredBgAt
		// even when awaySince resets on flush.
		now = base.Add(4 * time.Second)
		assert.Equal(t, deviceFlushAndReconnect, d.updateLocked(DeviceBackground, false, func() bool { return true }))
		assert.Equal(t, now, d.awaySince)
		assert.Equal(t, base, d.enteredBgAt)
		assert.True(t, d.pauseImmediate)

		// Foreground 1s after background flush still sees total background time >= 3s
		// via enteredBgAt and bumps reopenSeq even though awaySince < 3s.
		now = now.Add(time.Second)
		assert.Equal(t, deviceNoAction, d.updateLocked(DeviceForeground, false, func() bool { return true }))
		assert.Equal(t, uint64(1), d.reopenSeq)
		assert.True(t, d.enteredBgAt.IsZero())
		assert.False(t, d.pauseImmediate)

		// Quick background -> foreground < 3s does not bump reopenSeq.
		assert.Equal(t, deviceNoAction, d.updateLocked(DeviceBackground, false, func() bool { return false }))
		now = now.Add(2 * time.Second)
		assert.Equal(t, deviceNoAction, d.updateLocked(DeviceForeground, false, func() bool { return false }))
		assert.Equal(t, uint64(1), d.reopenSeq)

		// Backward wall clock jump bumps reopenSeq on foreground and pauseImmediate on repeated background.
		assert.Equal(t, deviceNoAction, d.updateLocked(DeviceBackground, false, func() bool { return false }))
		now = now.Add(-10 * time.Second)
		assert.Equal(t, deviceReconnectOnly, d.updateLocked(DeviceBackground, false, func() bool { return false }))
		assert.True(t, d.pauseImmediate)
		now = now.Add(-5 * time.Second)
		assert.Equal(t, deviceReconnectOnly, d.updateLocked(DeviceForeground, false, func() bool { return false }))
		assert.Equal(t, uint64(2), d.reopenSeq)

		// Entering background with socketsLost sets pauseImmediate and bgReconnected immediately,
		// and a fast foreground (< 3s) before pause runs still bumps reopenSeq and clears bgReconnected.
		assert.Equal(t, deviceFlushAndReconnect, d.updateLocked(DeviceBackground, true, func() bool { return false }))
		assert.True(t, d.pauseImmediate)
		assert.True(t, d.bgReconnected)
		now = now.Add(20 * time.Millisecond)
		assert.Equal(t, deviceNoAction, d.updateLocked(DeviceForeground, false, func() bool { return false }))
		assert.Equal(t, uint64(3), d.reopenSeq)
		assert.False(t, d.bgReconnected)

		// First background without socketsLost leaves bgReconnected false until a wake action runs.
		assert.Equal(t, deviceNoAction, d.updateLocked(DeviceBackground, false, func() bool { return false }))
		assert.False(t, d.bgReconnected)
		now = now.Add(4 * time.Second)
		assert.Equal(t, deviceReconnectOnly, d.updateLocked(DeviceBackground, false, func() bool { return false }))
		assert.True(t, d.bgReconnected)
	})
}

type deviceSeedProvider struct {
	account []byte
	device  []byte
}

func (p *deviceSeedProvider) AccountKey(context.Context) ([]byte, error) { return p.account, nil }
func (p *deviceSeedProvider) DeviceKey(context.Context) ([]byte, error)  { return p.device, nil }

type recordingDiscoveryDriver struct {
	announceStarts atomic.Int32
	announceActive atomic.Int32
	browseStarts   atomic.Int32
	browseActive   atomic.Int32
}

func (d *recordingDiscoveryDriver) Announce(ctx context.Context, _ sdkp2p.Announcement) error {
	d.announceStarts.Add(1)
	d.announceActive.Add(1)
	defer d.announceActive.Add(-1)
	<-ctx.Done()
	return nil
}

func (d *recordingDiscoveryDriver) Browse(ctx context.Context, _ string, _ func(sdkp2p.DiscoveredPeer), _ func(string)) error {
	d.browseStarts.Add(1)
	d.browseActive.Add(1)
	defer d.browseActive.Add(-1)
	<-ctx.Done()
	return nil
}

func installRecordingDiscovery(t *testing.T) *recordingDiscoveryDriver {
	t.Helper()
	drv := &recordingDiscoveryDriver{}
	sdkp2p.SetDriverFactory(func() sdkp2p.Driver { return drv })
	sdkp2p.SetPossibilityProbe(func(context.Context, int) sdkp2p.Possibility {
		return sdkp2p.PossibilityPossible
	})
	t.Cleanup(func() {
		sdkp2p.SetDriverFactory(nil)
		sdkp2p.SetPossibilityProbe(nil)
	})
	return drv
}

func deadNodeConfYAML(t *testing.T) []byte {
	t.Helper()
	netKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	_, fileNetPub, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	coordKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	treeKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)

	closedPort := func() string {
		lis, lerr := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, lerr)
		addr := lis.Addr().String()
		require.NoError(t, lis.Close())
		return "yamux://" + addr
	}

	var b strings.Builder
	fmt.Fprintf(&b, "id: dead1\nnetworkId: %s\nfileNetworkId: %s\nnodes:\n",
		netKey.GetPublic().Network(), fileNetPub.Network())
	fmt.Fprintf(&b, "  - peerId: %s\n    addresses: [%q]\n    types: [coordinator]\n",
		coordKey.GetPublic().PeerId(), closedPort())
	fmt.Fprintf(&b, "  - peerId: %s\n    addresses: [%q]\n    types: [tree]\n",
		treeKey.GetPublic().PeerId(), closedPort())
	return []byte(b.String())
}

type deviceP2POpts struct {
	dataDir    string
	nodeYAML   []byte
	relayURL   string
	pkarrURL   string
	port       int
	lanEnabled bool
	headless   bool
}

func deviceP2PConfig(opts deviceP2POpts) config.Config {
	globalOn := true
	lanEnabled := opts.lanEnabled
	return config.Config{
		Storage:  config.Storage{DataDir: opts.dataDir, Topology: config.StorageShared},
		Network:  config.Network{NodeConfYAML: opts.nodeYAML},
		Headless: opts.headless,
		P2P: config.P2P{
			Enabled: &lanEnabled,
			Global: config.GlobalP2P{
				Enabled:        &globalOn,
				RelayURLs:      []string{opts.relayURL},
				InsecureRelay:  true,
				PkarrRelayURLs: []string{opts.pkarrURL},
				InsecurePkarr:  true,
				Port:           opts.port,
				DialTimeout:    5 * time.Second,
				KeepAlive:      10 * time.Second,
			},
		},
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

func openWithProvider(t *testing.T, ctx context.Context, cfg config.Config, prov *deviceSeedProvider) (sdk *SDK, closeSDK func() error) {
	t.Helper()
	sdk, err := Open(ctx, cfg, prov)
	require.NoError(t, err)
	closeSDK = sync.OnceValue(sdk.Close)
	t.Cleanup(func() { _ = closeSDK() })
	return sdk, closeSDK
}

func hasConnectedGlobalPeer(sdk *SDK, peerId string) bool {
	return slices.ContainsFunc(sdk.P2PStatus().Global.Peers, func(p sdkp2p.PeerStatus) bool {
		return p.PeerId == peerId && p.Connected
	})
}

func waitGlobalConnectedPair(t *testing.T, sdkA, sdkB *SDK) {
	t.Helper()
	peerA, peerB := sdkA.PeerId(), sdkB.PeerId()
	require.Eventually(t, func() bool {
		return hasConnectedGlobalPeer(sdkA, peerB) && hasConnectedGlobalPeer(sdkB, peerA)
	}, 30*time.Second, 50*time.Millisecond, "expected both peers connected over iroh")
}

func TestSetDeviceState_IrohCloseAndReopenWithTwoPeers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	relaySrv := httptest.NewServer(relayserver.New())
	t.Cleanup(relaySrv.Close)
	pkarrSrv := httptest.NewServer(dnsserver.New())
	t.Cleanup(pkarrSrv.Close)
	nodeYAML := deadNodeConfYAML(t)
	drv := installRecordingDiscovery(t)

	_, accPriv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	_, devA, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	_, devB, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)

	sdkA, _ := openWithProvider(t, ctx,
		deviceP2PConfig(deviceP2POpts{
			dataDir:    t.TempDir(),
			nodeYAML:   nodeYAML,
			relayURL:   relaySrv.URL,
			pkarrURL:   pkarrSrv.URL,
			lanEnabled: true,
		}),
		&deviceSeedProvider{account: accPriv, device: devA})
	clock := newFakeWallClock(time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC))
	sdkA.setWallClockForTest(clock.Now)

	require.Eventually(t, func() bool {
		return sdkA.app.IrohRunning() &&
			sdkA.P2PStatus().Global.RelayConnected &&
			drv.announceActive.Load() == 1 &&
			drv.browseActive.Load() == 1
	}, 15*time.Second, 20*time.Millisecond)
	require.True(t, sdkA.LocalDiscoveryEnabled())

	spA, err := sdkA.Spaces().Create(ctx, space.CreateRequest{Name: "IrohLifecycle"})
	require.NoError(t, err)
	objId, err := spA.Objects().Create(ctx, space.CreateObjectOpts{Type: "wm-blocks-type"})
	require.NoError(t, err)
	_, err = spA.Modify(ctx, space.ModifyBatch{
		ObjectId: objId, Dataset: wmDataset,
		Records: []space.RecordModify{{
			Id: "r1", Upsert: true,
			Ops: []space.Op{{Type: space.OpSet, Path: "v", Value: "before-pause"}},
		}},
	})
	require.NoError(t, err)

	// Wait until A published its account record so B discovers A immediately on Open.
	require.Eventually(t, func() bool {
		return sdkA.P2PStatus().Global.Account.OwnEntry
	}, 15*time.Second, 50*time.Millisecond)

	sdkB, _ := openWithProvider(t, ctx,
		deviceP2PConfig(deviceP2POpts{
			dataDir:  t.TempDir(),
			nodeYAML: nodeYAML,
			relayURL: relaySrv.URL,
			pkarrURL: pkarrSrv.URL,
		}),
		&deviceSeedProvider{account: accPriv, device: devB})

	waitGlobalConnectedPair(t, sdkA, sdkB)
	require.Eventually(t, func() bool {
		return sdkB.P2PStatus().Global.Account.OwnEntry
	}, 15*time.Second, 50*time.Millisecond)
	sdkA.app.Global().RepublishAccount()
	require.Eventually(t, func() bool {
		return sdkA.P2PStatus().Global.Account.Devices >= 1
	}, 10*time.Second, 20*time.Millisecond)

	// B learns the space and syncs the initial write over iroh.
	require.Eventually(t, func() bool {
		list, lerr := sdkB.Spaces().List(ctx)
		return lerr == nil && slices.ContainsFunc(list, func(info space.SpaceInfo) bool {
			return info.Id == spA.Id()
		})
	}, 30*time.Second, 50*time.Millisecond)
	spB, err := sdkB.Spaces().Get(ctx, spA.Id())
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		_ = spB.SyncHeads(ctx)
		doc, gerr := spB.Query(objId, wmDataset).Filter(`{"id": "r1"}`).One(ctx)
		return gerr == nil && doc != nil && doc.GetString("v") == "before-pause"
	}, 20*time.Second, 50*time.Millisecond)

	// Ensure A holds B's space KV ticket (from spB publishing on load) before pausing A.
	require.Eventually(t, func() bool {
		return sdkA.app.P2PStatus().Global.RelayConnected && hasConnectedGlobalPeer(sdkA, sdkB.PeerId())
	}, 15*time.Second, 50*time.Millisecond)

	// Quick flip under grace cancels the pending pause timer and does not
	// touch iroh or mDNS even past the original grace deadline.
	sdkA.setBackgroundGraceForTest(120 * time.Millisecond)
	startsBeforeFlip := drv.announceStarts.Load()
	sdkA.SetDeviceState(DeviceBackground, false)
	time.Sleep(30 * time.Millisecond)
	clock.Advance(30 * time.Millisecond)
	sdkA.SetDeviceState(DeviceForeground, false)
	assert.Never(t, func() bool {
		return !sdkA.app.IrohRunning() ||
			sdkA.app.P2PConnectorPaused() ||
			sdkA.app.LocalDiscoveryPaused() ||
			drv.announceStarts.Load() != startsBeforeFlip
	}, 220*time.Millisecond, 15*time.Millisecond, "quick flip under grace must cancel pending pause and leave iroh/mDNS untouched")

	// Background past grace pauses connector, pauses mDNS (leaving user setting true), and closes iroh.
	sdkA.setBackgroundGraceForTest(60 * time.Millisecond)
	sdkA.SetDeviceState(DeviceBackground, false)
	require.Eventually(t, func() bool {
		return !sdkA.app.IrohRunning() &&
			sdkA.app.P2PConnectorPaused() &&
			sdkA.app.LocalDiscoveryPaused() &&
			drv.announceActive.Load() == 0 &&
			drv.browseActive.Load() == 0
	}, 5*time.Second, 20*time.Millisecond)
	assert.True(t, sdkA.LocalDiscoveryEnabled(), "background pause must not change user local-discovery setting")

	// Repeated background (even triggering a 65s wake flush) keeps P2P paused.
	clock.Advance(65 * time.Second)
	sdkA.SetDeviceState(DeviceBackground, false)
	assert.Never(t, func() bool {
		return sdkA.app.IrohRunning() || !sdkA.app.P2PConnectorPaused() || !sdkA.app.LocalDiscoveryPaused()
	}, 150*time.Millisecond, 15*time.Millisecond, "repeated background must keep P2P paused")
	assert.True(t, sdkA.LocalDiscoveryEnabled())

	// Foreground reopens iroh, wakes connector, resumes mDNS, and syncs live writes over iroh.
	startsBeforeWake := drv.announceStarts.Load()
	clock.Advance(5 * time.Second)
	sdkA.SetDeviceState(DeviceForeground, false)
	require.Eventually(t, func() bool {
		return sdkA.app.IrohRunning() &&
			!sdkA.app.P2PConnectorPaused() &&
			!sdkA.app.LocalDiscoveryPaused() &&
			drv.announceStarts.Load() > startsBeforeWake &&
			drv.announceActive.Load() == 1 &&
			drv.browseActive.Load() == 1
	}, 10*time.Second, 20*time.Millisecond)

	waitGlobalConnectedPair(t, sdkA, sdkB)

	_, err = spA.Modify(ctx, space.ModifyBatch{
		ObjectId: objId, Dataset: wmDataset,
		Records: []space.RecordModify{{
			Id: "r2", Upsert: true,
			Ops: []space.Op{{Type: space.OpSet, Path: "v", Value: "after-reopen"}},
		}},
	})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		_ = spB.SyncHeads(ctx)
		doc, gerr := spB.Query(objId, wmDataset).Filter(`{"id": "r2"}`).One(ctx)
		return gerr == nil && doc != nil && doc.GetString("v") == "after-reopen"
	}, 20*time.Second, 50*time.Millisecond, "post-reopen write must sync over iroh")
}

func TestSetDeviceState_FreezeInsideGraceFinishesPauseAndReopens(t *testing.T) {
	t.Run("next call is background finishes pause immediately", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()

		relaySrv := httptest.NewServer(relayserver.New())
		t.Cleanup(relaySrv.Close)
		pkarrSrv := httptest.NewServer(dnsserver.New())
		t.Cleanup(pkarrSrv.Close)
		drv := installRecordingDiscovery(t)

		_, accPriv, err := ed25519.GenerateKey(rand.Reader)
		require.NoError(t, err)
		_, devPriv, err := ed25519.GenerateKey(rand.Reader)
		require.NoError(t, err)

		sdk, _ := openWithProvider(t, ctx,
			deviceP2PConfig(deviceP2POpts{
				dataDir:    t.TempDir(),
				nodeYAML:   deadNodeConfYAML(t),
				relayURL:   relaySrv.URL,
				pkarrURL:   pkarrSrv.URL,
				lanEnabled: true,
			}),
			&deviceSeedProvider{account: accPriv, device: devPriv})
		clock := newFakeWallClock(time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC))
		sdk.setWallClockForTest(clock.Now)
		sdk.setBackgroundGraceForTest(15 * time.Second)

		require.Eventually(t, func() bool {
			return sdk.app.IrohRunning() && drv.announceActive.Load() == 1
		}, 15*time.Second, 20*time.Millisecond)

		// Long real grace: first background leaves iroh and mDNS running during grace.
		sdk.SetDeviceState(DeviceBackground, false)
		time.Sleep(40 * time.Millisecond)
		assert.True(t, sdk.app.IrohRunning(), "iroh must stay open inside grace")
		assert.False(t, sdk.app.LocalDiscoveryPaused())

		// Simulate OS freeze inside grace: wall clock jumps past grace before real timer fires.
		clock.Advance(20 * time.Second)
		start := time.Now()
		sdk.SetDeviceState(DeviceBackground, false)
		require.Eventually(t, func() bool {
			return !sdk.app.IrohRunning() &&
				sdk.app.P2PConnectorPaused() &&
				sdk.app.LocalDiscoveryPaused() &&
				drv.announceActive.Load() == 0
		}, 5*time.Second, 20*time.Millisecond, "background after freeze in grace must finish pause immediately")
		assert.Less(t, time.Since(start), 5*time.Second)
		assert.True(t, sdk.LocalDiscoveryEnabled())
	})

	t.Run("next call is foreground cancels pause reopens iroh and restarts mDNS", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()

		cluster := startDeviceTestCluster(t, 1)
		relaySrv := httptest.NewServer(relayserver.New())
		t.Cleanup(relaySrv.Close)
		pkarrSrv := httptest.NewServer(dnsserver.New())
		t.Cleanup(pkarrSrv.Close)
		drv := installRecordingDiscovery(t)

		_, accPriv, err := ed25519.GenerateKey(rand.Reader)
		require.NoError(t, err)
		_, devA, err := ed25519.GenerateKey(rand.Reader)
		require.NoError(t, err)
		_, devB, err := ed25519.GenerateKey(rand.Reader)
		require.NoError(t, err)

		sdkA, _ := openWithProvider(t, ctx,
			deviceP2PConfig(deviceP2POpts{
				dataDir:    t.TempDir(),
				nodeYAML:   cluster.nodeYAML,
				relayURL:   relaySrv.URL,
				pkarrURL:   pkarrSrv.URL,
				lanEnabled: true,
				headless:   true,
			}),
			&deviceSeedProvider{account: accPriv, device: devA})
		clock := newFakeWallClock(time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC))
		sdkA.setWallClockForTest(clock.Now)
		sdkA.setBackgroundGraceForTest(15 * time.Second)

		require.Eventually(t, func() bool {
			return sdkA.app.IrohRunning() &&
				sdkA.P2PStatus().Global.Account.OwnEntry &&
				drv.announceActive.Load() == 1
		}, 15*time.Second, 20*time.Millisecond)

		sdkB, _ := openWithProvider(t, ctx,
			deviceP2PConfig(deviceP2POpts{
				dataDir:  t.TempDir(),
				nodeYAML: cluster.nodeYAML,
				relayURL: relaySrv.URL,
				pkarrURL: pkarrSrv.URL,
				headless: true,
			}),
			&deviceSeedProvider{account: accPriv, device: devB})
		waitGlobalConnectedPair(t, sdkA, sdkB)
		require.Eventually(t, func() bool {
			return sdkB.P2PStatus().Global.Account.OwnEntry
		}, 15*time.Second, 50*time.Millisecond)
		// Trigger one account-record resolve on A so A holds B's relay ticket
		// instead of waiting for the 10-minute background account cycle.
		sdkA.app.Global().RepublishAccount()
		require.Eventually(t, func() bool {
			return sdkA.P2PStatus().Global.Account.Devices >= 1
		}, 10*time.Second, 20*time.Millisecond)

		// Keep coordinator peer open so a 20s foreground wake does NOT flush the node pool;
		// closing oldIrohPeer therefore proves ReopenIroh itself closed the unpaused endpoint.
		coordPeer, err := sdkA.PoolInternal().Get(ctx, cluster.coord.peerId)
		require.NoError(t, err)
		oldIrohPeer, err := sdkA.PoolInternal().Pick(ctx, sdkB.PeerId())
		require.NoError(t, err)
		require.False(t, oldIrohPeer.IsClosed())

		startsBefore := drv.announceStarts.Load()
		sdkA.SetDeviceState(DeviceBackground, false)
		time.Sleep(40 * time.Millisecond)
		assert.True(t, sdkA.app.IrohRunning(), "pause must not have run inside grace")
		assert.False(t, sdkA.app.LocalDiscoveryPaused())

		// Simulate OS freeze inside grace: wall clock jumps 20s, next call is foreground.
		clock.Advance(20 * time.Second)
		sdkA.SetDeviceState(DeviceForeground, false)

		require.Eventually(t, func() bool {
			return oldIrohPeer.IsClosed() &&
				sdkA.app.IrohRunning() &&
				!sdkA.app.P2PConnectorPaused() &&
				!sdkA.app.LocalDiscoveryPaused() &&
				drv.announceStarts.Load() > startsBefore &&
				drv.announceActive.Load() == 1
		}, 5*time.Second, 20*time.Millisecond, "foreground after freeze in grace must reopen unpaused iroh and restart mDNS")
		assert.False(t, coordPeer.IsClosed(), "node pool must not flush at 20s while coordinator is open")
		assert.True(t, sdkA.LocalDiscoveryEnabled())

		// Fresh iroh endpoint reconnects to B cleanly.
		waitGlobalConnectedPair(t, sdkA, sdkB)
	})
}

func TestSetDeviceState_QuickFlipsAndCloseWithIroh(t *testing.T) {
	before := goroutineIds()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	relaySrv := httptest.NewServer(relayserver.New())
	t.Cleanup(relaySrv.Close)
	pkarrSrv := httptest.NewServer(dnsserver.New())
	t.Cleanup(pkarrSrv.Close)
	_ = installRecordingDiscovery(t)

	_, accPriv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	_, devPriv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)

	sdk, closeSDK := openWithProvider(t, ctx,
		deviceP2PConfig(deviceP2POpts{
			dataDir:    t.TempDir(),
			nodeYAML:   deadNodeConfYAML(t),
			relayURL:   relaySrv.URL,
			pkarrURL:   pkarrSrv.URL,
			lanEnabled: true,
		}),
		&deviceSeedProvider{account: accPriv, device: devPriv})
	clock := newFakeWallClock(time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC))
	sdk.setWallClockForTest(clock.Now)
	sdk.setBackgroundGraceForTest(20 * time.Millisecond)

	require.Eventually(t, sdk.app.IrohRunning, 15*time.Second, 20*time.Millisecond)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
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
					clock.Advance(4 * time.Second)
					sdk.SetDeviceState(DeviceForeground, false)
				case 3:
					sdk.SetDeviceState(DeviceForeground, true)
				}
				time.Sleep(15 * time.Millisecond)
			}
		}()
	}

	time.Sleep(250 * time.Millisecond)
	closed := goErr(closeSDK)
	require.NoError(t, recvBefore(t, closed, inFlightCloseBound, "Close during iroh quick flips"))
	close(stop)

	workersDone := make(chan struct{})
	go func() {
		wg.Wait()
		close(workersDone)
	}()
	recvBefore(t, workersDone, closeBound, "quick-flip workers")

	sdk.SetDeviceState(DeviceBackground, true)
	sdk.SetDeviceState(DeviceForeground, true)

	relaySrv.Close()
	pkarrSrv.Close()
	var left []string
	if !assert.Eventually(t, func() bool {
		left = slices.Concat(
			goroutinesSince(before, "github.com/anyproto/any-sync"),
			goroutinesSince(before, "github.com/tmc/go-iroh"),
		)
		return len(left) == 0
	}, 20*time.Second, 100*time.Millisecond) {
		t.Logf("goroutines left after Close:\n%s", strings.Join(left, "\n\n"))
	}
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

func totalRefusedDials(cluster *deviceTestCluster, nodeIds []string) int32 {
	var sum int32
	for _, id := range nodeIds {
		sum += cluster.nodes[id].gate.refusedDials.Load()
	}
	return sum
}

func totalTreeReqs(cluster *deviceTestCluster, nodeIds []string) int32 {
	var sum int32
	for _, id := range nodeIds {
		sum += cluster.nodes[id].treeReqs.Load()
	}
	return sum
}

func TestSetDeviceState_BackgroundNodeDialsAndExplicitOps(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	cluster := startDeviceTestCluster(t, 3)
	sdk, _ := cluster.openSDK(t, ctx, true)
	sdk.setBackgroundGraceForTest(60 * time.Millisecond)

	sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "BgSuppress"})
	require.NoError(t, err)
	nodeIds := cluster.nodeConf.NodeIds(sp.Id())
	require.Len(t, nodeIds, 3)
	require.Eventually(t, func() bool {
		return allNodesSubscribed(cluster, nodeIds, sp.Id())
	}, 10*time.Second, 20*time.Millisecond)

	// With live node streams in background, writes and sync continue normally.
	sdk.SetDeviceState(DeviceBackground, false)
	require.Eventually(t, sdk.app.BackgroundNodePaused, 3*time.Second, 10*time.Millisecond)
	updBefore := totalUpdates(cluster, nodeIds, sp.Id())
	wmWrite(t, ctx, sp, 1)
	require.Eventually(t, func() bool {
		return totalUpdates(cluster, nodeIds, sp.Id()) > updBefore
	}, 5*time.Second, 20*time.Millisecond, "live node stream in background must continue delivering updates")

	// Once all node streams drop in background, subscribeLoop parks with zero node dials
	// across multiple subscribeRamp intervals (200ms, 500ms, 1s).
	for _, id := range nodeIds {
		cluster.nodes[id].gate.setMode(deviceGateRefuse)
		cluster.nodes[id].gate.dropActive()
	}
	require.Eventually(t, sdk.app.NeedsWakeFlush, 5*time.Second, 10*time.Millisecond)
	time.Sleep(250 * time.Millisecond)
	refusedStart := totalRefusedDials(cluster, nodeIds)
	time.Sleep(2200 * time.Millisecond)
	assert.Equal(t, refusedStart, totalRefusedDials(cluster, nodeIds),
		"parked background space must not dial sync nodes")

	// Explicit tree fetch via treeRemoteGetter still dials while background-paused with no stream.
	for _, id := range nodeIds {
		cluster.nodes[id].gate.setMode(deviceGateUp)
	}
	h, err := sdk.app.GetSpace(ctx, sp.Id())
	require.NoError(t, err)
	reqCtx, reqCancel := context.WithTimeout(peer.CtxWithPeerId(ctx, peer.CtxResponsiblePeers), 5*time.Second)
	defer reqCancel()
	_, _ = h.Inner().TreeBuilder().BuildTree(reqCtx, "bafyreimissingtreebgfetch", objecttreebuilder.BuildTreeOpts{})
	assert.Positive(t, totalTreeReqs(cluster, nodeIds),
		"explicit tree fetch must still dial sync nodes while background-paused with no stream")

	// Outbound write in background with no live connection dials sync nodes and wakes loops.
	for _, id := range nodeIds {
		cluster.nodes[id].gate.dropActive()
	}
	require.Eventually(t, sdk.app.NeedsWakeFlush, 5*time.Second, 10*time.Millisecond)
	updBefore = totalUpdates(cluster, nodeIds, sp.Id())
	subsBefore := snapshotSubs(cluster, nodeIds, sp.Id())
	wmWrite(t, ctx, sp, 1)
	require.Eventually(t, func() bool {
		return totalUpdates(cluster, nodeIds, sp.Id()) > updBefore &&
			allSubsIncreased(cluster, subsBefore, sp.Id())
	}, 8*time.Second, 20*time.Millisecond,
		"background write with no live connection must dial nodes and deliver update")
}

func TestSetDeviceState_BackgroundPushColdStartAndSilentPushWake(t *testing.T) {
	t.Run("space loaded before grace expires", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()

		cluster := startDeviceTestCluster(t, 3)
		for _, node := range cluster.nodes {
			node.gate.setMode(deviceGateRefuse)
		}
		sdk, _ := cluster.openSDK(t, ctx, true)
		sdk.setBackgroundGraceForTest(80 * time.Millisecond)

		sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "PushColdBefore"})
		require.NoError(t, err)
		nodeIds := cluster.nodeConf.NodeIds(sp.Id())
		require.Len(t, nodeIds, 3)

		// First SetDeviceState is DeviceBackground(false) -> deviceNoAction.
		sdk.SetDeviceState(DeviceBackground, false)
		require.Eventually(t, sdk.app.BackgroundNodePaused, 3*time.Second, 10*time.Millisecond)
		time.Sleep(150 * time.Millisecond)

		// Network comes up during the push without another SetDeviceState call:
		// the single bounded reconnect pass connects and wakes parked loops.
		for _, id := range nodeIds {
			cluster.nodes[id].gate.setMode(deviceGateUp)
		}
		require.Eventually(t, func() bool {
			return allNodesSubscribed(cluster, nodeIds, sp.Id()) &&
				totalHeadSyncs(cluster, nodeIds, sp.Id()) > 0
		}, 10*time.Second, 20*time.Millisecond,
			"cold background push start must run one bounded reconnect pass and wake parked loops")
	})

	t.Run("space loaded after grace expires", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()

		cluster := startDeviceTestCluster(t, 3)
		for _, node := range cluster.nodes {
			node.gate.setMode(deviceGateRefuse)
		}
		sdk, _ := cluster.openSDK(t, ctx, true)
		sdk.setBackgroundGraceForTest(60 * time.Millisecond)

		sdk.SetDeviceState(DeviceBackground, false)
		require.Eventually(t, sdk.app.BackgroundNodePaused, 3*time.Second, 10*time.Millisecond)

		sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "PushColdAfter"})
		require.NoError(t, err)
		nodeIds := cluster.nodeConf.NodeIds(sp.Id())
		require.Len(t, nodeIds, 3)

		time.Sleep(150 * time.Millisecond)
		for _, id := range nodeIds {
			cluster.nodes[id].gate.setMode(deviceGateUp)
		}
		require.Eventually(t, func() bool {
			return allNodesSubscribed(cluster, nodeIds, sp.Id()) &&
				totalHeadSyncs(cluster, nodeIds, sp.Id()) > 0
		}, 10*time.Second, 20*time.Millisecond,
			"space loaded after cold background grace must trigger the single bounded reconnect pass")
	})

	t.Run("space loaded after socketsLost background with zero spaces", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()

		cluster := startDeviceTestCluster(t, 3)
		for _, node := range cluster.nodes {
			node.gate.setMode(deviceGateRefuse)
		}
		sdk, _ := cluster.openSDK(t, ctx, true)

		sdk.SetDeviceState(DeviceBackground, true)
		require.Eventually(t, func() bool {
			return sdk.app.BackgroundNodePaused() && sdk.app.ReconnectIdleForTest()
		}, 3*time.Second, 10*time.Millisecond)

		sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "PushZeroSpacesSocketsLost"})
		require.NoError(t, err)
		nodeIds := cluster.nodeConf.NodeIds(sp.Id())
		require.Len(t, nodeIds, 3)

		time.Sleep(150 * time.Millisecond)
		for _, id := range nodeIds {
			cluster.nodes[id].gate.setMode(deviceGateUp)
		}
		require.Eventually(t, func() bool {
			return allNodesSubscribed(cluster, nodeIds, sp.Id()) &&
				totalHeadSyncs(cluster, nodeIds, sp.Id()) > 0
		}, 10*time.Second, 20*time.Millisecond,
			"space loaded after zero-space socketsLost background must still trigger one reconnect pass")
	})
}

func TestSetDeviceState_ForegroundWakesParkedLoopsAndCloseWhileParked(t *testing.T) {
	t.Run("foreground wakes parked loops while ReopenIroh is failing", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()

		cluster := startDeviceTestCluster(t, 3)
		relaySrv := httptest.NewServer(relayserver.New())
		t.Cleanup(relaySrv.Close)
		pkarrSrv := httptest.NewServer(dnsserver.New())
		t.Cleanup(pkarrSrv.Close)

		probePC, err := net.ListenPacket("udp", ":0")
		require.NoError(t, err)
		port := probePC.LocalAddr().(*net.UDPAddr).Port
		require.NoError(t, probePC.Close())

		_, accPriv, err := ed25519.GenerateKey(rand.Reader)
		require.NoError(t, err)
		_, devPriv, err := ed25519.GenerateKey(rand.Reader)
		require.NoError(t, err)

		sdk, _ := openWithProvider(t, ctx,
			deviceP2PConfig(deviceP2POpts{
				dataDir:  t.TempDir(),
				nodeYAML: cluster.nodeYAML,
				relayURL: relaySrv.URL,
				pkarrURL: pkarrSrv.URL,
				port:     port,
				headless: true,
			}),
			&deviceSeedProvider{account: accPriv, device: devPriv})
		sdk.setBackgroundGraceForTest(60 * time.Millisecond)

		require.Eventually(t, sdk.app.IrohRunning, 15*time.Second, 20*time.Millisecond)
		sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "FgNotBehindIroh"})
		require.NoError(t, err)
		nodeIds := cluster.nodeConf.NodeIds(sp.Id())
		require.Len(t, nodeIds, 3)
		require.Eventually(t, func() bool {
			return allNodesSubscribed(cluster, nodeIds, sp.Id())
		}, 10*time.Second, 20*time.Millisecond)

		// Enter background while streams are live so EnsureBackgroundReconnect stays idle,
		// then drop sync-node sockets so only parked subscribeLoops can recover on foreground.
		sdk.SetDeviceState(DeviceBackground, false)
		require.Eventually(t, func() bool {
			return sdk.app.BackgroundNodePaused() && !sdk.app.IrohRunning()
		}, 5*time.Second, 20*time.Millisecond)
		require.True(t, sdk.app.ReconnectIdleForTest(), "reconnector must stay idle when streams were live at pause")

		for _, id := range nodeIds {
			cluster.nodes[id].gate.setMode(deviceGateRefuse)
			cluster.nodes[id].gate.dropActive()
		}
		require.Eventually(t, sdk.app.NeedsWakeFlush, 5*time.Second, 10*time.Millisecond)
		require.True(t, sdk.app.ReconnectIdleForTest())

		// Occupy the pinned UDP port so ReopenIroh fails and retries in p2pLoop.
		blocker, err := net.ListenPacket("udp", fmt.Sprintf(":%d", port))
		require.NoError(t, err)
		t.Cleanup(func() { _ = blocker.Close() })

		subsBefore := snapshotSubs(cluster, nodeIds, sp.Id())
		for _, id := range nodeIds {
			cluster.nodes[id].gate.setMode(deviceGateUp)
		}

		// Foreground must wake parked node loops immediately even while ReopenIroh stays down.
		sdk.SetDeviceState(DeviceForeground, false)
		assert.False(t, sdk.app.BackgroundNodePaused())
		require.Eventually(t, func() bool {
			return allSubsIncreased(cluster, subsBefore, sp.Id())
		}, 5*time.Second, 20*time.Millisecond,
			"foreground must wake parked sync-node loops without waiting for ReopenIroh")
		assert.False(t, sdk.app.IrohRunning(), "iroh reopen should still be blocked on occupied UDP port")

		require.NoError(t, blocker.Close())
		require.Eventually(t, sdk.app.IrohRunning, 10*time.Second, 20*time.Millisecond,
			"iroh should reopen on retry once UDP port is free")
	})

	t.Run("socketsLost on background then foreground within 3s wakes parked loops", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()

		cluster := startDeviceTestCluster(t, 3)
		sdk, _ := cluster.openSDK(t, ctx, true)
		sdk.app.SetReconnectRampForTest([]time.Duration{10 * time.Millisecond}, 2)
		clock := newFakeWallClock(time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC))
		sdk.setWallClockForTest(clock.Now)

		sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "FastReturn"})
		require.NoError(t, err)
		nodeIds := cluster.nodeConf.NodeIds(sp.Id())
		require.Len(t, nodeIds, 3)
		require.Eventually(t, func() bool {
			return allNodesSubscribed(cluster, nodeIds, sp.Id())
		}, 10*time.Second, 20*time.Millisecond)

		// Cut sockets and enter background with socketsLost=true (pauseImmediate), then wait
		// until the bounded reconnect pass finishes so only parked subscribeLoops remain.
		for _, id := range nodeIds {
			cluster.nodes[id].gate.setMode(deviceGateRefuse)
			cluster.nodes[id].gate.dropActive()
		}
		sdk.SetDeviceState(DeviceBackground, true)
		require.Eventually(t, func() bool {
			return sdk.app.BackgroundNodePaused() && sdk.app.ReconnectIdleForTest()
		}, 3*time.Second, 10*time.Millisecond)

		// Return within < 3s (deviceNoAction in updateLocked); parked loops must still wake.
		subsBefore := snapshotSubs(cluster, nodeIds, sp.Id())
		for _, id := range nodeIds {
			cluster.nodes[id].gate.setMode(deviceGateUp)
		}
		clock.Advance(500 * time.Millisecond)
		sdk.SetDeviceState(DeviceForeground, false)
		assert.False(t, sdk.app.BackgroundNodePaused())
		require.True(t, sdk.app.ReconnectIdleForTest(), "fast return (< 3s) returns deviceNoAction without waking reconnector")
		require.Eventually(t, func() bool {
			return allSubsIncreased(cluster, subsBefore, sp.Id())
		}, 5*time.Second, 20*time.Millisecond,
			"fast foreground return after socketsLost background must wake parked loops")
	})

	t.Run("coalesced foreground then background re-engages background node pause", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()

		cluster := startDeviceTestCluster(t, 3)
		sdk, _ := cluster.openSDK(t, ctx, true)
		sdk.setBackgroundGraceForTest(60 * time.Millisecond)

		sdk.SetDeviceState(DeviceBackground, true)
		require.Eventually(t, sdk.app.BackgroundNodePaused, 3*time.Second, 10*time.Millisecond)

		// Rapid foreground then background can coalesce before p2pLoop observes foreground;
		// p2pLoop must still re-engage background node pause for the new background session.
		sdk.SetDeviceState(DeviceForeground, false)
		sdk.SetDeviceState(DeviceBackground, false)
		require.Eventually(t, sdk.app.BackgroundNodePaused, 3*time.Second, 10*time.Millisecond,
			"coalesced foreground-then-background transition must re-engage background node pause")
	})

	t.Run("close while parked leaves no goroutine", func(t *testing.T) {
		before := goroutineIds()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()

		dir := t.TempDir()
		off := false
		cfg := config.Config{
			Storage:  config.Storage{DataDir: dir, Topology: config.StorageShared},
			Network:  config.Network{NodeConfYAML: deadNodeConfYAML(t)},
			P2P:      config.P2P{Enabled: &off},
			Headless: true,
		}
		_, accPriv, err := ed25519.GenerateKey(rand.Reader)
		require.NoError(t, err)
		_, devPriv, err := ed25519.GenerateKey(rand.Reader)
		require.NoError(t, err)
		sdk, closeSDK := openWithProvider(t, ctx, cfg, &deviceSeedProvider{account: accPriv, device: devPriv})

		for i := range 3 {
			_, err = sdk.Spaces().Create(ctx, space.CreateRequest{Name: fmt.Sprintf("Parked-%d", i)})
			require.NoError(t, err)
		}
		sdk.SetDeviceState(DeviceBackground, true)
		require.Eventually(t, sdk.app.BackgroundNodePaused, 3*time.Second, 10*time.Millisecond)
		time.Sleep(200 * time.Millisecond)

		require.NoError(t, recvBefore(t, goErr(closeSDK), closeBound, "Close while parked"))
		var left []string
		if !assert.Eventually(t, func() bool {
			left = goroutinesSince(before, "github.com/anyproto/any-sync")
			return len(left) == 0
		}, 15*time.Second, 100*time.Millisecond) {
			t.Logf("goroutines left after Close while parked:\n%s", strings.Join(left, "\n\n"))
		}
	})
}

func TestSetDeviceState_BackgroundPartialNodeDropHeals(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	cluster := startDeviceTestCluster(t, 15)
	sdk, _ := cluster.openSDK(t, ctx, true)
	ds := cluster.createDisjointSpaces(t, ctx, sdk)
	require.Eventually(t, func() bool {
		return allNodesSubscribed(cluster, ds.nodesA, ds.spA.Id()) &&
			allNodesSubscribed(cluster, ds.nodesB, ds.spB.Id())
	}, 20*time.Second, 20*time.Millisecond)

	// Wait past the cold-start subscribeRamp (15.7s) so steady-state refresh and periodic head-sync drive recovery.
	time.Sleep(16 * time.Second)
	sdk.setBackgroundGraceForTest(60 * time.Millisecond)
	sdk.SetDeviceState(DeviceBackground, false)
	require.Eventually(t, sdk.app.BackgroundNodePaused, 3*time.Second, 10*time.Millisecond)

	// Drop only space B's node connections while space A's node streams stay live.
	subsB := snapshotSubs(cluster, ds.nodesB, ds.spB.Id())
	headB := totalHeadSyncs(cluster, ds.nodesB, ds.spB.Id())
	for _, id := range ds.nodesB {
		cluster.nodes[id].gate.dropActive()
	}

	require.Eventually(t, func() bool {
		return totalHeadSyncs(cluster, ds.nodesB, ds.spB.Id()) > headB &&
			allSubsIncreased(cluster, subsB, ds.spB.Id())
	}, 25*time.Second, 50*time.Millisecond,
		"space on dropped node set must still heal in background while another node stream stays live")
	assert.True(t, sdk.app.BackgroundNodePaused())
}
