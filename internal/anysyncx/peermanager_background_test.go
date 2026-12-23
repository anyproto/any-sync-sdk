package anysyncx

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/net/pool"
	"github.com/anyproto/any-sync/util/periodicsync"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// countingPool records Get and GetOneOf dials separately from Pick calls.
type countingPool struct {
	mu      sync.Mutex
	peers   map[string]peer.Peer
	gets    []string
	getOnes [][]string
	picks   []string
}

func (p *countingPool) Init(*app.App) error                      { return nil }
func (p *countingPool) Name() string                             { return pool.CName }
func (p *countingPool) AddPeer(context.Context, peer.Peer) error { return nil }
func (p *countingPool) Flush(context.Context) error              { return nil }

func (p *countingPool) Get(_ context.Context, id string) (peer.Peer, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.gets = append(p.gets, id)
	if pr, ok := p.peers[id]; ok {
		return pr, nil
	}
	return nil, errPeerUnreachable
}

func (p *countingPool) GetOneOf(_ context.Context, ids []string) (peer.Peer, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.getOnes = append(p.getOnes, slices.Clone(ids))
	for _, id := range ids {
		if pr, ok := p.peers[id]; ok {
			return pr, nil
		}
	}
	return nil, errPeerUnreachable
}

func (p *countingPool) Pick(_ context.Context, id string) (peer.Peer, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.picks = append(p.picks, id)
	if pr, ok := p.peers[id]; ok {
		return pr, nil
	}
	return nil, errPeerUnreachable
}

func (p *countingPool) setPeer(id string, pr peer.Peer) {
	p.mu.Lock()
	if p.peers == nil {
		p.peers = map[string]peer.Peer{}
	}
	if pr == nil {
		delete(p.peers, id)
	} else {
		p.peers[id] = pr
	}
	p.mu.Unlock()
}

func (p *countingPool) dialCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.gets) + len(p.getOnes)
}

func (p *countingPool) getCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.gets)
}

func (p *countingPool) getOneOfCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.getOnes)
}

type bgTestFixture struct {
	provider *peerManagerProvider
	pool     *countingPool
	send     *recordingSendPool
}

func newBgTestFixture() *bgTestFixture {
	return &bgTestFixture{
		provider: newPeerManagerProvider(newLocalOnlySpaces(), nil, nil, 0),
		pool:     &countingPool{peers: map[string]peer.Peer{}},
		send:     &recordingSendPool{},
	}
}

func (f *bgTestFixture) newManager(t *testing.T, nodes []string) *spacePeerManager {
	t.Helper()
	sub := &spacesyncproto.SpaceSubscription{
		SpaceIds: []string{"space1"},
		Action:   spacesyncproto.SpaceSubscriptionAction_Subscribe,
	}
	raw, err := sub.MarshalVT()
	require.NoError(t, err)
	m := &spacePeerManager{
		spaceId:         "space1",
		provider:        f.provider,
		nodeConf:        &fakeNodeConf{nodeIds: nodes},
		pool:            f.pool,
		streamPool:      f.send,
		localPeers:      &fakeLocalPeers{},
		subscribeMsgRaw: raw,
	}
	m.runCtx, m.runCancel = context.WithCancel(context.Background())
	m.parkWake = make(chan struct{}, 1)
	m.parkDone = make(chan struct{})
	m.globalAskWake = make(chan struct{}, 1)
	return m
}

func capturePeriodicSyncCtx(t *testing.T) context.Context {
	t.Helper()
	got := make(chan context.Context, 1)
	ps := periodicsync.NewPeriodicSyncDuration(time.Hour, 0, func(ctx context.Context) error {
		select {
		case got <- ctx:
		default:
		}
		return nil
	}, pmLog)
	ps.Run()
	defer ps.Close()
	select {
	case ctx := <-got:
		return context.WithoutCancel(ctx)
	case <-time.After(2 * time.Second):
		require.FailNow(t, "periodicSync did not invoke callback")
		return nil
	}
}

func TestBackgroundNodePause_PeriodicVsExplicitAndBroadcast(t *testing.T) {
	fx := newBgTestFixture()
	m := fx.newManager(t, []string{"n1", "n2"})
	t.Cleanup(func() { require.NoError(t, m.Close(context.Background())) })

	periodicCtx := capturePeriodicSyncCtx(t)

	// Foreground: KeepAlive and periodic GetResponsiblePeers dial via pool.Get / pool.GetOneOf.
	m.KeepAlive(context.Background())
	assert.Equal(t, 2, fx.pool.getCount(), "foreground KeepAlive dials sync nodes")
	_, err := m.GetResponsiblePeers(periodicCtx)
	require.ErrorIs(t, err, errPeerUnreachable)
	assert.Equal(t, 1, fx.pool.getOneOfCount(), "foreground periodic GetResponsiblePeers dials sync nodes")

	// Background paused with no live node peer suppresses KeepAlive and periodic GetResponsiblePeers dials.
	fx.provider.setBackgroundPaused(true)
	dialsBefore := fx.pool.dialCount()
	m.KeepAlive(context.Background())
	assert.Equal(t, dialsBefore, fx.pool.dialCount(), "background KeepAlive must use PickLive without dialing")

	peers, err := m.GetResponsiblePeers(periodicCtx)
	require.NoError(t, err)
	assert.Empty(t, peers)
	assert.Equal(t, dialsBefore, fx.pool.dialCount(), "background periodic GetResponsiblePeers must not dial")

	// Explicit GetResponsiblePeers callers (tree fetches, space pulls, explicit DiffSync) still dial.
	_, err = m.GetResponsiblePeers(context.Background())
	require.ErrorIs(t, err, errPeerUnreachable)
	assert.Equal(t, 2, fx.pool.getOneOfCount(), "explicit GetResponsiblePeers must still dial while background-paused")

	// Outbound writes via BroadcastMessage (getBroadcastPeers -> GetNodePeers) still dial.
	getsBefore := fx.pool.getCount()
	require.NoError(t, m.BroadcastMessage(context.Background(), objMsg{objectId: "o1"}))
	assert.Equal(t, getsBefore+2, fx.pool.getCount(), "BroadcastMessage must still dial sync nodes via GetNodePeers")

	// With no node stream up while background-paused, KeepAlive and periodic GetResponsiblePeers
	// reuse any live pooled peer via PickLive without dialing missing nodes.
	fx.pool.setPeer("n1", fakePeer{id: "n1"})
	dialsBefore = fx.pool.dialCount()
	sentBefore := len(fx.send.sent())
	m.KeepAlive(context.Background())
	assert.Equal(t, dialsBefore, fx.pool.dialCount(), "KeepAlive reuses live pooled peer without dialing")
	require.Len(t, fx.send.sent(), sentBefore+1)
	assert.Equal(t, []string{"n1"}, fx.send.sent()[sentBefore])

	peers, err = m.GetResponsiblePeers(periodicCtx)
	require.NoError(t, err)
	assert.Equal(t, []string{"n1"}, peerIds(peers))
	assert.Equal(t, dialsBefore, fx.pool.dialCount(), "periodic GetResponsiblePeers picks live peer without dialing")

	// With any live node stream open in the background, a space whose own nodes dropped
	// still dials via GetNodePeers and GetOneOf so partial drops heal.
	fx.pool.setPeer("n1", nil)
	fx.send.setNodeUp(true)
	getsBefore = fx.pool.getCount()
	getOneOfBefore := fx.pool.getOneOfCount()
	m.KeepAlive(context.Background())
	assert.Equal(t, getsBefore+2, fx.pool.getCount(), "KeepAlive must dial missing nodes when another node stream is live")
	_, err = m.GetResponsiblePeers(periodicCtx)
	require.ErrorIs(t, err, errPeerUnreachable)
	assert.Equal(t, getOneOfBefore+1, fx.pool.getOneOfCount(), "periodic GetResponsiblePeers must dial when another node stream is live")
}

func TestBackgroundNodePause_SubscribeLoopParksWakesAndClosesCleanly(t *testing.T) {
	fx := newBgTestFixture()
	m := fx.newManager(t, []string{"n1", "n2"})

	// Start already paused with no node stream: subscribeLoop parks immediately without dialing.
	fx.provider.setBackgroundPaused(true)
	require.NoError(t, m.Run(context.Background()))
	time.Sleep(150 * time.Millisecond)
	assert.Zero(t, fx.pool.dialCount(), "parked subscribeLoop must not dial")
	assert.Empty(t, fx.send.sent(), "parked subscribeLoop must not send Subscribe")

	// Opening a node stream and waking background loops sends Subscribe on the live peer.
	fx.pool.setPeer("n1", fakePeer{id: "n1"})
	fx.send.setNodeUp(true)
	fx.provider.wakeBackgroundLoops()
	require.Eventually(t, func() bool {
		sent := fx.send.sent()
		return len(sent) >= 1 && slices.Equal(sent[len(sent)-1], []string{"n1"})
	}, 2*time.Second, 10*time.Millisecond, "node stream open must wake parked subscribeLoop")

	// Parking again and returning to foreground wakes immediately and dials.
	fx.pool.setPeer("n1", nil)
	fx.send.setNodeUp(false)
	dialsBefore := fx.pool.dialCount()
	getsBefore := fx.pool.getCount()
	m2 := fx.newManager(t, []string{"n1", "n2"})
	require.NoError(t, m2.Run(context.Background()))
	time.Sleep(100 * time.Millisecond)
	assert.Equal(t, dialsBefore, fx.pool.dialCount())

	fx.provider.setBackgroundPaused(false)
	require.Eventually(t, func() bool {
		return fx.pool.getCount() >= getsBefore+2
	}, 2*time.Second, 10*time.Millisecond, "foreground must wake parked subscribeLoop immediately")

	require.NoError(t, m2.Close(context.Background()))
	require.NoError(t, m.Close(context.Background()))

	// Close while parked exits promptly and joins subscribeDone.
	fx.provider.setBackgroundPaused(true)
	m3 := fx.newManager(t, []string{"n1"})
	require.NoError(t, m3.Run(context.Background()))
	time.Sleep(80 * time.Millisecond)
	closeDone := make(chan error, 1)
	go func() { closeDone <- m3.Close(context.Background()) }()
	select {
	case err := <-closeDone:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		require.FailNow(t, "Close while subscribeLoop was parked timed out")
	}
	select {
	case <-m3.subscribeDone:
	default:
		require.FailNow(t, "subscribeDone must be closed after Close returns")
	}
}

func TestBackgroundNodePause_EnsureNodeStreamWakesParkedLoop(t *testing.T) {
	cluster := startLocalCluster(t, 3)
	a := newClusterApp(t, cluster)
	spaceId := "bafyreiwakeonstream.s0"
	nodes := a.nodeConf.NodeIds(spaceId)
	require.Len(t, nodes, 3)

	// Start a real spacePeerManager parked in background with no node stream open.
	a.SetBackgroundNodePaused(true)
	pmIface, err := a.peerManagers.NewPeerManager(context.Background(), spaceId)
	require.NoError(t, err)
	pm := pmIface.(*spacePeerManager)
	require.NoError(t, pm.Init(a.a))
	require.NoError(t, pm.Run(context.Background()))
	t.Cleanup(func() { require.NoError(t, pm.Close(context.Background())) })

	time.Sleep(120 * time.Millisecond)
	assert.Zero(t, cluster.nodes[nodes[0]].subscribedCount(spaceId),
		"parked spacePeerManager must not subscribe before a node stream opens")

	// Open a node stream through ensureNodeStream (the reconnector path); spaceId is NOT
	// registered in syncHandler so openStreamRaw's preamble omits it — only waking the
	// parked subscribeLoop can deliver spaceId's Subscribe frame on that stream.
	p, err := a.Pool().Get(context.Background(), nodes[0])
	require.NoError(t, err)
	require.True(t, a.stream.ensureNodeStream(context.Background(), p, a.stream.currentFlushGen()))

	require.Eventually(t, func() bool {
		return cluster.nodes[nodes[0]].subscribedCount(spaceId) > 0
	}, 5*time.Second, 15*time.Millisecond,
		"ensureNodeStream must wake parked subscribeLoop to send Subscribe on the new stream")
}
