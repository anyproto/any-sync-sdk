package anysyncx

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	anyauth "github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/auth/authclient"
	"github.com/anyproto/any-sync/auth/authproto"
	"github.com/anyproto/any-sync/commonspace/object/accountdata"
	"github.com/anyproto/any-sync/commonspace/object/treesyncer"
	"github.com/anyproto/any-sync/commonspace/pubsub/pubsubproto"
	"github.com/anyproto/any-sync/commonspace/spacepayloads"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/commonspace/sync/objectsync/objectmessages"
	"github.com/anyproto/any-sync/consensus/consensusproto"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/net/rpc/rpcerr"
	"github.com/anyproto/any-sync/net/rpc/rpctest"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/cheggaaa/mb/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"storj.io/drpc/drpcerr"

	"github.com/anyproto/any-sync-sdk/internal/p2p"
	"github.com/anyproto/any-sync-sdk/space"
)

type deniedCall struct {
	peerId  string
	spaceId string
	perm    authproto.Permission
}

type fakeAuthClient struct {
	authclient.Client
	mu           sync.Mutex
	writable     bool
	denied       []deniedCall
	refreshes    int
	expectCalls  int
	state        authclient.State
	spaceAllowed map[string]bool
}

func (f *fakeAuthClient) CanWrite(_ authproto.Permission, spaceId string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.spaceAllowed != nil {
		if ok, exists := f.spaceAllowed[spaceId]; exists {
			return ok
		}
	}
	return f.writable
}

func (f *fakeAuthClient) WriteDenied(peerId string, perm authproto.Permission, spaceId string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.denied = append(f.denied, deniedCall{peerId: peerId, spaceId: spaceId, perm: perm})
}

func (f *fakeAuthClient) Refresh() {
	f.mu.Lock()
	f.refreshes++
	f.mu.Unlock()
}

func (f *fakeAuthClient) ExpectGrants() {
	f.mu.Lock()
	f.expectCalls++
	f.mu.Unlock()
}

func (f *fakeAuthClient) State() authclient.State {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.state
}

func (f *fakeAuthClient) deniedCalls() []deniedCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.denied)
}

func (f *fakeAuthClient) refreshCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.refreshes
}

type aclDenyNode struct {
	spacesyncproto.DRPCSpaceSyncUnimplementedServer
	err   error
	calls int
}

func (n *aclDenyNode) AclAddRecord(context.Context, *spacesyncproto.AclAddRecordRequest) (*spacesyncproto.AclAddRecordResponse, error) {
	n.calls++
	if n.err != nil {
		return nil, n.err
	}
	return &spacesyncproto.AclAddRecordResponse{RecordId: "rec-1", Payload: []byte("ok")}, nil
}

func TestStreamHandler_WriteDeniedNoticeAndReconnectRefresh(t *testing.T) {
	ac := &fakeAuthClient{writable: true}
	app := &App{auth: ac, localOnly: newLocalOnlySpaces()}
	sh := newSpaceSyncHandler()
	sh.app.Store(app)
	h := newStreamHandler(sh)

	// WriteDenied notice has outer SpaceId == "" and carries spaceId inside WriteDenied.
	hu := &objectmessages.HeadUpdate{}
	raw := objectmessages.NewMessage()
	raw.WriteDenied = &spacesyncproto.WriteDenied{
		SpaceId: "space-denied",
		Perm:    authproto.Permission_PermUnspecified,
	}
	require.NoError(t, hu.SetProtoMessage(raw))

	ctx := peer.CtxWithPeerId(context.Background(), "node-1")
	require.NoError(t, h.HandleMessage(ctx, "", hu))
	assert.Equal(t, []deniedCall{{
		peerId:  "node-1",
		spaceId: "space-denied",
		perm:    authproto.Permission_SyncWrite,
	}}, ac.deniedCalls())

	// Explicit permission is preserved, and local-only spaces are ignored.
	app.MarkSpaceLocalOnly("local-space")
	hu2 := &objectmessages.HeadUpdate{}
	raw2 := objectmessages.NewMessage()
	raw2.WriteDenied = &spacesyncproto.WriteDenied{
		SpaceId: "local-space",
		Perm:    authproto.Permission_FileWrite,
	}
	require.NoError(t, hu2.SetProtoMessage(raw2))
	require.NoError(t, h.HandleMessage(ctx, "node-2", hu2))
	assert.Len(t, ac.deniedCalls(), 1, "local-only space ignores WriteDenied")

	// Reconnect refresh: skipped during boot grace window, debounced across burst after.
	h.startedAt = time.Now()
	h.maybeRefreshAuth()
	assert.Zero(t, ac.refreshCount(), "skipped during boot grace window")

	h.startedAt = time.Now().Add(-5 * time.Second)
	h.maybeRefreshAuth()
	h.maybeRefreshAuth()
	h.maybeRefreshAuth()
	assert.Equal(t, 1, ac.refreshCount(), "3 node streams reopening coalesce into 1 refresh")
}

func TestNodeClient_AclAddRecordGrantPrecheckAndDenial(t *testing.T) {
	ctx := context.Background()
	peers := rpctest.NewTestPool()
	srv := rpctest.NewTestServer()
	node := &aclDenyNode{
		err: drpcerr.WithCode(anyauth.ErrGrantRequired, rpcerr.Code(anyauth.ErrGrantRequired)),
	}
	require.NoError(t, spacesyncproto.DRPCRegisterSpaceSync(srv, node))
	p, err := srv.Dial("tree-node-1")
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })
	require.NoError(t, peers.AddPeer(ctx, p))

	writable := false
	var denied []deniedCall
	cl := newNodeClient(
		func(authproto.Permission, string) bool { return writable },
		func(peerId string, perm authproto.Permission, spaceId string) {
			denied = append(denied, deniedCall{peerId: peerId, perm: perm, spaceId: spaceId})
		},
	)
	cl.pool = peers
	cl.nodeConf = responsibleNodes{ids: []string{p.Id()}}

	// Pre-check blocks without dialing the node.
	_, err = cl.AclAddRecord(ctx, "space-1", &consensusproto.RawRecord{Payload: []byte("rec")})
	require.ErrorIs(t, err, space.ErrPlanRequired)
	assert.Zero(t, node.calls)
	assert.Empty(t, denied)

	// When locally believed writable, a node grant refusal triggers WriteDenied and returns ErrPlanRequired.
	writable = true
	_, err = cl.AclAddRecord(ctx, "space-1", &consensusproto.RawRecord{Payload: []byte("rec")})
	require.ErrorIs(t, err, space.ErrPlanRequired)
	assert.Equal(t, 1, node.calls)
	assert.Equal(t, []deniedCall{{
		peerId:  p.Id(),
		spaceId: "space-1",
		perm:    authproto.Permission_SyncWrite,
	}}, denied)
}

func TestCredentialProvider_P2PBypassAndPlanRequiredWithoutRefusalRow(t *testing.T) {
	f := newSignFixture()
	f.rows = map[string]space.Refusal{}
	f.nodeConf = &fakeNodeConf{nodeIds: []string{"tree-node-1"}}
	writable := false
	f.canWrite = func(authproto.Permission, string) bool { return writable }

	childHdr := testSpaceHeader(t, "parent-space-1")

	// Direct LAN / Global P2P peer push needs no coordinator receipt even without a grant.
	p2pCtx := peer.CtxWithPeerAddr(context.Background(), "lan-or-iroh-peer")
	cred, err := f.GetCredential(p2pCtx, childHdr)
	require.NoError(t, err)
	assert.Nil(t, cred)
	assert.Zero(t, f.coord.calls)
	assert.Empty(t, f.answers)

	// Node push without a grant returns ErrPlanRequired before SpaceSign and records NO child refusal row.
	nodeCtx := peer.CtxWithPeerAddr(context.Background(), "tree-node-1")
	_, err = f.GetCredential(nodeCtx, childHdr)
	require.ErrorIs(t, err, space.ErrPlanRequired)
	assert.Zero(t, f.coord.calls)
	assert.Empty(t, f.answers, "grant denial must not record a child Refusal row")
	assert.Empty(t, f.rows)
}

func TestPubSub_OmitsNodesOnPublishWithoutGrantAndKeepsSubscribe(t *testing.T) {
	ac := &fakeAuthClient{writable: false}
	ps := p2p.NewPeerStore()
	ps.UpdateLocalPeer("lan-1", []string{"space-1"})
	ps.UpdateGlobalPeer("glob-1", []string{"space-1"})

	pl := &fakePool{peers: map[string]peer.Peer{
		"node-1": fakePeer{id: "node-1"},
		"lan-1":  fakePeer{id: "lan-1"},
		"glob-1": fakePeer{id: "glob-1"},
	}}
	app := &App{
		auth:          ac,
		localOnly:     newLocalOnlySpaces(),
		nodeConf:      &fakeNodeConf{nodeIds: []string{"node-1"}},
		peerStore:     ps,
		globalEnabled: true,
	}
	peers := &pubsubPeers{app: app, pool: pl}

	// Subscribe / SyncInterest (unmarked ctx) keeps sync nodes so paid members' publishes arrive.
	subPeers, err := peers.SpacePeers(context.Background(), "space-1")
	require.NoError(t, err)
	assert.Equal(t, []string{"node-1", "lan-1", "glob-1"}, peerIds(subPeers))

	// Publish (marked ctx) omits sync nodes while !CanWrite, keeping LAN + global peers.
	pubCtx := context.WithValue(context.Background(), pubsubPublishKey{}, true)
	pubPeers, err := peers.SpacePeers(pubCtx, "space-1")
	require.NoError(t, err)
	assert.Equal(t, []string{"lan-1", "glob-1"}, peerIds(pubPeers))

	// Nil status is ignored without panicking.
	peers.onStatus("node-1", nil)
	assert.Empty(t, ac.deniedCalls())

	// Rejection status with GrantRequired notifies WriteDenied.
	peers.onStatus("node-1", &pubsubproto.Status{
		SpaceId: "space-1",
		Code:    pubsubproto.ErrCodes_GrantRequired,
	})
	assert.Equal(t, []deniedCall{{
		peerId:  "node-1",
		spaceId: "space-1",
		perm:    authproto.Permission_SyncWrite,
	}}, ac.deniedCalls())
}

func TestPeerManager_OwnDeviceSyncWithoutGrant(t *testing.T) {
	pl := &fakePool{peers: map[string]peer.Peer{
		"node-1":    fakePeer{id: "node-1"},
		"lan-1":     fakePeer{id: "lan-1"},
		"own-iroh":  fakePeer{id: "own-iroh"},
		"other-mem": fakePeer{id: "other-mem"},
	}}
	send := &recordingSendPool{nodeUp: true}
	writable := false
	m := &spacePeerManager{
		spaceId:    "space1",
		nodeConf:   &fakeNodeConf{nodeIds: []string{"node-1"}},
		pool:       pl,
		streamPool: send,
		localPeers: &fakeLocalPeers{ids: []string{"lan-1"}},
		globalPeers: &fakeGlobalPeers{
			ids:    []string{"other-mem", "lan-1", "own-iroh"},
			ownIds: []string{"lan-1", "own-iroh"},
		},
		globalFanout: 4,
		canWrite:     func(string) bool { return writable },
	}
	m.subscribeMsgRaw, m.unsubscribeMsgRaw = subscriptionPayloads(t, "space1")
	m.runCtx, m.runCancel = context.WithCancel(context.Background())
	m.parkWake = make(chan struct{}, 1)
	m.parkDone = make(chan struct{})
	m.globalAskWake = make(chan struct{}, 1)
	t.Cleanup(func() { _ = m.Close(context.Background()) })

	// Node stream is healthy for reads (30s refresh), but not writable.
	assert.True(t, m.hasNodeStream())
	assert.False(t, m.hasWritableNode())
	assert.Equal(t, subscribeRefresh, nextSubscribeDelay(len(subscribeRamp), subscribeRamp, m.hasNodeStream()))

	// GetResponsiblePeers includes node + LAN + 1 own global device (never non-own global peer while node stream is up).
	respPeers, err := m.GetResponsiblePeers(context.Background())
	require.NoError(t, err)
	assert.Equal(t, []string{"node-1", "lan-1", "own-iroh"}, peerIds(respPeers))

	// getBroadcastPeers omits sync nodes when !canWriteToNodes.
	bcastPeers, err := m.getBroadcastPeers(context.Background())
	require.NoError(t, err)
	assert.Equal(t, []string{"lan-1"}, peerIds(bcastPeers))

	// globalAskStep subscribes to own global device only while node stream is up and !canWrite.
	m.globalAskStep()
	require.Equal(t, [][]string{{"own-iroh"}}, send.sent())
	require.Equal(t, [][]byte{m.subscribeMsgRaw}, send.sentPayloads())

	// Transition from node-down (askModeAll) -> node-up without grant (askModeOwn) unsubscribes non-own and subscribes own.
	send.setNodeUp(false)
	m.globalAskStep() // askModeAll -> subscribes both other-mem and own-iroh
	send.setNodeUp(true)
	m.globalAskStep() // askModeAll -> askModeOwn: unsubscribes other-mem, subscribes own-iroh
	audiences := send.sent()
	payloads := send.sentPayloads()
	require.Len(t, audiences, 4)
	assert.Equal(t, []string{"other-mem"}, audiences[2])
	assert.Equal(t, m.unsubscribeMsgRaw, payloads[2])
	assert.Equal(t, []string{"own-iroh"}, audiences[3])
	assert.Equal(t, m.subscribeMsgRaw, payloads[3])

	// SendMessage drops data HeadUpdates targeted at node peers without parking, while allowing LAN/own peers.
	dataMsg := &objectmessages.HeadUpdate{Meta: objectmessages.ObjectMeta{SpaceId: "space1", ObjectId: "obj1"}}
	beforeCount := len(send.sent())
	require.NoError(t, m.SendMessage(context.Background(), "node-1", dataMsg))
	assert.Len(t, send.sent(), beforeCount, "data HeadUpdate to node peer dropped")

	// With no LAN peers and overflowed sendPool, data HeadUpdates do NOT park for node peers.
	mNoLan := &spacePeerManager{
		spaceId:    "space1",
		nodeConf:   &fakeNodeConf{nodeIds: []string{"node-1"}},
		pool:       pl,
		streamPool: &fakeSendPool{err: mb.ErrOverflowed},
		canWrite:   func(string) bool { return false },
	}
	mNoLan.runCtx, mNoLan.runCancel = context.WithCancel(context.Background())
	mNoLan.parkWake = make(chan struct{}, 1)
	mNoLan.parkDone = make(chan struct{})
	disableRetryWorker(mNoLan)
	t.Cleanup(func() { _ = mNoLan.Close(context.Background()) })
	require.NoError(t, mNoLan.BroadcastMessage(context.Background(), dataMsg))
	mNoLan.parkMu.Lock()
	assert.Empty(t, mNoLan.parked, "must not park data HeadUpdates for node peers when !canWrite")
	mNoLan.parkMu.Unlock()

	// Grant acquired: noteNodeState wakes ask loop, globalAskStep unsubscribes own-iroh.
	writable = true
	assert.True(t, m.hasWritableNode())
	m.noteNodeState()
	select {
	case <-m.globalAskWake:
	default:
		require.FailNow(t, "expected globalAskWake on writability transition")
	}
	m.globalAskStep()
	audiences = send.sent()
	payloads = send.sentPayloads()
	assert.Equal(t, []string{"own-iroh"}, audiences[len(audiences)-1])
	assert.Equal(t, m.unsubscribeMsgRaw, payloads[len(payloads)-1])
}

func TestTreeSyncer_SyncGatedWithholdsLocalOnlyWithoutFalseConvergence(t *testing.T) {
	var _ treesyncer.GatedSyncer = (*treeSyncerAdapter)(nil)

	reg := &scriptedRegistry{}
	var roundPeer string
	var roundNew, roundChanged int
	var roundErr error
	ts := newTreeSyncer("space1", reg, func(peerId string, newCount, changedCount int, err error) {
		roundPeer = peerId
		roundNew = newCount
		roundChanged = changedCount
		roundErr = err
	})

	err := ts.SyncGated(context.Background(), fakePeer{id: "node-1"}, treesyncer.GatedRound{
		Existing: []string{"shared-1"},
		Missing:  []string{"remote-1"},
		Withheld: []string{"local-only-1", "local-only-2"},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"remote-1", "shared-1"}, reg.got(), "withheld trees must not be requested or pushed")
	assert.Equal(t, "node-1", roundPeer)
	assert.Equal(t, 1, roundNew)
	assert.Equal(t, 3, roundChanged, "changedCount includes withheld trees so round never falsely reports 0/0 convergence")
	assert.NoError(t, roundErr)
	stats := ts.Stats()
	require.Len(t, stats, 1)
	assert.Zero(t, stats[0].Pending, "withheld trees must not be parked in pending")
}

func TestAppSpaceRegister_BypassesPushGateForAccountDeletion(t *testing.T) {
	sp := newTestProvider(t)
	owner, err := accountdata.NewRandom()
	require.NoError(t, err)
	metaKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	payload, err := spacepayloads.StoragePayloadForSpaceCreateV1(spacepayloads.SpaceCreatePayload{
		SigningKey:  owner.SignKey,
		MasterKey:   owner.SignKey,
		ReadKey:     crypto.NewAES(),
		MetadataKey: metaKey,
		SpaceType:   "anytype.techspace",
	})
	require.NoError(t, err)
	st, err := sp.CreateSpaceStorage(context.Background(), payload)
	require.NoError(t, err)
	require.NoError(t, st.Close(context.Background()))

	coord := &signCoordinator{}
	app := &App{
		auth:      &fakeAuthClient{writable: false},
		coord:     coord,
		storage:   sp,
		localOnly: newLocalOnlySpaces(),
	}
	spaceId := payload.SpaceHeaderWithId.Id
	require.False(t, app.CanWrite(authproto.Permission_SyncWrite, spaceId))
	require.NoError(t, app.SpaceRegister(context.Background(), spaceId))
	assert.Equal(t, 1, coord.calls)
}
