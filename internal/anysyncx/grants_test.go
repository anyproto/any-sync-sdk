package anysyncx

import (
	"context"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anyproto/any-sync/app"
	anyauth "github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/auth/authclient"
	"github.com/anyproto/any-sync/auth/authproto"
	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/object/accountdata"
	"github.com/anyproto/any-sync/commonspace/object/treesyncer"
	"github.com/anyproto/any-sync/commonspace/pubsub/pubsubproto"
	"github.com/anyproto/any-sync/commonspace/spacepayloads"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/commonspace/sync/objectsync/objectmessages"
	"github.com/anyproto/any-sync/commonspace/sync/syncdeps"
	"github.com/anyproto/any-sync/consensus/consensusproto"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/net/rpc/rpcerr"
	"github.com/anyproto/any-sync/net/rpc/rpctest"
	"github.com/anyproto/any-sync/net/streampool"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/cheggaaa/mb/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"storj.io/drpc"
	"storj.io/drpc/drpcerr"

	"github.com/anyproto/any-sync-sdk/internal/p2p"
	"github.com/anyproto/any-sync-sdk/internal/syncstatus"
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
	refused      bool
	denied       []deniedCall
	refreshes    int
	expectCalls  int
	state        authclient.State
	spaceAllowed map[string]bool
	spaceRefused map[string]bool
	observers    map[int]func(authclient.State)
	nextObsID    int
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

func (f *fakeAuthClient) Refused(_ authproto.Permission, spaceId string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.spaceRefused != nil {
		if refused, exists := f.spaceRefused[spaceId]; exists {
			return refused
		}
	}
	return f.refused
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

func (f *fakeAuthClient) Observe(fn func(authclient.State)) func() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.observers == nil {
		f.observers = make(map[int]func(authclient.State))
	}
	f.nextObsID++
	id := f.nextObsID
	f.observers[id] = fn
	return func() {
		f.mu.Lock()
		delete(f.observers, id)
		f.mu.Unlock()
	}
}

func (f *fakeAuthClient) setStateAndNotify(writable bool, spaceAllowed map[string]bool, st authclient.State) {
	f.mu.Lock()
	f.writable = writable
	f.spaceAllowed = maps.Clone(spaceAllowed)
	f.state = st
	obs := slices.Collect(maps.Values(f.observers))
	f.mu.Unlock()
	for _, fn := range obs {
		fn(st)
	}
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

type fakeResumeSpace struct {
	commonspace.Space
	id      string
	calls   atomic.Int32
	entered chan struct{}
	release chan struct{}
}

func (s *fakeResumeSpace) Id() string { return s.id }

func (s *fakeResumeSpace) SyncHeads(ctx context.Context) error {
	s.calls.Add(1)
	if s.entered != nil {
		select {
		case s.entered <- struct{}{}:
		default:
		}
	}
	if s.release != nil {
		select {
		case <-s.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

type stubPushGate struct {
	allow func(peerId, spaceId string) bool
}

func (g stubPushGate) Init(*app.App) error              { return nil }
func (g stubPushGate) Name() string                     { return syncdeps.CNamePushGate }
func (g stubPushGate) PushFailed(string, string, error) {}
func (g stubPushGate) AllowPush(peerId, spaceId string) bool {
	return g.allow == nil || g.allow(peerId, spaceId)
}

type stubSpacePullNode struct {
	NodeClient
	calls *atomic.Int64
	err   error
}

func (n stubSpacePullNode) SpaceHeader(context.Context, string) (*spacesyncproto.RawSpaceHeaderWithId, error) {
	if n.calls != nil {
		n.calls.Add(1)
	}
	return nil, n.err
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

type testStreamPoolComp struct {
	streampool.StreamPool
	send recordingSendPool
}

func (p *testStreamPoolComp) Init(*app.App) error { return nil }
func (p *testStreamPoolComp) Name() string        { return streampool.CName }
func (p *testStreamPoolComp) Send(ctx context.Context, msg drpc.Message, getter streampool.PeerGetter) error {
	return p.send.Send(ctx, msg, getter)
}
func (p *testStreamPoolComp) Streams(tags ...string) []drpc.Stream {
	return p.send.Streams(tags...)
}
func (p *testStreamPoolComp) setNodeUp(up bool) { p.send.setNodeUp(up) }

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

	// Reconnect refresh: respects retryAfter while unexpired (even under local clock skew),
	// skipped during boot grace, and debounced across a burst once the held receipt has expired.
	h.startedAt = time.Now().Add(-5 * time.Second)
	h.maybeRefreshAuth()
	assert.Zero(t, ac.refreshCount(), "no refresh without an expired receipt")

	netKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	acc, err := accountdata.NewRandom()
	require.NoError(t, err)
	pastValidUntil := uint64(time.Now().Add(-time.Hour).Unix())
	receiptRaw, err := anyauth.IssueReceipt(netKey, anyauth.ReceiptParams{
		Account:    acc.SignKey.GetPublic(),
		IssuedAt:   pastValidUntil - 3600,
		ValidUntil: pastValidUntil,
		Grants: []*authproto.Grant{{
			Perms:      []authproto.Permission{authproto.Permission_SyncWrite},
			ValidUntil: pastValidUntil,
			Scope:      &authproto.Grant_AllSpaces{AllSpaces: true},
		}},
	})
	require.NoError(t, err)

	// Local clock ahead of coordinator ValidUntil while authclient still considers the receipt valid: no forced fetch.
	ac.setStateAndNotify(true, nil, authclient.State{
		Receipt:    receiptRaw,
		ValidUntil: pastValidUntil,
		Enforced:   true,
		Fetched:    true,
	})
	h.maybeRefreshAuth()
	assert.Zero(t, ac.refreshCount(), "local clock skew must not force a fetch while CanWrite holds")

	ac.setStateAndNotify(false, nil, authclient.State{
		Receipt:    receiptRaw,
		ValidUntil: pastValidUntil,
		Enforced:   true,
		Fetched:    true,
	})
	h.startedAt = time.Now()
	h.maybeRefreshAuth()
	assert.Zero(t, ac.refreshCount(), "skipped during boot grace window even when expired")

	h.startedAt = time.Now().Add(-5 * time.Second)
	h.maybeRefreshAuth()
	h.maybeRefreshAuth()
	h.maybeRefreshAuth()
	assert.Equal(t, 1, ac.refreshCount(), "3 node streams reopening with expired receipt coalesce into 1 refresh")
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
	svc := syncstatus.NewService()
	svc.SetNodeIdsFn(func(string) []string { return []string{"node-1"} })
	svc.SetPeerCountsFn(func(string) (int, int, int) { return 1, 0, 0 })
	tracker := svc.For("space1")

	var lastOut PeerRoundOutcome
	ts := newTreeSyncer("space1", reg, func(out PeerRoundOutcome) {
		lastOut = out
		if !out.Compared || out.Err != nil || out.New != 0 || out.Changed != 0 {
			return
		}
		tracker.BulkSyncedFromPeer(out.PeerId)
	})

	err := ts.SyncGated(context.Background(), fakePeer{id: "node-1"}, treesyncer.GatedRound{
		Existing: []string{"shared-1"},
		Missing:  []string{"remote-1"},
		Withheld: []string{"local-only-1", "local-only-2"},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"remote-1", "shared-1"}, reg.got(), "withheld trees must not be requested or pushed")
	assert.Equal(t, "node-1", lastOut.PeerId)
	assert.Equal(t, 1, lastOut.New)
	assert.Equal(t, 3, lastOut.Changed, "changedCount includes withheld trees so round never falsely reports 0/0 convergence")
	assert.True(t, lastOut.Compared)
	assert.False(t, lastOut.ReadSettled, "round with unread Existing/Missing trees is not read-settled yet")
	assert.NoError(t, lastOut.Err)
	stats := ts.Stats()
	require.Len(t, stats, 1)
	assert.Zero(t, stats[0].Pending, "withheld trees must not be parked in pending")
	assert.False(t, stats[0].ReadSettled)

	// A follow-up SyncUnchanged round preserves all differing trees (prior Existing + Withheld)
	// as withheld, refreshes LastSyncAt, marks ReadSettled, fires onRound, and retries parked trees.
	ts.markPending("parked-1", true)
	err = ts.SyncUnchanged(context.Background(), fakePeer{id: "node-1"}, 2)
	require.NoError(t, err)
	assert.Equal(t, []string{"remote-1", "shared-1", "parked-1"}, reg.got(), "SyncUnchanged retries parked trees")
	assert.Zero(t, lastOut.New)
	assert.Equal(t, 3, lastOut.Changed, "SyncUnchanged counts prior Existing + Withheld trees as withheld")
	assert.False(t, lastOut.Compared)
	assert.True(t, lastOut.ReadSettled)
	assert.Zero(t, ts.pendingCount())
	assert.True(t, ts.Stats()[0].ReadSettled)

	// Once SyncGated sees zero withheld trees, BulkSyncedFromPeer sweeps the tracker;
	// a subsequent local edit before an uncompared SyncUnchanged round must remain pending.
	tracker.HeadsChange("obj-synced", []string{"h0"})
	require.Equal(t, 1, tracker.PendingCount())
	require.NoError(t, ts.SyncGated(context.Background(), fakePeer{id: "node-1"}, treesyncer.GatedRound{}))
	assert.True(t, lastOut.Compared)
	assert.Zero(t, tracker.PendingCount(), "0/0 compared SyncGated sweeps tracker")

	tracker.HeadsChange("obj-local", []string{"h1"})
	require.Equal(t, 1, tracker.PendingCount())
	lastOut.Changed = -1
	require.NoError(t, ts.SyncUnchanged(context.Background(), fakePeer{id: "node-1"}, 4))
	assert.Zero(t, lastOut.New)
	assert.Zero(t, lastOut.Changed)
	assert.False(t, lastOut.Compared)
	assert.Equal(t, 1, tracker.PendingCount(), "uncompared SyncUnchanged must not sweep new local edits")

	// A gated round whose non-tree objects (ACL or key-value store) are still unread
	// must not mark the peer snapshot ReadSettled until OtherUnread clears.
	require.NoError(t, ts.SyncGated(context.Background(), fakePeer{id: "node-1"}, treesyncer.GatedRound{
		Withheld:    []string{"local-only-1"},
		OtherUnread: true,
	}))
	assert.True(t, lastOut.Compared)
	assert.False(t, lastOut.ReadSettled)
	assert.False(t, ts.Stats()[0].ReadSettled)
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
		auth:          &fakeAuthClient{writable: false},
		coord:         coord,
		storage:       sp,
		discoveryKeys: newDiscoveryKeySource(sp, owner),
		localOnly:     newLocalOnlySpaces(),
	}
	spaceId := payload.SpaceHeaderWithId.Id
	require.False(t, app.CanWrite(authproto.Permission_SyncWrite, spaceId))
	require.NoError(t, app.SpaceRegister(context.Background(), spaceId))
	assert.Equal(t, 1, coord.calls)
}

func TestCredentialProvider_P2PBypassPreservesChildGuardsAndNonEnforcedBehavior(t *testing.T) {
	nodeCtx := peer.CtxWithPeerAddr(context.Background(), "tree-node-1")
	p2pCtx := peer.CtxWithPeerAddr(context.Background(), "lan-or-iroh-peer")

	t.Run("deleted child is refused toward both nodes and p2p peers on all networks", func(t *testing.T) {
		for _, writable := range []bool{true, false} {
			f := newSignFixture()
			f.rows = map[string]space.Refusal{}
			f.nodeConf = &fakeNodeConf{nodeIds: []string{"tree-node-1"}}
			f.canWrite = func(authproto.Permission, string) bool { return writable }

			child := testSpaceHeader(t, "parent-1")
			f.rows[child.Id] = space.RefusalNone
			f.deleted = map[string]bool{child.Id: true}

			_, err := f.GetCredential(nodeCtx, child)
			require.ErrorIs(t, err, space.ErrSpaceDeleted)

			_, err = f.GetCredential(p2pCtx, child)
			require.ErrorIs(t, err, space.ErrSpaceDeleted)
			assert.Zero(t, f.coord.calls)
		}
	})

	t.Run("awaiting-parent child waits on nodes when writable and bypasses node wait on p2p when plan-gated", func(t *testing.T) {
		f := newSignFixture()
		f.rows = map[string]space.Refusal{}
		f.nodeConf = &fakeNodeConf{nodeIds: []string{"tree-node-1"}}
		f.nodes = stubSpacePullNode{err: spacesyncproto.ErrSpaceMissing}
		writable := true
		f.canWrite = func(authproto.Permission, string) bool { return writable }
		own := func(spaceId string) bool { return spaceId == "parent-await" }
		f.own.Store(&own)

		child := testSpaceHeader(t, "parent-await")
		_, err := f.GetCredential(p2pCtx, child)
		require.ErrorIs(t, err, coordinatorproto.ErrParentSpaceNotAvailable)
		assert.Zero(t, f.coord.calls)

		writable = false
		cred, err := f.GetCredential(p2pCtx, child)
		require.NoError(t, err)
		assert.Nil(t, cred, "plan-gated p2p child push must not block on nodes lacking the unpushed parent")
		_, err = f.GetCredential(nodeCtx, child)
		require.ErrorIs(t, err, space.ErrPlanRequired)
	})

	t.Run("recorded permanent refusal blocks p2p peers as well as nodes", func(t *testing.T) {
		for _, writable := range []bool{true, false} {
			f := newSignFixture()
			f.rows = map[string]space.Refusal{}
			f.nodeConf = &fakeNodeConf{nodeIds: []string{"tree-node-1"}}
			f.canWrite = func(authproto.Permission, string) bool { return writable }

			child := testSpaceHeader(t, "parent-del")
			f.rows[child.Id] = space.RefusalParentDeleted
			_, err := f.GetCredential(p2pCtx, child)
			require.ErrorIs(t, err, coordinatorproto.ErrParentSpaceDeleted)
			assert.Zero(t, f.coord.calls)
		}
	})

	t.Run("non-enforced or granted accounts keep normal SpaceSign behavior on p2p", func(t *testing.T) {
		f := newSignFixture()
		f.rows = map[string]space.Refusal{}
		f.nodeConf = &fakeNodeConf{nodeIds: []string{"tree-node-1"}}
		f.coord.err = coordinatorproto.ErrChildSpacesLimitReached

		child := testSpaceHeader(t, "parent-ok")
		_, err := f.GetCredential(p2pCtx, child)
		require.ErrorIs(t, err, coordinatorproto.ErrChildSpacesLimitReached)
		assert.Equal(t, 1, f.coord.calls)
		assert.Equal(t, space.RefusalChildLimitReached, f.rows[child.Id])
	})
}

func TestStreamHandler_MaybeRefreshAuth_RespectsRetryAfterUntilReceiptExpires(t *testing.T) {
	ac := &fakeAuthClient{
		writable: false,
		state: authclient.State{
			Enforced: true,
			Fetched:  true,
		},
	}
	syncHandler := newSpaceSyncHandler()
	app := &App{auth: ac, localOnly: newLocalOnlySpaces()}
	syncHandler.app.Store(app)
	sh := &streamHandler{
		syncHandler: syncHandler,
		startedAt:   time.Now().Add(-10 * time.Second),
	}

	// Empty nil receipt or unfetched backoff: reconnect must NOT override retryAfter or backoff.
	sh.maybeRefreshAuth()
	assert.Zero(t, ac.refreshCount())

	netKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	acc, err := accountdata.NewRandom()
	require.NoError(t, err)
	futureValidUntil := uint64(time.Now().Add(time.Hour).Unix())
	emptyReceipt, err := anyauth.IssueReceipt(netKey, anyauth.ReceiptParams{
		Account:    acc.SignKey.GetPublic(),
		IssuedAt:   futureValidUntil - 3600,
		ValidUntil: futureValidUntil,
	})
	require.NoError(t, err)
	grantedReceipt, err := anyauth.IssueReceipt(netKey, anyauth.ReceiptParams{
		Account:    acc.SignKey.GetPublic(),
		IssuedAt:   futureValidUntil - 3600,
		ValidUntil: futureValidUntil,
		Grants: []*authproto.Grant{{
			Perms:      []authproto.Permission{authproto.Permission_SyncWrite},
			ValidUntil: futureValidUntil,
			Scope:      &authproto.Grant_AllSpaces{AllSpaces: true},
		}},
	})
	require.NoError(t, err)

	// Unexpired signed receipt without grants: reconnect must NOT override retryAfter.
	ac.setStateAndNotify(false, nil, authclient.State{
		Receipt:    emptyReceipt,
		ValidUntil: futureValidUntil,
		Enforced:   true,
		Fetched:    true,
	})
	sh.maybeRefreshAuth()
	assert.Zero(t, ac.refreshCount())

	// Unexpired signed receipt with active grants (even if ValidUntil < local clock): no forced fetch while CanWrite holds.
	ac.setStateAndNotify(true, nil, authclient.State{
		Receipt:    grantedReceipt,
		ValidUntil: uint64(time.Now().Add(-time.Hour).Unix()),
		Enforced:   true,
		Fetched:    true,
	})
	sh.maybeRefreshAuth()
	assert.Zero(t, ac.refreshCount())

	// Once authclient marks the held receipt's grants expired (CanWrite == false), reconnect overrides retryAfter and debounces rapid bursts.
	ac.setStateAndNotify(false, nil, authclient.State{
		Receipt:    grantedReceipt,
		ValidUntil: uint64(time.Now().Add(-time.Second).Unix()),
		Enforced:   true,
		Fetched:    true,
	})
	sh.maybeRefreshAuth()
	assert.Equal(t, 1, ac.refreshCount())
	sh.maybeRefreshAuth()
	assert.Equal(t, 1, ac.refreshCount(), "second reconnect inside debounce window must not double-fetch")

	// An expired signed receipt WITHOUT grants must report HasExpiredAuthReceipt == true
	// and trigger maybeRefreshAuth on reconnect once the debounce window has elapsed.
	pastValidUntil := uint64(time.Now().Add(-time.Minute).Unix())
	expiredEmptyReceipt, err := anyauth.IssueReceipt(netKey, anyauth.ReceiptParams{
		Account:    acc.SignKey.GetPublic(),
		IssuedAt:   pastValidUntil - 3600,
		ValidUntil: pastValidUntil,
	})
	require.NoError(t, err)
	ac.setStateAndNotify(true, nil, authclient.State{
		Receipt:    expiredEmptyReceipt,
		ValidUntil: pastValidUntil,
		Enforced:   true,
		Fetched:    true,
	})
	assert.False(t, app.HasExpiredAuthReceipt(), "clock-skewed empty receipt while CanWrite holds must not read as expired")

	ac.setStateAndNotify(false, nil, authclient.State{
		Receipt:    expiredEmptyReceipt,
		ValidUntil: pastValidUntil,
		Enforced:   true,
		Fetched:    true,
	})
	assert.True(t, app.HasExpiredAuthReceipt(), "expired empty signed receipt must read as expired")
	sh.lastAuthRefresh.Store(0)
	sh.maybeRefreshAuth()
	assert.Equal(t, 2, ac.refreshCount(), "reconnect after empty receipt expiry overrides retryAfter")

	// A per-space grant that is still unexpired (ValidUntil > now) but node-denied (CanWrite == false)
	// is NOT an expired receipt and must not force reconnect refreshes.
	perSpaceReceipt, err := anyauth.IssueReceipt(netKey, anyauth.ReceiptParams{
		Account:    acc.SignKey.GetPublic(),
		IssuedAt:   futureValidUntil - 3600,
		ValidUntil: futureValidUntil,
		Grants: []*authproto.Grant{{
			Perms:      []authproto.Permission{authproto.Permission_SyncWrite},
			ValidUntil: futureValidUntil,
			Scope:      &authproto.Grant_Spaces{Spaces: &authproto.SpaceList{SpaceIds: []string{"space-denied"}}},
		}},
	})
	require.NoError(t, err)
	ac.setStateAndNotify(false, map[string]bool{"space-denied": false}, authclient.State{
		Receipt:    perSpaceReceipt,
		ValidUntil: futureValidUntil,
		Enforced:   true,
		Fetched:    true,
	})
	assert.False(t, app.HasExpiredAuthReceipt(), "node-denied per-space grant with live ValidUntil must not read as expired")
}

func TestApp_NoteCoordinatorGrantDeniedAndManualAction_Debounce(t *testing.T) {
	ac := &fakeAuthClient{writable: true}
	a := &App{auth: ac, localOnly: newLocalOnlySpaces()}

	a.NoteCoordinatorGrantDenied("space-1")
	a.NoteCoordinatorGrantDenied("space-2")
	assert.Equal(t, 1, ac.refreshCount(), "repeated coordinator denials while writable must debounce")

	// While writable, manual retry does not force a receipt refresh.
	a.RefreshAuthOnManualAction(authproto.Permission_FileWrite, "space-1")
	assert.Equal(t, 1, ac.refreshCount())

	// Once gated, the first manual retry refreshes immediately and subsequent calls within a minute debounce.
	ac.setStateAndNotify(false, nil, authclient.State{Enforced: true, Fetched: true})
	a.RefreshAuthOnManualAction(authproto.Permission_FileWrite, "space-1")
	a.RefreshAuthOnManualAction(authproto.Permission_SyncWrite, "space-1")
	assert.Equal(t, 2, ac.refreshCount())
}

func TestAuthObserver_ResumesOnlySpacesThatGainedWritabilityAndNeverBlocksObserver(t *testing.T) {
	ac := &fakeAuthClient{writable: true}
	syncHandler := newSpaceSyncHandler()

	spA := &fakeResumeSpace{
		id:      "space-a",
		entered: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	spB := &fakeResumeSpace{id: "space-b"}
	publishSpace(syncHandler, spA)
	publishSpace(syncHandler, spB)

	app := &App{
		auth:       ac,
		sync:       syncHandler,
		localOnly:  newLocalOnlySpaces(),
		syncStatus: syncstatus.NewService(),
	}
	var wakes atomic.Int32
	app.SetOnAuthWake(func() { wakes.Add(1) })
	app.startAuthObserver()
	t.Cleanup(app.StopAuthObserver)

	// Routine initial fetch and renewal while already writable (true -> true) run zero SyncHeads passes.
	ac.setStateAndNotify(true, nil, authclient.State{Fetched: true})
	require.Eventually(t, func() bool { return wakes.Load() == 1 }, 2*time.Second, 10*time.Millisecond)
	ac.setStateAndNotify(true, nil, authclient.State{Fetched: true, ValidUntil: 100})
	require.Eventually(t, func() bool { return wakes.Load() == 2 }, 2*time.Second, 10*time.Millisecond)
	assert.Zero(t, spA.calls.Load())
	assert.Zero(t, spB.calls.Load())

	// Grant denial / lapse (true -> false) runs zero SyncHeads passes.
	ac.setStateAndNotify(false, nil, authclient.State{Enforced: true, Fetched: true})
	require.Eventually(t, func() bool { return wakes.Load() == 3 }, 2*time.Second, 10*time.Millisecond)
	assert.Zero(t, spA.calls.Load())
	assert.Zero(t, spB.calls.Load())

	// Per-space grant arrival for space-a only (false -> true on space-a, space-b stays false).
	ac.setStateAndNotify(false, map[string]bool{spA.id: true}, authclient.State{Enforced: true, Fetched: true})
	select {
	case <-spA.entered:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for space-a resume SyncHeads")
	}
	assert.Equal(t, int32(1), spA.calls.Load())
	assert.Zero(t, spB.calls.Load())

	// While space-a's resume SyncHeads is still blocked, a grant lapse fires onAuthWake immediately without blocking.
	lapseStart := time.Now()
	ac.setStateAndNotify(false, nil, authclient.State{Enforced: true, Fetched: true})
	require.Eventually(t, func() bool { return wakes.Load() == 5 }, 500*time.Millisecond, 5*time.Millisecond)
	assert.Less(t, time.Since(lapseStart), 500*time.Millisecond)

	close(spA.release)
}

func TestReadConverged_RejectsStaleUnreadAndNonResponsiblePeerRows(t *testing.T) {
	svc := syncstatus.NewService()
	svc.SetCanWriteFn(func(string) bool { return false })
	peerCounts := func(string) (int, int, int) { return 1, 0, 0 }
	svc.SetPeerCountsFn(func(spaceId string) (int, int, int) { return peerCounts(spaceId) })
	_ = svc.For("space-1")

	reg := &scriptedRegistry{}
	ts := newTreeSyncer("space-1", reg, nil)
	now := time.Unix(1_700_000_100, 0)
	ts.now = func() time.Time { return now }

	ps := p2p.NewPeerStore()
	ps.UpdateLocalPeer("lan-1", []string{"space-1"})
	pl := &fakePool{peers: map[string]peer.Peer{
		"node-1":   fakePeer{id: "node-1"},
		"lan-1":    fakePeer{id: "lan-1"},
		"stranger": fakePeer{id: "stranger"},
	}}
	innerApp := new(app.App)
	innerApp.Register(pl)

	var headerCalls atomic.Int64
	a := &App{
		a:          innerApp,
		auth:       &fakeAuthClient{writable: false},
		nodeConf:   &fakeNodeConf{nodeIds: []string{"node-1"}},
		peerStore:  ps,
		nodes:      stubSpacePullNode{calls: &headerCalls, err: spacesyncproto.ErrSpaceMissing},
		syncStatus: svc,
		syncers:    map[string]*treeSyncerAdapter{"space-1": ts},
		parked:     map[string]*parkedSet{"space-1": ts.parked},
		localOnly:  newLocalOnlySpaces(),
	}
	require.Equal(t, space.SyncStatePlanRequired, svc.Status("space-1").State)
	assert.False(t, a.ReadConverged("space-1"), "no round recorded yet")

	// When no round reached the tree syncer because every responsible node lacks the space,
	// ReadConvergedOrMissing returns true via SpaceHeader == ErrSpaceMissing (unless direct peers exist).
	assert.True(t, a.ReadConvergedOrMissing(context.Background(), "space-1", now))
	assert.Equal(t, int64(1), headerCalls.Load())
	peerCounts = func(string) (int, int, int) { return 1, 1, 0 }
	assert.False(t, a.ReadConvergedOrMissing(context.Background(), "space-1", now), "connected direct peer requires a real converged round")
	peerCounts = func(string) (int, int, int) { return 1, 0, 0 }

	// Even after tracker.BulkSyncedFromPeer sets LastSyncedAt (making svc.Converged("space-1") true
	// with zero local pending heads), an in-flight Existing read, stale timestamp, failed round, or
	// parked tree must still make ReadConverged / ReadConvergedSince return false.
	svc.For("space-1").BulkSyncedFromPeer("node-1")
	require.True(t, svc.Converged("space-1"))

	// A gated round that still has Existing or Missing trees in flight is NOT read-settled yet,
	// and ReadConvergedOrMissing must NOT call SpaceHeader once a responsible node has answered a round.
	beforeUnsettledCalls := headerCalls.Load()
	require.NoError(t, ts.SyncGated(context.Background(), fakePeer{id: "node-1"}, treesyncer.GatedRound{
		Existing: []string{"unread-tree"},
	}))
	assert.False(t, a.ReadConverged("space-1"), "queued Existing read must not report early convergence even when tracker.Converged is true")
	assert.False(t, a.ReadConvergedSince("space-1", now))
	assert.False(t, a.ReadConvergedOrMissing(context.Background(), "space-1", now))
	assert.Equal(t, beforeUnsettledCalls, headerCalls.Load(), "recorded round from responsible node proves space exists without SpaceHeader pull")

	// A non-responsible peer row does not satisfy isLiveResponsiblePeer.
	require.NoError(t, ts.SyncGated(context.Background(), fakePeer{id: "stranger"}, treesyncer.GatedRound{}))
	delete(ts.stats, "node-1")
	assert.False(t, a.ReadConverged("space-1"), "non-responsible peer must not satisfy ReadConverged")

	// A connected LAN peer in peerStore satisfies isLiveResponsiblePeer once settled.
	require.NoError(t, ts.SyncGated(context.Background(), fakePeer{id: "lan-1"}, treesyncer.GatedRound{}))
	assert.True(t, a.ReadConverged("space-1"))
	delete(ts.stats, "lan-1")

	// Clean gated round with only withheld local changes satisfies ReadConverged at or before round timestamp.
	comparedAt := now
	require.NoError(t, ts.SyncGated(context.Background(), fakePeer{id: "node-1"}, treesyncer.GatedRound{
		Withheld: []string{"local-change"},
	}))
	assert.True(t, a.ReadConverged("space-1"))
	assert.True(t, a.ReadConvergedSince("space-1", comparedAt))
	assert.False(t, a.ReadConvergedSince("space-1", comparedAt.Add(time.Second)), "stale row from an earlier round must not satisfy a newer SyncHeads check")

	// An uncompared periodic SyncUnchanged round refreshes LastSyncAt and keeps ReadConverged true,
	// carrying over LastComparedAt so t0 stays satisfied while a waiter started at t2 keeps waiting.
	waitStart := comparedAt.Add(2 * time.Second)
	now = comparedAt.Add(5 * time.Second)
	require.NoError(t, ts.SyncUnchanged(context.Background(), fakePeer{id: "node-1"}, 2))
	stats := a.PeerSyncStats("space-1")
	nodeIdx := slices.IndexFunc(stats, func(s PeerSyncSnapshot) bool { return s.PeerId == "node-1" })
	require.NotEqual(t, -1, nodeIdx)
	assert.True(t, stats[nodeIdx].LastSyncAt.Equal(now), "SyncUnchanged refreshes LastSyncAt")
	assert.True(t, a.ReadConverged("space-1"))
	assert.True(t, a.ReadConvergedSince("space-1", comparedAt), "carried-over LastComparedAt keeps ReadConvergedSince(t0) true")
	assert.False(t, a.ReadConvergedSince("space-1", waitStart), "uncompared SyncUnchanged must not satisfy ReadConvergedSince past LastComparedAt")

	// A compared SyncGated round with OtherUnread set keeps ReadSettled false even when tree lists are empty,
	// and clears LastComparedAt so an overlapping late SyncUnchanged cannot satisfy ReadConvergedSince.
	now = now.Add(time.Second)
	require.NoError(t, ts.SyncGated(context.Background(), fakePeer{id: "node-1"}, treesyncer.GatedRound{
		Withheld:    []string{"local-change"},
		OtherUnread: true,
	}))
	assert.False(t, a.ReadConverged("space-1"), "unread ACL or key-value store must keep ReadSettled false")
	assert.False(t, a.ReadConvergedSince("space-1", waitStart))
	require.NoError(t, ts.SyncUnchanged(context.Background(), fakePeer{id: "node-1"}, 4))
	assert.False(t, a.ReadConvergedSince("space-1", waitStart), "late SyncUnchanged after unsettled SyncGated must not satisfy ReadConvergedSince")

	// Once the follow-up compared round clears OtherUnread, ReadConvergedSince succeeds.
	now = now.Add(time.Second)
	require.NoError(t, ts.SyncGated(context.Background(), fakePeer{id: "node-1"}, treesyncer.GatedRound{
		Withheld: []string{"local-change"},
	}))
	assert.True(t, a.ReadConverged("space-1"))
	assert.True(t, a.ReadConvergedSince("space-1", waitStart))

	// Disconnecting node-1 from pool invalidates its row in isLiveResponsiblePeer.
	delete(pl.peers, "node-1")
	assert.False(t, a.ReadConverged("space-1"), "disconnected node must not satisfy ReadConverged")
	pl.peers["node-1"] = fakePeer{id: "node-1"}
	assert.True(t, a.ReadConverged("space-1"))

	// A failed round clears ReadConverged.
	ts.record(PeerRoundOutcome{PeerId: "node-1", Changed: 1, Err: context.DeadlineExceeded, Compared: true, ReadSettled: true})
	assert.False(t, a.ReadConverged("space-1"))

	// Parked trees also block ReadConverged even after a clean record.
	ts.markPending("parked-tree", true)
	ts.record(PeerRoundOutcome{PeerId: "node-1", Changed: 1, Compared: true, ReadSettled: true})
	assert.False(t, a.ReadConverged("space-1"))
}

func TestPeerManagerProvider_AuthChangeBeforeAndDuringInit_NoPanicOrRace(t *testing.T) {
	ctx := context.Background()
	var writable atomic.Bool
	writable.Store(true)

	p := newPeerManagerProvider(
		newLocalOnlySpaces(),
		&fakeLocalPeers{},
		&fakeGlobalPeers{ids: []string{"g1"}, ownIds: []string{"g1"}},
		2,
	)
	p.canWrite = func(string) bool { return writable.Load() }

	send := &testStreamPoolComp{}
	send.setNodeUp(true)
	baseApp := new(app.App)
	baseApp.Register(&fakeNodeConf{nodeIds: []string{"node-1"}}).
		Register(&fakePool{peers: map[string]peer.Peer{"node-1": fakePeer{id: "node-1"}}}).
		Register(send)

	// Window between NewPeerManager and Init: auth changes and global-peer wakes must not touch uninitialized fields.
	pm, err := p.NewPeerManager(ctx, "space-1")
	require.NoError(t, err)
	writable.Store(false)
	p.noteWritabilityChanged()
	p.wakeGlobalAsks()

	child := baseApp.ChildApp().Register(pm)
	require.NoError(t, pm.Init(child))
	spm := pm.(*spacePeerManager)
	p.noteWritabilityChanged()
	select {
	case <-spm.globalAskWake:
	default:
		require.FailNow(t, "initialized manager must wake on writability transition")
	}
	require.NoError(t, spm.Close(ctx))
	p.managersMu.Lock()
	assert.Empty(t, p.managers)
	p.managersMu.Unlock()

	// Concurrent stress under -race: NewPeerManager -> Init -> Close vs noteWritabilityChanged / wakeGlobalAsks.
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			writable.Store(!writable.Load())
			p.noteWritabilityChanged()
			p.wakeGlobalAsks()
		}
	}()
	for range 50 {
		m, err := p.NewPeerManager(ctx, "space-race")
		require.NoError(t, err)
		c := baseApp.ChildApp().Register(m)
		require.NoError(t, m.Init(c))
		require.NoError(t, m.(*spacePeerManager).Close(ctx))
	}
	close(stop)
	wg.Wait()
	p.managersMu.Lock()
	assert.Empty(t, p.managers)
	p.managersMu.Unlock()
}

func TestReadConvergedSince_WritableConvergedIgnoresParkedTrees(t *testing.T) {
	ac := &fakeAuthClient{writable: true}
	svc := syncstatus.NewService()
	svc.SetCanWriteFn(func(spaceId string) bool { return ac.CanWrite(authproto.Permission_SyncWrite, spaceId) })
	svc.SetPeerCountsFn(func(string) (int, int, int) { return 1, 0, 0 })
	svc.For("space-1").BulkSyncedFromPeer("node-1")
	require.True(t, svc.Converged("space-1"))

	ts := newTreeSyncer("space-1", &scriptedRegistry{}, nil)
	ts.markPending("unrelated-parked-tree", true)

	a := &App{
		auth:       ac,
		syncStatus: svc,
		syncers:    map[string]*treeSyncerAdapter{"space-1": ts},
		parked:     map[string]*parkedSet{"space-1": ts.parked},
		localOnly:  newLocalOnlySpaces(),
	}
	require.Positive(t, a.ParkedTreeCount("space-1"))
	assert.True(t, a.ReadConvergedSince("space-1", time.Now()), "writable converged space matches main WaitIndexSynced semantics")

	ac.setStateAndNotify(false, nil, authclient.State{Enforced: true, Fetched: true})
	assert.False(t, a.ReadConvergedSince("space-1", time.Time{}), "plan-gated space blocks ReadConverged while a tree is parked")
}

func TestReadConvergedOrMissing_GlobalPeerVetoMatchesResponsiblePeers(t *testing.T) {
	ctx := context.Background()
	svc := syncstatus.NewService()
	svc.SetCanWriteFn(func(string) bool { return false })
	svc.SetPeerCountsFn(func(string) (int, int, int) { return 1, 0, 1 })
	_ = svc.For("space-1")

	ps := p2p.NewPeerStore()
	ps.UpdateGlobalPeer("foreign-g1", []string{"space-1"})
	pl := &fakePool{peers: map[string]peer.Peer{
		"node-1":     fakePeer{id: "node-1"},
		"foreign-g1": fakePeer{id: "foreign-g1"},
		"own-g1":     fakePeer{id: "own-g1"},
	}}
	send := &testStreamPoolComp{}
	send.setNodeUp(true)
	innerApp := new(app.App)
	innerApp.Register(pl).Register(send)

	var headerCalls atomic.Int64
	a := &App{
		a:          innerApp,
		streamPool: send,
		auth:       &fakeAuthClient{writable: false},
		nodeConf:   &fakeNodeConf{nodeIds: []string{"node-1"}},
		peerStore:  ps,
		nodes:      stubSpacePullNode{calls: &headerCalls, err: spacesyncproto.ErrSpaceMissing},
		syncStatus: svc,
		syncers:    map[string]*treeSyncerAdapter{},
		localOnly:  newLocalOnlySpaces(),
	}

	// Foreign global peer is excluded from GetResponsiblePeers while a node stream is open, so it must not veto SpaceMissing.
	assert.True(t, a.ReadConvergedOrMissing(ctx, "space-1", time.Now()))
	assert.Equal(t, int64(1), headerCalls.Load())

	// Without a node stream, foreign global peers ARE included in GetResponsiblePeers, so absence is vetoed.
	send.setNodeUp(false)
	assert.False(t, a.ReadConvergedOrMissing(ctx, "space-1", time.Now()))
	assert.Equal(t, int64(1), headerCalls.Load())

	// With a node stream open, an own-account global peer IS included in GetResponsiblePeers, so absence is vetoed.
	send.setNodeUp(true)
	ps.UpdateAccountPeer("own-g1")
	assert.False(t, a.ReadConvergedOrMissing(ctx, "space-1", time.Now()))
	assert.Equal(t, int64(1), headerCalls.Load())

	// If a direct peer was used during the round while the node stream was down, and the node stream
	// opened right before ReadConvergedOrMissing ran, usedDirectPeerSince vetoes SpaceMissing for that round.
	ps.RemoveAccountPeer("own-g1")
	a.peerManagers = newPeerManagerProvider(a.localOnly, ps, ps, 2)
	roundStart := time.Now()
	a.peerManagers.noteDirectPeerUsed("space-1", roundStart)
	assert.False(t, a.ReadConvergedOrMissing(ctx, "space-1", roundStart))
	assert.Equal(t, int64(1), headerCalls.Load())
	// A later round started after the node stream opened is not vetoed if the foreign peer never answered a round.
	assert.True(t, a.ReadConvergedOrMissing(ctx, "space-1", roundStart.Add(time.Millisecond)))
	assert.Equal(t, int64(2), headerCalls.Load())

	// A pre-since round from a direct peer that is now excluded (ownOnly while node stream is up)
	// or offline must NOT stickily veto SpaceMissing on later rounds; only direct-peer usage at/after
	// since or an error-free round from a responsible sync node vetoes the SpaceHeader absence probe.
	ts := newTreeSyncer("space-1", &scriptedRegistry{}, nil)
	require.NoError(t, ts.SyncGated(ctx, fakePeer{id: "foreign-g1"}, treesyncer.GatedRound{
		Number:      1,
		OtherUnread: true,
	}))
	a.syncers["space-1"] = ts
	laterStart := roundStart.Add(time.Second)
	assert.True(t, a.ReadConvergedOrMissing(ctx, "space-1", laterStart), "old pre-since direct-peer round must not permanently veto SpaceMissing")
	assert.Equal(t, int64(3), headerCalls.Load())

	a.peerManagers.noteDirectPeerUsed("space-1", laterStart)
	assert.False(t, a.ReadConvergedOrMissing(ctx, "space-1", laterStart), "direct peer used at or after since vetoes SpaceMissing")
	assert.Equal(t, int64(3), headerCalls.Load())

	require.NoError(t, ts.SyncGated(ctx, fakePeer{id: "node-1"}, treesyncer.GatedRound{
		Number:      2,
		OtherUnread: true,
	}))
	assert.False(t, a.ReadConvergedOrMissing(ctx, "space-1", laterStart.Add(time.Second)), "recorded responsible-node round vetoes SpaceMissing")
	assert.Equal(t, int64(3), headerCalls.Load())

	// Closing a LAN-only spacePeerManager (globalPeers == nil) still clears lastDirectAt.
	lanOnlyProv := newPeerManagerProvider(a.localOnly, ps, nil, 0)
	pmComp, err := lanOnlyProv.NewPeerManager(ctx, "space-lan-only")
	require.NoError(t, err)
	lanOnlyProv.noteDirectPeerUsed("space-lan-only", laterStart)
	require.True(t, lanOnlyProv.usedDirectPeerSince("space-lan-only", laterStart))
	require.NoError(t, pmComp.(*spacePeerManager).Close(ctx))
	assert.False(t, lanOnlyProv.usedDirectPeerSince("space-lan-only", laterStart))
}

func TestTryEvery_UsesMonotonicClock(t *testing.T) {
	require.True(t, strings.Contains(monoEpoch.String(), " m="), "monoEpoch must carry a monotonic clock reading")

	epoch := time.Now()
	var last atomic.Int64
	require.True(t, tryEveryAt(&last, monoElapsed(epoch, epoch), 30*time.Millisecond))
	require.Positive(t, last.Load())
	require.False(t, tryEveryAt(&last, monoElapsed(epoch, epoch.Add(29*time.Millisecond)), 30*time.Millisecond))
	require.True(t, tryEveryAt(&last, monoElapsed(epoch, epoch.Add(30*time.Millisecond)), 30*time.Millisecond))
	require.False(t, tryEveryAt(&last, monoElapsed(epoch, epoch.Add(30*time.Millisecond)), 30*time.Millisecond))
}

func TestHasExpiredAuthReceipt_CoordinatorClockOffset(t *testing.T) {
	netKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	acc, err := accountdata.NewRandom()
	require.NoError(t, err)

	ac := &fakeAuthClient{writable: false}
	a := &App{
		auth:       ac,
		localOnly:  newLocalOnlySpaces(),
		syncStatus: syncstatus.NewService(),
	}
	a.startAuthObserver()
	t.Cleanup(a.StopAuthObserver)

	// Local clock is 2 hours AHEAD of coordinator: coordinator issues an empty receipt valid for 1 hour
	// (IssuedAt = localNow - 2h, ValidUntil = localNow - 1h). Offset adjustment sees 1h remaining.
	localNow := uint64(time.Now().Unix())
	coordAheadIssued := localNow - 7200
	coordAheadValid := localNow - 3600
	aheadReceipt, err := anyauth.IssueReceipt(netKey, anyauth.ReceiptParams{
		Account:    acc.SignKey.GetPublic(),
		IssuedAt:   coordAheadIssued,
		ValidUntil: coordAheadValid,
	})
	require.NoError(t, err)
	ac.setStateAndNotify(false, nil, authclient.State{
		Receipt:    aheadReceipt,
		ValidUntil: coordAheadValid,
		Enforced:   true,
		Fetched:    true,
	})
	assert.False(t, a.HasExpiredAuthReceipt(), "fresh empty receipt must not read as expired when local clock is ahead of coordinator")

	// Local clock is 2 hours BEHIND coordinator: once coordinator time advances past ValidUntil,
	// offset adjustment detects expiry even though raw localNow < ValidUntil.
	coordBehindIssued := localNow + 7200
	coordBehindValid := coordBehindIssued + 60
	behindReceipt, err := anyauth.IssueReceipt(netKey, anyauth.ReceiptParams{
		Account:    acc.SignKey.GetPublic(),
		IssuedAt:   coordBehindIssued,
		ValidUntil: coordBehindValid,
	})
	require.NoError(t, err)
	ac.setStateAndNotify(false, nil, authclient.State{
		Receipt:    behindReceipt,
		ValidUntil: coordBehindValid,
		Enforced:   true,
		Fetched:    true,
	})
	assert.False(t, a.HasExpiredAuthReceipt())
	a.authClockOffsetSec.Add(61)
	assert.True(t, a.HasExpiredAuthReceipt(), "empty receipt past coordinator ValidUntil must read as expired even when local clock is behind")
}

func TestAuthObserver_ConcurrentSpaceRegisterAndCloseDuringEnqueue(t *testing.T) {
	ac := &fakeAuthClient{writable: false, state: authclient.State{Enforced: true, Fetched: true}}
	syncHandler := newSpaceSyncHandler()
	a := &App{
		auth:       ac,
		sync:       syncHandler,
		localOnly:  newLocalOnlySpaces(),
		syncStatus: syncstatus.NewService(),
	}
	a.startAuthObserver()
	t.Cleanup(a.StopAuthObserver)

	// Closed space unregistered before grant wake must never run SyncHeads, while surviving space must resume.
	closedSp := &fakeResumeSpace{id: "space-closed"}
	closedRt := publishSpace(syncHandler, closedSp)
	a.noteAuthSpaceLoaded(closedSp.id, authLoadSnap{authSeq: a.authChangeSeq.Load()}, closedSp)
	syncHandler.remove(closedRt)
	a.noteAuthSpaceClosed(closedSp.id, closedSp)

	survivingSp := &fakeResumeSpace{id: "space-surviving"}
	publishSpace(syncHandler, survivingSp)
	a.noteAuthSpaceLoaded(survivingSp.id, authLoadSnap{authSeq: a.authChangeSeq.Load()}, survivingSp)

	// Concurrent loads and unloads while grants toggle under -race.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range 40 {
			id := "dyn-" + time.Duration(i).String()
			sp := &fakeResumeSpace{id: id}
			snap := a.sampleAuthLoad(id)
			rt := publishSpace(syncHandler, sp)
			a.noteAuthSpaceLoaded(id, snap, sp)
			if i%2 == 0 {
				syncHandler.remove(rt)
				a.noteAuthSpaceClosed(id, sp)
			}
		}
	}()

	for i := range 20 {
		ac.setStateAndNotify(i%2 == 1, nil, authclient.State{Enforced: true, Fetched: true})
	}
	wg.Wait()
	ac.setStateAndNotify(false, nil, authclient.State{Enforced: true, Fetched: true})
	ac.setStateAndNotify(true, nil, authclient.State{Enforced: true, Fetched: true})
	require.Eventually(t, func() bool {
		return survivingSp.calls.Load() >= 1
	}, 2*time.Second, 10*time.Millisecond, "surviving space must run resume SyncHeads")
	assert.Zero(t, closedSp.calls.Load(), "closed space must never be resumed")

	// A space whose load started while gated (wasWritable == false) and finished after
	// a grant arrived (CanWrite == true) must be queued for resume immediately on load.
	midGrantSp := &fakeResumeSpace{
		id:      "space-loaded-mid-grant",
		entered: make(chan struct{}, 1),
	}
	publishSpace(syncHandler, midGrantSp)
	a.noteAuthSpaceLoaded(midGrantSp.id, authLoadSnap{authSeq: a.authChangeSeq.Load()}, midGrantSp)
	select {
	case <-midGrantSp.entered:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "space loaded across false->true grant transition must resume")
	}
}

func TestAuthObserver_LoadDipAndResumeFlapRequeueWritableRound(t *testing.T) {
	ac := &fakeAuthClient{writable: true, state: authclient.State{Enforced: true, Fetched: true}}
	syncHandler := newSpaceSyncHandler()
	a := &App{
		auth:       ac,
		sync:       syncHandler,
		localOnly:  newLocalOnlySpaces(),
		syncStatus: syncstatus.NewService(),
	}
	a.startAuthObserver()
	t.Cleanup(a.StopAuthObserver)

	// Space starts loading while writable (wasWritable == true), grant dips true -> false -> true
	// while cs.Init runs (before the publish), so wasWritable == true and cur == true at noteAuthSpaceLoaded,
	// yet authChangeSeq != loadAuthSeq proves cs.Init may have withheld changes and must queue resume.
	loadSnap := a.sampleAuthLoad("space-dip")
	require.True(t, loadSnap.wasWritable)
	ac.setStateAndNotify(false, nil, authclient.State{Enforced: true, Fetched: true})
	ac.setStateAndNotify(true, nil, authclient.State{Enforced: true, Fetched: true})

	dipSp := &fakeResumeSpace{
		id:      "space-dip",
		entered: make(chan struct{}, 2),
	}
	publishSpace(syncHandler, dipSp)
	a.noteAuthSpaceLoaded(dipSp.id, loadSnap, dipSp)
	select {
	case <-dipSp.entered:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "space whose load spanned a true->false->true grant dip must run resume SyncHeads")
	}
	require.Eventually(t, func() bool {
		a.authMu.Lock()
		defer a.authMu.Unlock()
		return a.authPrevSpaces[dipSp.id]
	}, 2*time.Second, 10*time.Millisecond)

	// WriteDenied does not increment authChangeSeq before authclient confirms via Observe.
	seqBeforeDenied := a.authChangeSeq.Load()
	a.WriteDenied("node-1", authproto.Permission_SyncWrite, dipSp.id)
	assert.Equal(t, seqBeforeDenied, a.authChangeSeq.Load(), "WriteDenied must wait for confirmed Observe change before bumping authChangeSeq")

	// trackingPushGate increments spaceWithheldSeq only when AllowPush returns false,
	// catching wall-clock expiry + fetch recovery even before Observe fires.
	var gateAllow atomic.Bool
	gateAllow.Store(true)
	gate := &trackingPushGate{
		inner:      stubPushGate{allow: func(string, string) bool { return gateAllow.Load() }},
		onWithheld: a.noteSpacePushWithheld,
	}
	withheldSnap := a.sampleAuthLoad("space-withheld-only")
	require.True(t, gate.AllowPush("node-1", "space-withheld-only"))
	assert.Equal(t, withheldSnap.withheldSeq, a.spaceWithheldSeq("space-withheld-only"))
	gateAllow.Store(false)
	require.False(t, gate.AllowPush("node-1", "space-withheld-only"))
	assert.Greater(t, a.spaceWithheldSeq("space-withheld-only"), withheldSnap.withheldSeq)
	gateAllow.Store(true)

	withheldSp := &fakeResumeSpace{
		id:      "space-withheld-only",
		entered: make(chan struct{}, 2),
	}
	publishSpace(syncHandler, withheldSp)
	a.noteAuthSpaceLoaded(withheldSp.id, withheldSnap, withheldSp)
	select {
	case <-withheldSp.entered:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "space that withheld a push during cs.Init must resume even before Observe bumps authChangeSeq")
	}

	// Grant flaps true -> false -> true while resume SyncHeads is in flight:
	// authPrevSpaces stays false while in flight, and finishAuthResumeRound re-queues
	// a fresh continuously-writable SyncHeads round before marking authPrevSpaces = true.
	ac.setStateAndNotify(false, nil, authclient.State{Enforced: true, Fetched: true})
	require.Eventually(t, func() bool {
		a.authMu.Lock()
		defer a.authMu.Unlock()
		return !a.authPrevSpaces[dipSp.id]
	}, 2*time.Second, 10*time.Millisecond)

	flapSp := &fakeResumeSpace{
		id:      "space-flap",
		entered: make(chan struct{}, 4),
		release: make(chan struct{}, 4),
	}
	publishSpace(syncHandler, flapSp)
	a.noteAuthSpaceLoaded(flapSp.id, a.sampleAuthLoad(flapSp.id), flapSp)

	ac.setStateAndNotify(true, nil, authclient.State{Enforced: true, Fetched: true})
	select {
	case <-flapSp.entered:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "initial resume SyncHeads did not start")
	}

	a.authMu.Lock()
	assert.False(t, a.authPrevSpaces[flapSp.id], "authPrevSpaces must stay false until SyncHeads completes continuously writable")
	a.authMu.Unlock()

	// Grant flaps true -> false -> true while round #1 is blocked inside SyncHeads.
	ac.setStateAndNotify(false, nil, authclient.State{Enforced: true, Fetched: true})
	ac.setStateAndNotify(true, nil, authclient.State{Enforced: true, Fetched: true})
	flapSp.release <- struct{}{}

	select {
	case <-flapSp.entered:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "SyncHeads spanning a grant flap must re-run a continuously writable round")
	}
	close(flapSp.release)

	require.Eventually(t, func() bool {
		a.authMu.Lock()
		defer a.authMu.Unlock()
		return flapSp.calls.Load() >= 2 && a.authPrevSpaces[flapSp.id]
	}, 2*time.Second, 10*time.Millisecond)

	// Batch drained and filtered out while !CanWrite keeps authPrevSpaces = false,
	// so a subsequent false -> true notification still queues resume.
	filterSp := &fakeResumeSpace{
		id:      "space-filter-drop",
		entered: make(chan struct{}, 2),
	}
	publishSpace(syncHandler, filterSp)
	ac.mu.Lock()
	ac.writable = false
	ac.mu.Unlock()
	a.authMu.Lock()
	a.authPrevSpaces[filterSp.id] = true
	a.authResumePending[filterSp.id] = filterSp
	a.authMu.Unlock()
	a.runPendingAuthResumes(context.Background())

	a.authMu.Lock()
	assert.False(t, a.authPrevSpaces[filterSp.id], "dropping a queued resume on !CanWrite must reset authPrevSpaces to false")
	a.authMu.Unlock()

	ac.setStateAndNotify(true, nil, authclient.State{Enforced: true, Fetched: true})
	select {
	case <-filterSp.entered:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "subsequent grant arrival after !CanWrite filter drop must resume")
	}

	// Evict + reload pointer identity: stale sp1 queued before reload as sp2 must neither run SyncHeads
	// nor clobber sp2's authPrevSpaces / authResumePending state.
	sp1 := &fakeResumeSpace{id: "space-reloaded"}
	sp2 := &fakeResumeSpace{id: "space-reloaded"}
	publishSpace(syncHandler, sp2)
	a.authMu.Lock()
	a.authPrevSpaces[sp2.id] = true
	a.authResumePending[sp2.id] = sp1
	a.authMu.Unlock()
	a.runPendingAuthResumes(context.Background())
	assert.Zero(t, sp1.calls.Load(), "stale evicted space instance must not run SyncHeads after reload")
	a.authMu.Lock()
	assert.True(t, a.authPrevSpaces[sp2.id], "stale space instance must not clobber reloaded space's authPrevSpaces")
	a.authMu.Unlock()
}

func TestTreeSyncer_OutOfOrderGatedRoundsAndAllowPushRegimeFilter(t *testing.T) {
	ctx := context.Background()
	var (
		allowPush atomic.Bool
		rounds    int
	)
	ts := newTreeSyncer("space-1", &scriptedRegistry{}, func(PeerRoundOutcome) {
		rounds++
	})
	ts.allowPush = func(string) bool { return allowPush.Load() }
	now := time.Unix(1_700_001_000, 0)
	ts.now = func() time.Time { return now }

	p := fakePeer{id: "node-1"}
	snapOf := func() PeerSyncSnapshot {
		stats := ts.Stats()
		require.Len(t, stats, 1)
		return stats[0]
	}

	// Base settled round 3 at t0.
	t0 := now
	require.NoError(t, ts.SyncGated(ctx, p, treesyncer.GatedRound{
		Number:   3,
		Withheld: []string{"w1"},
	}))
	s := snapOf()
	assert.Equal(t, uint64(3), s.Round)
	assert.True(t, s.ReadSettled)
	assert.True(t, s.LastComparedAt.Equal(t0))
	assert.Equal(t, 1, rounds)

	// Overlapping gated rounds: SyncUnchanged(5) finishes BEFORE SyncGated(4, OtherUnread: true).
	// Round 4 must be ignored and must not clear ReadSettled, LastComparedAt, or withheld count.
	now = t0.Add(5 * time.Second)
	require.NoError(t, ts.SyncUnchanged(ctx, p, 5))
	s = snapOf()
	assert.Equal(t, uint64(5), s.Round)
	assert.True(t, s.ReadSettled)
	assert.True(t, s.LastComparedAt.Equal(t0))
	assert.Equal(t, 1, s.Changed)
	assert.Equal(t, 2, rounds)

	now = t0.Add(6 * time.Second)
	require.NoError(t, ts.SyncGated(ctx, p, treesyncer.GatedRound{
		Number:      4,
		Withheld:    []string{"w1", "w2", "w3"},
		OtherUnread: true,
	}))
	s = snapOf()
	assert.Equal(t, uint64(5), s.Round, "stale SyncGated(4) must not overwrite SyncUnchanged(5)")
	assert.True(t, s.ReadSettled)
	assert.True(t, s.LastComparedAt.Equal(t0))
	assert.Equal(t, 1, s.Changed)
	assert.Equal(t, 2, rounds, "dropped out-of-order round must not fire onRound")

	// Overlapping compared rounds: SyncGated(7, OtherUnread: false) finishes BEFORE SyncGated(6, OtherUnread: true).
	t7 := t0.Add(7 * time.Second)
	now = t7
	require.NoError(t, ts.SyncGated(ctx, p, treesyncer.GatedRound{
		Number:   7,
		Withheld: []string{"w1"},
	}))
	now = t0.Add(8 * time.Second)
	require.NoError(t, ts.SyncGated(ctx, p, treesyncer.GatedRound{
		Number:      6,
		OtherUnread: true,
	}))
	s = snapOf()
	assert.Equal(t, uint64(7), s.Round, "stale SyncGated(6) must not overwrite SyncGated(7)")
	assert.True(t, s.ReadSettled)
	assert.True(t, s.LastComparedAt.Equal(t7))
	assert.Equal(t, 3, rounds)

	// Grant arrives (allowPush == true): a pre-grant in-flight SyncGated finishing late is dropped,
	// while writable SyncAll records with Round == 0.
	allowPush.Store(true)
	now = t0.Add(9 * time.Second)
	require.NoError(t, ts.SyncGated(ctx, p, treesyncer.GatedRound{
		Number:      8,
		OtherUnread: true,
	}))
	s = snapOf()
	assert.Equal(t, uint64(7), s.Round, "pre-grant SyncGated finishing after allowPush=true must be dropped")
	assert.True(t, s.ReadSettled)
	assert.Equal(t, 3, rounds)

	t10 := t0.Add(10 * time.Second)
	now = t10
	require.NoError(t, ts.SyncAll(ctx, p, nil, nil))
	s = snapOf()
	assert.Zero(t, s.Round)
	assert.True(t, s.ReadSettled)
	assert.True(t, s.LastComparedAt.Equal(t10))
	assert.Equal(t, 4, rounds)

	// Grant revoked / node denial (allowPush == false):
	// 1. Even before any post-revocation SyncGated runs, Stats() hides the pre-revocation SyncAll settlement.
	// 2. A post-revocation SyncUnchanged(8) does not copy LastComparedAt (t10) from the
	//    pre-revocation !prev.Gated SyncAll snapshot onto a Gated: true snapshot.
	// 3. A stale SyncGated(6) from before the writable window is still rejected by gatedMaxRound (8),
	//    even though SyncAll recorded Round == 0.
	allowPush.Store(false)
	s = snapOf()
	assert.False(t, s.ReadSettled, "pre-revocation SyncAll snapshot must not read as settled once allowPush=false")
	assert.True(t, s.LastComparedAt.IsZero())

	now = t0.Add(11 * time.Second)
	require.NoError(t, ts.SyncUnchanged(ctx, p, 8))
	s = snapOf()
	assert.True(t, s.Gated)
	assert.Equal(t, uint64(8), s.Round)
	assert.True(t, s.LastComparedAt.IsZero(), "SyncUnchanged must not inherit LastComparedAt from pre-revocation SyncAll")
	assert.Equal(t, 5, rounds)

	now = t0.Add(11*time.Second + 500*time.Millisecond)
	require.NoError(t, ts.SyncGated(ctx, p, treesyncer.GatedRound{
		Number:   6,
		Withheld: []string{"w1"},
	}))
	assert.Equal(t, 5, rounds, "SyncGated(6) older than gatedMaxRound(8) across gated->writable->gated must be dropped")

	now = t0.Add(12 * time.Second)
	require.NoError(t, ts.SyncGated(ctx, p, treesyncer.GatedRound{
		Number:      9,
		Withheld:    []string{"w1"},
		OtherUnread: true,
	}))
	s = snapOf()
	assert.Equal(t, uint64(9), s.Round)
	assert.False(t, s.ReadSettled)
	assert.True(t, s.LastComparedAt.IsZero())
	assert.Equal(t, 6, rounds)

	now = t0.Add(13 * time.Second)
	require.NoError(t, ts.SyncAll(ctx, p, nil, nil))
	s = snapOf()
	assert.Equal(t, uint64(9), s.Round, "pre-revocation SyncAll finishing after allowPush=false must be dropped")
	assert.False(t, s.ReadSettled)
	assert.Equal(t, 6, rounds, "dropped pre-revocation SyncAll must not fire onRound")

	// SyncGated starting at tStart < since and finishing at tFinish >= since stamps
	// LastComparedAt = tStart (StartedAt), not tFinish, so ReadConvergedSince(since) stays false.
	tStart := t0.Add(20 * time.Second)
	tSince := t0.Add(21 * time.Second)
	tFinish := t0.Add(22 * time.Second)
	var nowCalls int
	ts.now = func() time.Time {
		nowCalls++
		if nowCalls == 1 {
			return tStart
		}
		return tFinish
	}
	require.NoError(t, ts.SyncGated(ctx, p, treesyncer.GatedRound{Number: 10}))
	s = snapOf()
	assert.True(t, s.LastSyncAt.Equal(tFinish))
	assert.True(t, s.LastComparedAt.Equal(tStart), "LastComparedAt must anchor to round StartedAt, not completion time")

	pl := &fakePool{peers: map[string]peer.Peer{"node-1": p}}
	innerApp := new(app.App)
	innerApp.Register(pl)
	svc := syncstatus.NewService()
	svc.SetCanWriteFn(func(string) bool { return false })
	svc.SetPeerCountsFn(func(string) (int, int, int) { return 1, 0, 0 })
	appForConv := &App{
		a:          innerApp,
		auth:       &fakeAuthClient{writable: false},
		nodeConf:   &fakeNodeConf{nodeIds: []string{"node-1"}},
		syncStatus: svc,
		syncers:    map[string]*treeSyncerAdapter{"space-1": ts},
		parked:     map[string]*parkedSet{"space-1": ts.parked},
		localOnly:  newLocalOnlySpaces(),
	}
	assert.True(t, appForConv.ReadConvergedSince("space-1", tStart))
	assert.False(t, appForConv.ReadConvergedSince("space-1", tSince), "round started before since must not satisfy ReadConvergedSince")

	// BulkSyncedFromPeerSince preserves local edits recorded at or after roundStartedAt.
	tracker := svc.For("space-1")
	tracker.HeadsChange("before-round", []string{"h1"})
	time.Sleep(2 * time.Millisecond)
	roundBegan := time.Now()
	tracker.HeadsChange("at-or-after-round", []string{"h2"})
	tracker.BulkSyncedFromPeerSince("node-1", roundBegan)
	assert.Equal(t, space.SyncStateSynced, tracker.Object("before-round").State)
	assert.Equal(t, space.SyncStateSyncing, tracker.Object("at-or-after-round").State, "edit made at or after roundStartedAt must stay Syncing")
}
