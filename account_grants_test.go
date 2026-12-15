package anysyncsdk

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/app/ldiff"
	anyauth "github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/auth/authproto"
	"github.com/anyproto/any-sync/commonspace/headsync"
	"github.com/anyproto/any-sync/commonspace/object/accountdata"
	"github.com/anyproto/any-sync/commonspace/object/acl/list"
	"github.com/anyproto/any-sync/commonspace/object/acl/list/listtest"
	"github.com/anyproto/any-sync/commonspace/object/acl/recordverifier"
	"github.com/anyproto/any-sync/commonspace/object/keyvalue"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/consensus/consensusproto"
	"github.com/anyproto/any-sync/coordinator/coordinatorclient"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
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
	"github.com/anyproto/any-sync-sdk/handler"
	"github.com/anyproto/any-sync-sdk/internal/anysyncx"
	"github.com/anyproto/any-sync-sdk/space"
)

type grantsSeedProvider struct {
	account ed25519.PrivateKey
	device  ed25519.PrivateKey
	pubKey  crypto.PubKey
}

func (p *grantsSeedProvider) AccountKey(context.Context) ([]byte, error) { return p.account, nil }
func (p *grantsSeedProvider) DeviceKey(context.Context) ([]byte, error)  { return p.device, nil }

type grantsTestCoord struct {
	coordinatorclient.CoordinatorClient

	mu       sync.Mutex
	resp     *coordinatorproto.GetSyncReceiptResponse
	err      error
	fetches  int
	shareErr error
}

func (c *grantsTestCoord) GetSyncReceipt(context.Context) (*coordinatorproto.GetSyncReceiptResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.fetches++
	if c.err != nil {
		return nil, c.err
	}
	if c.resp == nil {
		return &coordinatorproto.GetSyncReceiptResponse{}, nil
	}
	return c.resp, nil
}

func (c *grantsTestCoord) SpaceMakeShareable(context.Context, string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.shareErr != nil {
		return c.shareErr
	}
	return nil
}

func (c *grantsTestCoord) setReceipt(resp *coordinatorproto.GetSyncReceiptResponse, err error) {
	c.mu.Lock()
	c.resp = resp
	c.err = err
	c.mu.Unlock()
}

func (c *grantsTestCoord) fetchCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.fetches
}

type grantsLiveNodeConfig struct {
	nodeConf nodeconf.Configuration
	auth     anyauth.Config
}

func (c *grantsLiveNodeConfig) Init(*app.App) error                 { return nil }
func (c *grantsLiveNodeConfig) Name() string                        { return "config" }
func (c *grantsLiveNodeConfig) GetNodeConf() nodeconf.Configuration { return c.nodeConf }
func (c *grantsLiveNodeConfig) GetAuth() anyauth.Config             { return c.auth }

func (c *grantsLiveNodeConfig) GetDrpc() rpc.Config {
	return rpc.Config{Stream: rpc.StreamConfig{MaxMsgSizeMb: 1}}
}

func (c *grantsLiveNodeConfig) GetYamux() yamux.Config {
	return yamux.Config{WriteTimeoutSec: 10, DialTimeoutSec: 10}
}

type grantsLiveConfSource struct{}

func (grantsLiveConfSource) Init(*app.App) error { return nil }
func (grantsLiveConfSource) Name() string        { return nodeconf.CNameSource }

func (grantsLiveConfSource) GetLast(context.Context, string) (nodeconf.Configuration, error) {
	return nodeconf.Configuration{}, nodeconf.ErrConfigurationNotFound
}

func (grantsLiveConfSource) IsNetworkNeedsUpdate(context.Context) (bool, error) {
	return false, nil
}

type grantsLiveConfStore struct{}

func (grantsLiveConfStore) Init(*app.App) error { return nil }
func (grantsLiveConfStore) Name() string        { return nodeconf.CNameStore }

func (grantsLiveConfStore) GetLast(context.Context, string) (nodeconf.Configuration, error) {
	return nodeconf.Configuration{}, nodeconf.ErrConfigurationNotFound
}

func (grantsLiveConfStore) SaveLast(context.Context, nodeconf.Configuration) error {
	return nil
}

type grantsLiveNode struct {
	coordinatorproto.DRPCCoordinatorUnimplementedServer

	auth       anyauth.AuthService
	netKey     crypto.PrivKey
	nodeConf   string
	mu         sync.Mutex
	receipt    *coordinatorproto.GetSyncReceiptResponse
	spaces     map[string]*spacesyncproto.SpacePayload
	aclRecords map[string][]*consensusproto.RawRecordWithId
}

func (n *grantsLiveNode) Name() string { return "test.grantsLiveNode" }

func (n *grantsLiveNode) Init(a *app.App) error {
	n.auth = a.MustComponent(anyauth.CName).(anyauth.AuthService)
	srv := a.MustComponent(rpcserver.CName).(rpcserver.DRPCServer)
	if err := coordinatorproto.DRPCRegisterCoordinator(srv, n); err != nil {
		return err
	}
	return spacesyncproto.DRPCRegisterSpaceSync(srv, &grantsLiveSyncServer{node: n})
}

func (n *grantsLiveNode) setReceipt(resp *coordinatorproto.GetSyncReceiptResponse) {
	n.mu.Lock()
	n.receipt = resp
	n.mu.Unlock()
}

func (n *grantsLiveNode) aclRecordCount(spaceId string) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.aclRecords[spaceId])
}

func (n *grantsLiveNode) acceptRecord(rec *consensusproto.RawRecord) (*consensusproto.RawRecordWithId, error) {
	identity, err := n.netKey.GetPublic().Marshall()
	if err != nil {
		return nil, err
	}
	rec.AcceptorIdentity = identity
	rec.AcceptorSignature, err = n.netKey.Sign(rec.Payload)
	if err != nil {
		return nil, err
	}
	return listtest.WrapAclRecord(rec), nil
}

func (n *grantsLiveNode) GetSyncReceipt(context.Context, *coordinatorproto.GetSyncReceiptRequest) (*coordinatorproto.GetSyncReceiptResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.receipt == nil {
		return &coordinatorproto.GetSyncReceiptResponse{Enforced: true, RetryAfter: 60}, nil
	}
	return n.receipt, nil
}

func (n *grantsLiveNode) NetworkConfiguration(context.Context, *coordinatorproto.NetworkConfigurationRequest) (*coordinatorproto.NetworkConfigurationResponse, error) {
	return &coordinatorproto.NetworkConfigurationResponse{ConfigurationId: "conf1"}, nil
}

func (n *grantsLiveNode) NotifySubscribe(_ *coordinatorproto.NotifySubscribeRequest, stream coordinatorproto.DRPCCoordinator_NotifySubscribeStream) error {
	<-stream.Context().Done()
	return stream.Context().Err()
}

func (n *grantsLiveNode) InboxFetch(context.Context, *coordinatorproto.InboxFetchRequest) (*coordinatorproto.InboxFetchResponse, error) {
	return &coordinatorproto.InboxFetchResponse{}, nil
}

func (n *grantsLiveNode) DeletionLog(context.Context, *coordinatorproto.DeletionLogRequest) (*coordinatorproto.DeletionLogResponse, error) {
	return &coordinatorproto.DeletionLogResponse{}, nil
}

func (n *grantsLiveNode) SpaceSign(context.Context, *coordinatorproto.SpaceSignRequest) (*coordinatorproto.SpaceSignResponse, error) {
	return &coordinatorproto.SpaceSignResponse{Receipt: &coordinatorproto.SpaceReceiptWithSignature{}}, nil
}

func (n *grantsLiveNode) SpaceMakeShareable(ctx context.Context, req *coordinatorproto.SpaceMakeShareableRequest) (*coordinatorproto.SpaceMakeShareableResponse, error) {
	if !n.auth.IsAllow(ctx, anyauth.Action{SpaceId: req.GetSpaceId(), Op: "SpaceMakeShareable", Perm: authproto.Permission_SyncWrite}) {
		return nil, anyauth.ErrGrantRequired
	}
	return &coordinatorproto.SpaceMakeShareableResponse{}, nil
}

type grantsLiveSyncServer struct {
	spacesyncproto.DRPCSpaceSyncUnimplementedServer
	node *grantsLiveNode
}

func (s *grantsLiveSyncServer) SpacePush(ctx context.Context, req *spacesyncproto.SpacePushRequest) (*spacesyncproto.SpacePushResponse, error) {
	n := s.node
	spaceId := req.GetPayload().GetSpaceHeader().GetId()
	if !n.auth.IsAllow(ctx, anyauth.Action{SpaceId: spaceId, Op: "SpacePush", Perm: authproto.Permission_SyncWrite}) {
		return nil, anyauth.ErrGrantRequired
	}
	n.mu.Lock()
	n.spaces[spaceId] = req.GetPayload()
	if len(n.aclRecords[spaceId]) == 0 && req.GetPayload().GetAclPayloadId() != "" {
		n.aclRecords[spaceId] = []*consensusproto.RawRecordWithId{{
			Id:      req.GetPayload().GetAclPayloadId(),
			Payload: req.GetPayload().GetAclPayload(),
		}}
	}
	n.mu.Unlock()
	return &spacesyncproto.SpacePushResponse{}, nil
}

func (s *grantsLiveSyncServer) SpacePull(_ context.Context, req *spacesyncproto.SpacePullRequest) (*spacesyncproto.SpacePullResponse, error) {
	n := s.node
	n.mu.Lock()
	payload := n.spaces[req.GetId()]
	n.mu.Unlock()
	if payload == nil {
		return nil, spacesyncproto.ErrSpaceMissing
	}
	return &spacesyncproto.SpacePullResponse{Payload: payload}, nil
}

func (s *grantsLiveSyncServer) ObjectSyncStream(stream spacesyncproto.DRPCSpaceSync_ObjectSyncStreamStream) error {
	for {
		if _, err := stream.Recv(); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}

func (s *grantsLiveSyncServer) HeadSync(ctx context.Context, req *spacesyncproto.HeadSyncRequest) (*spacesyncproto.HeadSyncResponse, error) {
	n := s.node
	n.mu.Lock()
	payload := n.spaces[req.GetSpaceId()]
	recs := n.aclRecords[req.GetSpaceId()]
	n.mu.Unlock()
	if payload == nil {
		return nil, spacesyncproto.ErrSpaceMissing
	}
	d := ldiff.New(32, 256)
	if payload.GetSpaceSettingsPayloadId() != "" {
		d.Set(ldiff.Element{
			Id:   payload.GetSpaceSettingsPayloadId(),
			Head: payload.GetSpaceSettingsPayloadId(),
		})
	}
	if len(recs) > 0 {
		d.Set(ldiff.Element{
			Id:   recs[0].Id,
			Head: recs[len(recs)-1].Id,
		})
	}
	return headsync.HandleRangeRequest(ctx, d, req)
}

func (s *grantsLiveSyncServer) StoreDiff(ctx context.Context, req *spacesyncproto.StoreDiffRequest) (*spacesyncproto.StoreDiffResponse, error) {
	return keyvalue.HandleRangeRequest(ctx, ldiff.New(32, 256), req)
}

func (s *grantsLiveSyncServer) StoreElements(stream spacesyncproto.DRPCSpaceSync_StoreElementsStream) error {
	for {
		if _, err := stream.Recv(); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}

func (s *grantsLiveSyncServer) AclAddRecord(ctx context.Context, req *spacesyncproto.AclAddRecordRequest) (*spacesyncproto.AclAddRecordResponse, error) {
	n := s.node
	if !n.auth.IsAllow(ctx, anyauth.Action{SpaceId: req.GetSpaceId(), Op: "AclAddRecord", Perm: authproto.Permission_SyncWrite}) {
		return nil, anyauth.ErrGrantRequired
	}
	var rawRec consensusproto.RawRecord
	if err := rawRec.UnmarshalVT(req.GetPayload()); err != nil {
		return nil, err
	}
	accepted, err := n.acceptRecord(&rawRec)
	if err != nil {
		return nil, err
	}
	n.mu.Lock()
	n.aclRecords[req.GetSpaceId()] = append(n.aclRecords[req.GetSpaceId()], accepted)
	n.mu.Unlock()
	return &spacesyncproto.AclAddRecordResponse{
		RecordId: accepted.Id,
		Payload:  accepted.Payload,
	}, nil
}

func (s *grantsLiveSyncServer) AclGetRecords(_ context.Context, req *spacesyncproto.AclGetRecordsRequest) (*spacesyncproto.AclGetRecordsResponse, error) {
	n := s.node
	n.mu.Lock()
	recs := slices.Clone(n.aclRecords[req.GetSpaceId()])
	n.mu.Unlock()
	start := 0
	if head := req.GetAclHead(); head != "" {
		idx := slices.IndexFunc(recs, func(r *consensusproto.RawRecordWithId) bool {
			return r.Id == head
		})
		if idx < 0 {
			start = len(recs)
		} else {
			start = idx + 1
		}
	}
	out := make([][]byte, 0, len(recs)-start)
	for _, r := range recs[start:] {
		raw, err := r.MarshalVT()
		if err != nil {
			return nil, err
		}
		out = append(out, raw)
	}
	return &spacesyncproto.AclGetRecordsResponse{Records: out}, nil
}

func newGrantsSeedProvider(t *testing.T) *grantsSeedProvider {
	t.Helper()
	_, accPriv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	_, devPriv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	signKey, err := crypto.NewSigningEd25519PrivKeyFromBytes(accPriv)
	require.NoError(t, err)
	return &grantsSeedProvider{
		account: accPriv,
		device:  devPriv,
		pubKey:  signKey.GetPublic(),
	}
}

func startGrantsLiveNode(t *testing.T) *grantsLiveNode {
	t.Helper()
	netKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	peerKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	_, fileNetPub, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)

	keys := accountdata.New(peerKey, netKey)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := "yamux://" + lis.Addr().String()

	nc := nodeconf.Configuration{
		Id:           "conf1",
		NetworkId:    netKey.GetPublic().Network(),
		CreationTime: time.Now(),
		Nodes: []nodeconf.Node{{
			PeerId:    keys.PeerId,
			Addresses: []string{addr},
			Types: []nodeconf.NodeType{
				nodeconf.NodeTypeCoordinator,
				nodeconf.NodeTypeTree,
				nodeconf.NodeTypeConsensus,
				nodeconf.NodeTypeFileV2,
			},
		}},
	}
	node := &grantsLiveNode{
		netKey:     netKey,
		spaces:     map[string]*spacesyncproto.SpacePayload{},
		aclRecords: map[string][]*consensusproto.RawRecordWithId{},
		receipt:    &coordinatorproto.GetSyncReceiptResponse{Enforced: true, RetryAfter: 60},
	}
	y := yamux.New()
	a := new(app.App)
	a.Register(&grantsLiveNodeConfig{nodeConf: nc, auth: anyauth.Config{Enforced: true}}).
		Register(accounttest.NewWithAcc(keys)).
		Register(grantsLiveConfSource{}).
		Register(grantsLiveConfStore{}).
		Register(nodeconf.New()).
		Register(secureservice.New()).
		Register(rpcserver.New()).
		Register(pool.New()).
		Register(peerservice.New()).
		Register(anyauth.New()).
		Register(node).
		Register(y)
	require.NoError(t, a.Start(context.Background()))
	y.AddListener(lis)
	t.Cleanup(func() {
		_ = a.Close(context.Background())
	})

	node.nodeConf = fmt.Sprintf(`id: conf1
networkId: %s
fileNetworkId: %s
nodes:
  - peerId: %s
    addresses: [%q]
    types: [coordinator, tree, consensus, fileV2]
`, netKey.GetPublic().Network(), fileNetPub.Network(), keys.PeerId, addr)
	return node
}

func grantsTestConfig(t *testing.T, dataDir string, netKey crypto.PrivKey) config.Config {
	t.Helper()
	_, coordPub, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	_, treePub, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	_, filePub, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	_, fileNetPub, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)

	rawYAML := fmt.Sprintf(`
id: 6a480c92689ecd56b48b4fe2
networkId: %s
fileNetworkId: %s
nodes:
  - peerId: %s
    addresses: ["127.0.0.1:1"]
    types: ["coordinator"]
  - peerId: %s
    addresses: ["127.0.0.1:2"]
    types: ["tree"]
  - peerId: %s
    addresses: ["127.0.0.1:3"]
    types: ["fileV2"]
`, netKey.GetPublic().Network(), fileNetPub.Network(), coordPub.PeerId(), treePub.PeerId(), filePub.PeerId())

	p2pOff := false
	return config.Config{
		Storage: config.Storage{DataDir: dataDir, Topology: config.StorageShared},
		Network: config.Network{NodeConfYAML: []byte(rawYAML)},
		P2P:     config.P2P{Enabled: &p2pOff},
		Types: []handler.Type{{
			Id:   "grants-note",
			Name: "GrantsNote",
			Datasets: []handler.Dataset{{
				Name:        "notes",
				DataVersion: "v1",
				Handler:     handler.DefaultHandler{},
			}},
		}},
	}
}

func TestAccountGrants_LifecycleParkingResumeAndPersistence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	netKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	acc1 := newGrantsSeedProvider(t)
	dataDir := t.TempDir()

	coord := &grantsTestCoord{
		resp: &coordinatorproto.GetSyncReceiptResponse{
			Enforced:   true,
			RetryAfter: 60,
		},
	}
	t.Cleanup(anysyncx.WrapComponentsForTest(func(c app.Component) app.Component {
		if real, ok := c.(coordinatorclient.CoordinatorClient); ok {
			coord.CoordinatorClient = real
			return coord
		}
		return c
	}))

	sdk, err := Open(ctx, grantsTestConfig(t, dataDir, netKey), acc1)
	require.NoError(t, err)
	closed := false
	t.Cleanup(func() {
		if !closed {
			_ = sdk.Close()
		}
	})

	require.Eventually(t, func() bool {
		st := sdk.Account().Grants()
		return st.Fetched && st.Enforced && st.PlanRequired
	}, 5*time.Second, 20*time.Millisecond)

	st := sdk.Account().Grants()
	assert.True(t, st.Enforced)
	assert.True(t, st.PlanRequired)
	assert.False(t, st.SyncWrite)
	assert.False(t, st.FileWrite)
	assert.True(t, st.Fetched)
	assert.True(t, st.ValidUntil.IsZero())
	assert.Equal(t, "sync_write", space.GrantPermSyncWrite.String())
	assert.Equal(t, "file_write", space.GrantPermFileWrite.String())
	assert.Equal(t, "unknown", space.GrantPerm(99).String())
	assert.False(t, sdk.Account().CanWrite(space.GrantPermSyncWrite, ""))
	assert.False(t, sdk.Account().CanWrite(space.GrantPermFileWrite, ""))
	assert.False(t, sdk.Account().CanWrite(space.GrantPerm(99), ""))

	// Subscribe to grant updates before issuing a receipt.
	var (
		subMu  sync.Mutex
		events []space.GrantState
	)
	unsub := sdk.Account().SubscribeGrants(func(ev space.GrantState) {
		subMu.Lock()
		events = append(events, ev)
		subMu.Unlock()
	})
	defer unsub()

	// Local space + object + child space + file attach all work locally without a grant.
	org, err := sdk.Spaces().Create(ctx, space.CreateRequest{
		Name:      "Org Without Plan",
		SpaceType: space.SpaceTypeOrganization,
	})
	require.NoError(t, err)

	objId, err := org.Objects().Create(ctx, space.CreateObjectOpts{Type: "grants-note"})
	require.NoError(t, err)

	blob := bytes.Repeat([]byte("plan-parked-file-content-"), 300) // > InlineMaxSize
	fileInfo, err := org.Files().Attach(ctx, objId, bytes.NewReader(blob), space.AttachOpts{
		Name: "report.bin",
		Mime: "application/octet-stream",
	})
	require.NoError(t, err)
	assert.False(t, fileInfo.Inline)
	assert.False(t, fileInfo.Durable)

	// File backup parks in FileStatePlanRequired with 0 attempts and counts in Stats.PlanRequired.
	require.Eventually(t, func() bool {
		fst, sErr := org.Files().Status(ctx, fileInfo.FileId)
		return sErr == nil && fst.State == space.FileStatePlanRequired && fst.Attempts == 0
	}, 5*time.Second, 20*time.Millisecond)

	stats, err := org.Files().Stats(ctx)
	require.NoError(t, err)
	assert.Equal(t, space.FileStats{Total: 1, PlanRequired: 1}, stats)

	// Child space creation succeeds locally without writing a coordinator Refusal row;
	// RetryPush and ACL writes return space.ErrPlanRequired.
	child, err := sdk.Spaces().CreateChild(ctx, space.CreateChildRequest{
		ParentSpaceId: org.Id(),
		Name:          "Child Without Plan",
	})
	require.NoError(t, err)

	childInfo := child.Info()
	assert.Equal(t, space.RefusalNone, childInfo.Refusal)

	fetchesBefore := coord.fetchCount()
	_ = org.SyncHeads(ctx)
	err = sdk.Spaces().RetryPush(ctx, child.Id())
	require.ErrorIs(t, err, space.ErrPlanRequired)
	require.NoError(t, org.Files().Retry(ctx, fileInfo.FileId))
	assert.Equal(t, fetchesBefore, coord.fetchCount(), "SyncHeads, RetryPush, and Files.Retry must not bypass retryAfter")

	_, err = org.ACL().CreateInvite(ctx)
	require.ErrorIs(t, err, space.ErrPlanRequired)

	_, otherPub, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	err = org.ACL().AddAccounts(ctx, []space.MemberAdd{{
		Identity:   otherPub.Account(),
		Permission: space.PermissionWriter,
	}})
	require.ErrorIs(t, err, space.ErrPlanRequired)

	// Issue a per-space grant first and verify per-space CanWrite isolation.
	nowUnix := uint64(time.Now().Unix())
	validUntil := nowUnix + 3600
	perSpaceRaw, err := anyauth.IssueReceipt(netKey, anyauth.ReceiptParams{
		Account:    acc1.pubKey,
		IssuedAt:   nowUnix,
		ValidUntil: validUntil,
		Grants: []*authproto.Grant{{
			Perms:      []authproto.Permission{authproto.Permission_SyncWrite},
			ValidUntil: validUntil,
			Scope: &authproto.Grant_Spaces{
				Spaces: &authproto.SpaceList{SpaceIds: []string{org.Id()}},
			},
		}},
	})
	require.NoError(t, err)
	coord.setReceipt(&coordinatorproto.GetSyncReceiptResponse{
		Receipt:  perSpaceRaw,
		Enforced: true,
	}, nil)
	sdk.Account().RefreshGrants()

	require.Eventually(t, func() bool {
		return sdk.Account().CanWrite(space.GrantPermSyncWrite, org.Id())
	}, 5*time.Second, 20*time.Millisecond)
	assert.False(t, sdk.Account().CanWrite(space.GrantPermSyncWrite, child.Id()))
	assert.False(t, sdk.Account().CanWrite(space.GrantPermSyncWrite, ""))
	assert.True(t, sdk.Account().Grants().PlanRequired, "account-wide sync writes still require a plan")

	// Issue a full account-wide sync + file grant and trigger ExpectGrants.
	fullValidUntil := nowUnix + 7200
	fullRaw, err := anyauth.IssueReceipt(netKey, anyauth.ReceiptParams{
		Account:    acc1.pubKey,
		IssuedAt:   nowUnix,
		ValidUntil: fullValidUntil,
		Grants: []*authproto.Grant{{
			Perms: []authproto.Permission{
				authproto.Permission_SyncWrite,
				authproto.Permission_FileWrite,
			},
			ValidUntil: fullValidUntil,
			Scope:      &authproto.Grant_AllSpaces{AllSpaces: true},
		}},
	})
	require.NoError(t, err)
	coord.setReceipt(&coordinatorproto.GetSyncReceiptResponse{
		Receipt:  fullRaw,
		Enforced: true,
	}, nil)
	sdk.Account().ExpectGrants()

	require.Eventually(t, func() bool {
		subMu.Lock()
		defer subMu.Unlock()
		return len(events) > 0 && !events[len(events)-1].PlanRequired &&
			events[len(events)-1].SyncWrite && events[len(events)-1].FileWrite
	}, 5*time.Second, 20*time.Millisecond)

	granted := sdk.Account().Grants()
	assert.True(t, granted.Enforced)
	assert.False(t, granted.PlanRequired)
	assert.True(t, granted.SyncWrite)
	assert.True(t, granted.FileWrite)
	assert.True(t, granted.Fetched)
	assert.Equal(t, time.Unix(int64(fullValidUntil), 0).UTC(), granted.ValidUntil)
	assert.True(t, sdk.Account().CanWrite(space.GrantPermSyncWrite, ""))
	assert.True(t, sdk.Account().CanWrite(space.GrantPermFileWrite, org.Id()))

	// Parked durable job wakes automatically and clears PlanRequired.
	require.Eventually(t, func() bool {
		fst, sErr := org.Files().Status(ctx, fileInfo.FileId)
		return sErr == nil && fst.State != space.FileStatePlanRequired
	}, 5*time.Second, 20*time.Millisecond)

	// Close and re-open while coordinator fails: persisted device-local receipt restores grants immediately.
	closed = true
	require.NoError(t, sdk.Close())

	coord.setReceipt(nil, errors.New("coordinator offline"))
	sdk2, err := Open(ctx, grantsTestConfig(t, dataDir, netKey), acc1)
	require.NoError(t, err)
	restored := sdk2.Account().Grants()
	assert.True(t, restored.Enforced)
	assert.False(t, restored.PlanRequired)
	assert.True(t, restored.SyncWrite)
	assert.True(t, restored.FileWrite)
	assert.Equal(t, time.Unix(int64(fullValidUntil), 0).UTC(), restored.ValidUntil)
	require.NoError(t, sdk2.Close())

	// Account switch on the SAME dataDir while coordinator is still offline:
	// acc2 must not inherit acc1's saved receipt from <dataDir>/anysync/receipts.
	acc2 := newGrantsSeedProvider(t)
	sdk3, err := Open(ctx, grantsTestConfig(t, dataDir, netKey), acc2)
	require.NoError(t, err)
	defer func() { _ = sdk3.Close() }()
	unfetchedAcc2 := sdk3.Account().Grants()
	assert.False(t, unfetchedAcc2.Enforced)
	assert.False(t, unfetchedAcc2.PlanRequired)
	assert.True(t, unfetchedAcc2.ValidUntil.IsZero(), "acc2 on same dataDir must not load acc1's receipt")

	// When coordinator enforces grants with an empty receipt, acc2 transitions to PlanRequired.
	coord.setReceipt(&coordinatorproto.GetSyncReceiptResponse{
		Enforced:   true,
		RetryAfter: 60,
	}, nil)
	sdk3.Account().RefreshGrants()
	require.Eventually(t, func() bool {
		g := sdk3.Account().Grants()
		return g.Fetched && g.Enforced && g.PlanRequired && !g.SyncWrite && !g.FileWrite
	}, 5*time.Second, 20*time.Millisecond)

	// Reader and guest-key spaces do not need a write plan, so their sync-status rollup reports Synced rather than PlanRequired.
	readerSpace, err := sdk3.Spaces().Create(ctx, space.CreateRequest{Name: "Reader Space"})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return readerSpace.Info().OwnRole == space.PermissionOwner
	}, 3*time.Second, 10*time.Millisecond)
	_, err = sdk3.tsp.SetOwnRole(ctx, readerSpace.Id(), space.PermissionReader)
	require.NoError(t, err)

	writableSpace, err := sdk3.Spaces().Create(ctx, space.CreateRequest{Name: "Owned Space"})
	require.NoError(t, err)

	sdk3.app.PeerStore().UpdateLocalPeer("lan-peer-1", []string{readerSpace.Id(), writableSpace.Id()})
	sdk3.app.SyncStatus().SetPeerCountsFn(func(string) (int, int, int) { return 0, 1, 0 })
	sdk3.app.SyncStatus().For(readerSpace.Id()).BulkSyncedFromPeer("lan-peer-1")
	assert.Equal(t, space.SyncStateSynced, sdk3.app.SyncStatus().Status(readerSpace.Id()).State)

	sdk3.app.SyncStatus().For(writableSpace.Id()).BulkSyncedFromPeer("lan-peer-1")
	assert.Equal(t, space.SyncStatePlanRequired, sdk3.app.SyncStatus().Status(writableSpace.Id()).State)
}

func TestAccountGrants_SubscribeCallbackCanCloseSDK(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	netKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	acc := newGrantsSeedProvider(t)

	coord := &grantsTestCoord{
		resp: &coordinatorproto.GetSyncReceiptResponse{
			Enforced:   true,
			RetryAfter: 60,
		},
	}
	t.Cleanup(anysyncx.WrapComponentsForTest(func(c app.Component) app.Component {
		if real, ok := c.(coordinatorclient.CoordinatorClient); ok {
			coord.CoordinatorClient = real
			return coord
		}
		return c
	}))

	sdk, err := Open(ctx, grantsTestConfig(t, t.TempDir(), netKey), acc)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return sdk.Account().Grants().Fetched }, 5*time.Second, 20*time.Millisecond)

	closedCh := make(chan error, 1)
	var once sync.Once
	sdk.Account().SubscribeGrants(func(space.GrantState) {
		once.Do(func() {
			closedCh <- sdk.Close()
		})
	})

	nowUnix := uint64(time.Now().Unix())
	raw, err := anyauth.IssueReceipt(netKey, anyauth.ReceiptParams{
		Account:    acc.pubKey,
		IssuedAt:   nowUnix,
		ValidUntil: nowUnix + 3600,
		Grants: []*authproto.Grant{{
			Perms:      []authproto.Permission{authproto.Permission_SyncWrite},
			ValidUntil: nowUnix + 3600,
			Scope:      &authproto.Grant_AllSpaces{AllSpaces: true},
		}},
	})
	require.NoError(t, err)
	coord.setReceipt(&coordinatorproto.GetSyncReceiptResponse{Receipt: raw, Enforced: true}, nil)
	sdk.Account().RefreshGrants()

	select {
	case closeErr := <-closedCh:
		require.NoError(t, closeErr)
	case <-time.After(10 * time.Second):
		require.FailNow(t, "SDK.Close inside SubscribeGrants callback deadlocked")
	}
}

func TestAccountGrants_WaitListAndWaitIndexSyncedWithoutGrant_AndRotationResume(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	node := startGrantsLiveNode(t)
	acc1 := newGrantsSeedProvider(t)
	nowUnix := uint64(time.Now().Unix())
	grantRaw, err := anyauth.IssueReceipt(node.netKey, anyauth.ReceiptParams{
		Account:    acc1.pubKey,
		IssuedAt:   nowUnix,
		ValidUntil: nowUnix + 3600,
		Grants: []*authproto.Grant{{
			Perms:      []authproto.Permission{authproto.Permission_SyncWrite},
			ValidUntil: nowUnix + 3600,
			Scope:      &authproto.Grant_AllSpaces{AllSpaces: true},
		}},
	})
	require.NoError(t, err)
	node.setReceipt(&coordinatorproto.GetSyncReceiptResponse{Receipt: grantRaw, Enforced: true})

	p2pOff := false
	openCfg := func(dir string) config.Config {
		return config.Config{
			Storage: config.Storage{DataDir: dir, Topology: config.StorageShared},
			Network: config.Network{NodeConfYAML: []byte(node.nodeConf)},
			P2P:     config.P2P{Enabled: &p2pOff},
		}
	}

	// Device 1 opens with a grant, pushes techspace, a nameless derived space, and a child space with a member.
	sdk1, err := Open(ctx, openCfg(t.TempDir()), acc1)
	require.NoError(t, err)
	defer func() { _ = sdk1.Close() }()

	require.NoError(t, sdk1.Spaces().SyncSpaceList(ctx))
	derived1, err := sdk1.Spaces().Derive(ctx, space.DeriveRequest{Seed: []byte("nameless-derived")})
	require.NoError(t, err)
	require.NoError(t, derived1.SyncHeads(ctx))

	org1, err := sdk1.Spaces().Create(ctx, space.CreateRequest{
		Name:      "Org",
		SpaceType: space.SpaceTypeOrganization,
	})
	require.NoError(t, err)
	require.NoError(t, org1.SyncHeads(ctx))

	child1, err := sdk1.Spaces().CreateChild(ctx, space.CreateChildRequest{
		ParentSpaceId: org1.Id(),
		Name:          "Child",
	})
	require.NoError(t, err)
	require.NoError(t, child1.SyncHeads(ctx))

	member, err := accountdata.NewRandom()
	require.NoError(t, err)
	require.NoError(t, child1.ACL().AddAccounts(ctx, []space.MemberAdd{{
		Identity:   member.SignKey.GetPublic().Account(),
		Permission: space.PermissionReader,
	}}))

	// Revoke all grants so the network enforces PlanRequired.
	node.setReceipt(&coordinatorproto.GetSyncReceiptResponse{Enforced: true, RetryAfter: 3600})
	sdk1.Account().RefreshGrants()
	require.Eventually(t, func() bool {
		return sdk1.Account().Grants().PlanRequired
	}, 5*time.Second, 20*time.Millisecond)

	// Device 2 (same account key, fresh device key + fresh dataDir) restores without a grant:
	// both WaitListSynced (with local EnsureCRDTVersion withheld) and WaitIndexSynced succeed.
	_, dev2Priv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	acc1Dev2 := &grantsSeedProvider{account: acc1.account, device: dev2Priv, pubKey: acc1.pubKey}

	sdk2, err := Open(ctx, openCfg(t.TempDir()), acc1Dev2)
	require.NoError(t, err)
	defer func() { _ = sdk2.Close() }()
	require.Eventually(t, func() bool {
		return sdk2.Account().Grants().Fetched && sdk2.Account().Grants().PlanRequired
	}, 5*time.Second, 20*time.Millisecond)

	waitCtx, waitCancel := context.WithTimeout(ctx, 5*time.Second)
	defer waitCancel()
	require.NoError(t, sdk2.Spaces().WaitListSynced(waitCtx))

	derived2, err := sdk2.Spaces().Derive(ctx, space.DeriveRequest{Seed: []byte("nameless-derived")})
	require.NoError(t, err)
	require.NoError(t, derived2.WaitIndexSynced(waitCtx))

	// Apply an accepted parent-admin AccountRemoveNoRotate record on child1 while sdk1 has NO grant:
	// child1 enters RotationPending, its watcher tries to rotate, hits ErrPlanRequired, and defers on awaitsPlan.
	csHandle, err := sdk1.app.GetSpace(ctx, child1.Id())
	require.NoError(t, err)
	acl := csHandle.Inner().Acl()
	records, err := acl.RecordsAfter(ctx, "")
	require.NoError(t, err)
	st, err := list.NewInMemoryStorage(records[0].Id, records)
	require.NoError(t, err)
	parentAdmin, err := accountdata.NewRandom()
	require.NoError(t, err)
	outside, err := list.BuildAclListWithIdentity(parentAdmin, st, recordverifier.NewValidateFull())
	require.NoError(t, err)
	removal, err := outside.RecordBuilder().BuildAccountRemoveNoRotate([]crypto.PubKey{member.SignKey.GetPublic()})
	require.NoError(t, err)
	acceptedRemoval, err := node.acceptRecord(removal)
	require.NoError(t, err)

	node.mu.Lock()
	node.aclRecords[child1.Id()] = append(node.aclRecords[child1.Id()], acceptedRemoval)
	recordsBeforeGrant := len(node.aclRecords[child1.Id()])
	node.mu.Unlock()

	acl.Lock()
	require.NoError(t, acl.AddRawRecord(acceptedRemoval))
	acl.Unlock()

	pending, err := child1.ACL().RotationPending(ctx)
	require.NoError(t, err)
	require.True(t, pending)
	time.Sleep(200 * time.Millisecond)
	assert.Equal(t, recordsBeforeGrant, node.aclRecordCount(child1.Id()), "rotation cannot publish without a grant")

	// Grant arrives: WakePlanRequiredRotations immediately publishes the deferred read-key rotation (<2s, vs 5m retry timer).
	nowUnix2 := uint64(time.Now().Unix())
	grantRaw2, err := anyauth.IssueReceipt(node.netKey, anyauth.ReceiptParams{
		Account:    acc1.pubKey,
		IssuedAt:   nowUnix2,
		ValidUntil: nowUnix2 + 3600,
		Grants: []*authproto.Grant{{
			Perms:      []authproto.Permission{authproto.Permission_SyncWrite},
			ValidUntil: nowUnix2 + 3600,
			Scope:      &authproto.Grant_AllSpaces{AllSpaces: true},
		}},
	})
	require.NoError(t, err)
	node.setReceipt(&coordinatorproto.GetSyncReceiptResponse{Receipt: grantRaw2, Enforced: true})
	sdk1.Account().RefreshGrants()

	require.Eventually(t, func() bool {
		p, pErr := child1.ACL().RotationPending(ctx)
		return pErr == nil && !p && node.aclRecordCount(child1.Id()) == recordsBeforeGrant+1
	}, 5*time.Second, 20*time.Millisecond, "deferred ACL read-key rotation publishes immediately when grant arrives")
}
