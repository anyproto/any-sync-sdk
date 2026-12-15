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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anyproto/any-store/v2/anyenc"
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
	"github.com/anyproto/any-sync/commonspace/object/tree/treechangeproto"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/consensus/consensusproto"
	"github.com/anyproto/any-sync/coordinator/coordinatorclient"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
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
	"storj.io/drpc"

	"github.com/anyproto/any-sync-sdk/config"
	"github.com/anyproto/any-sync-sdk/handler"
	"github.com/anyproto/any-sync-sdk/internal/anysyncx"
	"github.com/anyproto/any-sync-sdk/internal/files/status"
	filestore "github.com/anyproto/any-sync-sdk/internal/files/store"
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

type grantsLiveTree struct {
	root    *treechangeproto.RawTreeChangeWithId
	heads   []string
	changes []*treechangeproto.RawTreeChangeWithId
}

type grantsTreeUpdate struct {
	spaceId  string
	objectId string
	root     *treechangeproto.RawTreeChangeWithId
	heads    []string
	changes  []*treechangeproto.RawTreeChangeWithId
}

type grantsLiveNode struct {
	coordinatorproto.DRPCCoordinatorUnimplementedServer

	auth           anyauth.AuthService
	pool           pool.Pool
	netKey         crypto.PrivKey
	nodeConf       string
	forceDenyAcl   atomic.Bool
	aclCalls       atomic.Int64
	receiptCalls   atomic.Int64
	holdObjectPull atomic.Pointer[chan struct{}]
	pullStarted    atomic.Pointer[chan struct{}]
	mu             sync.Mutex
	receipt        *coordinatorproto.GetSyncReceiptResponse
	spaces         map[string]*spacesyncproto.SpacePayload
	aclRecords     map[string][]*consensusproto.RawRecordWithId
	trees          map[string]map[string]*grantsLiveTree
}

func (n *grantsLiveNode) Name() string { return "test.grantsLiveNode" }

func (n *grantsLiveNode) Init(a *app.App) error {
	n.auth = a.MustComponent(anyauth.CName).(anyauth.AuthService)
	n.pool = a.MustComponent(pool.CName).(pool.Pool)
	srv := a.MustComponent(rpcserver.CName).(rpcserver.DRPCServer)
	if err := coordinatorproto.DRPCRegisterCoordinator(srv, n); err != nil {
		return err
	}
	return spacesyncproto.DRPCRegisterSpaceSync(srv, &grantsLiveSyncServer{node: n})
}

func (n *grantsLiveNode) treeCount(spaceId string) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.trees[spaceId])
}

func (n *grantsLiveNode) upsertTree(u grantsTreeUpdate) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.trees[u.spaceId] == nil {
		n.trees[u.spaceId] = map[string]*grantsLiveTree{}
	}
	tr := n.trees[u.spaceId][u.objectId]
	root := u.root
	var existing []*treechangeproto.RawTreeChangeWithId
	if tr != nil {
		if tr.root != nil {
			root = tr.root
		}
		existing = tr.changes
	}
	merged := slices.Clone(existing)
	have := make(map[string]struct{}, len(existing)+len(u.changes)+1)
	if root != nil {
		have[root.Id] = struct{}{}
	}
	for _, ch := range merged {
		have[ch.Id] = struct{}{}
	}
	if root != nil && len(merged) == 0 {
		merged = append(merged, root)
	}
	for _, ch := range u.changes {
		if ch == nil {
			continue
		}
		if _, exists := have[ch.Id]; !exists {
			merged = append(merged, ch)
			have[ch.Id] = struct{}{}
		}
	}
	parents := make(map[string]struct{}, len(merged))
	for _, ch := range merged {
		if ch == nil || (root != nil && ch.Id == root.Id) {
			continue
		}
		var raw treechangeproto.RawTreeChange
		if err := raw.UnmarshalVT(ch.GetRawChange()); err != nil {
			return false
		}
		var tc treechangeproto.TreeChange
		if err := tc.UnmarshalVT(raw.GetPayload()); err != nil {
			return false
		}
		for _, pid := range tc.GetTreeHeadIds() {
			if _, ok := have[pid]; !ok {
				return false
			}
			parents[pid] = struct{}{}
		}
	}
	for _, h := range u.heads {
		if _, ok := have[h]; !ok {
			return false
		}
	}
	leaves := make([]string, 0, len(u.heads)+1)
	for _, ch := range merged {
		if ch == nil {
			continue
		}
		if _, isParent := parents[ch.Id]; !isParent {
			leaves = append(leaves, ch.Id)
		}
	}
	if tr == nil {
		tr = &grantsLiveTree{}
		n.trees[u.spaceId][u.objectId] = tr
	}
	tr.root = root
	tr.changes = merged
	if len(leaves) > 0 {
		tr.heads = leaves
	} else if len(u.heads) > 0 {
		tr.heads = slices.Clone(u.heads)
	}
	return true
}

func (n *grantsLiveNode) pullTreeFromPeer(ctx context.Context, peerId string, u grantsTreeUpdate) {
	if peerId == "" || n.pool == nil {
		return
	}
	p, err := n.pool.Get(ctx, peerId)
	if err != nil {
		return
	}
	reqBytes, err := treechangeproto.WrapFullRequest(&treechangeproto.TreeFullSyncRequest{}, u.root).MarshalVT()
	if err != nil {
		return
	}
	_ = p.DoDrpc(ctx, func(conn drpc.Conn) error {
		st, callErr := spacesyncproto.NewDRPCSpaceSyncClient(conn).ObjectSyncRequestStream(ctx, &spacesyncproto.ObjectSyncMessage{
			SpaceId:  u.spaceId,
			ObjectId: u.objectId,
			Payload:  reqBytes,
		})
		if callErr != nil {
			return callErr
		}
		defer func() { _ = st.Close() }()
		for {
			msg, recvErr := st.Recv()
			if recvErr != nil {
				return nil
			}
			var tsm treechangeproto.TreeSyncMessage
			if err := tsm.UnmarshalVT(msg.GetPayload()); err != nil {
				return err
			}
			if rsp := tsm.GetContent().GetFullSyncResponse(); rsp != nil {
				n.upsertTree(grantsTreeUpdate{
					spaceId:  u.spaceId,
					objectId: u.objectId,
					root:     tsm.GetRootChange(),
					heads:    rsp.GetHeads(),
					changes:  rsp.GetChanges(),
				})
			}
		}
	})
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
	n.receiptCalls.Add(1)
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
	if settingsId := req.GetPayload().GetSpaceSettingsPayloadId(); settingsId != "" {
		root := &treechangeproto.RawTreeChangeWithId{
			Id:        settingsId,
			RawChange: req.GetPayload().GetSpaceSettingsPayload(),
		}
		n.upsertTree(grantsTreeUpdate{
			spaceId:  spaceId,
			objectId: settingsId,
			root:     root,
			heads:    []string{settingsId},
			changes:  []*treechangeproto.RawTreeChangeWithId{root},
		})
	}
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
	n := s.node
	ctx := stream.Context()
	peerId, _ := peer.CtxPeerId(ctx)
	for {
		msg, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		if msg.GetSpaceId() == "" || msg.GetObjectId() == "" || len(msg.GetPayload()) == 0 {
			continue
		}
		if !n.auth.IsAllow(ctx, anyauth.Action{SpaceId: msg.GetSpaceId(), Op: "ObjectSyncStream", Perm: authproto.Permission_SyncWrite}) {
			_ = stream.Send(&spacesyncproto.ObjectSyncMessage{
				WriteDenied: &spacesyncproto.WriteDenied{
					SpaceId: msg.GetSpaceId(),
					Perm:    authproto.Permission_SyncWrite,
				},
			})
			continue
		}
		var tsm treechangeproto.TreeSyncMessage
		if err := tsm.UnmarshalVT(msg.GetPayload()); err != nil {
			continue
		}
		if hu := tsm.GetContent().GetHeadUpdate(); hu != nil {
			u := grantsTreeUpdate{
				spaceId:  msg.GetSpaceId(),
				objectId: msg.GetObjectId(),
				root:     tsm.GetRootChange(),
				heads:    hu.GetHeads(),
				changes:  hu.GetChanges(),
			}
			if !n.upsertTree(u) {
				n.pullTreeFromPeer(ctx, peerId, u)
			}
		}
	}
}

func (s *grantsLiveSyncServer) ObjectSyncRequestStream(msg *spacesyncproto.ObjectSyncMessage, stream spacesyncproto.DRPCSpaceSync_ObjectSyncRequestStreamStream) error {
	n := s.node
	if started := n.pullStarted.Load(); started != nil {
		select {
		case *started <- struct{}{}:
		default:
		}
	}
	if hold := n.holdObjectPull.Load(); hold != nil {
		select {
		case <-*hold:
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
	}
	n.mu.Lock()
	aclRecs := slices.Clone(n.aclRecords[msg.GetSpaceId()])
	spaceTrees := n.trees[msg.GetSpaceId()]
	var tr *grantsLiveTree
	if spaceTrees != nil {
		if orig := spaceTrees[msg.GetObjectId()]; orig != nil {
			tr = &grantsLiveTree{
				root:    orig.root,
				heads:   slices.Clone(orig.heads),
				changes: slices.Clone(orig.changes),
			}
		}
	}
	n.mu.Unlock()
	if len(aclRecs) > 0 && msg.GetObjectId() == aclRecs[0].Id {
		payload, err := consensusproto.WrapFullResponse(&consensusproto.LogFullSyncResponse{
			Head:    aclRecs[len(aclRecs)-1].Id,
			Records: aclRecs[1:],
		}, aclRecs[0]).MarshalVT()
		if err != nil {
			return err
		}
		return stream.Send(&spacesyncproto.ObjectSyncMessage{
			SpaceId:  msg.GetSpaceId(),
			ObjectId: msg.GetObjectId(),
			Payload:  payload,
		})
	}
	var tsm treechangeproto.TreeSyncMessage
	if err := tsm.UnmarshalVT(msg.GetPayload()); err != nil {
		return err
	}
	req := tsm.GetContent().GetFullSyncRequest()
	if req == nil {
		return treechangeproto.ErrGetTree
	}
	if tr == nil || tr.root == nil {
		if !req.GetProbe() && len(req.GetHeads()) > 0 && tsm.GetRootChange() != nil &&
			n.auth.IsAllow(stream.Context(), anyauth.Action{SpaceId: msg.GetSpaceId(), Op: "ObjectSyncRequestStream", Perm: authproto.Permission_SyncWrite}) {
			peerId, _ := peer.CtxPeerId(stream.Context())
			n.pullTreeFromPeer(stream.Context(), peerId, grantsTreeUpdate{
				spaceId:  msg.GetSpaceId(),
				objectId: msg.GetObjectId(),
				root:     tsm.GetRootChange(),
			})
		}
		return treechangeproto.ErrGetTree
	}
	rsp := &treechangeproto.TreeFullSyncResponse{
		Heads:        tr.heads,
		SnapshotPath: []string{tr.root.Id},
	}
	if !req.GetProbe() {
		rsp.Changes = tr.changes
	}
	payload, err := treechangeproto.WrapFullResponse(rsp, tr.root).MarshalVT()
	if err != nil {
		return err
	}
	return stream.Send(&spacesyncproto.ObjectSyncMessage{
		SpaceId:  msg.GetSpaceId(),
		ObjectId: msg.GetObjectId(),
		Payload:  payload,
	})
}

func (s *grantsLiveSyncServer) HeadSync(ctx context.Context, req *spacesyncproto.HeadSyncRequest) (*spacesyncproto.HeadSyncResponse, error) {
	n := s.node
	hasher := ldiff.NewHasher()
	defer ldiff.ReleaseHasher(hasher)

	n.mu.Lock()
	payload := n.spaces[req.GetSpaceId()]
	recs := slices.Clone(n.aclRecords[req.GetSpaceId()])
	var treeElems []ldiff.Element
	for objId, tr := range n.trees[req.GetSpaceId()] {
		if len(tr.heads) == 0 || (len(tr.heads) == 1 && tr.heads[0] == objId) {
			continue
		}
		sorted := slices.Clone(tr.heads)
		slices.Sort(sorted)
		treeElems = append(treeElems, ldiff.Element{
			Id:   objId,
			Head: hasher.HashId(strings.Join(sorted, "")),
		})
	}
	n.mu.Unlock()
	if payload == nil {
		return nil, spacesyncproto.ErrSpaceMissing
	}
	d := ldiff.New(32, 256)
	for _, el := range treeElems {
		d.Set(el)
	}
	if len(recs) > 0 {
		d.Set(ldiff.Element{
			Id:   recs[0].Id,
			Head: hasher.HashId(recs[len(recs)-1].Id),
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
	n.aclCalls.Add(1)
	if n.forceDenyAcl.Load() || !n.auth.IsAllow(ctx, anyauth.Action{SpaceId: req.GetSpaceId(), Op: "AclAddRecord", Perm: authproto.Permission_SyncWrite}) {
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
		trees:      map[string]map[string]*grantsLiveTree{},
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
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, fetchesBefore, coord.fetchCount(), "programmatic SyncHeads must not bypass retryAfter")

	err = sdk.Spaces().RetryPush(ctx, child.Id())
	require.ErrorIs(t, err, space.ErrPlanRequired)
	require.NoError(t, org.Files().Retry(ctx, fileInfo.FileId))
	require.NoError(t, org.Files().Retry(ctx, fileInfo.FileId))
	require.Eventually(t, func() bool {
		return coord.fetchCount() == fetchesBefore+1
	}, 2*time.Second, 10*time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, fetchesBefore+1, coord.fetchCount(), "manual retries allow at most one receipt check per minute")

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
	require.NoError(t, sdk3.app.EvictSpace(ctx, readerSpace.Id()))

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
	require.NoError(t, sdk1.Spaces().SyncSpaceList(ctx))
	require.Eventually(t, func() bool {
		return node.treeCount(sdk1.tsp.SpaceId()) >= 2 &&
			node.treeCount(org1.Id()) >= 2 &&
			node.treeCount(child1.Id()) >= 2
	}, 5*time.Second, 20*time.Millisecond, "device 1 trees must land on live node before revoking grants")

	// Node denies AclAddRecord while sdk1 STILL holds a valid grant (CanWrite == true):
	// completeRotation must pause on the retry timer rather than re-kicking in a tight loop.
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

	node.forceDenyAcl.Store(true)
	callsBefore := node.aclCalls.Load()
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
	time.Sleep(400 * time.Millisecond)
	assert.LessOrEqual(t, node.aclCalls.Load()-callsBefore, int64(2), "refused rotation while CanWrite==true must pause instead of spinning")

	// Revoke all grants so the network enforces PlanRequired, then lift forceDenyAcl.
	node.setReceipt(&coordinatorproto.GetSyncReceiptResponse{Enforced: true, RetryAfter: 3600})
	sdk1.Account().RefreshGrants()
	require.Eventually(t, func() bool {
		return sdk1.Account().Grants().PlanRequired
	}, 5*time.Second, 20*time.Millisecond)
	node.forceDenyAcl.Store(false)

	// Device 2 (same account key, fresh device key + fresh dataDir) restores without a grant:
	// hold ObjectSyncRequestStream until WaitListSynced has entered its first unsettled round,
	// proving WaitListSynced waits for Existing tree reads to settle before returning.
	holdPull := make(chan struct{})
	pullStarted := make(chan struct{}, 1)
	node.holdObjectPull.Store(&holdPull)
	node.pullStarted.Store(&pullStarted)
	defer func() {
		node.holdObjectPull.Store(nil)
		node.pullStarted.Store(nil)
	}()

	_, dev2Priv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	acc1Dev2 := &grantsSeedProvider{account: acc1.account, device: dev2Priv, pubKey: acc1.pubKey}

	sdk2, err := Open(ctx, openCfg(t.TempDir()), acc1Dev2)
	require.NoError(t, err)
	defer func() { _ = sdk2.Close() }()
	require.Eventually(t, func() bool {
		return sdk2.Account().Grants().Fetched && sdk2.Account().Grants().PlanRequired
	}, 5*time.Second, 20*time.Millisecond)

	waitCtx, waitCancel := context.WithTimeout(ctx, 10*time.Second)
	defer waitCancel()
	waitDone := make(chan error, 1)
	go func() {
		waitDone <- sdk2.Spaces().WaitListSynced(waitCtx)
	}()
	select {
	case <-pullStarted:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timed out waiting for device 2 to request techspace tree")
	}
	select {
	case werr := <-waitDone:
		require.FailNowf(t, "WaitListSynced returned while Existing tree pull was still held", "err=%v", werr)
	case <-time.After(150 * time.Millisecond):
	}
	close(holdPull)
	require.NoError(t, <-waitDone)

	infos, err := sdk2.Spaces().List(ctx)
	require.NoError(t, err)
	listedIds := make([]string, 0, len(infos))
	for _, info := range infos {
		listedIds = append(listedIds, info.Id)
	}
	assert.Contains(t, listedIds, org1.Id(), "WaitListSynced must deliver device 1's org space without a grant")
	assert.Contains(t, listedIds, child1.Id(), "WaitListSynced must deliver device 1's child space without a grant")

	org2, err := sdk2.Spaces().Get(ctx, org1.Id())
	require.NoError(t, err)
	require.NoError(t, org2.WaitIndexSynced(waitCtx))
	assert.Equal(t, "Org", org2.Info().Name)

	derived2, err := sdk2.Spaces().Derive(ctx, space.DeriveRequest{Seed: []byte("nameless-derived")})
	require.NoError(t, err)
	require.NoError(t, derived2.WaitIndexSynced(waitCtx))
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

func TestAccountGrants_WaitListAndWaitIndexSynced_NeverGrantedAccount(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	node := startGrantsLiveNode(t)
	node.setReceipt(&coordinatorproto.GetSyncReceiptResponse{Enforced: true, RetryAfter: 3600})
	acc := newGrantsSeedProvider(t)
	p2pOff := false
	sdk, err := Open(ctx, config.Config{
		Storage: config.Storage{DataDir: t.TempDir(), Topology: config.StorageShared},
		Network: config.Network{NodeConfYAML: []byte(node.nodeConf)},
		P2P:     config.P2P{Enabled: &p2pOff},
	}, acc)
	require.NoError(t, err)
	defer func() { _ = sdk.Close() }()

	require.Eventually(t, func() bool {
		g := sdk.Account().Grants()
		return g.Fetched && g.PlanRequired
	}, 5*time.Second, 20*time.Millisecond)

	// Without a grant and with the tech space absent on the sync node (and no P2P peers),
	// WaitListSynced keeps waiting rather than reporting an unpushed account list as converged.
	shortWaitCtx, shortWaitCancel := context.WithTimeout(ctx, 1200*time.Millisecond)
	defer shortWaitCancel()
	require.ErrorIs(t, sdk.Spaces().WaitListSynced(shortWaitCtx), context.DeadlineExceeded)

	// WaitIndexSynced on an unseeded 1-1 space (which never seeds spaceIndex metadata locally)
	// returns cleanly once every responsible node confirms ErrSpaceMissing.
	peerAcc, err := accountdata.NewRandom()
	require.NoError(t, err)
	oneToOne, err := sdk.Spaces().OneToOne(ctx, peerAcc.SignKey.GetPublic().Account())
	require.NoError(t, err)
	waitCtx, waitCancel := context.WithTimeout(ctx, 4*time.Second)
	defer waitCancel()
	require.NoError(t, oneToOne.WaitIndexSynced(waitCtx))

	// Once a grant arrives, WaitListSynced pushes the tech space and converges.
	nowUnix := uint64(time.Now().Unix())
	grantRaw, err := anyauth.IssueReceipt(node.netKey, anyauth.ReceiptParams{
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
	node.setReceipt(&coordinatorproto.GetSyncReceiptResponse{Receipt: grantRaw, Enforced: true})
	sdk.Account().ExpectGrants()
	grantWaitCtx, grantWaitCancel := context.WithTimeout(ctx, 5*time.Second)
	defer grantWaitCancel()
	require.NoError(t, sdk.Spaces().WaitListSynced(grantWaitCtx))
}

func TestAccountGrants_ReaderBootOwnRoleAndFileRetry(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	node := startGrantsLiveNode(t)
	ownerAcc := newGrantsSeedProvider(t)
	readerAcc := newGrantsSeedProvider(t)

	nowUnix := uint64(time.Now().Unix())
	ownerGrant, err := anyauth.IssueReceipt(node.netKey, anyauth.ReceiptParams{
		Account:    ownerAcc.pubKey,
		IssuedAt:   nowUnix,
		ValidUntil: nowUnix + 3600,
		Grants: []*authproto.Grant{{
			Perms:      []authproto.Permission{authproto.Permission_SyncWrite},
			ValidUntil: nowUnix + 3600,
			Scope:      &authproto.Grant_AllSpaces{AllSpaces: true},
		}},
	})
	require.NoError(t, err)
	node.setReceipt(&coordinatorproto.GetSyncReceiptResponse{Receipt: ownerGrant, Enforced: true})

	p2pOff := false
	openCfg := func(dir string) config.Config {
		return config.Config{
			Storage: config.Storage{DataDir: dir, Topology: config.StorageShared},
			Network: config.Network{NodeConfYAML: []byte(node.nodeConf)},
			P2P:     config.P2P{Enabled: &p2pOff},
		}
	}

	ownerSDK, err := Open(ctx, openCfg(t.TempDir()), ownerAcc)
	require.NoError(t, err)
	defer func() { _ = ownerSDK.Close() }()

	shared, err := ownerSDK.Spaces().Create(ctx, space.CreateRequest{
		Name:      "Shared Reader Org",
		SpaceType: space.SpaceTypeOrganization,
	})
	require.NoError(t, err)
	objId, err := shared.Objects().Create(ctx, space.CreateObjectOpts{Type: "grants-note"})
	require.NoError(t, err)
	blob := bytes.Repeat([]byte("reader-unsigned-file-content-"), 300)
	fileInfo, err := shared.Files().Attach(ctx, objId, bytes.NewReader(blob), space.AttachOpts{
		Name: "shared.bin",
		Mime: "application/octet-stream",
	})
	require.NoError(t, err)
	require.False(t, fileInfo.Inline)
	require.False(t, fileInfo.Durable)

	require.NoError(t, shared.ACL().AddAccounts(ctx, []space.MemberAdd{{
		Identity:   readerAcc.pubKey.Account(),
		Permission: space.PermissionReader,
	}}))
	require.NoError(t, shared.SyncHeads(ctx))
	require.Eventually(t, func() bool {
		return node.treeCount(shared.Id()) >= 3
	}, 5*time.Second, 20*time.Millisecond)

	// Reader account has no sync or file grants.
	node.setReceipt(&coordinatorproto.GetSyncReceiptResponse{Enforced: true, RetryAfter: 3600})
	readerDir := t.TempDir()
	readerSDK, err := Open(ctx, openCfg(readerDir), readerAcc)
	require.NoError(t, err)

	require.NoError(t, readerSDK.Spaces().Track(ctx, shared.Id()))
	readerSpace, err := readerSDK.Spaces().Get(ctx, shared.Id())
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		if err := readerSpace.SyncHeads(ctx); err != nil {
			return false
		}
		_, err := readerSpace.Files().Get(ctx, fileInfo.FileId)
		return err == nil
	}, 5*time.Second, 20*time.Millisecond)

	// Seed the reader's local file store row as complete (simulating a P2P block fetch),
	// and verify Retry does NOT enqueue a durable upload job or mark the file plan_required.
	ownerFilesColl, err := ownerSDK.db.Collection(ctx, filestore.FilesCollection)
	require.NoError(t, err)
	localDoc, err := ownerFilesColl.FindId(ctx, shared.Id()+"/"+fileInfo.RootCid)
	require.NoError(t, err)
	readerFilesColl, err := readerSDK.db.Collection(ctx, filestore.FilesCollection)
	require.NoError(t, err)
	require.NoError(t, readerFilesColl.UpsertOne(ctx, localDoc.Value()))

	require.Eventually(t, func() bool {
		return readerSDK.Account().Grants().Fetched
	}, 5*time.Second, 20*time.Millisecond)
	fetchesBeforeRetry := node.receiptCalls.Load()
	require.NoError(t, readerSpace.Files().Retry(ctx, fileInfo.FileId))
	_, hasDurableJob, err := readerSDK.filesQueue.Get(ctx, status.KindDurable, shared.Id(), fileInfo.FileId)
	require.NoError(t, err)
	assert.False(t, hasDurableJob, "reader Retry must not enqueue a KindDurable backup job")
	fst, err := readerSpace.Files().Status(ctx, fileInfo.FileId)
	require.NoError(t, err)
	assert.True(t, fst.Cached)
	assert.Equal(t, space.FileStateInFlight, fst.State)
	assert.Equal(t, fetchesBeforeRetry, node.receiptCalls.Load(), "reader Retry must not refresh FileWrite grants")

	// Clear the device-local OwnRole field and restart WITHOUT calling Spaces().Get:
	// boot eager-load must mirror OwnRole=reader and report SyncStateSynced, not PlanRequired.
	_, err = readerSDK.tsp.SetOwnRole(ctx, shared.Id(), space.PermissionNone)
	require.NoError(t, err)
	require.NoError(t, readerSDK.Close())

	readerSDK2, err := Open(ctx, openCfg(readerDir), readerAcc)
	require.NoError(t, err)
	defer func() { _ = readerSDK2.Close() }()

	<-readerSDK2.bootstrapDone
	require.Eventually(t, func() bool {
		rec, ok := readerSDK2.tsp.Get(ctx, shared.Id())
		return ok &&
			rec.OwnRole == space.PermissionReader &&
			readerSDK2.Account().Grants().Fetched &&
			readerSDK2.app.SyncStatus().Status(shared.Id()).State == space.SyncStateSynced
	}, 5*time.Second, 20*time.Millisecond, "eager-loaded reader space must mirror OwnRole=reader and report Synced without opening via Spaces().Get")

	// Live ACL promotion (Reader -> Writer) on an eager-loaded space where Spaces().Get was never called:
	// 1. Before promotion, CreateChild fails with ErrParentPermissionDenied.
	// 2. After promotion, boot-started aclMirrorWatcher updates rec.OwnRole to Writer, SyncStatus flips to PlanRequired,
	//    and CreateChild succeeds even if rec.OwnRole is forced back to Reader (live ACL consulted).
	_, err = readerSDK2.Spaces().CreateChild(ctx, space.CreateChildRequest{
		ParentSpaceId: shared.Id(),
		Name:          "Denied Before Promotion",
	})
	require.ErrorIs(t, err, space.ErrParentPermissionDenied)

	node.setReceipt(&coordinatorproto.GetSyncReceiptResponse{Receipt: ownerGrant, Enforced: true})
	require.NoError(t, shared.ACL().ChangePermissions(ctx, []space.PermissionChange{{
		Identity:   readerAcc.pubKey.Account(),
		Permission: space.PermissionWriter,
	}}))
	node.setReceipt(&coordinatorproto.GetSyncReceiptResponse{Enforced: true, RetryAfter: 3600})

	require.Eventually(t, func() bool {
		_ = readerSDK2.app.SyncHeads(ctx, shared.Id())
		r, ok := readerSDK2.tsp.Get(ctx, shared.Id())
		return ok &&
			r.OwnRole == space.PermissionWriter &&
			readerSDK2.app.SyncStatus().Status(shared.Id()).State == space.SyncStatePlanRequired
	}, 5*time.Second, 20*time.Millisecond, "boot aclMirrorWatcher mirrors Reader->Writer and flips SyncStatus to PlanRequired")

	// Force stale Reader onto the row and verify CreateChild still consults live ACL Writer without Spaces().Get.
	_, err = readerSDK2.tsp.SetOwnRole(ctx, shared.Id(), space.PermissionReader)
	require.NoError(t, err)
	promotedChild, err := readerSDK2.Spaces().CreateChild(ctx, space.CreateChildRequest{
		ParentSpaceId: shared.Id(),
		Name:          "Allowed After Promotion",
	})
	require.NoError(t, err)
	assert.Equal(t, shared.Id(), promotedChild.Info().ParentSpaceId)

	// Writer attaches an unsigned file (parking in FileStatePlanRequired), then is demoted back to Reader:
	// file Status and Stats must report InFlight (not PlanRequired), and Retry must not kick the durable job.
	readerSpace2, err := readerSDK2.Spaces().Get(ctx, shared.Id())
	require.NoError(t, err)
	writerFile, err := readerSpace2.Files().Attach(ctx, objId, bytes.NewReader(bytes.Repeat([]byte("writer-demoted-file-"), 350)), space.AttachOpts{
		Name: "demoted.bin",
		Mime: "application/octet-stream",
	})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		st, sErr := readerSpace2.Files().Status(ctx, writerFile.FileId)
		job, ok, jErr := readerSDK2.filesQueue.Get(ctx, status.KindDurable, shared.Id(), writerFile.FileId)
		return sErr == nil && st.State == space.FileStatePlanRequired && jErr == nil && ok && job.PlanRequired
	}, 5*time.Second, 20*time.Millisecond)

	// Also persist a storage-quota-limited durable row in the space before demoting to Reader:
	// demotion must hide PlanRequired (mapping to InFlight) while preserving Limited status and stats.
	qColl, err := readerSDK2.db.Collection(ctx, status.QueueCollection)
	require.NoError(t, err)
	limDoc := anyenc.MustParseJson(fmt.Sprintf(
		`{"id":%q,"kind":%q,"sp":%q,"fid":%q,"att":1,"next":%d,"lastErr":"storage limit exceeded","lim":true}`,
		status.KindDurable+"/"+shared.Id()+"/"+fileInfo.FileId,
		status.KindDurable,
		shared.Id(),
		fileInfo.FileId,
		time.Now().Add(time.Hour).Unix(),
	))
	require.NoError(t, qColl.UpsertOne(ctx, limDoc))

	node.setReceipt(&coordinatorproto.GetSyncReceiptResponse{Receipt: ownerGrant, Enforced: true})
	require.NoError(t, shared.ACL().ChangePermissions(ctx, []space.PermissionChange{{
		Identity:   readerAcc.pubKey.Account(),
		Permission: space.PermissionReader,
	}}))
	node.setReceipt(&coordinatorproto.GetSyncReceiptResponse{Enforced: true, RetryAfter: 3600})

	require.Eventually(t, func() bool {
		_ = readerSpace2.SyncHeads(ctx)
		st, sErr := readerSpace2.Files().Status(ctx, writerFile.FileId)
		return sErr == nil && st.State == space.FileStateInFlight
	}, 5*time.Second, 20*time.Millisecond, "demoted writer must see InFlight rather than PlanRequired")
	limSt, err := readerSpace2.Files().Status(ctx, fileInfo.FileId)
	require.NoError(t, err)
	assert.Equal(t, space.FileStateLimited, limSt.State, "demoted writer must still see FileStateLimited on quota-parked file")
	demotedStats, err := readerSpace2.Files().Stats(ctx)
	require.NoError(t, err)
	assert.Zero(t, demotedStats.PlanRequired)
	assert.Equal(t, 1, demotedStats.Limited)

	jobBeforeRetry, hasJob, err := readerSDK2.filesQueue.Get(ctx, status.KindDurable, shared.Id(), writerFile.FileId)
	require.NoError(t, err)
	require.True(t, hasJob)
	require.True(t, jobBeforeRetry.PlanRequired)
	callsBeforeDemotedRetry := node.receiptCalls.Load()
	require.NoError(t, readerSpace2.Files().Retry(ctx, writerFile.FileId))
	jobAfterRetry, hasJob, err := readerSDK2.filesQueue.Get(ctx, status.KindDurable, shared.Id(), writerFile.FileId)
	require.NoError(t, err)
	require.True(t, hasJob)
	assert.True(t, jobAfterRetry.PlanRequired, "demoted writer Retry must not kick leftover KindDurable job")
	assert.Equal(t, callsBeforeDemotedRetry, node.receiptCalls.Load())

	// Reader -> Owner promotion: settlesDelete must consult live ACL Owner (returning ErrSpaceHasChildren
	// because promotedChild exists), even if rec.OwnRole on the row still reads Reader.
	node.setReceipt(&coordinatorproto.GetSyncReceiptResponse{Receipt: ownerGrant, Enforced: true})
	require.NoError(t, shared.ACL().OwnershipChange(ctx, readerAcc.pubKey.Account(), space.PermissionAdmin))
	node.setReceipt(&coordinatorproto.GetSyncReceiptResponse{Enforced: true, RetryAfter: 3600})
	require.Eventually(t, func() bool {
		_ = readerSpace2.SyncHeads(ctx)
		r, ok := readerSDK2.tsp.Get(ctx, shared.Id())
		return ok && r.OwnRole == space.PermissionOwner
	}, 5*time.Second, 20*time.Millisecond)
	_, err = readerSDK2.tsp.SetOwnRole(ctx, shared.Id(), space.PermissionReader)
	require.NoError(t, err)
	require.ErrorIs(t, readerSDK2.Spaces().Delete(ctx, shared.Id()), space.ErrSpaceHasChildren)
}
