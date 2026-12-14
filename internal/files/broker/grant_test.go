package broker

import (
	"context"
	"sync/atomic"
	"testing"

	anyauth "github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/commonfile/fileproto/fileprotov2"
	"github.com/anyproto/any-sync/commonfile/fileproto/fileprotov2/fileprotov2err"
	"github.com/anyproto/any-sync/net/rpc/rpctest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type grantDenyFileNode struct {
	fileprotov2.DRPCFileV2UnimplementedServer
	uploadCalls atomic.Int32
	signCalls   atomic.Int32
}

func (n *grantDenyFileNode) Upload(context.Context, *fileprotov2.UploadRequest) (*fileprotov2.UploadResponse, error) {
	n.uploadCalls.Add(1)
	return nil, fileprotov2err.ErrWriteGrantDenied
}

func (n *grantDenyFileNode) RequestSign(context.Context, *fileprotov2.RequestSignRequest) (*fileprotov2.RequestSignResponse, error) {
	n.signCalls.Add(1)
	return nil, fileprotov2err.ErrWriteGrantDenied
}

func TestClient_GrantDeniedStopsWithoutFailover(t *testing.T) {
	ctx := context.Background()
	pool := rpctest.NewTestPool()

	connect := func(name string, node *grantDenyFileNode) string {
		srv := rpctest.NewTestServer()
		require.NoError(t, fileprotov2.DRPCRegisterFileV2(srv, node))
		p, err := srv.Dial(name)
		require.NoError(t, err)
		t.Cleanup(func() { _ = p.Close() })
		require.NoError(t, pool.AddPeer(ctx, p))
		return p.Id()
	}

	n1, n2 := &grantDenyFileNode{}, &grantDenyFileNode{}
	id1, id2 := connect("file-1", n1), connect("file-2", n2)

	type denial struct {
		peerId  string
		spaceId string
	}
	var denials []denial
	cl := New(pool, func() []string { return []string{id1, id2} }, "net-1", func() string { return "fnet-1" })
	cl.SetOnWriteDenied(func(peerId, spaceId string) {
		denials = append(denials, denial{peerId: peerId, spaceId: spaceId})
	})

	_, err := cl.Upload(ctx, "space-1", []*fileprotov2.UploadRequestItem{{RootCid: []byte("cid"), Size: 10}})
	require.Error(t, err)
	assert.True(t, anyauth.IsGrantDenied(err))
	assert.EqualValues(t, 1, n1.uploadCalls.Load())
	assert.Zero(t, n2.uploadCalls.Load(), "grant denial must not fail over across replicas")
	assert.Equal(t, []denial{{peerId: id1, spaceId: "space-1"}}, denials)

	_, err = cl.RequestSign(ctx, "space-2", [][]byte{[]byte("cid")})
	require.Error(t, err)
	assert.True(t, anyauth.IsGrantDenied(err))
	assert.EqualValues(t, 1, n1.signCalls.Load())
	assert.Zero(t, n2.signCalls.Load(), "grant denial must not fail over across replicas")
	assert.Equal(t, []denial{
		{peerId: id1, spaceId: "space-1"},
		{peerId: id1, spaceId: "space-2"},
	}, denials)
}
