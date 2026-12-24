package broker

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/anyproto/any-sync/commonfile/fileproto/fileprotov2"
	"github.com/anyproto/any-sync/net/rpc/rpctest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// downloadFileNode answers RequestDownload with one fixed result per
// requested root; a nil result leaves the root out of the response.
type downloadFileNode struct {
	fileprotov2.DRPCFileV2UnimplementedServer
	result  func(rootCid []byte) *fileprotov2.RequestDownloadResult
	calls   atomic.Int32
	spaceId atomic.Value
}

func (n *downloadFileNode) RequestDownload(_ context.Context, req *fileprotov2.RequestDownloadRequest) (*fileprotov2.RequestDownloadResponse, error) {
	n.calls.Add(1)
	n.spaceId.Store(req.GetSpaceId())
	resp := &fileprotov2.RequestDownloadResponse{}
	for _, rootCid := range req.GetRootCids() {
		if res := n.result(rootCid); res != nil {
			resp.Results = append(resp.Results, res)
		}
	}
	return resp, nil
}

func downloadCode(code fileprotov2.ErrCode) func([]byte) *fileprotov2.RequestDownloadResult {
	return func(rootCid []byte) *fileprotov2.RequestDownloadResult {
		return &fileprotov2.RequestDownloadResult{RootCid: rootCid, Code: code}
	}
}

func downloadURL(url string) func([]byte) *fileprotov2.RequestDownloadResult {
	return func(rootCid []byte) *fileprotov2.RequestDownloadResult {
		return &fileprotov2.RequestDownloadResult{RootCid: rootCid, Download: &fileprotov2.SignedDownload{Url: url}}
	}
}

// downloadFleet connects one client to the given nodes, in order.
func downloadFleet(t *testing.T, nodes ...*downloadFileNode) *Client {
	t.Helper()
	ctx := context.Background()
	pool := rpctest.NewTestPool()
	ids := make([]string, len(nodes))
	for i, node := range nodes {
		srv := rpctest.NewTestServer()
		require.NoError(t, fileprotov2.DRPCRegisterFileV2(srv, node))
		p, err := srv.Dial("file-" + string(rune('a'+i)))
		require.NoError(t, err)
		t.Cleanup(func() { _ = p.Close() })
		require.NoError(t, pool.AddPeer(ctx, p))
		ids[i] = p.Id()
	}
	return New(pool, func() []string { return ids }, "net-1", func() string { return "fnet-1" })
}

func TestClient_RequestDownload(t *testing.T) {
	ctx := context.Background()
	root := testRoot(t)
	const signed = "https://store.test/blob/space-1/root?X-Signature=abc"

	t.Run("an ok item is its url", func(t *testing.T) {
		node := &downloadFileNode{result: downloadURL(signed)}
		url, err := downloadFleet(t, node).RequestDownload(ctx, "space-1", root)
		require.NoError(t, err)
		assert.Equal(t, signed, url)
		assert.Equal(t, "space-1", node.spaceId.Load())
	})

	t.Run("a not-found item is an error", func(t *testing.T) {
		n1 := &downloadFileNode{result: downloadCode(fileprotov2.ErrCode_ErrCidNotFound)}
		n2 := &downloadFileNode{result: downloadURL(signed)}
		url, err := downloadFleet(t, n1, n2).RequestDownload(ctx, "space-1", root)
		require.ErrorContains(t, err, fileprotov2.ErrCode_ErrCidNotFound.String())
		assert.Empty(t, url)
		assert.Zero(t, n2.calls.Load(), "an item outcome is final: the next node is not asked")
	})

	t.Run("a refused item is an error and no write denial", func(t *testing.T) {
		cl := downloadFleet(t, &downloadFileNode{result: downloadCode(fileprotov2.ErrCode_ErrForbidden)})
		var denied atomic.Int32
		cl.SetOnWriteDenied(func(string, string) { denied.Add(1) })
		_, err := cl.RequestDownload(ctx, "space-1", root)
		require.ErrorContains(t, err, fileprotov2.ErrCode_ErrForbidden.String())
		assert.Zero(t, denied.Load())
	})

	t.Run("a misrouted item passes the turn", func(t *testing.T) {
		n1 := &downloadFileNode{result: downloadCode(fileprotov2.ErrCode_ErrNotResponsible)}
		n2 := &downloadFileNode{result: downloadURL(signed)}
		url, err := downloadFleet(t, n1, n2).RequestDownload(ctx, "space-1", root)
		require.NoError(t, err)
		assert.Equal(t, signed, url)
		assert.EqualValues(t, 1, n1.calls.Load())
		assert.EqualValues(t, 1, n2.calls.Load())
	})

	t.Run("an ok item with no url is an error", func(t *testing.T) {
		_, err := downloadFleet(t, &downloadFileNode{result: downloadCode(fileprotov2.ErrCode_Ok)}).RequestDownload(ctx, "space-1", root)
		require.ErrorContains(t, err, fileprotov2.ErrCode_ErrUnexpected.String())
	})

	t.Run("a root the node left out is an error", func(t *testing.T) {
		left := &downloadFileNode{result: func([]byte) *fileprotov2.RequestDownloadResult { return nil }}
		_, err := downloadFleet(t, left).RequestDownload(ctx, "space-1", root)
		require.ErrorContains(t, err, fileprotov2.ErrCode_ErrUnexpected.String())
	})

	t.Run("no file nodes", func(t *testing.T) {
		_, err := downloadFleet(t).RequestDownload(ctx, "space-1", root)
		require.ErrorIs(t, err, ErrNoFileNodes)
	})
}
