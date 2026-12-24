// Package broker is the fileprotov2 client of the files subsystem
// (SYN-27): batch RPCs against the space's responsible fileV2 nodes
// (routing by nodeconf.FileV2Peers with NotResponsible failover), the
// presigned HTTP upload, and durable-custody receipt verification
// against the fleet.
//
// Per-item outcomes (fileprotov2.ErrCode in the response body) are the
// caller's business — this package only routes whole-RPC errors.
package broker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	anyauth "github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/commonfile/fileproto/fileprotov2"
	"github.com/anyproto/any-sync/commonfile/fileproto/fileprotov2/fileprotov2err"
	"github.com/anyproto/any-sync/net/pool"
	"github.com/anyproto/any-sync/net/rpc/rpcerr"
	"github.com/ipfs/go-cid"
	"storj.io/drpc"
)

// ErrPutStalled — a presigned upload made no progress for
// putStallTimeout and was aborted.
var ErrPutStalled = errors.New("filebroker: presigned PUT stalled")

// ErrNoFileNodes — the network configuration lists no fileV2 nodes;
// files can be registered but never made durable.
var ErrNoFileNodes = errors.New("filebroker: no fileV2 nodes in network config")

// fleetCall is how one call walks the fleet.
type fleetCall struct {
	// spaceId, when set, reports a grant refusal for the space to
	// onWriteDenied.
	spaceId string
	// perNode, when set, bounds each node's turn, the dial included: a
	// node that does not answer in time passes the turn.
	perNode time.Duration
}

// Client speaks fileprotov2 to the network's fileV2 fleet. Safe for
// concurrent use.
type Client struct {
	pool          pool.Pool
	peers         func() []string
	networkId     string
	fileNetworkId func() string
	onWriteDenied func(peerId, spaceId string)
	hc            *http.Client

	// quotaPeer is the node that last answered SpaceQuota.
	quotaMu   sync.Mutex
	quotaPeer string
}

// New builds a Client. peers must return the current fileV2 fleet
// (nodeconf.FileV2Peers) and fileNetworkId the fleet's receipt-signing
// identity (nodeconf.Configuration().FileNetworkId) — both funcs so
// nodeconf reloads are picked up.
func New(p pool.Pool, peers func() []string, networkId string, fileNetworkId func() string) *Client {
	return &Client{pool: p, peers: peers, networkId: networkId, fileNetworkId: fileNetworkId, hc: http.DefaultClient}
}

// SetOnWriteDenied registers a callback invoked when a fileV2 node
// refuses an upload or receipt-signing request for lack of a grant.
func (c *Client) SetOnWriteDenied(fn func(peerId, spaceId string)) {
	c.onWriteDenied = fn
}

// NetworkId returns the network the client verifies receipts against.
func (c *Client) NetworkId() string { return c.networkId }

// do runs fn against the fleet: peers are tried in order, failing over
// on dial errors and on the whole-RPC NotResponsible routing signal;
// any other RPC error is final (auth / malformed — another peer would
// answer the same).
func (c *Client) do(ctx context.Context, spaceId string, fn func(cl fileprotov2.DRPCFileV2Client) error) error {
	return c.doEach(ctx, fleetCall{spaceId: spaceId}, func(_ context.Context, cl fileprotov2.DRPCFileV2Client) error {
		return fn(cl)
	})
}

// doEach is do with a context per node.
func (c *Client) doEach(ctx context.Context, call fleetCall, fn func(ctx context.Context, cl fileprotov2.DRPCFileV2Client) error) error {
	peers := c.peers()
	if len(peers) == 0 {
		return ErrNoFileNodes
	}
	var lastErr error
	for _, peerId := range peers {
		dialed, err := c.callNode(ctx, peerId, call.perNode, fn)
		if err == nil {
			return nil
		}
		if dialed && call.spaceId != "" && anyauth.IsGrantDenied(err) {
			if c.onWriteDenied != nil {
				c.onWriteDenied(peerId, call.spaceId)
			}
			return err
		}
		passes := !dialed ||
			errors.Is(rpcerr.Unwrap(err), fileprotov2err.ErrNotResponsible) ||
			call.perNode > 0 && errors.Is(err, context.DeadlineExceeded)
		// A caller that gave up has no next node.
		if !passes || ctx.Err() != nil {
			return err
		}
		lastErr = err
	}
	return lastErr
}

// callNode runs fn on one node. dialed is false when the node could not
// be reached.
func (c *Client) callNode(ctx context.Context, peerId string, perNode time.Duration, fn func(ctx context.Context, cl fileprotov2.DRPCFileV2Client) error) (dialed bool, err error) {
	if perNode > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, perNode)
		defer cancel()
	}
	pr, err := c.pool.Get(ctx, peerId)
	if err != nil {
		return false, err
	}
	return true, pr.DoDrpc(ctx, func(conn drpc.Conn) error {
		return fn(ctx, fileprotov2.NewDRPCFileV2Client(conn))
	})
}

// Info fetches the node-level metadata (publicReadBaseUrl et al) from
// any responsible node.
func (c *Client) Info(ctx context.Context) (resp *fileprotov2.InfoResponse, err error) {
	err = c.do(ctx, "", func(cl fileprotov2.DRPCFileV2Client) error {
		resp, err = cl.Info(ctx, &fileprotov2.InfoRequest{})
		return err
	})
	return resp, err
}

// Upload requests presigned upload targets for a batch of roots.
func (c *Client) Upload(ctx context.Context, spaceId string, items []*fileprotov2.UploadRequestItem) (resp *fileprotov2.UploadResponse, err error) {
	err = c.do(ctx, spaceId, func(cl fileprotov2.DRPCFileV2Client) error {
		resp, err = cl.Upload(ctx, &fileprotov2.UploadRequest{SpaceId: spaceId, Items: items})
		return err
	})
	return resp, err
}

// RequestSign requests durable-custody receipts for a batch of roots.
func (c *Client) RequestSign(ctx context.Context, spaceId string, rootCids [][]byte) (resp *fileprotov2.RequestSignResponse, err error) {
	err = c.do(ctx, spaceId, func(cl fileprotov2.DRPCFileV2Client) error {
		resp, err = cl.RequestSign(ctx, &fileprotov2.RequestSignRequest{SpaceId: spaceId, RootCids: rootCids})
		return err
	})
	return resp, err
}

// downloadNodeTimeout bounds one node's turn in RequestDownload: a read
// waits on the answer, so a node that is down must not use up the walk.
var downloadNodeTimeout = 8 * time.Second

// RequestDownload returns a signed GET URL for one stored root. A node
// that reports the root as not its own passes the turn to the next one;
// any other per-item outcome is the error.
func (c *Client) RequestDownload(ctx context.Context, spaceId string, root cid.Cid) (url string, err error) {
	rootCid := root.Bytes()
	// No spaceId for the walk: a refused read is not a write denial.
	err = c.doEach(ctx, fleetCall{perNode: downloadNodeTimeout}, func(ctx context.Context, cl fileprotov2.DRPCFileV2Client) error {
		resp, rpcErr := cl.RequestDownload(ctx, &fileprotov2.RequestDownloadRequest{SpaceId: spaceId, RootCids: [][]byte{rootCid}})
		if rpcErr != nil {
			return rpcErr
		}
		download, code := downloadOf(resp, rootCid)
		switch code {
		case fileprotov2.ErrCode_Ok:
			url = download.GetUrl()
			return nil
		case fileprotov2.ErrCode_ErrNotResponsible:
			return fileprotov2err.ErrNotResponsible
		default:
			return fmt.Errorf("filebroker: request download %s: %s", root, code)
		}
	})
	return url, err
}

// SpaceInfo fetches quota state for a batch of spaces.
func (c *Client) SpaceInfo(ctx context.Context, spaceIds []string) (resp *fileprotov2.SpaceInfoResponse, err error) {
	err = c.do(ctx, "", func(cl fileprotov2.DRPCFileV2Client) error {
		resp, err = cl.SpaceInfo(ctx, &fileprotov2.SpaceInfoRequest{SpaceIds: spaceIds})
		return err
	})
	return resp, err
}

// quotaHedge is how long a silent node is waited for before the next one
// is asked too. A healthy node answers well within it, its own
// coordinator lookup included.
const quotaHedge = 1500 * time.Millisecond

// SpaceQuota fetches one space's quota. The fleet is asked one node
// after another, starting with the node that answered last time, and
// the first usable answer wins: a node that fails or does not take the
// space passes the turn at once, a silent one after quotaHedge. With no
// usable answer it returns an unusable one, if a node gave any.
func (c *Client) SpaceQuota(ctx context.Context, spaceId string, usable func(*fileprotov2.SpaceQuota) bool) (*fileprotov2.SpaceQuota, error) {
	return c.quotaFrom(ctx, usable, func(ctx context.Context, peerId string) (*fileprotov2.SpaceQuota, error) {
		return c.askQuota(ctx, peerId, spaceId)
	})
}

// quotaFrom walks the fleet with ask and remembers the node that gave a
// usable answer.
func (c *Client) quotaFrom(
	ctx context.Context,
	usable func(*fileprotov2.SpaceQuota) bool,
	ask func(ctx context.Context, peerId string) (*fileprotov2.SpaceQuota, error),
) (*fileprotov2.SpaceQuota, error) {
	peers := c.peers()
	if len(peers) == 0 {
		return nil, ErrNoFileNodes
	}
	c.quotaMu.Lock()
	peers = peerFirst(peers, c.quotaPeer)
	c.quotaMu.Unlock()
	quota, peerId, err := hedgeQuota(ctx, peers, quotaHedge, ask, usable)
	if err == nil && usable(quota) {
		c.quotaMu.Lock()
		c.quotaPeer = peerId
		c.quotaMu.Unlock()
	}
	return quota, err
}

// peerFirst returns peers with first, when it is one of them, in front.
func peerFirst(peers []string, first string) []string {
	i := slices.Index(peers, first)
	if i <= 0 {
		return peers
	}
	out := make([]string, 0, len(peers))
	out = append(out, first)
	out = append(out, peers[:i]...)
	return append(out, peers[i+1:]...)
}

// askQuota asks one node. SpaceInfo reports a misrouted space per item.
func (c *Client) askQuota(ctx context.Context, peerId, spaceId string) (*fileprotov2.SpaceQuota, error) {
	pr, err := c.pool.Get(ctx, peerId)
	if err != nil {
		return nil, err
	}
	var resp *fileprotov2.SpaceInfoResponse
	err = pr.DoDrpc(ctx, func(conn drpc.Conn) error {
		var rpcErr error
		resp, rpcErr = fileprotov2.NewDRPCFileV2Client(conn).SpaceInfo(ctx, &fileprotov2.SpaceInfoRequest{SpaceIds: []string{spaceId}})
		return rpcErr
	})
	if err != nil {
		return nil, rpcerr.Unwrap(err)
	}
	quota, code := spaceQuotaOf(resp, spaceId)
	switch code {
	case fileprotov2.ErrCode_Ok:
		return quota, nil
	case fileprotov2.ErrCode_ErrNotResponsible:
		return nil, fileprotov2err.ErrNotResponsible
	default:
		return nil, fmt.Errorf("filebroker: space info %s: %s", spaceId, code)
	}
}

// hedgeQuota asks the peers in order and returns the first usable answer
// with the peer that gave it. The next peer is asked as soon as one
// answers without a usable quota, and after hedge while the ones asked
// stay silent. Failing a usable answer it returns an unusable one;
// failing that an error, which is ErrNotResponsible only when every
// peer refused the space.
func hedgeQuota(
	ctx context.Context,
	peers []string,
	hedge time.Duration,
	ask func(ctx context.Context, peerId string) (*fileprotov2.SpaceQuota, error),
	usable func(*fileprotov2.SpaceQuota) bool,
) (*fileprotov2.SpaceQuota, string, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type answer struct {
		peerId string
		quota  *fileprotov2.SpaceQuota
		err    error
	}
	answers := make(chan answer, len(peers))
	asked := 0
	askNext := func() {
		peerId := peers[asked]
		asked++
		go func() {
			quota, err := ask(ctx, peerId)
			answers <- answer{peerId, quota, err}
		}()
	}
	askNext()
	timer := time.NewTimer(hedge)
	defer timer.Stop()

	var (
		unusable     *fileprotov2.SpaceQuota
		unusablePeer string
		failure      error
	)
	for answered := 0; answered < len(peers); {
		select {
		case a := <-answers:
			answered++
			switch {
			case a.err == nil && usable(a.quota):
				return a.quota, a.peerId, nil
			case a.err == nil:
				unusable, unusablePeer = a.quota, a.peerId
			case failure == nil || errors.Is(failure, fileprotov2err.ErrNotResponsible):
				failure = a.err
			}
		case <-timer.C:
		}
		if asked < len(peers) {
			askNext()
			timer.Reset(hedge)
		}
	}
	if unusable != nil {
		return unusable, unusablePeer, nil
	}
	return nil, "", failure
}

// spaceQuotaOf picks spaceId's result out of a SpaceInfo response.
func spaceQuotaOf(resp *fileprotov2.SpaceInfoResponse, spaceId string) (*fileprotov2.SpaceQuota, fileprotov2.ErrCode) {
	for _, res := range resp.GetResults() {
		if res.GetSpaceId() != spaceId {
			continue
		}
		if res.GetCode() == fileprotov2.ErrCode_Ok && res.GetQuota() == nil {
			return nil, fileprotov2.ErrCode_ErrUnexpected
		}
		return res.GetQuota(), res.GetCode()
	}
	return nil, fileprotov2.ErrCode_ErrUnexpected
}

// putStallTimeout aborts a presigned upload that moves no byte and
// gets no answer for this long: an upload has no overall deadline worth
// the name (size and uplink vary by orders of magnitude), so progress is
// what is bounded.
var putStallTimeout = time.Minute

// progressReader stamps every read so a watchdog can tell a slow
// transfer from a dead one.
type progressReader struct {
	r    io.Reader
	last atomic.Int64 // unix nanos of the last read
}

func (p *progressReader) Read(b []byte) (int, error) {
	n, err := p.r.Read(b)
	p.last.Store(time.Now().UnixNano())
	return n, err
}

// Put performs the presigned upload: the exact body bytes, provider
// fields sent verbatim as headers, Content-Length set explicitly (the
// presign enforces the cap server-side; we fail fast locally). A
// transfer stalled for putStallTimeout is aborted.
func (c *Client) Put(ctx context.Context, up *fileprotov2.PresignedUpload, body io.Reader, size int64) error {
	if up == nil || up.Url == "" {
		return errors.New("filebroker: empty presigned upload")
	}
	if up.MaxContentLength > 0 && uint64(size) > up.MaxContentLength {
		return fmt.Errorf("filebroker: body %d bytes exceeds presign cap %d", size, up.MaxContentLength)
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	pr := &progressReader{r: body}
	pr.last.Store(time.Now().UnixNano())
	stall := putStallTimeout
	go func() {
		tick := time.NewTicker(stall / 4)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				if time.Since(time.Unix(0, pr.last.Load())) > stall {
					cancel(ErrPutStalled)
					return
				}
			}
		}
	}()
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, up.Url, pr)
	if err != nil {
		return err
	}
	req.ContentLength = size
	for _, f := range up.Fields {
		req.Header.Set(f.Key, f.Value)
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		if cause := context.Cause(ctx); errors.Is(cause, ErrPutStalled) {
			return cause
		}
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("filebroker: presigned PUT: %d %s", resp.StatusCode, string(msg))
	}
	return nil
}

// VerifyReceipt validates a durable-custody receipt for (spaceId,
// root, objectSize) against this network's fleet key and returns the
// networkSign row value ("{fileNetworkId}/{base64(signature)}").
func (c *Client) VerifyReceipt(rcpt *fileprotov2.NetworkSignReceipt, spaceId string, root cid.Cid, objectSize uint64) (string, error) {
	return VerifyReceipt(rcpt, VerifyParams{
		NetworkId:     c.networkId,
		SpaceId:       spaceId,
		Root:          root,
		ObjectSize:    objectSize,
		FileNetworkId: c.fileNetworkId(),
	})
}

// downloadOf picks rootCid's result out of a RequestDownload response.
// An Ok result with no URL, and a root the node left out, are no answer.
func downloadOf(resp *fileprotov2.RequestDownloadResponse, rootCid []byte) (*fileprotov2.SignedDownload, fileprotov2.ErrCode) {
	i := slices.IndexFunc(resp.GetResults(), func(res *fileprotov2.RequestDownloadResult) bool {
		return bytes.Equal(res.GetRootCid(), rootCid)
	})
	if i < 0 {
		return nil, fileprotov2.ErrCode_ErrUnexpected
	}
	res := resp.GetResults()[i]
	if res.GetCode() == fileprotov2.ErrCode_Ok && res.GetDownload().GetUrl() == "" {
		return nil, fileprotov2.ErrCode_ErrUnexpected
	}
	return res.GetDownload(), res.GetCode()
}
