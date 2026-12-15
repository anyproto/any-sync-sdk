package anysyncx

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/anyproto/any-sync/app"
	anyauth "github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/auth/authproto"
	"github.com/anyproto/any-sync/commonspace/spacepayloads"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/consensus/consensusproto"
	anynet "github.com/anyproto/any-sync/net"
	"github.com/anyproto/any-sync/net/pool"
	"github.com/anyproto/any-sync/net/rpc/rpcerr"
	"github.com/anyproto/any-sync/node/nodeclient"
	"github.com/anyproto/any-sync/nodeconf"
	"storj.io/drpc"

	"github.com/anyproto/any-sync-sdk/space"
)

// NodeClient is any-sync's node client with the read of a space header.
type NodeClient interface {
	nodeclient.NodeClient
	// SpaceHeader returns the header the nodes serve for spaceId, as
	// they sent it.
	SpaceHeader(ctx context.Context, spaceId string) (*spacesyncproto.RawSpaceHeaderWithId, error)
}

// nodePullTimeout is the time one node has to serve SpaceHeader.
const nodePullTimeout = 5 * time.Second

type nodeClient struct {
	nodeclient.NodeClient
	pool          pool.Pool
	nodeConf      nodeconf.Service
	canWrite      func(perm authproto.Permission, spaceId string) bool
	onWriteDenied func(peerId string, perm authproto.Permission, spaceId string)
	// turn is the time each node has to serve SpaceHeader.
	turn time.Duration
}

func (c *nodeClient) Init(a *app.App) error {
	c.pool = a.MustComponent(pool.CName).(pool.Pool)
	c.nodeConf = a.MustComponent(nodeconf.CName).(nodeconf.Service)
	return c.NodeClient.Init(a)
}

// SpaceHeader asks the nodes responsible for spaceId one after another:
// a node the space has not reached answers that it is missing. Each
// node has its own turn: one that does not answer in time is passed
// over, and the next is asked. The error is
// spacesyncproto.ErrSpaceMissing when each of them says the space is
// missing, anynet.ErrUnableToConnect when one of them is out of reach,
// with the error of a caller's context that ended in its chain, and the
// error of a node that failed in another way.
func (c *nodeClient) SpaceHeader(ctx context.Context, spaceId string) (*spacesyncproto.RawSpaceHeaderWithId, error) {
	nodeIds := c.nodeConf.NodeIds(spaceId)
	var answer error
	reached := 0
	for _, nodeId := range nodeIds {
		res, dialled, err := c.pullFrom(ctx, nodeId, spaceId)
		if !dialled {
			continue
		}
		reached++
		if err == nil {
			return res.GetPayload().GetSpaceHeader(), nil
		}
		if err = rpcerr.Unwrap(err); answer == nil || !errors.Is(err, spacesyncproto.ErrSpaceMissing) {
			answer = err
		}
	}
	if answer == nil || reached < len(nodeIds) {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("%w: %w", anynet.ErrUnableToConnect, err)
		}
		return nil, anynet.ErrUnableToConnect
	}
	return nil, answer
}

// pullFrom pulls spaceId from one node within that node's turn. dialled
// is false when the node was not reached.
func (c *nodeClient) pullFrom(ctx context.Context, nodeId, spaceId string) (res *spacesyncproto.SpacePullResponse, dialled bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, c.turn)
	defer cancel()
	p, err := c.pool.Get(ctx, nodeId)
	if err != nil {
		return nil, false, err
	}
	err = p.DoDrpc(ctx, func(conn drpc.Conn) (e error) {
		res, e = spacesyncproto.NewDRPCSpaceSyncClient(conn).SpacePull(ctx, &spacesyncproto.SpacePullRequest{Id: spaceId})
		return e
	})
	return res, true, err
}

func (c *nodeClient) AclAddRecord(ctx context.Context, spaceId string, rec *consensusproto.RawRecord) (recWithId *consensusproto.RawRecordWithId, err error) {
	if c.canWrite != nil && !c.canWrite(authproto.Permission_SyncWrite, spaceId) {
		return nil, space.ErrPlanRequired
	}
	data, err := rec.MarshalVT()
	if err != nil {
		return nil, err
	}
	p, err := c.pool.GetOneOf(ctx, c.nodeConf.NodeIds(spaceId))
	if err != nil {
		return nil, err
	}
	err = p.DoDrpc(ctx, func(conn drpc.Conn) error {
		res, callErr := spacesyncproto.NewDRPCSpaceSyncClient(conn).AclAddRecord(ctx, &spacesyncproto.AclAddRecordRequest{
			SpaceId: spaceId,
			Payload: data,
		})
		if callErr != nil {
			return rpcerr.Unwrap(callErr)
		}
		recWithId = &consensusproto.RawRecordWithId{
			Payload: res.Payload,
			Id:      res.RecordId,
		}
		return nil
	})
	if anyauth.IsGrantDenied(err) {
		if c.onWriteDenied != nil {
			c.onWriteDenied(p.Id(), authproto.Permission_SyncWrite, spaceId)
		}
		return nil, space.ErrPlanRequired
	}
	return recWithId, err
}

// SpaceHeader reads the header of spaceId from the nodes and stores
// nothing: the device need not hold the space. A space id is the hash
// of its header, so a header of another space is refused.
func (a *App) SpaceHeader(ctx context.Context, spaceId string) (*spacesyncproto.SpaceHeader, error) {
	served, err := a.nodes.SpaceHeader(ctx, spaceId)
	if err != nil {
		return nil, fmt.Errorf("anysyncx: space header %q: %w", spaceId, err)
	}
	raw := &spacesyncproto.RawSpaceHeaderWithId{RawHeader: served.GetRawHeader(), Id: spaceId}
	if _, err := spacepayloads.ValidateSpaceHeader(raw, nil, nil, nil); err != nil {
		return nil, fmt.Errorf("anysyncx: space header %q: %w", spaceId, err)
	}
	return DecodeSpaceHeader(raw.RawHeader), nil
}

func newNodeClient(
	canWrite func(perm authproto.Permission, spaceId string) bool,
	onWriteDenied func(peerId string, perm authproto.Permission, spaceId string),
) *nodeClient {
	return &nodeClient{
		NodeClient:    nodeclient.New(),
		canWrite:      canWrite,
		onWriteDenied: onWriteDenied,
		turn:          nodePullTimeout,
	}
}

// DecodeSpaceHeader parses a raw space header as storage and the wire
// carry it; nil when it does not parse.
func DecodeSpaceHeader(rawHeader []byte) *spacesyncproto.SpaceHeader {
	var raw spacesyncproto.RawSpaceHeader
	if err := raw.UnmarshalVT(rawHeader); err != nil {
		return nil
	}
	hdr := &spacesyncproto.SpaceHeader{}
	if err := hdr.UnmarshalVT(raw.SpaceHeader); err != nil {
		return nil
	}
	return hdr
}
