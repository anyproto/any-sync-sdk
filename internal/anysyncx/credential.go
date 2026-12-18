package anysyncx

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anyproto/any-sync/app"
	anyauth "github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/auth/authproto"
	"github.com/anyproto/any-sync/commonspace/credentialprovider"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/coordinator/coordinatorclient"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	anynet "github.com/anyproto/any-sync/net"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/node/nodeclient"
	"github.com/anyproto/any-sync/nodeconf"

	"github.com/anyproto/any-sync-sdk/space"
)

const (
	// signRetryMin and signRetryMax bound the wait before the
	// coordinator is asked again to sign a child space it refused: the
	// wait starts at the first and doubles up to the second.
	signRetryMin = time.Minute
	signRetryMax = time.Hour
)

// signRetryTest holds the bounds a test set in place of signRetryMin
// and signRetryMax.
var signRetryTest atomic.Pointer[[2]time.Duration]

// ErrSpaceLocalOnly: a local-only space never asks the coordinator for
// a receipt.
var ErrSpaceLocalOnly = errors.New("anysyncx: space is local-only")

// credentialProvider obtains space receipts from the coordinator via
// SpaceSign. Required by any-sync when joining or pushing spaces.
// Local-only spaces are refused — a receipt exists only to push, and a
// local-only space must never be pushed (defense in depth; their inert
// peer manager already keeps the push path unreachable).
//
// Head sync asks for a receipt on every round and for every node that
// lacks the space. A child space the coordinator refused to sign would
// repeat that question for as long as it stays refused, so its pushes
// fail with the stored answer until the wait is over.
//
// The coordinator signs a child only under a parent the network holds.
// A parent the account owns reaches the network when one of its devices
// pushes it, so a child of a parent the account owns, or may own, is
// not asked for before a tree node holds the parent: one answered a
// head-sync round of it, or serves the space to a pull. The nodes are
// asked by the pushes of a waiting child until they answer, on each
// request made now, and by ProbeAwaitedParent.
//
// A child whose row reads deleted gets no receipt: signed, it would be
// pushed and listed under its parent again. Another device of the
// account can delete a child this device still holds.
type credentialProvider struct {
	coordClient coordinatorclient.CoordinatorClient
	nodes       NodeClient
	nodeConf    nodeconf.Service
	localOnly   *localOnlySpaces
	canWrite    func(perm authproto.Permission, spaceId string) bool
	onDenied    func(spaceId string)

	// onChildSign is told each answer of the coordinator to a request
	// to sign a child space: the check the child failed, RefusalNone
	// when it was signed.
	onChildSign atomic.Pointer[func(ctx context.Context, spaceId string, refusal space.Refusal)]
	// recorded reads the row the index holds for a child space: its
	// refusal, and whether it reads deleted; ok is false for a space
	// with no row. The row is shared by the account's devices and
	// outlives the process; the waits below are this process's own.
	recorded atomic.Pointer[func(spaceId string) (refusal space.Refusal, deleted, ok bool)]

	// own reports a space the account owns, or may own, by its row: one
	// the network holds only once a device of the account pushed it.
	// This device need not store it.
	own atomic.Pointer[func(spaceId string) bool]
	// kick starts a head-sync round of the given spaces.
	kick func(spaceIds []string)

	now func() time.Time

	mu      sync.Mutex
	refused map[string]*signRefusal
	// onNetwork holds the spaces a tree node held in this run: one
	// answered a head-sync round of the space, or served it.
	onNetwork map[string]struct{}
	// awaiting maps a parent the network does not hold yet to the
	// children whose sign waits for it: true once the nodes answered a
	// push of the child that they miss the parent.
	awaiting map[string]map[string]bool
}

func (c *credentialProvider) Init(a *app.App) error {
	c.coordClient = a.MustComponent(coordinatorclient.CName).(coordinatorclient.CoordinatorClient)
	c.nodes = a.MustComponent(nodeclient.CName).(NodeClient)
	c.nodeConf, _ = a.Component(nodeconf.CName).(nodeconf.Service)
	return nil
}

func (c *credentialProvider) Name() string { return credentialprovider.CName }

func (c *credentialProvider) GetCredential(ctx context.Context, header *spacesyncproto.RawSpaceHeaderWithId) ([]byte, error) {
	return c.sign(ctx, header, false)
}

// sign asks the coordinator for the receipt of header. With now it
// asks whatever wait a refusal started.
func (c *credentialProvider) sign(ctx context.Context, header *spacesyncproto.RawSpaceHeaderWithId, now bool) ([]byte, error) {
	if c.localOnly.has(header.Id) {
		return nil, fmt.Errorf("%w: refusing coordinator receipt for %s", ErrSpaceLocalOnly, header.Id)
	}
	hdr := DecodeSpaceHeader(header.RawHeader)
	child := hdr != nil && hdr.ParentSpaceId != ""
	var (
		recorded space.Refusal
		known    bool
	)
	if child {
		var deleted bool
		if fn := c.recorded.Load(); fn != nil {
			recorded, deleted, known = (*fn)(header.Id)
		}
		if deleted {
			return nil, fmt.Errorf("anysyncx: space %s: %w", header.Id, space.ErrSpaceDeleted)
		}
	}
	isP2PTarget := false
	if targetPeer := peer.CtxPeerAddr(ctx); targetPeer != "" && c.nodeConf != nil && len(c.nodeConf.NodeTypes(targetPeer)) == 0 {
		isP2PTarget = true
	}
	canWrite := c.canWrite == nil || c.canWrite(authproto.Permission_SyncWrite, header.Id)
	if !isP2PTarget && !canWrite {
		return nil, space.ErrPlanRequired
	}
	if child && !now {
		if err := c.waiting(header.Id, recorded, known); err != nil {
			return nil, err
		}
	}
	if isP2PTarget && !canWrite {
		return nil, nil
	}
	// A child refused for a deleted parent does not wait for it: the
	// coordinator answers for that parent.
	if child && recorded != space.RefusalParentDeleted {
		if err := c.awaitsParent(ctx, header.Id, hdr.ParentSpaceId, now); err != nil {
			return nil, fmt.Errorf("anysyncx: space %s: %w", header.Id, err)
		}
	}
	receipt, err := c.coordClient.SpaceSign(ctx, coordinatorclient.SpaceSignPayload{
		SpaceId:     header.Id,
		SpaceHeader: header.RawHeader,
	})
	if anyauth.IsGrantDenied(err) {
		if c.onDenied != nil {
			c.onDenied(header.Id)
		}
		return nil, space.ErrPlanRequired
	}
	if child {
		c.answered(ctx, header.Id, err)
	}
	if err != nil {
		return nil, err
	}
	return receipt.MarshalVT()
}

// awaitsParent returns the error the sign of the child spaceId fails
// with while it waits for the network to hold its parent, nil when it
// does not wait, and notes the child for networkHolds. A push asks the
// nodes for the parent until they answer, and a request made now asks
// each time: a parent they hold is not waited for, and nodes that give
// no answer fail the sign with anynet.ErrUnableToConnect.
func (c *credentialProvider) awaitsParent(ctx context.Context, spaceId, parentSpaceId string, now bool) error {
	if c.holds(parentSpaceId) {
		return nil
	}
	own := c.own.Load()
	if own == nil || !(*own)(parentSpaceId) {
		return nil
	}
	c.mu.Lock()
	if _, ok := c.onNetwork[parentSpaceId]; ok {
		c.mu.Unlock()
		return nil
	}
	children := c.awaiting[parentSpaceId]
	if children == nil {
		children = make(map[string]bool)
		c.awaiting[parentSpaceId] = children
	}
	answered := children[spaceId]
	children[spaceId] = answered
	c.mu.Unlock()
	if now || !answered {
		switch err := c.askNodes(ctx, parentSpaceId); {
		case err == nil:
			// This child is being signed: only the others get a round.
			c.mu.Lock()
			delete(c.awaiting[parentSpaceId], spaceId)
			c.mu.Unlock()
			c.networkHolds(parentSpaceId)
			return nil
		case !errors.Is(err, spacesyncproto.ErrSpaceMissing):
			return fmt.Errorf("no answer of the nodes for its parent %s: %w", parentSpaceId, err)
		}
		c.mu.Lock()
		// A parent that arrived meanwhile has no wait to mark.
		if children := c.awaiting[parentSpaceId]; children != nil {
			children[spaceId] = true
		}
		c.mu.Unlock()
	}
	return fmt.Errorf("the network does not hold its parent %s yet: %w",
		parentSpaceId, coordinatorproto.ErrParentSpaceNotAvailable)
}

// askNodes pulls spaceId from the nodes, as a joining device does, and
// keeps nothing of the answer: nil when one of them serves the space,
// spacesyncproto.ErrSpaceMissing when they answer that they miss it.
// Any other outcome is no answer and reads anynet.ErrUnableToConnect.
// Each node has its own time to answer (nodePullTimeout).
func (c *credentialProvider) askNodes(ctx context.Context, spaceId string) error {
	if c.nodes == nil {
		return spacesyncproto.ErrSpaceMissing
	}
	_, err := c.nodes.SpaceHeader(ctx, spaceId)
	if err == nil || errors.Is(err, spacesyncproto.ErrSpaceMissing) || errors.Is(err, anynet.ErrUnableToConnect) {
		return err
	}
	return fmt.Errorf("%w: %w", anynet.ErrUnableToConnect, err)
}

func (c *credentialProvider) holds(spaceId string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.onNetwork[spaceId]
	return ok
}

// awaited reports that the sign of a child waits for spaceId.
func (c *credentialProvider) awaited(spaceId string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.awaiting[spaceId]) > 0
}

// networkHolds records that a tree node holds spaceId, and starts a
// round of the children that waited for it.
func (c *credentialProvider) networkHolds(spaceId string) {
	c.mu.Lock()
	if _, ok := c.onNetwork[spaceId]; ok {
		c.mu.Unlock()
		return
	}
	c.onNetwork[spaceId] = struct{}{}
	children := slices.Collect(maps.Keys(c.awaiting[spaceId]))
	delete(c.awaiting, spaceId)
	c.mu.Unlock()
	if len(children) > 0 && c.kick != nil {
		c.kick(children)
	}
}

// waiting returns the refusal to fail a push of the child spaceId with
// instead of asking the coordinator, nil to ask. recorded is the
// refusal on its row, known false when it has none. A refusal the index
// no longer holds is over, and its wait with it. A child the index
// holds as refused for a parent that cannot be one, or that is deleted,
// is asked about only on request. Any other refusal is asked about
// again once its wait is over; a restart starts with no wait, and so
// does a row that names another refusal than the wait: the coordinator
// answered another device since.
func (c *credentialProvider) waiting(spaceId string, recorded space.Refusal, known bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if known {
		switch recorded {
		case space.RefusalNone:
			delete(c.refused, spaceId)
			return nil
		case space.RefusalParentInvalid:
			return coordinatorproto.ErrParentSpaceInvalid
		case space.RefusalParentDeleted:
			return coordinatorproto.ErrParentSpaceDeleted
		}
	}
	r := c.refused[spaceId]
	if r != nil && known && refusalOf(r.err) != recorded {
		delete(c.refused, spaceId)
		return nil
	}
	if r == nil || (!r.next.IsZero() && !c.now().Before(r.next)) {
		return nil
	}
	return r.err
}

// answered records the coordinator's answer to a request to sign the
// child spaceId. An error that names no failed check is no answer: the
// coordinator was not reached, or failed.
func (c *credentialProvider) answered(ctx context.Context, spaceId string, err error) {
	refusal := refusalOf(err)
	if err != nil && refusal == space.RefusalNone {
		return
	}
	c.mu.Lock()
	if refusal == space.RefusalNone {
		delete(c.refused, spaceId)
	} else {
		r := c.refused[spaceId]
		if r == nil {
			r = &signRefusal{}
			c.refused[spaceId] = r
		}
		r.err = err
		lo, hi := signRetryBounds()
		r.wait = min(max(r.wait*2, lo), hi)
		r.next = c.now().Add(r.wait)
		if refusal == space.RefusalParentInvalid || refusal == space.RefusalParentDeleted {
			// A header does not change, and a deleted parent stays
			// deleted: asked about again only on request.
			r.next = time.Time{}
		}
	}
	c.mu.Unlock()
	if fn := c.onChildSign.Load(); fn != nil {
		(*fn)(ctx, spaceId, refusal)
	}
}

func newCredentialProvider(localOnly *localOnlySpaces) *credentialProvider {
	return &credentialProvider{
		localOnly: localOnly,
		now:       time.Now,
		refused:   make(map[string]*signRefusal),
		onNetwork: make(map[string]struct{}),
		awaiting:  make(map[string]map[string]bool),
	}
}

// refusalOf names the check behind the coordinator's refusal to sign a
// child space; RefusalNone for nil and for any other error.
func refusalOf(err error) space.Refusal {
	switch {
	case errors.Is(err, coordinatorproto.ErrParentSpaceNotAvailable):
		return space.RefusalParentNotAvailable
	case errors.Is(err, coordinatorproto.ErrParentSpaceInvalid):
		return space.RefusalParentInvalid
	case errors.Is(err, coordinatorproto.ErrParentPermissionDenied):
		return space.RefusalParentPermissionDenied
	case errors.Is(err, coordinatorproto.ErrChildSpacesLimitReached):
		return space.RefusalChildLimitReached
	case errors.Is(err, coordinatorproto.ErrParentSpaceDeleted):
		return space.RefusalParentDeleted
	case errors.Is(err, coordinatorproto.ErrSpaceLimitReached):
		return space.RefusalSpaceLimitReached
	}
	return space.RefusalNone
}

// SetSignRetryForTest overrides the bounds of the wait before a refused
// child space is asked for again and returns a func that restores
// them. Test seam.
func SetSignRetryForTest(lo, hi time.Duration) (restore func()) {
	prev := signRetryTest.Swap(&[2]time.Duration{lo, hi})
	return func() { signRetryTest.Store(prev) }
}

// signRetryBounds returns the bounds of that wait in use.
func signRetryBounds() (lo, hi time.Duration) {
	if b := signRetryTest.Load(); b != nil {
		return b[0], b[1]
	}
	return signRetryMin, signRetryMax
}

// signRefusal is the last refusal of one child space.
type signRefusal struct {
	err  error
	wait time.Duration
	// next is when the coordinator is asked again; zero means only on
	// request.
	next time.Time
}

// OnChildSign registers fn for each answer of the coordinator to a
// request to sign a child space: the check the child failed,
// RefusalNone when it was signed. recorded reads the row the index
// holds for a space: its refusal and whether it reads deleted, ok false
// when it has no row. Both run on the push path.
func (a *App) OnChildSign(
	fn func(ctx context.Context, spaceId string, refusal space.Refusal),
	recorded func(spaceId string) (refusal space.Refusal, deleted, ok bool),
) {
	a.cred.onChildSign.Store(&fn)
	a.cred.recorded.Store(&recorded)
}

// SetOwnFn registers what tells whether the account owns, or may own,
// a space. The sign of a child of such a space waits for a tree node to
// hold the parent.
func (a *App) SetOwnFn(fn func(spaceId string) bool) {
	a.cred.own.Store(&fn)
}

// ProbeAwaitedParent pulls spaceId from the nodes when the sign of a
// child waits for it, and starts that sign when one of them holds the
// space. A parent this device does not store has no head-sync round to
// tell.
func (a *App) ProbeAwaitedParent(ctx context.Context, spaceId string) {
	if a.cred.awaited(spaceId) && a.cred.askNodes(ctx, spaceId) == nil {
		a.cred.networkHolds(spaceId)
	}
}

// nodeAnswered is told every head-sync round of spaceId a peer
// answered. A round with a tree node of the space means the network
// holds the space and is in reach.
func (a *App) nodeAnswered(spaceId, peerId string) {
	if a.nodeConf == nil || !slices.Contains(a.nodeConf.NodeIds(spaceId), peerId) {
		return
	}
	a.treeNodeAnswered(spaceId)
}

func (a *App) treeNodeAnswered(spaceId string) {
	if a.cred != nil {
		a.cred.networkHolds(spaceId)
	}
	if fn := a.onNodeRound.Load(); fn != nil {
		(*fn)(spaceId)
	}
}

// OnNodeRound registers fn for every head-sync round of a space that
// one of its tree nodes answered: the network is in reach for it. fn
// runs on the sync path.
func (a *App) OnNodeRound(fn func(spaceId string)) {
	a.onNodeRound.Store(&fn)
}

// NodeAnsweredForTest stands for a head-sync round of spaceId that one
// of its tree nodes answered. Test seam.
func (a *App) NodeAnsweredForTest(spaceId string) { a.treeNodeAnswered(spaceId) }

// SignSpace asks the coordinator to sign spaceId now, whatever wait a
// refusal started, and returns its answer. A signed space is pushed by
// a sync round started in the background.
func (a *App) SignSpace(ctx context.Context, spaceId string) error {
	header, err := a.storedHeader(ctx, spaceId)
	if err != nil {
		return err
	}
	if _, err := a.cred.sign(ctx, header, true); err != nil {
		return err
	}
	a.sync.SyncSpaces([]string{spaceId})
	return nil
}

// storedHeader reads the header of spaceId from its storage.
func (a *App) storedHeader(ctx context.Context, spaceId string) (*spacesyncproto.RawSpaceHeaderWithId, error) {
	h, err := a.GetSpace(ctx, spaceId)
	if err != nil {
		return nil, err
	}
	state, err := h.Inner().Storage().StateStorage().GetState(ctx)
	if err != nil {
		return nil, err
	}
	return &spacesyncproto.RawSpaceHeaderWithId{RawHeader: state.SpaceHeader, Id: state.SpaceId}, nil
}

// PushCredentialForTest asks for the receipt of spaceId as a push of
// the space to a node that lacks it does. Test seam.
func (a *App) PushCredentialForTest(ctx context.Context, spaceId string) error {
	header, err := a.storedHeader(ctx, spaceId)
	if err != nil {
		return err
	}
	_, err = a.cred.GetCredential(ctx, header)
	return err
}
