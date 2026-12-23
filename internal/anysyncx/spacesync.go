package anysyncx

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/app/logger"
	"github.com/anyproto/any-sync/auth/authproto"
	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/object/tree/treechangeproto"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/commonspace/sync/objectsync/objectmessages"
	"github.com/anyproto/any-sync/consensus/consensusproto"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/net/rpc/server"
	"github.com/anyproto/any-sync/net/secureservice"
	"github.com/anyproto/any-sync/net/streampool"
	"github.com/anyproto/any-sync/net/streampool/streamhandler"
	"github.com/anyproto/any-sync/net/transport"
	"github.com/anyproto/any-sync/nodeconf"
	"go.uber.org/zap"
	"storj.io/drpc"

	"github.com/anyproto/any-sync-sdk/internal/logx"
)

var streamLog = logger.NewNamed("anysyncx.streamhandler")

// Head-sync failures log once a minute per space.
var kickLog, resyncLog, headUpdateLog logx.EveryKey

// SpaceSyncHandlerCName is registered as our app component name. Has
// to be unique across the app — any-sync's commonspace registers
// itself as a server-side handler for the same DRPC service, but the
// component-name registry needs distinct keys.
const spaceSyncHandlerCName = "client.spacesynchandler"

// servedCall is one inbound peer call admitted into a runtime. The
// runtime's close waits for release; ctx ends when that close starts and
// when release runs, so it is for work that ends with the call.
type servedCall struct {
	sp      commonspace.Space
	ctx     context.Context
	release func()
}

// spaceSyncHandler dispatches incoming sync DRPC requests from sync
// nodes to the right commonspace.Space. Spaces are registered/
// unregistered as the cache loads/closes them.
//
// Holds a reference to the App's HeadCache so HeadSync can answer
// the common full-range fast path without touching the (possibly
// evicted) commonspace.
type spaceSyncHandler struct {
	spacesyncproto.DRPCSpaceSyncUnimplementedServer

	mu sync.RWMutex
	// runtimes is the callback table: a space id maps to its runtime
	// from the start of the commonspace's Init to the end of its close.
	// Only a published runtime serves calls.
	runtimes   map[string]*spaceRuntime
	streamPool streampool.StreamPool
	headCache  *HeadCache

	// app is the back-reference used by the peer-facing handlers
	// (SpacePull / SpacePush) that must load spaces through the cache.
	// Wired right after app start; nil for the brief boot window —
	// handlers treat that as "space missing" and the peer retries.
	app atomic.Pointer[App]
}

func newSpaceSyncHandler() *spaceSyncHandler {
	return &spaceSyncHandler{runtimes: make(map[string]*spaceRuntime)}
}

func (h *spaceSyncHandler) Init(a *app.App) error {
	h.streamPool = a.MustComponent(streampool.CName).(streampool.StreamPool)
	srv := a.MustComponent(server.CName).(server.DRPCServer)
	return spacesyncproto.DRPCRegisterSpaceSync(srv, h)
}

func (h *spaceSyncHandler) Name() string { return spaceSyncHandlerCName }

// put enters a loading runtime in the table.
func (h *spaceSyncHandler) put(r *spaceRuntime) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.runtimes[r.id] = r
}

// remove drops a closed runtime from the table.
func (h *spaceSyncHandler) remove(r *spaceRuntime) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.runtimes[r.id] == r {
		delete(h.runtimes, r.id)
	}
}

// markAllClosing marks every runtime as closing; the cache close follows.
func (h *spaceSyncHandler) markAllClosing() {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for _, r := range h.runtimes {
		r.closing.Store(true)
	}
}

// runtime returns spaceId's runtime in any state, nil when it has none.
func (h *spaceSyncHandler) runtime(spaceId string) *spaceRuntime {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.runtimes[spaceId]
}

// runtimeIds snapshots the ids of the runtimes in any state.
func (h *spaceSyncHandler) runtimeIds() []string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return slices.Collect(maps.Keys(h.runtimes))
}

// publishedRuntimes snapshots the runtimes that serve calls.
func (h *spaceSyncHandler) publishedRuntimes() []*spaceRuntime {
	h.mu.RLock()
	defer h.mu.RUnlock()
	out := make([]*spaceRuntime, 0, len(h.runtimes))
	for _, r := range h.runtimes {
		if r.published() {
			out = append(out, r)
		}
	}
	return out
}

// RegisteredSpaceIds returns a snapshot for the stream-handler
// subscription preamble. Local-only spaces are excluded: the preamble
// goes out on every stream (node and LAN peer alike), and a local-only
// space must never be advertised to anyone.
func (h *spaceSyncHandler) RegisteredSpaceIds() []string {
	rts := h.publishedRuntimes()
	ids := make([]string, 0, len(rts))
	for _, r := range rts {
		if !h.isLocalOnly(r.id) {
			ids = append(ids, r.id)
		}
	}
	return ids
}

// hold admits a call that only hands work to spaceId's published
// runtime: the runtime's close waits for release.
func (h *spaceSyncHandler) hold(ctx context.Context, spaceId string) (sp commonspace.Space, release func(), err error) {
	r := h.runtime(spaceId)
	if r == nil {
		return nil, nil, fmt.Errorf("anysyncx: space %s not registered", spaceId)
	}
	if release, err = r.hold(ctx, false); err != nil {
		return nil, nil, err
	}
	return r.cs, release, nil
}

// serve admits an inbound peer call into spaceId's published runtime
// for the whole call. A space that is loading or closing is refused,
// not waited for: the stream read loop is shared by every space.
func (h *spaceSyncHandler) serve(ctx context.Context, spaceId string) (c servedCall, err error) {
	r := h.runtime(spaceId)
	if r == nil {
		return c, fmt.Errorf("anysyncx: space %s not registered", spaceId)
	}
	callCtx, release, err := r.enter(ctx, false)
	if err != nil {
		return c, err
	}
	return servedCall{sp: r.cs, ctx: callCtx, release: release}, nil
}

// servable is serve for the RPCs that refuse local-only spaces. Those
// are device-pinned — never served even when a peer names the id
// directly (defense in depth beyond leaving them out of the exchange).
func (h *spaceSyncHandler) servable(ctx context.Context, spaceId string) (servedCall, error) {
	if h.isLocalOnly(spaceId) {
		return servedCall{}, fmt.Errorf("anysyncx: space %s not servable", spaceId)
	}
	return h.serve(ctx, spaceId)
}

// isLocalOnly consults the app's local-only set; false during the
// brief boot window before the app back-reference is installed (no
// peer RPCs are served then anyway).
func (h *spaceSyncHandler) isLocalOnly(spaceId string) bool {
	if app := h.app.Load(); app != nil {
		return app.IsLocalOnly(spaceId)
	}
	return false
}

// getSpace returns the commonspace of spaceId's published runtime.
func (h *spaceSyncHandler) getSpace(spaceId string) (commonspace.Space, error) {
	r := h.runtime(spaceId)
	if r == nil || !r.published() {
		return nil, fmt.Errorf("anysyncx: space %s not registered", spaceId)
	}
	return r.cs, nil
}

// snapshotSpaces returns the commonspaces of the published runtimes.
func (h *spaceSyncHandler) snapshotSpaces() []commonspace.Space {
	rts := h.publishedRuntimes()
	out := make([]commonspace.Space, 0, len(rts))
	for _, r := range rts {
		out = append(out, r.cs)
	}
	return out
}

// syncHeads runs a head-sync round on sp if it is still spaceId's
// published commonspace, inside its runtime.
func (h *spaceSyncHandler) syncHeads(ctx context.Context, sp commonspace.Space) error {
	r := h.runtime(sp.Id())
	if r == nil || r.cs != sp {
		return ErrSpaceClosing
	}
	return r.SyncHeads(ctx)
}

func (h *spaceSyncHandler) ObjectSyncRequestStream(msg *spacesyncproto.ObjectSyncMessage, stream spacesyncproto.DRPCSpaceSync_ObjectSyncRequestStreamStream) error {
	c, err := h.servable(stream.Context(), msg.SpaceId)
	if err != nil {
		return fmt.Errorf("anysyncx: space %s not servable", msg.SpaceId)
	}
	defer c.release()
	return c.sp.HandleStreamSyncRequest(c.ctx, msg, stream)
}

func (h *spaceSyncHandler) HeadSync(ctx context.Context, req *spacesyncproto.HeadSyncRequest) (*spacesyncproto.HeadSyncResponse, error) {
	// Refuse local-only spaces before the head-cache fast path too —
	// otherwise a peer could probe a device-pinned space's hash.
	if h.isLocalOnly(req.SpaceId) {
		return nil, spacesyncproto.ErrSpaceMissing
	}
	if resp := h.tryHeadCache(req); resp != nil {
		return resp, nil
	}
	c, err := h.serve(ctx, req.SpaceId)
	if err != nil {
		return nil, err
	}
	defer c.release()
	return c.sp.HandleRangeRequest(c.ctx, req)
}

// tryHeadCache answers the common full-range V3 probe ("what's your
// hash for this whole space?") from the HeadCache without loading
// the commonspace. Mirrors any-sync-node's tryNodeHeadSync, minus the
// V2 fallback — older diff types fall through to the deep path.
// Returns nil to signal "fall through to deep diff".
//
// Match shape: DiffType_V3, exactly one Range, Elements=false,
// From=0, To=MaxUint64. Anything else needs the real Merkle walk.
func (h *spaceSyncHandler) tryHeadCache(req *spacesyncproto.HeadSyncRequest) *spacesyncproto.HeadSyncResponse {
	if h.headCache == nil {
		return nil
	}
	if req.DiffType != spacesyncproto.DiffType_V3 {
		return nil
	}
	if len(req.Ranges) != 1 {
		return nil
	}
	r := req.Ranges[0]
	if r.Elements || r.From != 0 || r.To != math.MaxUint64 {
		return nil
	}
	hash, ok := h.headCache.Get(req.SpaceId)
	if !ok || hash == "" {
		return nil
	}
	hashB, err := hex.DecodeString(hash)
	if err != nil {
		return nil
	}
	return &spacesyncproto.HeadSyncResponse{
		DiffType: spacesyncproto.DiffType_V3,
		// Count=1 makes the requesting peer skip the per-element compare
		// step and treat this as an opaque hash batch — the same trick
		// any-sync-node uses to avoid a deep diff round-trip when the
		// hashes happen to match.
		Results: []*spacesyncproto.HeadSyncResult{{
			Hash:  hashB,
			Count: 1,
		}},
	}
}

func (h *spaceSyncHandler) currentFlushGen() uint64 {
	if app := h.app.Load(); app != nil && app.stream != nil {
		return app.stream.currentFlushGen()
	}
	return 0
}

func (h *spaceSyncHandler) ObjectSyncStream(stream spacesyncproto.DRPCSpaceSync_ObjectSyncStreamStream) error {
	wrapped := &connStream{
		Stream: stream,
		gen:    h.currentFlushGen(),
	}
	return h.streamPool.ReadStream(wrapped, 100, p2pStreamTag)
}

// The four handlers below serve OTHER PEERS, not sync nodes — they
// exist for p2p: a LAN peer that knows a space id (e.g. from its own
// account data) pulls the space from us (SpacePull), our diffsyncer seeds a peer
// that reported the space missing (SpacePush), and the key-value
// stores diff/exchange directly (StoreDiff / StoreElements). Sync
// nodes never call these on a client.

// SpacePull serves a space's bootstrap payload (header + ACL root +
// settings) to a peer that has its id but no storage. Registered
// (loaded) spaces only — an unloaded space means we can't vouch for
// its state either.
func (h *spaceSyncHandler) SpacePull(ctx context.Context, req *spacesyncproto.SpacePullRequest) (*spacesyncproto.SpacePullResponse, error) {
	c, err := h.servable(ctx, req.Id)
	if err != nil {
		return nil, spacesyncproto.ErrSpaceMissing
	}
	defer c.release()
	sp, ctx := c.sp, c.ctx
	desc, err := sp.Description(ctx)
	if err != nil {
		streamLog.Warn("space pull: description", zap.String("spaceId", req.Id), zap.Error(err))
		return nil, spacesyncproto.ErrUnexpected
	}
	return &spacesyncproto.SpacePullResponse{
		Payload: &spacesyncproto.SpacePayload{
			SpaceHeader:            desc.SpaceHeader,
			AclPayloadId:           desc.AclId,
			AclPayload:             desc.AclPayload,
			SpaceSettingsPayload:   desc.SpaceSettingsPayload,
			SpaceSettingsPayloadId: desc.SpaceSettingsId,
		},
	}, nil
}

// SpacePush accepts a space payload from a peer whose diff-sync found
// we're missing it, creating local storage and loading the space.
//
// A push creates a persistent .db file, so it's only honored for a
// space the pushing peer actually advertised sharing in the exchange
// (peerStore record) and that is not local-only. With the v2 token
// exchange an advertisement is a proof of space membership, so only
// members can seed a space onto this device; for legacy v1 peers the
// claim is unproven and this check merely bounds the creation surface
// to what the peer named — that residual hole closes when v1 ages out.
//
// A peer cannot make a space known or accepted: the push passes the
// load's admission before anything is created, and is refused while no
// admission is wired.
func (h *spaceSyncHandler) SpacePush(ctx context.Context, req *spacesyncproto.SpacePushRequest) (*spacesyncproto.SpacePushResponse, error) {
	app := h.app.Load()
	if app == nil || req.Payload == nil || req.Payload.SpaceHeader == nil {
		return nil, spacesyncproto.ErrUnexpected
	}
	spaceId := req.Payload.SpaceHeader.GetId()
	if h.isLocalOnly(spaceId) {
		return nil, spacesyncproto.ErrSpaceIsDeleted
	}
	if app.spaceHooks.Load() == nil {
		return nil, spacesyncproto.ErrUnexpected
	}
	if err := app.admit(ctx, spaceId); err != nil {
		streamLog.Debug("space push refused", zap.String("spaceId", spaceId), zap.Error(err))
		return nil, spacesyncproto.ErrUnexpected
	}
	peerId, err := peer.CtxPeerId(ctx)
	if err != nil {
		return nil, err
	}
	// A stored space needs no push: the peer's payload is not used.
	if app.storage.hasStore(spaceId) {
		if _, err := app.GetSpace(ctx, spaceId); err != nil {
			streamLog.Warn("space push: load", zap.String("spaceId", spaceId), zap.Error(err))
			return nil, spacesyncproto.ErrUnexpected
		}
		return &spacesyncproto.SpacePushResponse{}, nil
	}
	// A new space is accepted only from a peer that advertised it.
	if !app.LocalPeerHasSpace(peerId, spaceId) {
		streamLog.Warn("space push refused: peer did not advertise this space",
			zap.String("peerId", peerId), zap.String("spaceId", spaceId))
		return nil, spacesyncproto.ErrUnexpected
	}
	// The storage is built from the push before the load: a pull of the
	// space in flight is cancelled, a loaded space is left alone. A space
	// refused since the check above gets no storage.
	seed := SpaceSeed{
		Payload: spacestorage.SpaceStorageCreatePayload{
			AclWithId:           &consensusproto.RawRecordWithId{Payload: req.Payload.AclPayload, Id: req.Payload.AclPayloadId},
			SpaceHeaderWithId:   req.Payload.SpaceHeader,
			SpaceSettingsWithId: &treechangeproto.RawTreeChangeWithId{RawChange: req.Payload.SpaceSettingsPayload, Id: req.Payload.SpaceSettingsPayloadId},
		},
		Prepare: func(ctx context.Context, build func() (bool, error)) error {
			if err := app.admit(ctx, spaceId); err != nil {
				return err
			}
			_, err := build()
			return err
		},
	}
	if _, _, err := app.LoadSeeded(ctx, seed); err != nil {
		streamLog.Warn("space push: load", zap.String("spaceId", spaceId), zap.Error(err))
		return nil, spacesyncproto.ErrUnexpected
	}
	return &spacesyncproto.SpacePushResponse{}, nil
}

// StoreDiff serves the key-value store diff to a syncing peer.
func (h *spaceSyncHandler) StoreDiff(ctx context.Context, req *spacesyncproto.StoreDiffRequest) (*spacesyncproto.StoreDiffResponse, error) {
	c, err := h.servable(ctx, req.SpaceId)
	if err != nil {
		return nil, spacesyncproto.ErrSpaceMissing
	}
	defer c.release()
	return c.sp.KeyValue().HandleStoreDiffRequest(c.ctx, req)
}

// StoreElements exchanges key-value elements with a syncing peer.
func (h *spaceSyncHandler) StoreElements(stream spacesyncproto.DRPCSpaceSync_StoreElementsStream) error {
	msg, err := stream.Recv()
	if err != nil {
		return fmt.Errorf("anysyncx: store elements recv: %w", err)
	}
	c, err := h.servable(stream.Context(), msg.SpaceId)
	if err != nil {
		return spacesyncproto.ErrSpaceMissing
	}
	defer c.release()
	return c.sp.KeyValue().HandleStoreElementsRequest(c.ctx, stream)
}

// SyncSpaces kicks a detached head-sync for whichever of the given
// spaceIds are currently registered. The p2p exchange calls this when
// a local peer's space set changes, so shared spaces converge with the
// new peer immediately instead of on the next periodic diff tick.
func (h *spaceSyncHandler) SyncSpaces(spaceIds []string) {
	var sps []commonspace.Space
	for _, id := range spaceIds {
		if sp, err := h.getSpace(id); err == nil {
			sps = append(sps, sp)
		}
	}
	if len(sps) == 0 {
		return
	}
	go func() {
		for _, sp := range sps {
			ctx, cancel := context.WithTimeout(context.Background(), resyncTimeout)
			if err := h.syncHeads(ctx, sp); err != nil && !errors.Is(err, ErrSpaceClosing) {
				if held, ok := kickLog.Allow(sp.Id()); ok {
					streamLog.Warn("p2p kick head-sync", zap.String("spaceId", sp.Id()), logx.Held(held), zap.Error(err))
				}
			}
			cancel()
		}
	}()
}

// nodeStreamTag tags every outbound stream we open to a sync node.
// Client streams are otherwise untagged (spaceId tags only land if a
// node echoes a SpaceSubscription, which it doesn't), so this constant
// is what lets spacePeerManager ask "is my push channel to a node still
// up?" via streamPool.Streams. It never collides with a spaceId tag —
// spaceIds are base58 object ids.
const nodeStreamTag = "anysyncx/node-stream"

// p2pStreamTag marks non-node peer streams (inbound and outbound).
// Kept distinct so hasNodeStream health checks aren't fooled into
// "healthy" by a LAN stream while every node is unreachable.
const p2pStreamTag = "anysyncx/p2p-stream"

// nodePeerTagPrefix prefixes the per-node tag attached to every outbound
// stream opened to a sync node.
const nodePeerTagPrefix = "anysyncx/node:"

// peerKinds is the slice of the p2p peer store the stream handler
// needs to tell a global-only peer from a node or LAN peer.
type peerKinds interface {
	HasLocalPeer(peerId string) bool
	HasGlobalPeer(peerId string) bool
	IsOwnPeer(peerId string) bool
	GlobalPeerIds(spaceId string) []string
}

// streamHandler is the StreamPool's outgoing-side handler. It opens
// ObjectSyncStream connections, primes them with the current set of
// subscribed spaces, and decodes inbound HeadUpdate / SpaceSubscription
// messages.
type streamHandler struct {
	syncHandler *spaceSyncHandler
	streamPool  streampool.StreamPool
	nodeConf    nodeconf.Service
	// peers classifies remote peers for the global-subscription rules;
	// nil keeps every stream on the node/LAN behaviour.
	peers peerKinds
	// subs records the global peers that asked for pushes; shared with
	// the peer managers, which read it at send time. nil when the
	// global layer is off.
	subs      *globalSubs
	startedAt time.Time
	// lastAuthRefresh paces reconnect-triggered receipt refreshes.
	lastAuthRefresh atomic.Int64
	// resyncing and resyncPending coalesce overlapping recovery
	// head-syncs while ensuring a kick arriving during a pass runs one
	// more pass.
	resyncing     atomic.Bool
	resyncPending atomic.Bool
	resyncWait    time.Duration
	flushGen      atomic.Uint64

	nodeOpenMu  sync.Mutex
	nodeOpening map[string]*nodeOpenSlot

	stopMu      sync.Mutex
	stopped     bool
	stopOnce    sync.Once
	closeCtx    context.Context
	closeCancel context.CancelFunc
	resyncWG    sync.WaitGroup
}

// resyncDebounce lets the burst of node-stream reopens that follow a
// dropped connection settle before the recovery head-sync runs, so the
// three per-node OpenStream callbacks coalesce into a single pass.
const resyncDebounce = 300 * time.Millisecond

// resyncTimeout bounds each per-space recovery head-sync so one
// unreachable node can't wedge the recovery goroutine.
const resyncTimeout = 20 * time.Second

const (
	reconnectRefreshBootGrace = 2 * time.Second
	reconnectRefreshDebounce  = 30 * time.Second
)

func newStreamHandler(sh *spaceSyncHandler) *streamHandler {
	ctx, cancel := context.WithCancel(context.Background())
	return &streamHandler{
		syncHandler: sh,
		startedAt:   time.Now(),
		nodeOpening: make(map[string]*nodeOpenSlot),
		closeCtx:    ctx,
		closeCancel: cancel,
	}
}

func (h *streamHandler) Init(a *app.App) error {
	h.streamPool = a.MustComponent(streampool.CName).(streampool.StreamPool)
	h.nodeConf = a.MustComponent(nodeconf.CName).(nodeconf.Service)
	return nil
}

func (h *streamHandler) Name() string { return streamhandler.CName }

func (h *streamHandler) Run(_ context.Context) error { return nil }

func (h *streamHandler) Close(_ context.Context) error {
	h.stop()
	return nil
}

func (h *streamHandler) stop() {
	h.stopOnce.Do(func() {
		h.stopMu.Lock()
		h.stopped = true
		if h.closeCancel != nil {
			h.closeCancel()
		}
		h.stopMu.Unlock()
		h.resyncWG.Wait()
	})
}

func (h *streamHandler) baseContext() context.Context {
	if h.closeCtx != nil {
		return h.closeCtx
	}
	return context.Background()
}

func (h *streamHandler) debounce() time.Duration {
	if h.resyncWait > 0 {
		return h.resyncWait
	}
	return resyncDebounce
}

func (h *streamHandler) nextFlushGen() uint64 {
	return h.flushGen.Add(1)
}

func (h *streamHandler) currentFlushGen() uint64 {
	return h.flushGen.Load()
}

func (h *streamHandler) isSyncNode(peerId string) bool {
	return h.nodeConf != nil && slices.Contains(h.nodeConf.NodeTypes(peerId), nodeconf.NodeTypeTree)
}

func (h *streamHandler) isStalePeer(p peer.Peer) bool {
	if p == nil || p.IsClosed() {
		return true
	}
	app := h.syncHandler.app.Load()
	if app == nil || app.a == nil {
		return false
	}
	return !app.isUsablePeer(p)
}

func (h *streamHandler) hasLiveSyncNodeStream(peerId string, minGen uint64) bool {
	if h.streamPool == nil {
		return false
	}
	if app := h.syncHandler.app.Load(); app != nil {
		return app.hasLiveNodeStream(peerId, minGen)
	}
	for _, st := range h.streamPool.Streams(nodePeerStreamTag(peerId)) {
		if st.Context().Err() != nil {
			continue
		}
		if cs, ok := st.(*connStream); ok && cs.gen < minGen {
			continue
		}
		return true
	}
	return false
}

func (h *streamHandler) waitForLiveNodeStream(ctx context.Context, peerId string, p peer.Peer, minGen uint64) bool {
	if h.hasLiveSyncNodeStream(peerId, minGen) {
		return true
	}
	waitCtx := ctx
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		waitCtx, cancel = context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()
	}
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-waitCtx.Done():
			return h.hasLiveSyncNodeStream(peerId, minGen)
		case <-ticker.C:
			if h.hasLiveSyncNodeStream(peerId, minGen) {
				return true
			}
			if h.isStalePeer(p) {
				return false
			}
		}
	}
}

func (h *streamHandler) abortStaleNodeStreams(peerId string, minGen uint64) {
	if h.streamPool == nil {
		return
	}
	app := h.syncHandler.app.Load()
	for _, st := range h.streamPool.Streams(nodePeerStreamTag(peerId)) {
		cs, ok := st.(*connStream)
		if ok && cs.gen >= minGen && (cs.peer == nil || app == nil || app.isUsablePeer(cs.peer)) {
			continue
		}
		if ok {
			cs.abort()
			continue
		}
		go func(s drpc.Stream) { _ = s.Close() }(st)
	}
}

func (h *streamHandler) newStreamContext(dialCtx context.Context, p peer.Peer) (context.Context, context.CancelFunc) {
	streamCtx, cancel := context.WithCancel(h.baseContext())
	streamCtx = peer.CtxWithPeerId(streamCtx, p.Id())
	proto, err := peer.CtxProtoVersion(dialCtx)
	if err != nil {
		if pCtx := p.Context(); pCtx != nil {
			proto, err = peer.CtxProtoVersion(pCtx)
		}
		if err != nil {
			proto = secureservice.ProtoVersion
		}
	}
	streamCtx = peer.CtxWithProtoVersion(streamCtx, proto)
	return streamCtx, cancel
}

func (h *streamHandler) ensureNodeStream(ctx context.Context, p peer.Peer, minGen uint64) bool {
	if ctx.Err() != nil || h.isStalePeer(p) || h.streamPool == nil {
		return false
	}
	peerId := p.Id()
	if h.hasLiveSyncNodeStream(peerId, max(minGen, h.currentFlushGen())) {
		return true
	}

	h.nodeOpenMu.Lock()
	if h.hasLiveSyncNodeStream(peerId, max(minGen, h.currentFlushGen())) {
		h.nodeOpenMu.Unlock()
		return true
	}
	if existing, ok := h.nodeOpening[peerId]; ok {
		h.nodeOpenMu.Unlock()
		select {
		case <-existing.done:
		case <-ctx.Done():
			return h.hasLiveSyncNodeStream(peerId, minGen)
		}
		if existing.failed || !existing.fromPool {
			return h.hasLiveSyncNodeStream(peerId, minGen)
		}
		waitCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()
		if h.waitForLiveNodeStream(waitCtx, peerId, p, minGen) {
			h.wakeBackgroundNodeLoops()
			return true
		}
		return false
	}
	if h.nodeOpening == nil {
		h.nodeOpening = make(map[string]*nodeOpenSlot)
	}
	slot := &nodeOpenSlot{done: make(chan struct{})}
	h.nodeOpening[peerId] = slot
	h.nodeOpenMu.Unlock()

	opened, err := h.openStreamRaw(ctx, p)

	h.nodeOpenMu.Lock()
	delete(h.nodeOpening, peerId)
	if err == nil {
		curGen := h.currentFlushGen()
		if opened.stream.gen < curGen || h.hasLiveSyncNodeStream(peerId, curGen) || h.isStalePeer(p) {
			slot.failed = true
			close(slot.done)
			h.nodeOpenMu.Unlock()
			_ = opened.stream.Close()
			return h.hasLiveSyncNodeStream(peerId, minGen)
		}
		h.abortStaleNodeStreams(peerId, curGen)
		if addErr := h.streamPool.AddStream(opened.stream, opened.queueSize, opened.tags...); addErr != nil {
			slot.failed = true
			close(slot.done)
			h.nodeOpenMu.Unlock()
			_ = opened.stream.Close()
			return false
		}
	} else {
		slot.failed = true
	}
	close(slot.done)
	h.nodeOpenMu.Unlock()
	if err == nil {
		h.wakeBackgroundNodeLoops()
	}
	return err == nil && h.hasLiveSyncNodeStream(peerId, minGen)
}

func (h *streamHandler) OpenStream(ctx context.Context, p peer.Peer) (stream drpc.Stream, tags []string, queueSize int, err error) {
	if h.isStalePeer(p) {
		return nil, nil, 0, transport.ErrConnClosed
	}
	if h.streamPool == nil || !h.isSyncNode(p.Id()) {
		opened, openErr := h.openStreamRaw(ctx, p)
		if openErr != nil {
			return nil, nil, 0, openErr
		}
		return opened.stream, opened.tags, opened.queueSize, nil
	}
	peerId := p.Id()
	for {
		if err = ctx.Err(); err != nil {
			return nil, nil, 0, err
		}
		if h.isStalePeer(p) {
			return nil, nil, 0, transport.ErrConnClosed
		}
		h.nodeOpenMu.Lock()
		if h.hasLiveSyncNodeStream(peerId, h.currentFlushGen()) {
			h.nodeOpenMu.Unlock()
			return alreadyOpenNodeStream{}, nil, 0, nil
		}
		if existing, ok := h.nodeOpening[peerId]; ok {
			h.nodeOpenMu.Unlock()
			select {
			case <-existing.done:
				continue
			case <-ctx.Done():
				return nil, nil, 0, ctx.Err()
			}
		}
		if h.nodeOpening == nil {
			h.nodeOpening = make(map[string]*nodeOpenSlot)
		}
		slot := &nodeOpenSlot{
			done:     make(chan struct{}),
			fromPool: true,
		}
		h.nodeOpening[peerId] = slot
		h.nodeOpenMu.Unlock()

		opened, openErr := h.openStreamRaw(ctx, p)
		h.nodeOpenMu.Lock()
		curGen := h.currentFlushGen()
		if openErr == nil && (opened.stream.gen < curGen || h.isStalePeer(p)) {
			slot.failed = true
			delete(h.nodeOpening, peerId)
			close(slot.done)
			h.nodeOpenMu.Unlock()
			_ = opened.stream.Close()
			return nil, nil, 0, transport.ErrConnClosed
		}
		if openErr == nil && h.hasLiveSyncNodeStream(peerId, curGen) {
			slot.failed = false
			delete(h.nodeOpening, peerId)
			close(slot.done)
			h.nodeOpenMu.Unlock()
			_ = opened.stream.Close()
			return alreadyOpenNodeStream{}, nil, 0, nil
		}
		if openErr == nil {
			h.abortStaleNodeStreams(peerId, curGen)
		}
		slot.failed = openErr != nil
		delete(h.nodeOpening, peerId)
		close(slot.done)
		h.nodeOpenMu.Unlock()
		if openErr != nil {
			return nil, nil, 0, openErr
		}
		h.waitAndWakeNodeLoops(peerId, p, curGen)
		return opened.stream, opened.tags, opened.queueSize, nil
	}
}

func (h *streamHandler) openStreamRaw(ctx context.Context, p peer.Peer) (openedStream, error) {
	if err := ctx.Err(); err != nil {
		return openedStream{}, err
	}
	gen := h.flushGen.Load()
	if h.isStalePeer(p) {
		return openedStream{}, transport.ErrConnClosed
	}
	conn, err := p.AcquireDrpcConn(ctx)
	if err != nil {
		return openedStream{}, err
	}
	streamCtx, streamCancel := h.newStreamContext(ctx, p)
	stopDial := context.AfterFunc(ctx, streamCancel)
	cleanup := func() {
		stopDial()
		streamCancel()
		p.ReleaseDrpcConn(streamCtx, conn)
	}
	objectStream, err := spacesyncproto.NewDRPCSpaceSyncClient(conn).ObjectSyncStream(streamCtx)
	if err != nil {
		cleanup()
		return openedStream{}, err
	}
	ids := h.syncHandler.RegisteredSpaceIds()
	// The preamble asks the peer to push every registered space. A
	// global-only peer gets it only while no node stream is up, except
	// own devices on spaces that cannot write to sync nodes.
	if h.isGlobalOnly(p.Id()) && len(h.streamPool.Streams(nodeStreamTag)) > 0 {
		app := h.syncHandler.app.Load()
		if app != nil && h.peers != nil && h.peers.IsOwnPeer(p.Id()) {
			ids = slices.DeleteFunc(ids, func(id string) bool {
				return app.CanWrite(authproto.Permission_SyncWrite, id)
			})
		} else {
			ids = nil
		}
	}
	if len(ids) > 0 {
		payload, mErr := subscribePayload(ids)
		if mErr != nil {
			cleanup()
			return openedStream{}, mErr
		}
		if sErr := objectStream.Send(&spacesyncproto.ObjectSyncMessage{Payload: payload}); sErr != nil {
			cleanup()
			return openedStream{}, sErr
		}
	}
	if !stopDial() {
		cleanup()
		if err := ctx.Err(); err != nil {
			return openedStream{}, err
		}
		return openedStream{}, context.Canceled
	}
	if h.baseContext().Err() != nil || h.flushGen.Load() != gen || h.isStalePeer(p) {
		cleanup()
		return openedStream{}, transport.ErrConnClosed
	}
	// A push (HeadUpdate) is fire-and-forget: any-sync's streampool tears
	// the whole shared node stream down on the first read/write/handle
	// error (net/streampool/stream.go readLoop's deferred streamClose), so
	// a change pushed while this channel was down between the drop and this
	// reopen is lost — only the ~30s periodic headsync would otherwise
	// recover it. Kick a recovery head-sync now that the channel is back so
	// missed pushes converge promptly instead of on the next diff tick.
	h.kickResync()
	// Tag node streams so spacePeerManager can detect when the push
	// channel to the node fleet drops and re-subscribe promptly (see
	// hasNodeStream). Streams to local-network peers get their own tag
	// so they never masquerade as node health.
	tags := []string{p2pStreamTag}
	if h.isSyncNode(p.Id()) {
		tags = []string{nodeStreamTag, nodePeerStreamTag(p.Id())}
		h.maybeRefreshAuth()
	}
	// The queue size is the per-stream write buffer: after the dial
	// queue accepts a send, stream.write TryAdds into this queue and an
	// overflow is silently swallowed inside the worker — no error ever
	// reaches the caller, so this is the one drop point the park buffer
	// cannot cover. Sized with the dial queue.
	wrapped := &connStream{
		Stream:    objectStream,
		peer:      p,
		conn:      conn,
		streamCtx: streamCtx,
		cancel:    streamCancel,
		gen:       gen,
	}
	return openedStream{
		stream:    wrapped,
		tags:      tags,
		queueSize: outgoingQueueSize,
	}, nil
}

func (h *streamHandler) maybeRefreshAuth() {
	if h.startedAt.IsZero() || time.Since(h.startedAt) < reconnectRefreshBootGrace {
		return
	}
	app := h.syncHandler.app.Load()
	if app == nil || !app.HasExpiredAuthReceipt() {
		return
	}
	if tryEvery(&h.lastAuthRefresh, reconnectRefreshDebounce) {
		app.AuthRefresh()
	}
}

// kickResync schedules a recovery head-sync pass across all registered
// spaces. Bursts during the debounce window coalesce into one pass, and
// a request arriving while a pass is running triggers one more pass once
// it finishes.
func (h *streamHandler) kickResync() {
	h.resyncPending.Store(true)
	if !h.resyncing.CompareAndSwap(false, true) {
		return
	}
	h.stopMu.Lock()
	if h.stopped {
		h.stopMu.Unlock()
		h.resyncPending.Store(false)
		h.resyncing.Store(false)
		return
	}
	baseCtx := h.baseContext()
	h.resyncWG.Add(1)
	h.stopMu.Unlock()
	go h.runResync(baseCtx)
}

func (h *streamHandler) runResync(baseCtx context.Context) {
	defer h.resyncWG.Done()
	for {
		timer := time.NewTimer(h.debounce())
		select {
		case <-baseCtx.Done():
			timer.Stop()
			h.resyncPending.Store(false)
			h.resyncing.Store(false)
			return
		case <-timer.C:
		}
		h.resyncPending.Store(false)
		for _, sp := range h.syncHandler.snapshotSpaces() {
			if baseCtx.Err() != nil {
				h.resyncPending.Store(false)
				h.resyncing.Store(false)
				return
			}
			ctx, cancel := context.WithTimeout(baseCtx, resyncTimeout)
			if err := h.syncHandler.syncHeads(ctx, sp); err != nil && !errors.Is(err, ErrSpaceClosing) {
				if held, ok := resyncLog.Allow(sp.Id()); ok {
					streamLog.Warn("resync head-sync", zap.String("spaceId", sp.Id()), logx.Held(held), zap.Error(err))
				}
			}
			cancel()
		}
		if h.resyncPending.Load() {
			continue
		}
		h.resyncing.Store(false)
		if baseCtx.Err() != nil || !h.resyncPending.Load() || !h.resyncing.CompareAndSwap(false, true) {
			return
		}
	}
}

// isGlobalOnly reports a peer known through space records only: not a
// node, not on the LAN.
func (h *streamHandler) isGlobalOnly(peerId string) bool {
	if h.peers == nil || !h.peers.HasGlobalPeer(peerId) || h.peers.HasLocalPeer(peerId) {
		return false
	}
	return len(h.nodeConf.NodeTypes(peerId)) == 0
}

// globalSubSpaces returns the spaces out of spaceIds a global peer's
// ask is honoured for: the peer must be known through records for
// that space and not reachable over the LAN (the LAN path pushes to it
// already). Anyone else earns nothing.
func (h *streamHandler) globalSubSpaces(peerId string, spaceIds []string) []string {
	if h.subs == nil || h.peers == nil || !h.peers.HasGlobalPeer(peerId) || h.peers.HasLocalPeer(peerId) {
		return nil
	}
	var out []string
	for _, spaceId := range spaceIds {
		if slices.Contains(h.peers.GlobalPeerIds(spaceId), peerId) {
			out = append(out, spaceId)
		}
	}
	return out
}

// HandleMessage processes one inbound stream message. It NEVER returns a
// non-nil error: any-sync's streampool readLoop tears the whole shared
// node stream down the moment a handler errors (net/streampool/stream.go:
// readLoop's deferred streamClose). That stream multiplexes the push
// subscriptions for every space, so killing it over one unprocessable
// message drops realtime delivery for all of them until a fresh stream
// reopens — and any change pushed in that window is lost, recoverable
// only by the ~30s periodic diff. Recoverable conditions (a HeadUpdate
// for a space we've offloaded or not yet registered, a malformed control
// frame) are therefore logged and swallowed; the change is reconciled by
// head-sync. The errors are logged at debug because they are expected
// during normal churn (offload, lazy load).
func (h *streamHandler) HandleMessage(ctx context.Context, peerId string, msg drpc.Message) error {
	headUpdate, ok := msg.(*objectmessages.HeadUpdate)
	if !ok {
		streamLog.Debug("unexpected stream message type", zap.String("type", fmt.Sprintf("%T", msg)))
		return nil
	}
	if peerId == "" {
		peerId, _ = peer.CtxPeerId(ctx)
	}
	if wd := headUpdate.WriteDenied(); wd != nil {
		spaceId := wd.GetSpaceId()
		perm := wd.GetPerm()
		if perm == authproto.Permission_PermUnspecified {
			perm = authproto.Permission_SyncWrite
		}
		objectmessages.FreeHeadUpdate(headUpdate)
		if app := h.syncHandler.app.Load(); app != nil {
			app.WriteDenied(peerId, perm, spaceId)
		}
		return nil
	}
	// Empty SpaceId — subscription control message.
	if headUpdate.SpaceId() == "" {
		var sub spacesyncproto.SpaceSubscription
		err := sub.UnmarshalVT(headUpdate.Bytes)
		objectmessages.FreeHeadUpdate(headUpdate)
		if err != nil {
			streamLog.Debug("decode subscription control", zap.Error(err))
			return nil
		}
		// the ids are remote input: only well-formed space ids reach the
		// tag index or the subscription registry
		spaceIds := validSpaceIds(sub.SpaceIds)
		if len(spaceIds) == 0 {
			return nil
		}
		if sub.Action == spacesyncproto.SpaceSubscriptionAction_Subscribe {
			if err := h.streamPool.AddTagsCtx(ctx, spaceIds...); err != nil {
				streamLog.Debug("add stream tags", zap.Error(err))
			}
			if honoured := h.globalSubSpaces(peerId, spaceIds); len(honoured) > 0 {
				h.subs.Add(peerId, honoured...)
			}
			return nil
		}
		if err := h.streamPool.RemoveTagsCtx(ctx, spaceIds...); err != nil {
			streamLog.Debug("remove stream tags", zap.Error(err))
		}
		if h.subs != nil {
			h.subs.Remove(peerId, spaceIds...)
		}
		return nil
	}
	sp, release, err := h.syncHandler.hold(ctx, headUpdate.SpaceId())
	if err != nil {
		// Space not published (offloaded, loading, closing, or a stale
		// push for a space this device never loaded). Swallow — head-sync
		// reconciles if we later load it.
		streamLog.Debug("head update for unregistered space", zap.String("spaceId", headUpdate.SpaceId()))
		objectmessages.FreeHeadUpdate(headUpdate)
		return nil
	}
	defer release()
	// the space queues the update and handles it after this call: it
	// gets the stream's ctx, which outlives the call
	if err := sp.HandleMessage(ctx, headUpdate); err != nil {
		if held, ok := headUpdateLog.Allow(headUpdate.SpaceId()); ok {
			streamLog.Warn("apply head update", zap.String("spaceId", headUpdate.SpaceId()), logx.Held(held), zap.Error(err))
		}
	}
	return nil
}

func (h *streamHandler) NewReadMessage() drpc.Message { return &objectmessages.HeadUpdate{} }

func (h *streamHandler) wakeBackgroundNodeLoops() {
	if app := h.syncHandler.app.Load(); app != nil {
		app.WakeBackgroundNodeLoops()
	}
}

func (h *streamHandler) waitAndWakeNodeLoops(peerId string, p peer.Peer, minGen uint64) {
	app := h.syncHandler.app.Load()
	if app == nil || (!app.DeviceInBackground() && !app.BackgroundNodePaused()) {
		return
	}
	h.stopMu.Lock()
	if h.stopped {
		h.stopMu.Unlock()
		return
	}
	baseCtx := h.baseContext()
	h.resyncWG.Add(1)
	h.stopMu.Unlock()
	go func() {
		defer h.resyncWG.Done()
		waitCtx, cancel := context.WithTimeout(baseCtx, 2*time.Second)
		defer cancel()
		if h.waitForLiveNodeStream(waitCtx, peerId, p, minGen) {
			h.wakeBackgroundNodeLoops()
		}
	}()
}

// connStream binds a streampool stream to its flush generation and, for
// outbound streams, its peer and drpc connection so teardown cancels and
// releases the sub-connection without blocking on socket writes.
type connStream struct {
	drpc.Stream
	peer        peer.Peer
	conn        drpc.Conn
	streamCtx   context.Context
	cancel      context.CancelFunc
	gen         uint64
	releaseOnce sync.Once
}

func (s *connStream) Close() error {
	if s.cancel == nil && s.conn == nil {
		return s.Stream.Close()
	}
	s.release()
	return nil
}

func (s *connStream) abort() {
	if s.cancel == nil && s.conn == nil {
		s.releaseOnce.Do(func() {
			go func() { _ = s.Stream.Close() }()
		})
		return
	}
	s.release()
}

func (s *connStream) release() {
	s.releaseOnce.Do(func() {
		if s.cancel != nil {
			s.cancel()
		}
		if s.peer != nil && s.conn != nil {
			ctx := s.streamCtx
			if ctx == nil {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(context.Background())
				cancel()
			}
			s.peer.ReleaseDrpcConn(ctx, s.conn)
			return
		}
		if s.conn != nil {
			go func() { _ = s.conn.Close() }()
		}
	})
}

type openedStream struct {
	stream    *connStream
	tags      []string
	queueSize int
}

type nodeOpenSlot struct {
	done     chan struct{}
	fromPool bool
	failed   bool
}

// alreadyOpenNodeStream signals to streampool.openStream that a live
// stream for this sync node was already added concurrently. Returning a
// context without CtxPeerId makes streampool.AddStream fail cleanly with
// op.err = nil so getStreams immediately reuses the existing stream.
type alreadyOpenNodeStream struct{}

func (alreadyOpenNodeStream) Context() context.Context { return context.Background() }
func (alreadyOpenNodeStream) MsgSend(drpc.Message, drpc.Encoding) error {
	return transport.ErrConnClosed
}
func (alreadyOpenNodeStream) MsgRecv(drpc.Message, drpc.Encoding) error {
	return transport.ErrConnClosed
}
func (alreadyOpenNodeStream) CloseSend() error { return nil }
func (alreadyOpenNodeStream) Close() error     { return nil }

func nodePeerStreamTag(peerId string) string {
	return nodePeerTagPrefix + peerId
}

func subscribePayload(spaceIds []string) ([]byte, error) {
	sub := &spacesyncproto.SpaceSubscription{
		SpaceIds: spaceIds,
		Action:   spacesyncproto.SpaceSubscriptionAction_Subscribe,
	}
	return sub.MarshalVT()
}
