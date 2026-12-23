package anysyncx

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/commonspace"
	commonconfig "github.com/anyproto/any-sync/commonspace/config"
	"github.com/anyproto/any-sync/commonspace/object/keyvalue/keyvaluestorage/innerstorage"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/commonspace/sync/objectsync/objectmessages"
	"github.com/anyproto/any-sync/commonspace/sync/syncdeps"
	"github.com/anyproto/any-sync/commonspace/syncstatus"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"storj.io/drpc"
)

const (
	// shutdownWait is the sealTimeout and loadCancelWait these tests set.
	shutdownWait = 300 * time.Millisecond
	// closeSlack bounds the part of a close that waits for nothing.
	closeSlack = time.Second
	// handlerLinger is how long a cancelled sync-handler call takes to
	// return.
	handlerLinger = 500 * time.Millisecond
)

// A call inside a runtime that ignores its ctx delays the runtime's close
// by sealTimeout and no more: the close then completes and leaves no
// runtime in the table. The call, once it goes on, finds the space
// closed and gets errors, and its release is harmless.
func TestSpaceRuntime_SealIsBounded(t *testing.T) {
	t.Run("registry call", func(t *testing.T) {
		setVar(t, &sealTimeout, shutdownWait)
		ctx := context.Background()
		a := newOfflineApp(t)
		sp := deriveTestSpace(t, a, "test.shutdown.seal.call", true)
		inCall := make(chan struct{})
		release := make(chan struct{})
		releaseCall := sync.OnceFunc(func() { close(release) })
		t.Cleanup(releaseCall)
		type late struct{ state, nested error }
		lateErrs := make(chan late, 1)
		newTestHooks(a, firstAttachment(func(att *testAttachment) error {
			att.getTree = func(_ context.Context, treeId string) error {
				if treeId != "tree-1" {
					return nil
				}
				close(inCall)
				<-release
				// What the call does next: read the space and resolve a tree.
				_, stateErr := att.sp.Storage().StateStorage().GetState(context.Background())
				_, nestedErr := a.tree.GetTree(context.Background(), sp.id, "tree-2")
				lateErrs <- late{state: stateErr, nested: nestedErr}
				return nil
			}
			return nil
		}))
		h, err := sp.load(ctx, a)
		require.NoError(t, err)
		_, err = h.Inner().Storage().StateStorage().GetState(ctx)
		require.NoError(t, err, "the loaded space reads its state")
		rt := a.sync.runtime(sp.id)
		require.NotNil(t, rt)

		called := goErr(func() error {
			_, err := a.tree.GetTree(context.Background(), sp.id, "tree-1")
			return err
		})
		recv(t, inCall, "the call in the attachment")

		requireCloseDelayedBySeal(t, a, sp.id)
		requireBlocked(t, called, "the call ignoring its ctx")

		releaseCall()
		require.NoError(t, recv(t, called, "the late call"))
		errs := recv(t, lateErrs, "the late call's reads")
		assert.Error(t, errs.state, "the late call read a closed space's storage")
		assert.ErrorIs(t, errs.nested, ErrSpaceClosing, "the late call resolved a tree of a closed space")
		rt.mu.Lock()
		defer rt.mu.Unlock()
		assert.Zero(t, rt.inflight)
	})

	t.Run("inbound stream", func(t *testing.T) {
		setVar(t, &sealTimeout, shutdownWait)
		ctx := context.Background()
		a := newOfflineApp(t)
		newTestHooks(a, nil)
		// A space a peer is served: not local-only.
		sp := deriveTestSpace(t, a, "test.shutdown.seal.stream", false)
		h, err := sp.load(ctx, a)
		require.NoError(t, err)
		store := h.Inner().KeyValue().DefaultStore()
		require.NoError(t, store.Set(ctx, "shutdown.key", []byte("value")))
		var keyPeerId string
		require.NoError(t, store.InnerStorage().IterateValues(ctx, func(kv innerstorage.KeyValue) (bool, error) {
			keyPeerId = kv.KeyPeerId
			return false, nil
		}))
		require.NotEmpty(t, keyPeerId)
		ask := []*spacesyncproto.StoreKeyValue{{KeyPeerId: keyPeerId}, {}}

		live := newStalledStream(&spacesyncproto.StoreKeyValue{SpaceId: sp.id})
		live.resume(ask...)
		require.NoError(t, a.sync.StoreElements(live))
		assert.Equal(t, []string{keyPeerId, ""}, live.sentKeys(), "a loaded space serves the value")

		stalled := newStalledStream(&spacesyncproto.StoreKeyValue{SpaceId: sp.id})
		t.Cleanup(func() { stalled.resume() })
		served := goErr(func() error { return a.sync.StoreElements(stalled) })
		recv(t, stalled.stalled, "the stream waiting on its peer")

		requireCloseDelayedBySeal(t, a, sp.id)
		requireBlocked(t, served, "the stream paced by its peer")

		stalled.resume(ask...)
		require.NoError(t, recv(t, served, "the late stream"))
		assert.Equal(t, []string{""}, stalled.sentKeys(), "the closed space served a value")
	})
}

// requireCloseDelayedBySeal evicts id while a call inside its runtime
// ignores its ctx: the evict returns after sealTimeout, within
// closeSlack of it, and nothing of the runtime is left.
func requireCloseDelayedBySeal(t *testing.T, a *App, id string) {
	t.Helper()
	start := time.Now()
	evicted := goErr(func() error { return a.EvictSpace(context.Background(), id) })
	require.NoError(t, recvWithin(t, evicted, sealTimeout+closeSlack, "the evict"))
	elapsed := time.Since(start)
	assert.GreaterOrEqual(t, elapsed, sealTimeout, "the close did not wait for the call")
	requireGone(t, a, id)
}

// TestSpaceRuntime_CloseReportsDrain checks that a runtime close tells
// its attachment whether the calls inside drained: true with no call
// inside, false when the seal gave up waiting for one.
func TestSpaceRuntime_CloseReportsDrain(t *testing.T) {
	setVar(t, &sealTimeout, shutdownWait)
	ctx := context.Background()
	a := newOfflineApp(t)
	hooks := newTestHooks(a, nil)

	idle := deriveTestSpace(t, a, "test.shutdown.drain.idle", true)
	_, err := idle.load(ctx, a)
	require.NoError(t, err)
	require.NoError(t, a.EvictSpace(ctx, idle.id))

	busy := deriveTestSpace(t, a, "test.shutdown.drain.busy", true)
	_, err = busy.load(ctx, a)
	require.NoError(t, err)
	inCall := make(chan struct{})
	release := make(chan struct{})
	releaseCall := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseCall)
	held := make(chan bool, 1)
	go func() {
		ok, _ := a.WithSpaceOpen(ctx, busy.id, func() error {
			close(inCall)
			<-release
			return nil
		})
		held <- ok
	}()
	recv(t, inCall, "the call inside the space")
	requireCloseDelayedBySeal(t, a, busy.id)
	releaseCall()
	assert.True(t, recv(t, held, "the call"))

	for id, want := range map[string][]bool{idle.id: {true}, busy.id: {false}} {
		atts := hooks.attachments(id)
		require.Len(t, atts, 1)
		assert.Equal(t, want, atts[0].closeDrains(), id)
	}
}

// CloseSpaces gives a load that ignores its ctx loadCancelWait and
// returns with no error for it, the loaded spaces closed. The load,
// once it ends during the shutdown (sync jobs closed, loads refused),
// closes what it built and leaves nothing in the cache or the table.
func TestCloseSpaces_LoadIgnoringItsCtx(t *testing.T) {
	setVar(t, &loadCancelWait, shutdownWait)
	ctx := context.Background()
	a := newOfflineApp(t)
	loaded := deriveTestSpace(t, a, "test.shutdown.close.loaded", true)
	held := deriveTestSpace(t, a, "test.shutdown.close.held", true)
	held.store(t, a)
	inAttach := make(chan struct{})
	markHeld := sync.OnceFunc(func() { close(inAttach) })
	release := make(chan struct{})
	releaseLoad := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseLoad)
	hooks := &closingHooks{testHooks: &testHooks{alive: map[string]int{}}}
	hooks.setup = func(att *testAttachment) error {
		if att.sp.Id() == held.id {
			markHeld()
			<-release
		}
		return nil
	}
	a.SetSpaceHooks(hooks)
	_, err := loaded.load(ctx, a)
	require.NoError(t, err)

	got := goGet(ctx, a, held.id)
	recv(t, inAttach, "the load in Attach")
	hooks.closing.Store(true)
	a.CloseSyncJobs()
	start := time.Now()
	closed := goErr(func() error { return a.CloseSpaces(ctx, "") })
	require.NoError(t, recvWithin(t, closed, loadCancelWait+closeSlack, "CloseSpaces"))
	assert.GreaterOrEqual(t, time.Since(start), loadCancelWait, "CloseSpaces did not wait for the load")
	atts := hooks.attachments(loaded.id)
	require.Len(t, atts, 1)
	assert.Equal(t, 1, atts[0].closeCount(), "the loaded space is not closed")
	requireGone(t, a, loaded.id)
	requireBlocked(t, got, "the load ignoring its ctx")

	releaseLoad()
	assert.ErrorIs(t, recv(t, got, "the Get of the held load").err, ErrSpaceClosing)
	atts = hooks.attachments(held.id)
	require.Len(t, atts, 1)
	assert.Equal(t, 1, atts[0].closeCount(), "the late load left its attachment open")
	alive, _ := hooks.aliveCounts(held.id)
	assert.Zero(t, alive)
	requireGone(t, a, held.id)
	assert.Zero(t, a.spaceCache.Len())
}

// App.Close waits for a loaded space to close, however long it takes: the
// storage closes next.
func TestAppClose_WaitsForALoadedSpace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		a := stubApp(&scriptedRegistry{})
		a.a, a.loads = new(app.App), newLoadSet()
		release := make(chan struct{})
		a.spaceCache = newStubCache(t, func(_ context.Context, id string) (*spaceRuntime, error) {
			rt := stubRuntime(a, id, a.buildTreeSyncerForSpace(id))
			rt.cs = slowCommonSpace{release: release}
			return rt, nil
		})
		_, err := a.GetSpace(ctx, "sp")
		require.NoError(t, err)

		closed := make(chan struct{})
		go func() {
			defer close(closed)
			assert.NoError(t, a.Close(ctx))
		}()
		time.Sleep(time.Hour)
		select {
		case <-closed:
			assert.Fail(t, "App.Close returned with a space closing")
		default:
		}
		close(release)
		<-closed
	})
}

// slowCommonSpace is a commonspace whose Close waits for release.
type slowCommonSpace struct {
	commonspace.Space
	release <-chan struct{}
}

func (s slowCommonSpace) Close() error {
	<-s.release
	return nil
}

// The commonspace config the App hands any-sync carries the handlers
// close timeout, and a space's close cancels a sync-handler call in
// flight and waits for it: a head update handled under its stream's ctx
// returns before the attachment closes.
func TestSpaceClose_WaitsForSyncHandlerCall(t *testing.T) {
	ctx := context.Background()
	a := newOfflineApp(t)
	cfg, ok := a.a.Component("config").(commonconfig.ConfigGetter)
	require.True(t, ok)
	assert.Equal(t, handlersCloseTimeout, cfg.GetSpace().HandlersCloseTimeout)
	require.Greater(t, time.Duration(handlersCloseTimeout)*time.Second, handlerLinger)

	sp := deriveTestSpace(t, a, "test.shutdown.handlers", true)
	attClosed := make(chan struct{})
	calls := make(chan context.Context, 1)
	var closedUnderCall atomic.Bool
	tree := &handlerTree{id: "tree-1", headUpdate: func(ctx context.Context) error {
		calls <- ctx
		<-ctx.Done()
		select {
		case <-attClosed:
			closedUnderCall.Store(true)
		case <-time.After(handlerLinger):
		}
		return ctx.Err()
	}}
	th := &testHooks{alive: map[string]int{}, setup: func(att *testAttachment) error {
		att.onClose = sync.OnceFunc(func() { close(attClosed) })
		return nil
	}}
	a.SetSpaceHooks(treeHooks{testHooks: th, tree: tree})
	h, err := sp.load(ctx, a)
	require.NoError(t, err)

	update := &objectmessages.HeadUpdate{Meta: objectmessages.ObjectMeta{PeerId: "peer.handler", ObjectId: tree.id, SpaceId: sp.id}}
	require.NoError(t, h.Inner().HandleMessage(peer.CtxWithPeerId(ctx, "peer.handler"), update))
	callCtx := recv(t, calls, "the head update in the handler")

	start := time.Now()
	require.NoError(t, recv(t, goErr(func() error { return a.EvictSpace(ctx, sp.id) }), "the evict"))
	assert.ErrorIs(t, callCtx.Err(), context.Canceled, "the close did not cancel the handler call")
	assert.False(t, closedUnderCall.Load(), "the attachment closed under a handler call")
	assert.GreaterOrEqual(t, time.Since(start), handlerLinger, "the close did not wait for the handler call")
	requireGone(t, a, sp.id)
}

// closingHooks is testHooks whose admission refuses every load once
// closing is set.
type closingHooks struct {
	*testHooks
	closing atomic.Bool
}

func (h *closingHooks) Admit(context.Context, string) error {
	if h.closing.Load() {
		return ErrSpaceClosing
	}
	return nil
}

// treeHooks is testHooks whose attachments hand out tree.
type treeHooks struct {
	*testHooks
	tree objecttree.ObjectTree
}

func (h treeHooks) Attach(ctx context.Context, sp commonspace.Space) (SpaceAttachment, error) {
	att, err := h.testHooks.Attach(ctx, sp)
	if err != nil {
		return nil, err
	}
	return treeAttachment{testAttachment: att.(*testAttachment), tree: h.tree}, nil
}

// treeAttachment is a testAttachment whose GetTree returns tree.
type treeAttachment struct {
	*testAttachment
	tree objecttree.ObjectTree
}

func (att treeAttachment) GetTree(context.Context, string) (objecttree.ObjectTree, error) {
	return att.tree, nil
}

// handlerTree is a tree whose head-update handler the test scripts; the
// ObjectTree methods are unset.
type handlerTree struct {
	objecttree.ObjectTree
	id         string
	headUpdate func(ctx context.Context) error
}

func (t *handlerTree) Id() string { return t.id }

func (t *handlerTree) HandleHeadUpdate(ctx context.Context, _ syncstatus.StatusUpdater, _ drpc.Message) (syncdeps.Request, error) {
	return nil, t.headUpdate(ctx)
}

func (t *handlerTree) HandleStreamRequest(context.Context, syncdeps.Request, syncdeps.QueueSizeUpdater, func(proto.Message) error) (syncdeps.Request, error) {
	return nil, nil
}

func (t *handlerTree) HandleResponse(context.Context, string, string, syncdeps.Response) error {
	return nil
}

func (t *handlerTree) ResponseCollector() syncdeps.ResponseCollector { return nil }

// stalledStream is a StoreElements stream whose peer sends what it was
// given, then stalls: Recv waits for resume, whatever the handler's ctx.
// It records what the handler sends.
type stalledStream struct {
	drpc.Stream
	queue   chan *spacesyncproto.StoreKeyValue
	stalled chan struct{}
	mark    func()
	mu      sync.Mutex
	sent    []*spacesyncproto.StoreKeyValue
}

func (s *stalledStream) Context() context.Context { return context.Background() }

func (s *stalledStream) Recv() (*spacesyncproto.StoreKeyValue, error) {
	select {
	case msg := <-s.queue:
		return msg, nil
	default:
	}
	s.mark()
	msg, ok := <-s.queue
	if !ok {
		return nil, errStreamGone
	}
	return msg, nil
}

func (s *stalledStream) Send(msg *spacesyncproto.StoreKeyValue) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sent = append(s.sent, msg)
	return nil
}

// resume hands the handler msgs; with none the peer goes away.
func (s *stalledStream) resume(msgs ...*spacesyncproto.StoreKeyValue) {
	if len(msgs) == 0 {
		select {
		case <-s.stalled:
			close(s.queue)
		default:
		}
		return
	}
	for _, msg := range msgs {
		s.queue <- msg
	}
}

// sentKeys lists the key ids the handler sent, in order.
func (s *stalledStream) sentKeys() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := make([]string, 0, len(s.sent))
	for _, msg := range s.sent {
		keys = append(keys, msg.KeyPeerId)
	}
	return keys
}

// newStalledStream is a stalledStream whose peer has sent first.
func newStalledStream(first ...*spacesyncproto.StoreKeyValue) *stalledStream {
	s := &stalledStream{queue: make(chan *spacesyncproto.StoreKeyValue, 16), stalled: make(chan struct{})}
	s.mark = sync.OnceFunc(func() { close(s.stalled) })
	s.resume(first...)
	return s
}

var errStreamGone = errors.New("test: peer gone")

// setVar sets *p to v until the test ends.
func setVar[T any](t *testing.T, p *T, v T) {
	t.Helper()
	old := *p
	*p = v
	t.Cleanup(func() { *p = old })
}
