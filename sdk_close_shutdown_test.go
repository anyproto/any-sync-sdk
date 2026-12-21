package anysyncsdk

import (
	"context"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/object/keyvalue/keyvaluestorage/innerstorage"
	"github.com/anyproto/any-sync/commonspace/spacepayloads"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/net/rpc/rpctest"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/config"
	"github.com/anyproto/any-sync-sdk/internal/anysyncx"
	"github.com/anyproto/any-sync-sdk/internal/techspace"
	"github.com/anyproto/any-sync-sdk/space"
)

// inFlightCloseBound bounds a Close whose calls in flight all honour
// cancellation. Close waits at most 5s for each call that does not: the
// calls inside a closing runtime, a cancelled load, the sync handlers of
// a closing commonspace. A Close that falls back on any of these waits
// misses the bound.
const inFlightCloseBound = 5 * time.Second

// Close ends within inFlightCloseBound with every node unreachable while
// a tree-sync round (queued, or inline under selective sync), a
// head-sync round inside a space's runtime and a pull of a space with no
// storage are in flight. The pull is cancelled while the user spaces
// close, every call the peer held ends with an error, and no goroutine
// of the SDK or any-sync is left.
func TestClose_BoundedWithSyncInFlight(t *testing.T) {
	for _, tc := range []struct {
		name      string
		treeTypes []string
	}{
		{name: "queued round"},
		// Under selective sync a round syncs its trees inline.
		{name: "inline round", treeTypes: []string{"selected-type"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := goroutineIds()
			dir := t.TempDir()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			cfg := offlineConfig(t, dir)
			cfg.Sync.TreeTypes = tc.treeTypes
			sdk, closeSDK := openConfigured(t, ctx, dir, cfg)
			waitBoot(t, ctx, sdk)
			sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "In flight"})
			require.NoError(t, err)
			node := newHoldingNode()
			p := node.join(t, ctx, sdk)
			sdk.app.PeerStore().UpdateLocalPeer(p.Id(), []string{sp.Id()})
			pulled := newSpaceId(t, sdk)
			pulls := watchAttaches(t, sdk, pulled).pulls
			addRow(t, ctx, sdk, techspace.SpaceIndexRecord{Id: pulled, RemoteStatus: techspace.StatusActive, LocalStatus: techspace.StatusActive})

			round := goErr(func() error { return syncMissing(ctx, sdk, sp.Id(), p) })
			recvBefore(t, node.trees, closeBound, "the tree request of the round")
			heads := goErr(func() error { return sdk.app.SyncHeads(ctx, sp.Id()) })
			recvBefore(t, node.heads, closeBound, "the head-sync request")
			pull := goErr(func() error {
				_, err := sdk.Spaces().Get(ctx, pulled)
				return err
			})
			pullCtx := recvBefore(t, pulls, closeBound, "the pull's load")
			requireStillRunning(t, pull, "the pull of a space no node serves")
			// The user spaces close while the pull is cancelled.
			sdk.spaces.SetOnWatermark(func(id string, st spacestorage.SpaceStorage) {
				if id == sp.Id() {
					select {
					case <-pullCtx.Done():
					case <-time.After(inFlightCloseBound):
						assert.Fail(t, "the pull outlives the close of the user spaces")
					}
				}
				sdk.saveWatermark(id, st)
			})

			closed := goErr(closeSDK)
			require.NoError(t, recvBefore(t, closed, inFlightCloseBound, "Close"))
			recvBefore(t, round, inFlightCloseBound, "the tree-sync round")
			recvBefore(t, heads, inFlightCloseBound, "the head-sync round")
			assert.Error(t, recvBefore(t, pull, inFlightCloseBound, "the pull"))
			held := node.endedCalls(t)
			assert.NotEmpty(t, held)
			for _, err := range held {
				assert.Error(t, err, "a held call ended without an error")
			}

			var left []string
			if !assert.Eventually(t, func() bool {
				left = goroutinesSince(before, "github.com/anyproto/any-sync")
				return len(left) == 0
			}, 20*time.Second, 100*time.Millisecond) {
				t.Logf("goroutines left after Close:\n%s", strings.Join(left, "\n\n"))
			}
		})
	}
}

// StopLoads refuses every later load: a Get of a space that is not
// loaded fails with ErrSpaceClosing and builds nothing, while a loaded
// space serves until it closes. SDK.Close stops loads at its first step:
// the same holds while it waits for a sync round to end.
func TestClose_StopLoads(t *testing.T) {
	t.Run("StopLoads", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		sdk, closeSDK := openOffline(t, ctx, t.TempDir())
		waitBoot(t, ctx, sdk)
		c := newStopCase(t, ctx, sdk)
		c.probe = watchAttaches(t, sdk, "")

		sdk.spaces.StopLoads()
		c.requireStopped(t, ctx)
		require.NoError(t, closeSDK())
		c.requireLoadedClosed(t, ctx)
	})

	t.Run("SDK.Close", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		sdk, closeSDK := openOffline(t, ctx, t.TempDir())
		waitBoot(t, ctx, sdk)
		c := newStopCase(t, ctx, sdk)
		probe := watchAttaches(t, sdk, "")
		c.probe = probe
		// A space whose next sync round holds its runtime until released:
		// Close waits for it when it closes the sync jobs.
		held := storedSpace(t, ctx, sdk)
		probe.hold = newTypesHold(held)
		t.Cleanup(probe.hold.release)
		addRow(t, ctx, sdk, techspace.SpaceIndexRecord{Id: held, RemoteStatus: techspace.StatusActive, LocalStatus: techspace.StatusActive})
		_, err := sdk.app.GetSpace(ctx, held)
		require.NoError(t, err)
		node := &treeNode{asked: make(chan string, 1), hold: true}
		p := node.join(t, ctx, sdk)

		probe.hold.armed.Store(true)
		first := goErr(func() error { return syncMissing(ctx, sdk, held, p) })
		recvBefore(t, probe.hold.held, closeBound, "the round holding the runtime")
		// A second round waits on the space's sync job and ends when
		// Close closes it.
		second := goErr(func() error { return syncMissing(ctx, sdk, held, p) })
		recvBefore(t, node.asked, closeBound, "the tree request of the second round")

		closed := goErr(closeSDK)
		require.NoError(t, recvBefore(t, second, closeBound, "the round ended by the sync jobs' close"))
		requireStillRunning(t, closed, "Close with a sync round in flight")
		c.requireStopped(t, ctx)

		probe.hold.release()
		require.NoError(t, recvBefore(t, closed, closeBound, "Close"))
		require.NoError(t, recvBefore(t, first, closeBound, "the held round"))
		c.requireLoadedClosed(t, ctx)
	})
}

// TestClose_EndsReadSyncLoad checks that Close cancels a space load a
// read-frontier merge started, so a held load does not keep Close waiting
// for the merge's load timeout.
func TestClose_EndsReadSyncLoad(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	sdk, closeSDK := openOffline(t, ctx, t.TempDir())
	waitBoot(t, ctx, sdk)
	sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "cold"})
	require.NoError(t, err)
	require.NoError(t, sdk.Spaces().Evict(ctx, sp.Id()))
	require.False(t, resident(sdk, sp.Id()))
	g := holdAdmission(t, sdk, sp.Id())

	sdk.readSync.OnKeyValues(
		func(innerstorage.KeyValue) ([]byte, error) { return []byte(`{"h":["c1"]}`), nil },
		[]innerstorage.KeyValue{{Key: "read/" + sp.Id() + "/obj", PeerId: "other-peer"}},
	)
	g.waitHeld(t)
	require.NoError(t, recvBefore(t, goErr(closeSDK), inFlightCloseBound, "Close"))
}

// TestWatchSpaceIndex_StopWaitsForOnChange checks that stop returns only
// after a running onChange returned, so no onChange runs past the stop.
func TestWatchSpaceIndex_StopWaitsForOnChange(t *testing.T) {
	sdk, ctx := admissionSDK(t, t.TempDir())
	entered, release := make(chan struct{}), make(chan struct{})
	markEntered, releaseOnChange := sync.OnceFunc(func() { close(entered) }), sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseOnChange)
	var running atomic.Bool
	stop := watchSpaceIndex(sdk.tsp, func() {
		running.Store(true)
		markEntered()
		<-release
		running.Store(false)
	})
	_, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "watched"})
	require.NoError(t, err)
	recvBefore(t, entered, admissionCallTimeout, "onChange")

	stopped := make(chan struct{})
	go func() {
		stop()
		close(stopped)
	}()
	assert.Never(t, func() bool { return isClosed(stopped) }, 200*time.Millisecond, 5*time.Millisecond,
		"stop returns while onChange runs")
	releaseOnChange()
	recvBefore(t, stopped, inFlightCloseBound, "stop")
	assert.False(t, running.Load(), "onChange returned before stop")
}

// stopCase is a loaded space and a space that is not loaded.
type stopCase struct {
	sdk     *SDK
	probe   *attachProbe
	loaded  space.Space
	evicted string
}

// requireStopped checks that loads are refused and the loaded space
// serves.
func (c *stopCase) requireStopped(t *testing.T, ctx context.Context) {
	t.Helper()
	_, err := c.sdk.Spaces().Get(ctx, c.evicted)
	assert.ErrorIs(t, err, anysyncx.ErrSpaceClosing)
	assert.False(t, resident(c.sdk, c.evicted))
	assert.Zero(t, c.probe.built(c.evicted), "a refused load built the space")

	got, err := c.sdk.Spaces().Get(ctx, c.loaded.Id())
	require.NoError(t, err, "a loaded space serves")
	assert.Equal(t, c.loaded.Id(), got.Id())
	wmWrite(t, ctx, c.loaded, 1)
}

// requireLoadedClosed checks the loaded space serves nothing once the
// SDK has closed.
func (c *stopCase) requireLoadedClosed(t *testing.T, ctx context.Context) {
	t.Helper()
	_, err := c.loaded.Objects().Create(ctx, space.CreateObjectOpts{Type: "wm-blocks-type"})
	assert.Error(t, err, "a closed space serves a write")
}

// newStopCase creates a space that stays loaded and one it evicts.
func newStopCase(t *testing.T, ctx context.Context, sdk *SDK) *stopCase {
	t.Helper()
	loaded, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "Loaded"})
	require.NoError(t, err)
	wmWrite(t, ctx, loaded, 1)
	evicted, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "Evicted"})
	require.NoError(t, err)
	require.NoError(t, sdk.Spaces().Evict(ctx, evicted.Id()))
	require.False(t, resident(sdk, evicted.Id()))
	return &stopCase{sdk: sdk, loaded: loaded, evicted: evicted.Id()}
}

// attachProbe is the SDK's space hooks with the attachments built
// counted per space, and pulls getting the load ctx of the space it
// watches. The attachment of hold's space holds one sync round.
type attachProbe struct {
	sdk     *SDK
	watched string
	pulls   chan context.Context
	hold    *typesHold
	mu      sync.Mutex
	builds  map[string]int
}

func (p *attachProbe) Admit(ctx context.Context, spaceId string) error {
	if spaceId == p.watched {
		select {
		case p.pulls <- ctx:
		default:
		}
	}
	return p.sdk.spaces.Admit(ctx, spaceId)
}

func (p *attachProbe) Attach(ctx context.Context, sp commonspace.Space) (anysyncx.SpaceAttachment, error) {
	att, err := p.sdk.spaces.Attach(ctx, sp)
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	p.builds[sp.Id()]++
	p.mu.Unlock()
	if p.hold != nil && sp.Id() == p.hold.id {
		return heldTypes{SpaceAttachment: att, hold: p.hold}, nil
	}
	return att, nil
}

// built is the number of attachments built for spaceId.
func (p *attachProbe) built(spaceId string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.builds[spaceId]
}

// watchAttaches puts an attachProbe watching spaceId in front of sdk's
// hooks until the test ends.
func watchAttaches(t *testing.T, sdk *SDK, spaceId string) *attachProbe {
	t.Helper()
	p := &attachProbe{sdk: sdk, watched: spaceId, pulls: make(chan context.Context, 1), builds: map[string]int{}}
	sdk.app.SetSpaceHooks(p)
	t.Cleanup(func() { sdk.app.SetSpaceHooks(sdk.spaces) })
	return p
}

// typesHold holds the first PullFirstTypes call of its space once armed,
// until release: a sync round that holds the runtime.
type typesHold struct {
	id       string
	armed    atomic.Bool
	held     chan struct{}
	released chan struct{}
	release  func()
}

// newTypesHold is a typesHold of spaceId, disarmed.
func newTypesHold(spaceId string) *typesHold {
	h := &typesHold{id: spaceId, held: make(chan struct{}), released: make(chan struct{})}
	h.release = sync.OnceFunc(func() { close(h.released) })
	return h
}

// heldTypes is an attachment whose PullFirstTypes waits on hold.
type heldTypes struct {
	anysyncx.SpaceAttachment
	hold *typesHold
}

func (a heldTypes) PullFirstTypes() []string {
	if a.hold.armed.CompareAndSwap(true, false) {
		close(a.hold.held)
		<-a.hold.released
	}
	return a.SpaceAttachment.PullFirstTypes()
}

// holdingNode is a peer that takes every head-sync and tree request and
// answers none until the request ends. It records the error each held
// request ended with.
type holdingNode struct {
	spacesyncproto.DRPCSpaceSyncUnimplementedServer
	heads  chan struct{}
	trees  chan string
	active sync.WaitGroup
	mu     sync.Mutex
	ended  []error
}

func (n *holdingNode) HeadSync(ctx context.Context, _ *spacesyncproto.HeadSyncRequest) (*spacesyncproto.HeadSyncResponse, error) {
	return nil, n.hold(ctx, func() { notify(n.heads, struct{}{}) })
}

func (n *holdingNode) ObjectSyncRequestStream(msg *spacesyncproto.ObjectSyncMessage, stream spacesyncproto.DRPCSpaceSync_ObjectSyncRequestStreamStream) error {
	return n.hold(stream.Context(), func() { notify(n.trees, msg.ObjectId) })
}

// hold announces a request and holds it until ctx ends.
func (n *holdingNode) hold(ctx context.Context, announce func()) error {
	n.active.Add(1)
	defer n.active.Done()
	announce()
	<-ctx.Done()
	n.mu.Lock()
	defer n.mu.Unlock()
	n.ended = append(n.ended, ctx.Err())
	return ctx.Err()
}

// endedCalls waits for every held request to end and returns their
// errors.
func (n *holdingNode) endedCalls(t *testing.T) []error {
	t.Helper()
	done := make(chan struct{})
	go func() {
		n.active.Wait()
		close(done)
	}()
	recvBefore(t, done, inFlightCloseBound, "the held requests")
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.ended)
}

// join connects the node to sdk's peer pool and returns it as a peer.
func (n *holdingNode) join(t *testing.T, ctx context.Context, sdk *SDK) peer.Peer {
	t.Helper()
	server := rpctest.NewTestServer()
	require.NoError(t, spacesyncproto.DRPCRegisterSpaceSync(server, n))
	p, err := server.Dial("holding-node")
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })
	require.NoError(t, sdk.app.Pool().AddPeer(ctx, p))
	return p
}

// newHoldingNode is a holdingNode that has held nothing yet.
func newHoldingNode() *holdingNode {
	return &holdingNode{heads: make(chan struct{}, 1), trees: make(chan string, 1)}
}

// notify sends v on ch while ch has room.
func notify[T any](ch chan T, v T) {
	select {
	case ch <- v:
	default:
	}
}

// openConfigured opens an SDK with cfg over dir. The test's cleanup
// closes it; closeSDK closes it earlier, once.
func openConfigured(t *testing.T, ctx context.Context, dir string, cfg config.Config) (sdk *SDK, closeSDK func() error) {
	t.Helper()
	sdk, err := Open(ctx, cfg, wmProvider(t, dir))
	require.NoError(t, err)
	closeSDK = sync.OnceValue(sdk.Close)
	t.Cleanup(func() { _ = closeSDK() })
	return sdk, closeSDK
}

// newSpaceId is the id of a new space of the account that no device
// stores: a load pulls it.
func newSpaceId(t *testing.T, sdk *SDK) string {
	t.Helper()
	keys := sdk.app.AccountKeys()
	readKey, err := crypto.NewRandomAES()
	require.NoError(t, err)
	metadataKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	payload, err := spacepayloads.StoragePayloadForSpaceCreate(spacepayloads.SpaceCreatePayload{
		SigningKey:       keys.SignKey,
		MasterKey:        keys.SignKey,
		ReadKey:          readKey,
		MetadataKey:      metadataKey,
		SpaceType:        space.SpaceTypeAny,
		FileProtoVersion: spacesyncproto.SpaceFileProtoVersion_SpaceFileProtoVersionV2,
	})
	require.NoError(t, err)
	return payload.SpaceHeaderWithId.Id
}

// goErr runs fn on its own goroutine and delivers its error.
func goErr(fn func() error) <-chan error {
	ch := make(chan error, 1)
	go func() { ch <- fn() }()
	return ch
}

// recvBefore returns what ch delivers, failing the test when nothing
// comes within d.
func recvBefore[T any](t *testing.T, ch <-chan T, d time.Duration, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(d):
		require.FailNow(t, what+" does not return in time", "%s", allStacks())
		var zero T
		return zero
	}
}

// requireStillRunning checks ch has delivered nothing.
func requireStillRunning(t *testing.T, ch <-chan error, what string) {
	t.Helper()
	select {
	case err := <-ch:
		require.FailNow(t, what+" returned", "%v", err)
	default:
	}
}

// isClosed reports whether ch is closed.
func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}
