package anysyncx

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/spacepayloads"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/config"
)

// offlineNodeConf names nodes nobody listens on.
var offlineNodeConf = []byte(`
id: 64384a038e697b7fce2f447e
networkId: N4N1wDHFpFpovXBqdbq2TDXE9tXdXbtV1eTJFpKJW4YeaJqR
nodes:
- peerId: 12D3KooWKLCajM89S8unbt3tgGbRLgmiWnFZT3adn9A5pQciBSLa
  addresses: ["127.0.0.1:1"]
  types: ["coordinator"]
- peerId: 12D3KooWKnXTtbveMDUFfeSqR5dt9a4JW66tZQXG7C7PdDh3vqGu
  addresses: ["127.0.0.1:1"]
  types: ["tree"]
- peerId: 12D3KooWNT4hbNKXeFuDtdQ13ZbhQ1oJJ2AVWgAQVRrCj6Zb5wxk
  addresses: ["127.0.0.1:1"]
  types: ["consensus"]
`)

var (
	errRefused  = errors.New("test: load refused")
	errResolver = errors.New("test: guest key unknown")
)

// admitFunc is SpaceHooks from a function; it attaches nothing.
type admitFunc func(ctx context.Context, spaceId string) error

func (f admitFunc) Admit(ctx context.Context, spaceId string) error { return f(ctx, spaceId) }

func (admitFunc) Attach(context.Context, commonspace.Space) (SpaceAttachment, error) { return nil, nil }

// switchHooks counts Admit calls and answers with the stored verdict; it
// attaches nothing.
type switchHooks struct {
	calls   atomic.Int32
	verdict atomic.Pointer[error]
}

func (h *switchHooks) Admit(context.Context, string) error {
	// The verdict is read first: a caller that waits for the count sees
	// the verdict of that call already taken.
	verdict := h.verdict.Load()
	h.calls.Add(1)
	if verdict != nil {
		return *verdict
	}
	return nil
}

func (*switchHooks) Attach(context.Context, commonspace.Space) (SpaceAttachment, error) {
	return nil, nil
}

func (h *switchHooks) refuse(err error) { h.verdict.Store(&err) }
func (h *switchHooks) admit()           { h.verdict.Store(nil) }

// testSpace is a space this app's account derives, with what a load
// needs to build its storage.
type testSpace struct {
	id     string
	create spacestorage.SpaceStorageCreatePayload
}

// seed is the SpaceSeed that builds the space's storage.
func (s testSpace) seed() SpaceSeed { return SpaceSeed{Payload: s.create} }

// load builds the space's storage when it has none and loads it.
func (s testSpace) load(ctx context.Context, a *App) (SpaceHandle, error) {
	h, _, err := a.LoadSeeded(ctx, s.seed())
	return h, err
}

// store builds the space's storage without loading it.
func (s testSpace) store(t *testing.T, a *App) {
	t.Helper()
	created, err := a.storage.seed(context.Background(), s.create)
	require.NoError(t, err)
	require.True(t, created)
}

func (s testSpace) pushRequest() *spacesyncproto.SpacePushRequest {
	return &spacesyncproto.SpacePushRequest{Payload: &spacesyncproto.SpacePayload{
		SpaceHeader:            s.create.SpaceHeaderWithId,
		AclPayloadId:           s.create.AclWithId.Id,
		AclPayload:             s.create.AclWithId.Payload,
		SpaceSettingsPayload:   s.create.SpaceSettingsWithId.RawChange,
		SpaceSettingsPayloadId: s.create.SpaceSettingsWithId.Id,
	}}
}

// joinCtx closes joined when the cache first reads its Done: the caller
// is about to wait for the key, and may not have joined a load yet.
type joinCtx struct {
	context.Context
	once   sync.Once
	joined chan struct{}
}

func (c *joinCtx) Done() <-chan struct{} {
	c.once.Do(func() { close(c.joined) })
	return c.Context.Done()
}

func newJoinCtx(ctx context.Context) *joinCtx {
	return &joinCtx{Context: ctx, joined: make(chan struct{})}
}

// requireJoined waits until n goroutines wait on a load of the cache.
func requireJoined(t *testing.T, n int) {
	t.Helper()
	buf := make([]byte, 4<<20)
	require.Eventually(t, func() bool {
		stacks := string(buf[:runtime.Stack(buf, true)])
		return strings.Count(stacks, "ocache2.(*Cache[...]).waitFlight(") >= n
	}, 10*time.Second, time.Millisecond, "the callers join the load")
}

func newOfflineApp(t *testing.T) *App {
	t.Helper()
	off := false
	a, err := New(context.Background(), config.Config{
		Storage: config.Storage{DataDir: t.TempDir(), Topology: config.StorageShared},
		Network: config.Network{NodeConfYAML: offlineNodeConf},
		P2P:     config.P2P{Enabled: &off},
	}, newTestSeedProvider(t))
	require.NoError(t, err)
	t.Cleanup(func() { _ = a.Close(context.Background()) })
	return a
}

// deriveTestSpace computes a space of a's account; local-only keeps its
// load off the network.
func deriveTestSpace(t *testing.T, a *App, spaceType string, localOnly bool) testSpace {
	t.Helper()
	signKey := a.AccountKeys().SignKey
	create, err := spacepayloads.StoragePayloadForSpaceDeriveV1(spacepayloads.SpaceDerivePayload{
		SigningKey:       signKey,
		MasterKey:        signKey,
		SpaceType:        spaceType,
		FileProtoVersion: spacesyncproto.SpaceFileProtoVersion_SpaceFileProtoVersionV2,
	})
	require.NoError(t, err)
	s := testSpace{id: create.SpaceHeaderWithId.Id, create: create}
	if localOnly {
		a.MarkSpaceLocalOnly(s.id)
	}
	return s
}

// requireNotLoaded checks the space has no storage and nothing of it is
// loaded or registered.
func requireNotLoaded(t *testing.T, a *App, id string) {
	t.Helper()
	assert.False(t, a.SpaceExists(id), "no storage file")
	_, ok := a.PeekSpace(id)
	assert.False(t, ok, "not in the space cache")
	_, err := a.sync.getSpace(id)
	assert.Error(t, err, "not registered with the sync handler")
	a.syncersMu.Lock()
	_, ok = a.syncers[id]
	a.syncersMu.Unlock()
	assert.False(t, ok, "no tree syncer")
	a.storage.mu.Lock()
	_, ok = a.storage.stores[id]
	a.storage.mu.Unlock()
	assert.False(t, ok, "no store held")
}

func requireLoaded(t *testing.T, a *App, id string) {
	t.Helper()
	assert.True(t, a.SpaceExists(id))
	_, ok := a.PeekSpace(id)
	assert.True(t, ok)
	_, err := a.sync.getSpace(id)
	assert.NoError(t, err)
}

// A refused load opens and registers nothing, and a seeded load whose
// Prepare asks admission first creates nothing; the refusal is not
// cached.
func TestLoadSpace_RefusedLoadOpensNothing(t *testing.T) {
	ctx := context.Background()
	a := newOfflineApp(t)
	hooks := &switchHooks{}
	hooks.refuse(errRefused)
	a.SetSpaceHooks(hooks)
	sp := deriveTestSpace(t, a, "test.refused", true)

	_, err := a.GetSpace(ctx, sp.id)
	require.ErrorIs(t, err, errRefused)
	requireNotLoaded(t, a, sp.id)
	_, prepared, err := a.LoadSeeded(ctx, SpaceSeed{Payload: sp.create, Prepare: func(ctx context.Context, build func() (bool, error)) error {
		if err := a.admit(ctx, sp.id); err != nil {
			return err
		}
		_, err := build()
		return err
	}})
	require.ErrorIs(t, err, errRefused)
	assert.True(t, prepared)
	requireNotLoaded(t, a, sp.id)
	assert.EqualValues(t, 2, hooks.calls.Load())

	hooks.admit()
	h, err := sp.load(ctx, a)
	require.NoError(t, err)
	assert.Equal(t, sp.id, h.Id())
	requireLoaded(t, a, sp.id)
	assert.EqualValues(t, 3, hooks.calls.Load())
}

// With no hooks wired every load is admitted.
func TestLoadSpace_NoHooksAdmits(t *testing.T) {
	ctx := context.Background()
	a := newOfflineApp(t)
	sp := deriveTestSpace(t, a, "test.nohooks", true)
	_, err := sp.load(ctx, a)
	require.NoError(t, err)
	requireLoaded(t, a, sp.id)
}

// Admission runs once per load: a cache hit asks nothing, a reload after
// an eviction asks again.
func TestLoadSpace_AdmitOncePerLoad(t *testing.T) {
	ctx := context.Background()
	a := newOfflineApp(t)
	hooks := &switchHooks{}
	a.SetSpaceHooks(hooks)
	sp := deriveTestSpace(t, a, "test.once", true)

	first, err := sp.load(ctx, a)
	require.NoError(t, err)
	again, err := a.GetSpace(ctx, sp.id)
	require.NoError(t, err)
	assert.Same(t, first, again)
	_, ok := a.PickSpace(ctx, sp.id)
	assert.True(t, ok)
	assert.EqualValues(t, 1, hooks.calls.Load())

	require.NoError(t, a.EvictSpace(ctx, sp.id))
	_, err = a.GetSpace(ctx, sp.id)
	require.NoError(t, err)
	assert.EqualValues(t, 2, hooks.calls.Load())
}

// Admission gets the load's ctx, which is the cache's: no value and no
// deadline of a caller reaches the hooks, and the ctx ends when the last
// caller waiting for the load leaves.
func TestLoadSpace_AdmitSeesNoCtxValues(t *testing.T) {
	type callerKey struct{}
	a := newOfflineApp(t)
	sp := deriveTestSpace(t, a, "test.bare", true)
	asked := make(chan context.Context, 1)
	a.SetSpaceHooks(admitFunc(func(ctx context.Context, _ string) error {
		asked <- ctx
		<-ctx.Done()
		return ctx.Err()
	}))

	loadCtx, cancel := context.WithDeadline(context.WithValue(context.Background(), callerKey{}, "caller"), time.Now().Add(time.Hour))
	defer cancel()
	loaded := make(chan error, 1)
	go func() {
		_, err := a.GetSpace(loadCtx, sp.id)
		loaded <- err
	}()
	hookCtx := recv(t, asked, "the load asking admission")
	assert.Nil(t, hookCtx.Value(callerKey{}), "the caller's value reaches the hooks")
	_, ok := hookCtx.Deadline()
	assert.False(t, ok, "the caller's deadline reaches the hooks")
	require.NoError(t, hookCtx.Err())

	cancel()
	require.ErrorIs(t, recv(t, loaded, "the caller"), context.Canceled)
	require.ErrorIs(t, hookCtx.Err(), context.Canceled, "the load outlives its last caller")
	requireNotLoaded(t, a, sp.id)
}

// Callers that join one load share its single verdict, a refusal or a
// space.
func TestLoadSpace_ConcurrentCallersShareVerdict(t *testing.T) {
	for _, tc := range []struct {
		name    string
		verdict error
	}{{"refused", errRefused}, {"admitted", nil}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			a := newOfflineApp(t)
			sp := deriveTestSpace(t, a, "test.shared."+tc.name, true)
			if tc.verdict == nil {
				sp.store(t, a)
			}
			release := make(chan struct{})
			var calls atomic.Int32
			a.SetSpaceHooks(admitFunc(func(ctx context.Context, _ string) error {
				calls.Add(1)
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
				return tc.verdict
			}))

			const callers = 8
			type result struct {
				h   SpaceHandle
				err error
			}
			results := make(chan result, callers)
			for range callers {
				go func() {
					h, err := a.GetSpace(ctx, sp.id)
					results <- result{h, err}
				}()
			}
			requireJoined(t, callers)
			close(release)

			var handles []SpaceHandle
			for range callers {
				select {
				case r := <-results:
					if tc.verdict != nil {
						assert.ErrorIs(t, r.err, tc.verdict)
					} else {
						require.NoError(t, r.err)
						handles = append(handles, r.h)
					}
				case <-time.After(30 * time.Second):
					require.FailNow(t, "a caller never returned")
				}
			}
			assert.EqualValues(t, 1, calls.Load(), "one load, one verdict")
			for _, h := range handles {
				assert.Same(t, handles[0], h)
			}
			if tc.verdict != nil {
				requireNotLoaded(t, a, sp.id)
			} else {
				requireLoaded(t, a, sp.id)
			}
		})
	}
}

// A guest-key resolver that cannot tell fails the load before anything
// is created, and fails pubsub calls on the space. Admission is asked
// first.
func TestLoadSpace_GuestKeyErrorFailsLoad(t *testing.T) {
	ctx := context.Background()
	a := newOfflineApp(t)
	sp := deriveTestSpace(t, a, "test.guest", true)
	var resolved atomic.Int32
	a.SetGuestKeyFn(func(spaceId string) (crypto.PrivKey, error) {
		resolved.Add(1)
		if spaceId == sp.id {
			return nil, errResolver
		}
		return nil, nil
	})
	hooks := &switchHooks{}
	hooks.refuse(errRefused)
	a.SetSpaceHooks(hooks)

	_, err := a.GetSpace(ctx, sp.id)
	require.ErrorIs(t, err, errRefused)
	assert.Zero(t, resolved.Load(), "a refused load resolves nothing")

	hooks.admit()
	_, err = a.GetSpace(ctx, sp.id)
	require.ErrorIs(t, err, errResolver)
	requireNotLoaded(t, a, sp.id)

	require.ErrorIs(t, a.PubSubPublish(ctx, sp.id, "topic", []byte("x")), errResolver)
	_, err = a.PubSubSubscribe(sp.id, "topic", func(string, string, crypto.PubKey, []byte) {})
	require.ErrorIs(t, err, errResolver)
}

// A seeded load over a husk builds the space; a plain load removes the
// husk and fails at once instead of pulling.
func TestLoadSpace_Husk(t *testing.T) {
	ctx := context.Background()
	a := newOfflineApp(t)

	built := deriveTestSpace(t, a, "test.husk.built", true)
	makeOpenedHusk(t, a.storage.dbPath(built.id), a.storage.anyStoreConfig())
	_, err := built.load(ctx, a)
	require.NoError(t, err)
	requireLoaded(t, a, built.id)

	// A missing space of a network-synced id is pulled: with no node
	// reachable the load waits out its ctx.
	missing := deriveTestSpace(t, a, "test.husk.control", false)
	pullCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	_, err = a.GetSpace(pullCtx, missing.id)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	plain := deriveTestSpace(t, a, "test.husk.plain", false)
	makeOpenedHusk(t, a.storage.dbPath(plain.id), a.storage.anyStoreConfig())
	loadCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	start := time.Now()
	_, err = a.GetSpace(loadCtx, plain.id)
	require.ErrorIs(t, err, errStorageHusk)
	require.NotErrorIs(t, err, context.DeadlineExceeded)
	assert.Less(t, time.Since(start), 5*time.Second, "no pull")
	requireNotLoaded(t, a, plain.id)
	requireNoStoreFiles(t, a.storage.dbPath(plain.id))
}

// SpacePush seeds nothing while no admission is wired or admission
// refuses; admitted, it builds the space a peer advertised.
func TestSpacePush_Admission(t *testing.T) {
	const peerId = "peer.pusher"
	pushCtx := peer.CtxWithPeerId(context.Background(), peerId)
	a := newOfflineApp(t)
	sp := deriveTestSpace(t, a, "test.push", false)
	a.PeerStore().UpdateLocalPeer(peerId, []string{sp.id})

	_, err := a.sync.SpacePush(pushCtx, sp.pushRequest())
	require.ErrorIs(t, err, spacesyncproto.ErrUnexpected)
	requireNotLoaded(t, a, sp.id)

	var asked []string
	var mu sync.Mutex
	verdict := errRefused
	a.SetSpaceHooks(admitFunc(func(_ context.Context, spaceId string) error {
		mu.Lock()
		defer mu.Unlock()
		asked = append(asked, spaceId)
		return verdict
	}))
	_, err = a.sync.SpacePush(pushCtx, sp.pushRequest())
	require.ErrorIs(t, err, spacesyncproto.ErrUnexpected)
	requireNotLoaded(t, a, sp.id)

	mu.Lock()
	verdict = nil
	mu.Unlock()
	unadvertised := deriveTestSpace(t, a, "test.push.unadvertised", false)
	_, err = a.sync.SpacePush(pushCtx, unadvertised.pushRequest())
	require.ErrorIs(t, err, spacesyncproto.ErrUnexpected)
	requireNotLoaded(t, a, unadvertised.id)

	_, err = a.sync.SpacePush(pushCtx, sp.pushRequest())
	require.NoError(t, err)
	requireLoaded(t, a, sp.id)

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{sp.id, unadvertised.id, sp.id, sp.id, sp.id}, asked, "the push, its section and its load each ask")
}
