package anysyncx

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/auth/authclient"
	"github.com/anyproto/any-sync/auth/authproto"
	"github.com/anyproto/any-sync/commonspace/sync/syncdeps"
	"github.com/anyproto/any-sync/coordinator/inboxclient"
	"github.com/anyproto/any-sync/coordinator/subscribeclient"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/net/secureservice"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/config"
)

type testSeedProvider struct {
	account, device []byte
}

func newTestSeedProvider(t *testing.T) *testSeedProvider {
	t.Helper()
	_, accPriv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	_, devPriv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	return &testSeedProvider{account: accPriv, device: devPriv}
}

func (p *testSeedProvider) AccountKey(_ context.Context) ([]byte, error) { return p.account, nil }
func (p *testSeedProvider) DeviceKey(_ context.Context) ([]byte, error)  { return p.device, nil }

type headerProviderSpy struct {
	secureservice.SecureService
	setCalls atomic.Int32
	current  atomic.Pointer[peer.HeaderProvider]
}

func (s *headerProviderSpy) SetHeaderProvider(hp peer.HeaderProvider) {
	s.setCalls.Add(1)
	if hp == nil {
		s.current.Store(nil)
	} else {
		s.current.Store(&hp)
	}
	s.SecureService.SetHeaderProvider(hp)
}

func TestHeadlessSkipsSubscribeInboxAndAuthClient(t *testing.T) {
	rawConf := []byte(`
id: 6a480c92689ecd56b48b4fe2
networkId: N4Gvo335c3w7y5P8R9jQ1m2b3v4c5x6z7a8s9d0f1g2h3j4k
nodes:
  - peerId: 12D3KooWBu3fmj2r3r5t6y7u8i9o0p1a2s3d4f5g6h7j8k9l0z1x
    addresses: ["127.0.0.1:1"]
    types: ["coordinator"]
  - peerId: 12D3KooWCu3fmj2r3r5t6y7u8i9o0p1a2s3d4f5g6h7j8k9l0z1y
    addresses: ["127.0.0.1:2"]
    types: ["tree"]
`)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	p2pOff := false
	openApp := func(headless bool) (*App, *headerProviderSpy) {
		t.Helper()
		var spy *headerProviderSpy
		restore := WrapComponentsForTest(func(c app.Component) app.Component {
			if ss, ok := c.(secureservice.SecureService); ok {
				spy = &headerProviderSpy{SecureService: ss}
				return spy
			}
			return c
		})
		defer restore()

		a, err := New(ctx, config.Config{
			Storage:  config.Storage{DataDir: t.TempDir(), Topology: config.StorageShared},
			Network:  config.Network{NodeConfYAML: rawConf},
			P2P:      config.P2P{Enabled: &p2pOff},
			Headless: headless,
		}, newTestSeedProvider(t))
		require.NoError(t, err)
		t.Cleanup(func() { _ = a.Close(context.Background()) })
		require.NotNil(t, spy)
		return a, spy
	}

	normal, normalSpy := openApp(false)
	assert.NotNil(t, normal.InboxClient(), "non-headless app registers inboxclient")
	assert.NotNil(t, normal.a.Component(subscribeclient.CName), "non-headless app registers subscribeclient")
	assert.NotNil(t, normal.a.Component(inboxclient.CName), "non-headless app registers inboxclient component")
	assert.NotNil(t, normal.a.Component(authclient.CName), "non-headless app registers authclient")
	assert.NotNil(t, normal.a.Component(authclient.CNameStore), "non-headless app registers receipt store")
	assert.NotNil(t, normal.a.Component(syncdeps.CNamePushGate), "non-headless app registers push gate")
	assert.EqualValues(t, 1, normalSpy.setCalls.Load(), "non-headless app attaches receipt header provider")
	assert.NotNil(t, normalSpy.current.Load(), "non-headless app holds active header provider")

	headless, headlessSpy := openApp(true)
	assert.Nil(t, headless.InboxClient(), "headless app must not register inboxclient")
	assert.Nil(t, headless.a.Component(subscribeclient.CName), "headless app must not register subscribeclient")
	assert.Nil(t, headless.a.Component(inboxclient.CName), "headless app must not register inboxclient component")
	assert.Nil(t, headless.a.Component(authclient.CName), "headless app must not register authclient")
	assert.Nil(t, headless.a.Component(authclient.CNameStore), "headless app must not register receipt store")
	assert.Nil(t, headless.a.Component(syncdeps.CNamePushGate), "headless app must not register push gate")
	assert.Zero(t, headlessSpy.setCalls.Load(), "headless app must not attach receipt header provider")
	assert.Nil(t, headlessSpy.current.Load(), "headless app holds no header provider")

	assert.True(t, headless.CanWrite(authproto.Permission_SyncWrite, "space-1"))
	assert.True(t, headless.CanWrite(authproto.Permission_FileWrite, ""))
	assert.Equal(t, authclient.State{}, headless.AuthState())
	headless.WriteDenied("peer-1", authproto.Permission_SyncWrite, "space-1")
	headless.AuthRefresh()
	headless.AuthExpectGrants()
	unsub := headless.AuthObserve(func(authclient.State) {})
	unsub()
}
