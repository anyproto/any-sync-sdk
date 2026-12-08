package anysyncx

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"testing"
	"time"

	"github.com/anyproto/any-sync/coordinator/inboxclient"
	"github.com/anyproto/any-sync/coordinator/subscribeclient"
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

func TestHeadlessSkipsSubscribeAndInbox(t *testing.T) {
	// Minimal self-contained nodeconf YAML so this test runs offline without test-etc.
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
	openApp := func(headless bool) *App {
		t.Helper()
		a, err := New(ctx, config.Config{
			Storage:  config.Storage{DataDir: t.TempDir(), Topology: config.StorageShared},
			Network:  config.Network{NodeConfYAML: rawConf},
			P2P:      config.P2P{Enabled: &p2pOff},
			Headless: headless,
		}, newTestSeedProvider(t))
		require.NoError(t, err)
		t.Cleanup(func() { _ = a.Close(context.Background()) })
		return a
	}

	normal := openApp(false)
	assert.NotNil(t, normal.InboxClient(), "non-headless app registers inboxclient")
	assert.NotNil(t, normal.a.Component(subscribeclient.CName), "non-headless app registers subscribeclient")
	assert.NotNil(t, normal.a.Component(inboxclient.CName), "non-headless app registers inboxclient component")

	headless := openApp(true)
	assert.Nil(t, headless.InboxClient(), "headless app must not register inboxclient")
	assert.Nil(t, headless.a.Component(subscribeclient.CName), "headless app must not register subscribeclient")
	assert.Nil(t, headless.a.Component(inboxclient.CName), "headless app must not register inboxclient component")
}
