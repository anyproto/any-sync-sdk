package anysyncsdk

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/anyproto/any-sync/app"
	anyauth "github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/auth/authproto"
	"github.com/anyproto/any-sync/coordinator/coordinatorclient"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/config"
	"github.com/anyproto/any-sync-sdk/handler"
	"github.com/anyproto/any-sync-sdk/internal/anysyncx"
	"github.com/anyproto/any-sync-sdk/space"
)

type grantsSeedProvider struct {
	account ed25519.PrivateKey
	device  ed25519.PrivateKey
	pubKey  crypto.PubKey
}

func newGrantsSeedProvider(t *testing.T) *grantsSeedProvider {
	t.Helper()
	_, accPriv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	_, devPriv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	signKey, err := crypto.NewSigningEd25519PrivKeyFromBytes(accPriv)
	require.NoError(t, err)
	return &grantsSeedProvider{
		account: accPriv,
		device:  devPriv,
		pubKey:  signKey.GetPublic(),
	}
}

func (p *grantsSeedProvider) AccountKey(context.Context) ([]byte, error) { return p.account, nil }
func (p *grantsSeedProvider) DeviceKey(context.Context) ([]byte, error)  { return p.device, nil }

type grantsTestCoord struct {
	coordinatorclient.CoordinatorClient

	mu       sync.Mutex
	resp     *coordinatorproto.GetSyncReceiptResponse
	err      error
	fetches  int
	shareErr error
}

func (c *grantsTestCoord) GetSyncReceipt(context.Context) (*coordinatorproto.GetSyncReceiptResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.fetches++
	if c.err != nil {
		return nil, c.err
	}
	if c.resp == nil {
		return &coordinatorproto.GetSyncReceiptResponse{}, nil
	}
	return c.resp, nil
}

func (c *grantsTestCoord) SpaceMakeShareable(context.Context, string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.shareErr != nil {
		return c.shareErr
	}
	return nil
}

func (c *grantsTestCoord) setReceipt(resp *coordinatorproto.GetSyncReceiptResponse, err error) {
	c.mu.Lock()
	c.resp = resp
	c.err = err
	c.mu.Unlock()
}

func (c *grantsTestCoord) fetchCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.fetches
}

func grantsTestConfig(t *testing.T, dataDir string, netKey crypto.PrivKey) config.Config {
	t.Helper()
	_, coordPub, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	_, treePub, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	_, filePub, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	_, fileNetPub, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)

	rawYAML := fmt.Sprintf(`
id: 6a480c92689ecd56b48b4fe2
networkId: %s
fileNetworkId: %s
nodes:
  - peerId: %s
    addresses: ["127.0.0.1:1"]
    types: ["coordinator"]
  - peerId: %s
    addresses: ["127.0.0.1:2"]
    types: ["tree"]
  - peerId: %s
    addresses: ["127.0.0.1:3"]
    types: ["fileV2"]
`, netKey.GetPublic().Network(), fileNetPub.Network(), coordPub.PeerId(), treePub.PeerId(), filePub.PeerId())

	p2pOff := false
	return config.Config{
		Storage: config.Storage{DataDir: dataDir, Topology: config.StorageShared},
		Network: config.Network{NodeConfYAML: []byte(rawYAML)},
		P2P:     config.P2P{Enabled: &p2pOff},
		Types: []handler.Type{{
			Id:   "grants-note",
			Name: "GrantsNote",
			Datasets: []handler.Dataset{{
				Name:        "notes",
				DataVersion: "v1",
				Handler:     handler.DefaultHandler{},
			}},
		}},
	}
}

func TestAccountGrants_LifecycleParkingResumeAndPersistence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	netKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	acc1 := newGrantsSeedProvider(t)
	dataDir := t.TempDir()

	coord := &grantsTestCoord{
		resp: &coordinatorproto.GetSyncReceiptResponse{
			Enforced:   true,
			RetryAfter: 60,
		},
	}
	t.Cleanup(anysyncx.WrapComponentsForTest(func(c app.Component) app.Component {
		if real, ok := c.(coordinatorclient.CoordinatorClient); ok {
			coord.CoordinatorClient = real
			return coord
		}
		return c
	}))

	sdk, err := Open(ctx, grantsTestConfig(t, dataDir, netKey), acc1)
	require.NoError(t, err)
	closed := false
	t.Cleanup(func() {
		if !closed {
			_ = sdk.Close()
		}
	})

	require.Eventually(t, func() bool {
		st := sdk.Account().Grants()
		return st.Fetched && st.Enforced && st.PlanRequired
	}, 5*time.Second, 20*time.Millisecond)

	st := sdk.Account().Grants()
	assert.True(t, st.Enforced)
	assert.True(t, st.PlanRequired)
	assert.False(t, st.SyncWrite)
	assert.False(t, st.FileWrite)
	assert.True(t, st.Fetched)
	assert.True(t, st.ValidUntil.IsZero())
	assert.Equal(t, "sync_write", space.GrantPermSyncWrite.String())
	assert.Equal(t, "file_write", space.GrantPermFileWrite.String())
	assert.Equal(t, "unknown", space.GrantPerm(99).String())
	assert.False(t, sdk.Account().CanWrite(space.GrantPermSyncWrite, ""))
	assert.False(t, sdk.Account().CanWrite(space.GrantPermFileWrite, ""))
	assert.False(t, sdk.Account().CanWrite(space.GrantPerm(99), ""))

	// Subscribe to grant updates before issuing a receipt.
	var (
		subMu  sync.Mutex
		events []space.GrantState
	)
	unsub := sdk.Account().SubscribeGrants(func(ev space.GrantState) {
		subMu.Lock()
		events = append(events, ev)
		subMu.Unlock()
	})
	defer unsub()

	// Local space + object + child space + file attach all work locally without a grant.
	org, err := sdk.Spaces().Create(ctx, space.CreateRequest{
		Name:      "Org Without Plan",
		SpaceType: space.SpaceTypeOrganization,
	})
	require.NoError(t, err)

	objId, err := org.Objects().Create(ctx, space.CreateObjectOpts{Type: "grants-note"})
	require.NoError(t, err)

	blob := bytes.Repeat([]byte("plan-parked-file-content-"), 300) // > InlineMaxSize
	fileInfo, err := org.Files().Attach(ctx, objId, bytes.NewReader(blob), space.AttachOpts{
		Name: "report.bin",
		Mime: "application/octet-stream",
	})
	require.NoError(t, err)
	assert.False(t, fileInfo.Inline)
	assert.False(t, fileInfo.Durable)

	// File backup parks in FileStatePlanRequired with 0 attempts and counts in Stats.PlanRequired.
	require.Eventually(t, func() bool {
		fst, sErr := org.Files().Status(ctx, fileInfo.FileId)
		return sErr == nil && fst.State == space.FileStatePlanRequired && fst.Attempts == 0
	}, 5*time.Second, 20*time.Millisecond)

	stats, err := org.Files().Stats(ctx)
	require.NoError(t, err)
	assert.Equal(t, space.FileStats{Total: 1, PlanRequired: 1}, stats)

	// Child space creation succeeds locally without writing a coordinator Refusal row;
	// RetryPush and ACL writes return space.ErrPlanRequired.
	child, err := sdk.Spaces().CreateChild(ctx, space.CreateChildRequest{
		ParentSpaceId: org.Id(),
		Name:          "Child Without Plan",
	})
	require.NoError(t, err)

	childInfo := child.Info()
	assert.Equal(t, space.RefusalNone, childInfo.Refusal)

	fetchesBefore := coord.fetchCount()
	err = sdk.Spaces().RetryPush(ctx, child.Id())
	require.ErrorIs(t, err, space.ErrPlanRequired)
	require.Eventually(t, func() bool {
		return coord.fetchCount() > fetchesBefore
	}, 3*time.Second, 20*time.Millisecond, "RetryPush while restricted triggers debounced AuthRefresh")

	_, err = org.ACL().CreateInvite(ctx)
	require.ErrorIs(t, err, space.ErrPlanRequired)

	_, otherPub, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	err = org.ACL().AddAccounts(ctx, []space.MemberAdd{{
		Identity:   otherPub.Account(),
		Permission: space.PermissionWriter,
	}})
	require.ErrorIs(t, err, space.ErrPlanRequired)

	// Issue a per-space grant first and verify per-space CanWrite isolation.
	nowUnix := uint64(time.Now().Unix())
	validUntil := nowUnix + 3600
	perSpaceRaw, err := anyauth.IssueReceipt(netKey, anyauth.ReceiptParams{
		Account:    acc1.pubKey,
		IssuedAt:   nowUnix,
		ValidUntil: validUntil,
		Grants: []*authproto.Grant{{
			Perms:      []authproto.Permission{authproto.Permission_SyncWrite},
			ValidUntil: validUntil,
			Scope: &authproto.Grant_Spaces{
				Spaces: &authproto.SpaceList{SpaceIds: []string{org.Id()}},
			},
		}},
	})
	require.NoError(t, err)
	coord.setReceipt(&coordinatorproto.GetSyncReceiptResponse{
		Receipt:  perSpaceRaw,
		Enforced: true,
	}, nil)
	sdk.Account().RefreshGrants()

	require.Eventually(t, func() bool {
		return sdk.Account().CanWrite(space.GrantPermSyncWrite, org.Id())
	}, 5*time.Second, 20*time.Millisecond)
	assert.False(t, sdk.Account().CanWrite(space.GrantPermSyncWrite, child.Id()))
	assert.False(t, sdk.Account().CanWrite(space.GrantPermSyncWrite, ""))
	assert.True(t, sdk.Account().Grants().PlanRequired, "account-wide sync writes still require a plan")

	// Issue a full account-wide sync + file grant and trigger ExpectGrants.
	fullValidUntil := nowUnix + 7200
	fullRaw, err := anyauth.IssueReceipt(netKey, anyauth.ReceiptParams{
		Account:    acc1.pubKey,
		IssuedAt:   nowUnix,
		ValidUntil: fullValidUntil,
		Grants: []*authproto.Grant{{
			Perms: []authproto.Permission{
				authproto.Permission_SyncWrite,
				authproto.Permission_FileWrite,
			},
			ValidUntil: fullValidUntil,
			Scope:      &authproto.Grant_AllSpaces{AllSpaces: true},
		}},
	})
	require.NoError(t, err)
	coord.setReceipt(&coordinatorproto.GetSyncReceiptResponse{
		Receipt:  fullRaw,
		Enforced: true,
	}, nil)
	sdk.Account().ExpectGrants()

	require.Eventually(t, func() bool {
		subMu.Lock()
		defer subMu.Unlock()
		return len(events) > 0 && !events[len(events)-1].PlanRequired &&
			events[len(events)-1].SyncWrite && events[len(events)-1].FileWrite
	}, 5*time.Second, 20*time.Millisecond)

	granted := sdk.Account().Grants()
	assert.True(t, granted.Enforced)
	assert.False(t, granted.PlanRequired)
	assert.True(t, granted.SyncWrite)
	assert.True(t, granted.FileWrite)
	assert.True(t, granted.Fetched)
	assert.Equal(t, time.Unix(int64(fullValidUntil), 0).UTC(), granted.ValidUntil)
	assert.True(t, sdk.Account().CanWrite(space.GrantPermSyncWrite, ""))
	assert.True(t, sdk.Account().CanWrite(space.GrantPermFileWrite, org.Id()))

	// Parked durable job wakes automatically and clears PlanRequired.
	require.Eventually(t, func() bool {
		fst, sErr := org.Files().Status(ctx, fileInfo.FileId)
		return sErr == nil && fst.State != space.FileStatePlanRequired
	}, 5*time.Second, 20*time.Millisecond)

	// Close and re-open while coordinator fails: persisted device-local receipt restores grants immediately.
	closed = true
	require.NoError(t, sdk.Close())

	coord.setReceipt(nil, errors.New("coordinator offline"))
	sdk2, err := Open(ctx, grantsTestConfig(t, dataDir, netKey), acc1)
	require.NoError(t, err)
	restored := sdk2.Account().Grants()
	assert.True(t, restored.Enforced)
	assert.False(t, restored.PlanRequired)
	assert.True(t, restored.SyncWrite)
	assert.True(t, restored.FileWrite)
	assert.Equal(t, time.Unix(int64(fullValidUntil), 0).UTC(), restored.ValidUntil)
	require.NoError(t, sdk2.Close())

	// Account switch (fresh account on a new dir, plus same receipt store dir isolation):
	// acc2 must not inherit acc1's saved receipt when coordinator enforces grants with empty receipt.
	coord.setReceipt(&coordinatorproto.GetSyncReceiptResponse{
		Enforced:   true,
		RetryAfter: 60,
	}, nil)
	acc2 := newGrantsSeedProvider(t)
	sdk3, err := Open(ctx, grantsTestConfig(t, t.TempDir(), netKey), acc2)
	require.NoError(t, err)
	defer func() { _ = sdk3.Close() }()
	require.Eventually(t, func() bool {
		g := sdk3.Account().Grants()
		return g.Fetched && g.Enforced && g.PlanRequired && !g.SyncWrite && !g.FileWrite
	}, 5*time.Second, 20*time.Millisecond)
}

func TestAccountGrants_SubscribeCallbackCanCloseSDK(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	netKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	acc := newGrantsSeedProvider(t)

	coord := &grantsTestCoord{
		resp: &coordinatorproto.GetSyncReceiptResponse{
			Enforced:   true,
			RetryAfter: 60,
		},
	}
	t.Cleanup(anysyncx.WrapComponentsForTest(func(c app.Component) app.Component {
		if real, ok := c.(coordinatorclient.CoordinatorClient); ok {
			coord.CoordinatorClient = real
			return coord
		}
		return c
	}))

	sdk, err := Open(ctx, grantsTestConfig(t, t.TempDir(), netKey), acc)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return sdk.Account().Grants().Fetched }, 5*time.Second, 20*time.Millisecond)

	closedCh := make(chan error, 1)
	var once sync.Once
	sdk.Account().SubscribeGrants(func(space.GrantState) {
		once.Do(func() {
			closedCh <- sdk.Close()
		})
	})

	nowUnix := uint64(time.Now().Unix())
	raw, err := anyauth.IssueReceipt(netKey, anyauth.ReceiptParams{
		Account:    acc.pubKey,
		IssuedAt:   nowUnix,
		ValidUntil: nowUnix + 3600,
		Grants: []*authproto.Grant{{
			Perms:      []authproto.Permission{authproto.Permission_SyncWrite},
			ValidUntil: nowUnix + 3600,
			Scope:      &authproto.Grant_AllSpaces{AllSpaces: true},
		}},
	})
	require.NoError(t, err)
	coord.setReceipt(&coordinatorproto.GetSyncReceiptResponse{Receipt: raw, Enforced: true}, nil)
	sdk.Account().RefreshGrants()

	select {
	case closeErr := <-closedCh:
		require.NoError(t, closeErr)
	case <-time.After(10 * time.Second):
		require.FailNow(t, "SDK.Close inside SubscribeGrants callback deadlocked")
	}
}
