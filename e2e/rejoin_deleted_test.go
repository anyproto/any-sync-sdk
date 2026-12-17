package e2e

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	anysyncsdk "github.com/anyproto/any-sync-sdk"
	"github.com/anyproto/any-sync-sdk/config"
	"github.com/anyproto/any-sync-sdk/internal/spaceimpl"
	"github.com/anyproto/any-sync-sdk/space"
)

// rejoinNet is an owner with a shared space and a member account with two
// devices on it.
type rejoinNet struct {
	t    *testing.T
	ctx  context.Context
	yaml []byte

	alice  *anysyncsdk.SDK
	shared space.Space
	objId  string
	typeId string
	propId string

	bobId string
	bobA  *rejoinDevice
	bobB  *rejoinDevice
}

type rejoinDevice struct {
	*anysyncsdk.SDK
	dir   string
	prov  *fixedSeedProvider
	close func()
}

func newRejoinNet(t *testing.T) *rejoinNet {
	t.Helper()
	yaml, confPath, err := loadAnySyncNetwork()
	if err != nil {
		t.Skipf("no any-sync network config available: %v", err)
	}
	t.Logf("using any-sync network config from %s", confPath)
	if testing.Short() {
		t.Skip("re-join e2e is slow; rerun without -short")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	t.Cleanup(cancel)
	n := &rejoinNet{t: t, ctx: ctx, yaml: yaml}

	n.alice = n.open(&rejoinDevice{dir: t.TempDir(), prov: newFixedSeedProvider(t)}, true).SDK
	provA := newFixedSeedProvider(t)
	_, deviceB, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	n.bobA = n.open(&rejoinDevice{dir: t.TempDir(), prov: provA}, true)
	n.bobB = n.open(&rejoinDevice{dir: t.TempDir(), prov: &fixedSeedProvider{account: provA.account, device: deviceB}}, true)
	n.bobId = n.bobA.Account().Id()

	n.shared, err = n.alice.Spaces().Create(ctx, space.CreateRequest{Name: "Shared"})
	require.NoError(t, err)
	n.typeId, err = n.shared.Types().Create(ctx, space.TypeCreateParams{Name: "Doc"})
	require.NoError(t, err)
	n.propId, err = n.shared.Types().AddProperty(ctx, n.typeId, space.PropertyDraft{
		Name: "Title", XKey: "title", Kind: space.PropertyKindString,
	})
	require.NoError(t, err)
	n.objId, err = n.shared.Objects().Create(ctx, space.CreateObjectOpts{Type: n.typeId})
	require.NoError(t, err)
	_, err = n.shared.Properties().Set(ctx, n.objId, n.typeId, map[string]any{n.propId: "Casablanca"})
	require.NoError(t, err)

	_, err = n.bobA.Spaces().Join(ctx, space.JoinRequest{Invite: n.invite()})
	require.ErrorIs(t, err, space.ErrJoinPending)
	n.accept()
	n.both(space.StatusActive)
	n.reads(n.bobA)
	n.reads(n.bobB)
	return n
}

// open starts a device on its data dir; offline gives it a network whose
// nodes do not answer.
func (n *rejoinNet) open(d *rejoinDevice, online bool) *rejoinDevice {
	n.t.Helper()
	yaml := n.yaml
	if !online {
		yaml = nodesAt(n.t, yaml, "127.0.0.1:1")
	}
	forgetStoredNodeconf(n.t, d.dir)
	p2p := false
	sdk, err := anysyncsdk.Open(n.ctx, config.Config{
		Storage: config.Storage{DataDir: d.dir, Topology: config.StorageShared},
		Network: config.Network{NodeConfYAML: yaml},
		P2P:     config.P2P{Enabled: &p2p},
	}, d.prov)
	require.NoError(n.t, err)
	var once sync.Once
	out := &rejoinDevice{SDK: sdk, dir: d.dir, prov: d.prov}
	out.close = func() { once.Do(func() { _ = sdk.Close() }) }
	n.t.Cleanup(out.close)
	return out
}

// invite replaces the space's invite and returns the token of the new one.
func (n *rejoinNet) invite() string {
	n.t.Helper()
	var inv space.Invite
	var err error
	require.True(n.t, waitFor(n.ctx, 60*time.Second, 500*time.Millisecond, func() bool {
		if err = n.shared.ACL().RevokeAllInvites(n.ctx); err != nil {
			return false
		}
		inv, err = n.shared.ACL().CreateInvite(n.ctx)
		return err == nil
	}), "alice: CreateInvite: %v", err)
	token, err := space.EncodeInvite(inv)
	require.NoError(n.t, err)
	return token
}

func (n *rejoinNet) accept() {
	n.t.Helper()
	req := awaitJoinRequest(n.t, n.ctx, n.shared, n.bobId)
	require.NoError(n.t, n.shared.ACL().AcceptRequest(n.ctx, req.RecordId, space.PermissionWriter))
}

func (n *rejoinNet) status(d *rejoinDevice) space.Status {
	n.t.Helper()
	return bobStatus(n.t, n.ctx, d.SDK, n.shared.Id())
}

// both waits until the two devices of the member read want.
func (n *rejoinNet) both(want space.Status) {
	n.t.Helper()
	require.True(n.t, waitFor(n.ctx, 2*time.Minute, 500*time.Millisecond, func() bool {
		_ = n.bobA.Spaces().SyncSpaceList(n.ctx)
		_ = n.bobB.Spaces().SyncSpaceList(n.ctx)
		return n.status(n.bobA) == want && n.status(n.bobB) == want
	}), "want %v on both devices, A reads %v, B reads %v", want, n.status(n.bobA), n.status(n.bobB))
}

// reads waits until the device serves the owner's object.
func (n *rejoinNet) reads(d *rejoinDevice) space.Space {
	n.t.Helper()
	var sp space.Space
	require.True(n.t, waitFor(n.ctx, 2*time.Minute, 500*time.Millisecond, func() bool {
		var err error
		if sp, err = d.Spaces().Get(n.ctx, n.shared.Id()); err != nil {
			return false
		}
		_ = sp.SyncHeads(n.ctx)
		rec, err := sp.Properties().Get(n.ctx, n.objId)
		return err == nil && rec != nil && rec.GetString(n.typeId, n.propId) == "Casablanca"
	}), "the owner's object never arrived")
	return sp
}

// writes proves the member's role: an object the member creates reaches
// the owner.
func (n *rejoinNet) writes(sp space.Space) {
	n.t.Helper()
	objId, err := sp.Objects().Create(n.ctx, space.CreateObjectOpts{Type: n.typeId})
	require.NoError(n.t, err)
	_, err = sp.Properties().Set(n.ctx, objId, n.typeId, map[string]any{n.propId: "Vertigo"})
	require.NoError(n.t, err)
	require.True(n.t, waitFor(n.ctx, 2*time.Minute, 500*time.Millisecond, func() bool {
		_ = n.shared.SyncHeads(n.ctx)
		rec, err := n.shared.Properties().Get(n.ctx, objId)
		return err == nil && rec != nil && rec.GetString(n.typeId, n.propId) == "Vertigo"
	}), "the member's object never reached the owner")
}

// deleteOnA deletes the space on device A and waits until both devices
// have dropped it with its storage.
func (n *rejoinNet) deleteOnA() {
	n.t.Helper()
	require.NoError(n.t, n.bobA.Spaces().Delete(n.ctx, n.shared.Id()))
	n.both(space.StatusDeleted)
	require.NoFileExists(n.t, filepath.Join(n.bobA.dir, "anysync", n.shared.Id()+".db"))
}

// A member who deleted the space is still on its ACL: a new invite loads
// the space on every device with nothing for the owner to approve. The
// invite must be a live one, and the space can be deleted and joined
// again any number of times.
func TestE2E_RejoinDeleted_StillMember(t *testing.T) {
	t.Parallel()
	n := newRejoinNet(t)
	gone := n.invite()
	token := n.invite()
	// A value only the member's account sees.
	read, err := n.shared.Types().AddProperty(n.ctx, n.typeId, space.PropertyDraft{
		Name: "Read", Kind: space.PropertyKindBoolean, Scope: space.ScopeAccount,
	})
	require.NoError(t, err)
	sp := n.reads(n.bobA)
	require.True(t, waitFor(n.ctx, time.Minute, 500*time.Millisecond, func() bool {
		_ = sp.SyncHeads(n.ctx)
		_, err = sp.Properties().Set(n.ctx, n.objId, n.typeId, map[string]any{read: true})
		return err == nil
	}), "set the account value: %v", err)

	for range 2 {
		n.deleteOnA()
		_, err := n.bobA.Spaces().Join(n.ctx, space.JoinRequest{Invite: gone})
		require.ErrorIs(t, err, space.ErrInviteNotFound)
		require.Equal(t, space.StatusDeleted, n.status(n.bobA), "a gone invite revives nothing")

		_, err = n.bobA.Spaces().Join(n.ctx, space.JoinRequest{Invite: token})
		require.ErrorIs(t, err, space.ErrJoinPending)
		n.both(space.StatusActive)
		for _, d := range []*rejoinDevice{n.bobB, n.bobA} {
			sp := n.reads(d)
			require.True(t, waitFor(n.ctx, time.Minute, 500*time.Millisecond, func() bool {
				rec, err := sp.Properties().Get(n.ctx, n.objId)
				return err == nil && rec != nil && rec.GetBool(n.typeId, read)
			}), "the account value is gone")
		}
		n.writes(n.reads(n.bobA))
	}
	_ = n.shared.SyncHeads(n.ctx)
	reqs, err := n.shared.Members().JoinRequests(n.ctx)
	require.NoError(t, err)
	assert.Empty(t, reqs, "a member posts no join request")
}

// A member who deleted the space and was removed by the owner asks again:
// both devices read joining, a decline leaves the row re-joinable, and an
// accept loads the space.
func TestE2E_RejoinDeleted_Removed(t *testing.T) {
	t.Parallel()
	n := newRejoinNet(t)
	n.deleteOnA()
	require.NoError(t, n.shared.ACL().RemoveAccounts(n.ctx, []string{n.bobId}))
	token := n.invite()

	_, err := n.bobB.Spaces().Join(n.ctx, space.JoinRequest{Invite: token})
	require.ErrorIs(t, err, space.ErrJoinPending)
	n.both(space.StatusJoining)
	awaitJoinRequest(t, n.ctx, n.shared, n.bobId)
	require.NoError(t, n.shared.ACL().DeclineRequest(n.ctx, n.bobId))
	n.both(space.StatusDeleted)

	_, err = n.bobA.Spaces().Join(n.ctx, space.JoinRequest{Invite: token})
	require.ErrorIs(t, err, space.ErrJoinPending)
	n.accept()
	n.both(space.StatusActive)
	n.reads(n.bobB)
	n.writes(n.reads(n.bobA))
}

// One device deletes the space offline while the other deletes it and
// joins again. Both end in the same status, so does a device that replays
// the account from the network, and a further Join brings the space back.
func TestE2E_RejoinDeleted_ConcurrentDelete(t *testing.T) {
	t.Parallel()
	n := newRejoinNet(t)
	token := n.invite()

	n.bobB.close()
	offline := n.open(n.bobB, false)
	require.NoError(t, offline.Spaces().Delete(n.ctx, n.shared.Id()))
	require.Equal(t, space.StatusDeleted, n.status(offline))

	require.NoError(t, n.bobA.Spaces().Delete(n.ctx, n.shared.Id()))
	_, err := n.bobA.Spaces().Join(n.ctx, space.JoinRequest{Invite: token})
	require.ErrorIs(t, err, space.ErrJoinPending)
	require.True(t, waitFor(n.ctx, 2*time.Minute, 500*time.Millisecond, func() bool {
		return n.status(n.bobA) == space.StatusActive
	}))

	offline.close()
	n.bobB = n.open(offline, true)
	// A row B writes after its delete: once A holds it, the two changes
	// have met on A, and the same the other way round.
	mark := func(from, to *rejoinDevice, key string) {
		t.Helper()
		require.NoError(t, from.Spaces().SetSettings(n.ctx, n.shared.Id(), map[string]any{key: true}, nil))
		require.True(t, waitFor(n.ctx, 2*time.Minute, 500*time.Millisecond, func() bool {
			_ = from.Spaces().SyncSpaceList(n.ctx)
			_ = to.Spaces().SyncSpaceList(n.ctx)
			return settingOf(t, n.ctx, to.SDK, n.shared.Id(), key) == true
		}), "%s never arrived", key)
	}
	mark(n.bobB, n.bobA, "fromB")
	mark(n.bobA, n.bobB, "fromA")
	merged := n.status(n.bobA)
	t.Logf("a delete against a re-join ends %v", merged)
	require.Contains(t, []space.Status{space.StatusActive, space.StatusDeleted}, merged)
	n.both(merged)

	_, deviceC, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	fresh := n.open(&rejoinDevice{dir: t.TempDir(), prov: &fixedSeedProvider{account: n.bobA.prov.account, device: deviceC}}, true)
	require.True(t, waitFor(n.ctx, 2*time.Minute, 500*time.Millisecond, func() bool {
		_ = fresh.Spaces().SyncSpaceList(n.ctx)
		return settingOf(t, n.ctx, fresh.SDK, n.shared.Id(), "fromA") == true
	}))
	assert.Equal(t, merged, n.status(fresh), "a replay reads the same status")

	if merged == space.StatusDeleted {
		_, err = n.bobB.Spaces().Join(n.ctx, space.JoinRequest{Invite: token})
		require.ErrorIs(t, err, space.ErrJoinPending)
		n.both(space.StatusActive)
	}
	n.reads(n.bobA)
	n.reads(n.bobB)
}

// Join revives neither the owner's own deleted space nor a space the
// network has deleted.
func TestE2E_RejoinDeleted_OwnerDelete(t *testing.T) {
	t.Parallel()
	restore := spaceimpl.SetDeletionReconcileIntervalForTest(time.Second)
	defer restore()
	n := newRejoinNet(t)
	revoked := n.invite()
	token := n.invite()
	n.deleteOnA()

	require.NoError(t, n.alice.Spaces().Delete(n.ctx, n.shared.Id()))
	for name, invite := range map[string]string{"live": token, "revoked": revoked} {
		_, err := n.alice.Spaces().Join(n.ctx, space.JoinRequest{Invite: invite})
		require.ErrorIs(t, err, space.ErrSpaceDeleted, "%s invite", name)
	}
	assert.Equal(t, space.StatusDeleted, bobStatus(t, n.ctx, n.alice, n.shared.Id()))
}

// settingOf reads one client setting off sdk's row of spaceId.
func settingOf(t *testing.T, ctx context.Context, sdk *anysyncsdk.SDK, spaceId, key string) any {
	t.Helper()
	infos, err := sdk.Spaces().List(ctx)
	require.NoError(t, err)
	for _, si := range infos {
		if si.Id == spaceId {
			return si.Settings[key]
		}
	}
	return nil
}
