package e2e

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	anysyncsdk "github.com/anyproto/any-sync-sdk"
	"github.com/anyproto/any-sync-sdk/config"
	"github.com/anyproto/any-sync-sdk/internal/spaceimpl"
	"github.com/anyproto/any-sync-sdk/space"
)

// membership is an owner's space and one more account, for the tests of
// a member the owner removes.
type membership struct {
	t      *testing.T
	ctx    context.Context
	alice  *anysyncsdk.SDK
	bob    *anysyncsdk.SDK
	sp     space.Space
	typeId string
}

// newMembership opens both accounts and creates Alice's space. It skips
// the test when no network is configured.
func newMembership(t *testing.T) *membership {
	t.Helper()
	yaml, confPath, err := loadAnySyncNetwork()
	if err != nil {
		t.Skipf("no any-sync network config available: %v", err)
	}
	t.Logf("using any-sync network config from %s", confPath)
	if testing.Short() {
		t.Skip("needs a live network; rerun without -short")
	}
	t.Cleanup(spaceimpl.SetOneToOneInboxIntervalsForTest(time.Second, time.Second))
	t.Cleanup(spaceimpl.SetJoinReconcileIntervalForTest(2 * time.Second))
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	t.Cleanup(cancel)

	open := func(name string) *anysyncsdk.SDK {
		lanOff := false
		sdk, err := anysyncsdk.Open(ctx, config.Config{
			Storage: config.Storage{DataDir: t.TempDir(), Topology: config.StorageShared},
			Network: config.Network{NodeConfYAML: yaml},
			P2P:     config.P2P{LocalDiscovery: &lanOff},
		}, newFixedSeedProvider(t))
		require.NoError(t, err, "%s: Open", name)
		t.Cleanup(func() { _ = sdk.Close() })
		return sdk
	}
	m := &membership{t: t, ctx: ctx, alice: open("alice"), bob: open("bob")}
	m.sp, err = m.alice.Spaces().Create(ctx, space.CreateRequest{Name: "Team"})
	require.NoError(t, err)
	m.typeId, err = m.sp.Types().Create(ctx, space.TypeCreateParams{Name: "Note"})
	require.NoError(t, err)
	return m
}

// add makes Bob a writer and waits for the invite on his device.
func (m *membership) add() {
	m.t.Helper()
	err := m.sp.ACL().AddAccounts(m.ctx, []space.MemberAdd{
		{Identity: m.bob.Account().Id(), Permission: space.PermissionWriter},
	})
	if isNoNetworkErr(err) {
		m.t.Skipf("network unreachable on AddAccounts: %v", err)
	}
	require.NoError(m.t, err)
	m.waitBobStatus(space.StatusInvitePending)
}

func (m *membership) remove() {
	m.t.Helper()
	require.NoError(m.t, m.sp.ACL().RemoveAccounts(m.ctx, []string{m.bob.Account().Id()}))
}

// accept accepts the invite on Bob's device and returns the loaded
// space.
func (m *membership) accept() space.Space {
	m.t.Helper()
	sp, err := m.bob.Spaces().AcceptInvite(m.ctx, m.sp.Id())
	if err != nil {
		require.ErrorIs(m.t, err, space.ErrInviteAcceptPending)
	}
	m.waitBobStatus(space.StatusActive)
	if sp == nil {
		require.Eventually(m.t, func() bool {
			sp, err = m.bob.Spaces().Get(m.ctx, m.sp.Id())
			return err == nil
		}, 90*time.Second, time.Second, "bob: Get after the accept")
	}
	return sp
}

func (m *membership) waitBobStatus(want space.Status) {
	m.t.Helper()
	require.Eventually(m.t, func() bool {
		si, ok := infoByID(m.t, m.ctx, m.bob, m.sp.Id())
		return ok && si.Status == want
	}, 2*time.Minute, time.Second, "bob's row never read %v", want)
}

// note creates a note in sp.
func (m *membership) note(sp space.Space) string {
	m.t.Helper()
	id, err := sp.Objects().Create(m.ctx, space.CreateObjectOpts{Type: m.typeId})
	require.NoError(m.t, err)
	return id
}

// waitReads waits until sp reads every one of the notes.
func (m *membership) waitReads(sp space.Space, who string, notes ...string) {
	m.t.Helper()
	for _, id := range notes {
		require.Eventually(m.t, func() bool {
			_ = sp.SyncHeads(m.ctx)
			row, err := sp.Objects().Get(m.ctx, id)
			return err == nil && row != nil
		}, 2*time.Minute, time.Second, "%s never read note %s", who, id)
	}
}

// An account the owner removed before it accepted the invite gets no
// space: the accept is refused and the row reads deleted.
func TestE2E_RemovedMember_AcceptAfterRemoval(t *testing.T) {
	t.Parallel()
	m := newMembership(t)
	m.note(m.sp)
	m.add()
	m.remove()
	m.note(m.sp)

	_, err := m.bob.Spaces().AcceptInvite(m.ctx, m.sp.Id())
	require.ErrorIs(t, err, space.ErrNotMember)
	si, ok := infoByID(t, m.ctx, m.bob, m.sp.Id())
	require.True(t, ok)
	assert.Equal(t, space.StatusDeleted, si.Status)
	_, err = m.bob.Spaces().Get(m.ctx, m.sp.Id())
	require.ErrorIs(t, err, space.ErrSpaceDeleted)
	assert.Never(t, func() bool {
		si, ok := infoByID(t, m.ctx, m.bob, m.sp.Id())
		return !ok || si.Status != space.StatusDeleted
	}, 10*time.Second, time.Second, "the row stays deleted")
}

// A member the owner removes loses the space on its device. Added
// again, it accepts the new invite, reads what was written before and
// during its absence, its own notes included, and writes again.
func TestE2E_RemovedMember_AddedAgain(t *testing.T) {
	t.Parallel()
	m := newMembership(t)
	before := m.note(m.sp)
	m.add()
	bobSp := m.accept()
	m.waitReads(bobSp, "bob", before)
	own := m.note(bobSp)
	m.waitReads(m.sp, "alice", own)

	m.remove()
	require.Eventually(t, func() bool {
		_ = bobSp.SyncHeads(m.ctx)
		si, ok := infoByID(t, m.ctx, m.bob, m.sp.Id())
		return ok && si.Status == space.StatusDeleted
	}, 2*time.Minute, time.Second, "bob's row never read deleted after the removal")
	require.Eventually(t, func() bool {
		_, err := m.bob.Spaces().Get(m.ctx, m.sp.Id())
		return errors.Is(err, space.ErrSpaceDeleted)
	}, time.Minute, time.Second, "bob still opens the space")
	during := m.note(m.sp)

	m.add()
	bobSp = m.accept()
	m.waitReads(bobSp, "bob", before, own, during)
	require.Eventually(t, func() bool {
		return bobSp.Info().OwnRole == space.PermissionWriter
	}, time.Minute, time.Second, "bob's role never read writer")
	again := m.note(bobSp)
	m.waitReads(m.sp, "alice", again)
}
