package anysyncsdk

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/anyproto/any-sync/commonspace/object/accountdata"
	"github.com/anyproto/any-sync/commonspace/object/acl/list"
	"github.com/anyproto/any-sync/consensus/consensusproto"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/anysyncx"
	"github.com/anyproto/any-sync-sdk/internal/spaceimpl"
	"github.com/anyproto/any-sync-sdk/internal/techspace"
	"github.com/anyproto/any-sync-sdk/space"
)

// inviteLoading is the device-local status of an accept whose load is
// not over.
const inviteLoading = "inviteLoading"

// removedAcl is the ACL of another account's space that added the
// account of keys as a writer and removed it.
func removedAcl(t *testing.T, network testNetworkKey, spaceId string, keys *accountdata.AccountKeys) list.AclList {
	t.Helper()
	owner, err := accountdata.NewRandom()
	require.NoError(t, err)
	acl, err := list.NewInMemoryDerivedAcl(spaceId, owner)
	require.NoError(t, err)
	add := func(rec *consensusproto.RawRecord, err error) {
		t.Helper()
		require.NoError(t, err)
		require.NoError(t, acl.AddRawRecord(network.accept(rec)))
	}
	me := keys.SignKey.GetPublic()
	add(acl.RecordBuilder().BuildAccountsAdd(list.AccountsAddPayload{Additions: []list.AccountAdd{{
		Identity:    me,
		Permissions: list.AclPermissionsWriter,
		Metadata:    []byte("metadata"),
	}}}))
	readKey, err := crypto.NewRandomAES()
	require.NoError(t, err)
	metadataKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	add(acl.RecordBuilder().BuildAccountRemove(list.AccountRemovePayload{
		Identities: []crypto.PubKey{me},
		Change:     list.ReadKeyChangePayload{MetadataKey: metadataKey, ReadKey: readKey},
	}))
	return acl
}

// removedMemberSDK opens an offline SDK whose network key the test
// holds, once its boot pass is over. The test's cleanup closes it.
func removedMemberSDK(t *testing.T) (*SDK, testNetworkKey, context.Context) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	dir := t.TempDir()
	cfg := offlineConfig(t, dir)
	network := newTestNetworkKey(t, &cfg)
	sdk, err := Open(ctx, cfg, wmProvider(t, dir))
	require.NoError(t, err)
	t.Cleanup(func() { _ = sdk.Close() })
	waitBoot(t, ctx, sdk)
	return sdk, network, ctx
}

// acceptInvite accepts spaceId with a deadline short enough for an
// accept whose space cannot load.
func acceptInvite(ctx context.Context, sdk *SDK, spaceId string) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	_, err := sdk.Spaces().AcceptInvite(ctx, spaceId)
	return err
}

// unstoredSpaceId is a well-formed id of a space this device holds no
// storage for.
func unstoredSpaceId(sdk *SDK, key string) string {
	cid, _, _ := strings.Cut(sdk.tsp.SpaceId(), ".")
	return cid + "." + key
}

// An accept by an account the ACL removed ends the invite; while the ACL
// cannot be read the accept is recorded and waits for its load.
func TestSDK_AcceptInvite_RemovedAccount(t *testing.T) {
	joiner := installFakeJoiner(t)
	sdk, network, ctx := removedMemberSDK(t)

	removed := unstoredSpaceId(sdk, "1")
	addRow(t, ctx, sdk, techspace.SpaceIndexRecord{Id: removed, RemoteStatus: techspace.InvitePendingRemoteStatus})
	joiner.set(nil, removedAcl(t, network, removed, sdk.app.AccountKeys()))
	require.ErrorIs(t, acceptInvite(ctx, sdk, removed), space.ErrNotMember)
	rec, ok := sdk.tsp.Get(ctx, removed)
	require.True(t, ok)
	assert.True(t, rec.JoinEnded())
	assert.Empty(t, rec.LocalStatus)

	unread := unstoredSpaceId(sdk, "2")
	addRow(t, ctx, sdk, techspace.SpaceIndexRecord{Id: unread, RemoteStatus: techspace.InvitePendingRemoteStatus})
	joiner.failReads(errors.New("no node reachable"))
	require.ErrorIs(t, acceptInvite(ctx, sdk, unread), space.ErrInviteAcceptPending)
	rec, ok = sdk.tsp.Get(ctx, unread)
	require.True(t, ok)
	assert.Equal(t, techspace.StatusActive, rec.RemoteStatus)
	assert.Equal(t, inviteLoading, rec.LocalStatus)
}

// A local status left by an earlier membership does not pass for a
// loaded space: the accept records its load.
func TestSDK_AcceptInvite_LeftoverLocalStatus(t *testing.T) {
	joiner := installFakeJoiner(t)
	joiner.failReads(errors.New("no node reachable"))
	sdk, _, ctx := removedMemberSDK(t)

	id := unstoredSpaceId(sdk, "1")
	addRow(t, ctx, sdk, techspace.SpaceIndexRecord{
		Id: id, RemoteStatus: techspace.InvitePendingRemoteStatus, LocalStatus: techspace.StatusActive,
	})
	require.ErrorIs(t, acceptInvite(ctx, sdk, id), space.ErrInviteAcceptPending)
	rec, ok := sdk.tsp.Get(ctx, id)
	require.True(t, ok)
	assert.Equal(t, inviteLoading, rec.LocalStatus)
}

// The join controller drops the local copy of an ended row once the ACL
// reads the account as removed, and keeps it while the ACL says nothing
// of the account or cannot be read.
func TestSDK_EndedRow_RemovedAccountOffloads(t *testing.T) {
	defer spaceimpl.SetJoinReconcileIntervalForTest(100 * time.Millisecond)()
	joiner := installFakeJoiner(t)
	joiner.failReads(errors.New("no node reachable"))
	sdk, network, ctx := removedMemberSDK(t)

	id := storedSpace(t, ctx, sdk)
	addRow(t, ctx, sdk, techspace.SpaceIndexRecord{Id: id, RemoteStatus: techspace.JoinEndedRemoteStatus})
	stranger, err := accountdata.NewRandom()
	require.NoError(t, err)
	foreign, err := list.NewInMemoryDerivedAcl(id, stranger)
	require.NoError(t, err)

	require.Never(t, func() bool { return !sdk.app.SpaceExists(id) }, time.Second, 50*time.Millisecond,
		"the copy stays while the ACL cannot be read")
	joiner.set(nil, foreign)
	joiner.failReads(nil)
	require.Never(t, func() bool { return !sdk.app.SpaceExists(id) }, time.Second, 50*time.Millisecond,
		"the copy stays while the ACL does not list the account as removed")

	joiner.set(nil, removedAcl(t, network, id, sdk.app.AccountKeys()))
	require.Eventually(t, func() bool { return !sdk.app.SpaceExists(id) }, 30*time.Second, 50*time.Millisecond,
		"the copy of a removed member is dropped")
	rec, ok := sdk.tsp.Get(ctx, id)
	require.True(t, ok)
	assert.True(t, rec.JoinEnded())
}

// An ended row under a loading marker is settled by the ACL: a member's
// accept is revived, a removed account's marker is cleared.
func TestSDK_AcceptedInvite_EndedRowAsksAcl(t *testing.T) {
	defer spaceimpl.SetJoinReconcileIntervalForTest(100 * time.Millisecond)()
	joiner := installFakeJoiner(t)
	joiner.failReads(errors.New("no node reachable"))
	sdk, network, ctx := removedMemberSDK(t)
	status := func(id string) (remote, local string) {
		rec, ok := sdk.tsp.Get(ctx, id)
		require.True(t, ok)
		return rec.RemoteStatus, rec.LocalStatus
	}

	member := unstoredSpaceId(sdk, "1")
	addRow(t, ctx, sdk, techspace.SpaceIndexRecord{
		Id: member, RemoteStatus: techspace.JoinEndedRemoteStatus, LocalStatus: inviteLoading,
	})
	require.Never(t, func() bool {
		remote, local := status(member)
		return remote != techspace.JoinEndedRemoteStatus || local != inviteLoading
	}, time.Second, 50*time.Millisecond, "the row waits while the ACL cannot be read")

	own, err := list.NewInMemoryDerivedAcl(member, sdk.app.AccountKeys())
	require.NoError(t, err)
	joiner.set(nil, own)
	joiner.failReads(nil)
	require.Eventually(t, func() bool {
		remote, _ := status(member)
		return remote == techspace.StatusActive
	}, 30*time.Second, 50*time.Millisecond, "a member's accept is revived")

	removed := unstoredSpaceId(sdk, "2")
	joiner.set(nil, removedAcl(t, network, removed, sdk.app.AccountKeys()))
	addRow(t, ctx, sdk, techspace.SpaceIndexRecord{
		Id: removed, RemoteStatus: techspace.JoinEndedRemoteStatus, LocalStatus: inviteLoading,
	})
	require.Eventually(t, func() bool {
		_, local := status(removed)
		return local == ""
	}, 30*time.Second, 50*time.Millisecond, "a removed account's loading marker is cleared")
	remote, _ := status(removed)
	assert.Equal(t, techspace.JoinEndedRemoteStatus, remote)
}

// A device that holds a space ends its row once the ACL removes the
// account and drops the copy; an invite after a later add is accepted.
func TestSDK_RemovedMember_RowEndsAndCopyGoes(t *testing.T) {
	defer spaceimpl.SetJoinReconcileIntervalForTest(100 * time.Millisecond)()
	joiner := installFakeJoiner(t)
	sdk, network, ctx := removedMemberSDK(t)
	owner, err := accountdata.NewRandom()
	require.NoError(t, err)
	sp := network.newSpace(t, owner, space.SpaceTypeAny, "")
	me := sdk.app.AccountKeys().SignKey.GetPublic()
	add := func() *consensusproto.RawRecordWithId {
		rec, err := sp.ownerAcl(t).RecordBuilder().BuildAccountsAdd(list.AccountsAddPayload{Additions: []list.AccountAdd{{
			Identity:    me,
			Permissions: list.AclPermissionsWriter,
			Metadata:    []byte("metadata"),
		}}})
		require.NoError(t, err)
		return sp.accept(rec)
	}
	added := add()

	addRow(t, ctx, sdk, techspace.SpaceIndexRecord{
		Id: sp.id, Type: space.SpaceTypeAny, SpaceType: space.SpaceTypeAny,
		RemoteStatus: techspace.StatusActive, LocalStatus: techspace.StatusActive,
	})
	handle, _, err := sdk.app.LoadSeeded(ctx, anysyncx.SpaceSeed{Payload: sp.storage})
	require.NoError(t, err)
	acl := handle.Inner().Acl()
	deliver := func(rec *consensusproto.RawRecordWithId) {
		acl.Lock()
		defer acl.Unlock()
		require.NoError(t, acl.AddRawRecord(rec))
	}
	deliver(added)
	require.Eventually(t, func() bool {
		rec, ok := sdk.tsp.Get(ctx, sp.id)
		return ok && rec.Owner == owner.SignKey.GetPublic().Account() && rec.OwnRole == space.PermissionWriter
	}, 10*time.Second, 20*time.Millisecond, "the row mirrors the member's ACL")

	readKey, err := crypto.NewRandomAES()
	require.NoError(t, err)
	metadataKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	remove, err := sp.ownerAcl(t).RecordBuilder().BuildAccountRemove(list.AccountRemovePayload{
		Identities: []crypto.PubKey{me},
		Change:     list.ReadKeyChangePayload{MetadataKey: metadataKey, ReadKey: readKey},
	})
	require.NoError(t, err)
	removed := sp.accept(remove)
	joiner.set(nil, sp.ownerAcl(t))
	deliver(removed)

	require.Eventually(t, func() bool {
		rec, ok := sdk.tsp.Get(ctx, sp.id)
		return ok && rec.JoinEnded() && rec.LocalStatus == "" && !sdk.app.SpaceExists(sp.id)
	}, 30*time.Second, 50*time.Millisecond, "the row ends and the copy is dropped")
	list, err := sdk.Spaces().List(ctx)
	require.NoError(t, err)
	idx := slices.IndexFunc(list, func(info space.SpaceInfo) bool { return info.Id == sp.id })
	require.GreaterOrEqual(t, idx, 0)
	assert.Equal(t, space.StatusDeleted, list[idx].Status)

	// The owner adds the account again: the invite it sends is accepted.
	add()
	joiner.set(nil, sp.ownerAcl(t))
	_, err = sdk.tsp.SetRemoteStatus(ctx, sp.id, techspace.InvitePendingRemoteStatus)
	require.NoError(t, err)
	require.ErrorIs(t, acceptInvite(ctx, sdk, sp.id), space.ErrInviteAcceptPending)
	rec, ok := sdk.tsp.Get(ctx, sp.id)
	require.True(t, ok)
	assert.Equal(t, techspace.StatusActive, rec.RemoteStatus)
	assert.Equal(t, inviteLoading, rec.LocalStatus)
}
