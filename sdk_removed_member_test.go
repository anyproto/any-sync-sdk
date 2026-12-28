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

// heldSpace is another account's space that the SDK under test holds as
// a writer. The test extends the owner's ACL and hands the records to
// the loaded copy.
type heldSpace struct {
	t   *testing.T
	sp  *networkSpace
	acl list.AclList
}

// add accepts a record of the owner that adds identity as a writer.
func (h *heldSpace) add(identity crypto.PubKey) *consensusproto.RawRecordWithId {
	h.t.Helper()
	rec, err := h.sp.ownerAcl(h.t).RecordBuilder().BuildAccountsAdd(list.AccountsAddPayload{Additions: []list.AccountAdd{{
		Identity:    identity,
		Permissions: list.AclPermissionsWriter,
		Metadata:    []byte("metadata"),
	}}})
	require.NoError(h.t, err)
	return h.sp.accept(rec)
}

// remove accepts a record of the owner that removes identity.
func (h *heldSpace) remove(identity crypto.PubKey) *consensusproto.RawRecordWithId {
	h.t.Helper()
	readKey, err := crypto.NewRandomAES()
	require.NoError(h.t, err)
	metadataKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(h.t, err)
	rec, err := h.sp.ownerAcl(h.t).RecordBuilder().BuildAccountRemove(list.AccountRemovePayload{
		Identities: []crypto.PubKey{identity},
		Change:     list.ReadKeyChangePayload{MetadataKey: metadataKey, ReadKey: readKey},
	})
	require.NoError(h.t, err)
	return h.sp.accept(rec)
}

// deliver applies rec to the loaded copy's ACL.
func (h *heldSpace) deliver(rec *consensusproto.RawRecordWithId) {
	h.t.Helper()
	h.acl.Lock()
	defer h.acl.Unlock()
	require.NoError(h.t, h.acl.AddRawRecord(rec))
}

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
func removedMemberSDK(t *testing.T) (sdk *SDK, network testNetworkKey, ctx context.Context) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	dir := t.TempDir()
	cfg := offlineConfig(t, dir)
	network = newTestNetworkKey(t, &cfg)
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

// newHeldSpace loads a new space of another account on sdk, with the
// SDK's account added as a writer and the row mirroring it.
func newHeldSpace(t *testing.T, ctx context.Context, sdk *SDK, network testNetworkKey) *heldSpace {
	t.Helper()
	owner, err := accountdata.NewRandom()
	require.NoError(t, err)
	h := &heldSpace{t: t, sp: network.newSpace(t, owner, space.SpaceTypeAny, "")}
	added := h.add(sdk.app.AccountKeys().SignKey.GetPublic())
	addRow(t, ctx, sdk, techspace.SpaceIndexRecord{
		Id: h.sp.id, Type: space.SpaceTypeAny, SpaceType: space.SpaceTypeAny,
		RemoteStatus: techspace.StatusActive, LocalStatus: techspace.StatusActive,
	})
	handle, _, err := sdk.app.LoadSeeded(ctx, anysyncx.SpaceSeed{Payload: h.sp.storage})
	require.NoError(t, err)
	h.acl = handle.Inner().Acl()
	h.deliver(added)
	require.Eventually(t, func() bool {
		rec, ok := sdk.tsp.Get(ctx, h.sp.id)
		return ok && rec.Owner == owner.SignKey.GetPublic().Account() && rec.OwnRole == space.PermissionWriter
	}, 10*time.Second, 20*time.Millisecond, "the row mirrors the member's ACL")
	return h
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

	// A guest row holds no invite, and is not the account's membership
	// to end.
	guest := unstoredSpaceId(sdk, "3")
	addRow(t, ctx, sdk, techspace.SpaceIndexRecord{Id: guest, RemoteStatus: techspace.StatusActive, GuestKey: encodedGuestKey(t)})
	joiner.set(nil, removedAcl(t, network, guest, sdk.app.AccountKeys()))
	require.ErrorIs(t, acceptInvite(ctx, sdk, guest), space.ErrNotInvitePending)
	rec, ok = sdk.tsp.Get(ctx, guest)
	require.True(t, ok)
	assert.Equal(t, techspace.StatusActive, rec.RemoteStatus)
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
	t.Cleanup(spaceimpl.SetJoinReconcileIntervalForTest(100 * time.Millisecond))
	joiner := installFakeJoiner(t)
	joiner.failReads(errors.New("no node reachable"))
	sdk, network, ctx := removedMemberSDK(t)

	// The row ended on another device: this one's values are still there.
	id := storedSpace(t, ctx, sdk)
	addRow(t, ctx, sdk, techspace.SpaceIndexRecord{
		Id: id, RemoteStatus: techspace.JoinEndedRemoteStatus, LocalStatus: techspace.StatusActive,
	})
	_, err := sdk.tsp.SetOwnRole(ctx, id, space.PermissionReader)
	require.NoError(t, err)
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
	require.Eventually(t, func() bool {
		rec, ok := sdk.tsp.Get(ctx, id)
		return ok && rec.JoinEnded() && rec.LocalStatus == "" && rec.OwnRole == space.PermissionNone
	}, 10*time.Second, 50*time.Millisecond, "the row keeps nothing of the membership")
}

// An ended row under a loading marker is settled by the ACL: a member's
// accept is revived, a removed account's marker is cleared.
func TestSDK_AcceptedInvite_EndedRowAsksAcl(t *testing.T) {
	t.Cleanup(spaceimpl.SetJoinReconcileIntervalForTest(100 * time.Millisecond))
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
	t.Cleanup(spaceimpl.SetJoinReconcileIntervalForTest(100 * time.Millisecond))
	joiner := installFakeJoiner(t)
	sdk, network, ctx := removedMemberSDK(t)
	me := sdk.app.AccountKeys().SignKey.GetPublic()
	h := newHeldSpace(t, ctx, sdk, network)
	id := h.sp.id

	removed := h.remove(me)
	joiner.set(nil, h.sp.ownerAcl(t))
	h.deliver(removed)
	require.Eventually(t, func() bool {
		rec, ok := sdk.tsp.Get(ctx, id)
		return ok && rec.JoinEnded() && rec.LocalStatus == "" && !sdk.app.SpaceExists(id)
	}, 30*time.Second, 50*time.Millisecond, "the row ends and the copy is dropped")
	list, err := sdk.Spaces().List(ctx)
	require.NoError(t, err)
	idx := slices.IndexFunc(list, func(info space.SpaceInfo) bool { return info.Id == id })
	require.GreaterOrEqual(t, idx, 0)
	assert.Equal(t, space.StatusDeleted, list[idx].Status)

	// The owner adds the account again: the invite it sends is accepted.
	h.add(me)
	joiner.set(nil, h.sp.ownerAcl(t))
	_, err = sdk.tsp.SetRemoteStatus(ctx, id, techspace.InvitePendingRemoteStatus)
	require.NoError(t, err)
	require.ErrorIs(t, acceptInvite(ctx, sdk, id), space.ErrInviteAcceptPending)
	rec, ok := sdk.tsp.Get(ctx, id)
	require.True(t, ok)
	assert.Equal(t, techspace.StatusActive, rec.RemoteStatus)
	assert.Equal(t, inviteLoading, rec.LocalStatus)
}

// A copy that outlives the removal, because the coordinator cannot be
// asked, ends no later invite with its own ACL; once that ACL reads the
// account as a member again, the coordinator's ACL revives an ended row.
func TestSDK_RemovedMember_CopyBehindALaterAdd(t *testing.T) {
	t.Cleanup(spaceimpl.SetJoinReconcileIntervalForTest(100 * time.Millisecond))
	joiner := installFakeJoiner(t)
	joiner.failReads(errors.New("no node reachable"))
	sdk, network, ctx := removedMemberSDK(t)
	me := sdk.app.AccountKeys().SignKey.GetPublic()
	h := newHeldSpace(t, ctx, sdk, network)
	id := h.sp.id
	row := func() techspace.SpaceIndexRecord {
		rec, ok := sdk.tsp.Get(ctx, id)
		require.True(t, ok)
		return rec
	}

	h.deliver(h.remove(me))
	require.Eventually(t, func() bool { return row().JoinEnded() }, 10*time.Second, 20*time.Millisecond)
	require.True(t, sdk.app.SpaceExists(id), "the copy stays while the ACL cannot be read")

	// The invite of a later add lands; the copy's ACL is behind it.
	_, err := sdk.tsp.SetRemoteStatus(ctx, id, techspace.InvitePendingRemoteStatus)
	require.NoError(t, err)
	stranger, err := accountdata.NewRandom()
	require.NoError(t, err)
	h.deliver(h.add(stranger.SignKey.GetPublic()))
	require.Never(t, func() bool { return row().RemoteStatus != techspace.InvitePendingRemoteStatus },
		time.Second, 20*time.Millisecond, "the invite stands")

	// The row ended again; the copy's ACL then receives the add.
	_, err = sdk.tsp.SetRemoteStatus(ctx, id, techspace.JoinEndedRemoteStatus)
	require.NoError(t, err)
	again := h.add(me)
	joiner.set(nil, h.sp.ownerAcl(t))
	joiner.failReads(nil)
	h.deliver(again)
	require.Eventually(t, func() bool {
		rec := row()
		return rec.RemoteStatus == techspace.StatusActive && rec.LocalStatus == techspace.StatusActive &&
			rec.OwnRole == space.PermissionWriter
	}, 30*time.Second, 50*time.Millisecond, "the member's row is active again")
	require.Never(t, func() bool { return row().JoinEnded() }, time.Second, 50*time.Millisecond)
}

// An accept over a copy whose ACL still reads the account as removed
// stands when the coordinator's ACL grants the membership: the copy is
// behind the add.
func TestSDK_AcceptInvite_CopyBehindTheAdd(t *testing.T) {
	joiner := installFakeJoiner(t)
	joiner.failReads(errors.New("no node reachable"))
	sdk, network, ctx := removedMemberSDK(t)
	me := sdk.app.AccountKeys().SignKey.GetPublic()
	h := newHeldSpace(t, ctx, sdk, network)
	id := h.sp.id
	row := func() techspace.SpaceIndexRecord {
		rec, ok := sdk.tsp.Get(ctx, id)
		require.True(t, ok)
		return rec
	}
	h.deliver(h.remove(me))
	require.Eventually(t, func() bool { return row().JoinEnded() }, 10*time.Second, 20*time.Millisecond)
	require.NoError(t, sdk.Spaces().Evict(ctx, id))
	require.False(t, resident(sdk, id))
	require.True(t, sdk.app.SpaceExists(id))

	h.add(me)
	joiner.set(nil, h.sp.ownerAcl(t))
	joiner.failReads(nil)
	_, err := sdk.tsp.SetRemoteStatus(ctx, id, techspace.InvitePendingRemoteStatus)
	require.NoError(t, err)
	require.NoError(t, acceptInvite(ctx, sdk, id))
	require.True(t, resident(sdk, id))
	require.Never(t, func() bool { return row().JoinEnded() }, 2*time.Second, 20*time.Millisecond,
		"the copy's ACL ends no membership the coordinator grants")
	assert.Equal(t, techspace.StatusActive, row().LocalStatus)
}
