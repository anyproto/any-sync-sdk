package anysyncsdk

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/commonspace/acl/aclclient"
	"github.com/anyproto/any-sync/commonspace/object/accountdata"
	"github.com/anyproto/any-sync/commonspace/object/acl/list"
	"github.com/anyproto/any-sync/consensus/consensusproto"
	syncnet "github.com/anyproto/any-sync/net"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/anysyncx"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/techspace"
	"github.com/anyproto/any-sync-sdk/space"
)

// fakeJoiner refuses every join request with refusal and reads acl as the
// ACL of any space, or fails that read with readErr.
type fakeJoiner struct {
	aclclient.AclJoiningClient
	mu      sync.Mutex
	refusal error
	acl     list.AclList
	readErr error
}

func (f *fakeJoiner) set(refusal error, acl list.AclList) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.refusal, f.acl = refusal, acl
}

func (f *fakeJoiner) failReads(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.readErr = err
}

func (f *fakeJoiner) RequestJoin(context.Context, string, list.RequestJoinPayload) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return "", f.refusal
}

func (f *fakeJoiner) AclGetRecords(ctx context.Context, _, _ string) ([]*consensusproto.RawRecordWithId, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.readErr != nil {
		return nil, f.readErr
	}
	return f.acl.RecordsAfter(ctx, "")
}

// installFakeJoiner makes the SDKs the test opens use the returned joiner.
func installFakeJoiner(t *testing.T) *fakeJoiner {
	joiner := &fakeJoiner{}
	t.Cleanup(anysyncx.WrapComponentsForTest(func(c app.Component) app.Component {
		if real, ok := c.(aclclient.AclJoiningClient); ok {
			joiner.AclJoiningClient = real
			return joiner
		}
		return c
	}))
	return joiner
}

// The load of a joined space goes on while the ACL grants the account and
// ends with the join once it does not.
func TestSDK_RejoinDeleted_LoadEnds(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	joiner := installFakeJoiner(t)
	dir := t.TempDir()
	sdk, err := Open(ctx, wmConfig(t, dir), wmProvider(t, dir))
	require.NoError(t, err)
	defer func() { _ = sdk.Close() }()

	cid, _, _ := strings.Cut(sdk.tsp.SpaceId(), ".")
	spaceId := cid + ".1"
	stranger, err := accountdata.NewRandom()
	require.NoError(t, err)
	foreign, err := list.NewInMemoryDerivedAcl(spaceId, stranger)
	require.NoError(t, err)
	own, err := list.NewInMemoryDerivedAcl(spaceId, sdk.app.AccountKeys())
	require.NoError(t, err)
	_, err = sdk.tsp.Add(ctx, techspace.SpaceIndexRecord{
		Id: spaceId, Type: space.SpaceTypeAny, RemoteStatus: techspace.JoinEndedRemoteStatus,
	})
	require.NoError(t, err)
	inviteKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	token, err := space.EncodeInvite(space.Invite{SpaceId: spaceId, InviteKey: inviteKey})
	require.NoError(t, err)
	loading := func() bool {
		buf := make([]byte, 4<<20)
		return strings.Contains(string(buf[:runtime.Stack(buf, true)]), ").loadJoinedSpace(")
	}

	joiner.set(list.ErrInsufficientPermissions, own)
	_, err = sdk.Spaces().Join(ctx, space.JoinRequest{Invite: token})
	require.ErrorIs(t, err, space.ErrJoinPending)
	require.Never(t, func() bool { return !loading() }, 2*time.Second, 50*time.Millisecond)

	joiner.set(nil, foreign)
	require.Eventually(t, func() bool { return !loading() }, 20*time.Second, 50*time.Millisecond)
	rec, ok := sdk.tsp.Get(ctx, spaceId)
	require.True(t, ok)
	assert.True(t, rec.JoinEnded())
}

// An offload for a delete that starts after the space was joined again, or
// cannot read its row, leaves the storage alone. OffloadSpace drops the
// storage of an active space too.
func TestSDK_RejoinDeleted_OffloadLate(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	dir := t.TempDir()
	sdk, err := Open(ctx, wmConfig(t, dir), wmProvider(t, dir))
	require.NoError(t, err)
	defer func() { _ = sdk.Close() }()
	sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "Joined"})
	require.NoError(t, err)

	_, err = sdk.tsp.SetRemoteStatus(ctx, sp.Id(), techspace.JoiningRemoteStatus)
	require.NoError(t, err)
	require.NoError(t, sdk.spaces.OffloadDeleted(ctx, sp.Id()))
	assert.True(t, sdk.app.SpaceExists(sp.Id()), "joined again")
	assert.Contains(t, sdk.caughtUpIds(), sp.Id())

	_, err = sdk.tsp.SetRemoteStatus(ctx, sp.Id(), techspace.StatusDeleted)
	require.NoError(t, err)
	ended, end := context.WithCancel(ctx)
	end()
	require.Error(t, sdk.spaces.OffloadDeleted(ended, sp.Id()))
	assert.True(t, sdk.app.SpaceExists(sp.Id()), "row not read")

	require.NoError(t, sdk.spaces.OffloadDeleted(ctx, sp.Id()))
	assert.False(t, sdk.app.SpaceExists(sp.Id()), "deleted")
	assert.NotContains(t, sdk.caughtUpIds(), sp.Id())

	active, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "Active"})
	require.NoError(t, err)
	require.NoError(t, sdk.spaces.OffloadSpace(ctx, active.Id()))
	assert.False(t, sdk.app.SpaceExists(active.Id()), "active")
}

// A Join the network does not grant leaves the deleted row deleted, and
// names the delete of an owner.
func TestSDK_RejoinDeleted_Refused(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	joiner := installFakeJoiner(t)
	dir := t.TempDir()
	sdk, err := Open(ctx, wmConfig(t, dir), wmProvider(t, dir))
	require.NoError(t, err)
	defer func() { _ = sdk.Close() }()

	const spaceId = "space"
	stranger, err := accountdata.NewRandom()
	require.NoError(t, err)
	foreign, err := list.NewInMemoryDerivedAcl(spaceId, stranger)
	require.NoError(t, err)
	own, err := list.NewInMemoryDerivedAcl(spaceId, sdk.app.AccountKeys())
	require.NoError(t, err)
	_, err = sdk.tsp.Add(ctx, techspace.SpaceIndexRecord{
		Id: spaceId, Type: space.SpaceTypeAny, RemoteStatus: techspace.StatusDeleted,
	})
	require.NoError(t, err)
	inviteKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	token, err := space.EncodeInvite(space.Invite{SpaceId: spaceId, InviteKey: inviteKey})
	require.NoError(t, err)

	errNetwork := errors.New("no node reachable")
	for _, tc := range []struct {
		name    string
		role    space.Permission
		refusal error
		acl     list.AclList
		readErr error
		deleted bool
		offline bool
	}{
		{name: "removed since the request", refusal: list.ErrInsufficientPermissions, acl: foreign},
		{name: "owner by the ACL", refusal: list.ErrInsufficientPermissions, acl: own, deleted: true},
		{name: "no answer, role unknown", refusal: errNetwork, acl: foreign},
		{name: "no answer, owner", role: space.PermissionOwner, refusal: errNetwork, acl: own, deleted: true},
		{name: "invite gone, owner", role: space.PermissionOwner, refusal: list.ErrNoSuchInvite, acl: own, deleted: true},
		{name: "unreachable, role unknown", refusal: syncnet.ErrUnableToConnect, acl: foreign, offline: true},
		{name: "unreachable, owner", role: space.PermissionOwner, refusal: syncnet.ErrUnableToConnect, acl: own, deleted: true},
		{name: "member, ACL unreadable", refusal: list.ErrInsufficientPermissions, readErr: syncnet.ErrUnableToConnect, offline: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := sdk.tsp.SetOwnRole(ctx, spaceId, tc.role)
			require.NoError(t, err)
			joiner.set(tc.refusal, tc.acl)
			joiner.failReads(tc.readErr)

			_, err = sdk.Spaces().Join(ctx, space.JoinRequest{Invite: token})
			require.Error(t, err)
			assert.NotErrorIs(t, err, space.ErrJoinPending)
			assert.Equal(t, tc.deleted, errors.Is(err, space.ErrSpaceDeleted), "%v", err)
			assert.Equal(t, tc.offline, errors.Is(err, space.ErrOffline), "%v", err)
			rec, ok := sdk.tsp.Get(ctx, spaceId)
			require.True(t, ok)
			assert.Equal(t, techspace.StatusDeleted, rec.RemoteStatus)
		})
	}
}

// An offload drops the account's own values of its own deleted space and
// keeps those of a space the account can join again.
func TestSDK_RejoinDeleted_AccountValues(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	dir := t.TempDir()
	sdk, err := Open(ctx, wmConfig(t, dir), wmProvider(t, dir))
	require.NoError(t, err)
	defer func() { _ = sdk.Close() }()

	const key = "object:objects:record"
	cid, _, _ := strings.Cut(sdk.tsp.SpaceId(), ".")
	for _, tc := range []struct {
		name, spaceId, status string
		role                  space.Permission
		kept                  bool
	}{
		{"deleted", cid + ".1", techspace.StatusDeleted, space.PermissionWriter, true},
		{"joined again during the offload", cid + ".2", techspace.JoiningRemoteStatus, space.PermissionWriter, true},
		{"own", cid + ".3", techspace.StatusDeleted, space.PermissionOwner, false},
	} {
		spaceId := tc.spaceId
		_, err := sdk.tsp.Add(ctx, techspace.SpaceIndexRecord{
			Id: spaceId, Type: space.SpaceTypeAny, RemoteStatus: tc.status,
		})
		require.NoError(t, err)
		_, err = sdk.tsp.SetOwnRole(ctx, spaceId, tc.role)
		require.NoError(t, err)
		arena := &anyenc.Arena{}
		_, err = sdk.tsp.WriteAccountValues(ctx, spaceId, crdt.RecordChange{Id: key, Upsert: true, Ops: []crdt.Op{
			{Type: crdt.OpSet, Path: []string{"read"}, Payload: arena.NewTrue()},
		}})
		require.NoError(t, err)

		require.NoError(t, sdk.spaces.OffloadDeleted(ctx, spaceId))
		values, err := sdk.tsp.GetAccountValues(ctx, spaceId, key)
		require.NoError(t, err)
		assert.Equal(t, tc.kept, values != nil, tc.name)
	}
}
