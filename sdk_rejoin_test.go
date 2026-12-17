package anysyncsdk

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/commonspace/acl/aclclient"
	"github.com/anyproto/any-sync/commonspace/object/accountdata"
	"github.com/anyproto/any-sync/commonspace/object/acl/list"
	"github.com/anyproto/any-sync/consensus/consensusproto"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/anysyncx"
	"github.com/anyproto/any-sync-sdk/internal/techspace"
	"github.com/anyproto/any-sync-sdk/space"
)

// fakeJoiner refuses every join request with refusal and reads acl as the
// ACL of any space.
type fakeJoiner struct {
	aclclient.AclJoiningClient
	refusal error
	acl     list.AclList
}

func (f *fakeJoiner) RequestJoin(context.Context, string, list.RequestJoinPayload) (string, error) {
	return "", f.refusal
}

func (f *fakeJoiner) AclGetRecords(ctx context.Context, _, _ string) ([]*consensusproto.RawRecordWithId, error) {
	return f.acl.RecordsAfter(ctx, "")
}

// A Join the network does not grant leaves the deleted row deleted, and
// names the delete of an owner.
func TestSDK_RejoinDeleted_Refused(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	joiner := &fakeJoiner{}
	t.Cleanup(anysyncx.WrapComponentsForTest(func(c app.Component) app.Component {
		if real, ok := c.(aclclient.AclJoiningClient); ok {
			joiner.AclJoiningClient = real
			return joiner
		}
		return c
	}))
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
		deleted bool
	}{
		{name: "removed since the request", refusal: list.ErrInsufficientPermissions, acl: foreign},
		{name: "owner by the ACL", refusal: list.ErrInsufficientPermissions, acl: own, deleted: true},
		{name: "no answer, role unknown", refusal: errNetwork, acl: foreign},
		{name: "no answer, owner", role: space.PermissionOwner, refusal: errNetwork, acl: own, deleted: true},
		{name: "invite gone, owner", role: space.PermissionOwner, refusal: list.ErrNoSuchInvite, acl: own, deleted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := sdk.tsp.SetOwnRole(ctx, spaceId, tc.role)
			require.NoError(t, err)
			joiner.refusal, joiner.acl = tc.refusal, tc.acl

			_, err = sdk.Spaces().Join(ctx, space.JoinRequest{Invite: token})
			require.Error(t, err)
			assert.NotErrorIs(t, err, space.ErrJoinPending)
			assert.Equal(t, tc.deleted, errors.Is(err, space.ErrSpaceDeleted), "%v", err)
			rec, ok := sdk.tsp.Get(ctx, spaceId)
			require.True(t, ok)
			assert.Equal(t, techspace.StatusDeleted, rec.RemoteStatus)
		})
	}
}
