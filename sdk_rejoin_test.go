package anysyncsdk

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/techspace"
	"github.com/anyproto/any-sync-sdk/space"
)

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
