package spaceimpl

import (
	"context"
	"fmt"
	"testing"

	syncnet "github.com/anyproto/any-sync/net"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/space"
)

// A malformed identity refuses the direct add before the space is made
// shareable: a zero spaceImpl has no coordinator to call.
func TestAddAccounts_BadIdentityBeforeMakeShareable(t *testing.T) {
	a := newACLAPI(&spaceImpl{id: "sp"})
	err := a.AddAccounts(context.Background(), []space.MemberAdd{
		{Identity: "bad", Permission: space.PermissionReader},
	})
	require.ErrorIs(t, err, space.ErrBadIdentity)
}

// A method that rebinds ctx and cancels it on return, as afterFirstPush
// does, still types a network failure under the caller's live context.
func TestTypeACLError_KeepsCallerContext(t *testing.T) {
	call := func(ctx context.Context) (err error) {
		defer typeACLError(ctx, &err)
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		require.NoError(t, ctx.Err())
		return syncnet.ErrUnableToConnect
	}
	require.ErrorIs(t, call(context.Background()), space.ErrOffline)
}

// A publish or sharing limit that runs out under a live caller is the
// network's failure: context.DeadlineExceeded is a net.Error.
func TestUnreachable_LimitIsOffline(t *testing.T) {
	err := unreachable(context.Background(), fmt.Errorf("acl: publish: %w", context.DeadlineExceeded))
	require.ErrorIs(t, err, space.ErrOffline)
}
