package spaceimpl

import (
	"context"
	"testing"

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
