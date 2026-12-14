package e2e

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/space"
)

// childSpacesParentTransfer: once the parent's ownership moves
// to another account, the count of its children against the limit
// moves with it, and the new owner governs the children at once: it
// lists them, removes a member and deletes one. The old owner, now a
// Writer of the parent, is refused. A child refused for the limit is
// asked for again by the SDK, with no call, once a place is free.
func childSpacesParentTransfer(t *testing.T, net *childNet) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()

	old := net.account(t, ctx, "old owner")
	heir := net.account(t, ctx, "new owner")
	writer := net.account(t, ctx, "writer")
	member := net.account(t, ctx, "member")

	parent := old.createOrganization(t, ctx, "Parent")
	oldOther := old.createOrganization(t, ctx, "Old owner's other parent")
	heirOwn := heir.createOrganization(t, ctx, "New owner's own parent")
	addMembers(t, ctx, parent,
		grant{heir, space.PermissionAdmin},
		grant{writer, space.PermissionWriter},
		grant{member, space.PermissionReader})

	// Three children of the old owner's parent fill its limit.
	c1 := old.createChild(t, ctx, parent.Id(), "Old owner's child")
	c2 := writer.createChild(t, ctx, parent.Id(), "Writer's child")
	c3 := heir.createChild(t, ctx, parent.Id(), "New owner's child")
	for _, c := range []space.Space{c1, c2, c3} {
		old.waitSigned(t, ctx, parent.Id(), c.Id())
	}
	addMembers(t, ctx, c2, grant{member, space.PermissionWriter})
	addMembers(t, ctx, c3, grant{member, space.PermissionWriter})

	blocked := old.createChild(t, ctx, oldOther.Id(), "Over the old owner's limit")
	refused := old.waitRow(t, ctx, blocked.Id(), rowIs{"the old owner is at its limit", func(si space.SpaceInfo) bool {
		return si.Refusal != space.RefusalNone
	}})
	require.Equal(t, space.RefusalChildLimitReached, refused.Refusal)

	require.NoError(t, parent.ACL().OwnershipChange(ctx, heir.id(), space.PermissionWriter), "the parent changes owner")

	var over space.Space
	t.Run("LimitCountMoves", func(t *testing.T) {
		require.NoError(t, old.spaces().RetryPush(ctx, blocked.Id()), "the old owner's place is free")
		old.waitSigned(t, ctx, oldOther.Id(), blocked.Id())
		over = heir.createChild(t, ctx, heirOwn.Id(), "Over the new owner's limit")
		row := heir.waitRow(t, ctx, over.Id(), rowIs{"the new owner is at its limit", func(si space.SpaceInfo) bool {
			return si.Refusal != space.RefusalNone
		}})
		assert.Equal(t, space.RefusalChildLimitReached, row.Refusal)
	})

	t.Run("NewOwnerGovernsAtOnce", func(t *testing.T) {
		listed := children(t, ctx, heir, parent.Id())
		for _, c := range []space.Space{c1, c2, c3} {
			assert.Equal(t, space.ChildStatusActive, listed[c.Id()], "%s listed", c.Info().Name)
		}
		require.NoError(t, heir.spaces().RemoveChildMembers(ctx, c2.Id(), []string{member.id()}))
		heir.waitChildMembers(t, ctx, c2.Id(), membersAre{"member removed", func(m map[string]space.ChildMember) bool {
			return !activeAs(m, member.id(), space.PermissionWriter)
		}})
		require.NoError(t, heir.spaces().DeleteChild(ctx, c1.Id()), "the new owner deletes the old owner's child")
		old.waitRow(t, ctx, c1.Id(), rowIs{"the old owner sees its child go", func(si space.SpaceInfo) bool {
			return si.Status == space.StatusDeleted
		}})
	})

	t.Run("OldOwnerRefused", func(t *testing.T) {
		_, err := old.spaces().Children(ctx, parent.Id())
		assert.ErrorIs(t, err, space.ErrParentPermissionDenied, "Children")
		assert.ErrorIs(t, old.spaces().RemoveChildMembers(ctx, c3.Id(), []string{member.id()}),
			space.ErrParentPermissionDenied, "RemoveChildMembers")
		assert.ErrorIs(t, old.spaces().ChangeChildOwner(ctx, c3.Id(), member.id(), space.PermissionWriter),
			space.ErrParentPermissionDenied, "ChangeChildOwner")
		assert.ErrorIs(t, old.spaces().DeleteChild(ctx, c2.Id()),
			space.ErrParentPermissionDenied, "DeleteChild")
		members := childMembers(t, ctx, heir, c3.Id())
		assert.True(t, activeAs(members, heir.id(), space.PermissionOwner), "%+v", members)
		assert.True(t, activeAs(members, member.id(), space.PermissionWriter), "%+v", members)
		assert.Equal(t, space.ChildStatusActive, children(t, ctx, heir, parent.Id())[c2.Id()])
	})

	// The deletion of the old owner's child frees a place of the new
	// owner. The SDK asks for the refused child again by itself on a
	// head-sync round of the space, once its wait is over: in the suite
	// on every round. An ask can fall just before the place is free, so
	// the child is signed two rounds after that at the latest.
	t.Run("RefusedChildAskedAgainByItself", func(t *testing.T) {
		require.NotNil(t, over)
		heir.waitDeletionFinal(t, ctx, parent.Id(), c1.Id())
		var row space.SpaceInfo
		asked := waitFor(ctx, 2*headSyncRound+30*time.Second, time.Second, func() bool {
			row, _ = heir.row(ctx, over.Id())
			return row.Refusal == space.RefusalNone
		})
		require.Truef(t, asked, "the refused child is not asked for again: refusal %s", row.Refusal)
		heir.waitSigned(t, ctx, heirOwn.Id(), over.Id())
	})
}
