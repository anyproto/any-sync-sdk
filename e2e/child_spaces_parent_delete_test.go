package e2e

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/space"
)

// A deleted child counts as a child until the coordinator makes its
// deletion final. The SDK asks for the deletion with no waiting period,
// so the coordinator's next deletion pass makes it final: within its
// pass interval, 20 seconds on the local networks. The tests wait for
// the child to leave the coordinator's list instead of for a time; a
// check that needs a pending deletion starts right after a pass.

// childSpacesDeleteParent: a parent with children is not
// deleted. Delete returns ErrSpaceHasChildren and changes nothing, for
// a child the owner's index holds and for one only the coordinator
// knows, and also while the child's deletion is not final. Once the
// children are gone the parents' deletion goes through and their
// members see them go.
func childSpacesDeleteParent(t *testing.T, net *childNet) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()

	owner := net.account(t, ctx, "owner")
	writer := net.account(t, ctx, "writer")

	withOwn := owner.createOrganization(t, ctx, "Parent of the owner's child")
	withOthers := owner.createOrganization(t, ctx, "Parent of the writer's child")
	addMembers(t, ctx, withOwn, grant{writer, space.PermissionWriter})
	addMembers(t, ctx, withOthers, grant{writer, space.PermissionWriter})
	ownChild := owner.createChild(t, ctx, withOwn.Id(), "Owner's child")
	othersChild := writer.createChild(t, ctx, withOthers.Id(), "Writer's child")
	owner.waitSigned(t, ctx, withOwn.Id(), ownChild.Id())
	owner.waitSigned(t, ctx, withOthers.Id(), othersChild.Id())

	unchanged := func(t *testing.T, p space.Space) {
		t.Helper()
		row, ok := owner.row(ctx, p.Id())
		require.True(t, ok)
		assert.Equal(t, space.StatusActive, row.Status, "the refused parent stays active")
		assert.Equal(t, space.RefusalNone, row.Refusal)
		assert.Equal(t, coordinatorproto.SpaceStatus_SpaceStatusCreated, net.coordinatorStatus(t, ctx, owner, p.Id()))
		_, err := owner.spaces().Get(ctx, p.Id())
		assert.NoError(t, err, "the refused parent still loads")
	}

	t.Run("ChildInTheIndex", func(t *testing.T) {
		require.ErrorIs(t, owner.spaces().Delete(ctx, withOwn.Id()), space.ErrSpaceHasChildren)
		unchanged(t, withOwn)
	})
	t.Run("ChildOnlyTheCoordinatorKnows", func(t *testing.T) {
		_, held := owner.row(ctx, othersChild.Id())
		require.False(t, held)
		require.ErrorIs(t, owner.spaces().Delete(ctx, withOthers.Id()), space.ErrSpaceHasChildren)
		unchanged(t, withOthers)
		w, _ := writer.row(ctx, withOthers.Id())
		assert.Equal(t, space.StatusActive, w.Status, "the member keeps the parent")
	})

	// The deletion of the owner's child going final marks a deletion
	// pass of the coordinator: the next one is a pass interval away.
	require.NoError(t, owner.spaces().DeleteChild(ctx, ownChild.Id()))
	owner.waitDeletionFinal(t, ctx, withOwn.Id(), ownChild.Id())

	t.Run("ChildDeletionNotFinal", func(t *testing.T) {
		require.NoError(t, owner.spaces().DeleteChild(ctx, othersChild.Id()))
		status := func() space.ChildStatus {
			return children(t, ctx, owner, withOthers.Id())[othersChild.Id()]
		}
		require.Equal(t, space.ChildStatusDeletionPending, status(), "the deleted child is pending")
		err := owner.spaces().Delete(ctx, withOthers.Id())
		if err == nil {
			require.FailNowf(t, "Delete took a parent whose child's deletion was pending a moment before",
				"the child reads %s now (unknown: no longer listed)", status())
		}
		require.ErrorIs(t, err, space.ErrSpaceHasChildren)
		unchanged(t, withOthers)
	})

	owner.waitDeletionFinal(t, ctx, withOthers.Id(), othersChild.Id())
	for _, p := range []space.Space{withOwn, withOthers} {
		row, _ := owner.row(ctx, p.Id())
		if row.Status != space.StatusDeleted {
			require.NoError(t, owner.spaces().Delete(ctx, p.Id()), "delete %s", p.Info().Name)
		}
		row, _ = owner.row(ctx, p.Id())
		assert.Equal(t, space.StatusDeleted, row.Status)
		assert.Equal(t, space.RefusalNone, row.Refusal)
		assert.NotEqual(t, coordinatorproto.SpaceStatus_SpaceStatusCreated, net.coordinatorStatus(t, ctx, owner, p.Id()))
		writer.waitRow(t, ctx, p.Id(), rowIs{"the member sees the parent go", func(si space.SpaceInfo) bool {
			return si.Status == space.StatusDeleted
		}})
		_, err := owner.spaces().Children(ctx, p.Id())
		assert.ErrorIs(t, err, space.ErrSpaceDeleted, "Children of the deleted %s", p.Info().Name)
	}
}

// childSpacesDeleteParentOffline: with the network away, Delete of a
// parent the account owns returns ErrOffline and changes nothing. Back
// online it is refused for a child the owner's device never held. The
// parent's Owner deletes that child; once its deletion is final the
// parent's deletion goes through.
func childSpacesDeleteParentOffline(t *testing.T, net *childNet) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()

	proxied, routes := proxiedNetwork(t, ctx, net.yaml)
	stop := startTCPProxies(t, routes)
	// Registered before the devices: they close while the proxies run.
	t.Cleanup(func() { stop() })
	owner := net.open(t, ctx, &device{name: "owner behind proxies", prov: newFixedSeedProvider(t), conf: proxied})
	writer := net.account(t, ctx, "writer")

	parent := owner.createOrganization(t, ctx, "Parent")
	addMembers(t, ctx, parent, grant{writer, space.PermissionWriter})
	child := writer.createChild(t, ctx, parent.Id(), "Writer's child")
	owner.waitSigned(t, ctx, parent.Id(), child.Id())

	unchanged := func(why string) {
		t.Helper()
		row, ok := owner.row(ctx, parent.Id())
		require.True(t, ok)
		assert.Equal(t, space.StatusActive, row.Status, why)
		assert.Equal(t, space.RefusalNone, row.Refusal, why)
		_, err := owner.spaces().Get(ctx, parent.Id())
		assert.NoError(t, err, "the parent still loads: %s", why)
	}

	stop()
	require.ErrorIs(t, owner.spaces().Delete(ctx, parent.Id()), space.ErrOffline)
	unchanged("with no network nothing is deleted")
	stop = startTCPProxies(t, routes)

	var err error
	require.Eventually(t, func() bool {
		err = owner.spaces().Delete(ctx, parent.Id())
		return !errors.Is(err, space.ErrOffline)
	}, time.Minute, time.Second, "the coordinator answers again")
	require.ErrorIs(t, err, space.ErrSpaceHasChildren)
	unchanged("the parent has a child")
	assert.Equal(t, coordinatorproto.SpaceStatus_SpaceStatusCreated, net.coordinatorStatus(t, ctx, owner, parent.Id()))

	require.NoError(t, owner.spaces().DeleteChild(ctx, child.Id()))
	owner.waitDeletionFinal(t, ctx, parent.Id(), child.Id())
	require.NoError(t, owner.spaces().Delete(ctx, parent.Id()))
	row, _ := owner.row(ctx, parent.Id())
	assert.Equal(t, space.StatusDeleted, row.Status)
	assert.Equal(t, space.RefusalNone, row.Refusal)
	assert.NotEqual(t, coordinatorproto.SpaceStatus_SpaceStatusCreated, net.coordinatorStatus(t, ctx, owner, parent.Id()))
	writer.waitRow(t, ctx, parent.Id(), rowIs{"the member sees the parent go", func(si space.SpaceInfo) bool {
		return si.Status == space.StatusDeleted
	}})
}

// childSpacesDeletedParent: the Owner deletes an organization on the
// network while the device of a member, which is offline, holds it as
// an active space. The member creates a child under it. Back online,
// the coordinator answers the sign of that child with "parent deleted":
// the answer is stored as the refusal on the child's row, the child
// stays a usable local space, and RetryPush answers
// ErrParentSpaceDeleted.
func childSpacesDeletedParent(t *testing.T, net *childNet) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()

	proxied, routes := proxiedNetwork(t, ctx, net.yaml)
	stop := startTCPProxies(t, routes)
	// Registered before the devices: they close while the proxies run.
	t.Cleanup(func() { stop() })
	owner := net.account(t, ctx, "owner")
	member := net.open(t, ctx, &device{name: "member behind proxies", prov: newFixedSeedProvider(t), conf: proxied})

	parent := owner.createOrganization(t, ctx, "Parent")
	addMembers(t, ctx, parent, grant{member, space.PermissionWriter})
	member.waitRow(t, ctx, parent.Id(), rowIs{"the member's role reaches its row", func(si space.SpaceInfo) bool {
		return si.OwnRole == space.PermissionWriter
	}})

	// The member goes offline, and the Owner deletes the organization.
	stop()
	require.NoError(t, owner.spaces().Delete(ctx, parent.Id()), "the Owner deletes the organization")
	require.NotEqual(t, coordinatorproto.SpaceStatus_SpaceStatusCreated, net.coordinatorStatus(t, ctx, owner, parent.Id()))

	// The member's device has not heard of it: it holds the parent as an
	// active space, and creates a child under it.
	row, ok := member.row(ctx, parent.Id())
	require.True(t, ok)
	require.Equal(t, space.StatusActive, row.Status, "the member holds the parent as an active space")
	child := member.createChild(t, ctx, parent.Id(), "Child of a deleted parent")
	note := writeNote(t, ctx, child, "written under a deleted parent")

	// Back online, the coordinator answers the sign of the child.
	stop = startTCPProxies(t, routes)
	refused := member.waitRow(t, ctx, child.Id(), rowIs{"the coordinator's answer reaches the child's row", func(si space.SpaceInfo) bool {
		return si.Refusal != space.RefusalNone
	}})
	assert.Equal(t, space.RefusalParentDeleted, refused.Refusal)
	assert.Equal(t, space.StatusActive, refused.Status, "a refused child stays an active space")
	assert.True(t, readsNote(ctx, child, note, "written under a deleted parent"), "and stays usable")

	assert.ErrorIs(t, member.spaces().RetryPush(ctx, child.Id()), space.ErrParentSpaceDeleted)
	row, _ = member.row(ctx, child.Id())
	assert.Equal(t, space.RefusalParentDeleted, row.Refusal, "RetryPush leaves the refusal on the row")
}
