package space

import (
	"errors"

	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
)

// The coordinator's refusals around parent and child spaces, re-exported
// so consumers classify them with errors.Is against this package.
var (
	// ErrParentSpaceNotAvailable is returned when the parent space is
	// not on the network yet: the coordinator does not know it, or
	// cannot read its ACL. A later request can succeed. The calls that
	// return ErrNotParentMember return it then.
	ErrParentSpaceNotAvailable = coordinatorproto.ErrParentSpaceNotAvailable

	// ErrParentSpaceDeleted is returned when the parent space is
	// deleted, or its deletion is under way. The coordinator answers
	// it to the sign of a child, to a delete or an ACL record made on
	// the parent's authority, and to the calls that return
	// ErrNotParentMember when the ACL of such a parent is gone from the
	// network.
	ErrParentSpaceDeleted = coordinatorproto.ErrParentSpaceDeleted

	// ErrParentSpaceInvalid is returned when the space cannot be a
	// parent. A parent is an organization (SpaceTypeOrganization).
	// CreateChild returns it for a parent the index already shows is
	// not one: a space of another type, a child, a derived space, the
	// tech space.
	ErrParentSpaceInvalid = coordinatorproto.ErrParentSpaceInvalid

	// ErrParentPermissionDenied is returned when the account's role in
	// the parent space does not allow the call. CreateChild returns it
	// when the parent's row already shows a role below Writer.
	ErrParentPermissionDenied = coordinatorproto.ErrParentPermissionDenied

	// ErrChildSpacesLimitReached is returned when the parent's Owner
	// has as many child spaces as the network allows that account.
	ErrChildSpacesLimitReached = coordinatorproto.ErrChildSpacesLimitReached

	// ErrNotParentMember is returned when an account that is no member
	// of the parent space would become a member of a child, or its
	// owner. Join returns it when this account is not one and its join
	// request is refused, ACL.AddAccounts when one of the added
	// accounts is not, ACL.AcceptRequest when the joiner left the
	// parent after asking, ACL.OwnershipChange and
	// Service.ChangeChildOwner when the new owner is not.
	ErrNotParentMember = coordinatorproto.ErrNotParentMember

	// ErrNoGuestRole is returned in an organization and its spaces,
	// which have no guest role and no guest key; a read-only member
	// takes PermissionReader. ACL.CreateGuestKey and ACL.RevokeGuestKey
	// return it there, and ACL.AddAccounts, ACL.ChangePermissions and
	// ACL.AcceptRequest when they name PermissionGuest, in any entry of
	// a batch. The space's type decides (SpaceInfo.Type), before the
	// caller's role is checked and with nothing sent.
	ErrNoGuestRole = coordinatorproto.ErrGuestRoleNotAllowed

	// ErrSpaceHasChildren is returned for an organization that still
	// has child spaces: it is not deleted. Delete returns it for one
	// the account owns when the index holds a child of it or the
	// coordinator says so. Account().RequestDeletion returns it while a
	// space the account owns holds a child space of another account.
	ErrSpaceHasChildren = coordinatorproto.ErrSpaceHasChildren
)

// ErrNotChildSpace is returned by the calls that act on a child space
// when the index shows the space is not one, by ChangeChildOwner and
// DeleteChild for a space the account owns whose header names no
// parent, and by DeleteChild for an active top-level space of another
// account, which the coordinator shows.
var ErrNotChildSpace = errors.New("space: not a child space")

// ErrSpaceNotStored is returned by RetryPush on a device that holds no
// copy of the space: only a device that holds a space can push it.
var ErrSpaceNotStored = errors.New("space: not stored on this device")

// ErrOffline is returned by the calls that need an answer from the
// network when no coordinator or node answered. Nothing was written on
// this device, except by ACL.CreateGuestKey (see there). A request
// that was sent can have been taken: Delete of an organization whose
// answer was lost leaves its deletion pending on the network.
var ErrOffline = errors.New("space: network not reachable")

// CreateChildRequest is the input to Service.CreateChild.
type CreateChildRequest struct {
	// ParentSpaceId is the organization the child is created under.
	// The account is a Writer, an Admin or the Owner of it.
	ParentSpaceId string

	Name        string
	Description string
	IconCID     string
	// AnySpaceType says what the account uses the child for, as
	// CreateRequest.AnySpaceType does for a space with no parent.
	// Nothing of the parent's row is inherited.
	AnySpaceType string
}

// ChildSpace is a child of a parent space as the coordinator lists it.
// A deleted child is listed until its deletion is final.
type ChildSpace struct {
	Id     string
	Status ChildStatus
}

// ChildMember is an account of a child space as its ACL holds it, read
// from the parent side: the account's name is not readable without the
// child's keys.
type ChildMember struct {
	Identity   string
	Permission Permission
	Status     MemberStatus
}

// ChildStatus is the state of a child space on the network.
type ChildStatus uint8

const (
	ChildStatusUnknown ChildStatus = iota
	ChildStatusActive
	// ChildStatusDeletionPending means the deletion of the child was
	// requested and is not finished.
	ChildStatusDeletionPending
	ChildStatusDeleted
)

// String returns the canonical wire label for the status — "unknown" /
// "active" / "deletion_pending" / "deleted".
func (s ChildStatus) String() string {
	switch s {
	case ChildStatusActive:
		return "active"
	case ChildStatusDeletionPending:
		return "deletion_pending"
	case ChildStatusDeleted:
		return "deleted"
	default:
		return "unknown"
	}
}

// Refusal names what the coordinator refused for a space: the check a
// child space failed when it was not signed at its push, or the
// deletion of a space that still has children.
type Refusal uint8

const (
	// RefusalNone means the coordinator did not refuse the space.
	RefusalNone Refusal = iota
	// RefusalParentNotAvailable means the parent is not on the network
	// yet (ErrParentSpaceNotAvailable).
	RefusalParentNotAvailable
	// RefusalParentInvalid means the parent is not an organization
	// (ErrParentSpaceInvalid). Final: retrying cannot change it.
	RefusalParentInvalid
	// RefusalParentPermissionDenied means the account is not a Writer,
	// an Admin or the Owner of the parent (ErrParentPermissionDenied).
	RefusalParentPermissionDenied
	// RefusalChildLimitReached means the parent's Owner is at its child
	// spaces limit (ErrChildSpacesLimitReached).
	RefusalChildLimitReached
	// RefusalHasChildren means the coordinator does not delete the
	// space while it has child spaces (ErrSpaceHasChildren). Set on a
	// deleted space whose deletion on the network waits for its
	// children.
	RefusalHasChildren
	// RefusalParentDeleted means the parent is deleted, or its deletion
	// is under way (ErrParentSpaceDeleted). The SDK asks again only on
	// request (RetryPush).
	RefusalParentDeleted
	// RefusalSpaceLimitReached means the account that pushes the child
	// is at the network's limit of spaces for one account
	// (ErrCoordinatorLimitReached).
	RefusalSpaceLimitReached
)

// String returns the canonical wire label for the refusal — "none" /
// "parent_not_available" / "parent_invalid" /
// "parent_permission_denied" / "child_limit_reached" / "has_children" /
// "parent_deleted" / "space_limit_reached". Unknown values stringify as
// "none".
func (r Refusal) String() string {
	switch r {
	case RefusalParentNotAvailable:
		return "parent_not_available"
	case RefusalParentInvalid:
		return "parent_invalid"
	case RefusalParentPermissionDenied:
		return "parent_permission_denied"
	case RefusalChildLimitReached:
		return "child_limit_reached"
	case RefusalHasChildren:
		return "has_children"
	case RefusalParentDeleted:
		return "parent_deleted"
	case RefusalSpaceLimitReached:
		return "space_limit_reached"
	default:
		return "none"
	}
}

// ParseRefusal maps a canonical wire label back onto the enum. Unknown
// labels (including "") parse as RefusalNone.
func ParseRefusal(s string) Refusal {
	for r := RefusalParentNotAvailable; r <= RefusalSpaceLimitReached; r++ {
		if r.String() == s {
			return r
		}
	}
	return RefusalNone
}
