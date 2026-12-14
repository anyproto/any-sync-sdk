# Child Spaces

An **organization** is a space under which spaces are created: it is
their **parent**, and they are its **children**. A child is a full space
with its own ACL, read key and members: membership in the parent gives
no access to it. The parent's Owner and Admins govern a child without
reading it. The model and its rules are `docs/nested-spaces.md`; this
page is the SDK API.

Every method below is on `sdk.Spaces()` unless it names `ACL()`.

## The two types

| | Header type | Constant | Made by |
|---|---|---|---|
| Organization | `any.organization` | `space.SpaceTypeOrganization` | `Create` with that `CreateRequest.SpaceType` |
| Child | `any.organization.space` | `space.SpaceTypeOrganizationSpace` | `CreateChild` |

```go
org, err := sdk.Spaces().Create(ctx, space.CreateRequest{
	Name:      "Acme",
	SpaceType: space.SpaceTypeOrganization,
})
```

The type is in the immutable space header: a space is created as an
organization, and a space of another type never becomes one. Only an
organization has children, and only a child names a parent. Read the
type from `SpaceInfo.Type`, not from `SpaceInfo.SpaceType`: a derived
space carries there a free-text tag its application chooses.

An organization is otherwise a space like `any.space`: objects, files,
members and invites work the same. Two things differ: it has children,
and neither it nor a child has a guest role (*Members of a child*).

A network switches organizations on, by a child spaces limit above zero
(`childSpacesLimit`), only once its nodes do not accept protocol version
13. A device on an older any-sync speaks that version and then syncs
nothing through the nodes.

A device on an older SDK still receives organizations and their spaces
in two ways. A device on this SDK accepts protocol version 13, and
syncs with it over LAN or p2p. And the limit gates children only: the
coordinator signs an organization whatever the limit is, so the rows of
an organization reach such a device through the nodes while they still
accept it.

That SDK does not know the two types: it lists, joins and loads an
organization and its children as ordinary spaces, under these type
strings. It creates no organization and no child.

It declares neither `parentSpaceId` nor `refusal` on the index row. It
drops both fields when it applies a row, and holds the row without
them: a child shows no parent and no refusal there. An update of the
SDK alone does not bring them back; the next rebuild of its tech index
from its changes does (docs/versioning.md). So every device of an
account runs an SDK that knows the two types before the account uses
organizations.

## The parent link

`SpaceInfo.ParentSpaceId` is the parent of a child space, empty for a
top-level space. It is the `parentSpaceId` of the signed space header,
kept on the index row (`docs/tech-space.md § Space Index`):

- the creating device writes it with the row;
- a joined space carries it from its first load on, like `Type`;
- a device whose SDK does not know the two types fills `Type` alone:
  `List` and `Subscribe` show the child as `any.organization.space`
  with an empty `ParentSpaceId` until the first `Get` of the space on a
  device on this SDK fills it.

A member finds the children it belongs to in `List`, by
`ParentSpaceId`. The list of all children of a parent comes from the
coordinator (`Children`).

## Creating a child

```go
child, err := sdk.Spaces().CreateChild(ctx, space.CreateChildRequest{
	ParentSpaceId: parentId,
	Name:          "Design",
})
```

`CreateChild` works like `Create`: it is local and needs no network. The
child's v1 header carries the type `any.organization.space` and names
the parent, the child takes the parent's replication key, and nothing is
written to the parent. The caller owns the child.

Only `CreateChild` makes a space of that type: `Create` refuses it with
`ErrBadSpaceType`. `SpaceInfo.SpaceType` of a child is
`any.organization.space` too. The app-level space type is a tag of
derived spaces (`DeriveRequest.SpaceType`); a derived space is neither a
child nor a parent.

`CreateChildRequest.AnySpaceType` says what the account uses the child
for. It is written on the account's own row of the child and read from
`SpaceInfo.AnySpaceType`, as `CreateRequest.AnySpaceType` is for a space
with no parent (docs/tech-space.md § Space Index). A child takes nothing
from the row of its organization: a request that names none leaves the
child without one.

The parent is an organization of the account's index. `CreateChild`
refuses what the index already shows:

| Parent | Error |
|---|---|
| not a space id | `ErrBadSpaceId`, as from every call on this page for a malformed id |
| no row | `ErrSpaceUnknown` |
| deleted | `ErrSpaceDeleted` |
| join or invite not accepted yet | `ErrSpaceNotAccepted` |
| not an organization: a space of type `any.space` or of any other header type, a child, a derived space, a 1-1 space, the tech space | `ErrParentSpaceInvalid` |
| the row shows the account's role below Writer: `OwnRole` is `reader` or `guest` | `ErrParentPermissionDenied` |

Nothing is created on any of them.

A parent whose row has no type yet, a joined space the account has
loaded on no device, is not judged here. The coordinator refuses a child
of a space that is not an organization at its first push
(`RefusalParentInvalid`).

A row with no role yet is not judged either. `SpaceInfo.OwnRole` is
device-local: `none` until the device has loaded the parent and mirrored
its ACL, so on a device that does not store the parent it stays `none`.
The coordinator checks the role when the child is first pushed: the
account must then be a Writer, an Admin or the Owner of the parent, and
the parent's Owner below its child spaces limit.

A child is sent to the network only after its parent is, when the row of
the parent says the account owns it or may own it: `OwnRole` is `owner`
or `none`. That covers a parent the account created, on the device that
created it, for example when parent and child were created offline, and
every parent this device does not store, such as an organization another
device of the account created or joined. Until a tree node holds the
parent, the coordinator is not asked, `RetryPush` answers
`ErrParentSpaceNotAvailable` when each responsible node answered that it
misses the parent and `ErrOffline` for any other outcome, a node out of
reach or one that gave no answer in its time, and no refusal is
recorded: `Refusal` stays `RefusalNone`. The SDK pushes the child by
itself once a tree node holds the parent. A device learns that in four
ways:

- a push of a child that has to wait asks the nodes for the parent,
  until they answer: once for each child in a run of the SDK, and again
  on the next push after an ask no node answered. A parent they hold
  already costs no wait: the coordinator is asked on that push. That is
  the case of an organization this device does not store that another
  device joined, or created and pushed;
- `RetryPush` asks the nodes for the parent on every call;
- a device that stores the parent learns it from the parent's own sync
  with a tree node;
- on each pass of the deletion reconciler, every three minutes, a device
  asks the nodes for a parent a child waits for, once the coordinator
  reports that parent registered. A device that does not store the
  parent learns of a parent that arrives later this way.

To ask, the device pulls the parent from the nodes as a joining device
does: the nodes send the header of the space, its ACL records and its
settings. The device keeps none of it and only learns whether a node
serves the space. The nodes of the parent are asked one after another,
and each has five seconds to answer: a node that does not is passed
over, and the next one is asked.

A child whose parent's own push the coordinator refuses waits the same
way, without a refusal of its own. A child that waits for a parent whose
row then reads deleted is asked for, and takes the coordinator's answer
as its refusal: `RefusalParentDeleted` for a parent the coordinator
holds as deleted or in deletion, `RefusalParentNotAvailable` for one
that never reached the network (*A refused child*).

A parent whose row shows the account as a Writer or an Admin is on the
network already, and its child is asked for at once.

## A refused child

A child the coordinator refuses to sign stays a local space: `Status` is
`StatusActive`, reads and writes work, and no node holds it.
`SpaceInfo.Refusal` names the failed check.

| `Refusal` | Label | Cause | What ends it |
|---|---|---|---|
| `RefusalParentNotAvailable` | `parent_not_available` | The parent is not on the network yet: the coordinator does not know it, or cannot read its ACL. | The parent reaching the network. Nothing, for a parent that was deleted before it reached the network |
| `RefusalParentDeleted` | `parent_deleted` | The parent is deleted, or its deletion is under way. | Nothing by itself. `RetryPush`, once the owner of the parent has taken its deletion back |
| `RefusalParentInvalid` | `parent_invalid` | The parent is not an organization. | Nothing |
| `RefusalParentPermissionDenied` | `parent_permission_denied` | The account is below Writer in the parent. | A role of Writer or above in the parent |
| `RefusalChildLimitReached` | `child_limit_reached` | The parent's Owner is at its child spaces limit. | A higher limit of that account, or fewer children |
| `RefusalSpaceLimitReached` | `space_limit_reached` | The account that pushes the child is at the network's limit of spaces for one account. | Fewer spaces of that account, or a higher limit |

One more value is set on a deleted space, not on a child:
`RefusalHasChildren` (`has_children`), see *Deleting a parent*.

`Refusal` is on the synced index row: every device of the account reads
it, also one that has no copy of the child. The device the coordinator
answered writes it. It returns to `RefusalNone` when the coordinator
signs the space for any device that holds it, or reports it registered,
in deletion included, and when the row of the child reads deleted: the
deletion reconciler of each device clears it there, with no network.

Each device that holds the child asks again by itself: a minute after a
refusal it got, then after two, four and so on, up to once an hour, and
once after a restart. No device asks again by itself after
`RefusalParentInvalid` or `RefusalParentDeleted`, in the process that
got the answer, after a restart, or on another device that reads the
row: only `RetryPush` asks. A child that holds `RefusalParentDeleted`
does not wait for its parent either, also while this device's row of the
parent is live: `RetryPush` asks the coordinator and returns its answer.
Two devices that hold the child each ask on their own; the row keeps the
last answer, and a device drops its wait when the row reads
`RefusalNone` or names another refusal than the one the device waits
for: its next push asks the coordinator.

A parent that is deleted before it ever reaches the network never
arrives, and the coordinator does not know it: its answer is
`parent_not_available`, not `parent_deleted`. The child keeps
`RefusalParentNotAvailable`, and each device that holds it asks again
with the waits above, up to once an hour, until the application removes
the child with `Delete`.

To ask at once:

```go
err := sdk.Spaces().RetryPush(ctx, childId)
```

| Result | Meaning |
|---|---|
| `nil` | Signed. `Refusal` is cleared and the space is pushed to the nodes in the background. |
| `ErrParentSpaceNotAvailable`, `ErrParentSpaceDeleted`, `ErrParentSpaceInvalid`, `ErrParentPermissionDenied`, `ErrChildSpacesLimitReached`, `ErrCoordinatorLimitReached` | Refused again. `Refusal` names that check; `ErrCoordinatorLimitReached` is the error of `RefusalSpaceLimitReached`. |
| `ErrAccountDeleted` | The coordinator signs nothing for an account that is deleted or whose deletion is pending. No refusal is recorded. |
| `ErrParentSpaceNotAvailable` with `Refusal` unchanged | The row of the parent shows the account as its Owner, or no role, and no tree node holds the parent: the call asked the nodes for it, and they answered that they miss it. The coordinator was not asked; the SDK asks when a node holds the parent. |
| `ErrOffline` | The coordinator could not be reached, or a node was out of reach or gave no answer about such a parent. Nothing changed. |
| `ErrNotChildSpace` | The space is not a child. |
| `ErrSpaceNotStored` | This device has no copy of the space. A device that holds it retries the push. |
| `ErrSpaceUnknown`, `ErrSpaceDeleted`, `ErrSpaceNotAccepted` | The account does not hold the space as an accepted one: it has no row of it, the row reads deleted, or an invite or a join request for it is pending. |
| `ErrBadSpaceId` | The id is not a space id. |

A refused child is shared with nobody: no node holds it. On it
`ACL().CreateInvite` and `ACL().AddAccounts` ask the coordinator once
and, when it does not know the child, return the error of the recorded
refusal with no wait, the one `RetryPush` returns for it:
`ErrParentSpaceNotAvailable`, `ErrParentSpaceDeleted`,
`ErrParentSpaceInvalid`, `ErrParentPermissionDenied`,
`ErrChildSpacesLimitReached` or `ErrCoordinatorLimitReached`. When the
coordinator knows the child the calls go on, whatever the row still
reads; offline they fail as on any space.

A child with no refusal that the coordinator does not know yet is waited
for like any new space, up to 35 s: one whose own parent is not pushed
yet, for example. `ErrSpaceUnknown` when the push has not landed by
then, or when the caller's context ends during the wait: the context's
error is in the chain then, and nothing is published. The caller's
context bounds that wait only (docs/space.md § ACL).

A refused child that is no longer wanted is removed with `Delete`, on
any device of the account. A device asks for the child no more once its
own row reads deleted, also when it still holds a copy, whatever becomes
of the cause of the refusal. A sign already sent when the deletion lands
completes, and a device the deletion has not reached yet still asks: a
child signed that way is deleted on the network by the deletion
reconciler.

The child spaces limit belongs to the account that owns the parent and
counts the children of all the spaces it owns. That account reads its own
limit with `sdk.Account().Limits(ctx)`: `ChildSpaces.Limit`.

## Listing the children of a parent

```go
children, err := sdk.Spaces().Children(ctx, parentId)
for _, c := range children {
	// c.Id, c.Status: active or deletion_pending
}
```

The coordinator answers an Admin or the Owner of the parent with every
child, the ones the account is not a member of included. A deleted child
is listed as `deletion_pending` until the coordinator has finished
deleting it, and not at all after that. The list is read on every call
and kept nowhere. No row and no storage is created for a listed child,
and the account needs no row for the parent.

`ErrOffline` when the coordinator cannot be reached;
`ErrParentPermissionDenied` for any other caller; `ErrSpaceUnknown` for a
parent the coordinator does not know and `ErrSpaceDeleted` for one it
holds as deleted or in deletion.

The type of the space is not checked. An Admin or the Owner of a space
that is not an organization gets an empty list, so an empty list does
not say that the space can have children: `SpaceInfo.Type` does.

A parent the account has just created is not on the network at once.
Until it is pushed `Children` answers `ErrSpaceUnknown`, and then
`ErrParentSpaceNotAvailable` until the ACL of the parent has reached the
network as well. Both pass by themselves.

## Governing a child from the parent

These calls reach a child from outside it. The caller need not be a
member of the child, and the child is not added to the index, loaded or
synced. Each needs the network and returns `ErrOffline` without it.
`RemoveChildMembers` and `ChangeChildOwner` build their record on the
ACL the nodes serve and post it through the nodes.

| Call | The network accepts it from | Effect in the child |
|---|---|---|
| `Children(ctx, parentId)` | an Admin or the Owner of the parent | None: lists the children of the parent. |
| `ChildMembers(ctx, childId)`, `ChildRotationPending(ctx, childId)` | any account: the nodes serve the ACL of a space to whoever asks | None. `ChildMembers`: the accounts of the child with role and status, and whether a rotation is pending. `ChildRotationPending`: that flag alone. |
| `RemoveChildMembers(ctx, childId, identities)` | an Admin or the Owner of the parent, and nobody else: no role in the child allows it | The members lose their permissions at once. The read key is not changed: see *Rotation pending*. The child's Owner cannot be removed, and an Admin of the parent does not remove an account that is an Admin or the Owner of the parent. |
| `ChangeChildOwner(ctx, childId, newOwner, oldOwnerPerm)` | the Owner of the parent; the child's own Owner | `newOwner`, an active member of the child and a member of the parent, becomes its Owner. The previous owner stays a member with `oldOwnerPerm`. |
| `DeleteChild(ctx, childId)` | the Owner of the parent; the child's own owner | The child is deleted on the network. |

The child's own Owner is accepted on the last two whatever its role in
the parent, as the owner of any space changes its owner and deletes it.
So both calls check a space the account itself owns before they act on
it. The index tells for a row that names a parent or has a type. For any
other id `ChangeChildOwner` reads the owner from the ACL it builds its
record on, and `DeleteChild` asks the coordinator. The account's own
space then needs a header, read from the nodes, that names a parent:
`ErrNotChildSpace` when it names none, `ErrSpaceUnknown` when no node
holds the space. In deletion or deleted, a top-level one included, it
reads no header: `DeleteChild` returns `nil`, `ChangeChildOwner`
`ErrSpaceDeleted`. The coordinator names the owner in one call and takes
the delete in the next: `DeleteChild` deletes a top-level space that is
handed to the account between the two. Nothing of the space is stored.

`ChildMembers` is how the parent side learns who is in a child: the
identities to remove, and the active members one of whom can become the
owner.

```go
members, rotationPending, err := sdk.Spaces().ChildMembers(ctx, childId)
for _, m := range members {
	// m.Identity, m.Permission, m.Status
}
// rotationPending: see Rotation pending
```

It reads the child's ACL off the nodes once, and both results come from
that read. An ACL names accounts by identity; names are not readable
without the child's keys. The read is
not limited to children: for any space the account does not hold, a
top-level one included, `ChildMembers` and `ChildRotationPending`
answer, so whoever knows the id of a space reads its accounts and their
roles.

An account added with `ACL().AddAccounts` is an active member in the ACL
at once, whether it accepts the invite or declines it
(docs/direct-add-invites.md): `ChildMembers` does not tell the two
apart, and `ChangeChildOwner` hands the child to either. An owner who
has not accepted holds the child on no device until `AcceptInvite`.

`RemoveChildMembers` is for the parent's Admins and Owner only. An Admin
or the Owner of the child removes members with `ACL().RemoveAccounts`,
which changes the read key in the same record. The child's Owner
transfers the ownership with `ACL().OwnershipChange` as well.

`DeleteChild` and `Delete` are different calls. `Delete` is for a space
of the account's own list: it deletes on the network only a space the
account owns, and for a member of a child it removes the child from the
account alone, the parent's Owner included. `DeleteChild` deletes the
child for everyone. When the account also holds the child in its index,
the row then reads `StatusDeleted` and the local copy is removed.

Errors of these calls:

| Error | Meaning |
|---|---|
| `ErrOffline` | The coordinator or a node could not be reached. Nothing changed. |
| `ErrParentPermissionDenied` | The network does not accept the call from this account (the table above), or an Admin of the parent removes an account that is an Admin or the Owner of the parent. |
| `ErrNotParentMember` | The new owner is no member of the parent. |
| `ErrAccountNotFound` | An identity is no member of the child: one of the removed, or the new owner. |
| `ErrInsufficientPermissions` | The ACL forbids the record: the child's Owner or the caller among the removed identities; a new owner who is the Owner already; an `oldOwnerPerm` of `none`, `guest` or `owner`. |
| an error with the text `records conflict` or `incorrect prev id of a record` from `RemoveChildMembers` or `ChangeChildOwner` | The record names the ACL head it was built on, and another record reached the child's ACL first. Nothing was written: call again. The error has no sentinel. |
| any other error | Not one of this table and no call to repeat as it is: an empty list of identities or an identity named twice (`duplicate accounts`), the error of the caller's context, or an answer of the network with no sentinel here, such as `forbidden` or a rate limit. |
| `ErrSpaceUnknown` | The coordinator does not know the space. That includes a space this account created and has not pushed yet: a parent given to `Children`, and a child that waits for its parent or that the coordinator refused. The error passes once the space is pushed. Also a space the coordinator knows that no node holds yet. From `ChildMembers`, `ChildRotationPending`, `RemoveChildMembers` and `ChangeChildOwner`: its ACL is not on the network. From `DeleteChild`, for a space the account owns: its header cannot be read. |
| `ErrParentSpaceNotAvailable` | The coordinator cannot read the ACL of the parent, and the parent is not deleted: the ACL can reach the network later. From `Children`: it knows the parent and the ACL is not on the network yet, which passes once the parent is pushed. From `RemoveChildMembers`, `ChangeChildOwner` and `DeleteChild`: the ACL of the child's parent. |
| `ErrParentSpaceDeleted` | The parent of the child is deleted, or its deletion is under way, and the coordinator cannot read its ACL. From `RemoveChildMembers`, `ChangeChildOwner` and `DeleteChild`. |
| `ErrSpaceDeleted` | The coordinator holds the space as deleted or in deletion. `DeleteChild` of such a child returns `nil`: it is done. So it does for the account's own space the index does not tell about, a top-level one included, and a row with no type becomes a deleted one. The error is no proof that the space is gone for good: the coordinator lets the space's own owner take back a deletion that owner started. |
| `ErrNotChildSpace` | The space is not a child. The index shows it for a space the account holds whose row has a type and is not the row of a child, an organization, the tech space and a 1-1 space included, and nothing is sent. The same when the header of a space the account owns names no parent (`ChangeChildOwner`, `DeleteChild`). `DeleteChild` also returns it for an active top-level space of another account, an organization included, which the coordinator shows; `RemoveChildMembers` and `ChangeChildOwner` see only the ACL of such a space. The device refuses with `ErrInsufficientPermissions` when the record names the space's Owner or the caller, and with `ErrAccountNotFound` for an identity that is no account of it. For another member of the space the coordinator refuses the record, and that error carries no sentinel. Not covered: for the tech space of another account, or a 1-1 space the account does not hold, `DeleteChild` returns the coordinator's untyped error, and for a space of another account that is deleted or in deletion it returns `nil`, as for any space the coordinator holds so. |
| `ErrBadSpaceId`, `ErrBadIdentity` | Malformed input. |

## Rotation pending

`RemoveChildMembers` removes without the child's read key, so the removed
members keep the current key: they are members no longer, and read what
is written until the key changes.

```go
pending, err := child.ACL().RotationPending(ctx)
```

No call ends it. A device writes the read key change by itself when its
account is an Admin or the Owner of the child and the device holds the
child with its read key:

- when the SDK starts, with no `Get`: for a child the device holds whose
  row names the parent or has the type `any.organization.space`, and
  whose load at start succeeds. A headless SDK loads no space at start,
  and rotates from the first `Get` of the child;
- while it runs, when the removal reaches a child that is loaded: one
  the SDK loaded at start or the application opened since;
- with the network reachable; a change that could not be published is
  retried for as long as the rotation is pending. One the network did
  not answer (no node in reach, a connection that closed or stalled) is
  sent again at once when a tree node next answers a sync round of the
  space; one the network refused waits for the next retry;
- once: when two devices write it at the same time, the network takes one
  record.

A device holds a child once it has loaded it: the device that created it
or accepted the invite or the join, and any other device of the account
after its first `Get` of the space. A device that has only the row of the
child does not rotate. With direct peer sync on, a device also pulls the
spaces of its index by itself; with it off, the first `Get` does.

The parent's Admins and Owner, who are no members of the child, read the
same state from the ACL the nodes serve, with nothing of the child
tracked or stored and the errors of `ChildMembers`:

```go
pending, err := sdk.Spaces().ChildRotationPending(ctx, childId)
```

It is `true` from the removal until the child's key is changed. A child
that stays pending has no device of an Admin or the Owner left to change
the key. `ChildMembers` returns the same flag with the list of accounts,
from one read of the ACL.

`RotationPending` reads `false` on a device once the change is applied
there. A child with no device of an Admin or the Owner left that holds
it stays pending; `DeleteChild` is what remains.

What the network enforces after a removal: any-sync checks a change
against the ACL record the change names. A change of the removed member
that names a record from before the removal is valid, and the other
members read it, as in any space. A device on the SDK names the head of
its own ACL, and stops writing once its own ACL shows the removal.

## Members of a child

Only a member of the parent becomes a member of a child, or its owner.
The coordinator checks every way in, and its refusal is
`ErrNotParentMember`:

| Call | Refused when |
|---|---|
| `ACL().AddAccounts` | one of the added accounts is not a member of the parent; nobody of the batch is added |
| `ACL().AcceptRequest` | the joiner is not a member of the parent any more: it left the parent after it asked |
| `Join` | this account is not a member of the parent: its join request is refused when it is posted, and no row is written |
| `ACL().OwnershipChange`, `ChangeChildOwner` | the new owner is not a member of the parent |

The same calls return `ErrParentSpaceNotAvailable` when the coordinator
cannot read the ACL of the parent, and `ErrParentSpaceDeleted` when that
parent is deleted or its deletion is under way.

### No guest role

An organization and its children have no guest role: no account is a
guest in one, and none has a guest key. A read-only member is a Reader.
In both types these calls return `ErrNoGuestRole`:

| Call | Refused |
|---|---|
| `ACL().CreateGuestKey`, `ACL().RevokeGuestKey` | always |
| `ACL().AddAccounts` | when an account is added with `PermissionGuest`; nobody of the batch is added |
| `ACL().ChangePermissions` | when a change is to `PermissionGuest`; no change of the batch is made |
| `ACL().AcceptRequest` | with `PermissionGuest` |

The type of the space decides (`SpaceInfo.Type`), for any caller and
before its role is checked, and nothing is sent. A space of type
`any.space` keeps its guest key and its guests.

`ErrNoGuestRole` is the coordinator's own refusal of a record that makes
an account a guest in an organization or a child. A device whose SDK
does not know the two types sends such a record, while the nodes accept
its protocol version, and gets that refusal from the network, as an
error its SDK has no sentinel for.

## Deleting a parent

The coordinator does not delete an organization that still has children,
and a deleted child is one until the coordinator has finished deleting
it. So delete the children, and delete the parent once `Children` lists
none:

```go
children, err := sdk.Spaces().Children(ctx, parentId)
for _, c := range children {
	if c.Status == space.ChildStatusActive {
		err = sdk.Spaces().DeleteChild(ctx, c.Id)
	}
}

// Later, when Children(ctx, parentId) returns no child:
err = sdk.Spaces().Delete(ctx, parentId)
```

`Delete` of an organization the account owns, or whose owner this device
does not know, needs the coordinator. A device does not know the owner
of an organization it never loaded: the row shows no role there, also
when the account is only a member of it. Such a `Delete` settles the
deletion before it writes anything:

- a child in the account's index whose row names the parent:
  `ErrSpaceHasChildren`, with no network. An index that cannot be read
  fails the call with its own error, and nothing is sent;
- the signed delete is sent on the call path. `ErrSpaceHasChildren`
  while `Children` still lists a child, the ones the account is not a
  member of and the ones in deletion included;
- the row reads deleted and the local copy is removed after an answer
  that settles the delete. The coordinator accepted it; or it does not
  know the space, which was never pushed and has no children there; or
  it holds another account as the owner, and the account leaves the
  organization; or it holds the space as deleted or in deletion;
- any other outcome: `ErrOffline`. The coordinator was not reached, the
  call broke off, or the coordinator failed or turned the request down
  for its rate.

On `ErrSpaceHasChildren` the coordinator took nothing and the call wrote
nothing. On `ErrOffline` the call wrote nothing on this device, and what
the network holds is not known: the coordinator can have taken the
delete while its answer was lost, and the deletion is then pending
there. Nothing repeats the call: the application calls `Delete` again,
once `Children` lists none or the network is back. A repeated `Delete`
of a space the coordinator holds in deletion gets that answer, and
completes at once. Left alone, a delete the coordinator took completes
by itself: once the coordinator reports the space deleted, the deletion
reconciler marks the row deleted and removes the local copy. While that
deletion is pending the row and the copy stay (docs/space.md § Space
Lifecycle).

An organization whose row shows the account in another role is deleted
like any space the account does not own, with no network: `Delete`
removes it from the account alone.

An organization can be deleted with no answer from the coordinator about
its children, in three ways:

- by a device whose SDK does not know the two types;
- on this SDK for a row that has no type yet and shows no role: the
  header of the space was never read on this device, and the row tells
  neither what the space is nor whose;
- while the deletion of the account itself is pending
  (`Account().RequestDeletion`): the coordinator holds the organization
  in deletion and answers the delete with that, which settles it. After
  `Account().RevertDeletion` the organization is active on the network
  again.

The row reads deleted at once and the network delete is sent later, by
the deletion reconciler. When the coordinator refuses it for children,
the deleted row shows it:

```go
// in List: info.Status == space.StatusDeleted
if info.Refusal == space.RefusalHasChildren {
	// Children(info.Id), then DeleteChild each active one
}
```

`Children` and `DeleteChild` work on a deleted parent. The SDK sends the
waiting delete again by itself, on every pass of the deletion reconciler
and after each accepted `DeleteChild`. It goes through once the last
child is finally deleted, and `Refusal` returns to `RefusalNone`.

A deletion the coordinator refused changes nothing on the network: the
parent stays an active space there. Only an account that is a Writer or
above in the parent and holds it as an active space creates children
under it, and each new child is one more the deletion waits for.

Only an organization has children, so `Delete` of a space whose row
carries another type asks nothing first and works offline (docs/space.md
§ Space Lifecycle). A row with no type yet that shows the account as the
Owner can be the row of an organization: `Delete` settles it like one
and needs the coordinator. The first `Get` of the space fills the type.

The deletion of an account is refused the same way:
`Account().RequestDeletion` returns `ErrSpaceHasChildren`, with nothing
changed, while a space the account owns holds a child space of another
account. The caller deletes those children (`DeleteChild`) or hands
their organizations to another owner first, and asks again. The
account's own children are deleted with it.

## Without the network, and when the process is killed

| Flow | Offline | Killed |
|---|---|---|
| `CreateChild` | Works. The child is pushed when the network is back. | As `Create`: a child whose row was not written yet is not in the list. |
| A child that waits for its parent | Nothing is asked. | The wait is the process's own: the next push of the child starts it again and asks the nodes for the parent, with no refusal recorded. |
| Refusal | Nothing is asked; the recorded reason stays. | The reason is on the row. The next push asks once, then the waits start again; `RefusalParentInvalid` and `RefusalParentDeleted` are not asked about. |
| `RetryPush` | `ErrOffline`, nothing changes. | The coordinator's answer is recorded before the call returns; a signed space is pushed by the next sync round. |
| `Children` | `ErrOffline`. | Nothing is stored. |
| `ChildMembers`, `ChildRotationPending` | `ErrOffline`. | Nothing is stored. |
| `RemoveChildMembers`, `ChangeChildOwner` | `ErrOffline`. | One ACL record: accepted by the network or not written. |
| `DeleteChild` | `ErrOffline`, nothing changes. | After the coordinator accepted: the deletion reconciler marks the account's row deleted and removes the local copy once the coordinator reports the child deleted. |
| Rotation | Retried until published. | The pending state is ACL state: the next start of the SDK sees it. |
| `Delete` of a parent | `ErrSpaceHasChildren` from the index alone for a child whose row names the parent; otherwise `ErrOffline`, with nothing written on this device. A request that was sent and not answered can be pending on the network. | Before the coordinator answered: nothing is written. After it accepted: the deletion reconciler marks the row deleted and removes the local copy once the coordinator reports the space deleted. |
