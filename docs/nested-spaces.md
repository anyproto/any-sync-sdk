# Nested Spaces

A space can be created under a **parent** space. The child is a full space
with its own ACL, read key and members. The parent's owner is the child's
**legalOwner**: the child counts against that owner's limit, and that owner
keeps control over the child without being able to read it.

This is the design of the first version (V1).

The parent is an **organization**: a space type of its own. The protocol
and the APIs name the relation parent and child; "organization" names the
two space types.

## Model

- **The parent link is in the child's header.** `parentSpaceId` is a
  first-class signed field of `SpaceHeader`, not part of the opaque header
  payload. It is bound into the child's id and never changes. An empty
  value is a top-level space.
- **The parent is an organization.** It is a top-level space of the type
  `any.organization`, created as one: a space of another type never
  becomes a parent. Apart from having children and having no guest role it
  is a full space, with its own content, members and invites.
- **The child is a space of an organization.** It carries the type
  `any.organization.space` and the V1 header, which binds its ACL root
  into the signed header. Nesting has one level.
- **The type and the parent id agree.** A space of the type
  `any.organization.space` names a parent that is an organization, and a
  space of no other type names a parent. A derived space is neither a
  parent nor a child.
- **The type tells the network what a space is.** The coordinator stores
  the type of every space, so limits and payments can treat organizations
  and their spaces apart from other spaces.
- **Nothing else records the relation.** Nothing is written to the parent
  when a child is created, and the child's ACL stores nothing about the
  parent's owner.
- **A child inherits the parent's replicationKey**, so a parent and its
  children live on one node partition and a client syncs them over one set
  of connections. This is an optimization, never a correctness dependency:
  the SDK sets the key when it creates a child, and the coordinator does
  not check it. Its costs are a possible hotspot for a very large parent
  and a visible shared suffix in the ids of a parent's children.

## Who can do what

| Action | Who |
|---|---|
| Create a child | A Writer, an Admin or the Owner of the parent |
| Add a member to a child | The child's Admins and Owner; only members of the parent can be added |
| Read or write a child's data | Members of the child |
| List a parent's children | The parent's Admins and Owner |
| Remove a member of a child | The child's Admins and Owner; the parent's Admins and Owner, without the child's read key |
| Change a child's owner | The child's Owner; the parent's Owner. The new owner is a member of the child and of the parent |
| Delete a child | The child's Owner; the parent's Owner |
| Delete a parent | The parent's Owner, once it has no children |

Membership in the parent gives no access to its children. The parent's
Owner and Admins govern a child but read it only when they are members of
it, and they cannot add themselves or anyone else to a child they do not
administer.

## legalOwner

The legalOwner of a child is the parent's current owner. The coordinator
reads the parent's ACL on every decision and accepts a legalOwner action
only from the parent's current owner.

- The legalOwner key is the account key of the parent's owner. The role
  has no key of its own. A parent whose owner must not be tied to one
  person is owned by a dedicated account.
- When the parent's ownership is transferred, the billing of its children
  moves to the new owner and the new owner acts in the children at once.

The legalOwner has no read key of a child it is not a member of. It cannot
read or write the child's data, add members to it or rotate its keys.

## Trust model

The coordinator is the authority for everything that depends on the
parent. It holds the ACLs of both spaces.

On a network, a client does not re-check the content of an ACL record. It
verifies the network's signature on the record, and the network signs a
record only after the coordinator validated it. Authority that comes from
the parent is therefore checked in one place.

Two kinds of record are written in a child by an account that is not its
member: a removal by the parent's Admins or Owner, and an ownership
transfer by the parent's Owner. The coordinator resolves the author's role
in the parent and gives the allowed authors to ACL validation. A top-level
space gets no such authority, so it never admits these records.

A stored ACL that is rebuilt accepts these records as they are: the child
stores nothing about the parent, so a rebuild cannot check them again.
Without a network there is no coordinator and no authority from a parent,
and a client that validates in full refuses these records when it
receives them.

The coordinator reads the parent's ACL from its cache, which can lag the
network by seconds. In that window an account just removed from the parent
can still be admitted to a child or act on one.

## Creating a child

1. The creator is a Writer, an Admin or the Owner of the parent. No
   approval is needed.
2. The child is created locally, like any other space. Its header carries
   `parentSpaceId` and the parent's replicationKey.
3. At the child's first push the coordinator's `SpaceSign` checks that:
   - the parent exists and is not deleted or in deletion;
   - the parent is an organization, the child is a space of an
     organization, and the child's header is V1;
   - the ACL root in the child's header is written by the creator and is
     not the root of a 1-1 space, so the creator is the child's first
     owner;
   - the caller is a Writer or above in the parent at that moment;
   - the legalOwner's limit is not exceeded.
4. The creator pushes the child with the receipt.

Steps 1 and 2 work offline. The sign registers the child: from then on it
takes its place in the legalOwner's limit and in the list of children. Its
ACL and its data are on the network only after the push. A creator who
loses the role before the sign is refused, and
the SDK creates nothing for an account whose own copy of the parent shows
a role below Writer. A child of a parent that the same account created and
that is not on the network yet waits for it and is sent after it, on
whichever device of the account the parent was created.

Only the sign that registers a child is checked this way. A registered
child is signed again without the parent checks, so a later change in the
parent never turns a working child into a refused one. A child needs no
step to become shareable, and it stays shareable: the coordinator refuses
to make a child unshareable.

An organization is signed with the same check of its ACL root, so it has
the V1 header too. A node refuses a child whose stored root is not its
creator's own.

A child the coordinator refuses is kept as a local space with a status
that names the failed check: the parent is not on the network yet, the
parent is deleted or in deletion, the parent or the child cannot be
nested, the creator's role in the parent is too low, the limit on child
spaces is reached, or the creator's own cap on the number of spaces is
reached. The status is synced across the account's devices. The client can
retry the push or remove the space, and decides what to offer the user for
each reason. The SDK does not ask again by itself for a child whose parent
is deleted or in deletion: when that deletion is taken back, the child
stays refused until the client retries. A parent that is deleted before it
reaches the network never arrives, and its child keeps the first of these
reasons. These are the refusals the coordinator answers with a code of
their own. A header that the SDK does not build, with another account's
ACL root for one, is refused without such a code.

The creation role is fixed. A parent has no setting for it. In an
organization whose members are Readers, an account at Writer or above
creates the child, adds the member and hands the ownership over.

## Billing

A child counts against the legalOwner's limit on child spaces, not against
its creator. This limit is separate from the shared-spaces limit: a child
uses nobody's shared-spaces limit. It is one number per account, counted
across the children of every parent that account owns. There is no cap per
member or per parent.

A child counts until its deletion is final. The limit is a plain number,
and zero allows no children. An account with no stored limits takes the
network's default, and a network that configures none allows no children.
A call that sets an account's limits sets this one too: a caller that
leaves it out sets zero.

The limit does not hold back a transfer of a parent: a parent can go to an
owner whose limit its children exceed, and that owner creates no more
children until it is under the limit.

Only the number of children is charged to the legalOwner. A child's member
limits and file storage are accounted as for any other space, and a child
counts toward its owner's cap on the total number of spaces: its creator's
at first, the new owner's after a change of owner.

Member limits refuse what they count: a new member beyond them. Limits
that allow no second member refuse everything that lets an account in: an
account added with any role or with none, a new invite and a new request
to join. A removal, a key rotation and a change of owner pass under any
limits, so the parent keeps its levers over a child whose owner's limits
dropped. A change of role is counted: raising a Reader to Writer needs a
free place for a writer.

An organization that is shared takes a place in its owner's shared-spaces
limit, like any other space.

## Membership

A child's own Admins and Owner manage its members, mainly by direct-add
(`docs/direct-add-invites.md`).

Only members of the parent can be added to a child. The coordinator checks
this on every admission path: a join request when it is posted and when
it is accepted, direct-add batches and invite joins. The rule is on the
record: an account that a record gives the read key or a role, and that
was not in the child before it, must be a member of the parent, whatever
role the record leaves it with. A member of a child who left the parent
stays in the child and receives its key rotations until removed. The new
owner of a child must be a member of the parent too.

An organization and its spaces have no guest role. The coordinator refuses
a record that gives an account that role, whichever way it does: a guest
key, a direct add, an accepted request or a change of permissions. A
read-only member is a Reader.

## The list of children

The coordinator stores the parent of every child and serves the list of a
parent's children to the parent's Admins and Owner. Other members see only
the children they belong to, in their own space list, where each child
carries its parent id.

This restricts the list, not the link: a child's header names its parent,
and its id shares the parent's replication key.

With a child's id, the parent's Admins and Owner can read its accounts and
their roles from the child's ACL. Names need the child's key and are not
readable. The network serves the ACL of a space to any account that knows
its id, so this read is not restricted by role: the list of children is
what gives the ids. A child that is signed and not pushed yet is in the
list, and its ACL is not on the network. A child in deletion stays in the
list with that status, and its ACL is not served.

## Removing a member without the read key

The parent's Admins and Owner can remove a member of a child they cannot
read.

A normal removal rotates the read key in the same record, which needs the
key. The keyless removal is therefore its own record,
`AclAccountRemoveNoRotate`, and the removal has two steps:

1. **Removal.** The record takes effect at once: from it on the removed
   member has no permissions. As after any removal, the network accepts a
   change of that member that names an ACL record from before the removal.
   The child is in a "rotation pending" state.
2. **Rotation.** An Admin or the Owner of the child, who holds the read
   key, writes the standard read-key rotation. The SDK does this by itself
   on a device of such a member that holds the child, also after a
   restart. The pending state is readable by the child's members and by
   the parent's Admins and Owner.

Between the two steps the removed member still holds the old key and can
read content written with it.

A keyless removal cannot remove the child's owner. When no key-holder is
left in a child, the rotation cannot happen and deleting the child is the
only lever.

An Admin of the parent cannot remove from a child an account it could not
remove from the parent itself: the parent's Owner or another Admin. The
parent's Owner can remove anyone but the child's owner. Nobody removes
themselves this way: the author of a keyless removal is never among the
accounts it removes. These limits are on the keyless removal; a removal
with the read key follows the child's own roles.

## Removing a member of the parent

The network does not remove a member of the parent from its children. A
member who is removed from the parent, or who leaves it, stays a member of
the children they are in, and a child's owner stays its owner.

Bringing the children in line is the responsibility of the legalOwner.
With the list of children from the coordinator, the parent's Owner or an
Admin writes a keyless removal in each child the person is a member of.
The tool that does this for an organization, a service of its own or a
part of the application, is outside V1.

## Changing a child's owner

The parent's Owner can hand a child to any active member of that child and
names the role the previous owner keeps: Reader, Writer or Admin. The new
owner is already a member
and already holds the read key. The previous owner stays a member; removing
them is a separate step.

The new owner must also be a member of the parent.

## Deleting a child

The parent's Owner can delete a child without access to its data. The
coordinator accepts the parent's current owner in place of the child's
owner. A deletion made by the parent's Owner is final: neither the child's
owner nor the parent's Owner undoes it. This holds also when the child's
owner had asked for the deletion first, whether that deletion is still
pending or already done: the deletion then becomes the parent Owner's. An
account that owns both the parent and the child deletes the child as the
parent's Owner.

## Deleting a parent

A parent that still has children cannot be deleted: the coordinator
refuses the deletion. A child counts until its deletion is final. The
parent's Owner deletes the children first, and deletes the parent once its
list of children is empty.

The SDK deletes an organization the account owns, or whose owner the
device does not know, only with an answer of the coordinator that settles
the deletion. Without one it writes nothing and reports that the network
is not reachable. An answer lost on its way back reads the same on the
device, while the deletion can be pending on the network.

The deletion of an account is refused the same way while a space it owns
has a child of another account. The children the account owns itself go
into deletion with it. While the deletion of an account is pending, a
child created under one of its organizations is refused as under a deleted
parent.

A child in deletion comes back only under a parent that is neither deleted
nor in deletion. When the deletion of an account is taken back, its
organizations come back with their children.

## Protocol version

The any-sync change that adds child spaces raises the protocol version to
14. A node on an older version skips a keyless removal and applies an
ownership change by the parent's Owner wrongly, so every tree node and
file node runs the new version before a coordinator admits these records.

A device on an older version reads these two records wrongly as well. A
network therefore allows child spaces, by a limit above zero, only once
its nodes no longer accept version 13. The nodes then refuse such a device
at the handshake, and it syncs nothing through them. The limit gates child
spaces only: an organization is an ordinary space for the coordinator and
is signed at any limit on child spaces.

Two devices also sync directly, over the local network or peer to peer,
and there a device on the new version accepts a peer on version 13. Such a
peer opens an organization and its spaces as ordinary spaces: it does not
keep the parent link of the spaces it receives, its copy of a child's ACL
can show two owners, and it deletes an organization without asking the
coordinator. The nodes and the coordinator decide what the network
accepts. Every device of an account runs a version that knows
organizations before the account uses them.

By default a node accepts the versions 13, 14 and 15, and a network sets
its own list in the node configuration, `secure.compatibleVersions`. A
node on version 14 starts only with a list that holds 14, so a network
with its own list adds 14 to it before it updates a node.

A limit set back to zero stops new children, not the records of the
existing ones.

## SDK surface

The SDK exposes:

- creating an organization;
- creating a child of a parent;
- listing a parent's children;
- reading a child's accounts and its "rotation pending" state as an Admin
  or the Owner of the parent;
- removing a member of a child as an Admin or the Owner of the parent;
- changing a child's owner as the parent's Owner;
- deleting a child as the parent's Owner;
- the "rotation pending" state of a space;
- the status of a refused child, with retry and removal;
- the limit on child spaces in the account limits.

`SpaceInfo` carries the type and the parent id. The API is described in
`docs/child-spaces.md`.

## Children as access scopes

A parent can be split into children by team, project or level of
confidentiality. Each child has its own members and read key, and a
member's access is the union of the children they belong to.

Spaces stay isolated: an object lives in one space, and objects are not
shared or linked across spaces. Combining a member's children into one view
is the client's work.

## Outside V1

- **External members.** Paid seats that admit accounts which are not
  members of the parent, and a guest role that gives read-only access from
  outside it. In V1 nobody outside the parent is admitted to a child.
- **Invites that admit without approval.** The SDK creates invites that
  ask for approval only. An anyone-can-join invite is not restricted in an
  organization or its spaces: every key rotation encrypts the new key to
  it, so its holder reads on after a removal, whether a member of the
  parent or not. These invites wait for their own redesign.
- **Removal from the children with the parent.** The legalOwner's tool
  that removes from the children a member who was removed from the parent
  or left it.
- **A configurable creation role.** The parent's ACL options can hold it;
  a ceiling set by a network or a license belongs on the coordinator.
- **Deleting a parent together with its children.** In V1 the children
  are deleted first.
- **More than one level** of nesting.
- **Other clients.** Organizations exist only for applications built on
  the SDK. Anytype clients neither create nor open them; support there
  comes later. A device on an SDK that does not know the two types opens
  an organization and its spaces as ordinary spaces and creates neither.
  It drops the parent id and the refusal status from the space list it
  receives, and an update alone does not bring them back: the devices of
  an account are updated before it uses organizations.

## Open questions

1. **Removing a member of the parent from its children.** Unspecified for
   the tool that does it:
   - a removed member who owns children. The ownership first goes to
     another member, which only the parent's Owner can do. A child whose
     only member is the removed person can only be deleted;
   - how the removal is finished when it stops halfway;
   - whether a parent's Admin can remove from a child an Admin or the
     Owner of the parent. V1 refuses it.
2. **Limits and payments.** The payment service does not set the limit on
   child spaces yet: an account whose limits it sets has none, and every
   other account takes the network's default. Whether
   a child's member limits and file storage are charged to the legalOwner
   is decided with it.
3. **A parent handed to an account in deletion.** The ownership change does
   not look at the new owner's account, so a parent can end up owned by a
   deleted account, with nobody to govern its children.
