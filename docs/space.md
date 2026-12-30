# Space

A user creates a space or joins someone else's through an invite. One
space = one ACL + many objects, files, and optionally key-value data.

## any-sync background

### Space interface

```go
type Space interface {
    Id() string
    Acl() syncacl.SyncAcl
    Storage() spacestorage.SpaceStorage
    TreeBuilder() objecttreebuilder.TreeBuilder
    AclClient() aclclient.AclSpaceClient
    KeyValue() kvinterfaces.KeyValueService
    SyncStatus() syncstatus.StatusUpdater
    // + sync handlers, lifecycle
}
```

### Creation

`SpaceService.CreateSpace(SpaceCreatePayload)` → space id. Steps:
signed space header (content-addressed id) → ACL root → settings tree →
storage.

```go
type SpaceCreatePayload struct {
    SigningKey      crypto.PrivKey
    SpaceType       string
    ReplicationKey  uint64          // selects the nodes that store the space
    SpacePayload    []byte
    MasterKey       crypto.PrivKey
    ReadKey         crypto.SymKey   // first read key
    MetadataKey     crypto.PrivKey
    Metadata        []byte          // the owner's metadata symkey, not name/icon (identities.md)
    Options         *AclSpaceOptions
}
```

### Joining

- **Request to join** (approval): invite key → `RequestJoin` → owner
  `AcceptRequest` / `DeclineRequest`.
- **Anyone can join**: invite key → `InviteJoin` → immediate access with
  the invite's permissions.

```go
type AclJoiningClient interface {
    RequestJoin(ctx, spaceId string, payload RequestJoinPayload) (aclHeadId string, err error)
    InviteJoin(ctx, spaceId string, payload InviteJoinPayload) (aclHeadId string, err error)
    CancelJoin(ctx, spaceId string) error
    RequestSelfRemove(ctx, spaceId string, aclList AclList) error
}
```

### ACL

Permissions: `None`, `Reader`, `Guest` (read-only, can't request
removal), `Writer`, `Admin` (write + manage accounts), `Owner`.

Record types: `AclRoot`, `AclAccountInvite`, `AclAccountRequestJoin`,
`AclAccountInviteJoin`, `AclAccountRequestAccept`,
`AclAccountRequestDecline`, `AclPermissionChange`, `AclAccountRemove`,
`AclOwnershipChange`.

```go
type AclSpaceClient interface {
    ReplaceInvite(ctx, permissions) error
    AcceptRequest(ctx, identity) error
    DeclineRequest(ctx, identity) error
    RemoveAccounts(ctx, identities) error
    ChangePermissions(ctx, identity, perms) error
    OwnershipChange(ctx, newOwner) error
    // ...
}
```

### Derivation

- `DeriveSpace()` — deterministic from keys (used for the tech space).
- `DeriveOneToOneSpace()` — shared space between two identities, same id
  regardless of key order.

### Source files

- `any-sync/commonspace/space.go` — `Space`
- `any-sync/commonspace/spaceservice.go` — `SpaceService`
- `any-sync/commonspace/spacepayloads/payloads.go` — create/derive payloads
- `any-sync/commonspace/acl/aclclient/aclspaceclient.go` — owner ACL operations
- `any-sync/commonspace/acl/aclclient/acjoiningclient.go` — join operations
- `any-sync/commonspace/object/acl/list/list.go` — `AclList`
- `any-sync/commonspace/object/acl/list/models.go` — permissions model
- `any-sync/commonspace/object/acl/aclrecordproto/` — proto definitions

## Key Decisions

### ACL

- **Full feature set.** `Space.ACL()` exposes every any-sync ACL
  operation with all six permission levels: invites (`CreateInvite`,
  `RevokeInvite`, `RevokeAllInvites`), requests (`AcceptRequest`,
  `DeclineRequest`, `CancelJoinRequest`), membership (`AddAccounts`,
  `RemoveAccounts`, `ChangePermissions`, `OwnershipChange`,
  `RequestSelfRemove`, `StopSharing`) and guest access
  (`CreateGuestKey`, `RevokeGuestKey`). An organization and its spaces
  have no guest role: there the calls that name it return
  `ErrNoGuestRole` (docs/child-spaces.md § Members of a child).
  `RotationPending` reads the state a removal without a read key change
  leaves (docs/child-spaces.md).
- **The caller's deadline on a sharing call.** `CreateInvite`,
  `AddAccounts` and `CreateGuestKey` wait for the first push of a space
  the coordinator does not know yet, and return `ErrSpaceUnknown` when
  it does not land in time or the caller's context ends first; nothing
  is published then. A context that ended before the call returns its
  error, whatever the caller's role, and nothing is published. The
  context bounds that wait and nothing after it:
  the caller's deadline does not cut the call once the wait is over.
  The requests that follow have one minute in all and end when the SDK
  closes; each request that publishes has 30 seconds of it at most. A
  record whose publish was answered gets its key stored and its
  accounts queued for notification whatever is left of that time. A
  call that runs out of either limit fails with `ErrOffline`, one that
  the close ends with the context's error, and a record that landed
  with its answer lost then stands without its key or its
  notifications: an invite with a token nobody holds, for which the
  next `CreateInvite` returns `ErrDuplicateInvite` until it is revoked,
  or an added account that is a member and was not notified.
- **A repeated direct add.** `AddAccounts` that names an account with a
  permission in the space returns `ErrAlreadyMember`: no ACL record is
  sent, the space is not made shareable, nobody of the batch is added,
  and no member is notified again. Only this device's copy of the ACL
  is checked: an account another device added, whose record has not
  arrived here, is refused by the network as an add built on a stale
  head, not as `ErrAlreadyMember`. A batch that names one account twice
  is refused before anything is sent too, with `ErrDuplicateAccounts`:
  the error is `ErrAlreadyMember` only when one of the accounts is a
  member. An `ErrAlreadyMember` of `AddAccounts` carries
  `ErrDuplicateAccounts` too: match it first.
  A batch that grants `owner` (any-sync's `ErrIsOwner`) or `none`
  (`ErrInsufficientPermissions`) sends nothing either, and the space is
  not made shareable.
- **Invite format.** SDK-defined: one base58 token carrying the space
  id, the invite private key minted by any-sync's `BuildInvite`, and the
  kind (member request-to-join, or guest). Not compatible with
  anytype-heart's invite blob.
- **Metadata and member names.** Symkey only (`identities.md`): the
  ACL `RequestMetadata` carries each account's metadata symkey, and
  member names resolve from the encrypted identityRepo profile with that
  key.
- **identityRepo integration** is internal: background fetch and
  decrypt, written through to the account-global identities directory.
  Public surface: `account.UpdateMetadata` (own profile) and
  `sdk.Identities()`.
- **Members as a collection.** `Space.Members()` offers `List`, `Get`,
  `Me`, `JoinRequests`, `Invites`, `Subscribe`, and `Query()` over a
  materialized members system collection with the same query rules as
  any other data. The view holds one row per identity. A pending join
  request is the row of its author, with status `joining` and the
  `RequestRecordId` that `AcceptRequest` takes.

### Join lifecycle

A request to join is account-wide state carried by the tech-space row's
synced `remoteStatus`, so every device of the joiner's account classifies
the row the same way and a verdict seen on any device converges the rest.
Nothing is materialized until membership: `Service.Get` refuses a joining
row (`ErrSpaceNotAccepted`), the boot loader and the index follower skip
it, and an unloaded space's ACL is watched only through the joining
client (no storage, no pull).

| remoteStatus (synced) | public Status   | written by |
|-----------------------|-----------------|------------|
| `joining`             | `StatusJoining` | `Join`: request posted, or already on the chain (the joining client dedupes a repeat request from the same identity) |
| `active`              | `StatusActive`  | the device whose waiter observes the acceptance, after its own load succeeds; other devices converge and load lazily |
| `joinEnded`           | `StatusDeleted` | a waiter observing the owner's decline (any device holding a head), `CancelJoin` (any device), or a device that holds the space once its ACL removes the account (§ Removed member). Non-terminal and classified as deleted: `Get` refuses it, `Subscribe` emits `Removed`, `Join` revives it, a direct add (`AddAccounts`) registers over it as `invitePending` (docs/direct-add-invites.md) |
| `deleted`             | `StatusDeleted` | `Delete`, or the reconciler for a space the network deleted. Only `Join` leaves it, to `joining` (§ Re-join below) |

**Waiters.** The join controller runs one any-sync ACL waiter per joining
row on every device. A waiter reports acceptance whenever the ACL grants
the identity, but a decline only when the request is gone and the head it
was built on exists on the chain. A head is therefore a per-device
credential for one request (device-local `aclHeadId`), cleared whenever
the row leaves joining: a head from the previous request would satisfy
the decline test on a replica that hasn't seen the next one.

- The requesting device stores the head `RequestJoin` returned.
- A device that learned of the join from the synced row snapshots the
  chain first (`AclSnapshot` through the joining client, 20s bound):
  - membership granted → load, no waiter;
  - request pending → store the chain head and start a waiter on it;
  - neither → no waiter. The requesting device syncs its verdict, or a
    local `CancelJoin` / `Join` settles the row. The tick pass re-probes
    such a row indefinitely (one chain read per tick) and never ends it
    on its own;
  - chain unreadable → an acceptance-only waiter the next tick tries to
    upgrade.
- Kick-driven passes (every tech-space index change) throttle chain
  probes per row; the tick pass does not.

**`Join` always stamps `joining`**, even when the row already reads it.
The fresh version keeps a verdict for the previous request, still in
flight from another device, from landing over the new one under
last-writer-wins. Two devices acting at the same instant (a re-request
here, a withdrawal there) still resolve by DAG order; a winning
withdrawal leaves the new request on the chain with the row ended, and
another `Join` heals it.

**`CancelJoin` works from any device.** The withdrawal is identity-based
on the chain, so a device with no head can post it; the row is marked
ended synchronously. When the chain holds no request (the owner resolved
it first, or another device withdrew), one snapshot decides:

- membership granted → the space loads; `ErrJoinNotPending`;
- request still there → the waiter settles it; `ErrJoinNotPending`;
- neither → the row is marked ended; nil;
- chain unreadable → `ErrOffline` over the transport error; row untouched.

**`Delete` on a joining row is a withdrawal**, routed through
`CancelJoin`. A tombstone would leave the request on the chain. If the
owner accepted meanwhile, the delete proceeds as for a member.

**Re-join after `Delete`.** `Join` with a valid invite revives the
deleted row of a regular space, on every device of the account:

- still a member (`Delete` writes nothing to the ACL) → the row turns
  `joining` and the space loads; no request, nothing to approve;
- removed by the owner → an ordinary join request;
- the account owns the space → `ErrSpaceDeleted`: the owner's delete is
  the network's to finish;
- the invite is gone or the network has deleted the space → the error of
  the network; the row stays deleted.

1-1 and guest rows come back through `OneToOne` and `JoinGuest`, derived
spaces are never shared. A device on an SDK without this rule drops the
revive and keeps the row deleted, also after it updates; a `Join` there
writes a new one, which every device takes.

**Removed member.** When the ACL of a space removes the account, a device
that holds the space writes `joinEnded`: the row reads `StatusDeleted` on
every device of the account and `Subscribe` emits `Removed`. The join
controller asks the coordinator's ACL about each ended row that still has
local storage, on every pass, throttled per row. A row whose account reads
as removed there loses its local copy; one the ACL grants loads and turns
active. Nothing else turns an ended row active: the ACL of the local copy
may be behind the removal. It may also be behind a later add, so a copy
ends only a row that reads active, and a copy that reads the account as a
member under an ended row has the controller ask the coordinator again. A
later direct add registers over the row as `invitePending`
(docs/direct-add-invites.md). Guest, derived and 1-1 rows are not ended
this way.

**Heals.**

- A loaded space whose row reads joining while the live ACL grants
  membership is flipped to active by `Info()` and the members watcher.
- An ended row that still holds local storage (e.g. a withdrawal from
  another device landing over the accept) is probed by the controller on
  every pass and reloaded when the coordinator's ACL grants membership;
  the boot pass and the orphan-collection sweep keep its storage.
- `Join` on a non-active row the network ACL already grants loads the
  space without a new request; on an active row it returns
  `ErrAlreadyMember`. With a gone invite this holds for active and
  joining rows only: a direct add or a 1-1 moves to active through its
  own accept.

**One handler transition rule.** The space-index handler sees the local
pre-op state at arrival and the CRDT is per-path LWW, so a "refuse X
after Y" rule can diverge across devices. The one rule is that `deleted`
yields only to `joining`. A repeated `deleted` lands too: its version has
to outrank an older concurrent re-join on every device.

**Known limit.** The `deleted` rule is checked against local pre-op
state at arrival, while the value is per-path LWW. A `Delete`
racing a synced `active` flip (join acceptance, the load of a re-joined
space, `AcceptInvite`, `JoinGuest`, a 1-1 accept) or the end of a join
can converge to that status on one device and `deleted` on another. A
re-join is open to this from the moment its `joining` reaches the
deleting device until the load ends. Carrying the tombstone on its own set-once field
would make it order-independent.

**Legacy rows.** Device-local join markers in `localStatus` (`joining`;
`deleted` over a synced `active` for an ended join) are still read with
the same meaning, and the controller runs a waiter for a legacy joining
row (it holds its own head). They are never written: the next verdict,
or a `Join` revival, lands in the synced form.

### Derived spaces are permanent

`Spaces().Delete` refuses seed-derived spaces with
`space.ErrIsDerivedSpace`. The id is deterministic, so delete + re-derive
would recreate the space with fresh history under the same id, and the
sticky tombstone would block the account's well-known id forever.

- The deriving account's row carries a synced set-once `derived` flag
  (`SpaceInfo.Derived`; re-running `Derive` adds it to an unflagged row).
- A derived space is never shared: the coordinator gives personal and
  tech spaces no shared-space allowance, so `CreateInvite`,
  `AddAccounts` and `CreateGuestKey` fail.
- Enforcement: `Delete` refuses flagged rows (and the tech space id,
  `ErrIsTechSpace`); the space-index handler rejects
  `remoteStatus=deleted` on flagged rows from any writer; the deletion
  reconciler skips them.
- 1-1 spaces keep their own re-derivable local-delete path.

### Space Lifecycle

**Deletion.** `Spaces().Delete(spaceId)` is offline-first: a synchronous
local half and a deferred network half.

1. Writes the synced `remoteStatus=deleted` tombstone to the tech-space
   index. This propagates the delete to the account's other devices and
   is the durable intent the reconciler scans on restart.
2. Offloads all local state immediately: closes the per-space watchers
   and Store, evicts the any-sync space, drops every SDK CRDT collection
   for the space, removes the any-sync per-space DB file, and GCs the
   account-values carrier (kept for a space the account can join again).
   Disk is reclaimed even offline.
3. Kicks the background deletion reconciler, which sends the signed
   `coordinator.SpaceDelete` when online. Owner-only: the coordinator
   rejects non-owners, so deleting a space you don't own only offloads
   locally.

The reconciler also polls the coordinator (`StatusCheckMany`); a space it
reports gone (deleted on another device, or the owner deleted a space you
joined) is marked `deleted` and offloaded. The row is never physically
removed: it stays in `List` with `StatusDeleted` until a re-join
(§ Join lifecycle). A space the
coordinator holds in pending deletion is not "gone": that deletion can
be reverted, so the local copy stays until the coordinator reports the
space deleted. A coordinator `NotExists` is not "gone" either: the
coordinator registers a space on its first push and never purges a
registered record, so `NotExists` means the space was never registered
(its first push has not landed, it was deleted before it could push, or
the push was refused) and the row is left alone.

**Organizations and child spaces.** An organization (`Create` with
`space.SpaceTypeOrganization`) is a space under which child spaces are
created (`CreateChild`). The two types, creation, a child the
coordinator refuses, the calls of the parent's Admins and Owner and the
deletion of a parent are in docs/child-spaces.md. `Delete` of an
organization the account owns, or whose owner this device does not know
(its row shows no role, on a device that never loaded it), is not
offline-first: the row is deleted only after an answer of the
coordinator that settles the delete. So is `Delete` of a space the
account owns whose row has no type yet: it can be an organization.
`ErrSpaceHasChildren` while a child is left, `ErrOffline` when the
coordinator gives no such answer. The call writes nothing on this
device in either case. After `ErrOffline` what the network holds is not
known: a delete the coordinator took whose answer was lost is pending
there, and is completed by a repeated `Delete`, or by the reconciler
once the coordinator reports the space deleted (docs/child-spaces.md
§ Deleting a parent).

**1-1 and guest spaces** delete locally only. `Delete` writes a synced,
non-terminal marker (`oneToOneDeleted` / `guestDeleted`) and offloads;
there is no coordinator `SpaceDelete`, and the space stays on the nodes.
Other devices offload when the marker arrives. `OneToOne(peer)` or
`JoinGuest` re-adds the space.

**Account deletion.** `Account().RequestDeletion` asks the coordinator
to delete the account. The coordinator moves every space the account
owns, whatever its type — the tech space, derived and regular spaces,
the 1-1 spaces it registered — to pending deletion for the network's
deletion period, and returns the date it deletes them. Spaces the
account only joined are not touched. The state is the status of the
tech space, so a tech space the coordinator does not know yet is
registered first, and nothing is requested when that fails. An identity
pending or deleted through another product's tech space refuses the
registration: the request answers `space.ErrAccountDeletionPending` and
keeps no state. A headless SDK's tech space never registers: there the
request answers `space.ErrAccountNotOnNetwork` unless another device of
the account has pushed it.

- Nothing changes on the device, and local reads and writes keep
  working. While the deletion is pending, sync of those spaces with the
  network is not guaranteed: the coordinator refuses their ACL changes
  (`space.ErrCoordinatorSpaceDeleted`) and the registration of new
  spaces, and a sync node refuses a pending space it has to load. A
  space a node already holds in memory keeps syncing.
- `Account().RevertDeletion` returns the spaces to active.
- Once the period has passed the coordinator deletes the spaces, and the
  reconciler offloads them on every device that holds them, members'
  devices included. Derived spaces and the tech space are not offloaded:
  they stay until the embedder removes the account's data.
- `Account().Deletion` is the state — active, pending with the date,
  deleted — as the network last gave it, kept on the device. The SDK
  reads it from the coordinator (the status of the tech space) when it
  opens, every five minutes, and on a request or a revert; a headless
  SDK does not read it. `SubscribeDeletion` delivers the changes.
- A device that holds nothing of the account syncs it only if a node
  still serves its tech space. It reads the state from the coordinator
  either way.

**Offload is retryable; the startup sweep is the guarantee.**

- Each offload step tolerates already-gone state.
- The CRDT collection sweep commits in chunks (bounding the single-writer
  stall and persisting progress) and purges `_meta` watermarks before any
  collection drop.
- A real sweep failure (meta purge, failed drop, chunk commit) skips the
  any-sync storage removal, so `SpaceExists` keeps the boot retry armed;
  the independent file, account-values and identities cleanups still
  run.
- `<spaceId>_objects` is dropped last, after the per-object sweep, so an
  interrupted run can re-enumerate.
- A crash can still leave partial local state. Every `SDK.Open` runs an
  orphan-collection sweep (after the tech space opens, before other
  spaces load): it drops CRDT collections whose owner, the `<spaceId>_` /
  `<objectId>_` name prefix, resolves to a tombstoned space or to an
  object no kept space claims, and purges the matching `_meta` rows
  (sticky purge markers stay as the change-feed deletion signal).
  Absence of evidence is not deletion: a space-shaped owner with no
  tech-space row is kept, and its roster shields its objects.
- Fixed collections (`_meta`, `files_*`, `_history_*`, `_read_*`) are
  exempt: their prefixes are never valid content ids.

**Consumer collections.** `SDK.Store()` exposes `sdk.db` so a consumer
can keep its own non-CRDT collections in the same file (one snapshot
across both sides for `$lookup`; rollups via `$out` / `$merge`). Rules:

- Every consumer collection sits under a tag whose leading segment is not
  a content id. `l_` is reserved for the any server's local store.
- Such collections are never swept, re-indexed or rebuilt; a wiped
  `sdk.db` loses them.
- Consumers never write an SDK collection (a direct write bypasses the
  DAG and is reverted by re-index) and never open a write tx spanning a
  consumer collection and an SDK one.

**Consumer index wipe.** To drop derived indexes (search, UI caches) for
a deleted space, watch `Spaces().Subscribe` and purge per-space state
when the `spaceId` appears in `SpaceListEvent.Removed`. Every deleted
shape (tombstone, 1-1 / guest markers, ended join) surfaces as
`Removed`. Delivery is asynchronous and not ordered with the SDK's own
offload.

**Offline-first.** Everything works offline except account recovery on
a new device, which needs reachable peers.

**Direct peers.** Besides sync nodes, a space syncs with devices that
share it: LAN peers found over mDNS and, with `P2P.Global` on,
internet-wide peers discovered through the space's key-value records and
reached over iroh (relay fallback, hole punching). Global peers are never
dialed on a sync path; see `global-p2p.md`.

### Sync

- **Space loading.** Every space loads at boot, off the `Open` path.
  `Open` returns after local wiring (any-sync app, `sdk.db`, tech space,
  files/push, read sync, pending-join resume, 1-1 inbox). One background
  goroutine then runs, strictly serially: tombstone offloads, space load,
  offline catch-up replay (`spacesync.Run`), deletion reconcile, profile
  republish and read-state reconcile. Serial because concurrent
  commonspace builds spike RAM and CPU on constrained devices.
  `SDK.BootstrapDone()` closes when the pass finishes; `Close` cancels
  and joins it before teardown.
  - **Contract:** once `Open` returns, local reads are safe
    (`Spaces().List`, queries on loaded spaces, Create / Get / Modify).
    A query against a space not yet caught up serves its pre-offline
    state until its turn; per-object lazy cold restore still covers
    direct Gets. Headless mode skips the pass (`BootstrapDone`
    pre-closed).
  - Loaded spaces stay resident for the SDK's lifetime, so headsync and
    ACL sync stay subscribed without a caller touching the space.
- **Watermark persist on Close.** On clean `Close`, the per-space
  catch-up watermark (head-store `MaxLastAddSeq`) is snapshotted for
  every open space that is known clean, so the next boot's replay is a
  no-op instead of force-loading every tree the session touched. A crash
  skips the snapshot; the boot replay remains the fallback.
  - Allowlist-gated, dirty by default: a skipped snapshot only costs a
    replay, a wrong one loses records. A space qualifies through a
    successful boot catch-up `Run`, or by being created or derived this
    session. Joins and accepts stay dirty until their first boot `Run`.
  - A space with parked trees in the tree syncer is skipped
    (storage-committed but never materialized, e.g. `ErrNoReadKey` during
    join key propagation; the park-retry set is in memory, so the boot
    replay is their only cross-restart recovery).
  - The write never regresses the watermark.
- **Sync job.** A headsync round finds the trees missing or changed
  against a peer and hands them to the space's sync job, one loop per
  space that runs under the space's lifetime, not the round's. The
  round waits for its trees as long as its caller lets it and returns
  the caller's error when that ends; the job goes on until its queue is
  empty, so a backlog of thousands syncs in one go instead of across
  time-boxed rounds with an idle diff between each, and a round a
  caller kicked with a short context parks nothing. Rounds that overlap
  queue the same trees once.

  A pass over the queue handles it in groups, each done before the next
  starts:
  - the trees the registry names first (`SpaceRegistry.PullFirst`), one
    at a time, each fetched and materialized in one step: the spaceIndex
    — the space name and description, the bundles registry — so they
    reach a joiner, or a device catching up on a rename, before the rest
    of the space; then the definitions this device already knows of: the
    bundle roots the spaceIndex lists, claimed ones included (a bundle
    declares its type or collection on its root), and the type and
    collection objects that are local. Asked twice, as handling the
    spaceIndex adds to the answer. A device that holds the space pushes
    its trees to a peer that lacks them, definitions first;
  - the other missing trees, fetched into storage several at a time and
    not materialized — a fetch is a round trip to the peer, and one at a
    time it is paced by latency alone. A tree's root carries its
    changeType in plain text, and the fetch reads it on the way in;
  - the fetched `type` and `collection` trees (`PullFirstTypes`),
    materialized one at a time;
  - the other fetched trees, materialized one at a time as well: a
    replay is a write transaction on the projection store, whose single
    writer serializes them, so a wider replay only queues on that lock
    (measured: the same wall time at one and at six workers);
  - the changed trees, loaded and pinged with a full-sync request (a
    tree fetched from the peer is in sync with it already and is not
    pinged);
  - the retries of trees parked by earlier failures.

  So within a pass no object the pass fetched replays ahead of a type
  or collection it fetched, and no such definition replays next to a
  tree that may look it up (any-store shows a collection to readers
  before the transaction creating it commits, and a reader that gets
  there first fails with a read error). What the job cannot see — a
  tree a peer's head update pulls on its own, a definition arriving in
  a later pass, a bundle root (an object that declares a type) the
  spaceIndex does not list yet — the apply gate covers: a gate lookup
  that fails parks the object's change, and it drains when the
  definition commits (`crdt.md` § Datasets).

  A round waits for the whole queue, not only for the trees its own
  diff named: a tree fetched into storage is one the diff no longer
  names, and a round that returned before it replayed would report the
  space synced too early. The job stops before the space's store
  closes (shutdown, offload); what it still holds stays counted for the
  close-time watermark gate.

  The tech space and a space under selective sync sync within the round
  instead, one tree at a time in the same group order, so a caller that
  reads the space right after its round reads what the round found.
- **Request budget.** A peer caps the tree requests one client holds
  open on it, across all the client's spaces, and refuses the excess;
  it also refuses a second request for a tree it is already serving
  that client. The jobs of every space share one budget per peer for
  their fetches, narrowed by a refusal and widened again by answered
  requests, and a fetch the peer turns away as busy is asked again
  after a short wait, a few times, before it is parked. One slot beyond
  the width is reserved for the trees a space names first, so a small
  space's spaceIndex is fetched while a large space's fetch stage holds
  the budget.
- **Replication key.** One per account, read from the tech space id. The
  tech space is derived from the account key, so the key is known before
  any space loads, including on a new device.
- **Sync status.** Per-space, per-object and peer state: see
  `sync-status.md`.
- **Background lifecycle (`SDK.SetDeviceState`).** When the host reports
  `DeviceBackground`, the SDK waits a 3 s grace window (or acts at once
  when `socketsLost` is set) before pausing local mDNS discovery and the
  global P2P connector and closing the iroh endpoint. Once background
  pause is active and no sync-node stream is open, each space parks its
  node-subscription retries instead of retrying every 2 s, and periodic
  head-sync and `KeepAlive` resolve sync nodes only from already-live
  pooled connections without dialing. With a live sync-node stream open
  in the background, subscriptions and periodic head-sync continue as
  normal (healing partial node drops on other spaces); explicit tree or
  space fetches and outbound writes (`BroadcastMessage`) always dial
  sync nodes on demand. If background pause activates with no sync-node
  stream open and no reconnect pass ran on entry (for example, a process
  launched in the background by a push), one bounded reconnect pass
  runs. Opening a sync-node stream or returning to `DeviceForeground`
  wakes all parked loops at once, without waiting for iroh to reopen.

### Files

See `files.md`.

### Storage topology

`Config.Storage.Topology`: `StorageShared` (default, one `sdk.db` for
all spaces) or `StoragePerSpace` (isolates writers, cheap deletion, no
cross-space transactions).

### Tech Space Integration

- Create, join and derive write the space's row in the tech-space index.
- Delete updates the row and offloads (see Space Lifecycle).
- All index writes go through SDK methods.

### Space type strings

- The on-wire `header.SpaceType` is gated by the any-sync coordinator
  (`spacestatus/changeverifier.go`). Accepted: the `any` product's
  `any.space`, `any.organization`, `any.organization.space`,
  `any.techspace`, `any.onetoone` (all require `fileprotoVersion=2` in
  the header) and anytype's `anytype.space`,
  `anytype.techspace`, `anytype.chatspace`, `anytype.onetoone`. Anything
  else fails periodic headsync with `unknown space type: <value>`, and
  because the type is content-addressed into the immutable header, a
  rejected value breaks the space permanently.
- The SDK mints only `any.*`, all with fileproto v2:
  - `any.space` (`space.SpaceTypeAny`): `Create`, also for an empty
    `CreateRequest.SpaceType`, and `Derive`;
  - `any.organization` (`space.SpaceTypeOrganization`): `Create` with
    that `CreateRequest.SpaceType`. An organization has child spaces;
  - `any.organization.space` (`space.SpaceTypeOrganizationSpace`):
    `CreateChild` only. `Create` refuses it with `ErrBadSpaceType`;
  - `any.techspace`: the tech space;
  - `any.onetoone` (`space.SpaceTypeOneToOne`): 1-1 spaces.

  `anytype.*` spaces belong to anytype-heart clients; the SDK can join
  or track them but never creates them.
- A header's type and its parent agree: a space of type
  `any.organization.space` names its organization, and no other type
  names a parent (docs/child-spaces.md).
- Read `SpaceInfo.Type` to tell an organization or one of its spaces:
  `SpaceInfo.SpaceType` is the header type only on a created space, and
  on a derived space a free-text tag the application chooses.
- The 1-1 type feeds the symmetric derived 1-1 id, so an any↔anytype 1-1
  is structurally impossible.
- What an account uses a space for is not a space type. It is
  `AnySpaceType`, a value on the account's own tech-space row
  (`tech-space.md` § Space Index): given at `Create` or `CreateChild`,
  or once by `Spaces().SetAnySpaceType`, synced across the account's
  devices, absent from the header and from the space.
- Rows registered before the header is readable (join, track, invite
  pending) carry an empty `type`, filled once from the header on first
  load.

## Open questions

- **Metadata before membership.** An invite token carries only the space
  id and key, so a request-to-join joiner sees no name or icon until the
  space loads. (Direct-add inbox invites carry an unauthenticated name
  hint; see direct-add-invites.md.)
