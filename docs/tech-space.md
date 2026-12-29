# Tech Space

A derived space, deterministic from the account key, that stores
account-level data. One per account. It never appears in the space
list; callers reach it through dedicated methods, or as a restricted
`Space` handle via `Spaces().Get(SDK.TechSpaceId())`.

## Key Decisions

- **Derived.** Created on first login if absent on the device;
  deterministic id, always re-derivable.
- **Owner-only ACL.** The network refuses new ACL changes, so the tech
  space can never be shared.
- **Same CRDT, same Store.** It runs the regular `spaceobjects.Store`
  path: type registry, `<techSpaceId>_objects` collection, built-in
  handlers, runtime dataset catalog, schema gate. Its own datasets
  (`spaces`, `profile`, `inboxCursor`, `identities`, `devices`,
  `account_values`, `crdtVersion`) are type-less system built-ins
  (`techspace.SystemDatasets()`), ungated like `payloads` / `bundles`.
  The index object and the account-values carriers have no `objects`
  row. History indexing is off; there is no tech-space history surface.
- **any-store first.** All data lives in any-store; the SDK reads the DB
  and listens to its event flow, not in-memory state.
- **Loads first, stays loaded.** The tech space opens before regular
  spaces (the space list comes from it). Like every loaded space it
  stays resident for the SDK's lifetime; sync is continuous.
- **SpaceType** is always `any.techspace` (`techspace.TechSpaceType`)
  with `fileprotoVersion=2`, for every account and derivation index. It
  differs from anytype-heart's `anytype.techspace`, so an SDK account
  never shares a tech space with a heart client. The header feeds the
  derived id (pinned by `TestDeriveCfg_Stable`): changing it orphans
  every account's tech space. The coordinator's allow-list rejects
  any-sync's default `any-sync.space`. See
  `space.md § Space type strings`.

### Restricted handle

`Spaces().Get(SDK.TechSpaceId())` returns a `Space` backed by the tech
Store. It never appears in `List` / `Subscribe`; `Delete` and `Track`
refuse it with `ErrIsTechSpace`.

Supported:

- Reads: `Query`, `QueryObjects`, `QueryDataset`, `Aggregate`,
  `AggregateDataset`, `Datasets`,
  `Objects().Get`, `Types()` / `Collections()` reads. `Query` on the
  index object's `identities` dataset returns `ErrUnsupported` (rows
  carry the profile-decryption `symKey`); use `SDK.Identities()`.
- `Bundles()`: a request must declare a type or collection (`Parts`,
  `Properties` or `XKey`); roots are minted by `Ensure` (derived or
  SDK-created); `ResolveLoser` and `Uninstall`. No `NewRoot`,
  `RootType`, `RootCollections`, `RootProperties`.
- Dataset declarations on bundle roots only: `Types().AddDataset`,
  `AddDatasetField`, `RemoveDataset*`, `PatchDataset` refuse any other
  `typeId`.
- Generic record writes (`Modify`, `ModifyMany`, `Delete`, `Upsert`) to
  datasets a bundle root declared. Type-system built-ins (`objects`,
  `properties`, `shortIds`, `datasets`) and the system datasets are
  readable but refuse generic writes.
- `Objects().Delete` on bundle roots only (derived roots refuse). The
  uninstall is `Bundles().Uninstall`: a winner deleted on its own
  leaves its losers claimed (`bundles.md` § Known edges).
- `Info()` (synthetic: owner-only, derived, `any.techspace`),
  `SyncStatus`, `Debug`, `SyncHeads`, `TreeHeads`, `WaitIndexSynced`
  (same as `WaitListSynced`), `IndexSeeded` (always true: `Open` derives
  the tech index object), `SeedIndex` (does nothing).

Everything else returns `space.ErrUnsupported`: `Objects().Create` /
`Derive`, `Types().Create` / `Delete`, `Collections().Create` /
`Delete` / `Patch`, property definitions outside bundle roots,
`Properties()`, `Members()`, `ACL()`, `Files()`, `History()`,
`ReadState()`, `PubSub()`, `Changes()`, `SetMetadata`. `Subscribe`-style
methods with no error return (`Members`, `Files`, `ReadState`,
`Changes`) are no-ops. See `bundles.md § Tech-space bundles`.

Compatibility: a device on a build without the Store-backed tech space
cannot apply a `bundles` change on the tech index object; its index
replay stops there and its space list freezes until it upgrades. Install
the first tech bundle only once every device of the account runs a
supporting build.

## What Tech Space Stores

### Space Index

The `spaces` dataset on the tech index object: one row per space the
account knows. Written only through SDK methods. `Spaces().List` reads
it; `Spaces().Subscribe` is a live subscription on it, and every deleted
shape (tombstone, offload markers, ended join) surfaces as `Removed`.

| Field | Scope | Meaning |
| --- | --- | --- |
| `id` | synced | Space id |
| `type` | synced | On-wire header type: `any.space`, `any.organization`, `any.organization.space`, `any.onetoone`, or an `anytype.*` type on a joined or tracked row. Set once; empty until the header is readable (join/track rows), then filled from the loaded header |
| `name`, `description`, `icon` | synced | Display metadata, mirrored from the space's `spaceIndex` object |
| `spaceType` | synced | App-level tag mirrored from `spaceIndex.spaceType`; not pinned |
| `localStatus` | local | Per-device lifecycle, below |
| `remoteStatus` | synced | Account-wide lifecycle, below |
| `aclHeadId` | local | Join-request head credential, below |
| `createdAt` | derived | Added-to-account time, below |
| `push` | local | Push-notification keys, below |
| `ownRole` | local | This account's ACL permission, below |
| `owner` | local | Account identity of the ACL's owner, below |
| `guestKey` | synced | Guest identity private key on a guest-mode row; presence marks guest mode |
| `issuedInviteKeys` | synced | Invite private keys this account issued, below |
| `derived` | synced | Row written by this account's `Derive`, below |
| `parentSpaceId` | synced | Parent of a child space, from the space header. Set once: written with the row by the creating device, filled with `type` on a joined row's first load. A row whose `type` is `any.organization.space` and that names no parent, as a device whose SDK reads no parent from a header leaves it, takes the parent at the first `Get` of the space; until then `List` and `Subscribe` show the child with no parent (docs/child-spaces.md) |
| `refusal` | synced | What the coordinator last refused for the space: the check a child space failed when it was not signed, or `has_children` on a deleted space whose deletion waits for its children; `none` or absent otherwise (docs/child-spaces.md) |
| `oneToOnePeer` | synced | The other identity on a 1-1 row (needed to materialize storage; a spaceId doesn't encode it invertibly) |
| `oneToOneInviteState` | local | `toSend` while this device owes the peer a 1-1 inbox notification |
| `inviteNotifyPending` | local | Identities this device still owes a direct-add inbox notification after `AddAccounts` |
| `settings` | synced | Client-owned free-form object, written per key via `SetSettings`, so edits to different keys merge. Its key `anySpaceType` is the SDK's, below |

**`localStatus`** — `active` (or absent), `oneToOnePending` (incoming 1-1
prompt), `inviteLoading` / `guestLoading`, `guestRevoked`. Local because
a space offloaded on one device must stay loaded on another. Legacy join
markers (`joining`, and `deleted` over a synced `active`) are still read
as a pending / ended join, never written.

**`remoteStatus`** — `active`; the tombstone `deleted`, which yields only
to a re-join; the non-terminal offload markers `oneToOneDeleted` /
`guestDeleted`; the direct-add pair `invitePending` / `inviteDeclined`
(docs/direct-add-invites.md); the request-to-join pair `joining` / `joinEnded`
(`space.md § Join lifecycle`). Pending states are synced so every
device classifies a row the same way: none materializes a space the
account is not a member of, and a verdict observed on one device
converges the others.

**`anySpaceType`** — what the account uses the space for, such as the
space of one app (`SpaceInfo.AnySpaceType`). It is the key
`anySpaceType` of the row's `settings` object and nothing in the space,
so no other member sees it, and every device of the account reads it
with the space list, before the space loads. Every SDK since v0.1.8
keeps the keys of `settings`, so a device whose SDK does not know this
one stores it, lists it among the settings, and reads it as
`AnySpaceType` once it updates. A value that is not a string reads as
none.
`Create` and `CreateChild` write it with the row
(`CreateRequest.AnySpaceType`, `CreateChildRequest.AnySpaceType`);
`Spaces().SetAnySpaceType` writes it on a row that has none and refuses
another value (`ErrAnySpaceTypeSet`) and a deleted row. The refusal
reads this device's row and the handler pins nothing, so a writer that
does not see another's value succeeds and the later change in the tree
stands. `SetSettings` refuses the key (`ErrSettingsBadKey`) and
`SpaceInfo.Settings` leaves it out; a raw query of the `spaces` dataset
shows it under `settings`. An SDK that does not know the key accepts a
settings patch that names it.

**`parentSpaceId`, `refusal`** — the fields of child spaces
(docs/child-spaces.md). A schema that declares neither drops them on
apply and keeps the rest of the row: a device that applied the change
under an SDK without the fields holds a row without them, also after it
upgrades, until its tech index is next rebuilt from its changes
(`versioning.md`). So every device of an account runs an SDK that
declares them before the account uses organizations.
docs/child-spaces.md § The two types says how these rows reach a
device on such an SDK.

**`aclHeadId`** — an ACL head at or after the account's current join
request. The any-sync ACL waiter reports a decline only when the request
is gone and this head exists on the chain. A device that learned of the
join from the synced row resolves a head from the chain before starting a
waiter. Every device clears it when the row leaves joining: a head kept
across requests would decline the next request on a lagging replica.

**`createdAt`** — a `datetime` instant stamped by
`SpaceIndexHandler.BeforeCreate` from the creating change's timestamp
(Create for the author, Join for a joiner): per account, immutable, the
same on every device. 0 means unknown.

**`push`** — key material for decrypting push payloads while the SDK
process is down (mobile notification extensions). Mirrored from ACL
state by the per-space ACL mirror (`aclmirror_watcher.go`) at space load
and on every applied ACL record. Local because every device derives the
same values from the converged ACL. Encodings match anytype-heart's
space-view push keys:

- `spaceKey` — base64 (std) of the protobuf-marshalled ed25519 private
  key identifying the space on the push server (SLIP-10 `m/99999'/1'`
  off the ACL's first metadata key; fixed for the space's life). A
  derived space's ACL has no metadata key, so the SDK derives one per
  space, as any-sync does for a 1-1 space: an ed25519 key seeded by
  SLIP-21 `m/SLIP-0021/anysync-sdk/push/derived-space-metadata/<spaceId>`
  off the deriving account's key. Only that account's devices hold it.
- `encKey` — base64 (std) of the raw AES payload key (SLIP-21
  `m/SLIP-0021/anytype/space/key` off the current read key; rotates with
  it).
- `encKeyId` — hex(sha256(raw `encKey`)) = `pushapi.Message.KeyId`.
  Derived spaces of one account start with the same read key, so their
  `encKey` and `encKeyId` can coincide: a `keyId` alone does not name a
  space.

Clients read it from `SpaceInfo.PushKeys` and cache
`{encKeyId → encKey}` append-only in the OS keystore. Absent until the
mirror first runs, e.g. on a joiner with no read key yet.

**`ownRole`** — `owner` / `admin` / `writer` / `reader` / `guest` /
`none`, surfaced as `SpaceInfo.OwnRole` so a space list needs no
`Members().Me` per space. Mirrored by the same ACL mirror, independently
of `push` (a keyless reader still gets a role). Absent until the mirror
first runs (e.g. a space this device never loaded) and means "unknown
yet", not no access; `Members().Me` is authoritative. On a 1-1 the ACL
owner is the synthetic shared key, so participants read `writer`.

**`owner`** — the account identity of the space's ACL owner, written by
the same ACL mirror. `SpaceInfo.Author` of a space that is not loaded
reads it, so a space list loads no space; a loaded space answers from its
ACL. Absent until the mirror first runs and on a 1-1, whose `Author` is
`oneToOnePeer`.

**`issuedInviteKeys`** — per-kind subkeys `member` (written by
`ACL.CreateInvite`) and `guest` (`ACL.CreateGuestKey`). ACL invite
records carry only the public key; this custody lets every device of the
issuing account re-show or revoke the same token (`Members.Invites`
returns it; `CreateGuestKey`'s idempotent path reads it). Per-path merge
keeps kinds minted on different devices apart. Revoke paths clear it,
and read paths verify it against live ACL state, hiding custody that
went stale. Kept apart from `guestKey` so an issuer's row never reads as
guest mode.

**`derived`** — set-once bool stamped at row create by `Spaces().Derive`
(re-running Derive adds it to an unflagged row). It makes derived spaces
permanent (`space.ErrIsDerivedSpace`): `Service.Delete` refuses flagged
rows, the handler rejects `remoteStatus=deleted` on them from any writer,
and the deletion reconciler skips them. Absent on created, joined,
tracked and 1-1 rows; surfaced as `SpaceInfo.Derived`.

The row carries no seed. A device that holds the row and no storage
builds the storage locally in `Spaces().Get` once `DeriveId` or `Derive`
has computed that id in the running process. A host calls `DeriveId` for
each of its well-known seeds right after `Open`: a pull of the id that
started before that (the index follower's) is joined, not replaced.
Without the seed `Get` pulls the space from its nodes and waits while
none is reachable.

### Identities directory (`identities` dataset)

Account-global directory of every identity seen across spaces, 1-1s and
inbox invites; backs `sdk.Identities()`. One row per identity with mixed
scopes: `symKey` is synced (needed to decrypt that identity's
identityRepo profile); `name`, `description`, the avatar reference
(`iconCID`, `iconSpaceId`, `iconKey`) and the `spaceIds` sighting set
are device-local. See `identities.md`.

### Profile and inbox cursor

`profile` holds the account's own profile, mirrored to identityRepo
on boot and on every change of the row (`identities.md` § Avatars for
when an avatar in flight holds a push back): name, description, and
the avatar as `iconCID` (its content address), `iconFileId` (the
tech-space file row holding the bytes and the file key) and
`iconPublishedFileId` (the file whose reference a device of the
account already pushed). The avatar file is bound to the tech index
object and is the one files-v2 object the tech space carries. `inboxCursor` is the synced 1-1 inbox read position
(`one-to-one-spaces.md`).

### Devices registry (`devices` dataset)

One row per device of the account, keyed by libp2p peer id
(`SDK.PeerId()`). All fields synced: `name`, `os`, `version`, `apps`
(object keyed by app slug; presence = installed; slugs are an open set)
and `activeClaims` (per-slug `{seq, at, target?}`, the claims this
device made). Online status is not stored
here.

Reads go through the generic dataset surface
(`Spaces().Query(SpaceIndexObjectId(), "devices")`, `ListDevices`).
Writes go only through `SetDevice`, `ClaimActive` and `DeleteDevice`.
`SetDevice` and `ClaimActive` write only the local peer id's row;
`DeleteDevice` is the one write to another device's row. With no peer
id, `ClaimActive` claims for the local device and also marks the app
installed. Given a peer id, it requires that row in this replica's
registry (`ErrDeviceUnknown`) carrying the app
(`ErrDeviceAppNotInstalled`) and never writes `apps`; another device's
id becomes the claim's `target`. A device already known to be pruned
is refused without writing (`ErrDevicePruned`). Claims from one device
are serialized, so the device's own claim `seq` never goes backwards.

**Active-app election** is resolved by readers with one rule,
`space.ActiveDevice`: the claims of all live rows rank by highest `seq`,
then highest `at`, then largest claimer peer id. The winner is the
target (the claimer when `target` is absent) of the best claim whose
target is a live row with the app installed; the claimer needs no app,
so the rule reads the whole registry, never a list filtered by app.
A claim is writer-supplied `{seq: max+1, at: now}`, not a CRDT version
id (those are peer-local and not comparable across devices). There is
no un-claim: the winner changes when a better claim appears, or when a
claim starts or stops qualifying — its claimer or target is deleted,
or its target uninstalls or reinstalls the app.

A device holds one claim per app, so handing an app away replaces the
device's own claim. Two consequences, both repaired by claiming again:
deleting the device that made the winning hand-off moves the app back
to the best remaining claim, and when a hand-off's target stops
qualifying, the fallback skips the device that handed it away.

- `DeleteDevice` tombstones are sticky, so a pruned peer id can never
  re-register. Deleting the local device's own row is refused
  (`ErrDeviceSelfDelete`); a pruned device's later `SetDevice` /
  `ClaimActive` returns `ErrDevicePruned`.
- Claims decode strictly (integer `seq >= 1`, at most 2^53; there new
  claims stop raising `seq` and tie on it, so `at`, then the claimer
  peer id, decides, and a stored claim stamped later than now keeps
  winning; a `target`,
  when present, a non-empty string); a malformed claim reads as absent
  on every architecture.
- Known limit: `seq` comes from the claiming replica's view, so a claim
  made on a stale device can lose to an older unseen claim once heads
  converge. Re-claim after sync.

### CRDT version mark (`crdtVersion` dataset)

One record, `crdtVersion`, with one synced field `version`: the newest
CRDT data-model version (`space.CRDTVersion`) any SDK has written this
account with. Monotonic by handler rule. `Open` stamps it when absent or
lower; a higher stored value refuses `Open` with
`space.ErrCRDTVersionNewer`, and one arriving through sync at runtime
makes every synced write read-only (`SDK.CRDTVersion()`). Readable via
`Query(SpaceIndexObjectId(), "crdtVersion")`; no write surface. Contract:
`versioning.md`.

### Read state (key-value store)

Each tracked object's read frontier is published to the tech space's
key-value store under `read/<spaceId>/<objectId>`, one row per device,
and merged into the other devices' read-state engines. The owner-only ACL
keeps read positions invisible to other members. See
`read-tracking.md`.

### Grant hint (key-value store)

Each device publishes its sync receipt to the tech space's key-value store
under `grants/receipt`, one row per device: the digest of the receipt's
rights and the coordinator time it was signed at, rewritten with every new
receipt. Grant ends stay out of the digest: the coordinator caps them at
the receipt's own end, so they change with every renewal.

A device whose rights differ from a sibling's row, and whose receipt is not
signed a minute after that row's, asks the coordinator for a receipt, at
most every 10 s while that holds. The pause doubles, up to 15 min, while the
asks bring no new receipt, as when the coordinator is out of reach. So a
grant one device gets reaches the account's other devices in about one row
delivery plus one fetch, not at their next scheduled fetch (6 h for an empty
receipt). A device whose rights change asks once more a minute later: a
coordinator replica whose clock runs ahead can answer from a cache older
than a grant change and sign it after the fresh receipt.

A row goes to the sync nodes only from a device that may write to them;
the others share theirs with local and p2p peers. Headless SDKs keep the
tech space local-only and take no part. Model: `tla/GrantHint.tla`.

### Account-values carriers

For every space the account participates in, the tech space hosts one
derived carrier object (seed `builtin:accountValues/<spaceId>`, dataset
`account_values`). It transports account-scoped values (declared
`scope: account`): synced across this account's devices, invisible to
other space members.

- One carrier record per target `(objectId, dataset, recordId)`, key
  `<objectId>:<dataset>:<recordId>`; only objects rows are written.
  Record fields are the account-scoped paths verbatim
  (`{typeId}.{propId}`), so the record's own `_ver`, including entries
  retained by `$unset`, is the version source the per-space mirror
  replays into target rows.
- Lifecycle matches the target space: derived on first use (mirror start
  or first account write). Records of a deleted target object are
  tombstoned by whichever device sees the deletion first (idempotent).
- Space offload keeps the carrier of a space `Join` can revive and the
  account does not own; otherwise it drops the carrier tree, best-effort
  (`DropAccountValues`). Known limit: any-sync forbids deleting a derived
  tree, because delete and re-derive give the same id a fresh history
  (`scoped-properties.md` § Removal).
- Contract: `scoped-properties.md § "Account transport"`;
  mirror: `internal/spaceimpl/accountmirror.go`.

## Key Decisions (continued)

- **Write access.** The space index is written only through SDK methods.
  Clients store their own per-space data through `SetSettings`.
- **Deletion.** Deleted spaces stay in the index as tombstones
  (`remoteStatus=deleted`), never physically removed. `Join` revives the
  row of a space the account does not own (`space.md § Join lifecycle`).
- **Validation on open.** `Spaces().Get` refuses rows the account is not
  a member of (`ErrSpaceNotAccepted`) and deleted rows
  (`ErrSpaceDeleted`). A row that passes but whose space fails to load
  (local storage that does not open, or a failed pull from the nodes) is
  `ErrSpaceNotAvailable`, with the cause in the chain.

## any-sync reference

`SpaceService.DeriveSpace(ctx, SpaceDerivePayload)` derives the space
from the signing key and master key, so the same account always gets
the same tech space id.

- `any-sync/commonspace/spaceservice.go` — `DeriveSpace`, `DeriveId`
- `any-sync/commonspace/spacestorage/spacestorage.go` — `SpaceStorage`
- `any-sync/commonspace/spacestorage/statestorage/` — `StateStorage`
- `any-sync/commonspace/spacestorage/headstorage/` — `HeadStorage`

## Open questions

- **Account preferences.** Not built; no schema yet.
