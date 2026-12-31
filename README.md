# any-sync-sdk

A Go SDK on top of [any-sync](https://github.com/anyproto/any-sync), built around a CRDT data plane: Mongo-style record stores per object, per-field version gating, and an apply pipeline that converges across peers.

## Install

```
go get github.com/anyproto/any-sync-sdk
```

Requires Go 1.26+.

## Public packages

The root package and the subpackages below form the public API; internal implementation packages live under `internal/` and are not importable.

| Path | What it owns |
|---|---|
| `github.com/anyproto/any-sync-sdk` | `Open`, `Close`, the `SDK` handle (`Spaces`, `Account`, `Identities`, `Push`, `PubSub`, `P2PStatus`, `CRDTVersion`) |
| `.../auth` | `Provider` interface, the file-backed wallet (`FileProvider`), mnemonic and seed helpers |
| `.../config` | `Config`: storage layout, network YAML, sync and p2p tunables, registered types, collections and modules |
| `.../space` | the caller surface: `Service`, `Space`, `ObjectService`, `TypesAPI`, `CollectionsAPI`, `PropertiesAPI`, `Query`, `ModifyBatch`, `ACL`, `MembersAPI`, `SyncStatusAPI`, `HistoryAPI`, `Files`, … |
| `.../handler` | declarations for custom datasets, types, collections and modules |
| `.../p2p` | local-network discovery driver injection, power hint, p2p status types |
| `.../pairing` | relay-only iroh device pairing over CPace PAKE (`StartJoiner`, `StartHolder`) |

## Quick start

```go
import (
    anysyncsdk "github.com/anyproto/any-sync-sdk"
    "github.com/anyproto/any-sync-sdk/auth"
    "github.com/anyproto/any-sync-sdk/config"
    "github.com/anyproto/any-sync-sdk/space"
)

provider, _ := auth.NewFileProvider(auth.FileProviderConfig{
    Path: "/path/to/wallet.key",
})

cfg := config.Config{
    Storage: config.Storage{DataDir: "/var/data"},
    Network: config.Network{NodeConfYAML: nodeConfBytes},
}

sdk, err := anysyncsdk.Open(ctx, cfg, provider)
if err != nil { return err }
defer sdk.Close()

sp, _ := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "My Notes"})

typeId, _ := sp.Types().Create(ctx, space.TypeCreateParams{Name: "Movie"})
titleId, _ := sp.Types().AddProperty(ctx, typeId, space.PropertyDraft{
    Name: "Title", Kind: space.PropertyKindString,
})

objId, _ := sp.Objects().Create(ctx, space.CreateObjectOpts{
    Type: typeId,
    InitialProperties: map[string]map[string]any{
        typeId: {titleId: "Casablanca"},
    },
})

docs, _ := sp.QueryObjects().
    Filter(map[string]any{"any.type": typeId}).
    All(ctx)
```

[`examples/basic/main.go`](examples/basic/main.go) walks through more: property scopes, subscriptions, writes to a type-owned dataset.

## Storage layout

Two any-store databases under `Config.Storage.DataDir`:

```
<DataDir>/anysync/<spaceId>.db   any-sync per-space tree storage (any-store v1)
<DataDir>/sdk.db                 SDK CRDT collections (any-store v2, shared)
```

any-sync stays on any-store v1 internally; the SDK uses v2 through the `/v2` import path. Separate files keep the two versions from sharing schema or state.

`sdk.db` is kept in the latest on-disk format of the pinned any-store. `Open` replaces a file in an older format with a copy in the latest one before any-sync starts and before anything reads it, and returns only after that: the copy takes as long as the file is large and needs room for a second one. When the copy cannot be made or put in place (no room, a host collection whose index does not build again) the old file stays, `Open` goes on with it and the next `Open` tries again. A cancelled `Open` fails with the old file or the complete copy in place.

The move is one-way. An SDK built on an any-store that does not know the format refuses the file, releases before any-store v2.4.4 as a corrupt database: the file is intact, and removing it loses what lives only there. The host makes sure nothing else opens `sdk.db` while `Open` runs: no other process, and no second `Open` of the data dir in this one.

## Custom types and datasets

Built-in definitions: `any` (universal properties: `id`, `author`, `spaceId`, `createdAt`, `modifiedAt`, `modifiedBy`, `name`, `description`, …), `type` (the meta-type that defines other types) and `collection`.

Callers extend the catalog at `Open` by registering `handler.Type` entries. A type declares property definitions, datasets with their handlers, and parts:

```go
import "github.com/anyproto/any-sync-sdk/handler"

cfg.Types = []handler.Type{
    {
        Id:   "movie",
        Name: "Movie",
        Datasets: []handler.Dataset{{
            Name:        "scenes",
            DataVersion: "scenes-v1",
            Handler:     &sceneHandler{},
        }},
    },
}
```

`config.Config.Collections` registers collections and `config.Config.Modules` registers dataset modules (docs/user-datasets.md). Registered types appear in `Space.Types().List()` next to user-created types. The dataset names `objects`, `properties` and `shortIds` are reserved.

## Status

Implemented:
- CRDT apply (`$set`/`$unset`/`$inc`/`$incGated`/`$addToSet`/`$pull`, sticky tombstones, per-field `_ver` gating); per-op rejections surface as `ModifyResult.Rejections`; one batch can create, update and delete (`OpDelete`) and can be conditional on the dataset being unchanged since an `_applySeq` (`ModifyBatch.IfUnchangedSince`)
- Local writes and inbound sync replay through one apply path; cold restore, watermarked replay, parked changes drained once their schema arrives
- Derived fields stamped from the tree: `id`, `author`, `createdAt`, `spaceId` from the immutable header; `modifiedAt` / `modifiedBy` from the object's latest synced change on any dataset
- Types (one per object), collections, property definitions with scopes, runtime datasets and parts, bundles
- Writes: `Modify`, `ModifyMany`, `Delete`, `Upsert`
- Queries: per-object `Space.Query` and per-space `Space.QueryObjects` with `Filter`/`Sort`/`Limit`/`Offset`/`Projection` and terminals `Iter`/`All`/`One`/`Count`/`Snapshot`/`Subscribe`; aggregation pipelines (`Aggregate`, `AggregateObjects`)
- Live windowed subscriptions: `Query.Subscribe(ctx, opts)` returns `*QueryResult{Initial, Total, Sub}`. `Sub.Events()` carries `SubscriptionEvent{VersionId, Added, Updated, Removed}` with the full post-apply doc and projected `$set`/`$unset` ops per record. A window re-reads storage when rows leave it, so it stays equal to a fresh query of the same body. Overflow closes with `ErrSubscriptionOverflow`; a window the engine cannot keep equal to storage closes with `ErrSubscriptionDrifted`; resubscribe to recover
- Change index for consumer-side indexers: `Space.Changes()`
- Version history: `Space.History()` (`ListChanges`, `ViewAt`, `RecordAt`, `Diff`)
- Read tracking: `Space.ReadState()`
- Files: `Space.Files()` (`Attach`, `Open`, `Status`, `Pin`, `Offload`, …) and `Space.Payloads()`; file cache management on `SDK`
- Sync status: `Space.SyncStatus()` (`Space`, `Object`, `SubscribeObject`); `Service.Status` / `SubscribeStatus`
- Tech space (per-account derived index of all spaces); spaces stay resident and are eager-loaded on boot; `Service.Subscribe` for space-list events
- Space lifecycle: `Create` / `Join` / `JoinGuest` / `Derive` / `OneToOne` / `Get` / `List` / `Track` / `Evict` / `Delete`; direct-add and 1-1 accept/decline
- Organizations and child spaces: `Create` with `SpaceTypeOrganization` for a space that has children, `CreateChild` under it, `Children`, `RetryPush` for a child the coordinator refused (`SpaceInfo.Refusal`), and `ChildMembers` / `ChildRotationPending` / `RemoveChildMembers` / `ChangeChildOwner` / `DeleteChild` for the parent's Admins and Owner
- Collaboration: `ACL` (`CreateInvite` / `RevokeInvite` / `RevokeAllInvites` / `AcceptRequest` / `DeclineRequest` / `ChangePermissions` / `AddAccounts` / `RemoveAccounts` / `OwnershipChange` / `RequestSelfRemove` / `CancelJoinRequest` / `StopSharing` / `CreateGuestKey` / `RevokeGuestKey` / `RotationPending`); `Members` (`List` / `Get` / `Me` / `JoinRequests` / `Invites` / `Subscribe` / `Query`)
- Account: `Account.Metadata` / `UpdateMetadata`, persisted in the tech space and republished to identityRepo on boot; `Account.Limits` — the network's file-storage pool, shared-spaces limit and child-spaces limit, served from the device's last answer while offline; `Account.RequestDeletion` / `RevertDeletion` / `Deletion` — deletion of the account from the network, revertible while pending; `SDK.Identities()` directory; devices
- Push notifications (`SDK.Push()`) and pub/sub (`SDK.PubSub()`, `Space.PubSub()`)
- Direct sync with LAN peers (mDNS) and global peers (iroh, account-level discovery)
- CRDT version mark: an SDK refuses an account written by a newer data model

## Specs

See [`docs/`](docs/):

- `common-context.md`: the layer model and design principles
- `auth-module.md`: wallet / provider contract
- `tech-space.md`: derived per-account index
- `space.md`: space lifecycle, ACL surface, sync
- `object.md`: object lifecycle
- `crdt.md`, `crdt-spec.md`: apply algorithm and invariants
- `data-structure.md`: record shape, types, collections, properties
- `files.md`: files and payloads
- `versioning.md`: handler versions, re-indexing, the CRDT version mark
- `sync-status.md`: per-space and per-object sync status
- `change-index.md`: change feed for consumer-side indexers
- `one-to-one-spaces.md`: derived 1-1 spaces and inbox discovery
- `identities.md`: account-global identity directory
- `direct-add-invites.md`: adding accounts to a space by identity
- `nested-spaces.md`: parent and child spaces, the legalOwner (V1 design)
- `child-spaces.md`: organizations and their child spaces: the two types, creation, refusal, governance
- `user-datasets.md`: parts, modules, runtime dataset schemas, batch upsert
- `global-p2p.md`: internet-wide device-to-device sync
- `account-discovery.md`: finding the account's own devices
- `pairing.md`: relay-only device pairing protocol and session API
- `bundles.md`: per-space registry of installed bundles
- `read-tracking.md`: read/unread state
- `scoped-properties.md`: property and field scopes
- `space-index.md`: the per-space `spaceIndex` object
- `types-properties.md`: schema versioning, DataVersion gating, parked changes
- `version-history.md`: version history

## Compatibility note

The on-the-wire `header.SpaceType` is constrained to the any-sync-coordinator's allow-list: the `any` product's `any.space` / `any.organization` / `any.organization.space` / `any.techspace` / `any.onetoone` (fileproto v2 required) plus anytype's `anytype.space`, `anytype.techspace`, `anytype.chatspace`, `anytype.onetoone`. The SDK mints only the `any.*` family; it can join `anytype.*` spaces but never creates them. See `docs/space.md § Space type strings`.


## License

Released under the [MIT License](LICENSE.md).
