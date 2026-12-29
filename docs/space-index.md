# Per-Space `spaceIndex` Object

Every space holds one derived object, `spaceIndex`, carrying the space's
display metadata. It replicates to every member through the regular DAG,
so all members see the same name, description and icon. The per-account
tech space ([tech-space.md](tech-space.md)) keeps a private copy of
these fields on its `spaces` row, mirrored from this object.

## Data model

| Aspect | Value |
|---|---|
| Object id | Derived from the fixed seed `builtin:spaceIndex` (encrypted derive). Same id on every member's device; `Space.SpaceIndexObjectId()` returns it, and `space.SpaceIndexObjectId(spaceId)` computes it without loading the space. |
| Type | Built-in type `spaceIndex` (`any.type = "spaceIndex"` on the object's row). |
| Metadata | Synced string properties under the `spaceIndex` namespace of the object's row in the per-space `objects` dataset: `name`, `description`, `icon` (CID), `spaceType`. |
| Other datasets | `bundles`, the installed-bundles registry ([bundles.md](bundles.md)); `identityKeys`, the one-to-one key exchange ([one-to-one-spaces.md](one-to-one-spaces.md) § Key exchange inside the space). |
| Sync status | Excluded from the space's pending-object count. |

`spaceType` is an app-level tag: the header type on a created space,
`DeriveRequest.SpaceType` (`any.space` when empty) on a derived one. It is
set by the initial write and `SetMetadata` does not expose it. The handler
does not pin it; the initial write wins in practice.

## API

```go
type SetMetadataRequest struct {
	Name        *string
	Description *string
	IconCID     *string
}

// Methods of space.Space.
SetMetadata(ctx context.Context, req SetMetadataRequest) error
SpaceIndexObjectId() string
WaitIndexSynced(ctx context.Context) error
IndexSeeded(ctx context.Context) bool
```

- `SetMetadata` writes the non-nil fields in one multi-field `$set`. A nil
  pointer leaves the field unchanged; a pointer to `""` clears it. At
  least one field is required.
- `SetMetadata` has no permission check of its own. Like every synced
  write, it fails with `space.ErrReadOnlySpace` when this device knows
  its account is a reader or a guest. Peers reject writes from members
  without write permission when they apply the change against the ACL.
- Reads go through `Space.Info` / `Service.List` (the tech-space mirror)
  or a `Query.Subscribe` on the object's `objects` row for live UI.
- `WaitIndexSynced` blocks until the local view is trustworthy: either the
  metadata row is already present locally (no network needed), or a
  head-sync call returns without error and the space reads converged.
  Either a comparison made in this round with a connected responsible
  peer left nothing to read, with no tree parked or syncing; or, when the
  account has a sync-write grant for the space, a responsible peer
  confirmed heads in this run, nothing is pending and a peer is connected.
  The second exit covers spaces with no metadata row, such as one-to-one
  spaces, which never seed one; an absent object after convergence is a
  valid answer. While the account has no sync-write grant and no direct
  peer is connected, every responsible node answering that it does not
  hold the space also ends the wait. The wait repeats rounds until `ctx`
  ends or the space is closed, so an offline device with no local index
  keeps waiting.
- `IndexSeeded` is the first exit as a probe: it reports whether the
  metadata row is in this device's storage and runs no sync round. True
  does not prove that the creator's index is here: an owner's device also
  seeds a space whose sync peers hold no index (§ Seeding).

The tech-space handle answers these methods differently
([tech-space.md](tech-space.md) § Restricted handle).

## Seeding

**At create.** `Service.Create` and `Service.CreateChild` derive the
object and write its type and all four fields, empty strings included, in
one change. Writing blanks keeps the namespace present, so "seeded with
blanks" is distinguishable from "never seeded".

**On load (lazy seed).** Covers owned spaces that have no metadata yet:
derived spaces, and spaces whose owner crashed between creating the
space and writing the seed. It runs in the
background after each `Get` or `Derive` of the space, not on the boot
load, and only on an owner's device:

1. If the namespace is present locally, stop.
2. Run a head-sync round; if it fails, stop. Then ask the space's sync
   nodes and direct peers what they list for the index object. Go on
   only if no peer lists changes this device lacks, every peer reached
   answered, and a majority of the nodes did. Two exceptions:
   - With no node in reach, the answer of a direct peer is enough.
   - A direct peer may fail to answer when a majority of the nodes holds
     the space and takes this account's writes.

   A node may answer that it does not hold the space. From a direct peer
   that is a failure: it may store the space unloaded. Without proof
   repeat this step up to four times over about 4 seconds, then stop; the
   next `Get` or `Derive` starts over.
3. If the namespace arrived, or a stored change of the index is not
   applied, stop.
4. Seed from this device's tech-space row (`spaceType` falls back to the
   header type on rows without one).

Step 2 is required. Another device of the same account may already have
renamed the space or installed bundles. Seeding from this device's stale
row would produce a newer version on the same derived object and revert
the name on every device, and `IndexSeeded` would answer true over an
empty registry. An error-free `SyncHeads` is not enough: it returns nil
also when a comparison or the fetch of the index failed.

One seed runs per loaded space at a time; a `Get` during it makes it run
once more.

Non-owners never seed; they wait for the owner's write to sync. A
one-to-one space has no owner among its participants, so it is never
seeded.

## Mirror to the tech space

A per-space watcher subscribes to the object's `objects` row. On start
and after each apply (local or remote, coalesced), it reads the four
fields and calls `Indexer.OnSpaceMetadataUpdated`, which overwrites them
on the tech-space row. The mirror is one-way. It writes nothing while the
metadata is absent (a joiner before the owner's seed arrives), when the
space has no tech-space row, or when the values already match, so the
initial seed does not produce a second tech-space change.

The watcher is best-effort: if its subscription overflows, it exits, and
the next load of the space starts a new one.
