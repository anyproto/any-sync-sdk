# Scoped properties

Scope is a fixed attribute of a **declaration** (a property definition or
a dataset schema field), never of a value. One taxonomy, `schema.Scope`,
covers both:

| scope | write route | version domain | syncs to |
|---|---|---|---|
| `synced` | the object's own DAG change | object tree orderId | everyone with space access |
| `derived` | handler only (`Sink.Derive`) | the triggering change's | computed convergently |
| `account` | carrier record in the tech space → per-device mirror | tech tree orderId | the same account's devices |
| `local` | `Object.LocalSet`, no DAG | locally minted lexid | this device only |

- A property declares `scope` at creation; the default is `synced`. Scope
  is pinned first-write-wins like `kind` (a schema-bearing field):
  changing it means defining a new property with a new propId. `derived`
  is reserved for the built-ins: `id`, `author`, `spaceId`, `createdAt`,
  `modifiedAt`, `modifiedBy` at the row root, and `any.collections`.
  `any.collections` is computed when the record is finalized, not through
  `Sink.Derive`, and carries no `_ver` entry.
- A dataset schema field may declare any of the four scopes; in a runtime
  definition only a stamped field is `derived` (docs/user-datasets.md).
- A value lives at its normal path (`{ownerId}.{propId}` on the objects
  row, or the dataset field) and is written from exactly one route.
  There is no priority merge or fallback stack: a shared and a personal
  "favorite" are two properties, and clients compose them.

## Why one `_ver` tree stays safe

A path is only written from its declared scope's version domain, so
versions from different domains don't gate against each other inside a
record's single `_ver` tree. The tech-space `spaces` dataset relies on
the same property: synced fields and the local `localStatus` share one
`_ver` map.

The exception is an inbound synced `$unset` of an account or local
property, or of its whole `{ownerId}` namespace: it applies, so that
devices converge whichever of the op and the definition arrives first.
The local write pre-flight refuses to produce one.

Consequences:

- Record shape, query reads, the `_ver.id` creation marker, sorting and
  paging are scope-agnostic.
- A subscription event produced by a change carries that change's one
  versionId, in the domain of its route. Clients compare versions per
  path through the record's `_ver`, for every scope alike.
- `ModifyResult.VersionId` is meaningful because a write call is
  single-scope.

## Enforcement

Scope resolves by `(ownerId, propId)` in the type registry for properties
and by the dataset schema for dataset fields.

- **Writer side, strict.** `Properties().Set` resolves every patch key's
  scope, routes by it, and validates kind and scope before writing. The
  local and account routes skip the `BeforeCreate` / `BeforeModify`
  hooks, so writer-side validation (`validateRoutedPatch`) is their
  guard; both are SDK-internal routes, not inbound network surface. A
  synced write with a wrong-scope op is rejected whole before it enters
  the DAG.
- **Apply side, per-op drop.** `SystemPropertiesHandler.BeforeCreate` /
  `BeforeModify` drop an inbound DAG op whose property is declared
  `account`, `local` or `derived` (reason `scope_mismatch`, same surface
  as a kind mismatch), except the `$unset` above; a `derived` property
  refuses `$unset` too. For declared dataset fields the controller drops
  any op whose route doesn't match the field's scope
  (`fieldScopeRules.classifyWrite`). A multi-field op sheds only the
  offending keys. The DataVersion gate parks a change that names a
  definition this device lacks; a synced write of a runtime property
  value names the property's definition (types-properties.md).
- **Mirror side.** The mirror resolves scope before applying. A value
  under an unknown propId is skipped, not dropped: the carrier keeps it
  and the next re-mirror retries once the definition syncs.
- **Concurrent creates.** A user-defined propId is
  `base58(xxh3-64(changeId))`, so they mint different ids. A
  bundle-declared propId derives from the bundle root and the `x-key`, so
  two devices can create the same one: the second create applies as a
  modify and its pinned keys, `scope` included, are dropped.

## Write API

```go
Set(ctx context.Context, objectId, ownerId string, patch map[string]any) (ModifyResult, error)
```

- Routes by each key's declared scope; a nil value unsets the key. Keys
  with a value that don't resolve fall through to the chosen route's
  strict validation, which produces the precise rejection
  (`unknown_property`, `type_unknown`, `type_not_implemented`). On the
  synced route, unsetting an unresolved key is accepted; the account and
  local routes refuse it with `unknown_property`. When no key
  resolves, the route is synced. Derived keys have no route and are
  refused.
- **One scope per call.** A patch spanning scopes is rejected with the
  per-scope key split. Routes commit in different version domains with
  no cross-route rollback.
- Local-scope writes return the locally minted lexid as `VersionId`;
  account-scope writes return the carrier tree's version. Both need the
  object's row to exist on this device.
- `Get(ctx, objectId)` returns the row verbatim. `SetType`,
  `AttachCollection` and `DetachCollection` are synced-only.

Dataset records: `ModifyBatch.Scope = ScopeLocal` routes a batch through
`Object.LocalSet`. Records must already exist: explicit ids, no `Upsert`,
no deletes. `IfUnchangedSince` is refused, and so is the `objects`
dataset (local property values go through `Properties().Set`). `TraceIds`
are echoed on `ModifyResult` and the subscription event but not stored.
Wrong-scope ops surface as `ModifyResult.Rejections`; absent records as
`ErrStrictSkipAbsent` rejections. `ModifyMany` and `Delete` are
synced-only. `Modify` rejects `ScopeAccount` and `ScopeDerived`.

## Account transport

- The tech space hosts one **carrier object** per target space: derived
  from seed `builtin:accountValues/<spaceId>`, dataset `account_values`
  (`internal/accountvalues`). Every device of the account derives the
  same object id. One carrier per space keeps each DAG to one space's
  values. It is derived when the space's mirror starts or on the first
  account write.
- One carrier record per target `(objectId, dataset, recordId)`, keyed
  `objectId:dataset:recordId` (a colon never appears in CIDs). The
  objects row is `<objId>:objects:<objId>`. Record fields are the
  account-scoped paths verbatim; the record's `_ver` (tech domain),
  including entries retained by `$unset`, is the version source.
- **Injected applies** (`RouteInjected`, `Object.InjectedSet`): no DAG
  and no create or modify hook, like a local write, but the versionId is
  the carrier's instead of locally minted. Events and applySeq flow
  through the normal apply path. The controller admits the injected route
  only on declared account fields and undeclared heads of
  `DynamicScopeByKey` datasets. Injected applies always use the object's
  cached controller (`store.Get`); a second controller would persist its
  stale in-memory AddSeq watermark and regress the restore cursor.
- **`accountvalues.Diff(arena, carrier, target, resolve)`** is pure and
  returns `[]Batch`. Value present → `$set`; absent, but versioned in the
  carrier's `_ver` and still held by the target → `$unset`; unknown propId
  or a scope other than `account` → skip; target version at or above the
  carrier's → no-op. Ops are grouped by each path's carrier version, one
  `InjectedSet` per version in ascending order, so no batch claims a
  version it doesn't carry.
- **Mirror** (`internal/spaceimpl/accountmirror.go`), one per loaded
  space. Its triggers are idempotent:
  - space load: full re-mirror of every carrier record;
  - carrier events: coalesced into full reconciles;
  - target row created: replay that object's carrier record;
  - target row deleted: tombstone that object's carrier records;
  - periodic tick (`mirrorTickInterval`, 30 s): retries skipped
    unknown-definition values and keeps the carrier resident between
    head-sync rounds.
- **The carrier is the replay log.** A carrier value for an object not
  present locally waits in the carrier until the row appears. A local
  `Set` with account scope on an object this device doesn't hold is a
  caller error.
- **Read-your-writes.** `Set` writes the carrier, then runs the mirror's
  reconcile for that object inline; the mirror's later apply of the same
  change gates to a no-op.
- **Coverage.** The mirror handles objects rows only. Dataset fields may
  declare `account` and are enforced, but have no transport:
  `ModifyBatch.Scope = ScopeAccount` is rejected.

## Removal

Every removal has a defined owner; nothing treats "unknown" as "delete",
which would race the schema-sync window.

- **Unset a value.** Synced: a CRDT `$unset`. Account: a carrier
  `$unset` whose retained `_ver` entry lets the re-mirror propagate it to
  devices that were offline. Local: a row unset.
- **Object deleted.** The purge removes the object's row, and the mirror
  tombstones the object's carrier records. A reconcile that finds no row
  asks any-sync's head storage whether the tree is deleted
  (`Store.TreeDeleted`), which tells a deleted object from one that
  hasn't synced yet. Any device may issue the same deletes; CRDT deletes
  are idempotent and tombstones sticky, so this converges. A racing
  account write loses to the carrier tombstone, and a deleted object
  refuses injected applies, so nothing resurrects.
- **Space left or deleted.** The offload keeps the carrier of a space
  `Join` can revive and the account does not own. For any other space it
  deletes this device's copy of the carrier tree (`DropAccountValues`,
  best-effort). Known limit: the carrier is a derived tree, and any-sync
  forbids deleting one, because delete and re-derive give the same id a
  fresh history. A dropped carrier reads as unset once the space is
  added again, until a restart or the next change to it: the head diff
  still lists the old heads, so a diff round does not fetch it. The
  deletion reconciler also drops it when it offloads a space the
  coordinator reports gone, which nobody can join again.
- **Property definition removed.** Carrier values under the dead propId
  are orphans with the same read tolerance as synced orphans
  (docs/data-structure.md § Orphan values). The mirror does not GC them:
  it cannot tell "removed" from "not synced yet". Dead propIds cannot
  come back (the definition's tombstone is sticky), and object delete or
  dropping the carrier reclaims the values.

## Rebuilds and local values

A handler version bump rebuilds an object by wiping its materialized rows
and replaying the tree (`internal/spaceobjects/reindex.go`,
docs/versioning.md). Local-scope leaves never entered the DAG, so they are
captured into the `_reindex_local` collection before the wipe, in the same
WriteTx as the watermark rewind, and re-applied after the replay; an
interrupted rebuild resumes from there on the next load. A leaf whose
record is missing while the object has parked changes stays there until
they drain. Account values need no capture: the mirror replays the carrier
when the row re-materializes.

## applySeq

Account and local writes never enter the target space's DAG, so they
have no AddSeq. `Space.Changes()` is therefore keyed on `applySeq`, a
per-space, SDK-owned counter allocated on every apply that writes a
record, whatever its route (docs/change-index.md).

- AddSeq is the any-sync → any-store restore watermark (per-object
  `MaxAddSeq`). It answers "is any-store caught up with any-sync";
  applySeq answers "is the consumer caught up with any-store".
- An apply that stores nothing takes no seq, so a boot replay of
  already-applied changes keeps the feed quiet. A rebuild replays into
  wiped rows and mints fresh seqs for them, so rebuilt objects surface as
  changed and existing cursors stay valid.

## Consumer caveats

- Account and local properties in shared spaces mean "my value": queries
  filtering on them select per-account or per-device result sets.
- Agents and automations must not condition shared mutations on account
  or local values ("delete where my-review-status = rejected" deletes
  the shared object for everyone).
- A local search index covers what the local account sees, account and
  local values included; per-device index divergence is correct.
