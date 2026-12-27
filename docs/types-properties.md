# Types & Properties

How type and collection schemas are versioned, and how data changes are
gated on the schema state their writer had. The object model (one type per
object, collections, the `objects` row) is in
[data-structure.md](data-structure.md); runtime datasets are in
[user-datasets.md](user-datasets.md).

## Model

- Every object has one type (`any.type`) and its direct collections
  (`any.directCollections`); the derived `any.collections` adds their
  ancestors along `collection.parentId`. A local write may not take an
  object past 64 direct collections, and only the first 64 count toward
  `any.collections`.
- A type or collection is an object whose `properties` dataset holds one
  record per property, keyed by propId: `kind`, optional `scope`, `items`
  and `properties`, display fields (`name`, `description`, …), and the
  opaque `x-format` descriptor. Types and collections registered through
  `config.Config` declare their properties in Go instead and have no
  shortIds.
- Property values live on the object's row in the per-space `objects`
  collection at `{ownerId}.{propId}`; built-in owners use short ids (`any`).
  A type's namespaced datasets are named `<typeId>_<key>`.
- Two definitions with the same `name` are distinct properties with
  distinct propIds. Values under one path converge per field like any CRDT
  write.
- There is no type inheritance.

## Change-level `DataVersion`

A CRDT `Change` carries an optional `DataVersion` string (`v` on the wire,
omitted when empty) naming the runtime definitions its writer relied on. Wire
format evolution uses `FormatVersion` (`fv`) and `ProtoVersion` (`p`)
instead ([versioning.md](versioning.md)). `LocalWrite` strips any value that
is not made of pairs, except on a dataset registered with
`PreserveDataVersion` (the tech space's `crdtVersion`).

Each definition is named by a `typeId:shortId` pair; pairs are separated
by `;` (`internal/types/dataversion.go`). The id may be a type or a
collection, and an owner appears in one pair per shortId named. The pairs
are sorted and deduplicated, so one set of pairs has one encoding. An owner
with no shortId yet contributes no pair.

`Store.DataVersionForChange` (`internal/spaceobjects/store.go`) resolves
the pairs from the change itself, at every synced write site:

| Change | `DataVersion` |
|---|---|
| `Objects().Create` bootstrap row | per owner the create names (type, collections, `InitialProperties` owners): its latest shortId and the creating shortId of each property written |
| Bundle root install that seeds `RootProperties` | per seeded owner: its latest shortId and the creating shortId of each seeded property |
| `Properties().Set` (synced route), `Modify` and `ModifyMany` on `objects` | per owner written under: its latest shortId and the creating shortId of each property written |
| Membership writes (`SetType`, `AttachCollection`, `DetachCollection`, `Derive`), type and collection metadata, account-scope property writes | empty |
| Write (`Modify`, `ModifyMany`, `Upsert`) to a runtime namespaced dataset (`<typeId>_<key>`, served by `records` or by a registered module) | the declaring type's latest shortId; the creating shortIds of the dataset's live heads and stamped fields; the shortIds of the type's dataset-definition removals, index removals included; the creating shortIds of each field written |
| Delete on a runtime namespaced dataset | as a write, without written fields |
| Static, built-in and definition datasets; a module's canonical collection | empty, unless the registration's own `DataVersion` holds pairs |

The owners and properties of an `objects` change are read from its ops,
over every record: the op paths and the keys of multi-field `$set` /
`$unset` payloads. A `$unset` of a whole namespace names its owner only.
A static owner (`any`, a registered type, a module namespace) has no
shortIds and contributes no pair, so a change that names no runtime
owner is empty.

The creating shortId of a property or field is the shortId of the change
that created its record (§ Known-shortIds set); a field key two devices
declare while apart has one per live record. A property with no
definition contributes only its owner's latest. For a runtime dataset the
pairs other than the latest are compiled into the store's catalog with the
dataset's schema, so a write reads no definition collection for them.

A stored change keeps the stamp it was written with. One that names only
its owner's latest shortId, or nothing, is gated on that alone: a value it
carries under a definition the receiver lacks is dropped, and is not
repaired.

### ShortId — derivation

`shortId = base58(xxh3-64(changeId))` (`crdt.DeriveRecordId`), over the
ChangeId of an important change to the owner's definitions. A change mints
at most one shortId, however many definitions it touches.

An important change:

- creates a property record or a dataset-definition record (part, dataset
  head, field), including a concurrent duplicate create of a deterministic
  id that lands on an existing or deleted record on other replicas;
- deletes a property record or a dataset-definition record, including a
  repeated delete.

Every replica therefore holds the same shortIds whatever order the changes
arrive in. Other edits leave the shortId unchanged. Creating an index
record mints none, since an index changes no apply verdict; deleting one
does. `PropertyHandler` and `DatasetDefsHandler` (`internal/types/type`)
classify changes and project the rows.

### Known-shortIds set

Each type or collection object keeps a `<ownerId>_shortIds` collection, one
row per important change:

```
{
  id:       shortId,
  changeId: string,
  propId:   string,      // property rows
  defId:    string,      // dataset-definition rows
  src:      "datasets",  // dataset-definition rows only
  kind:     string,      // property add rows
  removed:  true         // removal rows
}
```

`propId` / `defId` name the first definition the change touched. The row's
`_ver.id` carries its versionId; the latest shortId is the row with the
greatest `_ver.id`. Property and dataset-definition rows share one stream.

The row of the change that created a definition normally carries the
record's `_ver.id` (index `idx__ver_id`): that row is the definition's
creating shortId, whichever position the definition has in its change. An
upsert that projected no shortIds row (one the handler refuses, or one
that edits a record instead of creating it) can still lower the marker of
a record that already exists, to a version no shortIds row carries, and
then only the latest shortId stands for the definition.

VersionIds are local to a replica and concurrent changes have no common
order, so the latest shortId on a writer says nothing about a definition
another replica created concurrently. A change therefore names the creating
shortId of every definition it depends on, besides the latest.

The set is append-only with no GC, and stores no compiled schema:
property kinds are read from the current definitions, and dataset
declarations compile into the store's runtime catalog.

### Schema evolution rules

`PropertyHandler` enforces:

- **Add a property**: allowed; mints a shortId.
- **Remove a property**: allowed; mints a shortId. Stored values stay on
  a row that applied them before the removal; an apply after it sheds
  the removed key (§ Validation atomicity). Later ops on the property are
  dropped (unknown property), except a `$unset` of its value.
- **Schema-bearing fields** (`key`, `kind`, `scope`, `items`, `properties`,
  with their subtrees) are pinned after the first write. An op editing them
  on an existing record is dropped, and `PatchProperty` refuses such a patch
  up front. To change a shape, define a new property (a new propId).
- **Display fields** (`name`, `description`, `x-key`, `required`,
  `meta.<k>`, every path under `x-format`) are mutable per path and mint no
  shortId. A `$set` of the whole `x-format` must be an object.

Kinds never change, so data written against any earlier schema either
matches a still-present property or drops on a removed one. Validation
always runs against the current merged schema; no historical snapshots are
kept.

### Gate

Every inbound or replayed change passes the DataVersion gate
(`Store.gateFor`, `internal/spaceobjects/gate.go`) before the Controller
applies it. Local writes skip it.

1. The `typeId:shortId` pairs in `DataVersion` are grouped by owner, and
   each owner's shortIds are looked up in its known-shortIds set in one
   read (`KnownShortIds`). A pair is satisfied when the shortId is known or
   the owner is deleted, since a deleted owner's definitions never arrive.
   Any other pair is missing. A `DataVersion` that does not parse as pairs
   constrains nothing. A batched replay resolves deleted owners ahead of
   its write transaction; the gate looks every pair up inside it.
2. The object's Controller must hold a current registration for the
   change's dataset: one exists and, for a runtime dataset, its `SchemaRev`
   and handler version match the catalog's. A runtime dataset whose
   definition was removed is not current.
3. A change waits behind any parked change of the same object and dataset
   with a lower `orderId`, whichever records the two name. It can depend on
   that change: a strict modify lands nothing before the create of its
   record, and a `$inc` before it is overwritten by it. It waits for the
   parked change's `pending` pairs and for all of its own: a rebuild of
   their owner that a restart cut takes them away until it finishes.
4. Nothing to wait for and a current registration: the change applies.
   Values under a deleted owner are shed at apply.
5. Nothing to wait for, and the dataset is registered nowhere because its
   owning type is deleted: the change is skipped, neither applied nor
   parked.
6. Otherwise it parks in the detached-changes collection.

ShortIds have no order: a pair is known or not.

### Validation atomicity

Applying a change is tolerant per op (crdt-spec.md §7.2):

- An op that fails content validation (path syntax, field class) or handler
  validation (unknown property, kind mismatch, pinned field) is dropped and
  recorded as a rejection; the rest of the change commits and the watermark
  advances. An `objects` row whose creating ops all drop is still created,
  with its derived stamps only.
- Inside a multi-field `$set`/`$unset`, an offending key is shed on its own
  and the surviving keys apply; the op drops only when every key fails. A
  create that bundled a since-reclassified field still materializes from its
  valid keys on replay.

Local writes are strict. `ValidateChange` refuses a change with an illegal
path or a field-class violation, and the `objects` handler's `PreValidate`
refuses the whole write on its first membership, type, unknown-property,
scope or kind violation. Nothing these checks refuse enters the DAG;
inbound drops cover cross-peer bugs and definitions that changed after the
write. A handler with no pre-flight (`crdt.LocalPreValidator` /
`LocalPreValidatorMulti`) rejects at apply: the change is already in the
DAG, and the write result carries the rejections. A write refused because
its record does not exist here is never stored (crdt-spec.md §3.3).

### Detached-changes collection

One per space, `<spaceId>__detached`:

```
{
  id:        changeId,
  spaceId:   string,
  objectId:  string,
  addSeq:    number,
  orderId:   string,                   // any-sync orderId, reused as VersionId on replay
  timestamp: number,
  payload:   binary,                   // wire-format change bytes
  pending:   ["typeId:shortId", ...],  // missing pairs; behind an earlier parked change, all of its own and that change's `pending`; can be empty
  dataset:   string
}
```

**Park.** The gate upserts the row in the transaction that advances the
object's replay cursor, and the change does not apply. If no pending pair is
missing once the row is parked (always so for a row parked only for its
registration), the drainer wakes at once, since the schema may already be
present.

**Drain.** A per-space worker runs off the apply path. It wakes on an apply
to a definition dataset (a dataset-definition apply refreshes the runtime
catalog first), on a park as above, on the purge of a deleted object and
when the space opens; bursts of wake-ups coalesce into one pass. A pass
scans the whole collection. A row is ready when every pending pair is
satisfied and its dataset is registered. Each ready row is decoded and
applied through its object, bypassing the gate, with `orderId` as the
VersionId; a Controller with a stale registration is evicted and reloaded
first. Before it applies a row the pass checks every pair of the decoded
change's `DataVersion` again, not only the pending ones, so a change that
names a definition whose rebuild a restart cut stays parked until that
rebuild finishes. The transaction that applies the change deletes the row,
so a parked change applies once.

The ready rows of one object are applied in `orderId` order, the order of
its tree, because a handler's verdict can depend on it: a strict update
lands nothing on a record whose create has not applied, and
`DeleteBy: author` rejects the delete of a record never created. A row
parked behind an earlier one carries that row's pairs, so it is not ready
before it. A ready row that fails to apply stays for a later pass, together
with the object's rows after it.

A row is dropped without applying when its object is deleted, when its
dataset is unregistered and the owning type is deleted, when the change is
invalid as a whole (`crdt.ErrInvalidChange`), when its object is
rebuilt, since the replay gates every change again, and when the space is
offloaded. A row whose schema never arrives stays parked, and so do the
later changes of its object and dataset; there is no GC by age.

## Schema format

- **Format**: a minimal JSON-Schema subset. `kind` on every node, `items`
  on arrays, `properties` on objects.
- **Kinds**: `string`, `number`, `boolean`, `null`, `array`, `object`,
  `datetime`. `datetime` is any-store's native instant (unix millis,
  memcmp-orderable, index-keyable, `{"$date": …}` in JSON), the shape the
  date operators compute on. `kind` is always explicit, never defaulted from
  `x-format`, and pinned for the life of a property.
- **Recursive validation**: an array with `items` checks every element; an
  object with `properties` checks every field and rejects unknown ones.
  Without those keywords only the kind is checked.
- **Not part of a shape**: `enum`, `required`, `additionalProperties`,
  `default`. A property record may store `required`, but values are not
  checked against it (a dataset field's `Required` is a rule of the dataset
  declaration, [user-datasets.md](user-datasets.md)). An absent value always
  matches a shape. Option sets live in the consumer-owned `x-format`
  descriptor.
- **Validator** (`internal/schema`): custom, operating natively on
  `*anyenc.Value` with no conversion to `interface{}` or JSON. It runs per
  op on the apply path, so scalar success allocates nothing. A runtime
  dataset field's shape compiles with its declaration
  (`schema.CompileShape`).
- **Where schemas apply**:
  - Definition datasets on type objects have a shape hardcoded in Go,
    checked by the built-in handler.
  - Property values on the `objects` row get a kind check against the
    registry: a `$set` value must have the declared kind, a path below a
    property needs an object property, `$addToSet` / `$pull` need an array
    property (element kinds are not checked), `$inc` / `$incGated` need a
    number. Sub-shapes (`items`, `properties`) are not checked for property
    values.
  - Fields of datasets served by the generic schema handler (runtime
    `records` datasets, and registered datasets or module instances with a
    `Schema` and no bespoke `Handler`) are validated recursively against
    their shape. An additive field of a `Dynamic` dataset is checked on
    local writes only.
