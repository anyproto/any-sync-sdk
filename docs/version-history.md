# Version History

`Space.History()` lists an object's changes, reconstructs objects and
records as of a past version, and diffs versions. Public surface:
`space/history.go`; engine: `internal/history`.

## 1. Overview

- **Engine A, on-demand causal replay**, serves states and diffs. It
  adds no write-path cost.
- **Engine B, a persistent history index**, serves listing and
  filtering. Small metadata rows are written in the apply transaction,
  skipped on cold restore and backfilled lazily.

## 2. Building blocks

State in any-store is a pure, order-tolerant function of the change
set: replaying any causally-closed subset of changes through the CRDT
yields the same logical state regardless of order
(`docs/crdt-spec.md` §4, §7; known exceptions in §4.2). History is
built on that plus:

| Building block | Provides |
|---|---|
| any-sync tree storage | Every change kept locally: signed bytes, `Id` (content-hash CID, stable across peers), `PrevIds`, `OrderId` (peer-local lexid), `AddSeq`, `Timestamp`, author. No per-change GC. |
| `objecttree.BuildNonVerifiableHistoryTree` | Read-only tree for the exact causal past of given heads (`IncludeBeforeId: true`), decrypted with the object's keys. |
| ACL read keys for all epochs | Old changes stay decryptable across key rotations for members with read access. |

The live projection holds no past values: LWW apply is destructive.
Every historical value comes from replaying the DAG.

## 3. Version model

### 3.1 The version handle is `ChangeId`

```go
type Version = string // ChangeId (CID)
```

`OrderId` is peer-local; the content-hash `ChangeId` is the only
identifier stable across peers and restarts, so it is the public
handle. `OrderId` is used internally as the ordering key of the listing
and is never exposed as an identity.

### 3.2 Cut semantics: causal past

"State at version X" is the projection of exactly X's causal past,
inclusive. The same cut applies at every scope (object, dataset,
record).

A causal cut is the same set of changes on every device, so a shared
"version X" link names the same changes everywhere. The content shown also
depends on the device's current definitions and registered datasets. The
cost of a causal cut: a historical view may include concurrent changes the
user had not seen at that moment, or omit ones they had.

## 4. Engines

### 4.1 Engine A: replay into a scratch store

`ViewAt(objectId, X)`:

1. Build the history tree for heads `[X]` under the live tree's lock,
   the only phase that reads the tree storage. Changes keep their
   stored `OrderId`s, so `_ver` maps match what the live projection
   held when only those changes existed.
2. Open an in-memory any-store and a fresh `crdt.Controller` with the
   object's current handler set.
3. Iterate the tree in topological order, decode each change,
   `ApplyChange` inside one outer `WriteTx`, commit once.
4. Return a `HistoricalView` over the scratch store. `Records` lists
   live records, `Record` also returns tombstones. The caller must
   `Close` it.

Rules:

- The scratch controller has no apply-sequence allocator, so no
  `_applySeq` is stamped.
- Handler-derived fields are recomputed by the current handler set
  against the space's current definitions, as on a re-index
  (`docs/versioning.md`); `any.collections` expands along the current
  parent chains (`docs/data-structure.md`).
- A view materializing more than `DefaultMaxViewRecords` (500k)
  distinct records aborts with `ErrViewTooLarge` (§9).

### 4.2 Engine A fast path: record-filtered replay

`RecordAt(objectId, dataset, recordId, X)` replays only the changes in
X's causal past that name the record, onto a scratch store, and returns
that one record.

The index (§4.4) supplies the ids of those changes, so the rest are not
decoded. It is only a pre-filter. `RecordAt` never triggers a backfill:
when the index is stale or absent, the dataset is `SkipHistory`, or more
than 100k changes touch the record, every change in the cut is decoded
and filtered by its payload. That path also applies a change parked for
a missing DataVersion pair, which has no index row until a backfill.

**Soundness.** CRDT gating is record-local: a record's `_ver` is
compared only against ops targeting that record, sticky tombstones and
the `_ver.id` min-rule are per-record, and version comparison is a
string comparison, never a DAG lookup. Changes that do not touch record
M cannot influence M's bytes. `TestFilteredReplayMatchesFullReplay`
checks byte-identical records (including `_ver`) between full and
filtered replay; `internal/crdt/history_filtered_fuzz_test.go` checks
the same for live records under arbitrary delivery permutations and
branch-heavy DAGs.

Known cross-order differences, independent of history:

- **Concurrent deletes**: the delete applied first writes the
  tombstone, so `_deletedAt`, `_ver` and `_traces` of a tombstone can
  differ between devices (`docs/crdt-spec.md` §3.4). Diffs classify by
  the presence of `_deletedAt`, so they are unaffected.
- **`$inc` concurrent with a lower-versioned `$set`** on the same field:
  the increment survives only when it applies after the `$set`, because
  `$inc` leaves `_ver` untouched (`docs/crdt-spec.md` §5.5).

**Constraints on the fast path:**

- Apply hooks must be record-local (read no other records). A dataset
  whose handler reads other records during apply sets
  `DisableFilteredReplay`, which makes `RecordAt` replay all of the
  dataset's changes in the cut. That replay is dataset-scoped: a handler
  reading another dataset's records finds none.
- Rows a handler writes into another dataset (`Sink.Project`) are not
  among the change's record ids, so `RecordAt` and `DiffRange` (§5) do
  not find them. `ViewAt` materializes them.
- The `objects` row is the one exception to record locality: its
  `modifiedAt` / `modifiedBy` are also stamped by changes on the
  object's other datasets (`crdt.ObjectStamper`). A record-filtered or
  dataset-scoped replay of that row carries the stamps of the row's own
  last change; only a full-object replay reproduces the object-level
  values. An unscoped `DiffRange` counts the row as touched whenever
  the delta contains a change on another dataset.

### 4.3 Historical views are synced-scope only

`local`- and `account`-scope values have no history in the object's
DAG, so views exclude them rather than showing current values. This is
automatic: those values never enter the DAG that is replayed.

### 4.4 Engine B: persistent history index

Collections:

- `<objectId>__history` — per object, one row per change, primary key
  `id = OrderId`:
  `{id, c: changeId, ds, author, ts, n: recordCount, prev: [...],
  traces: [...], recs: [{rec, k: [opKinds]}], recIds: [...]}`.
  `recIds` is a sparse multikey index mirroring `recs`, so "changes
  touching record R" is `{"recIds": R}` on the same scan that serves the
  dataset, author and trace filters.
  - Rows are keyed by OrderId, so a descending listing is a reverse
    primary-key scan. A late concurrent branch gets OrderIds between
    existing ones.
  - Record ids are the stored ids: `<objectId>/<recordId>` for a shared
    dataset (`docs/user-datasets.md`). `HistoryAPI` accepts either form.
  - The object's history is dropped by the same `<objectId>_*` purge
    that drops its dataset collections. The double underscore keeps the
    name disjoint from datasets (`_`-prefixed dataset names are rejected
    at registration).
- `_history_traces` — space-level, one row per (change, trace id),
  primary key `spaceId SEP traceId SEP OrderId SEP objectId`, row
  `{id, o, obj, c}`. OrderIds are unique only per tree, hence the object
  tail, which also rides the pagination cursor. `SEP` is a space
  (0x20): the only printable byte below the lexid alphabet (which
  starts at `!`). Lexids of different lengths can be prefix-related, so
  a separator sorting above any lexid character would break the key
  order. Trace ids must not contain a space; nothing enforces it, and a
  violating id only mis-scopes its own filter.
- `_history_meta` — space-level, per-object index state
  `{id: objectId, sp, stale}`.

Deleting an object also removes its rows from the two space-level
collections.

**Write paths:**

- **Warm path** (live applies and local writes that produce DAG
  changes): rows are written by the apply hook inside the apply
  `WriteTx`. Changes without a DAG identity (`RouteLocal`,
  `RouteInjected`) and `SkipHistory` datasets write no rows. An index
  write failure never fails the apply; it marks the object stale, as
  does a change applied while the index is not open.
- **Cold restore and rebuilds**: rows are skipped (cold restore is the
  protected perf path) and the object is marked stale.
- **Backfill**: `ListChanges` on a stale object, or on an object with no
  index state, first walks the full tree and writes rows in batches of
  1000 changes per transaction. It runs synchronously inside that call,
  and only a completed walk clears the stale flag.

**`SkipHistory`** on a dataset registration keeps chatty
machine-written datasets (presence-like state) out of the index: no
rows, invisible in listings. `ViewAt`, `RecordAt` and `Diff` read the
DAG and still serve the dataset. The flag is read when the space's index
opens: a dataset declared later with it is indexed until the space is
reopened. Clearing the flag marks no object stale, so changes skipped
earlier stay unlisted until a backfill runs.

**OrderId stability.** any-sync assigns a stored change's `OrderId`
once and never rewrites it, so index rows stay valid.

## 5. Diff engine

Structural diff over anyenc (`internal/history/diff.go`):

```go
type FieldDiff   struct { Path []string; Before, After *anyenc.Value } // nil = absent
type RecordDiff  struct { Id string; Kind DiffKind; Fields []FieldDiff } // added | removed | changed | deleted
type DatasetDiff struct { Dataset string; Records []RecordDiff }
type DiffResult  struct { Base, Version Version; Datasets []DatasetDiff }
```

- **Record diff**: deep compare, leaf-level `FieldDiff`s; arrays are
  leaves, compared whole. `_ver`, `_traces`, `_applySeq`, `_addSeq` and
  `_objectId` are excluded (bookkeeping). `deleted` means tombstoned at
  the newer version; `removed` means physically absent there.
- **Dataset / object diff**: merge by record id across the object's
  datasets. `DiffFilter` narrows it to a dataset or to record ids.
- **Effect of change C**: `Diff(base: "", version: C)` diffs C against
  its parents: what C changed relative to them. Concurrent writes are
  outside the cut. The listing's `Touched` entries give the op kinds per
  record.
- **Base is an ancestor of version** (the common case, and always for
  effect diffs): `DiffRange` does one replay and one tree walk. Base
  changes apply as they stream, the delta is buffered, the records it
  touches are snapshotted at base, then the delta applies and only
  those records are diffed.
- **Base is not an ancestor** (concurrent versions, or a base newer than
  version): two views, two-way diff of the two causal pasts.

## 6. Traces

- The per-record `_traces` map is not a history mechanism: it is pruned
  to versionIds still live in `_ver`. History trace queries use the
  index, filled from the decoded change.
- Trace ids travel inside the encrypted change payload, so nodes cannot
  index them and the local index is the only trace index.
- `HistoryAPI.ListChanges` is object-scoped: its `TraceId` filter
  matches the `traces` array of the object's `__history` rows.
  `_history_traces` serves the space-wide scan of the internal
  `Index.ListChanges` (a trace id without an object id), which
  `HistoryAPI` does not expose.
- "What trace T did" is the per-change effect diffs of T's changes: a
  single state diff across interleaved foreign changes is ill-defined.

## 7. Public API

```go
Space.History() HistoryAPI

type HistoryAPI interface {
	// Newest first (descending OrderId: a change comes before its parents).
	// Opaque cursor; "" = exhausted. Backfills a stale index first.
	ListChanges(ctx context.Context, objectId string, f HistoryFilter, limit int, cursor string) (ChangeList, error)

	// Object at version; synced scope only; caller must Close.
	ViewAt(ctx context.Context, objectId string, version Version) (HistoricalView, error)

	// One record at version via the fast path (§4.2). nil = absent;
	// a deleted record returns its tombstone (`_deletedAt` set).
	RecordAt(ctx context.Context, objectId, dataset, recordId string, version Version) (*anyenc.Value, error)

	// base == "" diffs version against its parents.
	Diff(ctx context.Context, objectId string, base, version Version, f DiffFilter) (DiffResult, error)
}

type HistoryFilter struct {
	Dataset  string
	RecordId string // requires Dataset
	TraceId  string
	Author   string
	Coalesce *CoalesceOpts // nil = raw changes
}

type ChangeMeta struct {
	Version   Version // ChangeId; for groups, the newest member
	Author    string  // signer of this change
	Timestamp int64   // author clock, Unix seconds, display-only
	Dataset   string
	TraceIds  []string
	Touched   []TouchedRecord // dataset, record id, op kinds
	Truncated bool            // always false, see §9
	GroupSize int             // 1 unless coalesced
}
```

Filter fields combine as AND. `limit` defaults to 50; a raw page holds
at most 1000 changes. A cursor is valid only with the filter that
produced it.

Errors: `ErrVersionNotFound`, `ErrViewTooLarge`, `ErrHistoryTruncated`
(§9).

### 7.1 Coalescing

Raw changes are keystroke-grained. With `Coalesce` set, consecutive
changes collapse into one entry when they form a linear chain (each
the sole parent of the next), share an author, and each is within
`Window` of its neighbour (default 5 minutes). A merge change can only
be the oldest member of a group. The group's handle is its newest
`ChangeId`, so viewing it includes the whole group.

Grouping is computed at list time from the index rows' `prev`, one
fetched window of raw changes at a time; nothing extra is stored. A fork
whose other child lies outside the window goes undetected, and a chain
that crosses the window boundary splits into two groups. Both affect
only the display: the handles stay correct cuts.

## 8. Cost

- `ViewAt` and `Diff` build, decrypt, decode and apply the causal past
  of the version, so their cost grows with it.
- `RecordAt` builds and decrypts the same tree but applies only the
  changes that name the record, and with a fresh index decodes only
  those. Use it for objects with very many records, such as chats.
- `ListChanges` on a fresh index does not walk the tree.

## 9. Failure modes and constraints

- **History horizon.** History trees are built from the object's root,
  below any tree snapshot, so an object's full history is local. Nothing
  returns `ErrHistoryTruncated` or sets `ChangeMeta.Truncated`. Version
  history is best-effort depth, never a durability promise.
- **Missing read keys.** A change in the replayed range whose read key
  the member does not hold fails the whole call, including the
  `ListChanges` backfill, with an error wrapping any-sync's
  `list.ErrNoReadKey`.
- **Clock skew.** Timestamps are author-supplied labels; list order is
  causal. UIs must expect non-monotonic dates.
- **Deleted objects** have no history: deletion drops the tree.
- **Memory.** Views live in RAM, bounded by `DefaultMaxViewRecords`
  distinct records per replay. The count is hashed, so the bound is
  approximate. Beyond it `ErrViewTooLarge` asks for a narrower scope.
- **Unknown datasets.** Changes for unregistered handlers are parked by
  the schema gate and absent from the projection; replayed views skip
  them the same way, but `RecordAt` on such a dataset fails when a change
  names the record. The warm path indexes a parked change when it is
  drained and applied. A backfill indexes it regardless, so a listing
  can show a change that no view contains.
