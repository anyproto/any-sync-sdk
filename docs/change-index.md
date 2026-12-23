# Change Index

`Space.Changes()` (`space.ChangeIndexAPI`) lets a consumer-side indexer
(full-text, vector search) track which objects changed in a space and
re-index incrementally. The indexer lives entirely on the consumer side:
the SDK has no search logic, no index of its own, and stores no cursor.
The tech space has no change index: its handle returns
`space.ErrUnsupported`, and `Subscribe` there never fires.

## API

```go
type ObjectChange struct {
    ObjectId string
    ApplySeq uint64
    Deleted  bool
}

type ChangeIndexAPI interface {
    MaxApplySeq(ctx context.Context) (uint64, error)
    ChangedSince(ctx context.Context, since uint64, limit int) ([]ObjectChange, error)
    Subscribe(cb func(ObjectChange)) (cancel func())
    Generation(ctx context.Context) (string, error)
}
```

- `ChangedSince` — objects whose applySeq exceeds `since`, ascending,
  capped at `limit` (0 = no cap). Page by passing the last returned
  `ApplySeq` as the next `since`.
- `MaxApplySeq` — the current cursor ceiling; 0 when nothing has applied.
- `Subscribe` — fires after commit: once per applied change that wrote a
  record, once per member updated when a collection's parent changes, and
  once per purged object. Runs synchronously on the path that made the
  change, so the callback must not write the object or collection whose
  change is in progress, or close the space. Cancel is idempotent.
- `Generation` — per-space epoch that changes when the space's rows in the
  SDK store are rebuilt from nothing: `sdk.db` was wiped, or the space was
  offloaded and materialized again. Re-indexing an object keeps it; the
  rebuilt rows surface as ordinary changes.

## ApplySeq

The cursor axis is `applySeq`: an SDK-owned, per-space, strictly local,
monotonic counter. It advances on every apply that mutates the space's
records: synced DAG changes, the account mirror's applies, device-local
writes, and the pass that updates a collection's members when its parent
changes. Purges and read marks mint from the same sequence. any-sync's
`AddSeq` covers DAG deliveries only, so cursoring on it would miss non-DAG
mutations.

- Allocated inside the `WriteTx` that makes the change, after the write
  lock is held, so allocation order equals commit order: an ascending
  cursor never skips a seq that commits late. Gaps (rolled-back
  transactions) are normal.
- Stamped on each written record as `_applySeq`, and persisted as the
  object's watermark on its `_meta` row in the same transaction. The
  allocator seeds from the highest persisted value — the objects' `_meta`
  rows and the read-state rows, which hold the stateSeq of read marks — so
  it needs no counter row and never regresses.
- Peer-local: persist and compare it as a cursor on this device; never
  send it to another peer.

Records written by synced changes also carry `_addSeq` (any-sync's delivery
counter, kept at the max seen). The store's own catch-up against any-sync
runs on the per-object `q` watermark below.

## `_meta` rows

All spaces share one SDK database, so per-object `_meta` rows carry `sp`
(space id) and are indexed on `(sp, as)`. Every change-index query filters
on `sp`. The per-space `space:<spaceId>` row has no `sp` and is never
returned; it holds `Generation` (`gen`).

| Key   | Meaning                        |
| ----- | ------------------------------ |
| `sp`  | Space id                       |
| `as`  | Max applySeq of the object     |
| `q`   | Max AddSeq of the object       |
| `del` | Object purged (deletion entry) |

The row's other keys hold replay and re-index state (docs/crdt.md,
docs/versioning.md).

Any dataset counts: base content, properties, type definitions. The
per-space `objects` collection is not a sufficient dirty signal: a
device-local write to another dataset leaves the object's row alone, and an
object without a row never shows there. `_meta` covers both.

## Deletions

Deleting an object purges its local projection (the SDK keeps no
`objects` tombstone; any-sync's head storage is the durable delete
record). The purge keeps the object's `_meta` row, sets `del`, and
stamps a fresh applySeq greater than its last content change, in the
transaction that removes the `objects` row. The object then surfaces as
`ObjectChange{Deleted: true}` from both `ChangedSince` and `Subscribe`. An
object that never materialized on this device surfaces nothing.

- `ChangedSince` returns the deletion in the same ordered stream as edits,
  at least once. The object's rows in shared datasets are deleted in chunks
  after the purge commits, and each chunk raises the object's applySeq, so a
  consumer that polls in between sees the deletion again. Eviction must be
  idempotent.
- `Subscribe` fires once, after the reclaim, with the final applySeq, and
  delivers no content change for the object afterwards.

Consuming `Deleted` is required for eviction: a deleted object never
re-appears as a content change, and any-sync guarantees no later content
change follows, so per-object consumer state can be dropped.

A deleted record inside a live object is a normal change to that object.
To read the tombstone, query with `ProjectionOpts.IncludeDeleted` on the
find path (`Iter` / `All` / `One` / `Count`): the row comes back with
content wiped and `id`, `_deletedAt`, `_ver`, `_traces`, `_addSeq`,
`_applySeq` kept (plus `_objectId` in a shared dataset). `Snapshot` and
`Subscribe` skip tombstones.

## Consumer contract

1. Persist `(Generation, cursor)`.
2. On start, compare `Generation` with the stored value. If it differs,
   or the stored cursor exceeds `MaxApplySeq` (restore from an older
   backup), reset the cursor to 0 and full-reindex from a live
   `QueryObjects` snapshot; deletions are re-established by absence.
3. Catch up with `ChangedSince(cursor, limit)` pages, advancing the
   cursor after each page is indexed.
4. Use `Subscribe` for liveness only. Events may arrive out of applySeq
   order, so advance the cursor from `ChangedSince` pages, not from
   events. Delivery is best-effort: a missed event (crash, no subscriber
   at the time) is recovered by re-running `ChangedSince` from the
   persisted cursor. It is not a durable queue.

The live feed is gated on having subscribers, so cold restore and catch-up
pay nothing when no indexer is attached.

## Legacy rows

Per-object `_meta` rows without `sp` are not returned until the object's
next change. Rows without `as` are backfilled once per space with
`as := q` at store load, and the allocator seeds past the result, so a
cursor persisted in AddSeq units stays valid.
