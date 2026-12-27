# Read Tracking

Tracks which changes of an object the account has read. Opt-in per
dataset, built for chat-like datasets. Consumers use `Space.ReadState()`
(`space.ReadStateAPI`).

The per-space engine is `internal/readstate`; `internal/readsync` moves
read state between the account's devices. They attach to the apply
pipeline and to the tech space's key-value hook; `internal/object` knows
nothing about read tracking.

## Model

Read state per tracked object is a **seen-heads frontier**: a cut of the
change DAG. A change is read once the frontier covers it: it is a frontier
head or an ancestor of one. There is no server-assigned total order, so a
late change can land below already-read messages; unless the frontier
covers it, it still counts as unread. Each object has one unread set;
message, mention and reaction counts are tags on its entries, not separate
frontiers.

- **Forward-only.** `MarkRead(objectId, changeIds)` marks the named
  changes and their entire causal past read. There is no mark-unread.
- **Self-authored changes are born read.** Authorship compares account
  identity, not peerId, so all of the account's devices agree. A
  classifier opts a record out with `TrackSelfAuthored` when the
  account's key wrote it on the user's behalf (an agent reply): it then
  tracks unread on the author's own devices like any other member's
  change. Every device must classify it the same way: a replica that
  treats the change as born read can advance its frontier past it, and once
  that frontier is published the merge clears the entry on the others.
  The writer's own replica tracks it too, so a program writing on the
  user's behalf must not mark read.
- **Marks name arbitrary changes**, not just tree heads, so a UI can mark
  what it displayed, concurrent branches included, and devices converge
  even though their local display orders differ.
- **Private.** Read state syncs only between the account's own devices
  (through the tech space) and is never visible to other members. There
  are no read receipts.

## Registration and classification

A dataset opts in through `handler.Dataset.ReadTracking`, on a registered
type or in what a module's `New` returns:

```go
type ReadTracking struct {
    Classify      ReadClassifier
    Seed          ReadSeedMode      // see Seeding
    CounterFields map[string]string // optional, see Materialization
    RecordFlags   map[string]string // optional, see Materialization
}

type ReadClassifier func(ctx *ChangeCtx, rec *RecordChange) ReadClassification

type ReadClassification struct {
    Audience          query.Filter // optional audience restriction
    Key               string       // optional supersede key
    Tags              []string     // e.g. "message", "mention", "reaction"
    Track             bool
    TrackSelfAuthored bool         // track on the signer's own account too
}
```

Classification runs inside the apply pipeline, under the tree lock, in
the same transaction as the change. It runs after the record loop, so
`ChangeCtx.Before` is nil. Local and injected changes are not
classified. Per applied change on a tracked dataset:

- Self-authored (unless a verdict sets `TrackSelfAuthored`) or already
  covered by the frontier: read, no entry. The classifier still runs, so
  a `Key` can clear an entry another device tracked. In a self-authored
  change only the records whose verdict sets `TrackSelfAuthored` count.
- Otherwise, if `Track` is true: insert one unread entry for the change,
  with the tags and ids of its tracked records, and bump the per-tag
  counters. Counters count entries, not records.

**Supersede key.** A new entry with the same key replaces the previous
one; `Track=false` with a key clears it. One rule covers reaction toggles
(react then un-react leaves nothing; key e.g.
`reaction:<emoji>:<account>:<recordId>`, which names the toggled value,
so un-reacting with one emoji does not clear another's entry) and
edit-replaces-edit. One key per change: the first non-empty key wins.
An entry yields only to a newer change of its key: a change older than the
entry its key holds, applied late (a drained parked change, a concurrent
branch), neither replaces nor clears that entry and adds none. A key
whose entry is gone, read or cleared by a newer change, keeps no version
to compare with: an older tracked change applied late then makes an entry.

**Audience.** `Audience` is a typed any-store filter matched against the
target record after the change applies (one in-transaction point read).
A record tracks only on replicas where it matches; elsewhere it applies
untracked, and the key still supersedes or clears. A missing record
tracks for nobody. Classifiers build identity-relative
filters from `ChangeCtx.SelfIdentity` (set only on this path; handler
validation stays replica-independent), e.g. a reaction counts only for
the reacted-to message's author (`creator == SelfIdentity`). The filter
must read only fields immutable after create, or replays diverge.

`Audience` gates a record's whole verdict, every tag; a change that
writes several records is gated record by record. When only part of the
verdict depends on record state (a "mention" tag next to an
unconditional "message" tag), the classifier point-reads the post-apply
record via `ChangeCtx.Get` + `ChangeCtx.RecordId`. Verdicts are
device-local and incremental replays resume from the persisted
watermark, so post-apply state at re-classification matches the
original run.

**Rejections never classify.** The hook drops rejected ops
(`ApplyResult.Rejections`). A rejected delete must not wipe the victim's
unread entries; a rejected edit must not create or clear keyed entries.
Records the change did not write are skipped; a partially salvaged
multi-field op is dropped from classification (a rejection can only
suppress tracking, never forge it).

**Record deletion** updates the unread entries of the record's dataset in
the same transaction: an entry that references only deleted records is
removed and its counters drop; an entry that also references other records
sheds the deleted ids. Either way the object shows up on the feed. An
entry the deleting change made itself stays, as does an entry of another
dataset that holds a record under the same id.

## Storage

Local, in the SDK store. One pair of collections serves all spaces; rows
carry the space id.

- `_read_unread`: one row per unread change: space, object, dataset,
  changeId, versionId, addSeq, applySeq, recordIds, tags, supersede key,
  prevIds, stateSeq. The row is deleted when the change is read.
  `prevIds` is copied from the change at apply time, so the ancestor walk
  usually needs no change lookup. `stateSeq` is the apply seq at which
  the change became unread here, indexed per space for `UnreadSince`.
- `_read_state`: one row per tracked object: space, frontier heads,
  pending heads, per-tag counters, last stateSeq, seeded bit. Counters are
  maintained transactionally, so reading them is O(1).

Pending heads are marked changes that have not arrived locally yet,
normally frontier heads from another device. They persist, so a crash
between the key-value update and tree sync loses nothing, and resolve
when the change applies on a tracked dataset.

Synced, cross-device: the tech-space key-value store, one key per
tracked object, `read/<spaceId>/<objectId>`, value `{"h": [heads]}`.
any-sync stores one row per (key, peerId), LWW on the writer timestamp,
so devices never overwrite each other; the logical frontier is the union
of all rows. The tech space keeps positions private: a target-space
key-value row is decryptable by every member. Values are encrypted; keys,
and so space and object ids, are visible to nodes. The key-value store
keeps no history, which suits frequent marks.

Callers of the engine serialize per object: the apply path through the
tree lock, marks and merges through a per-object mutex in the sync
service.

The engine caches, per object, which frontier heads have no unread
changes behind them and the frontier ancestors resolved so far; the
latter tells whether a late change is already covered. Both are bounded
(64 objects, about 128,000 ancestors per object; larger frontiers are
walked uncached) and stamped with the `_read_state` they were built from,
so a rolled-back transaction invalidates them.

## Marking

`MarkRead` in one transaction: an indexed scan of the object's unread
rows, a walk over `prevIds` from the marked ids, delete covered rows,
adjust counters, advance the frontier and stateSeq. Gaps in the walk
(read, self-authored or untracked changes between unread ones) resolve
through a point lookup in any-sync's change storage, never a tree load.
The walk stops below the object's minimum unread versionId: an ancestor's
versionId is always smaller than its descendant's, so nothing unread lies
below that line. With no unread rows there is no walk: known ids join the
frontier, unknown ones become pending.

`MarkReadUpTo(objectId, upTo)` covers every unread change with
`versionId <= upTo` (`""` = all) as a range, with no walk. It resolves to
explicit changes, so the synced frontier stays id-based even though
versionIds are peer-local. It commits in chunks of 2048 entries (any
versionId prefix is a valid forward-only advance, so a crash mid-way
resumes) and publishes the frontier once at the end.

After a mark that changed something commits, the device publishes its
frontier to its key-value row, best-effort. The row is stored locally and
syncs when there is a connection.

The frontier is capped at 64 heads; when a mark or merge exceeds the cap,
the oldest by local versionId drop first. Locally safe: the frontier is
only a classify shortcut and a walk stop. A dropped head that was not an
ancestor of the rest costs other devices a bounded re-read, never
corruption.

## Delivery

Same consumption contract as `space.ChangeIndexAPI`: `Subscribe` for
liveness, `ChangedSince` from a persisted cursor for durability,
`Generation` for epoch resets.

```go
type ReadStateAPI interface {
    Subscribe(cb func(objectId string, stateSeq uint64)) (cancel func())
    ChangedSince(ctx context.Context, since uint64, limit int) ([]ObjectReadState, error)
    UnreadSnapshot(ctx context.Context, objectId string) ([]UnreadChange, uint64, error)
    UnreadSince(ctx context.Context, cur ReadCursor, limit int) ([]UnreadChange, ReadCursor, error)
    UnreadCounts(ctx context.Context, objectId string) (map[string]int, error) // per tag
    MarkRead(ctx context.Context, objectId string, changeIds []string) error
    MarkReadUpTo(ctx context.Context, objectId string, upTo crdt.VersionId) error
    Generation(ctx context.Context) (string, error)
}
```

The feed lists dirty objects, not per-change transitions: on "this object
changed" a consumer re-pulls `UnreadSnapshot` and diffs it against what it
holds. The feed reads the per-object state rows, so it never grows or
needs pruning. A stale cursor just returns more dirty objects; only a
`Generation` change forces a full resync.

`StateSeq` shares the per-space applySeq axis: a transition caused by an
apply carries that apply's sequence; marks and merges allocate from the
same allocator, which on restart seeds past both the applied and the
read-state high-water marks.

**What became unread.** A consumer that turns new unread changes into
notifications needs additions only, in the order they arrived on this
device. A record's `_ver.id` cannot give that order: a change that merges
into mid-history sorts below changes already seen. `UnreadSince` pages
the space's unread entries by their `stateSeq`:

```go
type ReadCursor struct {
    Generation string
    StateSeq   uint64
}
```

- It returns the changes that became unread after the cursor and still
  are, across every tracked object, ascending by `StateSeq`, with the
  cursor to resume from: the last returned change's, or the one passed in
  when nothing came back.
- A cursor from another `Generation`, the zero cursor included, starts at
  the present: no changes, and a cursor at the space's highest persisted
  apply seq. Every unread entry sits at or below it, and no later apply
  is stamped at or below it.
- The cursor is a value. A call is point reads and one indexed page, and
  nothing is held between calls.
- Entries keep their `stateSeq` across restarts and handler-version
  rebuilds: a rebuild classifies only the changes it applies for the first
  time, and a change classified again keeps its entry
  (`docs/versioning.md`). A keyed
  change that replaces a still-unread entry (a re-edited mention) is a new
  entry with its own: a consumer past the old one is handed it.
- The order is arrival on this device, not authorship. While a device
  catches up (freshly linked, or back online) it lists history as it is
  applied: a change the account read elsewhere is listed until that read
  position is merged, and the account's unread backlog is listed in full.
- Removals are not listed: counters, flags and `ChangedSince` carry them.

A record-creating change's `versionId` equals the record's `_ver.id`, so
unread entries join to records with no extra lookup.

Errors:

- `ErrReadTrackingDisabled` when the space has no read-tracking engine:
  no registered dataset and no registered module sets `ReadTracking`.
  `Subscribe` then returns a no-op cancel. Marks also return the error
  while read sync is not running.
- `ErrSpaceNotTracked` from marks when the space is unknown, deleted or
  pending on this device, has no local storage, or does not load.
- `ErrObjectDeleted` from `MarkRead` for an object deleted here.

**Reading up to a message.** "Read all" is `MarkReadUpTo(objectId, "")`;
"read up to this message" is `MarkReadUpTo` with the record's `_ver.id`.
any-sync orderIds respect causality (a late-arriving old branch is slotted
into order, not appended), so the cutoff matches what a UI that sorts by
`_ver.id` renders above the message. An unread reaction or edit written
after the message has a larger versionId and stays unread; a client that
renders reactions on visible messages clears those via `MarkRead` with ids
from `UnreadSnapshot`.

## Materialization

Two optional projections of the unread entries into local-scope fields,
written through the normal `LocalSet` route, so they ride the regular
query and subscribe engine:

- **Counters** (`CounterFields`, tag → property on the object's row in
  the shared `objects` dataset, e.g. `"message" → "unreadCount"`). The
  property lives in the namespace of the type that owns the dataset, or
  of the module that serves it. A chat list sorts and filters on unread
  with no extra calls.
- **Record flags** (`RecordFlags`, tag → local-scope bool field on the
  dataset's records, e.g. `"mention" → "unreadMention"`). The flag is true
  while at least one unread entry with that tag references the record,
  and is unset otherwise. The fields must be declared local-scope in the
  dataset schema; an index on them keeps `unread == true` queries
  index-backed.

The materializer worker exists when a statically registered dataset declares
counter fields or record flags; declarations of runtime module instances do
not start it. It listens to state pings, debounces 50 ms, coalesces per
object, loads the object, recomputes desired values from the read state and
diffs against stored values. A dropped ping self-heals on the next one.
Local writes don't ping, so there is no feedback loop.

Whether an edit re-marks a message unread is the classifier's call; the
flag rule has no special cases.

## Behavior

| Scenario | Result |
|---|---|
| Late message lands mid-history | Not covered by the frontier → unread, even below read messages |
| Untracked edit of a read message | Stays read |
| Untracked edit of an unread message | Creating change still uncovered → stays unread |
| Delete of an unread message | Entry cleared in the same transaction |
| Reaction then un-reaction, unseen | Supersede key clears the entry |

A chat can have several unread regions. With a record flag, "first unread"
is a query for flagged records sorted by `_ver.id` with limit 1, "N unread
above/below" are two counts, and a live subscription delivers an update
when a record's flag flips. A messenger UI needs only the flags, the
counters and the marks; the feed is for indexer-style consumers.

## Cross-device sync

A remote mark updates that device's key-value row; head-sync or a
broadcast delivers it; the key-value hook queues it for a single worker,
which merges it. A merge has `MarkRead` semantics: known heads cover their
ancestry, unknown ones become pending.

**A merge never loads the object.** Each incoming head either has an
unread row, or is already read, or has not synced yet; a point lookup in
any-sync's change storage distinguishes the last two. The lookup answers
only from a loaded space, so the sync service loads the space before the
merge or mark opens its write transaction. If the space closes in between,
a merge is dropped and a mark returns `ErrSpaceNotTracked`. Merges
serialize against marks through the per-object mutex and commit in their
own transaction.

Rows for a space that is unknown, deleted, pending or not stored on this
device are skipped: a merge never fetches a space from the network.

The hook is best-effort, so durability comes from a boot reconcile
(`ReconcileAll`), which runs after the spaces are loaded and caught up:
one pass over the tech-space key-value store replays every published
frontier, this device's own included, through the same idempotent merge.
For each object that has a published row it then republishes this device's
frontier if its own row is missing or differs (a publish that failed after
its mark committed).

**Object deletion** removes the object's `_read_unread` and `_read_state`
rows in the transaction that removes its `objects` row. The key-value rows
stay; a merge for a deleted object persists nothing.

**Space removal.** Offloading a space deletes its rows from both local
collections. The deletion reconciler also publishes a deletion watermark
for the `read/<spaceId>/` key prefix, dropping the space's frontiers on
every replica. Only a synced removal status triggers it, never a
device-local one, because the watermark acts account-wide. Joining again
re-seeds.

## Seeding

Seeding applies when every statically registered tracked dataset uses
`ReadSeedAtFirstSight`, the zero value of `Seed`; one `ReadSeedAllUnread`
dataset among them turns it off for the whole space. Datasets declared at
runtime are not consulted, and a space that tracks only those is never
seeded. On an object's first tracked load it checks the account's
published frontiers first (the tech space usually syncs before other
spaces' trees):

- **Frontiers published:** the restore tracks history normally and the
  published frontiers merge in, so a fresh device lands on the account's
  real read state. Costs insert-then-cover bookkeeping for the history,
  once per object per fresh device.
- **Nothing published:** tracking is skipped during the restore and the
  frontier becomes the tree heads, so everything present at that load
  starts read and only later changes count as unread.

A seeded bit written in the seed's own transaction makes a crash on either
side of the restore re-seed instead of skipping.

With `ReadSeedAllUnread` the frontier starts empty and the whole tracked
history is unread until marks or merged frontiers cover it.

An object that loads before its key-value rows sync is seeded as read.
The device diverges from the others until it publishes that frontier, on
the next mark or boot reconcile, and the others merge it.
