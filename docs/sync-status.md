# Sync Status

The SDK turns any-sync's per-tree status hooks into a per-space rollup
and per-object state, consumed in-process by middleware. There is no
transport: middleware picks the cadence and projects events to its
clients. Status lives in memory: after a start it rebuilds from hooks and
diff rounds.

Three read shapes:

1. **Account-wide feed** — `space.Service.SubscribeStatus(cb)`: one
   event per space whenever its rollup changes. For list views
   ("42/187 synced").
2. **Per-object feed** — `Space.SyncStatus().SubscribeObject(objectId, cb)`.
3. **Snapshots** — `Service.Status(spaceId)`, `SyncStatus().Space()`,
   `SyncStatus().Object(objectId)`.

## Public API

```go
// space.Service
Status(spaceId string) SpaceSyncStatus
SubscribeStatus(cb func(SpaceSyncStatus)) (cancel func())

// Space.SyncStatus()
type SyncStatusAPI interface {
    Space() SpaceSyncStatus
    Object(objectId string) ObjectSyncStatus
    SubscribeObject(objectId string, cb func(ObjectSyncStatus)) (cancel func())
}

type SpaceSyncStatus struct {
    SpaceId      string
    LastSyncedAt time.Time // latest acknowledged apply or zero-diff round
    Synced       int       // Total minus trees in Syncing
    Total        int       // regular objects known locally
    NetworkPeers int       // responsible sync nodes with a live connection
    LocalPeers   int       // LAN peers sharing the space, live
    GlobalPeers  int       // internet-wide peers sharing the space, live
    State        SyncState
    P2P          P2PState  // LocalPeers + GlobalPeers summarized
}

type ObjectSyncStatus struct {
    ObjectId   string
    State      SyncState
    LastSyncAt time.Time
}
```

`SyncState` declares `Unknown`, `Offline`, `Syncing`, `Synced`, `Error`,
`PlanRequired`; the rollup produces all six (see Rollup). The peer counts
and `P2P` say who is connected.

`P2PState`: `NotPossible` (p2p disabled, no usable interface, or local
discovery switched off with no LAN peer known and no global layer),
`NotConnected`, `Connected` (a live LAN or global peer), `Restricted` (OS
denies local-network access), `Unknown` (no source wired).

Callbacks run synchronously on the dispatching goroutine, like
`Members().Subscribe` and `Service.Subscribe`. Keep them small or hand
off.

## Hook semantics

The per-space `Tracker` is passed to any-sync as
`commonspace.Deps.SyncStatus` and implements `syncstatus.StatusUpdater`:

```
HeadsChange  (treeId, heads)                     // local write (synctree.AddContent)
HeadsReceive (senderId, treeId, heads)           // pre-apply head update; ignored
ObjectReceive(senderId, treeId, heads)           // tree pulled from a peer
HeadsApply   (senderId, treeId, heads, allAdded) // post-apply
```

- `HeadsChange` → tree `Syncing`, pending = heads.
- `ObjectReceive` → tracks a new tree as `Syncing` with its heads pending.
- `HeadsApply` with `allAdded` from a responsible sender → drops the
  acknowledged heads; the tree is `Synced` once pending is empty.
- A tree fetched whole from a responsible peer counts as a
  `HeadsApply(allAdded=true)` for its heads, so a tree that only ever
  arrives by push still reaches `Synced`.
- A diff round against a responsible peer that reports zero new and
  zero changed trees marks every tracked tree `Synced`, except those that
  changed after the comparison finished, and anchors the space-level sync
  time. Trees in local storage that the tracker has never seen then read
  as `Synced` too. In a round with a peer that refuses this account's
  writes, withheld local trees count as changed, and a round that skipped
  the comparison marks nothing.

**Responsible senders** are the space's sync nodes plus the direct peers
(LAN and global) that share the space, so a space synced purely
peer-to-peer still reaches `Synced`.

**Excluded trees** — the ACL tree, the settings tree and the
`spaceIndex` object never count as pending. The `spaceIndex` row is still
part of `Total`.

## Rollup

- `Total` = rows in the per-space `objects` collection
  (`spaceobjects.Store.RegularObjectCount`); 0 while the space is not
  loaded.
- `Synced` = `Total − pending`, clamped at 0. A tree with no hook
  history counts as synced.
- `State` of a tracked space, first match wins:
  1. the network refuses this client's protocol version (nodeconf reports
     the handshake turned it away; a network that merely needs an update
     still syncs) → `Error`;
  2. no responsible node and no direct peer connected → `Offline`;
  3. network writes to the space need a sync grant the account lacks →
     `PlanRequired`. A space the account only reads, as a Reader or a
     guest, needs no grant;
  4. any pending tree → `Syncing`;
  5. a responsible sender confirmed the space's heads in this run
     (`LastSyncedAt` set) → `Synced`;
  6. else `Unknown`.

A space synced over the LAN alone is not `Offline`: its peers count. A
device that reached nobody never reads `Synced`, whatever it holds. A
space with no tracker reads `Unknown` with its peer presence filled in.

Trees a diff round finds missing on this device are not counted: until
pulled and applied they are in neither `Total` nor pending, so during a
first download a space can read `Synced` before all of it is here.

`Object(id)` returns the tree's tracked state. An untracked id reads
`Synced` if the loaded space stores its content (a non-deleted tree that
is not a selective-sync stub) and a zero-diff round has been seen,
otherwise `Unknown`.

## Sync completeness

`SpaceSyncStatus` is a display state. A caller that acts on "this device
stores every object tree the sync nodes store" — a server-side indexer
that deletes what no object references — uses `space.SyncCompleteness`,
reached by a type assertion on `Space`:

```go
sc := sp.(space.SyncCompleteness)
if err := sc.RunSyncRound(ctx, space.SyncQuorumAll); err != nil {
    // errors.Is(err, space.ErrSyncRoundIncomplete): not proven, try later
}
```

`RunSyncRound` runs one head-sync round and returns nil only when all of
these hold:

- The quorum of the space's responsible sync nodes took part.
  `SyncQuorumOne` uses the usual single node; `SyncQuorumMajority` and
  `SyncQuorumAll` dial every responsible node in parallel. A node that
  cannot be dialed, or whose comparison fails, takes no part.
- Every node that took part named no new and no changed tree. Trees
  that selective sync declines, and trees deleted on this device, do
  not count. A round that fetched or pulled a tree fails: the pull is
  asynchronous, so only the next round confirms it.
- The set of responsible nodes is the same before and after the round.
- `LocalSyncState().Settled()` holds after the round, for the same load
  of the space the round ran on.

`LocalSyncState` is one reading of the space's counters:

| Field | Meaning |
|---|---|
| `Loaded` | the space is loaded and not closing; otherwise the counters say nothing |
| `Syncing` | trees a round named and has not yet fetched, replayed or parked |
| `Parked` | trees that may be in storage without being in the projection |
| `ApplyGaps` | objects with a stored change that may be unapplied |

The counters are read in that order. A tree a round holds enters the
next counter before it leaves the previous one, so a reading never
misses one that moves between them. A tree counts as `Syncing` from the
moment a round receives its diff. A space whose sync job is closed is
not `Loaded`.

The counters cover the work of sync rounds only. They are zero while a
change that arrived outside a round is being replayed, and for a tree
that was stored before a crash and has not been replayed since.

An apply gap closes when the object's stored changes replay: on its next
inbound change, on its next local write, or on a read that opens it, such
as `PayloadsView.ListRows`. When the replay of a loaded object keeps
failing, its reads repeat it after a pause that grows from a second to a
minute.

The round compares object trees. The ACL and the key-value store sync
on their own and are not part of the result.

`RunSyncRound` proves what is stored. It does not prove that a stored
change is applied: `PayloadsInspector.InspectObjects` does, per payloads
tree (`PayloadsTreeInfo.Complete`). A caller that acts on rows runs the
round first and the inspection after it, and requires both.

## Components

`internal/syncstatus`:

- **Service** (per account; built in `anysyncx.New`, exposed as
  `App.SyncStatus()`). Owns one `Tracker` per space (lazy, `For`), the
  account-wide subscriber registry, and the wired sources: node ids,
  direct-peer ids, `Total`, local-tree lookup, peer counts, `P2P` state,
  network compatibility, sync grant.
- **Tracker** (per space). Per-tree state machine and per-object
  subscriber registry.
- **Rollup loop.** A tracker state change, peer-store change,
  discovery-possibility change, sync-grant change and change of the
  account's own role mark the affected spaces dirty; a new tracker is
  dirty at creation so the space's first rollup goes out to the
  subscribers present at that tick. A 1s tick drains the dirty set,
  recomputes each rollup, records it, and dispatches when it differs from
  the one recorded before (`LastSyncedAt` alone does not trigger an
  event). Rollups are recorded with or without a subscriber, so a late
  subscriber gets the next change, not the current state. Only tracked
  spaces are recorded and emitted; a dirty id with no tracker leaves
  nothing behind. A peer-store change is one source's space set changing.
  Offloading a space forgets its tracker and rollup.
- **Presence re-read.** Presence (peer counts, `P2P`, compatibility, sync
  grant) also moves with no tracker update. These arm a re-read:
  - a pool connection to a tree node or a direct peer opening or
    closing (any-sync's peer observer);
  - a new nodeconf configuration;
  - a global peer leaving the disabled tier;
  - a change of the sync grant or of the account's own role in a space;
  - a compatibility verdict that differs from the last tick's (it has
    no hook, so each tick reads it);
  - a rollup recorded for the first time or with its presence moved,
    which corrects a read that caught a connection mid-close.

  An armed re-read runs on the next two ticks with a subscriber: each
  re-reads the presence of every tracked space with a recorded rollup
  and dirties the ones that moved. The second tick covers a connection
  the pool publishes after the first read. With nothing armed, a tick
  with a subscriber re-reads every 30 ticks, which bounds how long a
  move with no event, such as a record ageing into the disabled tier,
  goes unseen.
- **Peer presence.** Counts use the non-dialing live-connection check
  (`pool.Pick` with a spent context), read at rollup time: a peer
  still being dialed is not connected and is not waited on.

## SDK vs middleware

| Concern                               | SDK | Middleware |
| ------------------------------------- | --- | ---------- |
| Hook ingestion, per-tree state        | ✓   |            |
| Debounced rollup, event dedupe        | ✓   |            |
| Peer presence                         | ✓   |            |
| Projection to wire (proto / JSON)     |     | ✓          |
| Replay to fresh client sessions       |     | ✓          |
| Cross-feature counters (files, etc.)  |     | ✓          |
