# Space lifecycle: one owner per space

A space's runtime (storage handle, commonspace, `spaceobjects.Store`,
watchers, sync job) has one owner: one space-cache entry builds it in its
load and closes it in its close. Offload, evict and create take the entry
exclusively. Models and results: `tla/lifecycle/`.

## Problem

Three registries hold parts of one space, each with its own state machine:

| Registry | Holds | State |
|----------|-------|-------|
| `anysyncx.storageProvider` | storage DB | refs, pending opens, delete claim, drain timeout |
| `anysyncx` space cache (ocache) | commonspace | loading, active, closing |
| `spaceimpl.Service` | Store, watchers, gap set | `stores`, `building` flight, `offloading` barrier, `closing` |

Each half creates the other on demand. The commonspace reaches the Store
through the registry (`GetTree` → `storeForSync`, which builds). The Store
reaches the commonspace through the cache (`loadObject` → `App.GetSpace`,
which loads, and pulls from the network when storage is missing).

Teardown is a script over the three registries. Every interleaving it lost
has its own compensation: the storage claim, the build flight, the offload
barrier, the pre-build check, the closed-store retry, the second
`EvictSpace`, the polling `EvictSpace` loop, the sync-job drain with its
resume function, the create-load retry token, the load scope.

Defects. A model config reproduces each of 1–7, 9 and 10; 8 follows from
the close order; 11–16 are read from the code. Phase 1 closes 7 for loads
(a space already loaded is not checked again), 12, and 13 on the paths
that create, load or delete a space. Phase 2 closes 1–3 and 9, and removes
the `Service` registry and the Store's own loads described above.

1. A `Get` that read the row and passed `GetSpace` before a delete builds
   a Store after the offload finished and reopens the swept collections.
   Plain `storeFor` runs no build check.
2. `Evict` removes the Store from the map before closing it; a concurrent
   `storeFor` builds a second Store over the same collections.
3. A subscriber pass that calls `Get` waits on the offload barrier while
   the offload waits for that pass in `Store.Close`.
4. A load runs on its first caller's context. A waiter retries an aborted
   load three times, then fails with a cancellation it did not cause.
5. Evict and Offload wait for a load in flight. A pull with no reachable
   node holds them until their context ends, and the space stays loaded.
6. A seeded create (derive, 1-1, inbound push) joins a pull in flight and
   waits for the network.
7. The tombstone is checked by callers before the load (`Get`, bootstrap,
   join loaders, read sync, file jobs), never by the load. A delete that
   lands after the check is missed; inbound push and the `App.GetSpace`
   calls inside the Store have no check.
8. `SDK.Close` closes Stores before the commonspaces stop taking inbound
   messages, so `Store.Close` waits on tree locks the sync handlers keep
   taking.
9. The retry set of trees stored but not materialized lives in the tree
   syncer of the loaded runtime. Evict and reload starts an empty set, and
   `Close` saves the catch-up watermark past those trees.
10. The deletion controller offloads on a row it read earlier and
    `OffloadSpace` does not read it again: a space re-added in between is
    swept.
11. `JoinGuest` stores a rotated guest key before it evicts the runtime. A
    failed evict is skipped on retry and the old key keeps running.
12. A storage file left by a killed create has content and no space
    collections: open fails on it and create refuses it.
13. `techspace.Service.Get` turns a failed row read into "space unknown".
14. A create right after a delete of the same space fails while the
    offload holds the storage claim.
15. Evict takes the Store without a barrier; an offload that starts then
    sweeps the collections while that Store still closes.
16. Wiring records a space as wired when its Store is already gone; the
    next load skips its watchers.

## Invariants

Safety:

- **One runtime.** At most one Store and one commonspace per space.
- **Nesting.** Callback registration ⇒ Store ⇒ commonspace ⇒ storage open.
  A callback always works in an open Store.
- **No use after sweep.** Nothing builds on, or writes to, a space's
  collections once its offload sweep starts.
- **No resurrection.** Once an offload holds the space, no load passes
  admission.
- **Safe delete.** The storage file is removed only with no handle open.
- **Clean shutdown.** After `Close` returns nothing is open and nothing
  opens.
- **No foreign abort.** A caller with a live context never receives another
  caller's cancellation.
- **No stale offload.** An offload never sweeps a space whose row is no
  longer deleted.
- **Watermark.** `Close` never saves a watermark past a tree that is in
  storage and not in the projection.

Liveness:

- Offload, Evict and Close end without the network.
- A seeded create ends without the network.
- A `Get` on a space with local storage ends.

## Design

### Runtime

The space-cache value is the whole runtime:

```go
type spaceRuntime struct {
    storage spacestorage.SpaceStorage // second reference, released last
    cs      commonspace.Space
    att     SpaceAttachment           // Store, watchers
    job     *syncJob
    ctx     context.Context           // cancelled at unpublish
}
```

`anysyncx` stays below `spaceimpl`; the upper layer supplies its part
through hooks:

```go
type SpaceHooks interface {
    // Admit refuses a load: SDK closing, row unreadable, unknown,
    // deleted or not accepted.
    Admit(ctx context.Context, spaceId string) error
    // Attach builds the per-space state over an opened commonspace.
    Attach(ctx context.Context, sp commonspace.Space) (SpaceAttachment, error)
}

type SpaceAttachment interface {
    TreeRegistry                           // SpaceRegistry without the spaceId argument
    Start(ctx, life context.Context) error // watchers; ctx is the load's, life the runtime's
    Close(drained bool) error              // drained: every gated call has left
}
```

`Start` runs under the load's context; what it leaves running (watchers,
seeding) lives under the runtime context.

Rules:

- **R1.** Only the load builds a runtime. No other code creates a Store,
  opens storage or starts a watcher.
- **R2.** Parts hold direct references. The Store gets the commonspace at
  construction and never calls `App.GetSpace`. A commonspace callback
  resolves the published runtime and never loads. A runtime is published
  last, when every part is built and started.
- **R3.** The load calls `Admit` first.
- **R4.** The load belongs to the cache, not to a caller. It runs under
  the cache's context and takes nothing from a caller's context.
- **R5.** Offload, evict and create run as exclusive sections on the entry.
- **R6.** The offload section reads the row again and leaves a space that
  is no longer deleted.
- **R7.** State that must outlive a runtime (the gap set, the retry set of
  parked trees) is keyed by space outside the cache. A runtime attaches to
  it at load; only an offload clears it.
- **R8.** A read-only storage reader never cancels a load.

### Load

1. `Admit`.
2. `NewSpace`: any-sync opens storage and pulls it when missing. The load
   scope releases what a failed `NewSpace` left open; the runtime takes a
   second storage reference of its own.
3. Enter the runtime in the callback table as not ready.
4. `Init`.
5. `Attach` (Store over the initialised commonspace).
6. `Start`, register the sync job.
7. Mark the runtime ready.

`NewSpace` returns a commonspace whose components are unset until `Init`
returns, and `Init` starts loops that call back before it returns. So
nothing reaches the runtime before step 7. A callback of the space's own
loops (tree manager, tree syncer) that arrives earlier waits for ready,
bounded by its own and the runtime's context, as it waits behind the cache
load today. An inbound RPC does not wait: a space that is not ready is not
served, as a space that is not registered is not served today.

A load that fails or is cancelled before step 3 releases its storage
references. After step 3 it runs the close sequence.

### Close

1. Unpublish and cancel the runtime context. New callbacks fail with
   `ErrSpaceClosing`; sync passes and in-flight callbacks abort.
2. Wait for in-flight callbacks, for a bounded time: one that ignores
   its context finds a closed Store and fails.
3. Close the sync job, the space's pubsub subscriptions and global-p2p
   registration, then the commonspace. This releases the commonspace's own
   storage reference; the runtime's second one keeps the file open.
4. Close the attachment: watchers and the seeding goroutine (joined), then
   the Store. On SDK close it then saves the catch-up watermark when
   step 2 saw every callback leave, the space is caught up and its
   parked set and gap set are empty.
5. Release the runtime's storage reference.

`GetSpace` and `PickSpace` return the runtime the cache holds: one that
its load has built but not returned is still the cache's to close. For a
runtime that is closing `GetSpace` fails
with `ErrSpaceClosing` and `PickSpace` reports no space, instead of
waiting: the close may be waiting for the caller (a pass inside the Store
that resolves its own space). `GetSpace` waits for a load or a section;
`PickSpace` waits for a load only, and reports no space for an id a
section holds.

### Callbacks

The registered-spaces map of `spaceSyncHandler` becomes the callback table:
space id → runtime, entered before the commonspace initialises and served
once published. `treeManagerAdapter`, the tree syncer and the stream
handler resolve through it. A callback's miss is `ErrSpaceClosing`,
reported as a closed space, never as "tree absent". An entry point takes
the runtime's in-flight gate for the duration of the call and runs under
the runtime context; the stream `HandleMessage` only queues its update,
which the commonspace applies under the stream's context. For every handler that resolves a space (`ObjectSyncRequestStream`,
`HeadSync`, `SpacePull`, `StoreDiff`, `StoreElements`, the stream
`HandleMessage`, `SyncSpaces`, the resync kick) the call is the whole
handler: a gate held only inside `GetTree` is released before the handler
takes the tree lock.

### Admission

`Admit` is the only guard on the load path. A load is shared by its
callers, so admission depends on shared state only, never on who started
the load. It refuses when:

- the SDK is closing;
- the row cannot be read (the error is returned, not turned into "unknown");
- the row is absent and no operation vouches for the space (the tech
  space is exempt);
- the row carries the account-wide tombstone;
- the row is deleted in a way the account can undo (1-1, guest, ended
  join), or `MaterializeBlock` blocks it, and no operation vouches for
  the space.

The join loaders load on purpose while the row still says otherwise: an
accepted join whose row is `joining`, an ended join the ACL grants after
all, an accepted invite whose flip failed. The flip to active follows a
successful load. Each takes a vouch for the id around its load: an
in-memory, counted set on the hooks object. A crash loses the set; the
boot pass starts the loaders again from the rows as today.

The guest-key resolver of the load reads the row with `Lookup` too: a
failed read fails the load instead of opening a guest space as the
account.

`techspace.Service.Get` drops the `Lookup` error. `Admit` and the public
calls that create, load or delete a space call `Lookup`; the join
controller and the boot pass call `Get` and run again on their next pass.

### Exclusive sections

`Exclusive(id, fn)` takes the entry at once: a load in flight is cancelled
and awaited, a loaded value is closed, then `fn` runs while the id cannot
load. Callers of `Get` wait and load afterwards.

- **Offload**: write the tombstone, then `Exclusive(id, sweep collections,
  clean file state, delete the storage file)`. The section reads the row
  first and returns when the space is no longer deleted. The delete-driven
  path also reads the row before the section, so a space that is back
  keeps its runtime; one re-added between that read and the section is
  closed once and loads again. A shutdown ends the section between sweep
  chunks and leaves the storage file as the retry marker, as a failed
  sweep does. The storage delete refuses a store something still holds.
- **Evict**: `Exclusive(id, nil)`.
- **Create** (derive, 1-1, the tech space): `LoadSeeded`, which is an
  `IfAbsent` section of `prepare`, then `Get`. The section asks `Admit`
  (a tombstoned space gets no storage) and builds the storage from the
  seed when the space has none. The section cancels a pull in flight; a
  loaded space is returned as it is and the body does not run; one that
  closed in between takes the section again. Derive and 1-1 also
  write their row in the section, storage first: a crash leaves no active
  row without storage, and the watchers the load starts find the row. A
  loaded 1-1 keeps its runtime: its row is written while the runtime is
  held open, which a close of the space, and so an offload's section,
  waits for within the close's bound for in-flight callbacks. The derived
  flag of a loaded derived space is set outside.
  `Create` mints a random id and builds its storage before anything can
  name it.
- **Inbound push**: `Admit` first. A stored space takes a plain load
  and the payload is ignored; otherwise `LoadSeeded` with the checked
  payload. It never writes a row: a peer cannot make a space known or
  accepted.
- **Re-add** of a deleted space: a 1-1 as a create above; a guest in
  `Exclusive(id, write the row back)`. These un-deletes happen inside a
  section or under the runtime's gate, so the offload's row read is
  atomic against them, within the close's bound for the gate. The join loaders flip their row after a vouched
  load.
- **Guest key rotation**: `Exclusive(id, store the new key)`. The runtime
  is closed before the key changes; a failed attempt leaves the old key.
- **Readers** of storage outside the runtime (discovery keys,
  `SpaceRegister`): a loaded space is read through the runtime under its
  in-flight gate; an absent id is held without preempting while the file
  is read. A load in flight is never cancelled: `SpaceRegister` waits for
  it, a discovery-key lookup skips the space and a load that succeeds
  triggers the next lookup.
- The row read in the offload belongs to the delete-driven path. A host
  may offload a live space; `OffloadSpace` itself sweeps unconditionally.

Storage create is crash-safe: a create commits every collection in one
transaction, so a killed create leaves a file with content and no
collection. The open that finds such a file removes it: the space is no
longer counted as stored. That load fails without a pull; a seeded load
runs its section once more and builds the storage, and later plain
loads treat the space as not stored. The tech space's first load is
seeded, so a file left by a killed first boot is built again locally.

A `spaceImpl` handle keeps the Store of the runtime it came from: after
that runtime closed a call on the Store fails, a members watcher stays
stopped, a members query and `WaitIndexSynced` fail, and every other call
that resolves the commonspace loads the space again: the ACL calls, the
write and ownership checks, `Objects().Delete`, payload keys, `SyncHeads`,
`TreeHeads`. A new `Get` returns a live handle or `ErrSpaceDeleted`.

### Shutdown

1. Set closing: `Admit` and sync-job registration refuse.
2. Cancel and join the SDK loops that start loads (bootstrap, follower,
   join, deletion, inbox, read sync, files).
3. Close user-space runtimes in parallel, each in the order above, and
   cancel the loads in flight. The watermark is saved inside the close,
   after the commonspace stops: before that an inbound push can still
   store a tree that is neither applied nor parked yet.
4. Close the tech-space runtime.
5. Close the any-sync app, the storage provider, the DB.

The tech space is a runtime with its own attachment. It loads first, is
never evicted or offloaded, and closes last.

## Cache (any-sync `app/ocache2`)

Both caches, spaces and objects, are an `ocache2.Cache[K, A, V]`: typed
keys and values, per-key FIFO ownership, no value pinning.

```go
// Get returns the value or joins the one load of key. A load runs on a
// goroutine of the cache, under the cache's context, with the input of
// the Get that started it. It is cancelled when its last waiter leaves,
// by an Exclusive or IfAbsent section, and by Close; a Get that waited
// on a load a section cancelled loads again.
Get(ctx context.Context, key K, input A) (V, error)

// Section runs fn while it owns key; a non-zero result of fn becomes
// the key's value. The mode says what it does with what it finds:
//   Exclusive  cancels a load in flight and closes a loaded value
//   IfAbsent   cancels a load in flight, returns a loaded value (fn does not run)
//   IfIdle     waits for a load in flight, returns a loaded value
//   TryIfIdle  IfIdle that fails with ErrBusy instead of waiting
Section(ctx context.Context, key K, mode Mode, fn func(ctx context.Context) (V, error)) (value V, ran bool, err error)
```

`Peek` reads a key without waiting. `Pick` waits for a load in flight
without starting one, and never for a section. `Close` cancels the
loads, closes the values and waits for both until its context ends;
then it returns `ErrIncomplete` and the rest finishes in the background.

An `IfIdle` section is the reader's hold of an absent id: it does not
cancel a load in flight.

A caller's context can carry a transaction (any-store keeps it there), so
a load inherits no caller values: what it needs comes as its typed input.
The space load needs none once create seeds storage in its section. The
object load takes its creation payload and the peer its caller's context
names, the one a missing tree is fetched from.

A load does not end with the Get that started it: a caller whose context
ended has left a load that may still be running. Whatever must not
overlap a load closes the cache and waits: `Store.Close` does, without
a bound; `App.Close` gives up after 30 s.

A load lasts while any caller waits for it, so the object load bounds
the fetch of a tree the storage does not hold: a caller with no deadline
would keep a fetch from a silent peer alive. The replay of a fetched
tree is not bounded.

A value's `Close` error skips the body of the `Exclusive` section that
took it, so the runtime logs its close error and returns none.

`commonspace` `sync` close: `requestManager.Close` is empty and
`syncService.Close` only closes the receive queue, so handlers outlive
`Space.Close`. Closing must cancel and await them. This bounds runtime
close; safety does not depend on it, because `Store.Close` waits for a
running handler on the tree lock. A handler that outlives `Space.Close`
could store a change before the watermark is read, without applying it.

What these do not fix: a Store built outside the cache entry, callbacks
that load, admission, shutdown order. Those are SDK composition; the
as-is model reaches defects 1–3 without touching the cache.

Per-id exclusivity cannot live above the cache. A lock taken around
`Remove` either deadlocks with a load that waits for the lock, or leaves a
window between `Remove` and the lock in which a new load starts; closing
that window needs a polling `EvictSpace`.

## What goes away

| Code | Replaced by |
|------|-------------|
| `Service.stores`, `building`, `offloading`; `storeOnce`, `storeOnceCtx`, `storeForSync`, `runBuild`, `waitStoreBuilds`, `awaitBuildLocked`, `awaitOffloadLocked`, `waitOffloads` | the cache entry |
| `checkSpaceStoreBuild`, `canRetryClosedStore`, `isClosingOrOffloading`, row checks in bootstrap, read sync and file jobs | `Admit` |
| `beginOffloadRuntime`, `takeSpaceRuntime`, `deleteSpaceRuntimeLocked`, `evictSpaceActors`, the second `EvictSpace` in `closeSpaceRuntime` | runtime close |
| duplicate-watcher and offload re-checks in `ensureSpaceIndexWiring` | `Start` runs once per runtime |
| polling `EvictSpace`, `drainForEvict` and its resume function | `Exclusive` |
| `ClaimSpaceStorage`, `storeClaim`, the deleting entry state, the drain timeout | `Exclusive` and the runtime's own storage reference |
| `GetSpaceCreating` with its load token and retries, the create description on the load's context | `LoadSeeded` |
| the six `App.GetSpace` calls in `spaceobjects` | the commonspace reference |

The load scope stays: any-sync's `NewSpace` and pull return an error
without closing a storage they opened.

## Phases

Each phase ships alone and leaves the tree green.

1. **Admission and storage safety.** `Admit` in the space loader with the
   vouch set; `Lookup` errors returned on the paths that create, load or
   delete; inbound push goes through the same gate and is refused while
   no gate is wired; crash-safe storage create. Derive and 1-1 still
   write the row after the load in this phase, so they vouch for the id
   for the duration of their create; from phase 4 the vouch covers only
   the section's own admission. Done when a
   deleted, unknown or unaccepted space fails to load from every entry
   point, and a killed create leaves a space that loads.
2. **Single owner.** `Attach`/`Start`/`Close`; the Store takes the
   commonspace; the runtime is published last; callbacks resolve the
   published runtime; handlers hold the gate for the whole call; pubsub
   and seeding close with the runtime; the watermark is saved inside the
   close; gap set and parked set keyed by space
   outside the runtime; sync-job registration refuses after closing.
   The storage claim and `EvictSpace` stay. Done
   when `Service` holds no per-space runtime map and defects 1–3 and 9
   have regression tests.
3. **any-sync.** Cache-owned loads and per-id sections (`app/ocache2`),
   with tests for each entry state. Independent of phases 1–2.
4. **Exclusive sections.** Offload, evict, create, re-add, guest key
   rotation and storage readers move onto phase 3; the delete-driven
   offload reads the row in its section. The claim, the polling
   loop, the drain and the create token are deleted. Done when an offline
   derive ends while a pull of the same space is in flight, Evict ends
   with no reachable node, and a 1-1 created right after its delete
   succeeds.
5. **Shutdown.** The order above, parallel runtime close, `sync` close
   that cancels and awaits its handlers (any-sync), a bound on the wait
   for calls inside a closing runtime. Done when `Close` ends
   within a fixed bound with every node unreachable and a sync round in
   flight.

Not part of this plan, listed as separate tasks: the files queue waiting
for a cancelled attempt before an offload deletes file data, `Space.TryClose` against
`BuildTree` (dormant while spaces have no TTL), concurrent `Track`, the
join controller's boot pass, discovery and pool close latency, the
any-sync close deadline across an OS suspend.

## Verification

`tla/lifecycle/README.md` lists configs, commands and state counts.

- `SpaceLifecycleAsIs.tla` reaches defects 1–3 in the current teardown.
- `SpaceRuntime.tla` holds every invariant and liveness property above
  under offload, evict, shutdown, a seeded create that may re-add a
  deleted space, cancelling callers and callbacks that park trees, with
  the network up and down.
- With one rule switched back (`AdmitInLoad`, `Detached`, `CancelLoads`,
  `RecheckRow`, `SessionState`) the same model reaches defects 4–7, 9 and
  10. No rule is redundant.
- The model covers the tombstone part of admission. The unknown and
  unaccepted rows, the vouch set and crash-safe storage create are not
  modeled.

Defects 1–3 and 9 have regression tests:
`TestLifecycle_GetRacingOffloadLeavesNoStore`,
`TestLifecycle_EvictRacingLoadsKeepsOneStore`,
`TestLifecycle_StorePassCallingBackDoesNotDeadlock`,
`TestParkedTrees_SurviveEvictAndReload`.

Each model trace becomes a deterministic test in its phase.

## Open questions

- `commonspace.Space.Close` has three waits with no deadline (headsync
  loop, settings tree lock, ACL lock). They end when in-flight handlers
  end, which the runtime context cancels where the handler honours it.
  `BuildTree` checks cancellation only on entry.
- Idle eviction of spaces becomes safe with a single owner and keeps the
  gap set and parked set; whether hosts switch an idle offload to an evict
  is a separate decision. Measured offline at this head: an idle
  loaded space costs about 0.77 MiB of resident memory when empty,
  0.79 MiB with 200 objects and 2.3 MiB with 2,000, plus 7 goroutines and
  5 file descriptors. An evict returns 0.57 MiB (1.4 MiB at 2,000 objects)
  and every descriptor and goroutine. About half of the empty-space cost
  is the space storage handle, held outside the Go heap; each further
  storage read connection adds about 131 KiB and 2 descriptors, up to 8
  per space (the run had one). At 35 spaces an evict of every space saves
  about 20 MiB, against fixed costs of 64 MiB (storage page pool) and up
  to 128 MiB (`sdk.db` page buffer). Not measured: spaces above 2,000
  objects, a connected network, a phone.
- The object cache inside a Store closes values other callers still hold
  (`object: closed` between `Get` and a write).
- Boot loads spaces one at a time and list endpoints wait on loads. With
  independent per-space loads both can change; neither is part of this
  plan.
