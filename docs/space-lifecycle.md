# Space lifecycle

A space's runtime (storage handle, commonspace, `spaceobjects.Store`,
watchers, sync job) has one owner: one space-cache entry builds it in its
load and closes it in its close. Offload, evict and create take the entry
exclusively. Models: `tla/lifecycle/`.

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

The space-cache value is the whole runtime: the commonspace, the upper
layer's attachment (Store, watchers), the sync job, a storage reference of
its own that is released last, and a context that ends when the close
starts.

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
`goAfterOpen`) lives under the runtime context.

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
7. Mark the runtime ready, unless the load was cancelled.

`NewSpace` returns a commonspace whose components are unset until `Init`
returns, and `Init` starts loops that call back before it returns. So
nothing reaches the runtime before step 7. A callback of the space's own
loops (tree manager, tree syncer) that arrives earlier waits for ready,
bounded by its own and the runtime's context. An inbound RPC does not
wait: a space that is not ready is not served.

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
4. Close the attachment: watchers and the `goAfterOpen` goroutines
   (joined), then the Store. On SDK close it then saves the catch-up watermark when
   step 2 saw every callback leave, the space is caught up and its
   parked set and gap set are empty.
5. Release the runtime's storage reference.

`GetSpace` and `PickSpace` return the runtime the cache holds: one that
its load has built but not returned is still the cache's to close. For a
ready runtime that is closing `GetSpace` fails with `ErrSpaceClosing` and
`PickSpace` reports no space, instead of waiting: the close may be waiting
for the caller (a pass inside the Store that resolves its own space).
`GetSpace` waits for a load or a section; `PickSpace` waits for a load
only, and reports no space for an id a section holds.

### Callbacks

The callback table maps a space id to its runtime. An entry is made
before the commonspace initialises and served once published.
`treeManagerAdapter`, the tree syncer and the stream handler resolve
through it. A callback's miss is `ErrSpaceClosing`, reported as a closed
space, never as "tree absent". An entry point takes
the runtime's in-flight gate for the duration of the call and runs under
the runtime context; the stream `HandleMessage` only queues its update,
which the commonspace applies under the stream's context. For every
handler that resolves a space (`ObjectSyncRequestStream`, `HeadSync`,
`SpacePull`, `StoreDiff`, `StoreElements`, the stream `HandleMessage`,
`SyncSpaces`, the resync kick) the call is the whole handler: a gate held
only inside `GetTree` is released before the handler takes the tree lock.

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
boot pass starts the loaders again from the rows.

The guest-key resolver of the load reads the row with `Lookup` too: a
failed read fails the load instead of opening a guest space as the
account.

`techspace.Service.Get` drops the `Lookup` error. `Admit` and the public
calls that create, load or delete a space call `Lookup`; the join
controller and the boot pass call `Get` and run again on their next pass.

### Exclusive sections

`WithSpaceClosed(ctx, id, fn)` takes the entry at once: a load in flight
is cancelled and awaited, a loaded value is closed, then `fn` runs while
the id cannot load. A `GetSpace` that finds the runtime closing fails with
`ErrSpaceClosing`; any other waits and loads afterwards.

- **Offload**: write the tombstone, then in `WithSpaceClosed` sweep
  collections, clean file state, delete the storage file. The section
  reads the row first and returns when the space is no longer deleted.
  The delete-driven path also reads the row before the section, so a space
  that is back keeps its runtime; one re-added between that read and the
  section is closed once and loads again. A shutdown ends the section
  between sweep chunks and leaves the storage file as the retry marker, as
  a failed sweep does. The storage delete refuses a store something still
  holds.
- **Evict**: `EvictSpace`, the same section without a body.
- **Create** (derive, 1-1, the tech space): `LoadSeeded`, which is an
  `IfAbsent` section of `prepare`, then `GetSpace`. The section asks `Admit`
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
- **Re-add** of a deleted space: a 1-1 as a create above; a guest writes
  its row back in `WithSpaceClosed`. These un-deletes happen inside a
  section or under the runtime's gate, so the offload's row read is
  atomic against them, within the close's bound for the gate. The join
  loaders flip their row after a vouched load.
- **Guest key rotation**: `WithSpaceClosed` stores the new key. The runtime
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
The space load needs none: create seeds storage in its section. The
object load takes its creation payload and the peer its caller's context
names, the one a missing tree is fetched from.

A load does not end with the Get that started it: a caller whose context
ended has left a load that may still be running. Whatever must not
overlap a load closes the cache and waits: `Store.Close` does, without
a bound; `App.Close` gives up on a load after 30 s. It waits for a loaded
space to close without a bound.

A load lasts while any caller waits for it, so the object load bounds
the fetch of a tree the storage does not hold: a caller with no deadline
would keep a fetch from a silent peer alive. The replay of a fetched
tree is not bounded.

A value's `Close` error skips the body of the `Exclusive` section that
took it, so the runtime logs its close error and returns none.

## Models and tests

`tla/lifecycle/README.md` lists the models, configs, commands and state
counts.

- `SpaceRuntime.tla` holds every invariant and liveness property above
  under offload, evict, shutdown, a seeded create that may re-add a
  deleted space, cancelling callers and callbacks that park trees, with
  the network up and down.
- With one rule switched off (`AdmitInLoad`, `Detached`, `CancelLoads`,
  `RecheckRow`, `SessionState`) the model breaks an invariant: no rule is
  redundant.
- The model covers the tombstone part of admission. The unknown and
  unaccepted rows, the vouch set and crash-safe storage create are not
  modeled.

Regression tests: `TestLifecycle_GetRacingOffloadLeavesNoStore`,
`TestLifecycle_EvictRacingLoadsKeepsOneStore`,
`TestLifecycle_StorePassCallingBackDoesNotDeadlock`,
`TestParkedTrees_SurviveEvictAndReload`.
