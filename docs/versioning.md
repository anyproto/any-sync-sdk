# Versioning & Re-indexing

The any-store state is derived: every object's rows are its tree replayed
through the registered handlers. When handler logic changes, rows already
on disk can be wrong. Versioning detects that and rebuilds them, and keeps
an older SDK from writing to an account a newer one has already shaped.

## Version counters

| Counter | Scope | Stored in | On mismatch |
|---|---|---|---|
| `HandlerVersion` | dataset registration, this device only | the object's `_meta.hv` (touched datasets only) | wipe and replay the object |
| `FormatVersion` (`fv`) | dataset wire format (`>= 1`) | the change (`fv >= 2`; omitted = 1) + `_meta.uv` | outdated peer applies known ops and records `uv[dataset] = supportedFV`; post-update `FormatVersion > uv[dataset]` wipes and replays the object |
| `ProtoVersion` (`p`) | CRDT wire envelope / codec (`>= 1`) | the change (`p >= 2`; omitted = 1) + `_meta.uv["*"]` | outdated peer skips newer-`p` change in-tx and records `uv["*"] = SupportedProtoVersion`; post-update rebuild replays the object |
| `SchemaRev` | runtime dataset registration | the registration | evict and rebuild the controller, no replay |
| `DataVersion` (`v`) | runtime schema refs (`<typeId>:<shortId>[;...]`) | the change (omitted when none, except `PreserveDataVersion` barrier datasets like `crdtVersion`, which always ship in baseline wire form keeping `v` and omitting `p` and `fv`) | a peer parks the change in `_detached` until it has the referenced schema definitions |
| `space.CRDTVersion` | account | a tech-space system record | `Open` refuses; at runtime the account turns read-only |

`Space.Reindex(ctx, objectId)` forces a whole-object rebuild under `tree.Lock`, and `Space.Health(ctx)` / `Space.ObjectHealth(ctx, objectId)` expose unsatisfied `_meta.uv` marks alongside parked `_detached` counts read-only.

## Handler version

`handler.Dataset.HandlerVersion` (`crdt.HandlerReg.Version`; zero means 1)
is the version of a dataset's apply logic. A dataset served by the generic
schema handler (nil `Handler`, or a module without a bespoke handler)
persists `crdt.ComposeVersion(SchemaHandlerVersion, HandlerVersion)`, so a
bump on either the SDK side or the consumer side rebuilds it.

Bump `HandlerVersion` when a handler change makes rows already on disk
wrong: a derived field with a new shape, a stamp computed differently.
`HandlerVersion` never leaves the device; wire format changes bump
`FormatVersion` (`fv`) instead, while `DataVersion` carries runtime
`<typeId>:<shortId>` schema refs (plus static labels on `PreserveDataVersion`
barrier datasets such as `crdtVersion`).

One registration serves each dataset name, so a new handler version
replaces the old one outright.

### Detection

Every apply persists dataset→version on the object's `_meta` row. A
Controller reports a dataset stale when the stored version differs from the
registered one, in either direction: a downgrade rebuilds too. A dataset the
object never wrote has no stored version and never triggers a rebuild. A
stored version for a dataset the Controller does not register is ignored,
because a replay would not reproduce those rows.

An SDK that looks up a change's author in the loaded tree alone builds wrong
rows from a tree with snapshots. When a space's store first opens, every object whose
tree is loaded from a snapshot gets stored version 0 for its datasets, which
no handler registers, so its rows are rebuilt once.

The comparison is per (object, dataset); the rebuild is per object, because
one tree carries every dataset of the object and a replay re-applies all of
it.

### Rebuild

The rebuild always wipes and replays. The DAG is the source of truth, so
replaying it needs no per-version migration code.

- **Lazy, per object.** The rebuild runs inside the object's cache load,
  before the object reaches any caller, on a path that opens the tree
  anyway. A large object's first load pays the full replay.
- **Converged by a background sweep.** Lazy rebuilds alone would leave the
  per-space `objects` collection mixing rows built by the old and the new
  handler while some objects stay unopened, and a sort or filter over a
  rebuilt field would read both shapes. When a space store starts, a paced
  sweep loads every object the `_meta` scan reports stale. Nothing waits on
  it; a store with nothing stale pays one scan.
- **Crash-safe.** The rewound watermark is persisted before the wipe, and
  the stored versions stay stale until a replay re-applies something, so a
  crash mid-way rebuilds again on the next load. Once the replay has
  stamped versions, an interruption (a crash, or the sweep cancelled at
  shutdown) leaves the rebuild marked in flight on the `_meta` row; the
  next load resumes the replay from the persisted watermark and finishes
  the restore.
- **Not a deletion.** No `del` stamp and no Removed events: a `del` stamp is
  sticky and would evict the object from every consumer index. Live query
  subscriptions are not told about the wipe, so a window keeps its rows and
  sees the replay as one `updated` delta per change, with intermediate
  partial docs, converging when the replay ends.
- **Consumer cursors stay valid.** applySeq keeps climbing across a rebuild
  (the allocator seeds past the space's high-water mark), so a re-applied
  row surfaces as changed again. Only a wiped sdk.db, or an offload of
  the space, restarts the axis at zero, which mints a new space
  `Generation`.
- **Local-scope values survive.** They never entered the DAG, so no replay
  reproduces them. They are captured before the wipe, persisted in chunked
  `_reindex_local` rows in the same `WriteTx` as the watermark rewind, and
  re-applied after the replay (uncapped). An interrupted rebuild restores from
  the persisted chunks, which are cleared once the restore has run. Account-scope values need no capture
  (the account mirror replays its carrier records when the row
  re-materializes), and neither do read-tracking flags (the materializer
  recomputes them from unread entries).
- **Type objects keep remote changes.** Wiping a type object drops its
  `shortIds` / `properties` / `datasets` collections, so the registry reads
  empty until the replay restores them. A remote change for that type
  arriving in the window fails the DataVersion gate's `KnownShortIds` lookup
  and is parked, then drained once the definitions are back. Local writes in
  the window see a transient `type_unknown` rejection.
- **Read state is untouched.** Replaying every change would mark the whole
  object unread; read classification is suppressed for the duration, as
  during a first-sight restore.
- **History re-indexes lazily.** The per-object history rows go with the
  wipe and the object is marked stale, so the history backfill rebuilds
  them.

### Flow

```
DB open (`crdt.UpgradeBaseline`):
  0a. On an existing DB lacking `_meta._crdt_baseline` (`v = CurrentCRDTBaseline`),
      drops legacy `_meta` indexes and derived `*__detached` / `_history_*`
      collections first, then in one WriteTx marks every non-deleted per-object
      `_meta` row with `uv["*"] = 0` and stamps `_crdt_baseline` so the sweep
      rebuilds legacy objects once (if interrupted before that commit, the next
      open repeats the drops).

Controller construction (crdt/reindex.go):
  1. LoadAndSeedMeta reads stored `_meta.hv` and `_meta.uv` maps
  2. staleDatasets() + StaleUpgradeMarks() check `hv != registered` and
     `uv[key] < currentSupportedVersion` (`"*"` against `SupportedProtoVersion`,
     dataset keys against registered `FormatVersion`)
  3. Stale names hang off the Controller as its re-index verdict

Space store start (spaceimpl/attachment.go::Start):
  0b. StartReindexSweep: scan _meta for this space's stale objects (`hv`, `uv`,
      or interrupted rebuild flags) and load them in the background, paced

Object load (spaceobjects/reindex.go, spaceobjects/store.go::loadObject):
  4. Capture local-scope leaves (per-object datasets by declared field,
     the shared objects row also by per-property scope from the registry),
     or, for a rebuild already in flight, take the leaves persisted by
     the earlier attempt
  5. ResetForReindexWith: AddSeq watermark to 0 (applySeq stays), clear
     `_meta.uv` marks, unpark any `_detached` rows, and persist captured
     leaves into chunked `_reindex_local` rows in one WriteTx before
     anything is wiped
  6. Wipe the object's row in each shared collection, every
     `<objectId>_*` collection, the space-level history rows
  7. ColdRestore replays the tree through the current handlers
     (read classification suppressed; any change still ahead of this build
     re-records its `_meta.uv` mark)
  8. Restore the captured local values via LocalSet; stamp the current
     handler versions and clear the in-flight state
     (PersistVersionsWithDeferred)

A load that finds the in-flight mark with versions already current skips
4–6 and runs 7–8 from the persisted watermark.
```

## Runtime dataset schemas

Runtime-defined datasets (docs/user-datasets.md) change without a replay:

- **SchemaRev** is a fingerprint of the compiled declaration, stamped on
  each registration. A resident Controller whose rev differs from the
  catalog's is stale and is evicted and rebuilt on first touch. Schema
  evolution is additive, so a rebuilt registration only applies future
  changes differently and never recomputes stored rows.
- **Unknown-dataset parking.** Changes for a dataset with no registration
  park in `_detached` and drain once one exists (crdt-spec.md §8.2), so
  a newly added handler needs no wipe for changes that arrived early.

## CRDT version mark

`space.CRDTVersion` (`internal/techspace/crdtversion.go`) is an account-wide
compatibility gate, not a rebuild trigger. The tech space's index object
carries one system record (dataset `crdtVersion`, record `crdtVersion`,
field `version`) naming the newest CRDT data-model version an SDK has
written this account with. The handler keeps it monotonic on every replica:
a lower value is dropped on apply, so devices racing to stamp it converge on
the maximum.

- **At `Open`**, after the tech space is up: a mark above the SDK's version
  refuses with `space.ErrCRDTVersionNewer` (`space.CRDTVersionNewerError`
  carries both numbers) and touches nothing else. Below or absent, the SDK
  raises the mark in one synced write.
- **At runtime**, a newer mark arriving through sync (a restore on a device
  with an older SDK, a second device upgraded first) makes the account
  read-only: every user-authored synced write, tech space included, fails
  with the same error, reads keep serving, and `SDK.CRDTVersion()` reports
  `{Supported, Stored, Newer}` so the embedder can show "upgrade required".

Bump `space.CRDTVersion` when a release writes data the previous release
cannot read or would corrupt by writing: a storage-model change, not a
handler-logic fix (that is `HandlerVersion`). The gate protects only
releases that carry it.

## Per-space inbound wire gate

Shared and 1-1 spaces cross accounts, so an older SDK can observe changes
authored by a collaborator on a newer release without the account's own
`crdtVersion` moving. Every CRDT wire envelope stays an `anyenc` object
carrying `p` (omitted when 1), so `p` is the sole forward protocol signal;
bytes that fail to parse as an `anyenc` object (corrupt payloads, settings
protobuf records) skip without recording an upgrade mark so a malformed
change cannot permanently lock a space.

When an inbound or drained `anyenc` change carries an explicit newer wire
signal (`p > SupportedProtoVersion` or `fv > SupportedFormatVersion`), the
older SDK skips the change, records the unsatisfied version mark (`_meta.uv`)
on both the object's `_meta` row and the device-local `space:<id>` `_meta`
row, mirrors `upgradeRequired` (`ScopeLocal`) onto the space's tech-space
row (`SpaceInfo.UpgradeRequired`), and refuses synced writes in that space
with `space.ErrCRDTVersionNewer` (`CRDTVersionNewerError.SpaceId` set) while
leaving untouched spaces writable. Upgrading to a release that satisfies the
recorded marks clears `upgradeRequired` and unlocks the space automatically.

- **Residual writer risk.** An authorized writer who deliberately authors a
  reachable `anyenc` envelope with an unreachable `p` (e.g. `p: 99`) locks
  that space read-only for every replica until a build supporting `p` exists.
- **Nesting depth.** Local writes cap combined path and payload nesting at
  `MaxLocalNestingDepth` (64). Inbound replay enforces only `any-store`'s
  511-level storage ceiling (classified as `crdt.ErrInvalidChange` with full
  transaction/savepoint rollback); releases whose internal `_ver` metadata
  layout differs (such as hashed `_ver` nodes on declared arrays) can differ
  by a couple of levels near the 511 ceiling, well above the 64 local cap.

## Source files

- `internal/crdt/reindex.go`: stale detection, rewind, version stamping
- `internal/spaceobjects/reindex.go`: capture, wipe, restore, sweep
- `internal/spaceobjects/store.go`: `loadObject` drives the sequence
- `internal/object/object.go`: `ColdRestore` / `replayLocked` replay the
  tree from the rewound watermark
- `internal/techspace/crdtversion.go`: the CRDT version mark
- `e2e/reindex_test.go`: bump, rebuild, no rebuild without a bump
