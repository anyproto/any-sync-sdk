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
  crash mid-way rebuilds again on the next load. The object's collections
  drop in one transaction with the mark that records the wipe: a drop that
  fails aborts the rebuild with every collection in place. Once the replay
  has stamped versions, an interruption (a crash, or the sweep cancelled at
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
- **Definitions stay readable.** A type, a collection and the space's index
  object hold definitions other objects read on every apply, and the wipe
  drops their `shortIds` / `properties` / `datasets` collections. Before
  the wipe the registry captures the object's property definitions and
  shortIds and the store captures its compiled parts; they answer until
  the rebuild finishes, and the runtime catalog keeps the type's compiled
  datasets for the same span. A consumer sees the definitions the object
  held before the rebuild: a remote change for the type applies, a local
  write is validated and stamped against them, `TypeParts` and
  `DatasetDefs` list the parts and datasets, and nothing parks for the
  rebuild.
  The object's own replay reads the collections it rebuilds. A change to
  one of its own runtime datasets (`<typeId>_<key>`) is gated per dataset
  against the definitions the replay has compiled so far: it applies when
  the replay holds the dataset at the schema revision the object's
  controller was built with, and parks otherwise. A record written before
  its dataset's last definition change therefore parks and drains after
  the replay, and a later change of that dataset waits behind it. The
  catalog takes the replayed definitions when the rebuild finishes,
  whether or not the load's caller is still there. A rebuild that fails
  keeps the captured view; the sweep runs it again after a delay that
  doubles up to a minute.
  The captured view covers the registry, the catalog and the compiled
  parts. `Types().Properties`, `PatchProperty` and `RemoveProperty` read
  the live collection and answer empty or not found during the wipe, and
  so do the same calls on `Collections()`, which go through them;
  `Store.Classify` answers unknown for a definition whose row the wipe has
  dropped. `RemovePart` and `RemoveDataset` wait for the rebuild.
- **A cut definition rebuild finishes first.** The captured view lives in
  memory. The rewind lists the object under `rd` on the `space:<id>`
  `_meta` row and the final stamp unlists it. A store that opens with a
  listed object finishes that rebuild before it starts background work or
  serves a load, the tech-space store included. Until it has, the index
  worker stays off the object's datasets, the definitions it replays wake
  no drain pass and the sweep takes the object first. Its collections
  hold a replay in progress, not a view to capture: the wipe leaves a
  mark (`rr`) that a later rewind keeps and only the final stamp removes,
  so a run of the rebuild that fails after another wiped captures
  nothing. A rebuild cut before its wipe still has whole collections, and
  its next run captures them. At open a listed
  collection takes the parent its members were last finalized with,
  whatever its half-replayed row names; its replay then moves the members
  to each parent it replays, in turn. That resume can fail; the sweep then
  retries it, wherever the load failed. A listed object that loads with
  nothing to rebuild, because another run finished it, is unlisted by
  that load. Meanwhile an object that rebuilds finishes the listed
  definitions its row names before it reads their properties. Its load
  fails when one of them cannot finish: the sweep tries such an object
  once, and it is rebuilt at its next load or at the next open. A listed
  definition object does not wait for another one; a stale type that is
  not listed waits like any other object. An object that rebuilds while
  a listed definition is unfinished keeps its rows in that definition's
  per-space datasets, which its controller does not hold yet: its changes
  of them park and apply over those rows when they drain. The drain
  leaves a parked change in place while a definition it names is not
  readable.
- **Read state follows what is new.** Replaying every change would mark the
  whole object unread, so a rebuild classifies only the changes it applies
  for the first time. The rewind records a baseline under `rb` on the
  object's `_meta` row: the replay cursor, the active replay window and the
  proto mark (`uv["*"]`). The ids of the parked changes it removes go to
  `_reindex_parked`, in the same `WriteTx`. A change is new when it lies
  past the cursor and outside the applied part of the window, was parked,
  or carries a `p` above a non-zero proto mark. Every other change was
  classified when it first applied; of those only a landed delete reaches
  the read state. It clears the record from the unread entries that older
  changes of its dataset made: an entry of a newer change, the delete's
  own and another dataset's stay. A delete the rebuild applies for the
  first time clears the dataset's entries of the record whatever their
  version, and keeps its own as well. The object's unread records are read
  at the rebuild's first replayed delete, and again for each replayed
  delete of a record that is unread.
  - A rewind of a rebuild already in flight keeps the stored baseline, and
    `TrackChange` leaves an existing unread entry as it is, so a rebuild
    that is cut, resumed or run again counts each change once.
  - An object not yet seeded keeps the first-sight rules
    (`docs/read-tracking.md`). A rebuild left in flight by a build that
    recorded no baseline classifies nothing.
  - A store that tracks no reads records no baseline. The final stamp
    removes `rb`; it and every purge path remove the object's
    `_reindex_parked` rows.
  - Format marks (`uv[dataset]`) are not part of the baseline: a change
    with a newer `fv` applied its known ops and was classified by the
    build of that time. A format bump that makes old changes trackable
    does not mark them unread.
  - A keyed entry is superseded only by a change the rebuild classifies,
    and only by a newer one: a change older than the entry its key holds
    leaves it and adds none (`TrackChange` compares versions, in a rebuild
    or not). A replayed change is not classified, so an entry keeps its
    `stateSeq`, and a first-applied change whose key a replayed later
    change had cleared stays unread until it is read.
  - A first-applied change is classified by what it writes during the
    replay, which runs in tree order. One that is concurrent with an
    already applied change of the same record and ordered before it lands
    first, writes and is tracked; a delete of that kind also clears the
    record's entries, the applied change's among them. Applied live, after
    the applied change, a write of the same field writes nothing and is
    not classified. A keyed change of that kind is tracked only when its
    key holds no entry.
  - A parked change is recorded when its dataset is tracked or not
    registered: a later build that registers the dataset finishes a cut
    rebuild with it.
  - The one-time store upgrade that drops parked changes runs before any
    rewind can record them, so changes parked or skipped before that
    upgrade are not classified by the rebuild it triggers.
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

Space store build (spaceimpl/attachment.go::buildStore, and
techspace/service.go::Attach for the tech space):
  0b. ResumePendingDefinitions: load every object listed in
      `space:<id>.rd`, which finishes its rebuild

Space store start (spaceimpl/attachment.go::Start):
  0c. StartReindexSweep: scan _meta for this space's stale objects (`hv`, `uv`,
      or interrupted rebuild flags) and load them in the background, paced

Object load (spaceobjects/reindex.go, spaceobjects/lifecycle.go::loadObject):
  4. Capture local-scope leaves (per-object datasets by declared field,
     the shared objects row also by per-property scope from the registry),
     or, for a rebuild already in flight, take the leaves persisted by
     the earlier attempt
  5. ResetForReindexWith: AddSeq watermark to 0 (applySeq stays), clear
     `_meta.uv` marks, unpark any `_detached` rows, persist captured
     leaves into chunked `_reindex_local` rows, record the read-tracking
     baseline (`_meta.rb`, `_reindex_parked`), and list a definition
     object in `space:<id>.rd`, in one WriteTx before anything is wiped
  5a. Freeze a definition object: the catalog recompiles its entry, the
     registry captures its property definitions and shortIds, the store
     its compiled parts
  6. Wipe the object's rows in each per-space dataset collection, then
     its row in each shared collection and the space-level history rows
     (a store that opens on a cut wipe finds a type's datasets through
     its `objects` row), then drop every `<objectId>_*` collection and
     record the wipe (`rw`, `rr`) in one WriteTx
  7. ColdRestore replays the tree through the current handlers
     (read classification limited to the changes past the baseline; any
     change still ahead of this build re-records its `_meta.uv` mark)
  8. Restore the captured local values via LocalSet; stamp the current
     handler versions, clear the in-flight state and the baseline, and
     unlist a definition object in one WriteTx (PersistVersionsWith),
     under the tree lock
  9. Thaw a definition object: the registry reads its collections again,
     the catalog recompiles the type, the drainer replays what parked

A load that finds the in-flight mark with versions already current skips
4–6 and runs 7–8 from the persisted watermark.
```

Steps 4–6 and the stamp of step 8 hold the tree lock, and a live change
that reaches the object while its rebuild is pending is not applied by
`Update`: it marks an apply gap, which the catch-up after the load
replays as a live change. No change is applied between the replay and the
stamp, so none escapes read tracking.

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
signal, the older SDK skips the change (`p > SupportedProtoVersion`) or
applies the ops it knows (`fv` above the dataset's registered
`FormatVersion`). Either way it records the unsatisfied version mark
(`_meta.uv`) on both the object's `_meta` row and the device-local
`space:<id>` `_meta` row, mirrors `upgradeRequired` (`ScopeLocal`) onto the space's tech-space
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
- `internal/spaceobjects/defrebuild.go`: a definition object's rebuild
- `internal/spaceobjects/readtracking.go`: read classification, limited
  to first applies during a rebuild
- `internal/types/registry_live.go`: the frozen view of a rebuilding owner
- `internal/spaceobjects/lifecycle.go`: `loadObject` drives the sequence
- `internal/object/object.go`: `ColdRestore` / `replayLocked` replay the
  tree from the rewound watermark
- `internal/techspace/crdtversion.go`: the CRDT version mark
- `e2e/reindex_test.go`: bump, rebuild, no rebuild without a bump
