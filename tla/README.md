# CRDT TLA+ models

Models of the record CRDT (`internal/crdt`) and of the code around it that decides which changes apply, in which order, and what a live query shows. The protocol is `docs/crdt-spec.md`.

A passing run means that the checker found no counterexample at the bounds listed here. It says nothing about larger bounds, or about what is [left out](#left-out).

## Running

```bash
tla/check.sh                 # quick runs, about a minute and a half with 3 workers
tla/check.sh all             # adds the long passing runs, about 13 minutes in all with 4
tla/check.sh quick RowEvents # the runs of one config
go test ./tla                # Go code against the models, about 3 s, no checker needed
```

`check.sh` is the list of runs, with the expected verdict of each and the distinct states of each passing run. It exits 1 on any difference. It needs [`tlx`](https://github.com/tlaplus-x/tlx) on `PATH`; `TLA_CHECK=tlc` selects TLC, which is untested with this suite.

After an edit to a record or set model, or to a `Conform*` file, other than to a comment, `go test ./tla` fails until the transitions are regenerated with `go test ./tla -run Conformance -update` (needs `tlx`).

## Modules

| Module | Models | Checks |
|--------|--------|--------|
| `CRDTModel.tla` | `apply.go`, `versions.go`, `traces.go`, `modifier.go` as pure operators: the `_ver` tree, broad writes, every op, tombstones, `_ver.id`, `_traces` | Nothing itself. It also holds the expected result, computed from the ops alone: `PlainDoc`, `HighestWriter`, `ExpectedTraces` |
| `CRDTConvergence.tla` | Concurrent `$set` and `$unset` on nested paths of a live record, in every order | The document, each path's version, the compacted `_ver` tree and `_traces` match the expected result; replay changes nothing; compaction loses nothing and leaves no redundant version |
| `CRDTDAG.tla` | One record from create to delete, delivered in every causal order; `$inc`, `$addToSet`, `$pull`, `$incGated` | The document, each path's version and `_traces` match the expected result, also on replay (with `$incGated`, only the document and the replay); plus the record's state, `_ver.id`, the shape of the tombstone, and that a later delete does not replace it. Compaction is checked only in `CRDTConvergence` |
| `StampDAG.tla` | `modifiedAt` / `modifiedBy` of the `objects` row, over `CRDTDAG` | Every device shows the stamp of the newest change that applies while the `objects` row exists |
| `OrderedSetCheck4.tla` | One declared array field (`sets.go`): four changes in all 24 orders | The stored array, in exact order, matches an independently stated result; replay changes nothing |
| `NestedSetCheck.tla` | `$set` / `$unset` of the object above a declared array | The same three checks, one nesting level |
| `CRDTPark.tla` | The schema gate and the drain of `_detached` in front of the record apply | No change applies before its definitions arrive; once drained, no received write is lost, and versions, tombstone and traces are exact |
| `CursorWindowCheck.tla` | The replay cursor and window, parked rows, the drain's claim, local writes, a rebuild | Each stored change applies exactly once, and nothing is left behind when the system comes to rest |
| `ReindexCrash.tla` | The transactions of a rebuild, after a handler version change in either direction or a forced one, with a crash between any two | Each change counts once, local values survive, rows come from the current handler, and a finished rebuild does not start again |
| `RowEvents.tla` | Commit, dispatch and Subscribe for one `objects` row that two writers change | A live query ends with the stored row |
| `NestedCollectionsChunkedCrash.tla` | One replica: conflicting changes to nested collections in any order, member passes in chunks, crashes | At rest, the derived lists match this replica's own rows, also by a statement that doesn't use the expansion code; every pass is acked |
| `NestedCollections3Peer.tla` | Three replicas that reparent collections apart, then receive each other's changes in any order, with crashes | All replicas end with the same rows and lists, and an accepted local write makes no cycle its author can see |

Each module's header gives its grain, its `Variant` values and what it leaves out.

## Results

Every run gave the verdict expected of it, with tlx 0.3.3. All are safety checks; no liveness is checked. A model that stops too early is reported by the deadlock check or by an invariant on the states with no next step (in the nested-collection modules, no next step but a crash).

### 1. Passing

| Config | Bounds |
|--------|--------|
| `NestedLWW` | 3 changes of one op, paths of depth 1–2 |
| `NestedLWW`, `NumChanges=4` (long) | 4 changes |
| `DeepNestedLWW` | 3 changes of one op, depth 1–3 |
| `DeepNestedLWW`, `NumChanges=4` (long) | 4 changes |
| `MultiOpLWW` | 2 changes of one or two ops on the same, nested and sibling paths of depth 1–3 |
| `DAGDisjoint` | a create and 3 changes: every op but `$incGated`, without the unversioned races |
| `DAGUnversionedRaces` | a create and 3 changes with those races, `$incGated`, and values of another type; content must match except in a listed race |
| `DAGLifecycle` | 4 changes from an absent record: upsert, strict modify, delete |
| `DAGLifecycleWire` | 3 changes, also of two ops or none, without a trace, `$inc` and `$addToSet` on absent fields |
| `StampDAG` | 3 changes, the proposed stamp rule |
| `StampDAG`, `Mode=dag_disjoint` | a create and 2 changes with the ops of `DAGDisjoint`, the proposed stamp rule |
| `OrderedSetCheck4` | 4 changes, 18 shapes each, 3 elements |
| `NestedSetCheck` | 4 changes, 14 shapes each |
| `CRDTPark` | 2 changes, 2 definitions, the proposed wide gate |
| `CRDTPark`, `NumChanges=3` (long) | 3 changes |
| `CRDTPark3` | 3 changes, 1 definition, the proposed wide gate |
| `CursorWindowCheck` | 3 changes, 3 batches, 1 rebuild, 1 failure |
| `CursorWindowCheck`, `MaxFails=2` (long) | 2 failures |
| `CursorWindowCheck`, `NumChanges=4` (long) | 4 changes |
| `ReindexCrash` | 3 changes, 3 crashes, 3 handler versions in any order, 2 local writes, any number of forced rebuilds |
| `RowEvents` | 2 writes per writer, 1 subscription, the proposed event rule |
| `NestedCollectionsChunkedCrash` | 3 changes, 2 crashes, 3 collections, 2 members |
| `NestedCollectionsChunkedCrash4` (long) | 4 changes, 2 crashes |
| `NestedCollections3PeerMemberRace` | 1 collection write, 2 member writes, 1 crash per peer |
| `NestedCollections3Peer`, `MaxColOps=2` | 2 collection writes, 1 member write, 1 crash per peer |
| `NestedCollections3Peer` (long) | 3 collection writes, 1 member write, 1 crash per peer |
| `NestedCollections3PeerCycleBreak`, `MaxColOps=3` | 3 collection writes, 1 crash per peer |
| `NestedCollections3PeerCycleBreak` (long) | 4 collection writes, 1 crash per peer |

`NestedCollections3Peer` moves one peer at a time, so a run compares all three peers only after its last write. The runs with lower bounds do it after three writes; none does it after one or two.

### 2. Documented boundaries

The property doesn't hold, by decision; see [Boundaries](#boundaries).

- `DAGRacesDiverge` breaks `InvUserContentConverges`: the unversioned races.
- `DAGIncReplay` breaks `InvIdempotent`: a replayed `$inc` counts again.
- `IncGatedDiverge` breaks `InvUserContentConverges`: concurrent `$incGated`.

### 3. Deliberate mistakes

Each value of a module's `Variant` constant puts back one bug or plausible mistake. `check.sh` runs a passing config with that value and checks only the property that must catch it. Every property of a module, except its type check, fails in some run of groups 2 to 4 of that module. This group also holds `CRDTPark` with `Gate=strict`, a proposed fix that is not enough.

### 4. Open bugs of the shipped code

These runs follow the code as it is and must fail until it is fixed. The passing runs of `CRDTPark`, `StampDAG` and `RowEvents` use proposed rules that are **not** in the code, and the passing runs of `CRDTDAG` and `StampDAG` assume that neither of the first two bugs happens: no change applies before its parked parent, and no writer stores a strict modify of a record it lacks.

- **A write that overtakes a parked create is lost** (`CRDTPark`, `Gate=own`, breaks `InvDrainedKeepsEveryWrite`): `gateFor` parks a change only for its own missing definitions.
- **A rejected write still takes effect on other devices** (`DAGLifecycle`, `rejectedWriteStored`, breaks `InvUserContentConverges`): `LocalWrite` stores a strict modify, or an author-gated delete, of a record that its own device lacks. The run covers the strict modify.
- **`modifiedAt` / `modifiedBy` differ between devices** (`StampDAG`, `StampRule=shipped`, breaks `InvStampConverges`): a change that meets a tombstone doesn't stamp.
- **A live query keeps a stale `objects` row** (`RowEvents`, `ownShipsCapture`, breaks `InvWindowEqualsStorage`): an object's own event ships the row captured at its commit after a collection pass has shipped, or the query's snapshot has read, a newer one.
- **A value is lost when two devices extended its type apart** (`CRDTPark`, `namesOne`, breaks `InvAppliedHasDefinitions`): a change names only the newest definition of each owner, which says nothing about a concurrent one. A device that has the named definition but not the other applies the change without the other's values, and lacks them until the object is rebuilt.
- **A value written with `Modify` on `objects` is lost** (`CRDTPark`, `modifyNamesNone`, breaks `InvDrainedKeepsEveryWrite`): the change names no schema, so a device without the property's definition drops the value instead of parking the change, and lacks it until the object is rebuilt. Neither gate below helps, because nothing before the change is parked. `Properties().Set` names the newest definition of the owner and parks until that one arrives.
- **An object that fails to load at boot is skipped by later boots** (no run): `spacesync.Run` saves the space watermark past it, so its stored changes stay out of every query until something opens it. The passing runs of `CursorWindowCheck` assume that a restart loads the object again.
- **A change loses its values while its type object is rebuilt** (no run): the wipe drops the type's `properties` before its `shortIds`, so between the two drops the gate passes a change whose properties the handler no longer knows. The drain doesn't ask the gate again, so a parked change that it had already collected loses its values at any time until the type's replay restores the definition. `CursorWindowCheck` and `CRDTPark` assume that a definition never disappears.

Two gates are modelled for the first bug. The wide one (`Gate=behind`) keeps every received write and exact versions, at a price: a definition that never arrives holds back all later changes of that object to that dataset. In this model only strict changes of an absent record, `$inc` and deletes need the hold, but the model leaves handlers out: an upserted edit that overtakes its create is rejected when a required field is missing. The narrow one (`Gate=strict`) still loses an upserted `$inc` behind a parked create. The device's own writes skip the gate, so behind a parked create a strict one stays lost until the second bug is fixed too, and an upserted `$inc` stays lost even then.

## Go tests

- `conformance_test.go` applies every transition of `CRDTModel`, `OrderedSetCheck4` and `NestedSetCheck` at the bounds of the `Conform*.cfg` files to a real `crdt.Controller` and compares the stored row: content, `_ver`, `_ver.id`, `_traces`, `_deletedAt`, and the order of declared arrays. The transitions are in `testdata/conformance.gz`: 124,970 in all.
- `crosscheck_test.go` runs hand-picked histories, among them the boundaries and declared arrays inside an object, and checks that the ack ending a member pass clears its `dirty` mark. The member pass and its recovery are tested on the real Store, in `internal/spaceobjects/collection_parents_test.go` and `collection_parents_extra_test.go`; no test there covers a collection whose row is a tombstone.

No test compares the other modules with the code: `StampDAG`, `CRDTPark`, `CursorWindowCheck`, `ReindexCrash`, `RowEvents` and the nested-collection modules rest on reading it.

## Left out

- **The version order itself.** Every device puts the changes of an object in the same order; the models assume it, and any-sync's object tree provides it.
- **Write routes.** Only synced changes are modelled, so a record has one version order. Local and injected writes mint versions from other domains (`docs/crdt-spec.md` §9.2; `internal/crdt/local_test.go`). Sibling writes are left out too.
- **Shape of a change.** One `RecordChange` per record per change (§17 allows more: `TestSets_DuplicateRecordIdInSingleChange`). Apart from the create that `CRDTDAG` starts from, no change has three or more ops, and `$inc` and undeclared `$addToSet` / `$pull` share a change with another op only in the conformance test. The multi-field form of `$set` / `$unset` is modelled, and sent to Go, as one op per field (`internal/crdt/apply_test.go` and the apply corpus cover it).
- **Handlers and schema checks**, including author-gated deletes, and verdicts that depend on when a definition arrives (`TestUnsetConvergence_MultiViewRandomHistories`, `schemahandler_deletebynone_test.go`).
- **Nested commutative ops.** `$inc`, `$incGated` and undeclared `$addToSet` / `$pull` are modelled on top-level fields only.
- **Order of undeclared arrays.** `CRDTModel` treats them as sets of elements.
- **Object stamps** beyond the rule in `StampDAG` (`objectstamp_test.go` in `internal/crdt` and `internal/spaceobjects`).
- **`applySeq` and the change feed** (`TestApplySeq_SeedCoversReadState`, `TestReindex_ResetNeverLowersApplySeqWatermark`, `internal/spaceobjects/purge_test.go`).
- **Around the cursor.** Read tracking (`internal/readstate`, `sdk_readtracking_*_test.go`), the space watermark saved at a clean close (`sdk_watermark_test.go`), and the account mirror, which writes the injected rows (`internal/accountvalues/accountvalues_test.go` covers its diff).
- **Batches and savepoints.** A replay applies one change per step (`internal/crdt/batch_test.go`, `TestApplyClaimedBatch_SavepointIsolatesFailedItem`).
- **Lost commits.** The cursor is sound only while the space storage keeps every commit the rows were built from.
- **Rebuild details.** A failed drop, local values deferred behind a parked change, and the rows of a dataset that is not registered during the rebuild, which stay (`reindex_test.go` in both packages).
- **Subscriptions.** Filters, limits, refills and mailbox overflow (`internal/subscribe/refill_test.go`), deleted rows (`internal/spaceobjects/collection_parents_extra_test.go`), and the re-read after a rebuild (`internal/subscribe/resync_test.go`).
- **Nested collections.** Failed database reads and writes, a crash inside recovery, member deletion, the purge of a deleted collection's row (a delete is a tombstone), and the ancestor limit. The `dirty` flag is carried and must be clear at rest, but it never decides a recovery here. The Go tests in `internal/spaceobjects` and `internal/properties/system_membership_test.go` cover these paths, except a crash inside recovery. A rebuild of a collection's or a member's row together with the member pass isn't modelled, and no Go test combines them.

## Boundaries

What the protocol doesn't promise:

- **Writers.** The guarantees assume that no strict modify or author-gated delete of a record is stored by a device that lacks the record. any-sync doesn't ensure it, and the shipped `LocalWrite` breaks it (open bug above).
- **Metadata of concurrent deletes.** The first delivered delete writes the tombstone, so `_ver.*`, `_deletedAt` and `_traces` depend on which one that was (§3.4, §3.5). A later one changes nothing, unless it carries `upsert` and is below the creation marker: then it lowers `_ver.id` and adds its trace. Merging there would let a delete that an author gate rejects rewrite the tombstone. `InvTombstoneShape` states the result: the tombstone is that of some delete that could have been delivered first.
- **Unversioned races.** `$inc`, and `$addToSet` / `$pull` on undeclared fields and on additive fields of a Dynamic dataset, write no version of their own. The result depends on delivery order when a `$set` or `$unset` of the field or an ancestor races one of them, or when `$addToSet` and `$pull` of one element race (the models cover races on the field itself). Racing undeclared `$addToSet` calls keep every element, but in delivery order; the models compare such an array as a set. Declared arrays converge (§5.3–5.4, §15.4).
- **Replay of unversioned ops.** A replayed `$inc` counts again. A replayed undeclared `$addToSet` brings back an element that a later `$pull` removed, and a replayed `$pull` removes one that a later `$addToSet` put back. The replay cursor is what applies each change once.
- **Fractional `$inc`.** Increments add as float64, so concurrent fractional ones, or a sum above 2^53, can differ in the last digits between devices. The models count in integers.
- **Concurrent `$incGated`.** Each device adds the increment to the value it holds when the change arrives, and the newest version wins. So the result depends on delivery order when it races another `$incGated`, or an older `$set`, `$unset` or `$inc` of the field; it is not a counter (§15.6).
- **Stamps behind a parked create.** A stamp never creates the `objects` row. A change of another dataset that applies while the row's create is parked leaves no stamp, and `modifiedAt` / `modifiedBy` differ from other devices until the next synced write (`docs/data-structure.md`).
- **Cycles of collections.** Two concurrent reparents, even on one device, can form a cycle. Only an expansion that terminates and lists each ancestor once is guaranteed.

# Grant hint (`GrantHint.tla`)

Model of `internal/grantsync`: the devices of an account share the rights and signing time of their sync receipts through the tech space's key-value store, and a device whose rights differ from a newer sibling row asks the coordinator for a receipt. The model has coordinator replicas with per-replica receipt caches (cleared on a grant change only on the replica that takes it) and clocks running ahead, the auth client's keep-the-newer and unsettled-refetch rules, own-schedule fetches, bounded row delivery, and devices going offline for good.

| File | Purpose |
|------|---------|
| `GrantHint.tla` | The protocol; `Variant` injects one known mistake |
| `GrantHintMC.tla` | Replica clock offsets and device symmetry for the configs |

Properties:

- `NoStuck`: once a device that stays online took a receipt computed after the last grant change, or the store holds a row of one, no behavior comes to rest with an online device on other rights. No own-schedule fetch is needed.
- `Quiet`: hint refreshes stop within `Window` of the last grant change or own-schedule fetch: no device keeps another asking.

```bash
cd tla
# Passing (exhaustive, 0 errors): 2 devices, 2 replicas, MaxT 10, 2 grant changes, 2 own fetches, 1 device offline
tlc -workers auto -cleanup -config GrantHint.cfg GrantHintMC.tla          # 42,256,953 distinct states
tlc -workers auto -cleanup -config GrantHintFromNone.cfg GrantHintMC.tla  # starts without a grant; 42,256,953 distinct states
tlc -workers auto -cleanup -config GrantHintSkew2.cfg GrantHintMC.tla     # clocks 2 apart, Margin 3; 66,635,287 distinct states

# Each fails, with the invariant it breaks:
tlc -workers auto -cleanup -config GrantHintHashEnds.cfg GrantHintMC.tla          # Quiet: renewals re-trigger the siblings
tlc -workers auto -cleanup -config GrantHintSettleFirstAnswer.cfg GrantHintMC.tla # NoStuck: a pre-change cached answer settles the row
tlc -workers auto -cleanup -config GrantHintEqualityOnly.cfg GrantHintMC.tla      # Quiet: an offline device's old row keeps the others asking
tlc -workers auto -cleanup -config GrantHintPublishOnChange.cfg GrantHintMC.tla   # NoStuck: a re-grant on a device that kept the rights is never announced
tlc -workers auto -cleanup -config GrantHintNoFollowUp.cfg GrantHintMC.tla        # NoStuck: a pre-change cache on a fast-clock replica, signed later, is taken
tlc -workers auto -cleanup -config GrantHintFollowOnHint.cfg GrantHintMC.tla      # NoStuck: the same through the auth client's own fetches
tlc -workers auto -cleanup -config GrantHintMarginAtSkew.cfg GrantHintMC.tla      # NoStuck: Margin must exceed the clock difference
```

The passing configs write gigabytes of state files; pass `-metadir` on a disk with room. The smallest `Window` that holds is `Margin + Deliver + Pause` (5 with `Margin` 2, 6 with `Margin` 3). The service doubles the pause while its refreshes bring no new receipt; the model's `Pause` is the floor of that pause. The model delivers every row within `Deliver`; in the SDK a device that may not write to the sync nodes shares its row with local and p2p peers only. The model leaves out the auth client's re-polling after an answer drops a right (`noteLost`), so it covers the gain direction without relying on it.
