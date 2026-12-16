# CRDT TLA+ Verification Suite

Formal TLA+ model of `internal/crdt` (`apply.go`, `versions.go`, `traces.go`, `controller.go`) aligned with `any-sync`'s DAG guarantees (`OrderId` deterministic relative order and `PreviousIds` causal delivery), plus Go cross-check tests (`crosscheck_test.go`) against `crdt.Controller`.

## Layout

| File | Purpose |
|------|---------|
| `CRDTModel.tla` | Pure functional TLA+ specification of the record CRDT (`_ver` tree, `*` defaults, `mergeReplace`, `compactVersions`, materializing `unsetNested`, min-rule `newTombstone`, `lowerCreationMarker`, `_traces` GC, `$set`, `$unset`, `$inc`, `$incGated`, `$addToSet`, `$pull`, `delete`) |
| `CRDTConvergence.tla` | Exhaustive delivery-order permutation harness for concurrent children of an existing record (nested `$set` / `$unset`, compaction losslessness, replay idempotence) |
| `CRDTDAG.tla` | Causal-DAG (`PreviousIds`) delivery harness covering lifecycle (`upsert` / strict modify / `delete` / sticky tombstones / `_ver.id` / `_traces`) and commutative ops (`$inc`, `$addToSet`, `$set`, `$unset`, `$incGated`) |
| `CursorWindowCheck.tla` | Replay window cursor (`{q, w: {t, ord}}`), multi-change `AddAll` batches, cross-batch `OrderId` inversions, skips, and three-part `_detached` row token (`Park`+cursor `WriteTx`, `ResetForReindex` unpark, `Drain` in-tx claim) |
| `OrderedSetCheck4.tla` | Declared LWW-Element-Set (`sets.go`): baseline `.` version + per-element versions, non-deduplicating `$set` / `$unset`, `$addToSet` / `$pull`, intra-change mixes, 24-permutation convergence, and replay idempotence |
| `NestedCollections3Peer.tla` | 3-peer distributed nested-collection authoring (`collection.parentId`), local `ValidLocalParent` cycle check, offline 2- & 3-cycles (`c1->c2->c3->c1`), online cycle breaking, out-of-order per-tree sync, and per-peer crash + `initCollectionParents` recovery |
| `NestedCollectionsChunkedCrash.tla` | Multi-peer (`3–4` concurrent offline writes) nested-collection conflicts (`SetParent`, sticky `DeleteCol`, multi-collection `SetMember`), chunked member refinalize (`_meta` `dirty`/`acked`), inter-chunk `dispatchPassChangesUnlocked` lock release, and mid-chunk crashes under per-collection `tree.Lock` |
| `crosscheck_test.go` | Go tests exercising the modeled convergence rules and known boundaries directly against `crdt.Controller` and `properties.FinalizeCollections` |

## Running

With `tlc` on `PATH` (from `tla2tools.jar`):

```bash
cd tla

# Passing suites (exhaustive, 0 errors):
tlc -workers auto -cleanup -config NestedLWW.cfg CRDTConvergence.tla
tlc -workers auto -cleanup -config DeepNestedLWW.cfg CRDTConvergence.tla
tlc -workers auto -cleanup -config DAGDisjoint.cfg CRDTDAG.tla
tlc -workers auto -cleanup -config DAGLifecycle.cfg CRDTDAG.tla
tlc -workers auto -cleanup -config DAGLifecycleWire.cfg CRDTDAG.tla
tlc -workers auto -cleanup -config CursorWindowCheck.cfg CursorWindowCheck.tla
tlc -workers auto -cleanup -config OrderedSetCheck4.cfg OrderedSetCheck4.tla
tlc -workers auto -cleanup -config NestedCollections3Peer.cfg NestedCollections3Peer.tla
tlc -workers auto -cleanup -config NestedCollections3PeerCycleBreak.cfg NestedCollections3Peer.tla
tlc -workers auto -cleanup -config NestedCollectionsChunkedCrash.cfg NestedCollectionsChunkedCrash.tla
tlc -workers auto -cleanup -config NestedCollectionsChunkedCrash4.cfg NestedCollectionsChunkedCrash.tla

# Boundary demos (each isolates one documented non-convergence / non-idempotence case):
tlc -workers auto -cleanup -config DAGMixedSetAdd.cfg CRDTDAG.tla   # $set vs newer $addToSet
tlc -workers auto -cleanup -config DAGIncReplay.cfg CRDTDAG.tla     # $inc replay double-count
tlc -workers auto -cleanup -config IncGatedDiverge.cfg CRDTDAG.tla  # $incGated divergence

# Cross-check against the Go implementation:
cd .. && go test -v ./tla
```

## Scope & Simplifications

The model covers the core record-apply algorithm and leaves out:

- **Op multiplicity:** non-root changes carry one op; multi-field `$set`/`$unset` ops are not modeled separately (each key applies as an independent single-path op sharing the change's version).
- **Handlers & schema validation:** no `SchemaHandler`, `SystemPropertiesHandler`, or custom hooks — TLC does not check `checkUnsetPath`, the objects-row nested-write rule, arrival-order-dependent `BeforeCreate`, or author-gated `BeforeDelete` (including wire-level `{upsert: true, delete}` on an author-gated dataset, which lowers `_ver.id` on a tombstone without running `BeforeDelete` while being rejected on a live or absent record; see `docs/crdt-spec.md §3.4`).
- **Nested commutative ops:** `$inc`, `$incGated`, and `$addToSet` are modeled at top-level fields only.
- **Set ordering:** `CRDTModel.tla`'s `SetVal` models undeclared `Dynamic` array `$addToSet`/`$pull` as unordered sets (`DAGDisjoint.cfg` checks set membership convergence). Declared `KindArray` fields use hashed per-element `_ver` nodes (`sets.go`) and are verified in `OrderedSetCheck4.tla` for exact stored-array order, duplicate-preserving `$set`, `$unset`, `$addToSet`, `$pull`, and replay idempotence.
- **Nested-collection model bounds:** `NestedCollections3Peer.tla` and `NestedCollectionsChunkedCrash.tla` model 3 collections (`ExpandCollections` uncapped over `|Cols| = 3`, canonicalized direct sets, and `afterApply` holding collection `c`'s `tree.Lock` across its pass). Per-path `MaxCollectionAncestors` (`16`-hop) shortest-path BFS truncation and `A -> B -> A` `dirty`-flag recovery after a mid-pass abort are verified in the Go suites (`internal/properties/system_membership_test.go`, `internal/spaceobjects/collection_parents_extra_test.go`, and `tla/crosscheck_test.go`).

## Verified Suites (0 errors)

- **`NestedLWW.cfg`** (depth 1–2 `$set` scalar/object/`{}` + broad and leaf `$unset`; checks user content, `_ver` lookup, canonical `_ver`, `_traces` — which follows from `_ver` here since every change carries a trace — replay idempotence, and compaction losslessness):
  - `NumChanges = 3`: 68,782 states (39,304 distinct), 0 errors.
  - `NumChanges = 4`: 2,839,714 states (1,336,336 distinct), 0 errors.
- **`DeepNestedLWW.cfg`** (depth 1–3 `$set` + `$unset`, recursive `mergeReplace` and ancestor expansion; same invariants as `NestedLWW.cfg`):
  - `NumChanges = 3`: 57,344 states (32,768 distinct), 0 errors.
  - `NumChanges = 4`: 2,228,224 states (1,048,576 distinct), 0 errors.
- **`DAGDisjoint.cfg`** (causal DAG delivery, counter-only `$inc`, set-only `$addToSet` membership, LWW `$set`/`$unset`, `delete`): 58,866 states (43,774 distinct), 0 errors on `InvUserContentConverges`.
- **`DAGLifecycle.cfg`** (causal DAG delivery from absent record: `upsert`, strict modify requiring an `upsert` ancestor, SDK-style `delete` with `upsert = FALSE`, with the concurrent-delete metadata exceptions encoded explicitly): 58,944 states (40,920 distinct), 0 errors across user content, `_ver` lookup, `_ver.id`, `_traces`, replay idempotence, compaction losslessness, and sticky tombstones.
- **`DAGLifecycleWire.cfg`** (same, also allowing wire-level `upsert = TRUE` on `delete`): 98,808 states (68,880 distinct), 0 errors — including `InvIdempotent` and `_ver.id` convergence for wire-level upsert deletes and blind deletes racing creates.
- **`OrderedSetCheck4.cfg`** (declared LWW-Element-Set across `$set` with reversed orders and duplicates `<<"b","a","b">>`, `$unset`, `$addToSet`, `$pull`, and intra-change mixes across all 24 permutations of 4-change histories): 131,072 states (65,536 distinct), 0 errors on `InvAllPermutationsConverge4`, `InvReplayIdempotent4`, and `InvSetWithNoNewerElemOpUnchanged`.
- **`NestedCollections3Peer.cfg` / `NestedCollections3PeerCycleBreak.cfg`** (3 peers `p1, p2, p3` across 3 collections `c1, c2, c3` with local cycle rejection, offline 2- & 3-cycle formation, online cycle breaking, multi-collection `directCollections`, arbitrary per-tree sync order, and 1 crash + `initCollectionParents` recovery per peer):
  - `MaxColOps = 3, MaxMemOps = 1`: 55,951,486 states (26,080,156 distinct), 0 errors.
  - `MaxColOps = 4, MaxMemOps = 0` (3-cycle formation + 4th-op cycle break): 39,310,963 states (18,520,843 distinct), 0 errors.
- **`NestedCollectionsChunkedCrash.cfg` / `NestedCollectionsChunkedCrash4.cfg`** (multi-peer concurrent `SetParent`, sticky `DeleteCol`, and multi-collection `SetMember` across 3 collections and 2 chunked members with `_meta` `dirty`/`acked`, inter-chunk `collectionPassMu` release in `dispatchPassChangesUnlocked`, and up to 2 mid-chunk crashes under per-collection `tree.Lock`):
  - `MaxEvents = 3, MaxCrashes = 2`: 497,623 states (149,256 distinct), 0 errors.
  - `MaxEvents = 4, MaxCrashes = 2`: 21,772,869 states (4,972,328 distinct), 0 errors.

## Documented Boundaries (not convergent / not idempotent)

- **Concurrent `delete` tombstone metadata (first-delivered-wins by decision):** when two concurrent deletes race, the first delivered delete writes the tombstone; the other changes nothing unless it carries `upsert` and is below the creation marker, in which case it lowers `_ver.id` and adds its `_traces` entry. So `_ver.*`, `_deletedAt`, and `_traces` depend on which delete was delivered first. Final `_ver.id = min(all upsert versions, first delivered delete)`, so `_ver.id` depends on order only when two concurrent deletes race and the lower one is a non-upsert delete below every upsert version (`docs/crdt-spec.md §3.4`, `§3.5`). A delete hitting an existing tombstone skips `BeforeDelete` (the tombstone no longer holds the creator stamp an author gate needs), so merging on that path would let a rejected delete rewrite the tombstone and diverge author-gated datasets. Encoded explicitly in `DAGLifecycle.cfg` / `DAGLifecycleWire.cfg` via `HasConcurrentDeletes` and `HasUnboundedConcurrentDeletes`.
- **Concurrent `$set` vs `$addToSet` on undeclared `Dynamic` fields (`DAGMixedSetAdd.cfg`):** undeclared `Dynamic` fields carry no per-element `_ver` node, so concurrent `$set` vs `$addToSet`/`$pull` diverges there; declared `KindArray` fields converge via hashed LWW-Element-Set (`OrderedSetCheck4.cfg`, `docs/crdt-spec.md §5.3–5.4`, `§15.4`).
- **`$inc` replay (`DAGIncReplay.cfg`):** `$inc` does not stamp `_ver`, so re-applying an already-applied `$inc` change increments the counter again.
- **`$incGated` under concurrent delivery (`IncGatedDiverge.cfg`):** LWW on post-mutation value, not a CRDT counter (`docs/crdt-spec.md §15.6`).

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
