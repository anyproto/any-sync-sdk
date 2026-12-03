# CRDT TLA+ Verification Suite

Formal TLA+ model of `internal/crdt` (`apply.go`, `versions.go`, `traces.go`, `controller.go`) aligned with `any-sync`'s DAG guarantees (`OrderId` deterministic relative order + `PreviousIds` causal delivery), plus a Go cross-check test (`crosscheck_test.go`) against `crdt.Controller`.

## Layout

| File | Purpose |
|------|---------|
| `CRDTModel.tla` | Pure functional TLA+ specification of the record CRDT (`_ver` tree, `*` defaults, `mergeReplace`, `compactVersions`, materializing `unsetNested`, min-rule `newTombstone`, `lowerCreationMarker`, `_traces` GC, `$set`, `$unset`, `$inc`, `$incGated`, `$addToSet`, `$pull`, `delete`) |
| `CRDTConvergence.tla` | Exhaustive delivery-order permutation harness for concurrent children of an existing record (nested `$set` / `$unset`, compaction losslessness, replay idempotence) |
| `CRDTDAG.tla` | Causal-DAG (`PreviousIds`) delivery harness covering lifecycle (`upsert` / strict modify / `delete` / sticky tombstones / `_ver.id` / `_traces`) and commutative ops (`$inc`, `$addToSet`, `$set`, `$unset`, `$incGated`) |
| `crosscheck_test.go` | Go tests verifying fixed convergence cases and documenting accepted non-convergence boundaries against `crdt.Controller` |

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

# Documented non-convergence / replay boundary demos (expected violations):
tlc -workers auto -cleanup -config DAGMixedSetAdd.cfg CRDTDAG.tla
tlc -workers auto -cleanup -config IncGatedDiverge.cfg CRDTDAG.tla

# Cross-check against the Go implementation:
cd .. && go test -v ./tla
```

## Summary of Results

### Verified (0 errors)

- **`NestedLWW.cfg`** (depth 1–2 full `$set` scalar/object/`{}` + broad & leaf `$unset`, materialize rule):
  - `NumChanges = 3`: 68,782 states (39,304 distinct), 0 errors across all 7 invariants.
  - `NumChanges = 4`: 2,839,714 states (1,336,336 distinct), 0 errors across all 7 invariants.
- **`DeepNestedLWW.cfg`** (depth 1–3 full `$set` + `$unset`, recursive `mergeReplace` + ancestor expansion):
  - `NumChanges = 3`: 57,344 states (32,768 distinct), 0 errors across all 7 invariants.
  - `NumChanges = 4`: 2,228,224 states (1,048,576 distinct), 0 errors across all 7 invariants.
- **`DAGDisjoint.cfg`** (causal DAG delivery, counter-only `$inc`, set-only `$addToSet`, LWW `$set`/`$unset`, `delete`): 58,866 states (43,774 distinct), 0 errors.
- **`DAGLifecycle.cfg`** (causal DAG delivery from absent record: `upsert`, strict modify requiring an `upsert` ancestor, SDK-style `delete` with `upsert = FALSE`, accepted two-delete exceptions encoded explicitly): 58,944 states (40,920 distinct), 0 errors across user content convergence, `_ver` lookup, `_ver.id`, `_traces`, idempotence, compaction losslessness, and sticky tombstones.
- **`DAGLifecycleWire.cfg`** (same, also allowing wire-level `upsert = TRUE` on `delete`): 98,808 states (68,880 distinct), 0 errors — including `InvIdempotent` and `_ver.id` convergence for wire-level upsert deletes and blind deletes racing creates.

### Fixed in This Round (verified in TLC and `crosscheck_test.go`)

- **Finding 1 & 2 (materialize rule for leaf `$unset`):** a landing leaf `$unset` materializes missing or non-object ancestors as `{}` before removing the target key, matching leaf `$set` and `mergeReplace`. Both 2-op and 3-op broad-vs-leaf races converge to `{}` in every order.
- **Finding 4 + blind delete vs create (`newTombstone` `_ver.id` min-rule):** `newTombstone` sets `_ver.id = min(existing _ver.id, delete version)`. Older deletes (upsert or non-upsert) racing a create converge on `_ver.id`, and replaying an upsert-delete is idempotent.

### Documented, Not Fixed

- **Finding 3 (concurrent `delete` tombstone metadata — first-delivered-wins by decision):** when two concurrent deletes race, the first delivered delete wins `_ver.*`, `_deletedAt`, and `_traces`. Final `_ver.id = min(all upsert versions, first delivered delete)`, so `_ver.id` depends on order only when two concurrent deletes race and the lower one is a non-upsert delete below every upsert version. A delete hitting an existing tombstone skips `BeforeDelete` (the tombstone no longer holds the creator stamp an author gate needs), so merging on that path would let a rejected delete rewrite the tombstone and diverge author-gated datasets. Encoded explicitly in `DAGLifecycle.cfg` / `DAGLifecycleWire.cfg` via `HasConcurrentDeletes` and `HasUnboundedConcurrentDeletes`.
- **Finding 5 (concurrent `$set` vs `$addToSet` on the same field):** a field is either a set (`$addToSet`/`$pull`) or settable (`$set`), never both concurrently (same class as `$inc` vs `$set`; documented in `docs/crdt-spec.md §15.4`, demonstrated by `DAGMixedSetAdd.cfg`).
- **Finding 6 (replaying `$inc` double-counts):** `$inc` does not update `_ver`, so re-applying an already-applied `$inc` increments again (ignored in this round; demonstrated by `DAGMixedSetAdd.cfg`).
- **`$incGated` non-convergence:** documented LWW-on-mutation behavior (`docs/crdt-spec.md §15.6`, demonstrated by `IncGatedDiverge.cfg`).
