# CRDT TLA+ Verification Suite

Formal TLA+ model of `internal/crdt` (`apply.go`, `versions.go`, `traces.go`, `controller.go`) plus a Go cross-check test (`crosscheck_test.go`) that replays TLC counterexamples directly against `crdt.Controller`.

## Layout

| File | Purpose |
|------|---------|
| `CRDTModel.tla` | Pure functional TLA+ specification of the record CRDT (`_ver` tree, `*` defaults, `mergeReplace`, `compactVersions`, `lowerCreationMarker`, `_traces` GC, `$set`, `$unset`, `$inc`, `$incGated`, `$addToSet`, `$pull`, `delete`) |
| `CRDTConvergence.tla` | Exhaustive delivery-order permutation harness checking convergence against canonical sorted-version order, replay idempotence, compaction losslessness, and sticky tombstones |
| `CRDTDAG.tla` | Causal-DAG (`prevIds`) delivery harness for `$inc`, `$addToSet`, `$set`, `$unset`, `delete`, and `$incGated` |
| `crosscheck_test.go` | Go tests reproducing TLC counterexamples against `crdt.Controller` |

## Running

With `tlc` on `PATH` (from `tla2tools.jar`):

```bash
cd tla

# Passing suites (exhaustive, 0 errors):
tlc -workers auto -cleanup -config NestedNoLeafUnset.cfg CRDTConvergence.tla
tlc -workers auto -cleanup -config DeepSetOnly.cfg CRDTConvergence.tla
tlc -workers auto -cleanup -config NestedVerInvariants.cfg CRDTConvergence.tla
tlc -workers auto -cleanup -config DAGDisjoint.cfg CRDTDAG.tla

# Configs that surface current counterexamples:
tlc -workers auto -cleanup -config NestedLWW.cfg CRDTConvergence.tla
tlc -workers auto -cleanup -config DeepNestedLWW.cfg CRDTConvergence.tla
tlc -workers auto -cleanup -config Lifecycle.cfg CRDTConvergence.tla
tlc -workers auto -cleanup -config DAGMixedSetAdd.cfg CRDTDAG.tla
tlc -workers auto -cleanup -config IncGatedDiverge.cfg CRDTDAG.tla

# Cross-check counterexamples against the Go implementation:
cd .. && go test -v ./tla
```

## Summary of Results

### Verified (0 errors)

- **`NestedNoLeafUnset.cfg`** (depth 1–2 `$set` with scalar/object/`{}` + broad `$unset`, 47,250 states): user content, `_ver` lookup, canonical `_ver`, `_ver.id`, `_traces`, replay idempotence, and compaction losslessness all hold.
- **`DeepSetOnly.cfg`** (depth 1–3 `$set` with scalar/nested objects/`{}`, 24,192 states): all 7 invariants hold across recursive `mergeReplace` and ancestor expansion.
- **`NestedVerInvariants.cfg`** (depth 1–2 full `$set` + `$unset`, 69,470 states): `_ver` lookup, canonical `_ver` structure, `_ver.id`, `_traces`, idempotence, and compaction losslessness all hold.
- **`DAGDisjoint.cfg`** (causal DAG delivery, counter-only `$inc`, set-only `$addToSet`, LWW `$set`/`$unset`, `delete`, 58,866 states): user-visible content converges across all valid DAG schedules.

### Counterexamples Found (all reproduced in `crosscheck_test.go`)

1. **Broad `$unset` vs newer leaf `$unset` (`NestedLWW.cfg`, `DeepNestedLWW.cfg`)** — `v1: $unset a` racing `v3: $unset a.y`: order `[v1, v3]` leaves `a` absent, whereas `[v3, v1]` materializes `a: {}` because `mergeReplace` counts surviving unset `_ver` entries as survivors and returns an empty object instead of `nil`.
2. **Broad scalar `$set` vs newer leaf `$unset` (`NestedLWW.cfg`)** — `v1: $set a = "s1"` racing `v3: $unset a.y`: order `[v1, v3]` keeps `a = "s1"` (`unsetNested` ignores non-object parent), whereas `[v3, v1]` produces `a: {}` (`mergeReplace` suppresses the scalar because `y` survived in `_ver`).
3. **Concurrent `delete`s diverge tombstone metadata (`Lifecycle.cfg`)** — `v1: delete` racing `v2: delete`: whichever delete arrives first wins `_ver.id`, `_ver.*`, `_deletedAt`, and `_traces`.
4. **Replay of an older `upsert: true` delete is not idempotent (`Lifecycle.cfg`)** — applying `v3: upsert $set a="s2"` then `v2: upsert delete` creates a tombstone with `_ver.id = v3` (`newTombstone` keeps `existing._ver.id`), but replaying `v2` enters the `isTombstone` branch where `lowerCreationMarker` mutates `_ver.id` to `v2`.
5. **`$addToSet` with higher version racing concurrent `$set` (`DAGMixedSetAdd.cfg`)** — `v3: $set tags=["t1"]` racing `v4: $addToSet tags "t2"`: order `[v1, v3, v4]` produces `["t1", "t2"]`, whereas `[v1, v4, v3]` produces `["t1"]` because `$addToSet` does not update `_ver.tags`, allowing the older `$set` at `v3` to overwrite it.
6. **Replaying `$inc` double-counts (`DAGMixedSetAdd.cfg`)** — because `$inc` does not update `_ver`, replaying an already-applied `$inc` (e.g. restore re-reading at or below watermark) increments the field a second time.
7. **`$incGated` non-convergence (`IncGatedDiverge.cfg`)** — reproduces the documented LWW-on-mutation divergence (`docs/crdt-spec.md §15.6`).
