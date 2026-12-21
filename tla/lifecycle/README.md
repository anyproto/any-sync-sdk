# Space lifecycle models

Two TLA+ models of one space's load, evict, offload and shutdown. The design they check is in `docs/space-lifecycle-proposal.md`.

| File | Models |
|------|--------|
| `SpaceLifecycleAsIs.tla` | The current teardown: the space cache, `Service.stores` with its build flight and offload barrier, and the storage claim, as three registries that look each other up lazily |
| `SpaceRuntime.tla` | The proposed single owner: one cache entry builds and closes the whole runtime. Switches `AdmitInLoad`, `Detached`, `CancelLoads`, `RecheckRow` and `SessionState` turn each rule back into today's behaviour |

## Running

```bash
cd tla/lifecycle

# Current code: each config reaches one defect.
tlc -workers auto -cleanup -config AsIsOffload.cfg SpaceLifecycleAsIs.tla  # Store built after the offload finished
tlc -workers auto -cleanup -config AsIsSweep.cfg SpaceLifecycleAsIs.tla    # collections reopened after their sweep
tlc -workers auto -cleanup -config AsIsEvict.cfg SpaceLifecycleAsIs.tla    # two open Stores during Evict
tlc -workers auto -cleanup -config AsIsPass.cfg SpaceLifecycleAsIs.tla     # offload and a subscriber pass wait on each other

# Proposed design (0 errors):
tlc -workers auto -cleanup -config RuntimeSafe.cfg SpaceRuntime.tla
tlc -workers auto -cleanup -config RuntimeSafe4.cfg SpaceRuntime.tla
tlc -workers auto -cleanup -config RuntimeLiveOffline.cfg SpaceRuntime.tla
tlc -workers auto -cleanup -config RuntimeLiveOnline.cfg SpaceRuntime.tla

# Proposed design with one rule switched back: each config breaks one property.
tlc -workers auto -cleanup -config TodayCallerAdmit.cfg SpaceRuntime.tla      # row check in the caller, not in the load
tlc -workers auto -cleanup -config TodayFirstCallerCtx.cfg SpaceRuntime.tla   # load on its first caller's context
tlc -workers auto -cleanup -config TodayEvictWaitsLoad.cfg SpaceRuntime.tla   # teardown waits for a load in flight
tlc -workers auto -cleanup -config TodayDeriveJoinsPull.cfg SpaceRuntime.tla  # seeded create joins a pull
tlc -workers auto -cleanup -config TodayStaleOffload.cfg SpaceRuntime.tla     # offload acts on the row its caller read
tlc -workers auto -cleanup -config TodayParkedInRuntime.cfg SpaceRuntime.tla  # retry set dies with the runtime
```

## Results

Current code:

| Config | Result | Trace |
|--------|--------|-------|
| `AsIsOffload` | `InvOffloadLeavesNoStore` violated | `Get` passes the row check and `GetSpace`; the offload runs to its end; `storeFor` builds a Store |
| `AsIsSweep` | `InvNoUseAfterSweep` violated | same trace: the build opens the swept collections |
| `AsIsEvict` | `InvOneLiveStore` violated | `Evict` takes the Store out of the map; `storeFor` builds a second one before the first closes |
| `AsIsPass` | deadlock | a subscriber pass calls `Get` and waits on the barrier; the offload holds the barrier and waits for the pass in `Store.Close` |

Proposed design:

| Config | Bounds | States (distinct) | Result |
|--------|--------|-------------------|--------|
| `RuntimeSafe` | 3 callers (1 cancelling, 1 seeded create that may re-add), offload + evict + shutdown, callbacks that park trees, a storage reader | 1,526,473 (392,056) | 12 invariants hold, no deadlock |
| `RuntimeSafe4` | 4 callers (2 cancelling, 1 seeded create) | 13,270,150 (2,933,730) | 12 invariants hold, no deadlock |
| `RuntimeLiveOffline` | 2 callers, network down | 252,919 (71,369) | 5 liveness properties hold |
| `RuntimeLiveOnline` | 2 callers, network up | 254,509 (71,774) | 5 liveness properties hold |

One rule switched back:

| Config | Switch | Result |
|--------|--------|--------|
| `TodayCallerAdmit` | `AdmitInLoad = FALSE` | `InvNoUseAfterSweep` violated: a caller that read the row before the delete pulls the space again |
| `TodayFirstCallerCtx` | `Detached = FALSE` | `InvNoForeignAbort` violated: `MaxRetry + 1` cancelled starters in a row fail a live caller |
| `TodayEvictWaitsLoad` | `CancelLoads = FALSE` | `LiveEvictEnds` violated: Evict waits behind a pull that cannot finish |
| `TodayDeriveJoinsPull` | `CancelLoads = FALSE` | `LiveDeriveEnds` violated: an offline seeded create joins the pull |
| `TodayStaleOffload` | `RecheckRow = FALSE` | `InvNoStaleOffload` violated: a re-add creates the space again, the offload decided earlier sweeps it |
| `TodayParkedInRuntime` | `SessionState = FALSE` | `InvWatermarkSafe` violated: a tree is parked, the space is evicted and reloaded, `Close` saves the watermark past the tree |

## Scope

- The offload is the delete-driven one. An offload of a live space asked for by the host is an evict followed by a sweep and is not modeled.
- A reader of a loaded space's storage goes through the runtime like a callback (process C). Process R is the reader of a space that is not loaded: it holds the id, skips a load in flight and never cancels one.
- One space. Cross-space effects (shared DB close, boot order, the tech space opening first) are not modeled.
- The watermark is saved at the point of a runtime's close where no callback is inside; the sync job is assumed stopped by then.
- A runtime closes in one step; the order inside it (intake, commonspace, Store, storage) is fixed by the design, not checked.
- A callback is one in-flight call. Callback cancellation is assumed: `CUse` always ends.
- A runtime is published in the load's last step. A callback that arrives earlier waits and is not modeled.
- The object cache inside a Store is not modeled.
- An offload that fails mid-sweep and the journal that retries it are not modeled; a shutdown during the sweep is.
