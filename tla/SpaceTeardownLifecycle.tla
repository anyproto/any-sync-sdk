----------------------- MODULE SpaceTeardownLifecycle -----------------------
\* Formal TLA+ specification of any-sync-sdk per-space runtime lifecycle:
\*   - storageProvider (storage.go): dbState, dbRefs, dbCloseHolds, dbDeleting,
\*     dbPending, dbDrained, dbOnDisk, HoldStorage(), DeferSpaceStorageClose()
\*   - ocache + App.closingSpaces (spacecache.go): cacheState, appClosing,
\*     EvictSpace, GetSpace fail-fast ErrSpaceClosing, syncRound re-entry
\*   - spaceimpl.Service + spaceobjects.Store (service.go, offload.go):
\*     storeState, storeGen, storeBuilding, barrierHeld, offloadActive,
\*     offloadGen, tombstoned, objPass (LocalWriteIf / reparent pass +
\*     synchronous Changes subscriber re-entry), storeFor / storeForSync /
\*     StoreForReadSync fail-fast & allowSpaceStoreBuild
\*   - files/status.Queue (queue.go, files.go): qBlocked, qQueuedGen, qWorker,
\*     qCancelled, carExists, handle-scoped EnqueueIf(offloadGen) + spaceGate,
\*     slot-before-claim dispatchDue, RemoveSpace, and filenode2-style idle
\*     OffloadSpace + reactivation into a fresh generation.
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    BuggyPendingCheck, \* TRUE reproduces releaseCloseHold e.pending != nil bug; FALSE is fixed
    MaxOffloads        \* bound on offloadGen (e.g. 1 or 2) so state space stays finite

VARIABLES
    \* storageProvider state for one space
    dbOnDisk,         \* BOOLEAN: <spaceId>.db file exists
    dbState,          \* "closed" | "open"
    dbRefs,           \* Nat: active storeRef holders (commonspace + HoldStorage readers)
    dbCloseHolds,     \* Nat: DeferSpaceStorageClose count (Store lifetime + closeSpaceRuntime)
    dbDeleting,       \* BOOLEAN: ClaimSpaceStorage active
    dbPending,        \* BOOLEAN: e.pending != nil (set by claimForDelete during delete claim)
    dbDrained,        \* BOOLEAN: e.drained closed (all refs + closeHolds drained)

    \* ocache + App closing fence
    cacheState,       \* "empty" | "loading" | "active" | "closing"
    appClosing,       \* Nat: App.closingSpaces[id]
    syncRound,        \* "idle" | "running" | "reentering"

    \* spaceimpl.Service + spaceobjects.Store
    tombstoned,       \* BOOLEAN: tech-space row IsDeleted()
    storeState,       \* "none" | "open" | "closing"
    storeGen,         \* Nat: offloadGen stamped on the open Store
    storeBuilding,    \* BOOLEAN: s.building[id] != nil
    buildGen,         \* Nat: offloadGen observed when buildStore started
    barrierHeld,      \* BOOLEAN: s.offloading[id] != nil (Evict or OffloadSpace)
    offloadActive,    \* BOOLEAN: s.offloadActive[id] (OffloadSpace only)
    offloadGen,       \* Nat: monotonic s.offloadGen[id], bumped in beginOffloadRuntime
    objPass,          \* "idle" | "writing" | "sub_reentering"

    \* Direct HoldStorage() reader actor
    directReader,     \* "idle" | "holding"

    \* Files status.Queue + file CAR store
    pinActor,         \* "idle" | "found_row"
    pinGen,           \* Nat: offloadGen stamped on the spaceImpl handle calling Pin/Attach
    qBlocked,         \* Nat: q.blocked[id]
    qQueued,          \* BOOLEAN: job row present in files_queue
    qQueuedGen,       \* Nat: offloadGen of the handle that enqueued the current job
    qWorker,          \* "idle" | "waiting_slot" | "running"
    qCancelled,       \* BOOLEAN: running job's ctx cancelled by Remove
    carExists,        \* BOOLEAN: local CAR bytes present in fstore

    \* Teardown actor program counter (models Evict and OffloadSpace)
    tdMode,           \* "none" | "evict" | "offload_delete" | "offload_idle" | "offload_fail"
    tdPC,             \* step label
    offloadDoneClean  \* BOOLEAN: clean OffloadSpace finished and space has not been reactivated

vars == <<dbOnDisk, dbState, dbRefs, dbCloseHolds, dbDeleting, dbPending, dbDrained,
          cacheState, appClosing, syncRound, tombstoned, storeState, storeGen,
          storeBuilding, buildGen, barrierHeld, offloadActive, offloadGen, objPass,
          directReader, pinActor, pinGen, qBlocked, qQueued, qQueuedGen, qWorker,
          qCancelled, carExists, tdMode, tdPC, offloadDoneClean>>

\* Helper predicates matching Go methods
IsSpaceClosing == (appClosing > 0)
IsClosingOrOffloading == (barrierHeld \/ IsSpaceClosing)
AllowSpaceStoreBuild == (~IsClosingOrOffloading /\ dbOnDisk /\ ~tombstoned)
AllowFileJobEnqueueSpace == (~offloadActive /\ dbOnDisk /\ ~tombstoned)

\* storageProvider.maybeCloseLocked transitions when refs or closeHolds drop
MaybeCloseDB(nextRefs, nextHolds) ==
    IF nextRefs > 0 \/ nextHolds > 0 \/ dbState = "closed"
    THEN /\ dbRefs' = nextRefs
         /\ dbCloseHolds' = nextHolds
         /\ UNCHANGED <<dbState, dbDrained>>
    ELSE IF dbDeleting
         THEN /\ dbRefs' = nextRefs
              /\ dbCloseHolds' = nextHolds
              /\ dbDrained' = TRUE
              /\ UNCHANGED dbState
         ELSE /\ dbRefs' = nextRefs
              /\ dbCloseHolds' = nextHolds
              /\ dbState' = "closed"
              /\ UNCHANGED dbDrained

\* storageProvider.releaseCloseHold(id)
ReleaseCloseHold ==
    LET nextHolds == dbCloseHolds - 1
    IN IF nextHolds > 0
       THEN /\ dbCloseHolds' = nextHolds
            /\ UNCHANGED <<dbRefs, dbState, dbDrained>>
       ELSE IF (IF BuggyPendingCheck THEN dbPending ELSE (~dbDeleting /\ dbPending))
            THEN /\ dbCloseHolds' = 0
                 /\ UNCHANGED <<dbRefs, dbState, dbDrained>>
            ELSE MaybeCloseDB(dbRefs, 0)

Init ==
    /\ dbOnDisk = TRUE
    /\ dbState = "open"
    /\ dbRefs = 1            \* active commonspace holds 1 storeRef
    /\ dbCloseHolds = 1      \* open spaceobjects.Store holds 1 DeferSpaceStorageClose
    /\ dbDeleting = FALSE
    /\ dbPending = FALSE
    /\ dbDrained = FALSE
    /\ cacheState = "active"
    /\ appClosing = 0
    /\ syncRound = "idle"
    /\ tombstoned = FALSE
    /\ storeState = "open"
    /\ storeGen = 0
    /\ storeBuilding = FALSE
    /\ buildGen = 0
    /\ barrierHeld = FALSE
    /\ offloadActive = FALSE
    /\ offloadGen = 0
    /\ objPass = "idle"
    /\ directReader = "idle"
    /\ pinActor = "idle"
    /\ pinGen = 0
    /\ qBlocked = 0
    /\ qQueued = TRUE
    /\ qQueuedGen = 0
    /\ qWorker = "idle"
    /\ qCancelled = FALSE
    /\ carExists = TRUE
    /\ tdMode = "none"
    /\ tdPC = "idle"
    /\ offloadDoneClean = FALSE

-----------------------------------------------------------------------------
\* 1. External / Inbound GetSpace + Cache Load (& Reactivation after idle offload)
-----------------------------------------------------------------------------
\* After an idle (non-deleted) OffloadSpace finishes, filenode2/embedder may
\* reactivate the space via GetSpaceCreating, recreating <spaceId>.db on disk.
ReactivateAfterIdleOffload ==
    /\ offloadDoneClean
    /\ ~tombstoned
    /\ tdMode = "none"
    /\ cacheState = "empty"
    /\ ~IsSpaceClosing
    /\ ~dbDeleting
    /\ offloadDoneClean' = FALSE
    /\ dbOnDisk' = TRUE
    /\ dbState' = "open"
    /\ dbRefs' = dbRefs + 1
    /\ dbDrained' = FALSE
    /\ cacheState' = "loading"
    /\ UNCHANGED <<dbCloseHolds, dbDeleting, dbPending, appClosing, syncRound,
                   tombstoned, storeState, storeGen, storeBuilding, buildGen,
                   barrierHeld, offloadActive, offloadGen, objPass, directReader,
                   pinActor, pinGen, qBlocked, qQueued, qQueuedGen, qWorker,
                   qCancelled, carExists, tdMode, tdPC>>

StartCacheLoad ==
    /\ cacheState = "empty"
    /\ ~IsSpaceClosing
    /\ dbOnDisk
    /\ ~dbDeleting
    /\ cacheState' = "loading"
    /\ dbState' = "open"
    /\ dbRefs' = dbRefs + 1
    /\ UNCHANGED <<dbOnDisk, dbCloseHolds, dbDeleting, dbPending, dbDrained,
                   appClosing, syncRound, tombstoned, storeState, storeGen,
                   storeBuilding, buildGen, barrierHeld, offloadActive, offloadGen,
                   objPass, directReader, pinActor, pinGen, qBlocked, qQueued,
                   qQueuedGen, qWorker, qCancelled, carExists, tdMode, tdPC, offloadDoneClean>>

FinishCacheLoadSuccess ==
    /\ cacheState = "loading"
    /\ ~IsSpaceClosing
    /\ cacheState' = "active"
    /\ UNCHANGED <<dbOnDisk, dbState, dbRefs, dbCloseHolds, dbDeleting, dbPending, dbDrained,
                   appClosing, syncRound, tombstoned, storeState, storeGen,
                   storeBuilding, buildGen, barrierHeld, offloadActive, offloadGen,
                   objPass, directReader, pinActor, pinGen, qBlocked, qQueued,
                   qQueuedGen, qWorker, qCancelled, carExists, tdMode, tdPC, offloadDoneClean>>

AbortCacheLoadOnClosing ==
    /\ cacheState = "loading"
    /\ IsSpaceClosing
    /\ cacheState' = "empty"
    /\ MaybeCloseDB(dbRefs - 1, dbCloseHolds)
    /\ UNCHANGED <<dbOnDisk, dbDeleting, dbPending, appClosing, syncRound,
                   tombstoned, storeState, storeGen, storeBuilding, buildGen,
                   barrierHeld, offloadActive, offloadGen, objPass, directReader,
                   pinActor, pinGen, qBlocked, qQueued, qQueuedGen, qWorker,
                   qCancelled, carExists, tdMode, tdPC, offloadDoneClean>>

-----------------------------------------------------------------------------
\* 2. External / Inbound storeForSync / StoreForReadSync / storeFor Build
-----------------------------------------------------------------------------
StartStoreBuild ==
    /\ storeState = "none"
    /\ ~storeBuilding
    /\ ~IsClosingOrOffloading
    /\ storeBuilding' = TRUE
    /\ buildGen' = offloadGen
    /\ UNCHANGED <<dbOnDisk, dbState, dbRefs, dbCloseHolds, dbDeleting, dbPending, dbDrained,
                   cacheState, appClosing, syncRound, tombstoned, storeState, storeGen,
                   barrierHeld, offloadActive, offloadGen, objPass, directReader,
                   pinActor, pinGen, qBlocked, qQueued, qQueuedGen, qWorker,
                   qCancelled, carExists, tdMode, tdPC, offloadDoneClean>>

\* After reserving s.building[spaceId], allowBuild() re-checks AllowSpaceStoreBuild!
FinishStoreBuild ==
    /\ storeBuilding
    /\ IF AllowSpaceStoreBuild
       THEN /\ storeState' = "open"
            /\ storeGen' = buildGen
            /\ dbCloseHolds' = dbCloseHolds + 1 \* NewStore acquires DeferSpaceStorageClose
            /\ storeBuilding' = FALSE
       ELSE /\ storeBuilding' = FALSE
            /\ UNCHANGED <<storeState, storeGen, dbCloseHolds>>
    /\ UNCHANGED <<dbOnDisk, dbState, dbRefs, dbDeleting, dbPending, dbDrained,
                   cacheState, appClosing, syncRound, tombstoned, buildGen,
                   barrierHeld, offloadActive, offloadGen, objPass, directReader,
                   pinActor, pinGen, qBlocked, qQueued, qQueuedGen, qWorker,
                   qCancelled, carExists, tdMode, tdPC, offloadDoneClean>>

-----------------------------------------------------------------------------
\* 3. Sync Round (inline selective sync / worker / periodicSync) + Re-entry
-----------------------------------------------------------------------------
SyncRoundStart ==
    /\ cacheState = "active"
    /\ syncRound = "idle"
    /\ syncRound' = "running"
    /\ UNCHANGED <<dbOnDisk, dbState, dbRefs, dbCloseHolds, dbDeleting, dbPending, dbDrained,
                   cacheState, appClosing, tombstoned, storeState, storeGen,
                   storeBuilding, buildGen, barrierHeld, offloadActive, offloadGen,
                   objPass, directReader, pinActor, pinGen, qBlocked, qQueued,
                   qQueuedGen, qWorker, qCancelled, carExists, tdMode, tdPC, offloadDoneClean>>

SyncRoundReenter ==
    /\ syncRound = "running"
    /\ syncRound' = "reentering"
    /\ UNCHANGED <<dbOnDisk, dbState, dbRefs, dbCloseHolds, dbDeleting, dbPending, dbDrained,
                   cacheState, appClosing, tombstoned, storeState, storeGen,
                   storeBuilding, buildGen, barrierHeld, offloadActive, offloadGen,
                   objPass, directReader, pinActor, pinGen, qBlocked, qQueued,
                   qQueuedGen, qWorker, qCancelled, carExists, tdMode, tdPC, offloadDoneClean>>

SyncRoundFinish ==
    /\ syncRound \in {"running", "reentering"}
    /\ syncRound' = "idle"
    /\ UNCHANGED <<dbOnDisk, dbState, dbRefs, dbCloseHolds, dbDeleting, dbPending, dbDrained,
                   cacheState, appClosing, tombstoned, storeState, storeGen,
                   storeBuilding, buildGen, barrierHeld, offloadActive, offloadGen,
                   objPass, directReader, pinActor, pinGen, qBlocked, qQueued,
                   qQueuedGen, qWorker, qCancelled, carExists, tdMode, tdPC, offloadDoneClean>>

-----------------------------------------------------------------------------
\* 4. Object Write / Reparent Pass + Synchronous Changes().Subscribe Callback
-----------------------------------------------------------------------------
ObjPassStart ==
    /\ storeState = "open"
    /\ cacheState = "active"
    /\ objPass = "idle"
    /\ objPass' = "writing"
    /\ UNCHANGED <<dbOnDisk, dbState, dbRefs, dbCloseHolds, dbDeleting, dbPending, dbDrained,
                   cacheState, appClosing, syncRound, tombstoned, storeState, storeGen,
                   storeBuilding, buildGen, barrierHeld, offloadActive, offloadGen,
                   directReader, pinActor, pinGen, qBlocked, qQueued, qQueuedGen,
                   qWorker, qCancelled, carExists, tdMode, tdPC, offloadDoneClean>>

ObjPassFireSubscriber ==
    /\ objPass = "writing"
    /\ objPass' = "sub_reentering"
    /\ UNCHANGED <<dbOnDisk, dbState, dbRefs, dbCloseHolds, dbDeleting, dbPending, dbDrained,
                   cacheState, appClosing, syncRound, tombstoned, storeState, storeGen,
                   storeBuilding, buildGen, barrierHeld, offloadActive, offloadGen,
                   directReader, pinActor, pinGen, qBlocked, qQueued, qQueuedGen,
                   qWorker, qCancelled, carExists, tdMode, tdPC, offloadDoneClean>>

ObjPassFinish ==
    /\ objPass \in {"writing", "sub_reentering"}
    /\ objPass' = "idle"
    /\ UNCHANGED <<dbOnDisk, dbState, dbRefs, dbCloseHolds, dbDeleting, dbPending, dbDrained,
                   cacheState, appClosing, syncRound, tombstoned, storeState, storeGen,
                   storeBuilding, buildGen, barrierHeld, offloadActive, offloadGen,
                   directReader, pinActor, pinGen, qBlocked, qQueued, qQueuedGen,
                   qWorker, qCancelled, carExists, tdMode, tdPC, offloadDoneClean>>

-----------------------------------------------------------------------------
\* 5. Direct SpaceHandle.HoldStorage() Reader (TreeHeads / SpaceFiles / catchup)
-----------------------------------------------------------------------------
DirectReaderAcquire ==
    /\ directReader = "idle"
    /\ cacheState = "active"
    /\ ~IsSpaceClosing
    /\ dbState = "open"
    /\ ~(dbDeleting /\ dbRefs = 0)
    /\ directReader' = "holding"
    /\ dbRefs' = dbRefs + 1
    /\ UNCHANGED <<dbOnDisk, dbState, dbCloseHolds, dbDeleting, dbPending, dbDrained,
                   cacheState, appClosing, syncRound, tombstoned, storeState, storeGen,
                   storeBuilding, buildGen, barrierHeld, offloadActive, offloadGen,
                   objPass, pinActor, pinGen, qBlocked, qQueued, qQueuedGen,
                   qWorker, qCancelled, carExists, tdMode, tdPC, offloadDoneClean>>

DirectReaderRelease ==
    /\ directReader = "holding"
    /\ directReader' = "idle"
    /\ MaybeCloseDB(dbRefs - 1, dbCloseHolds)
    /\ UNCHANGED <<dbOnDisk, dbDeleting, dbPending, cacheState, appClosing,
                   syncRound, tombstoned, storeState, storeGen, storeBuilding,
                   buildGen, barrierHeld, offloadActive, offloadGen, objPass,
                   pinActor, pinGen, qBlocked, qQueued, qQueuedGen, qWorker,
                   qCancelled, carExists, tdMode, tdPC, offloadDoneClean>>

-----------------------------------------------------------------------------
\* 6. Files().Pin / Attach / Retry / Takeover & status.Queue Dispatcher
-----------------------------------------------------------------------------
PinFindRow ==
    /\ pinActor = "idle"
    /\ ~IsClosingOrOffloading
    /\ storeState = "open"
    /\ pinActor' = "found_row"
    /\ pinGen' = storeGen
    /\ UNCHANGED <<dbOnDisk, dbState, dbRefs, dbCloseHolds, dbDeleting, dbPending, dbDrained,
                   cacheState, appClosing, syncRound, tombstoned, storeState, storeGen,
                   storeBuilding, buildGen, barrierHeld, offloadActive, offloadGen,
                   objPass, directReader, qBlocked, qQueued, qQueuedGen,
                   qWorker, qCancelled, carExists, tdMode, tdPC, offloadDoneClean>>

\* EnqueueIf checks (pinGen = offloadGen /\ AllowFileJobEnqueueSpace /\ qBlocked = 0) under q.mu:
\* plain Evict leaves offloadGen unchanged so an in-flight Attach still enqueues, whereas
\* OffloadSpace bumps offloadGen so stale pre-offload handles fail even after reactivation!
PinEnqueue ==
    /\ pinActor = "found_row"
    /\ pinActor' = "idle"
    /\ IF pinGen = offloadGen /\ AllowFileJobEnqueueSpace /\ qBlocked = 0
       THEN /\ qQueued' = TRUE
            /\ qQueuedGen' = pinGen
       ELSE UNCHANGED <<qQueued, qQueuedGen>>
    /\ UNCHANGED <<dbOnDisk, dbState, dbRefs, dbCloseHolds, dbDeleting, dbPending, dbDrained,
                   cacheState, appClosing, syncRound, tombstoned, storeState, storeGen,
                   storeBuilding, buildGen, barrierHeld, offloadActive, offloadGen,
                   objPass, directReader, pinGen, qBlocked, qWorker, qCancelled,
                   carExists, tdMode, tdPC, offloadDoneClean>>

QueueWaitSlot ==
    /\ qWorker = "idle"
    /\ qQueued
    /\ qBlocked = 0
    /\ qWorker' = "waiting_slot"
    /\ UNCHANGED <<dbOnDisk, dbState, dbRefs, dbCloseHolds, dbDeleting, dbPending, dbDrained,
                   cacheState, appClosing, syncRound, tombstoned, storeState, storeGen,
                   storeBuilding, buildGen, barrierHeld, offloadActive, offloadGen,
                   objPass, directReader, pinActor, pinGen, qBlocked, qQueued,
                   qQueuedGen, qCancelled, carExists, tdMode, tdPC, offloadDoneClean>>

QueueClaimAfterSlot ==
    /\ qWorker = "waiting_slot"
    /\ IF qQueued /\ qBlocked = 0
       THEN /\ qWorker' = "running"
            /\ qCancelled' = FALSE
       ELSE /\ qWorker' = "idle"
            /\ UNCHANGED qCancelled
    /\ UNCHANGED <<dbOnDisk, dbState, dbRefs, dbCloseHolds, dbDeleting, dbPending, dbDrained,
                   cacheState, appClosing, syncRound, tombstoned, storeState, storeGen,
                   storeBuilding, buildGen, barrierHeld, offloadActive, offloadGen,
                   objPass, directReader, pinActor, pinGen, qBlocked, qQueued,
                   qQueuedGen, carExists, tdMode, tdPC, offloadDoneClean>>

QueueWorkerFinish ==
    /\ qWorker = "running"
    /\ qWorker' = "idle"
    /\ IF ~qCancelled /\ ~IsClosingOrOffloading /\ ~tombstoned /\ dbOnDisk
       THEN /\ carExists' = TRUE
            /\ qQueued' = FALSE
       ELSE UNCHANGED <<carExists, qQueued>>
    /\ qCancelled' = FALSE
    /\ UNCHANGED <<dbOnDisk, dbState, dbRefs, dbCloseHolds, dbDeleting, dbPending, dbDrained,
                   cacheState, appClosing, syncRound, tombstoned, storeState, storeGen,
                   storeBuilding, buildGen, barrierHeld, offloadActive, offloadGen,
                   objPass, directReader, pinActor, pinGen, qBlocked, qQueuedGen,
                   tdMode, tdPC, offloadDoneClean>>

-----------------------------------------------------------------------------
\* 7. Plain Evict (closeSpaceRuntime) Step-by-Step
-----------------------------------------------------------------------------
EvictStart ==
    /\ tdMode = "none"
    /\ ~tombstoned
    /\ dbOnDisk
    /\ tdMode' = "evict"
    /\ tdPC' = "e_evict1"
    /\ dbCloseHolds' = dbCloseHolds + 1 \* DeferSpaceStorageClose
    /\ UNCHANGED <<dbOnDisk, dbState, dbRefs, dbDeleting, dbPending, dbDrained,
                   cacheState, appClosing, syncRound, tombstoned, storeState, storeGen,
                   storeBuilding, buildGen, barrierHeld, offloadActive, offloadGen,
                   objPass, directReader, pinActor, pinGen, qBlocked, qQueued,
                   qQueuedGen, qWorker, qCancelled, carExists, offloadDoneClean>>

EvictCacheEnterClose ==
    /\ tdPC \in {"e_evict1", "e_evict2", "o_evict"}
    /\ cacheState = "active"
    /\ cacheState' = "closing"
    /\ appClosing' = appClosing + 1
    /\ UNCHANGED <<dbOnDisk, dbState, dbRefs, dbCloseHolds, dbDeleting, dbPending, dbDrained,
                   syncRound, tombstoned, storeState, storeGen, storeBuilding, buildGen,
                   barrierHeld, offloadActive, offloadGen, objPass, directReader,
                   pinActor, pinGen, qBlocked, qQueued, qQueuedGen, qWorker,
                   qCancelled, carExists, tdMode, tdPC, offloadDoneClean>>

EvictCacheFinishClose ==
    /\ tdPC \in {"e_evict1", "e_evict2", "o_evict"}
    /\ cacheState = "closing"
    /\ syncRound = "idle"
    /\ cacheState' = "empty"
    /\ appClosing' = appClosing - 1
    /\ MaybeCloseDB(dbRefs - 1, dbCloseHolds)
    /\ tdPC' = IF tdPC = "e_evict1" THEN "e_barrier"
               ELSE IF tdPC = "e_evict2" THEN "e_release_hold"
               ELSE "o_barrier"
    /\ UNCHANGED <<dbOnDisk, dbDeleting, dbPending, syncRound, tombstoned,
                   storeState, storeGen, storeBuilding, buildGen, barrierHeld,
                   offloadActive, offloadGen, objPass, directReader, pinActor,
                   pinGen, qBlocked, qQueued, qQueuedGen, qWorker, qCancelled,
                   carExists, tdMode, offloadDoneClean>>

EvictCacheAlreadyEmpty ==
    /\ tdPC \in {"e_evict1", "e_evict2", "o_evict"}
    /\ cacheState = "empty"
    /\ tdPC' = IF tdPC = "e_evict1" THEN "e_barrier"
               ELSE IF tdPC = "e_evict2" THEN "e_release_hold"
               ELSE "o_barrier"
    /\ UNCHANGED <<dbOnDisk, dbState, dbRefs, dbCloseHolds, dbDeleting, dbPending, dbDrained,
                   cacheState, appClosing, syncRound, tombstoned, storeState, storeGen,
                   storeBuilding, buildGen, barrierHeld, offloadActive, offloadGen,
                   objPass, directReader, pinActor, pinGen, qBlocked, qQueued,
                   qQueuedGen, qWorker, qCancelled, carExists, tdMode, offloadDoneClean>>

EvictBeginBarrier ==
    /\ tdPC = "e_barrier"
    /\ ~barrierHeld
    /\ ~storeBuilding
    /\ barrierHeld' = TRUE
    /\ appClosing' = appClosing + 1
    /\ IF storeState = "open"
       THEN /\ storeState' = "closing"
            /\ tdPC' = "e_store_close"
       ELSE /\ UNCHANGED storeState
            /\ tdPC' = "e_evict2"
    /\ UNCHANGED <<dbOnDisk, dbState, dbRefs, dbCloseHolds, dbDeleting, dbPending, dbDrained,
                   cacheState, syncRound, tombstoned, storeGen, storeBuilding, buildGen,
                   offloadActive, offloadGen, objPass, directReader, pinActor,
                   pinGen, qBlocked, qQueued, qQueuedGen, qWorker, qCancelled,
                   carExists, tdMode, offloadDoneClean>>

EvictStoreClose ==
    /\ tdPC = "e_store_close"
    /\ objPass = "idle"
    /\ storeState' = "none"
    /\ ReleaseCloseHold
    /\ tdPC' = "e_evict2"
    /\ UNCHANGED <<dbOnDisk, dbDeleting, dbPending, cacheState, appClosing,
                   syncRound, tombstoned, storeGen, storeBuilding, buildGen,
                   barrierHeld, offloadActive, offloadGen, objPass, directReader,
                   pinActor, pinGen, qBlocked, qQueued, qQueuedGen, qWorker,
                   qCancelled, carExists, tdMode, offloadDoneClean>>

EvictReleaseHoldAndEnd ==
    /\ tdPC = "e_release_hold"
    /\ ReleaseCloseHold
    /\ barrierHeld' = FALSE
    /\ appClosing' = appClosing - 1
    /\ tdMode' = "none"
    /\ tdPC' = "idle"
    /\ UNCHANGED <<dbOnDisk, dbDeleting, dbPending, cacheState, syncRound,
                   tombstoned, storeState, storeGen, storeBuilding, buildGen,
                   offloadActive, offloadGen, objPass, directReader, pinActor,
                   pinGen, qBlocked, qQueued, qQueuedGen, qWorker, qCancelled,
                   carExists, offloadDoneClean>>

-----------------------------------------------------------------------------
\* 8. OffloadSpace (Deleted, Idle/Non-Deleted, and Fault-Injected Retryable)
-----------------------------------------------------------------------------
OffloadStart(mode) ==
    /\ mode \in {"offload_delete", "offload_idle", "offload_fail"}
    /\ tdMode = "none"
    /\ offloadGen < MaxOffloads
    /\ dbOnDisk
    /\ ~dbDeleting
    /\ tombstoned' = (tombstoned \/ mode /= "offload_idle")
    /\ offloadDoneClean' = FALSE
    /\ dbDeleting' = TRUE
    /\ dbPending' = (dbState = "open") \* claimForDelete sets e.pending != nil when e != nil!
    /\ dbDrained' = (dbState = "closed" \/ (dbRefs = 0 /\ dbCloseHolds = 0))
    /\ tdMode' = mode
    /\ tdPC' = "o_evict"
    /\ UNCHANGED <<dbOnDisk, dbState, dbRefs, dbCloseHolds, cacheState, appClosing,
                   syncRound, storeState, storeGen, storeBuilding, buildGen,
                   barrierHeld, offloadActive, offloadGen, objPass, directReader,
                   pinActor, pinGen, qBlocked, qQueued, qQueuedGen, qWorker,
                   qCancelled, carExists>>

OffloadBeginBarrier ==
    /\ tdPC = "o_barrier"
    /\ ~barrierHeld
    /\ ~storeBuilding
    /\ barrierHeld' = TRUE
    /\ offloadActive' = TRUE
    /\ offloadGen' = offloadGen + 1
    /\ appClosing' = appClosing + 1
    /\ qBlocked' = qBlocked + 1
    /\ IF storeState = "open"
       THEN /\ storeState' = "closing"
            /\ tdPC' = "o_store_close"
       ELSE /\ UNCHANGED storeState
            /\ tdPC' = "o_cleanup_files"
    /\ UNCHANGED <<dbOnDisk, dbState, dbRefs, dbCloseHolds, dbDeleting, dbPending, dbDrained,
                   cacheState, syncRound, tombstoned, storeGen, storeBuilding, buildGen,
                   objPass, directReader, pinActor, pinGen, qQueued, qQueuedGen,
                   qWorker, qCancelled, carExists, tdMode, offloadDoneClean>>

OffloadStoreClose ==
    /\ tdPC = "o_store_close"
    /\ objPass = "idle"
    /\ storeState' = "none"
    /\ ReleaseCloseHold
    /\ tdPC' = "o_cleanup_files"
    /\ UNCHANGED <<dbOnDisk, dbDeleting, dbPending, cacheState, appClosing,
                   syncRound, tombstoned, storeGen, storeBuilding, buildGen,
                   barrierHeld, offloadActive, offloadGen, objPass, directReader,
                   pinActor, pinGen, qBlocked, qQueued, qQueuedGen, qWorker,
                   qCancelled, carExists, tdMode, offloadDoneClean>>

OffloadCleanupFiles ==
    /\ tdPC = "o_cleanup_files"
    /\ qQueued' = FALSE
    /\ qCancelled' = (qWorker = "running")
    /\ carExists' = FALSE
    /\ tdPC' = IF tdMode = "offload_fail" THEN "o_claim_release" ELSE "o_claim_delete"
    /\ UNCHANGED <<dbOnDisk, dbState, dbRefs, dbCloseHolds, dbDeleting, dbPending, dbDrained,
                   cacheState, appClosing, syncRound, tombstoned, storeState, storeGen,
                   storeBuilding, buildGen, barrierHeld, offloadActive, offloadGen,
                   objPass, directReader, pinActor, pinGen, qBlocked, qQueuedGen,
                   qWorker, tdMode, offloadDoneClean>>

OffloadClaimDelete ==
    /\ tdPC = "o_claim_delete"
    /\ dbDrained
    /\ dbState' = "closed"
    /\ dbOnDisk' = FALSE
    /\ dbDeleting' = FALSE
    /\ dbPending' = FALSE
    /\ qBlocked' = qBlocked - 1
    /\ barrierHeld' = FALSE
    /\ offloadActive' = FALSE
    /\ appClosing' = appClosing - 1
    /\ tdMode' = "none"
    /\ tdPC' = "idle"
    /\ offloadDoneClean' = TRUE
    /\ UNCHANGED <<dbRefs, dbCloseHolds, dbDrained, cacheState, syncRound,
                   tombstoned, storeState, storeGen, storeBuilding, buildGen,
                   offloadGen, objPass, directReader, pinActor, pinGen,
                   qQueued, qQueuedGen, qWorker, qCancelled, carExists>>

OffloadClaimReleaseOnError ==
    /\ tdPC = "o_claim_release"
    /\ dbState' = IF dbRefs = 0 /\ dbCloseHolds = 0 THEN "closed" ELSE dbState
    /\ dbDeleting' = FALSE
    /\ dbPending' = FALSE
    /\ dbDrained' = FALSE
    /\ qBlocked' = qBlocked - 1
    /\ barrierHeld' = FALSE
    /\ offloadActive' = FALSE
    /\ appClosing' = appClosing - 1
    /\ tdMode' = "none"
    /\ tdPC' = "idle"
    /\ UNCHANGED <<dbOnDisk, dbRefs, dbCloseHolds, cacheState, syncRound,
                   tombstoned, storeState, storeGen, storeBuilding, buildGen,
                   offloadGen, objPass, directReader, pinActor, pinGen,
                   qQueued, qQueuedGen, qWorker, qCancelled, carExists, offloadDoneClean>>

TerminalIdle ==
    /\ (offloadDoneClean \/ offloadGen = MaxOffloads)
    /\ tdMode = "none"
    /\ ~storeBuilding
    /\ objPass = "idle"
    /\ syncRound = "idle"
    /\ directReader = "idle"
    /\ pinActor = "idle"
    /\ qWorker = "idle"
    /\ UNCHANGED vars

Next ==
    \/ ReactivateAfterIdleOffload
    \/ StartCacheLoad
    \/ FinishCacheLoadSuccess
    \/ AbortCacheLoadOnClosing
    \/ StartStoreBuild
    \/ FinishStoreBuild
    \/ SyncRoundStart
    \/ SyncRoundReenter
    \/ SyncRoundFinish
    \/ ObjPassStart
    \/ ObjPassFireSubscriber
    \/ ObjPassFinish
    \/ DirectReaderAcquire
    \/ DirectReaderRelease
    \/ PinFindRow
    \/ PinEnqueue
    \/ QueueWaitSlot
    \/ QueueClaimAfterSlot
    \/ QueueWorkerFinish
    \/ EvictStart
    \/ EvictCacheEnterClose
    \/ EvictCacheFinishClose
    \/ EvictCacheAlreadyEmpty
    \/ EvictBeginBarrier
    \/ EvictStoreClose
    \/ EvictReleaseHoldAndEnd
    \/ OffloadStart("offload_delete")
    \/ OffloadStart("offload_idle")
    \/ OffloadStart("offload_fail")
    \/ OffloadBeginBarrier
    \/ OffloadStoreClose
    \/ OffloadCleanupFiles
    \/ OffloadClaimDelete
    \/ OffloadClaimReleaseOnError
    \/ TerminalIdle

-----------------------------------------------------------------------------
\* Safety Invariants
-----------------------------------------------------------------------------

\* 1. Never close sqlite (<spaceId>.db) while commonspace is active, an Object
\*    write/reparent pass is executing, or a direct HoldStorage() reader holds a ref.
InvNoUseAfterDBClose ==
    (cacheState = "active" \/ objPass /= "idle" \/ directReader = "holding")
        => (dbState = "open" /\ dbOnDisk)

\* 2. While a clean OffloadSpace stands (until an explicit non-tombstoned reactivation),
\*    no late sync/readsync/Pin/Queue worker can resurrect the Store, reload commonspace,
\*    enqueue a job, or recreate a CAR.
InvNoResurrectionAfterCleanOffload ==
    offloadDoneClean =>
        /\ ~dbOnDisk
        /\ dbState = "closed"
        /\ cacheState = "empty"
        /\ storeState = "none"
        /\ ~qQueued
        /\ ~carExists

\* 3. Even after an idle OffloadSpace + reactivation into generation G > 0, no queued
\*    job can ever originate from a stale pre-offload handle (generation < offloadGen).
InvNoStaleHandleJobQueued ==
    (qQueued /\ tdMode = "none") => (qQueuedGen = offloadGen)

\* 4. If OffloadSpace aborted on a sweep/file error, <spaceId>.db stays on disk as retry gate.
InvRetryGatePreserved ==
    (tombstoned /\ ~offloadDoneClean /\ tdMode = "none") => dbOnDisk

\* 5. Reference counts never underflow.
InvRefCountsNonNegative ==
    /\ dbRefs >= 0
    /\ dbCloseHolds >= 0
    /\ appClosing >= 0
    /\ qBlocked >= 0

=============================================================================
