---------------------------- MODULE SpaceLifecycleAsIs ----------------------------
(***************************************************************************)
(* One space, as the SDK tears it down today: two registries that look     *)
(* each other up lazily.                                                   *)
(*                                                                         *)
(*   - the space cache (anysyncx.spaceCache, an ocache) holds the          *)
(*     commonspace;                                                        *)
(*   - Service.stores holds the spaceobjects.Store, built on demand by     *)
(*     storeOnceCtx, with the `building` flight and the `offloading`       *)
(*     barrier;                                                            *)
(*   - the storage provider holds the delete claim.                        *)
(*                                                                         *)
(* The commonspace reaches the Store through the registry (GetTree ->      *)
(* storeForSync); the Store reaches the commonspace through the cache      *)
(* (loadObject -> App.GetSpace). Either lookup can create the other half.  *)
(*                                                                         *)
(* Modeled paths: Spaces().Get (U), an inbound head update (I), a Store    *)
(* worker (W), OffloadSpace (O) and Evict (E).                             *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Stores,     \* Store instances that can ever be built
    None,
    DoOffload,  \* O runs
    DoEvict,    \* E runs
    WithPass    \* U may call Get from inside a subscriber pass of the Store

VARIABLES
    cs,         \* space-cache entry: "none" | "loading" | "active" | "closing"
    claim,      \* storage claimed for delete
    file,       \* any-sync storage file exists
    tomb,       \* tech-space row is a tombstone
    storeMap,   \* Service.stores[space]
    building,   \* Service.building[space]
    barrier,    \* Service.offloading[space]
    sst,        \* Store instance state: "unborn" | "live" | "closed"
    colls,      \* SDK collections of the space: "present" | "dropped"
    dirty,      \* ghost: a Store was built on, or wrote to, swept collections
    pass,       \* a subscriber pass of the Store is running; Store.Close waits for it
    upc, uStore, uPass,
    ipc, iStore,
    wpc, wStore,
    opc, oStore,
    epc, eStore

vars == <<cs, claim, file, tomb, storeMap, building, barrier, sst, colls, dirty,
          pass, upc, uStore, uPass, ipc, iStore, wpc, wStore, opc, oStore, epc, eStore>>

Unborn == {s \in Stores : sst[s] = "unborn"}
Live   == {s \in Stores : sst[s] = "live"}

Init ==
    /\ \E s \in Stores :
          /\ sst = [x \in Stores |-> IF x = s THEN "live" ELSE "unborn"]
          /\ storeMap = s
    /\ cs = "active" /\ claim = FALSE /\ file = TRUE /\ tomb = FALSE
    /\ building = FALSE /\ barrier = FALSE
    /\ colls = "present" /\ dirty = FALSE /\ pass = FALSE
    /\ upc = "idle" /\ uStore = None /\ uPass = FALSE
    /\ ipc = "idle" /\ iStore = None
    /\ wpc = "idle" /\ wStore = None
    /\ opc = "idle" /\ oStore = None
    /\ epc = "idle" /\ eStore = None

\* App.GetSpace's load: NewSpace opens the storage; a claimed or missing
\* store fails it.
LoadOk == file /\ ~claim

(***************************************************************************)
(* U: Service.Get -> load: App.GetSpace, then plain storeFor.              *)
(***************************************************************************)
UStart ==
    /\ upc = "idle" /\ ~tomb
    /\ \/ /\ WithPass /\ ~pass /\ storeMap # None /\ sst[storeMap] = "live"
          /\ pass' = TRUE /\ uPass' = TRUE
       \/ /\ UNCHANGED <<pass, uPass>>
    /\ upc' = "gs"
    /\ UNCHANGED <<cs, claim, file, tomb, storeMap, building, barrier, sst, colls, dirty,
                   uStore, ipc, iStore, wpc, wStore, opc, oStore, epc, eStore>>

UGetSpace ==
    /\ upc = "gs"
    /\ \/ /\ cs = "active" /\ upc' = "sf" /\ cs' = cs
       \/ /\ cs = "none" /\ cs' = "loading" /\ upc' = "ld"
    /\ UNCHANGED <<claim, file, tomb, storeMap, building, barrier, sst, colls, dirty,
                   pass, uStore, uPass, ipc, iStore, wpc, wStore, opc, oStore, epc, eStore>>

ULoad ==
    /\ upc = "ld"
    /\ IF LoadOk THEN cs' = "active" /\ upc' = "sf"
                 ELSE cs' = "none" /\ upc' = "end"
    /\ UNCHANGED <<claim, file, tomb, storeMap, building, barrier, sst, colls, dirty,
                   pass, uStore, uPass, ipc, iStore, wpc, wStore, opc, oStore, epc, eStore>>

\* Plain storeOnce: waits on the barrier with no ctx, runs no build check.
UStoreFor ==
    /\ upc = "sf" /\ ~barrier
    /\ \/ /\ storeMap # None /\ uStore' = storeMap /\ upc' = "end" /\ building' = building
       \/ /\ storeMap = None /\ ~building /\ building' = TRUE /\ upc' = "bd" /\ uStore' = uStore
    /\ UNCHANGED <<cs, claim, file, tomb, storeMap, barrier, sst, colls, dirty,
                   pass, uPass, ipc, iStore, wpc, wStore, opc, oStore, epc, eStore>>

UBuild ==
    /\ upc = "bd"
    /\ \E s \in Unborn :
          /\ sst' = [sst EXCEPT ![s] = "live"]
          /\ storeMap' = s /\ uStore' = s
    /\ building' = FALSE
    /\ dirty' = (dirty \/ colls = "dropped")
    /\ upc' = "end"
    /\ UNCHANGED <<cs, claim, file, tomb, barrier, colls, pass, uPass,
                   ipc, iStore, wpc, wStore, opc, oStore, epc, eStore>>

UEnd ==
    /\ upc = "end"
    /\ upc' = "done"
    /\ IF uPass THEN pass' = FALSE /\ uPass' = FALSE ELSE UNCHANGED <<pass, uPass>>
    /\ UNCHANGED <<cs, claim, file, tomb, storeMap, building, barrier, sst, colls, dirty,
                   uStore, ipc, iStore, wpc, wStore, opc, oStore, epc, eStore>>

(***************************************************************************)
(* I: an inbound head update, routed while the commonspace is registered:  *)
(* GetTree -> storeForSync -> Store.Get -> loadObject -> App.GetSpace.     *)
(***************************************************************************)
IStart ==
    /\ ipc = "idle" /\ cs = "active"
    /\ ipc' = "sfs"
    /\ UNCHANGED <<cs, claim, file, tomb, storeMap, building, barrier, sst, colls, dirty,
                   pass, upc, uStore, uPass, iStore, wpc, wStore, opc, oStore, epc, eStore>>

IStoreForSync ==
    /\ ipc = "sfs"
    /\ \/ /\ barrier /\ ipc' = "done" /\ UNCHANGED <<iStore, building>>
       \/ /\ ~barrier /\ storeMap # None /\ iStore' = storeMap /\ ipc' = "use" /\ building' = building
       \/ /\ ~barrier /\ storeMap = None /\ ~building /\ building' = TRUE /\ ipc' = "chk" /\ iStore' = iStore
    /\ UNCHANGED <<cs, claim, file, tomb, storeMap, barrier, sst, colls, dirty,
                   pass, upc, uStore, uPass, wpc, wStore, opc, oStore, epc, eStore>>

\* checkSpaceStoreBuild
ICheck ==
    /\ ipc = "chk"
    /\ IF barrier \/ ~file \/ tomb
          THEN building' = FALSE /\ ipc' = "done"
          ELSE building' = building /\ ipc' = "bd"
    /\ UNCHANGED <<cs, claim, file, tomb, storeMap, barrier, sst, colls, dirty,
                   pass, upc, uStore, uPass, iStore, wpc, wStore, opc, oStore, epc, eStore>>

IBuild ==
    /\ ipc = "bd"
    /\ \E s \in Unborn :
          /\ sst' = [sst EXCEPT ![s] = "live"]
          /\ storeMap' = s /\ iStore' = s
    /\ building' = FALSE
    /\ dirty' = (dirty \/ colls = "dropped")
    /\ ipc' = "use"
    /\ UNCHANGED <<cs, claim, file, tomb, barrier, colls, pass, upc, uStore, uPass,
                   wpc, wStore, opc, oStore, epc, eStore>>

\* Store.Get -> loadObject: a closed Store refuses; a live one resolves the
\* commonspace through the cache, loading it when absent, then applies.
UseStore(pc, st, next) ==
    /\ pc = "use"
    /\ \/ /\ sst[st] # "live" /\ next = "done" /\ UNCHANGED <<cs, dirty>>
       \/ /\ sst[st] = "live" /\ cs = "active"
          /\ dirty' = (dirty \/ colls = "dropped")
          /\ next = "done" /\ cs' = cs
       \/ /\ sst[st] = "live" /\ cs = "none"
          /\ cs' = "loading" /\ next = "ld" /\ dirty' = dirty

ReloadSpace(pc, next) ==
    /\ pc = "ld"
    /\ IF LoadOk THEN cs' = "active" /\ next = "use"
                 ELSE cs' = "none" /\ next = "done"

IUse ==
    /\ \E n \in {"done", "ld"} : UseStore(ipc, iStore, n) /\ ipc' = n
    /\ UNCHANGED <<claim, file, tomb, storeMap, building, barrier, sst, colls,
                   pass, upc, uStore, uPass, iStore, wpc, wStore, opc, oStore, epc, eStore>>

ILoad ==
    /\ \E n \in {"use", "done"} : ReloadSpace(ipc, n) /\ ipc' = n
    /\ UNCHANGED <<claim, file, tomb, storeMap, building, barrier, sst, colls, dirty,
                   pass, upc, uStore, uPass, iStore, wpc, wStore, opc, oStore, epc, eStore>>

(***************************************************************************)
(* W: a worker of the published Store (drainer, reindex sweep, read-state  *)
(* materializer) loading an object.                                        *)
(***************************************************************************)
WStart ==
    /\ wpc = "idle" /\ storeMap # None /\ sst[storeMap] = "live"
    /\ wStore' = storeMap /\ wpc' = "use"
    /\ UNCHANGED <<cs, claim, file, tomb, storeMap, building, barrier, sst, colls, dirty,
                   pass, upc, uStore, uPass, ipc, iStore, opc, oStore, epc, eStore>>

WUse ==
    /\ \E n \in {"done", "ld"} : UseStore(wpc, wStore, n) /\ wpc' = n
    /\ UNCHANGED <<claim, file, tomb, storeMap, building, barrier, sst, colls,
                   pass, upc, uStore, uPass, ipc, iStore, wStore, opc, oStore, epc, eStore>>

WLoad ==
    /\ \E n \in {"use", "done"} : ReloadSpace(wpc, n) /\ wpc' = n
    /\ UNCHANGED <<claim, file, tomb, storeMap, building, barrier, sst, colls, dirty,
                   pass, upc, uStore, uPass, ipc, iStore, wStore, opc, oStore, epc, eStore>>

(***************************************************************************)
(* O: Delete -> OffloadSpace.                                              *)
(***************************************************************************)
OTomb ==
    /\ DoOffload /\ opc = "idle" /\ epc \in {"idle", "done"}
    /\ tomb' = TRUE /\ opc' = "claim"
    /\ UNCHANGED <<cs, claim, file, storeMap, building, barrier, sst, colls, dirty,
                   pass, upc, uStore, uPass, ipc, iStore, wpc, wStore, oStore, epc, eStore>>

OClaim ==
    /\ opc = "claim" /\ ~claim
    /\ claim' = TRUE /\ opc' = "ev"
    /\ UNCHANGED <<cs, file, tomb, storeMap, building, barrier, sst, colls, dirty,
                   pass, upc, uStore, uPass, ipc, iStore, wpc, wStore, oStore, epc, eStore>>

\* EvictSpace: waits out a load, closes a loaded space.
EvictStep(pc, from, mid, to) ==
    \/ /\ pc = from /\ cs = "active" /\ cs' = "closing" /\ to = mid
    \/ /\ pc = from /\ cs = "none" /\ cs' = cs /\ to # mid
    \/ /\ pc = mid /\ cs' = "none" /\ to # mid

OEvict ==
    /\ \E n \in {"ev2", "bar"} : EvictStep(opc, "ev", "ev2", n) /\ opc' = n
    /\ UNCHANGED <<claim, file, tomb, storeMap, building, barrier, sst, colls, dirty,
                   pass, upc, uStore, uPass, ipc, iStore, wpc, wStore, oStore, epc, eStore>>

\* beginOffloadRuntime
OBarrier ==
    /\ opc = "bar" /\ ~barrier /\ ~building
    /\ barrier' = TRUE /\ oStore' = storeMap /\ storeMap' = None
    /\ opc' = "cls"
    /\ UNCHANGED <<cs, claim, file, tomb, building, sst, colls, dirty,
                   pass, upc, uStore, uPass, ipc, iStore, wpc, wStore, epc, eStore>>

\* Store.Close waits out a subscriber pass.
OCloseStore ==
    /\ opc = "cls"
    /\ IF oStore = None THEN sst' = sst
       ELSE ~pass /\ sst' = [sst EXCEPT ![oStore] = "closed"]
    /\ opc' = "swp"
    /\ UNCHANGED <<cs, claim, file, tomb, storeMap, building, barrier, colls, dirty,
                   pass, upc, uStore, uPass, ipc, iStore, wpc, wStore, oStore, epc, eStore>>

OSweep ==
    /\ opc = "swp"
    /\ colls' = "dropped" /\ opc' = "del"
    /\ UNCHANGED <<cs, claim, file, tomb, storeMap, building, barrier, sst, dirty,
                   pass, upc, uStore, uPass, ipc, iStore, wpc, wStore, oStore, epc, eStore>>

ODelete ==
    /\ opc = "del"
    /\ file' = FALSE /\ claim' = FALSE /\ opc' = "unbar"
    /\ UNCHANGED <<cs, tomb, storeMap, building, barrier, sst, colls, dirty,
                   pass, upc, uStore, uPass, ipc, iStore, wpc, wStore, oStore, epc, eStore>>

OUnbar ==
    /\ opc = "unbar"
    /\ barrier' = FALSE /\ opc' = "done"
    /\ UNCHANGED <<cs, claim, file, tomb, storeMap, building, sst, colls, dirty,
                   pass, upc, uStore, uPass, ipc, iStore, wpc, wStore, oStore, epc, eStore>>

(***************************************************************************)
(* E: Evict -> closeSpaceRuntime: evict, take the Store, close it, evict   *)
(* again.                                                                  *)
(***************************************************************************)
EStart ==
    /\ DoEvict /\ epc = "idle" /\ opc = "idle"
    /\ epc' = "ev"
    /\ UNCHANGED <<cs, claim, file, tomb, storeMap, building, barrier, sst, colls, dirty,
                   pass, upc, uStore, uPass, ipc, iStore, wpc, wStore, opc, oStore, eStore>>

EEvict ==
    /\ \E n \in {"ev2", "take"} : EvictStep(epc, "ev", "ev2", n) /\ epc' = n
    /\ UNCHANGED <<claim, file, tomb, storeMap, building, barrier, sst, colls, dirty,
                   pass, upc, uStore, uPass, ipc, iStore, wpc, wStore, opc, oStore, eStore>>

ETake ==
    /\ epc = "take" /\ ~barrier /\ ~building
    /\ eStore' = storeMap /\ storeMap' = None /\ epc' = "cls"
    /\ UNCHANGED <<cs, claim, file, tomb, building, barrier, sst, colls, dirty,
                   pass, upc, uStore, uPass, ipc, iStore, wpc, wStore, opc, oStore>>

ECloseStore ==
    /\ epc = "cls"
    /\ IF eStore = None THEN sst' = sst
       ELSE ~pass /\ sst' = [sst EXCEPT ![eStore] = "closed"]
    /\ epc' = "ev3"
    /\ UNCHANGED <<cs, claim, file, tomb, storeMap, building, barrier, colls, dirty,
                   pass, upc, uStore, uPass, ipc, iStore, wpc, wStore, opc, oStore, eStore>>

EEvictAgain ==
    /\ \E n \in {"ev4", "done"} : EvictStep(epc, "ev3", "ev4", n) /\ epc' = n
    /\ UNCHANGED <<claim, file, tomb, storeMap, building, barrier, sst, colls, dirty,
                   pass, upc, uStore, uPass, ipc, iStore, wpc, wStore, opc, oStore, eStore>>

Terminated ==
    /\ upc \in {"idle", "done"} /\ ipc \in {"idle", "done"} /\ wpc \in {"idle", "done"}
    /\ opc \in {"idle", "done"} /\ epc \in {"idle", "done"}

Next ==
    \/ UStart \/ UGetSpace \/ ULoad \/ UStoreFor \/ UBuild \/ UEnd
    \/ IStart \/ IStoreForSync \/ ICheck \/ IBuild \/ IUse \/ ILoad
    \/ WStart \/ WUse \/ WLoad
    \/ OTomb \/ OClaim \/ OEvict \/ OBarrier \/ OCloseStore \/ OSweep \/ ODelete \/ OUnbar
    \/ EStart \/ EEvict \/ ETake \/ ECloseStore \/ EEvictAgain
    \/ (Terminated /\ UNCHANGED vars)

Spec == Init /\ [][Next]_vars

(***************************************************************************)
(* What a teardown is expected to guarantee.                               *)
(***************************************************************************)

\* A finished offload leaves no Store for the space.
InvOffloadLeavesNoStore == (opc = "done") => (Live = {})

\* Nothing builds on, or writes to, the collections after their sweep.
InvNoUseAfterSweep == ~dirty

\* One Store instance per space at a time.
InvOneLiveStore == Cardinality(Live) <= 1

=============================================================================
