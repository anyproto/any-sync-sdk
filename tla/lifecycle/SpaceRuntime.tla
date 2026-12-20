------------------------------- MODULE SpaceRuntime -------------------------------
(***************************************************************************)
(* One space under a single owner: one cache entry holds the whole runtime *)
(* (storage handle, commonspace, Store, callback registration), built by   *)
(* the entry's load and torn down by its close.                            *)
(*                                                                         *)
(* Rules modeled:                                                          *)
(*   R1. Only the load builds a runtime; nothing else creates any part.    *)
(*   R2. Parts hold direct references to each other; a callback resolves   *)
(*       the published runtime and never loads. A runtime is published     *)
(*       last, when every part is built and started.                       *)
(*   R3. The load checks admission (SDK closing, tombstone) itself.        *)
(*   R4. Detached: the load belongs to the cache. It runs while a caller   *)
(*       waits for it and no caller's cancellation reaches the others.     *)
(*   R5. CancelLoads: Exclusive(id, fn) takes the id at once. A load in    *)
(*       flight is cancelled and drained, a loaded value is closed, then   *)
(*       fn runs while the id cannot load ("held"). Offload is             *)
(*       Exclusive(sweep + delete file), Evict is Exclusive with no body,  *)
(*       a seeded create is Exclusive that keeps a loaded value.           *)
(*   R6. RecheckRow: the offload reads the row again inside its section    *)
(*       and leaves a space that is no longer deleted.                     *)
(*   R7. SessionState: the set of trees stored but not materialized lives  *)
(*       outside the runtime; only an offload clears it.                   *)
(*   R8. A read-only storage reader never cancels a load: it borrows a     *)
(*       loaded runtime like a callback, skips a load in flight, and holds *)
(*       an absent id while it reads.                                      *)
(*                                                                         *)
(* Each rule has a switch that restores today's behaviour:                 *)
(*   AdmitInLoad = FALSE: the caller reads the row before Get.             *)
(*   Detached = FALSE: the load runs on its first caller's context and a   *)
(*     joined caller retries an aborted load at most MaxRetry times.       *)
(*   CancelLoads = FALSE: a teardown waits for a load in flight.           *)
(*   RecheckRow = FALSE: the offload acts on the row its caller read.      *)
(*   SessionState = FALSE: the set dies with the runtime that filled it.   *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Getters,     \* callers of Get
    Cancellers,  \* getters whose context may be cancelled while they wait
    Deriver,     \* a getter that first builds storage from a seed, or None
    None,
    Starts,      \* initial states: subset of {"absent", "local", "loaded"}
    NetUp,       \* a pull from the network can complete
    EnableX,     \* Delete -> offload runs
    EnableE,     \* Evict runs
    EnableS,     \* SDK.Close runs
    EnableR,     \* a read-only storage reader runs (discovery keys, account deletion)
    AdmitInLoad, \* R3
    Detached,    \* R4
    CancelLoads, \* R5
    RecheckRow,  \* R6
    SessionState,\* R7
    Recreate,    \* the seeded create may clear the tombstone first (1-1 re-add)
    Parks,       \* a callback may leave a tree stored but not materialized
    MaxRetry

VARIABLES
    ent,      \* cache entry: "none" | "loading" | "active" | "closing" | "held"
    lpc,      \* load task: "idle" | "admit" | "storage" | "pull" | "cs" | "store" | "pub" | "unwind"
    lcancel,  \* the load's context is cancelled
    lstarter, \* the getter whose Get created the entry
    db, csl, store, pub,   \* runtime parts: storage open, commonspace, Store, callback registration
    file, colls, tomb, shut,
    dirty,    \* ghost: a Store was built on, or wrote to, swept collections
    stale,    \* ghost: an offload swept a space that was no longer deleted
    owed,     \* a tree is in storage and not in the projection
    park,     \* the retry set knows about it
    mark,     \* Close saved the catch-up watermark
    gpc,      \* getter: "idle" | "seed" | "drain" | "mk" | "wait" | "done" | "fail" | "gone" | "aborted"
    joined,   \* getter waits on the load in flight
    retries,
    cpc,      \* callback: "idle" | "held" (inside the Store)
    rpc,      \* storage reader outside the runtime: "idle" | "sect" | "done" | "skip"
    xpc, epc, spc

vars == <<ent, lpc, lcancel, lstarter, db, csl, store, pub, file, colls, tomb, shut,
          dirty, stale, owed, park, mark, gpc, joined, retries, cpc, rpc, xpc, epc, spc>>

rt   == <<db, csl, store, pub>>
disk == <<file, colls, tomb>>
ghost == <<dirty, stale>>
sess == <<owed, park, mark>>

Init ==
    /\ \E s \in Starts :
          /\ file = (s # "absent")
          /\ ent = IF s = "loaded" THEN "active" ELSE "none"
          /\ db = (s = "loaded") /\ csl = (s = "loaded")
          /\ store = (s = "loaded") /\ pub = (s = "loaded")
    /\ lpc = "idle" /\ lcancel = FALSE /\ lstarter = None
    /\ colls = "present" /\ tomb = FALSE /\ shut = FALSE /\ dirty = FALSE
    /\ stale = FALSE /\ owed = FALSE /\ park = FALSE /\ mark = FALSE
    /\ gpc = [g \in Getters |-> "idle"]
    /\ joined = [g \in Getters |-> FALSE]
    /\ retries = [g \in Getters |-> 0]
    /\ cpc = "idle" /\ rpc = "idle" /\ xpc = "idle" /\ epc = "idle" /\ spc = "idle"

(***************************************************************************)
(* The load task.                                                          *)
(***************************************************************************)

\* The load ends without a value. A verdict fails every joined getter; an
\* abort (cancelled context) sends them back to Get. An entry taken by an
\* exclusive section stays with it.
LoadEnds(verdict) ==
    /\ ent' = IF ent = "loading" THEN "none" ELSE ent
    /\ lpc' = "idle" /\ lstarter' = None /\ lcancel' = FALSE
    /\ IF verdict
          THEN /\ gpc' = [g \in Getters |-> IF joined[g] THEN "fail" ELSE gpc[g]]
               /\ retries' = retries
          ELSE /\ gpc' = [g \in Getters |->
                    IF joined[g] /\ ~Detached /\ retries[g] >= MaxRetry THEN "aborted" ELSE gpc[g]]
               /\ retries' = [g \in Getters |->
                    IF joined[g] /\ ~Detached THEN retries[g] + 1 ELSE retries[g]]
    /\ joined' = [g \in Getters |-> FALSE]

LAdmit ==
    /\ lpc = "admit"
    /\ IF shut \/ (AdmitInLoad /\ tomb)
          THEN LoadEnds(TRUE) /\ UNCHANGED <<rt, disk>>
          ELSE /\ lpc' = "storage"
               /\ UNCHANGED <<ent, lcancel, lstarter, rt, disk, gpc, joined, retries>>
    /\ UNCHANGED <<shut, ghost, sess, cpc, rpc, xpc, epc, spc>>

LStorage ==
    /\ lpc = "storage"
    /\ IF file THEN db' = TRUE /\ lpc' = "cs" ELSE db' = db /\ lpc' = "pull"
    /\ UNCHANGED <<ent, lcancel, lstarter, csl, store, pub, disk, shut, ghost, sess,
                   gpc, joined, retries, cpc, rpc, xpc, epc, spc>>

\* A pull waits on the network until it answers or the load is cancelled.
LPull ==
    /\ lpc = "pull"
    /\ \/ /\ lcancel /\ LoadEnds(FALSE) /\ UNCHANGED <<rt, disk>>
       \/ /\ ~lcancel /\ NetUp
          /\ file' = TRUE /\ db' = TRUE /\ lpc' = "cs"
          /\ UNCHANGED <<ent, lcancel, lstarter, csl, store, pub, colls, tomb, gpc, joined, retries>>
       \/ /\ ~lcancel /\ NetUp
          /\ LoadEnds(TRUE) /\ UNCHANGED <<rt, disk>>
    /\ UNCHANGED <<shut, ghost, sess, cpc, rpc, xpc, epc, spc>>

\* "cs" is NewSpace and Init, "store" is Attach and Start. Nothing can
\* reach the runtime yet: it is published last.
LBuild ==
    /\ lpc \in {"cs", "store"}
    /\ IF lcancel
          THEN lpc' = "unwind" /\ UNCHANGED <<rt, dirty, colls>>
          ELSE \/ /\ lpc = "cs" /\ csl' = TRUE /\ lpc' = "store"
                  /\ UNCHANGED <<db, store, pub, dirty, colls>>
               \* A Store over swept collections of a deleted space is the
               \* defect; for a space created again it makes them anew.
               \/ /\ lpc = "store" /\ store' = TRUE /\ lpc' = "pub"
                  /\ dirty' = (dirty \/ (colls = "dropped" /\ tomb))
                  /\ colls' = IF tomb THEN colls ELSE "present"
                  /\ UNCHANGED <<db, csl, pub>>
    /\ UNCHANGED <<ent, lcancel, lstarter, file, tomb, shut, stale, sess,
                   gpc, joined, retries, cpc, rpc, xpc, epc, spc>>

\* Publishing makes the runtime ready: callbacks resolve it and the entry
\* becomes active, unless the load was cancelled or the cache closed.
LPublish ==
    /\ lpc = "pub"
    /\ IF lcancel \/ shut
          THEN /\ lpc' = "unwind"
               /\ UNCHANGED <<ent, lcancel, lstarter, rt, gpc, joined, retries>>
          ELSE /\ pub' = TRUE /\ ent' = "active" /\ lpc' = "idle" /\ lstarter' = None
               /\ gpc' = [g \in Getters |-> IF joined[g] THEN "done" ELSE gpc[g]]
               /\ joined' = [g \in Getters |-> FALSE]
               /\ UNCHANGED <<lcancel, db, csl, store, retries>>
    /\ UNCHANGED <<disk, shut, ghost, sess, cpc, rpc, xpc, epc, spc>>

\* Unwinding closes the parts in reverse once no callback is inside.
LUnwind ==
    /\ lpc = "unwind" /\ cpc = "idle"
    /\ pub' = FALSE /\ store' = FALSE /\ csl' = FALSE /\ db' = FALSE
    /\ LoadEnds(~lcancel)
    /\ park' = (park /\ SessionState)
    /\ UNCHANGED <<disk, shut, ghost, owed, mark, cpc, rpc, xpc, epc, spc>>

(***************************************************************************)
(* Taking the id for an exclusive section.                                 *)
(***************************************************************************)
Take(next) ==
    \/ /\ ent = "loading" /\ CancelLoads
       /\ ent' = "closing" /\ lcancel' = TRUE /\ pub' = pub /\ next = "drain"
    \/ /\ ent = "active"
       /\ ent' = "closing" /\ pub' = FALSE /\ lcancel' = lcancel /\ next = "close"
    \/ /\ ent = "none"
       /\ ent' = "held" /\ UNCHANGED <<pub, lcancel>> /\ next = "sect"

\* The cancelled load has unwound, or the loaded value closes: unpublished
\* at Take, closed once no callback is inside.
Settle(pc) ==
    \/ /\ pc = "drain" /\ lpc = "idle"
       /\ ent' = "held" /\ UNCHANGED <<db, csl, store, owed, park>>
    \/ /\ pc = "close" /\ cpc = "idle"
       /\ ent' = "held" /\ store' = FALSE /\ csl' = FALSE /\ db' = FALSE
       /\ owed' = owed /\ park' = (park /\ SessionState)

(***************************************************************************)
(* Get.                                                                    *)
(***************************************************************************)
GStart(g) ==
    /\ gpc[g] = "idle"
    /\ gpc' = [gpc EXCEPT ![g] =
          CASE g = Deriver -> "seed"
            [] g # Deriver /\ ~AdmitInLoad /\ tomb -> "fail"
            [] OTHER -> "wait"]
    /\ UNCHANGED <<ent, lpc, lcancel, lstarter, rt, disk, shut, ghost, sess, joined, retries,
                   cpc, rpc, xpc, epc, spc>>

\* Seeded create: an exclusive section that leaves a loaded space alone.
\* Without CancelLoads the creator can only join the load in flight. A
\* re-add of a deleted space (Recreate) takes the id whatever it holds.
GSeed(g) ==
    /\ gpc[g] = "seed"
    /\ \/ /\ shut \/ (tomb /\ ~Recreate)
          /\ gpc' = [gpc EXCEPT ![g] = "fail"] /\ UNCHANGED <<ent, lcancel, pub>>
       \/ /\ ~shut /\ ~tomb /\ (ent = "active" \/ (ent = "loading" /\ ~CancelLoads))
          /\ gpc' = [gpc EXCEPT ![g] = "wait"] /\ UNCHANGED <<ent, lcancel, pub>>
       \/ /\ ~shut /\ (tomb \/ ent # "active")
          /\ \E n \in {"drain", "close", "sect"} :
                /\ Take(n)
                /\ gpc' = [gpc EXCEPT ![g] = IF n = "sect" THEN "mk" ELSE n]
    /\ UNCHANGED <<lpc, lstarter, db, csl, store, disk, shut, ghost, sess, joined, retries,
                   cpc, rpc, xpc, epc, spc>>

GDrain(g) ==
    /\ gpc[g] \in {"drain", "close"}
    /\ Settle(gpc[g])
    /\ gpc' = [gpc EXCEPT ![g] = "mk"]
    /\ UNCHANGED <<lpc, lcancel, lstarter, pub, disk, shut, ghost, mark, joined, retries,
                   cpc, rpc, xpc, epc, spc>>

\* The section body reads the row: a delete may have landed after the
\* caller read it. Storage first, then the row, both inside the section.
GMake(g) ==
    /\ gpc[g] = "mk"
    /\ ent' = "none"
    /\ IF shut \/ (tomb /\ ~Recreate)
          THEN gpc' = [gpc EXCEPT ![g] = "fail"] /\ UNCHANGED <<file, tomb>>
          ELSE gpc' = [gpc EXCEPT ![g] = "wait"] /\ file' = TRUE /\ tomb' = FALSE
    /\ UNCHANGED <<lpc, lcancel, lstarter, rt, colls, shut, ghost, sess, joined, retries,
                   cpc, rpc, xpc, epc, spc>>

\* Get: return a loaded value, join a load, start one, or wait out an
\* exclusive section.
GStep(g) ==
    /\ gpc[g] = "wait" /\ ~joined[g]
    /\ \/ /\ shut /\ gpc' = [gpc EXCEPT ![g] = "fail"]
          /\ UNCHANGED <<ent, lpc, lcancel, lstarter, joined>>
       \/ /\ ~shut /\ ent = "active" /\ gpc' = [gpc EXCEPT ![g] = "done"]
          /\ UNCHANGED <<ent, lpc, lcancel, lstarter, joined>>
       \/ /\ ~shut /\ ent = "loading"
          /\ joined' = [joined EXCEPT ![g] = TRUE]
          /\ UNCHANGED <<ent, lpc, lcancel, lstarter, gpc>>
       \/ /\ ~shut /\ ent = "none"
          /\ ent' = "loading" /\ lpc' = "admit" /\ lcancel' = FALSE /\ lstarter' = g
          /\ joined' = [joined EXCEPT ![g] = TRUE]
          /\ gpc' = gpc
    /\ UNCHANGED <<rt, disk, shut, ghost, sess, retries, cpc, rpc, xpc, epc, spc>>

\* The caller's context ends while it waits. First-caller rule: the load
\* dies with its starter. Detached: it dies when its last waiter leaves.
GCancel(g) ==
    /\ g \in Cancellers /\ gpc[g] = "wait"
    /\ gpc' = [gpc EXCEPT ![g] = "gone"]
    /\ joined' = [joined EXCEPT ![g] = FALSE]
    /\ lcancel' =
          IF Detached
             THEN lcancel \/ (joined[g] /\ \A h \in Getters \ {g} : ~joined[h])
             ELSE lcancel \/ (lstarter = g)
    /\ UNCHANGED <<ent, lpc, lstarter, rt, disk, shut, ghost, sess, retries, cpc, rpc, xpc, epc, spc>>

(***************************************************************************)
(* A callback from the commonspace (inbound head update, sync round,       *)
(* deletion loop): resolves the published runtime, then works in its       *)
(* Store.                                                                  *)
(***************************************************************************)
CResolve ==
    /\ cpc = "idle" /\ pub
    /\ cpc' = "held"
    /\ UNCHANGED <<ent, lpc, lcancel, lstarter, rt, disk, shut, ghost, sess, gpc, joined, retries,
                   rpc, xpc, epc, spc>>

\* The call writes; a fetched tree may fail to materialize (parked), a
\* parked one may recover, a forgotten one may be found again.
CUse ==
    /\ cpc = "held"
    /\ cpc' = "idle"
    /\ dirty' = (dirty \/ colls = "dropped")
    /\ \/ UNCHANGED <<owed, park>>
       \/ Parks /\ ~owed /\ owed' = TRUE /\ park' = TRUE
       \/ Parks /\ owed /\ park /\ owed' = FALSE /\ park' = FALSE
       \/ Parks /\ owed /\ ~park /\ owed' = owed /\ park' = TRUE
    /\ UNCHANGED <<ent, lpc, lcancel, lstarter, rt, disk, shut, stale, mark, gpc, joined, retries,
                   rpc, xpc, epc, spc>>

(***************************************************************************)
(* R: a reader of the storage file outside the runtime. A loaded space is  *)
(* read through the runtime like any callback (process C); here the space  *)
(* is not loaded.                                                          *)
(***************************************************************************)
RStart ==
    /\ EnableR /\ rpc = "idle"
    /\ \/ /\ ent = "none" /\ file /\ ~shut
          /\ ent' = "held" /\ rpc' = "sect"
       \/ /\ ~(ent = "none" /\ file /\ ~shut)
          /\ ent' = ent /\ rpc' = "skip"
    /\ UNCHANGED <<lpc, lcancel, lstarter, rt, disk, shut, ghost, sess, gpc, joined, retries,
                   cpc, xpc, epc, spc>>

RDone ==
    /\ rpc = "sect"
    /\ ent' = "none" /\ rpc' = "done"
    /\ UNCHANGED <<lpc, lcancel, lstarter, rt, disk, shut, ghost, sess, gpc, joined, retries,
                   cpc, xpc, epc, spc>>

(***************************************************************************)
(* X: Delete. The tombstone is written first, then the offload runs as     *)
(* one exclusive section.                                                  *)
(***************************************************************************)
XTomb ==
    /\ EnableX /\ xpc = "idle"
    /\ tomb' = TRUE /\ xpc' = "acq"
    /\ UNCHANGED <<ent, lpc, lcancel, lstarter, rt, file, colls, shut, ghost, sess,
                   gpc, joined, retries, cpc, rpc, epc, spc>>

XTake ==
    /\ xpc = "acq"
    /\ IF shut
          THEN xpc' = "aborted" /\ UNCHANGED <<ent, pub, lcancel>>
          ELSE \E n \in {"drain", "close", "sect"} : Take(n) /\ xpc' = n
    /\ UNCHANGED <<lpc, lstarter, db, csl, store, disk, shut, ghost, sess, gpc, joined, retries,
                   cpc, rpc, epc, spc>>

XSettle ==
    /\ Settle(xpc) /\ xpc' = "sect"
    /\ UNCHANGED <<lpc, lcancel, lstarter, pub, disk, shut, ghost, mark, gpc, joined, retries,
                   cpc, rpc, epc, spc>>

\* The section's context ends with the cache: a shutdown stops the sweep
\* and leaves the file as the retry marker. The row is read again here: a
\* re-add may have landed since the caller decided to offload.
XSweep ==
    /\ xpc = "sect"
    /\ IF shut \/ (RecheckRow /\ ~tomb)
          THEN /\ ent' = "none" /\ xpc' = IF shut THEN "aborted" ELSE "skipped"
               /\ UNCHANGED <<colls, stale, owed, park>>
          ELSE /\ colls' = "dropped" /\ xpc' = "del" /\ ent' = ent
               /\ stale' = (stale \/ ~tomb)
               /\ owed' = FALSE /\ park' = FALSE
    /\ UNCHANGED <<lpc, lcancel, lstarter, rt, file, tomb, shut, dirty, mark, gpc, joined, retries,
                   cpc, rpc, epc, spc>>

XDelete ==
    /\ xpc = "del"
    /\ file' = FALSE /\ xpc' = "rel"
    /\ UNCHANGED <<ent, lpc, lcancel, lstarter, rt, colls, tomb, shut, ghost, sess,
                   gpc, joined, retries, cpc, rpc, epc, spc>>

XRelease ==
    /\ xpc = "rel"
    /\ ent' = "none" /\ xpc' = "done"
    /\ UNCHANGED <<lpc, lcancel, lstarter, rt, disk, shut, ghost, sess, gpc, joined, retries,
                   cpc, rpc, epc, spc>>

(***************************************************************************)
(* E: Evict.                                                               *)
(***************************************************************************)
EStart ==
    /\ EnableE /\ epc = "idle"
    /\ epc' = "acq"
    /\ UNCHANGED <<ent, lpc, lcancel, lstarter, rt, disk, shut, ghost, sess, gpc, joined, retries,
                   cpc, rpc, xpc, spc>>

ETake ==
    /\ epc = "acq"
    /\ IF shut
          THEN epc' = "done" /\ UNCHANGED <<ent, pub, lcancel>>
          ELSE \E n \in {"drain", "close", "sect"} : Take(n) /\ epc' = n
    /\ UNCHANGED <<lpc, lstarter, db, csl, store, disk, shut, ghost, sess, gpc, joined, retries,
                   cpc, rpc, xpc, spc>>

ESettle ==
    /\ Settle(epc) /\ epc' = "sect"
    /\ UNCHANGED <<lpc, lcancel, lstarter, pub, disk, shut, ghost, mark, gpc, joined, retries,
                   cpc, rpc, xpc, spc>>

ERelease ==
    /\ epc = "sect"
    /\ ent' = "none" /\ epc' = "done"
    /\ UNCHANGED <<lpc, lcancel, lstarter, rt, disk, shut, ghost, sess, gpc, joined, retries,
                   cpc, rpc, xpc, spc>>

(***************************************************************************)
(* S: SDK.Close. Admission closes first, then the cache. The cache's own   *)
(* Close always cancels loads. The watermark of a loaded space is saved    *)
(* once no callback is inside and only when the retry set is empty.        *)
(***************************************************************************)
SBegin ==
    /\ EnableS /\ spc = "idle"
    /\ shut' = TRUE /\ spc' = "acq"
    /\ UNCHANGED <<ent, lpc, lcancel, lstarter, rt, disk, ghost, sess, gpc, joined, retries,
                   cpc, rpc, xpc, epc>>

STake ==
    /\ spc = "acq"
    /\ \/ \E n \in {"drain", "close", "sect"} : Take(n) /\ spc' = n
       \/ /\ ent = "loading" /\ ~CancelLoads /\ ~lcancel
          /\ lcancel' = TRUE /\ UNCHANGED <<ent, pub, spc>>
    /\ UNCHANGED <<lpc, lstarter, db, csl, store, disk, shut, ghost, sess, gpc, joined, retries,
                   cpc, rpc, xpc, epc>>

SSettle ==
    /\ Settle(spc) /\ spc' = "sect"
    /\ mark' = (spc = "close" /\ ~park)
    /\ UNCHANGED <<lpc, lcancel, lstarter, pub, disk, shut, ghost, gpc, joined, retries,
                   cpc, rpc, xpc, epc>>

SRelease ==
    /\ spc = "sect"
    /\ ent' = "none" /\ spc' = "done"
    /\ UNCHANGED <<lpc, lcancel, lstarter, rt, disk, shut, ghost, sess, gpc, joined, retries,
                   cpc, rpc, xpc, epc>>

Load   == LAdmit \/ LStorage \/ LPull \/ LBuild \/ LPublish \/ LUnwind
GetOf(g) == GStart(g) \/ GSeed(g) \/ GDrain(g) \/ GMake(g) \/ GStep(g)
Off    == XTomb \/ XTake \/ XSettle \/ XSweep \/ XDelete \/ XRelease
Evict  == EStart \/ ETake \/ ESettle \/ ERelease
Shut   == SBegin \/ STake \/ SSettle \/ SRelease
Read   == RStart \/ RDone

Terminated ==
    /\ lpc = "idle" /\ cpc = "idle" /\ rpc # "sect"
    /\ \A g \in Getters : gpc[g] \in {"done", "fail", "gone", "aborted"}
    /\ xpc \in {"idle", "done", "aborted", "skipped"} /\ epc \in {"idle", "done"} /\ spc \in {"idle", "done"}

Next ==
    \/ Load \/ Off \/ Evict \/ Shut \/ Read \/ CResolve \/ CUse
    \/ \E g \in Getters : GetOf(g) \/ GCancel(g)
    \/ (Terminated /\ UNCHANGED vars)

Spec == Init /\ [][Next]_vars

\* Every step that can run does run. Callers may cancel, or never.
Fairness ==
    /\ WF_vars(Load) /\ WF_vars(Off) /\ WF_vars(Evict) /\ WF_vars(Shut) /\ WF_vars(CUse)
    /\ WF_vars(RDone)
    /\ \A g \in Getters : WF_vars(GetOf(g))

FairSpec == Spec /\ Fairness

(***************************************************************************)
(* Safety.                                                                 *)
(***************************************************************************)

\* Parts nest: registration inside Store inside commonspace inside storage.
InvNesting == (pub => store) /\ (store => csl) /\ (csl => db)

\* The entry state says what exists.
InvEntryShape ==
    /\ (ent \in {"none", "held"}) => (~db /\ ~csl /\ ~store /\ ~pub /\ lpc = "idle")
    /\ (ent = "active") => (db /\ csl /\ store /\ pub /\ lpc = "idle")
    /\ (ent = "loading") => (lpc # "idle")
    /\ (lpc # "idle") => (ent \in {"loading", "closing"})

\* A callback always works in an open Store.
InvCallbackHasStore == (cpc = "held") => store

\* Nothing builds on, or writes to, the collections after their sweep.
InvNoUseAfterSweep == ~dirty

\* The storage file is never removed under an open handle.
InvFileDeleteSafe == ~file => ~db

\* Once the offload holds the id the space never comes back: a later load
\* stops at admission.
InvNoResurrect ==
    (xpc \in {"sect", "del", "rel"} \/ (xpc = "done" /\ tomb)) =>
        (ent # "active" /\ ~store /\ lpc \in {"idle", "admit"})

InvOffloadComplete == (xpc = "done" /\ tomb) => (~file /\ colls = "dropped" /\ ~db)

\* The reader's file is there for as long as it reads, and no runtime
\* holds it open.
InvReaderSafe == (rpc = "sect") => (file /\ ~db /\ ent = "held")

\* An offload never sweeps a space whose row is no longer deleted.
InvNoStaleOffload == ~stale

\* The watermark is never saved past a tree that is not in the projection.
InvWatermarkSafe == mark => ~owed

\* After Close returned nothing is open and nothing opens.
InvShutdownClean == (spc = "done") => (ent = "none" /\ lpc = "idle" /\ ~db)

\* A caller whose context is alive never gets another caller's cancellation.
InvNoForeignAbort == \A g \in Getters : gpc[g] # "aborted"

(***************************************************************************)
(* Liveness (FairSpec).                                                    *)
(***************************************************************************)

\* Teardown ends without waiting on the network or on callers.
LiveOffloadEnds  == (xpc = "acq") ~> (xpc \in {"done", "aborted", "skipped"})
LiveEvictEnds    == (epc = "acq") ~> (epc = "done")
LiveShutdownEnds == (spc = "acq") ~> (spc = "done")

\* A seeded create never waits on the network.
LiveDeriveEnds == (gpc[Deriver] = "seed") ~> (gpc[Deriver] \in {"done", "fail"})

\* A Get on a space with local storage ends.
LiveLocalGetEnds ==
    \A g \in Getters :
        (gpc[g] = "wait" /\ file) ~> (gpc[g] \in {"done", "fail", "gone", "aborted"} \/ ~file)

=============================================================================
