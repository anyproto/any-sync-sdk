---------------------------- MODULE ReindexCrash ----------------------------
(***************************************************************************)
(* The rebuild of one object's rows, after the handler version changed in  *)
(* either direction or a forced one (Store.Reindex), with a crash possible *)
(* between any two durable writes (loadObject, reindexPrepare,             *)
(* ColdRestore, reindexFinish). The rows must come out as if each change   *)
(* had applied once, and local values, which no replay can give back, must *)
(* survive.                                                                *)
(*                                                                         *)
(* Grain: one action is one transaction, or one read: load, capture of the *)
(* local values, reset of the cursor, a drop per collection, the wiped     *)
(* mark, one replayed change with its cursor, restore of the local values, *)
(* clear. Every change is an ungated $inc on a row of each collection, so  *)
(* a second apply over surviving rows shows.                               *)
(*                                                                         *)
(* Left out: the replay window and parked changes (CursorWindowCheck.tla), *)
(* local values deferred until a parked row returns, a drop that fails,    *)
(* the rows of a dataset that is not registered during the rebuild (they   *)
(* stay, marked version 0), read tracking, history and live queries. A     *)
(* satisfied upgrade mark starts a rebuild too; a crash after its reset    *)
(* leaves what a forced one leaves.                                        *)
(*                                                                         *)
(* Variant injects one mistake:                                            *)
(*   "noWipedMark"        a load resumes any pending rebuild, wiped or not *)
(*   "wipeFirst"          the rows go before the cursor is reset           *)
(*   "leavesInMemory"     the captured local values are not stored         *)
(*   "leavesNotMerged"    a retry captures only from the rows              *)
(*   "restoreFirst"       the local values return before the replay        *)
(*   "marksStay"          a finished rebuild stays marked as pending       *)
(*   "resetKeepsWiped"    the reset keeps the last rebuild's wiped mark    *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS
    MaxChanges, MaxCrashes,
    MaxBumps,       \* highest handler version
    MaxLocal,       \* writes of the local value
    Variant

ASSUME Variant \in {"correct", "noWipedMark", "wipeFirst", "leavesInMemory",
                    "leavesNotMerged", "restoreFirst", "marksStay",
                    "resetKeepsWiped"}

Colls == {1, 2}     \* the local value lives on the row of collection 1
NoHV  == MaxBumps + 1

VARIABLES
    arrived,        \* changes 1..arrived are in the tree
    code,           \* the handler version of the running build
    want,           \* the last local value written, 0 for none
    crashes,        \* so far
    \* On disk
    q,              \* _meta: the replay cursor
    cnt,            \* [Colls -> Nat]: the counter in the row, 0 for no row
    built,          \* [Colls -> version]: the handler that created the row
    loc,            \* the local value in the row, 0 for none
    hv,             \* _meta.hv: the handler version of the rows, NoHV after a wipe
    pend,           \* _meta.rp: a rebuild is under way
    wiped,          \* _meta.rw: its wipe is complete
    leaf,           \* _reindex_local: the captured local value
    \* In memory
    pc,
    mem             \* the captured local value

env  == <<arrived, code, want>>
disk == <<q, cnt, built, loc, hv, pend, wiped, leaf>>
vars == <<env, disk, pc, mem, crashes>>

PCs == {"down", "capture", "reset", "wipe1", "wipe2", "mark", "replay", "restore", "clear", "live"}

Init ==
    /\ arrived = 1 /\ code = 0 /\ want = 0
    /\ q = 0 /\ cnt = [c \in Colls |-> 0] /\ built = [c \in Colls |-> 0] /\ loc = 0
    /\ hv = 0 /\ pend = FALSE /\ wiped = FALSE /\ leaf = 0
    /\ pc = "down" /\ mem = 0 /\ crashes = 0

\* ---------------------------------------------------------------------------
\* Environment
\* ---------------------------------------------------------------------------

Crash ==
    /\ pc /= "down" /\ crashes < MaxCrashes
    /\ crashes' = crashes + 1 /\ pc' = "down" /\ mem' = 0
    /\ UNCHANGED <<env, disk>>

CleanStop ==
    /\ pc = "live" /\ pc' = "down"
    /\ UNCHANGED <<env, disk, mem, crashes>>

\* A newer build or an older one.
ChangeVersion ==
    /\ pc = "down" /\ code' \in (0..MaxBumps) \ {code}
    /\ UNCHANGED <<arrived, want, disk, pc, mem, crashes>>

\* Store.Reindex: capture and reset in one transaction, then the object is loaded again.
\* hv stays, so only the two marks tell that load to wipe.
ForceReindex ==
    /\ pc = "live" /\ pc' = "down"
    /\ q' = 0 /\ pend' = TRUE /\ wiped' = FALSE /\ leaf' = loc
    /\ UNCHANGED <<env, cnt, built, loc, hv, mem, crashes>>

Arrive ==
    /\ arrived < MaxChanges /\ arrived' = arrived + 1
    /\ pc' = IF pc = "live" THEN "replay" ELSE pc
    /\ UNCHANGED <<code, want, disk, mem, crashes>>

LocalWrite ==
    /\ pc = "live" /\ want < MaxLocal
    /\ want' = want + 1 /\ loc' = want + 1
    /\ UNCHANGED <<arrived, code, q, cnt, built, hv, pend, wiped, leaf, pc, mem, crashes>>

\* ---------------------------------------------------------------------------
\* Rebuild
\* ---------------------------------------------------------------------------

\* A pending rebuild whose wipe completed resumes, unless rows of another version are back.
NeedWipe ==
    IF Variant = "noWipedMark" THEN ~pend /\ hv /= code
    ELSE hv \notin {code, NoHV} \/ (pend /\ ~wiped)

Load ==
    /\ pc = "down"
    /\ IF NeedWipe THEN pc' = "capture" /\ UNCHANGED mem
       ELSE pc' = "replay" /\ mem' = IF pend THEN leaf ELSE 0
    /\ UNCHANGED <<env, disk, crashes>>

\* A retry takes what the rows still hold, else what the last attempt stored.
Capture ==
    /\ pc = "capture"
    /\ mem' = IF pend /\ loc = 0 /\ Variant /= "leavesNotMerged" THEN leaf ELSE loc
    /\ pc' = IF Variant = "wipeFirst" THEN "wipe1" ELSE "reset"
    /\ UNCHANGED <<env, disk, crashes>>

\* ResetForReindexWith: cursor, both marks and the captured values in one transaction.
Reset ==
    /\ pc = "reset"
    /\ q' = 0 /\ pend' = TRUE /\ wiped' = (wiped /\ Variant = "resetKeepsWiped")
    /\ leaf' = IF Variant = "leavesInMemory" THEN 0 ELSE mem
    /\ pc' = IF Variant = "wipeFirst" THEN "mark" ELSE "wipe1"
    /\ UNCHANGED <<env, cnt, built, loc, hv, mem, crashes>>

Wipe1 ==
    /\ pc = "wipe1" /\ pc' = "wipe2"
    /\ cnt' = [cnt EXCEPT ![1] = 0] /\ loc' = 0
    /\ UNCHANGED <<env, q, built, hv, pend, wiped, leaf, mem, crashes>>

Wipe2 ==
    /\ pc = "wipe2" /\ pc' = IF Variant = "wipeFirst" THEN "reset" ELSE "mark"
    /\ cnt' = [cnt EXCEPT ![2] = 0]
    /\ UNCHANGED <<env, q, built, loc, hv, pend, wiped, leaf, mem, crashes>>

\* MarkReindexWiped: no rows, so no version either.
Mark ==
    /\ pc = "mark" /\ pc' = IF Variant = "restoreFirst" THEN "restore" ELSE "replay"
    /\ wiped' = TRUE /\ hv' = NoHV
    /\ UNCHANGED <<env, q, cnt, built, loc, pend, leaf, mem, crashes>>

ReplayOne ==
    /\ pc = "replay" /\ q < arrived
    /\ q' = q + 1 /\ cnt' = [c \in Colls |-> cnt[c] + 1] /\ hv' = code
    /\ built' = [c \in Colls |-> IF cnt[c] = 0 THEN code ELSE built[c]]
    /\ UNCHANGED <<env, loc, pend, wiped, leaf, pc, mem, crashes>>

ReplayDone ==
    /\ pc = "replay" /\ q = arrived
    /\ pc' = IF pend THEN "restore" ELSE "live"
    /\ UNCHANGED <<env, disk, mem, crashes>>

\* LocalSet takes a restored value out of _reindex_local; it skips a row that isn't there.
Restore ==
    /\ pc = "restore" /\ pc' = "clear"
    /\ IF mem /= 0 /\ cnt[1] > 0 THEN loc' = mem /\ leaf' = 0 ELSE UNCHANGED <<loc, leaf>>
    /\ UNCHANGED <<env, q, cnt, built, hv, pend, wiped, mem, crashes>>

\* PersistVersionsWithDeferred; a change that arrived meanwhile replays next.
Clear ==
    /\ pc = "clear" /\ pc' = IF q < arrived THEN "replay" ELSE "live"
    /\ pend' = (Variant = "marksStay") /\ wiped' = FALSE /\ leaf' = 0 /\ hv' = code /\ mem' = 0
    /\ UNCHANGED <<env, q, cnt, built, loc, crashes>>

Next ==
    \/ Crash \/ CleanStop \/ ChangeVersion \/ ForceReindex \/ Arrive \/ LocalWrite
    \/ Load \/ Capture \/ Reset \/ Wipe1 \/ Wipe2 \/ Mark
    \/ ReplayOne \/ ReplayDone \/ Restore \/ Clear

Spec == Init /\ [][Next]_vars

\* ---------------------------------------------------------------------------
\* Properties. The model never ends, so the checker's deadlock check stays on.
\* ---------------------------------------------------------------------------

TypeOK ==
    /\ arrived \in 0..MaxChanges /\ code \in 0..MaxBumps /\ want \in 0..MaxLocal
    /\ q \in 0..MaxChanges
    /\ cnt \in [Colls -> 0..(MaxChanges * (MaxCrashes + MaxBumps + 1))]
    /\ built \in [Colls -> 0..MaxBumps]
    /\ loc \in 0..MaxLocal
    /\ hv \in 0..NoHV
    /\ pend \in BOOLEAN /\ wiped \in BOOLEAN
    /\ leaf \in 0..MaxLocal
    /\ pc \in PCs /\ mem \in 0..MaxLocal
    /\ crashes \in 0..MaxCrashes

InvEachChangeOnce == pc = "live" => \A c \in Colls : cnt[c] = arrived

InvLocalValueSurvives == pc = "live" => loc = want

InvRowsBuiltByCurrentHandler == pc = "live" => \A c \in Colls : built[c] = code

\* A finished rebuild leaves nothing that would start it again at the next load.
InvRebuildEnds == pc = "live" => ~pend /\ ~wiped /\ leaf = 0 /\ hv = code
=============================================================================
