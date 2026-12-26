------------------------ MODULE CursorWindowCheck ------------------------
(***************************************************************************)
(* The replay cursor {q, w: {t, ord}} of one object and its _detached      *)
(* rows: object.replayLocked and LocalWriteIf, the schema gate (gateFor)   *)
(* and the drain worker. Every stored change must apply exactly once,      *)
(* though changes arrive out of OrderId order, wait for definitions and    *)
(* meet failures.                                                          *)
(*                                                                         *)
(* Grain: one replay step is one item with its cursor transaction (Go runs *)
(* up to 64 in one batch with a savepoint each). Replay, a drain claim, an *)
(* arrival, a local write and a rebuild hold the tree lock, so none runs   *)
(* inside a replay. MaxFails bounds every failure: a failed apply, a scan  *)
(* that ends early, a crash, a local change stored but not applied.        *)
(*                                                                         *)
(* Left out: what an apply does to a record, so also the effect of apply   *)
(* order (CRDTPark.tla); the transactions of a rebuild (ReindexCrash.tla); *)
(* a drain pass that fails (its rows wait for the next wake-up). The       *)
(* cursor is sound only while the space storage keeps every commit the     *)
(* rows were built from: a lost commit's AddSeq is used again.             *)
(*                                                                         *)
(* Also left out: which objects a restart loads. Reload always loads this  *)
(* one, but the shipped boot pass (spacesync.Run) saves the space          *)
(* watermark past an object that failed to load, and later boots skip it   *)
(* until something opens it: an open bug.                                  *)
(*                                                                         *)
(* Definitions never disappear here. In the shipped code a rebuild of a    *)
(* type object drops its properties before the ids that the gate looks up. *)
(* A change that applies between the two drops loses its values. So does a *)
(* parked row that a drain pass had already collected, at any time until   *)
(* the replay brings the definitions back: an open bug.                    *)
(*                                                                         *)
(* Variant injects one mistake:                                            *)
(*   "doneIsLast"      the window closes by the last item's AddSeq, not by *)
(*                     the highest one done                                *)
(*   "scanEndIsEnd"    a scan that ended early counts as a whole one       *)
(*   "noCatchUpFirst"  a local write does not first replay changes that    *)
(*                     were stored but not applied                         *)
(*   "noRecheck"       a park does not look again at definitions that      *)
(*                     landed meanwhile                                    *)
(*   "gateOpen"        gated changes apply without their definitions       *)
(*   "arrivalOrder"    a replay applies in AddSeq, not OrderId, order      *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    NumChanges,     \* canonical OrderId = 1..NumChanges
    MaxBatch,       \* highest AddSeq
    MaxRebuilds,
    MaxFails,
    Variant

ASSUME Variant \in {"correct", "doneIsLast", "scanEndIsEnd", "noCatchUpFirst",
                    "noRecheck", "gateOpen", "arrivalOrder"}

VARIABLES
    addSeq,         \* [Changes -> 1..MaxBatch]
    kind,           \* [Changes -> Kinds]
    arrivedSeq,     \* highest AddSeq stored so far
    schemaReady,    \* the definitions behind "gated" changes are here
    q,              \* persisted MaxAddSeq
    winTarget,      \* persisted window target, 0 when w == nil
    winOrd,         \* persisted window OrderId, 0 when w == nil
    detached,       \* rows in _detached
    drainSnap,      \* rows an in-flight drain pass collected
    applyCount,     \* applies per change since the last wipe
    rebuildsLeft,
    cleanRebuild,   \* rebuilding with everything here, no drain, whole scans
    outOfOrder,     \* a clean rebuild applied a change below an applied one
    replaying,      \* a replay holds the tree lock
    done,           \* in memory: highest AddSeq this replay did in the open window, 0 when it resumed it
    lim,            \* in memory: the scan ended after this OrderId, 0 for a whole scan
    gap,            \* in memory: applyGap, a stored change may be unapplied
    wake,           \* in memory: the drainer has a notification
    failsLeft

persisted == <<addSeq, kind, arrivedSeq, schemaReady, q, winTarget, winOrd, detached>>
vars == <<persisted, drainSnap, applyCount, rebuildsLeft, cleanRebuild, outOfOrder,
          replaying, done, lim, gap, wake, failsLeft>>

Changes == 1..NumChanges
Kinds   == {"normal", "gated", "skip", "local"}

MaxSet(S) == CHOOSE x \in S : \A y \in S : x >= y
MinSet(S) == CHOOSE x \in S : \A y \in S : x <= y
Max2(a, b) == IF a >= b THEN a ELSE b

RECURSIVE SetToSortedSeq(_)
SetToSortedSeq(S) ==
    IF S = {} THEN <<>>
    ELSE LET m == MinSet(S) IN <<m>> \o SetToSortedSeq(S \ {m})

Arrived == {i \in Changes : addSeq[i] <= arrivedSeq}
Fresh   == {i \in Arrived : addSeq[i] > q}

\* What is left of the open window, or of the one a replay would open.
Items ==
    LET scanned == {i \in Fresh : lim = 0 \/ i <= lim}
    IN IF winTarget = 0 THEN scanned
       ELSE {i \in scanned : addSeq[i] <= winTarget /\ i > winOrd}

NextItem ==
    LET batch == MinSet({addSeq[x] : x \in Items})
    IN MinSet(IF Variant = "arrivalOrder" THEN {x \in Items : addSeq[x] = batch} ELSE Items)

\* The scan's error reached the replay.
Incomplete == lim > 0 /\ Variant /= "scanEndIsEnd"

\* computeWindowPositions: the cursor that commits with item i.
Position(i) ==
    LET target == IF winTarget > 0 THEN winTarget ELSE MaxSet({addSeq[x] : x \in Items})
        rest   == Items \ {i}
        doneNow == IF winTarget > 0 /\ done = 0 THEN winTarget
                   ELSE IF Variant = "doneIsLast" THEN addSeq[i] ELSE Max2(done, addSeq[i])
        completed == Max2(q, MinSet({addSeq[x] : x \in rest}) - 1)
        open(at) == [q |-> at, t |-> target, ord |-> i, done |-> IF winTarget > 0 /\ done = 0 THEN 0 ELSE doneNow]
    IN IF Incomplete THEN open(q)
       ELSE IF rest = {} THEN [q |-> target, t |-> 0, ord |-> 0, done |-> 0]
       ELSE IF doneNow <= completed THEN [q |-> completed, t |-> 0, ord |-> 0, done |-> 0]
       ELSE open(completed)

SetCursor(p) == q' = p.q /\ winTarget' = p.t /\ winOrd' = p.ord /\ done' = p.done

Apply(i) ==
    /\ applyCount' = [applyCount EXCEPT ![i] = @ + 1]
    /\ outOfOrder' = (outOfOrder \/ (cleanRebuild /\ \E j \in Changes : j > i /\ applyCount[j] > 0))

Init ==
    /\ addSeq \in [Changes -> 1..MaxBatch]
    /\ kind \in [Changes -> Kinds]
    \* A local change is alone in its AddSeq and sorts after all it was written on.
    /\ \A i \in Changes : kind[i] = "local" =>
         \A j \in Changes \ {i} : addSeq[j] /= addSeq[i] /\ (addSeq[j] < addSeq[i] => j < i)
    /\ schemaReady \in BOOLEAN
    /\ arrivedSeq = 0 /\ q = 0 /\ winTarget = 0 /\ winOrd = 0 /\ detached = {} /\ drainSnap = <<>>
    /\ applyCount = [i \in Changes |-> 0]
    /\ rebuildsLeft = MaxRebuilds /\ cleanRebuild = FALSE /\ outOfOrder = FALSE
    /\ replaying = FALSE /\ done = 0 /\ lim = 0 /\ gap = FALSE /\ wake = FALSE
    /\ failsLeft = MaxFails

NextLocal == {i \in Changes : kind[i] = "local" /\ addSeq[i] = arrivedSeq + 1}

\* A sync batch is stored; the tree listener replays under the same lock.
ArriveBatch ==
    /\ ~replaying /\ arrivedSeq < MaxBatch /\ NextLocal = {}
    /\ arrivedSeq' = arrivedSeq + 1
    /\ replaying' = TRUE /\ cleanRebuild' = FALSE
    /\ UNCHANGED <<addSeq, kind, schemaReady, q, winTarget, winOrd, detached, drainSnap, applyCount,
                   rebuildsLeft, outOfOrder, done, lim, gap, wake, failsLeft>>

SchemaArrives ==
    /\ ~schemaReady /\ schemaReady' = TRUE /\ wake' = TRUE
    /\ UNCHANGED <<addSeq, kind, arrivedSeq, q, winTarget, winOrd, detached, drainSnap, applyCount,
                   rebuildsLeft, cleanRebuild, outOfOrder, replaying, done, lim, gap, failsLeft>>

ReplayItem ==
    /\ replaying /\ Items /= {}
    /\ LET i == NextItem IN
       /\ SetCursor(Position(i))
       /\ \/ /\ kind[i] = "skip"
             /\ UNCHANGED <<detached, applyCount, outOfOrder, wake>>
          \* The gate may have read the definitions before they committed, so it can park with
          \* schemaReady TRUE; notifyAfterPark looks again once the park is in.
          \/ /\ kind[i] = "gated" /\ Variant /= "gateOpen"
             /\ detached' = detached \cup {i}
             /\ wake' = (wake \/ (schemaReady /\ Variant /= "noRecheck"))
             /\ UNCHANGED <<applyCount, outOfOrder>>
          \/ /\ kind[i] \in {"normal", "local"} \/ (kind[i] = "gated" /\ (schemaReady \/ Variant = "gateOpen"))
             /\ Apply(i)     \* Go also unparks here; InvDetachedBehindCursor makes that a backstop
             /\ UNCHANGED <<detached, wake>>
    /\ UNCHANGED <<addSeq, kind, arrivedSeq, schemaReady, drainSnap, rebuildsLeft, cleanRebuild,
                   replaying, lim, gap, failsLeft>>

\* The window has nothing left: close it, or end the replay.
ReplayCloseOrEnd ==
    /\ replaying /\ Items = {}
    /\ IF Incomplete
       THEN /\ replaying' = FALSE /\ gap' = TRUE /\ lim' = 0 /\ done' = 0   \* the scan's error ends it
            /\ UNCHANGED <<q, winTarget, winOrd>>
       ELSE IF winTarget > 0
       THEN SetCursor([q |-> winTarget, t |-> 0, ord |-> 0, done |-> 0]) /\ UNCHANGED <<replaying, gap, lim>>
       ELSE /\ replaying' = FALSE /\ gap' = FALSE /\ lim' = 0 /\ done' = 0
            /\ UNCHANGED <<q, winTarget, winOrd>>
    /\ UNCHANGED <<addSeq, kind, arrivedSeq, schemaReady, detached, drainSnap, applyCount, rebuildsLeft,
                   cleanRebuild, outOfOrder, wake, failsLeft>>

\* The storage scan ends early (no read key, a read error). Order is then not canonical.
ScanFails ==
    /\ replaying /\ done = 0 /\ lim = 0 /\ failsLeft > 0 /\ failsLeft' = failsLeft - 1
    /\ lim' \in 1..(NumChanges - 1)
    /\ cleanRebuild' = FALSE
    /\ UNCHANGED <<persisted, drainSnap, applyCount, rebuildsLeft, outOfOrder, replaying, done, gap, wake>>

\* An apply fails: its transaction rolls back and the replay ends.
ReplayHalts ==
    /\ replaying /\ failsLeft > 0 /\ failsLeft' = failsLeft - 1
    /\ replaying' = FALSE /\ gap' = TRUE /\ done' = 0 /\ lim' = 0
    /\ UNCHANGED <<persisted, drainSnap, applyCount, rebuildsLeft, cleanRebuild, outOfOrder, wake>>

\* The process dies or the object is evicted; the next load replays from {q, w}.
Reload ==
    /\ failsLeft > 0 /\ failsLeft' = failsLeft - 1
    /\ replaying' = TRUE /\ gap' = FALSE /\ done' = 0 /\ lim' = 0 /\ drainSnap' = <<>>
    /\ wake' = TRUE
    /\ UNCHANGED <<persisted, applyCount, rebuildsLeft, cleanRebuild, outOfOrder>>

\* A Get, or the next local write, replays a marked gap.
CatchUp ==
    /\ ~replaying /\ gap /\ replaying' = TRUE
    /\ UNCHANGED <<persisted, drainSnap, applyCount, rebuildsLeft, cleanRebuild, outOfOrder, done, lim,
                   gap, wake, failsLeft>>

\* LocalWriteIf: store and apply at the newest AddSeq (resolveNextCursor, default case).
LocalWrite ==
    /\ ~replaying /\ winTarget = 0 /\ (~gap \/ Variant = "noCatchUpFirst")
    /\ \E i \in NextLocal :
         /\ arrivedSeq' = arrivedSeq + 1 /\ cleanRebuild' = FALSE
         /\ \/ /\ q' = arrivedSeq + 1 /\ Apply(i) /\ UNCHANGED <<gap, failsLeft>>
            \/ /\ failsLeft > 0 /\ failsLeft' = failsLeft - 1
               /\ gap' = TRUE
               /\ UNCHANGED <<q, applyCount, outOfOrder>>
    /\ UNCHANGED <<addSeq, kind, schemaReady, winTarget, winOrd, detached, drainSnap, rebuildsLeft,
                   replaying, done, lim, wake>>

\* A drain pass runs only when notified; it collects the ready rows outside any WriteTx.
DrainStart ==
    /\ wake /\ drainSnap = <<>>
    /\ wake' = FALSE
    /\ drainSnap' = IF schemaReady THEN SetToSortedSeq(detached) ELSE <<>>
    /\ cleanRebuild' = FALSE
    /\ UNCHANGED <<persisted, applyCount, rebuildsLeft, outOfOrder, replaying, done, lim, gap, failsLeft>>

\* The claim deletes the row in the transaction that applies the change.
DrainStep ==
    /\ ~replaying /\ drainSnap /= <<>>
    /\ LET i == Head(drainSnap) IN
       IF i \in detached
       THEN detached' = detached \ {i} /\ Apply(i)
       ELSE UNCHANGED <<detached, applyCount, outOfOrder>>
    /\ drainSnap' = Tail(drainSnap)
    /\ UNCHANGED <<addSeq, kind, arrivedSeq, schemaReady, q, winTarget, winOrd, rebuildsLeft, cleanRebuild,
                   replaying, done, lim, gap, wake, failsLeft>>

\* A rebuild in one step: rewind and unpark (one WriteTx), wipe, then replay from zero.
Rebuild ==
    /\ ~replaying /\ rebuildsLeft > 0 /\ arrivedSeq > 0
    /\ rebuildsLeft' = rebuildsLeft - 1
    /\ q' = 0 /\ winTarget' = 0 /\ winOrd' = 0
    /\ detached' = {}
    /\ applyCount' = [i \in Changes |-> 0] /\ outOfOrder' = FALSE
    /\ cleanRebuild' = (arrivedSeq = MaxBatch /\ schemaReady /\ drainSnap = <<>>)
    /\ replaying' = TRUE /\ done' = 0 /\ lim' = 0
    /\ UNCHANGED <<addSeq, kind, arrivedSeq, schemaReady, drainSnap, gap, wake, failsLeft>>

Next ==
    \/ ArriveBatch \/ SchemaArrives
    \/ ReplayItem \/ ReplayCloseOrEnd \/ ScanFails \/ ReplayHalts \/ Reload \/ CatchUp
    \/ LocalWrite \/ DrainStart \/ DrainStep \/ Rebuild

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ addSeq \in [Changes -> 1..MaxBatch] /\ kind \in [Changes -> Kinds]
    /\ arrivedSeq \in 0..MaxBatch /\ schemaReady \in BOOLEAN
    /\ q \in 0..MaxBatch /\ winTarget \in 0..MaxBatch /\ winOrd \in 0..NumChanges
    /\ (winTarget = 0) = (winOrd = 0)
    /\ detached \subseteq Changes /\ \A k \in 1..Len(drainSnap) : drainSnap[k] \in Changes
    /\ applyCount \in [Changes -> 0..2]
    /\ rebuildsLeft \in 0..MaxRebuilds /\ cleanRebuild \in BOOLEAN /\ outOfOrder \in BOOLEAN
    /\ replaying \in BOOLEAN /\ done \in 0..MaxBatch /\ lim \in 0..NumChanges
    /\ gap \in BOOLEAN /\ wake \in BOOLEAN /\ failsLeft \in 0..MaxFails

\* No change applies twice between two wipes.
InvAtMostOnce == \A i \in Changes : applyCount[i] <= 1

\* A parked row is behind the cursor, so no replay offers it again.
InvDetachedBehindCursor ==
    \A i \in detached :
        \/ addSeq[i] <= q
        \/ (winTarget > 0 /\ addSeq[i] <= winTarget /\ i <= winOrd)

\* A gated change does not apply before its definitions.
InvGatedNeedsSchema ==
    \A i \in Changes : (kind[i] = "gated" /\ applyCount[i] > 0) => schemaReady

\* An idle object with a stored, unpassed change says so: the next local write relies on it.
InvGapMarked == (~replaying /\ ~gap) => (winTarget = 0 /\ Fresh = {})

Quiescent ==
    /\ arrivedSeq = MaxBatch /\ schemaReady /\ ~replaying /\ ~gap
    /\ winTarget = 0 /\ Fresh = {} /\ detached = {} /\ drainSnap = <<>>

\* Once settled, each change that is not skipped has applied exactly once.
InvQuiescentNoLoss ==
    Quiescent => \A i \in Changes : applyCount[i] = IF kind[i] = "skip" THEN 0 ELSE 1

\* A rebuild with everything present, no drain and whole scans applies in OrderId order.
InvCanonicalRebuildOrder == cleanRebuild => ~outOfOrder

\* Only a settled object is at rest. A step that changes nothing counts as rest, so
\* a replay that spins on one item breaks this too.
InvStuckIsQuiescent == (~ENABLED <<Next>>_vars) => Quiescent
=============================================================================
