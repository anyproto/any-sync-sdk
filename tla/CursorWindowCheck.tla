------------------------ MODULE CursorWindowCheck ------------------------
(***************************************************************************)
(* Formal TLC model of the canonical-order replay window cursor            *)
(* {q, w: {t, ord}} and three-part _detached row token across              *)
(* internal/crdt, internal/object, and internal/spaceobjects.              *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    NumChanges,     \* Number of changes in the tree (canonical OrderId = 1..NumChanges)
    MaxBatch,       \* Maximum AddSeq batch number (allows shared AddSeq + inversions)
    MaxRebuilds     \* Bound on mid-stream ResetForReindex rebuilds

VARIABLES
    addSeq,         \* [1..NumChanges -> 1..MaxBatch]: sync-batch AddSeq per change
    kind,           \* [1..NumChanges -> {"normal", "gated", "skip"}]
    arrivedSeq,     \* Highest AddSeq batch stored locally so far (0..MaxBatch)
    schemaReady,    \* BOOLEAN: whether gated schema definitions have arrived
    q,              \* Persisted completed MaxAddSeq watermark
    winTarget,      \* Active window target AddSeq (0 when w == nil)
    winOrd,         \* Active window last processed OrderId (0 when w == nil)
    detached,       \* Subset of 1..NumChanges currently present in _detached
    drainSnap,      \* Sequence of OrderIds snapshotted by an in-flight Drain pass
    applyCount,     \* [1..NumChanges -> Nat]: apply count since last wipe
    applyLog,       \* Sequence of applied OrderIds since last wipe
    rebuildsLeft,   \* Remaining ResetForReindex transitions
    cleanRebuild    \* BOOLEAN: true while rebuilding with schemaReady and no drain

vars == <<addSeq, kind, arrivedSeq, schemaReady, q, winTarget, winOrd,
          detached, drainSnap, applyCount, applyLog, rebuildsLeft, cleanRebuild>>

Changes == 1..NumChanges
Kinds   == {"normal", "gated", "skip"}

MaxSet(S) == CHOOSE x \in S : \A y \in S : x >= y
MinSet(S) == CHOOSE x \in S : \A y \in S : x <= y

RECURSIVE SetToSortedSeq(_)
SetToSortedSeq(S) ==
    IF S = {} THEN <<>>
    ELSE LET m == MinSet(S) IN <<m>> \o SetToSortedSeq(S \ {m})

Arrived == {i \in Changes : addSeq[i] <= arrivedSeq}

WindowItems(baseQ, targetT, afterOrd) ==
    {i \in Arrived : addSeq[i] > baseQ /\ addSeq[i] <= targetT /\ i > afterOrd}

FreshItems(baseQ) ==
    {i \in Arrived : addSeq[i] > baseQ}

\* Advance cursor rule matching object.replayLocked: closing the window sets
\* q = targetT, winTarget = 0; mid-window items advance q to max(baseQ, minRemSeq-1)
\* and clear winTarget whenever no already-processed item exceeds completed.
AdvancePos(baseQ, targetT, ord, maxDoneSeq, remainingAfter) ==
    IF remainingAfter = {}
    THEN [q |-> targetT, t |-> 0, ord |-> 0]
    ELSE LET minRem    == MinSet({addSeq[x] : x \in remainingAfter})
             completed == IF minRem - 1 > baseQ THEN minRem - 1 ELSE baseQ
         IN IF maxDoneSeq <= completed
            THEN [q |-> completed, t |-> 0,       ord |-> 0]
            ELSE [q |-> completed, t |-> targetT, ord |-> ord]

ApplyItemStep(i, nextPos) ==
    /\ CASE kind[i] = "skip" ->
            /\ UNCHANGED <<detached, applyCount, applyLog>>
         [] kind[i] = "gated" /\ ~schemaReady ->
            /\ detached' = detached \cup {i}
            /\ UNCHANGED <<applyCount, applyLog>>
         [] OTHER ->
            /\ detached'   = detached \ {i}
            /\ applyCount' = [applyCount EXCEPT ![i] = @ + 1]
            /\ applyLog'   = Append(applyLog, i)
    /\ q'         = nextPos.q
    /\ winTarget' = nextPos.t
    /\ winOrd'    = nextPos.ord

Init ==
    /\ addSeq       \in [Changes -> 1..MaxBatch]
    /\ kind         \in [Changes -> Kinds]
    /\ arrivedSeq   = 0
    /\ schemaReady  \in {FALSE, TRUE}
    /\ q            = 0
    /\ winTarget    = 0
    /\ winOrd       = 0
    /\ detached     = {}
    /\ drainSnap    = <<>>
    /\ applyCount   = [i \in Changes |-> 0]
    /\ applyLog     = <<>>
    /\ rebuildsLeft = MaxRebuilds
    /\ cleanRebuild = FALSE

\* Next sync batch arrives in tree storage.
ArriveBatch ==
    /\ arrivedSeq < MaxBatch
    /\ arrivedSeq' = arrivedSeq + 1
    /\ cleanRebuild' = FALSE
    /\ UNCHANGED <<addSeq, kind, schemaReady, q, winTarget, winOrd,
                   detached, drainSnap, applyCount, applyLog, rebuildsLeft>>

\* Missing schema definitions arrive, enabling gated changes and Drain.
SchemaArrives ==
    /\ ~schemaReady
    /\ schemaReady' = TRUE
    /\ UNCHANGED <<addSeq, kind, arrivedSeq, q, winTarget, winOrd,
                   detached, drainSnap, applyCount, applyLog, rebuildsLeft, cleanRebuild>>

\* Replay processes the next item in the active window (or closes an empty one).
ReplayActiveWindow ==
    /\ winTarget > 0
    /\ LET rem == WindowItems(q, winTarget, winOrd) IN
       IF rem = {}
       THEN /\ q'         = winTarget
            /\ winTarget' = 0
            /\ winOrd'    = 0
            /\ UNCHANGED <<detached, applyCount, applyLog>>
       ELSE LET i       == MinSet(rem)
                nextPos == AdvancePos(q, winTarget, i, winTarget, rem \ {i})
            IN ApplyItemStep(i, nextPos)
    /\ UNCHANGED <<addSeq, kind, arrivedSeq, schemaReady, drainSnap, rebuildsLeft, cleanRebuild>>

\* Replay opens a new canonical-order window over all arrived items with addSeq > q.
ReplayOpenWindow ==
    /\ winTarget = 0
    /\ FreshItems(q) /= {}
    /\ LET items   == FreshItems(q)
           targetT == MaxSet({addSeq[x] : x \in items})
           i       == MinSet(items)
           nextPos == AdvancePos(q, targetT, i, addSeq[i], items \ {i})
       IN ApplyItemStep(i, nextPos)
    /\ UNCHANGED <<addSeq, kind, arrivedSeq, schemaReady, drainSnap, rebuildsLeft, cleanRebuild>>

\* Drain snapshots ready _detached rows in OrderId order (outside any WriteTx).
DrainStart ==
    /\ schemaReady
    /\ drainSnap = <<>>
    /\ detached /= {}
    /\ drainSnap' = SetToSortedSeq(detached)
    /\ cleanRebuild' = FALSE
    /\ UNCHANGED <<addSeq, kind, arrivedSeq, schemaReady, q, winTarget, winOrd,
                   detached, applyCount, applyLog, rebuildsLeft>>

\* Drain claims one snapshotted row inside its apply WriteTx; skips if absent.
DrainStep ==
    /\ drainSnap /= <<>>
    /\ LET i == Head(drainSnap) IN
       /\ drainSnap' = Tail(drainSnap)
       /\ IF i \in detached
          THEN /\ detached'     = detached \ {i}
               /\ applyCount'   = [applyCount EXCEPT ![i] = @ + 1]
               /\ applyLog'     = Append(applyLog, i)
               /\ cleanRebuild' = FALSE
          ELSE UNCHANGED <<detached, applyCount, applyLog, cleanRebuild>>
    /\ UNCHANGED <<addSeq, kind, arrivedSeq, schemaReady, q, winTarget, winOrd, rebuildsLeft>>

\* ResetForReindex + wipeMaterialized: rewinds {q=0, w=nil} AND unparks objectId in one WriteTx.
TriggerRebuild ==
    /\ rebuildsLeft > 0
    /\ arrivedSeq > 0
    /\ q'            = 0
    /\ winTarget'    = 0
    /\ winOrd'       = 0
    /\ detached'     = {}
    /\ applyCount'   = [i \in Changes |-> 0]
    /\ applyLog'     = <<>>
    /\ rebuildsLeft' = rebuildsLeft - 1
    /\ cleanRebuild' = (arrivedSeq = MaxBatch /\ schemaReady /\ drainSnap = <<>>)
    /\ UNCHANGED <<addSeq, kind, arrivedSeq, schemaReady, drainSnap>>

Next ==
    \/ ArriveBatch
    \/ SchemaArrives
    \/ ReplayActiveWindow
    \/ ReplayOpenWindow
    \/ DrainStart
    \/ DrainStep
    \/ TriggerRebuild

\* ---------------------------------------------------------------------------
\* Safety invariants
\* ---------------------------------------------------------------------------

\* B1 fix: no change ever applies more than once per materialization epoch.
InvAtMostOnce ==
    \A i \in Changes : applyCount[i] <= 1

\* B1 & B10 invariant: every row in _detached sits strictly at or behind {q, w}.
InvDetachedBehindCursor ==
    \A i \in detached :
        \/ addSeq[i] <= q
        \/ (winTarget > 0 /\ addSeq[i] <= winTarget /\ i <= winOrd)

Quiescent ==
    /\ arrivedSeq = MaxBatch
    /\ schemaReady
    /\ winTarget = 0
    /\ FreshItems(q) = {}
    /\ detached = {}
    /\ drainSnap = <<>>

\* B2 fix: once replay and drain settle, zero non-skipped changes are lost.
InvQuiescentNoLoss ==
    Quiescent =>
        \A i \in Changes :
            IF kind[i] = "skip" THEN applyCount[i] = 0 ELSE applyCount[i] = 1

\* From-zero rebuilds with ready schema and no concurrent drain run in pure OrderId order.
InvCanonicalRebuildOrder ==
    cleanRebuild =>
        \A idx \in 1..(Len(applyLog) - 1) : applyLog[idx] < applyLog[idx + 1]

\* Deadlock freedom at termination: if no step is enabled, the system is quiescent.
InvDeadlockIsQuiescent ==
    (~ENABLED Next) => Quiescent

=============================================================================
