----------------------------- MODULE RowEvents -----------------------------
\* One live query over one `objects` row that two writers change under different
\* tree locks: the object's own apply ("own") and the member pass of a collection
\* it is in ("pass"). Checks crdt-spec 13.7 and 13.8: once every write has been
\* dispatched, the query holds the stored row.
\*
\* Grain: a writer decides in its transaction whether to capture the row, commits,
\* checks for subscribers without a lock, then dispatches under the engine lock.
\* Subscribe takes the lock and counts itself, reads its snapshot, then registers and
\* releases the lock. A row is its _applySeq.
\*
\* Left out: filters, limits, refills and mailbox overflow (tested in Go); deletes: a
\* pass event for a deleted row ships nothing (collection_parents_extra_test.go);
\* change batches, which only widen the gap between commit and dispatch; the drop of a
\* pass event that is not newer than the query's snapshot (querySub.apply); a rebuild of
\* the object, which removes the row without an event and re-reads the queries at its end
\* (Engine.Resync).
\*
\* Variant "correct" is the proposed rule; the shipped code is "ownShipsCapture".
\*   "ownShipsCapture"    the own apply ships the row captured at its commit, even
\*                        when the stored row is newer (appliedPostValueFor and the
\*                        object stamp events)
\*   "countAfterSnapshot" Subscribe counts itself only after reading its snapshot
\*   "noCaptureNoEvent"   an event without a captured row ships nothing
\*   "snapshotUnfenced"   Subscribe reads its snapshot without the engine lock
\*   "staleEventRetried"  an own event whose captured row is no longer the stored
\*                        one waits for it instead of shipping
EXTENDS Integers

CONSTANTS
    MaxWrites,  \* writes per writer
    Variant

ASSUME Variant \in {"correct", "ownShipsCapture", "countAfterSnapshot",
                    "noCaptureNoEvent", "snapshotUnfenced", "staleEventRetried"}

Writers == {"own", "pass"}
NoCapture == -1

VARIABLES
    row,      \* the stored row
    left,     \* [Writers -> Nat]: writes still to do
    pc,       \* [Writers -> step]: the writer's next step
    capture,  \* [Writers -> row]: the row captured in the writer's transaction
    sub,      \* Subscribe's progress; it holds the engine lock in "locked" and "read"
    counted,  \* HasSubscribers
    held      \* the row the live query holds

vars == <<row, left, pc, capture, sub, counted, held>>

Rows == 0..(2 * MaxWrites)

TypeOK ==
    /\ row \in Rows
    /\ left \in [Writers -> 0..MaxWrites]
    /\ pc \in [Writers -> {"decide", "commit", "check", "dispatch"}]
    /\ capture \in [Writers -> Rows \cup {NoCapture}]
    /\ sub \in {"none", "locked", "read", "live"}
    /\ counted \in BOOLEAN
    /\ held \in Rows

Init ==
    /\ row = 0
    /\ left = [w \in Writers |-> MaxWrites]
    /\ pc = [w \in Writers |-> "decide"]
    /\ capture = [w \in Writers |-> NoCapture]
    /\ sub = "none"
    /\ counted = FALSE
    /\ held = 0

\* The row is captured only if a subscription may match it now. One that counts itself
\* before the commit gets the event without a captured row. 0 stands for "will capture".
Decide(w) ==
    /\ pc[w] = "decide"
    /\ left[w] > 0
    /\ capture' = [capture EXCEPT ![w] = IF counted THEN 0 ELSE NoCapture]
    /\ pc' = [pc EXCEPT ![w] = "commit"]
    /\ UNCHANGED <<row, left, sub, counted, held>>

Commit(w) ==
    /\ pc[w] = "commit"
    /\ row' = row + 1
    /\ left' = [left EXCEPT ![w] = @ - 1]
    /\ capture' = [capture EXCEPT ![w] = IF @ # NoCapture THEN row' ELSE NoCapture]
    /\ pc' = [pc EXCEPT ![w] = "check"]
    /\ UNCHANGED <<sub, counted, held>>

CheckSubscribers(w) ==
    /\ pc[w] = "check"
    /\ pc' = [pc EXCEPT ![w] = IF counted THEN "dispatch" ELSE "decide"]
    /\ UNCHANGED <<row, left, capture, sub, counted, held>>

\* The captured row is shipped only while it is still the stored one.
Shipped(w) ==
    IF w = "own" /\ Variant = "ownShipsCapture" /\ capture[w] # NoCapture
    THEN capture[w]
    ELSE row

Waits(w) ==
    Variant = "staleEventRetried" /\ w = "own" /\ capture[w] \notin {NoCapture, row}

Dispatch(w) ==
    /\ pc[w] = "dispatch"
    /\ sub \in {"none", "live"} \/ Variant = "snapshotUnfenced"
    /\ held' = IF sub = "live" /\ ~Waits(w) /\ ~(Variant = "noCaptureNoEvent" /\ capture[w] = NoCapture)
               THEN Shipped(w) ELSE held
    /\ pc' = IF Waits(w) THEN pc ELSE [pc EXCEPT ![w] = "decide"]
    /\ UNCHANGED <<row, left, capture, sub, counted>>

SubscribeLock ==
    /\ sub = "none"
    /\ sub' = "locked"
    /\ counted' = (Variant # "countAfterSnapshot")
    /\ UNCHANGED <<row, left, pc, capture, held>>

SubscribeRead ==
    /\ sub = "locked"
    /\ sub' = "read"
    /\ held' = row
    /\ UNCHANGED <<row, left, pc, capture, counted>>

SubscribeRegister ==
    /\ sub = "read"
    /\ sub' = "live"
    /\ counted' = TRUE
    /\ UNCHANGED <<row, left, pc, capture, held>>

Next ==
    \/ \E w \in Writers : Decide(w) \/ Commit(w) \/ CheckSubscribers(w) \/ Dispatch(w)
    \/ SubscribeLock
    \/ SubscribeRead
    \/ SubscribeRegister

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------

Dispatched == \A w \in Writers : pc[w] = "decide"

InvWindowEqualsStorage == (sub = "live" /\ Dispatched) => held = row

\* The model stops only when every write is dispatched and the query is live. A step
\* that changes nothing counts as a stop.
InvEndsSettled ==
    (~ENABLED <<Next>>_vars) => (sub = "live" /\ Dispatched /\ \A w \in Writers : left[w] = 0)

=============================================================================
