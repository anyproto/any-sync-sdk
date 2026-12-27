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
\* change batches, which only widen the gap between commit and dispatch; a rebuild of
\* the object, which removes the row without an event and re-reads the queries at its end
\* (Engine.Resync).
\*
\* An own event ships its captured row unless a pass has taken a newer _applySeq
\* (mark, Store.memberPassMaxSeq); then it reads the stored row under the engine lock.
\*
\* Variant "correct" is the shipped code. The others inject one mistake:
\*   "ownShipsCapture"    the own apply ships the row captured at its commit, even
\*                        when the stored row is newer (appliedPostValueFor and the
\*                        object stamp events)
\*   "countAfterSnapshot" Subscribe counts itself only after reading its snapshot
\*   "noCaptureNoEvent"   an event without a captured row ships nothing
\*   "snapshotUnfenced"   Subscribe reads its snapshot without the engine lock
\*   "staleEventRetried"  an own event whose captured row is no longer the stored
\*                        one waits for it instead of shipping
\*   "markAfterCommit"    the pass raises the mark only after its commit
\*   "markReadBeforeLock" an own event reads the mark before it has the engine lock
EXTENDS Integers

CONSTANTS
    MaxWrites,  \* writes per writer
    Variant

ASSUME Variant \in {"correct", "ownShipsCapture", "countAfterSnapshot",
                    "noCaptureNoEvent", "snapshotUnfenced", "staleEventRetried",
                    "markAfterCommit", "markReadBeforeLock"}

Writers == {"own", "pass"}
NoCapture == -1

VARIABLES
    row,      \* the stored row
    left,     \* [Writers -> Nat]: writes still to do
    pc,       \* [Writers -> step]: the writer's next step
    capture,  \* [Writers -> row]: the row captured in the writer's transaction
    sub,      \* Subscribe's progress; it holds the engine lock in "locked" and "read"
    counted,  \* HasSubscribers
    held,     \* the row the live query holds
    mark,     \* memberPassMaxSeq: the highest row a pass took, raised ahead of its commit
    snap,     \* the query's snapshot row; a pass event at or below it is dropped
    took,     \* [Writers -> row]: the row the writer's last commit wrote
    seenMark  \* the mark an own event read before the engine lock (variant only)

vars == <<row, left, pc, capture, sub, counted, held, mark, snap, took, seenMark>>
new == <<mark, snap, took, seenMark>>

Rows == 0..(2 * MaxWrites)

TypeOK ==
    /\ row \in Rows
    /\ left \in [Writers -> 0..MaxWrites]
    /\ pc \in [Writers -> {"decide", "commit", "raised", "check", "dispatch", "postmark"}]
    /\ capture \in [Writers -> Rows \cup {NoCapture}]
    /\ sub \in {"none", "locked", "read", "live"}
    /\ counted \in BOOLEAN
    /\ held \in Rows
    /\ mark \in Rows /\ snap \in Rows /\ seenMark \in Rows
    /\ took \in [Writers -> Rows]

Init ==
    /\ row = 0
    /\ left = [w \in Writers |-> MaxWrites]
    /\ pc = [w \in Writers |-> "decide"]
    /\ capture = [w \in Writers |-> NoCapture]
    /\ sub = "none"
    /\ counted = FALSE
    /\ held = 0
    /\ mark = 0 /\ snap = 0 /\ seenMark = 0
    /\ took = [w \in Writers |-> 0]

\* The row is captured only if a subscription may match it now. One that counts itself
\* before the commit gets the event without a captured row. 0 stands for "will capture".
Decide(w) ==
    /\ pc[w] = "decide"
    /\ left[w] > 0
    /\ capture' = [capture EXCEPT ![w] = IF counted THEN 0 ELSE NoCapture]
    /\ pc' = [pc EXCEPT ![w] = "commit"]
    /\ UNCHANGED <<row, left, sub, counted, held, mark, snap, took, seenMark>>

\* The pass raises the mark inside its transaction: no other commit between.
Raise ==
    /\ pc["pass"] = "commit" /\ Variant # "markAfterCommit"
    /\ mark' = row + 1
    /\ pc' = [pc EXCEPT !["pass"] = "raised"]
    /\ UNCHANGED <<row, left, capture, sub, counted, held, snap, took, seenMark>>

MarkLate ==
    /\ pc["pass"] = "postmark"
    /\ mark' = took["pass"]
    /\ pc' = [pc EXCEPT !["pass"] = "check"]
    /\ UNCHANGED <<row, left, capture, sub, counted, held, snap, took, seenMark>>

Commit(w) ==
    /\ IF w = "pass" /\ Variant # "markAfterCommit" THEN pc[w] = "raised"
       ELSE pc[w] = "commit" /\ pc["pass"] # "raised"
    /\ row' = row + 1
    /\ took' = [took EXCEPT ![w] = row']
    /\ left' = [left EXCEPT ![w] = @ - 1]
    /\ capture' = [capture EXCEPT ![w] = IF @ # NoCapture THEN row' ELSE NoCapture]
    /\ pc' = [pc EXCEPT ![w] = IF w = "pass" /\ Variant = "markAfterCommit" THEN "postmark" ELSE "check"]
    /\ UNCHANGED <<sub, counted, held, mark, snap, seenMark>>

CheckSubscribers(w) ==
    /\ pc[w] = "check"
    /\ pc' = [pc EXCEPT ![w] = IF counted THEN "dispatch" ELSE "decide"]
    /\ seenMark' = IF w = "own" THEN mark ELSE seenMark
    /\ UNCHANGED <<row, left, capture, sub, counted, held, mark, snap, took>>

\* The captured row is shipped only while no pass took a newer one.
Shipped(w) ==
    IF w = "own" /\ Variant = "ownShipsCapture" /\ capture[w] # NoCapture
    THEN capture[w]
    ELSE IF w = "own" /\ capture[w] # NoCapture
            /\ capture[w] >= (IF Variant = "markReadBeforeLock" THEN seenMark ELSE mark)
    THEN capture[w]
    ELSE row

\* querySub.apply: a pass event that is not newer than the snapshot is dropped.
Dropped(w) == w = "pass" /\ took[w] <= snap

Waits(w) ==
    Variant = "staleEventRetried" /\ w = "own" /\ capture[w] \notin {NoCapture, row}

Dispatch(w) ==
    /\ pc[w] = "dispatch"
    /\ sub \in {"none", "live"} \/ Variant = "snapshotUnfenced"
    /\ held' = IF sub = "live" /\ ~Dropped(w) /\ ~Waits(w) /\ ~(Variant = "noCaptureNoEvent" /\ capture[w] = NoCapture)
               THEN Shipped(w) ELSE held
    /\ pc' = IF Waits(w) THEN pc ELSE [pc EXCEPT ![w] = "decide"]
    /\ UNCHANGED <<row, left, capture, sub, counted, mark, snap, took, seenMark>>

SubscribeLock ==
    /\ sub = "none"
    /\ sub' = "locked"
    /\ counted' = (Variant # "countAfterSnapshot")
    /\ UNCHANGED <<row, left, pc, capture, held, mark, snap, took, seenMark>>

SubscribeRead ==
    /\ sub = "locked"
    /\ sub' = "read"
    /\ held' = row /\ snap' = row
    /\ UNCHANGED <<row, left, pc, capture, counted, mark, took, seenMark>>

SubscribeRegister ==
    /\ sub = "read"
    /\ sub' = "live"
    /\ counted' = TRUE
    /\ UNCHANGED <<row, left, pc, capture, held, mark, snap, took, seenMark>>

Next ==
    \/ \E w \in Writers : Decide(w) \/ Commit(w) \/ CheckSubscribers(w) \/ Dispatch(w)
    \/ Raise \/ MarkLate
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
