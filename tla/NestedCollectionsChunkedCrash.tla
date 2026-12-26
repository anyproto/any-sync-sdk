-------------------- MODULE NestedCollectionsChunkedCrash --------------------
\* One replica that receives conflicting changes to nested collections in any
\* order, updates the collections of their members in chunks, and can crash at any
\* point. Checks that the derived lists match this replica's own rows at rest.
\* Convergence between replicas is checked in NestedCollections3Peer.
\*
\* Grain: one change applied; one collection parent synced from its row; one
\* member per chunk; a crash with the whole recovery after it.
\* - A member write is atomic, and so are setting the parent and scanning the
\*   members. The code gets this by scanning inside the first WriteTx
\*   (refinalizeCollectionMembersLocked). The order is pinned by the Go test
\*   TestCollectionParents_OpsMirrorBatchEventsAndFeedCallback, subtest
\*   join_committed_while_pass_waits_for_tx.
\* - collectionPassMu is free between chunks while the change feed is notified
\*   (dispatchPassChangesUnlocked), so other passes and writes interleave there.
\*   The collection's own tree lock is held from its write to the end of its pass.
\*
\* Left out: database read and write failures, a crash inside recovery, member
\* deletion, the purge of a deleted collection's row (a delete is a tombstone), and
\* the ancestor limit. A pass therefore ends only by finishing or by a crash, and
\* `dirty` never decides a recovery; the Go test
\* TestCollectionParents_DirtyPassAndParentRemovalHealAtRestart covers that case.
\* While the tree lock is held, no pass finds its target parent changed.
\*
\* Simplified: a member change sets all direct collections, and a list has them
\* sorted; the code also merges single adds and pulls (OrderedSetCheck4) and keeps
\* the stored order.
\*
\* Variant injects one known mistake:
\*   "noTreeLock"         a collection can change while its pass is unfinished
\*   "ackAtStart"         the parent is acked when the pass starts, not when it ends
\*   "staleParents"       a pass keeps the parent map it started with
\*   "passNotResumed"     a pass never continues after the change feed
\*   "deletedKeepsParent" a deleted collection still contributes its parent
\*   "setRevivesDeleted"  a parent write removes the collection's tombstone
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    MaxEvents,   \* received changes; an event's number is its version
    MaxCrashes,
    Variant

ASSUME Variant \in {"correct", "noTreeLock", "ackAtStart", "staleParents", "passNotResumed",
                    "deletedKeepsParent", "setRevivesDeleted"}

Cols == {"c1", "c2", "c3"}
Members == {"m1", "m2"}
None == "none"
MemDirectChoices == {{}, {"c1"}, {"c2"}, {"c3"}, {"c1", "c3"}}

ColLt(a, b) ==
    \/ (a = "c1" /\ b \in {"c2", "c3"})
    \/ (a = "c2" /\ b = "c3")

RECURSIVE SortCols(_)
SortCols(S) ==
    IF S = {} THEN <<>>
    ELSE LET minC == CHOOSE x \in S : \A y \in S \ {x} : ColLt(x, y)
         IN <<minC>> \o SortCols(S \ {minC})

Range(seq) == {seq[i] : i \in 1..Len(seq)}

\* FinalizeCollections: the direct collections, then their ancestors breadth first.
RECURSIVE ExpandLoop(_, _, _)
ExpandLoop(out, idx, parentOf) ==
    IF idx > Len(out) THEN out
    ELSE LET p       == parentOf[out[idx]]
             nextOut == IF p /= None /\ p \notin Range(out) THEN Append(out, p) ELSE out
         IN ExpandLoop(nextOut, idx + 1, parentOf)

ExpandCollections(directSet, parentOf) == ExpandLoop(SortCols(directSet), 1, parentOf)

\* With three collections no list has a third entry whose parent is missing, and no two
\* ancestors with a choice of order. This list has both.
ASSUME ExpandCollections({"c1", "c2"}, [c1 |-> "a", c2 |-> "b", a |-> "x", b |-> None, x |-> None])
           = <<"c1", "c2", "a", "b", "x">>

VARIABLES
    delivered,    \* the versions received so far
    crashCount,
    diskParent,   \* [Cols -> Cols \cup {None}]: the collection rows
    diskVer,
    diskDel,      \* [Cols -> BOOLEAN]: tombstones
    memDirect,    \* [Members -> SUBSET Cols]: any.directCollections
    memVer,
    matCols,      \* [Members -> Seq(Cols)]: any.collections, derived
    colParent,    \* in-memory s.collectionParents
    acked,        \* [Cols -> parent]: the parent the last finished pass applied, in _meta
    dirty,        \* [Cols -> BOOLEAN]: an unfinished pass has written rows, in _meta
    pendingSync,  \* collections written but not yet synced to colParent
    activePass,   \* the pass holding collectionPassMu
    pausedPasses  \* passes notifying the change feed

vars == <<delivered, crashCount, diskParent, diskVer, diskDel, memDirect, memVer,
          matCols, colParent, acked, dirty, pendingSync, activePass, pausedPasses>>

\* map is empty except under "staleParents".
NoPass == [col |-> None, target |-> None, todo |-> <<>>, map |-> <<>>]
Passes == [col : Cols, target : Cols \cup {None}, todo : {<<"m1">>, <<"m2">>, <<"m1", "m2">>},
           map : {<<>>} \cup [Cols -> Cols \cup {None}]]

TypeOK ==
    /\ delivered \subseteq 1..MaxEvents
    /\ crashCount \in 0..MaxCrashes
    /\ diskParent \in [Cols -> Cols \cup {None}]
    /\ diskVer \in [Cols -> 0..MaxEvents]
    /\ diskDel \in [Cols -> BOOLEAN]
    /\ memDirect \in [Members -> SUBSET Cols]
    /\ memVer \in [Members -> 0..MaxEvents]
    /\ matCols \in [Members -> Seq(Cols)]
    /\ colParent \in [Cols -> Cols \cup {None}]
    /\ acked \in [Cols -> Cols \cup {None}]
    /\ dirty \in [Cols -> BOOLEAN]
    /\ pendingSync \subseteq Cols
    /\ activePass = NoPass \/ activePass \in Passes
    /\ pausedPasses \subseteq Passes

Init ==
    /\ delivered = {}
    /\ crashCount = 0
    /\ diskParent = [c \in Cols |-> None]
    /\ diskVer    = [c \in Cols |-> 0]
    /\ diskDel    = [c \in Cols |-> FALSE]
    /\ memDirect  = [m \in Members |-> IF m = "m1" THEN {"c1"} ELSE {"c1", "c2"}]
    /\ memVer     = [m \in Members |-> 0]
    /\ matCols    = [m \in Members |-> IF m = "m1" THEN <<"c1">> ELSE <<"c1", "c2">>]
    /\ colParent  = [c \in Cols |-> None]
    /\ acked      = [c \in Cols |-> None]
    /\ dirty      = [c \in Cols |-> FALSE]
    /\ pendingSync = {}
    /\ activePass = NoPass
    /\ pausedPasses = {}

-----------------------------------------------------------------------------
\* Received changes

\* c's tree lock is held; other collections and the members have their own locks.
ColTreeBusy(c) ==
    /\ Variant /= "noTreeLock"
    /\ \/ c \in pendingSync
       \/ activePass.col = c
       \/ \E p \in pausedPasses : p.col = c

DeliverColSet(v, c, newP) ==
    /\ ~ColTreeBusy(c)
    /\ v \notin delivered
    /\ delivered' = delivered \cup {v}
    /\ IF v > diskVer[c] /\ (~diskDel[c] \/ Variant = "setRevivesDeleted")
       THEN /\ diskParent' = [diskParent EXCEPT ![c] = newP]
            /\ diskVer' = [diskVer EXCEPT ![c] = v]
            /\ diskDel' = [diskDel EXCEPT ![c] = FALSE]
       ELSE UNCHANGED <<diskParent, diskVer, diskDel>>
    /\ pendingSync' = pendingSync \cup {c}
    /\ UNCHANGED <<crashCount, memDirect, memVer, matCols, colParent, acked, dirty, activePass, pausedPasses>>

DeliverColDelete(v, c) ==
    /\ ~ColTreeBusy(c)
    /\ v \notin delivered
    /\ delivered' = delivered \cup {v}
    /\ diskDel' = [diskDel EXCEPT ![c] = TRUE]
    /\ pendingSync' = pendingSync \cup {c}
    /\ UNCHANGED <<crashCount, diskParent, diskVer, memDirect, memVer, matCols, colParent, acked, dirty, activePass, pausedPasses>>

DeliverMemSet(v, m, d) ==
    /\ v \notin delivered
    /\ delivered' = delivered \cup {v}
    /\ IF v > memVer[m]
       THEN /\ memDirect' = [memDirect EXCEPT ![m] = d]
            /\ memVer' = [memVer EXCEPT ![m] = v]
            /\ matCols' = [matCols EXCEPT ![m] = ExpandCollections(d, colParent)]
       ELSE UNCHANGED <<memDirect, memVer, matCols>>
    /\ UNCHANGED <<crashCount, diskParent, diskVer, diskDel, colParent, acked, dirty, pendingSync, activePass, pausedPasses>>

-----------------------------------------------------------------------------
\* The member pass

\* The parents the collection rows give: a deleted collection has none
\* (LiveCollectionRowsFilter, syncCollectionParentFromRow).
LiveParents ==
    [c \in Cols |-> IF diskDel[c] /\ Variant /= "deletedKeepsParent" THEN None ELSE diskParent[c]]

\* syncCollectionParentFromRow: caches c's parent and starts a pass over its members.
StartSyncParent(c) ==
    /\ activePass = NoPass
    /\ c \in pendingSync
    /\ LET parent == LiveParents[c]
           newMap == [colParent EXCEPT ![c] = parent]
           hits   == SelectSeq(<<"m1", "m2">>, LAMBDA m : c \in Range(matCols[m]))
       IN /\ colParent' = newMap
          /\ pendingSync' = pendingSync \ {c}
          /\ IF colParent[c] = parent
             THEN UNCHANGED <<acked, dirty, activePass>>
             ELSE IF hits = <<>>
             THEN /\ acked' = [acked EXCEPT ![c] = parent]
                  /\ dirty' = [dirty EXCEPT ![c] = FALSE]
                  /\ UNCHANGED activePass
             ELSE /\ activePass' = [col |-> c, target |-> parent, todo |-> hits,
                                    map |-> IF Variant = "staleParents" THEN newMap ELSE <<>>]
                  /\ acked' = IF Variant = "ackAtStart" THEN [acked EXCEPT ![c] = parent] ELSE acked
                  /\ UNCHANGED dirty
          /\ UNCHANGED <<delivered, crashCount, diskParent, diskVer, diskDel, memDirect, memVer, matCols, pausedPasses>>

\* The list the active pass writes for its next member. The pass reads the parents
\* again for every member.
NextMat ==
    ExpandCollections(memDirect[Head(activePass.todo)],
                      IF Variant = "staleParents" THEN activePass.map ELSE colParent)

\* refinalizeCollectionMembersLocked: one chunk that keeps collectionPassMu. The
\* last chunk acks the parent; an earlier one that wrote a row marks it dirty.
StepChunkKeepLock ==
    /\ activePass /= NoPass
    /\ LET c      == activePass.col
           target == activePass.target
           m      == Head(activePass.todo)
           rest   == Tail(activePass.todo)
           wrote  == NextMat /= matCols[m]
       IN /\ matCols' = [matCols EXCEPT ![m] = NextMat]
          /\ IF rest = <<>>
             THEN /\ IF colParent[c] = target /\ Variant /= "ackAtStart"
                     THEN /\ acked' = [acked EXCEPT ![c] = target]
                          /\ dirty' = [dirty EXCEPT ![c] = FALSE]
                     ELSE UNCHANGED <<acked, dirty>>
                  /\ activePass' = NoPass
             ELSE /\ dirty' = [dirty EXCEPT ![c] = @ \/ wrote]
                  /\ activePass' = IF wrote /\ colParent[c] /= target
                                   THEN NoPass
                                   ELSE [activePass EXCEPT !.todo = rest]
                  /\ UNCHANGED acked
          /\ UNCHANGED <<delivered, crashCount, diskParent, diskVer, diskDel, memDirect, memVer, colParent, pendingSync, pausedPasses>>

\* A chunk that wrote a row, is not the last, and releases collectionPassMu to
\* notify the change feed (dispatchPassChangesUnlocked).
StepChunkUnlockForSubs ==
    /\ activePass /= NoPass
    /\ Len(activePass.todo) > 1
    /\ LET m == Head(activePass.todo)
       IN /\ NextMat /= matCols[m]
          /\ matCols' = [matCols EXCEPT ![m] = NextMat]
          /\ dirty' = [dirty EXCEPT ![activePass.col] = TRUE]
          /\ activePass' = NoPass
          /\ pausedPasses' = pausedPasses \cup {[activePass EXCEPT !.todo = Tail(@)]}
          /\ UNCHANGED <<delivered, crashCount, diskParent, diskVer, diskDel, memDirect, memVer, colParent, acked, pendingSync>>

\* The pass takes collectionPassMu back, and stops if its target parent changed.
ResumePausedPass(p) ==
    /\ Variant /= "passNotResumed"
    /\ activePass = NoPass
    /\ p \in pausedPasses
    /\ pausedPasses' = pausedPasses \ {p}
    /\ activePass' = IF colParent[p.col] /= p.target THEN NoPass ELSE p
    /\ UNCHANGED <<delivered, crashCount, diskParent, diskVer, diskDel, memDirect, memVer, matCols, colParent, acked, dirty, pendingSync>>

-----------------------------------------------------------------------------
\* Crash and reopen

\* One pass per collection in cids, in order, against the live parents.
RECURSIVE RecoverList(_, _)
RecoverList(mat, cids) ==
    IF cids = <<>> THEN mat
    ELSE RecoverList([m \in Members |-> IF Head(cids) \in Range(mat[m])
                                        THEN ExpandCollections(memDirect[m], LiveParents)
                                        ELSE mat[m]],
                     Tail(cids))

\* initCollectionParents: caches the live parents and repeats the pass of every
\* collection whose parent is not acked or is dirty.
CrashAndReopen ==
    /\ crashCount < MaxCrashes
    /\ pendingSync /= {} \/ activePass /= NoPass \/ pausedPasses /= {}
    /\ LET needSet == {c \in Cols : LiveParents[c] /= acked[c] \/ dirty[c]}
       IN /\ crashCount' = crashCount + 1
          /\ colParent' = LiveParents
          /\ pendingSync' = {}
          /\ activePass' = NoPass
          /\ pausedPasses' = {}
          /\ matCols' = RecoverList(matCols, SortCols(needSet))
          /\ acked' = LiveParents
          /\ dirty' = [c \in Cols |-> FALSE]
          /\ UNCHANGED <<delivered, diskParent, diskVer, diskDel, memDirect, memVer>>

Step ==
    \/ \E v \in 1..MaxEvents, c \in Cols, p \in Cols \cup {None} : DeliverColSet(v, c, p)
    \/ \E v \in 1..MaxEvents, c \in Cols : DeliverColDelete(v, c)
    \/ \E v \in 1..MaxEvents, m \in Members, d \in MemDirectChoices : DeliverMemSet(v, m, d)
    \/ \E c \in Cols : StartSyncParent(c)
    \/ StepChunkKeepLock
    \/ StepChunkUnlockForSubs
    \/ \E p \in pausedPasses : ResumePausedPass(p)

Next == Step \/ CrashAndReopen

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Properties

Quiescent ==
    /\ pendingSync = {}
    /\ activePass = NoPass
    /\ pausedPasses = {}

InvQuiescentExactConvergence ==
    Quiescent =>
        /\ colParent = LiveParents
        /\ \A m \in Members : matCols[m] = ExpandCollections(memDirect[m], LiveParents)

\* What a list must be, stated without ExpandLoop: the direct collections in their
\* order (sorted here), then each missing ancestor once, in the order of its first
\* child in the list.
FirstChild(out, parentOf, i) ==
    CHOOSE j \in 1..Len(out) :
        parentOf[out[j]] = out[i] /\ \A k \in 1..(j-1) : parentOf[out[k]] /= out[i]

ExpansionOK(out, direct, parentOf) ==
    LET n == Cardinality(direct) IN
    /\ Len(out) >= n /\ SubSeq(out, 1, n) = SortCols(direct)
    /\ \A i, j \in 1..Len(out) : out[i] = out[j] => i = j
    /\ \A i \in 1..Len(out) : parentOf[out[i]] /= None => parentOf[out[i]] \in Range(out)
    /\ \A i \in (n+1)..Len(out) : \E j \in 1..(i-1) : parentOf[out[j]] = out[i]
    /\ \A i, k \in (n+1)..Len(out) :
           i < k => FirstChild(out, parentOf, i) < FirstChild(out, parentOf, k)

\* The same claim as InvQuiescentExactConvergence without the operators under test.
InvQuiescentIndependent ==
    Quiescent =>
        /\ \A c \in Cols : colParent[c] = IF diskDel[c] THEN None ELSE diskParent[c]
        /\ \A m \in Members : ExpansionOK(matCols[m], memDirect[m], colParent)

InvAckSettled == Quiescent => (acked = colParent /\ \A c \in Cols : ~dirty[c])

\* Without a crash, the model stops only when every change is delivered and every
\* pass has ended.
InvDeadlockIsQuiescent == (~ENABLED Step) => (delivered = 1..MaxEvents /\ Quiescent)

\* A row changes only by a higher version, and a tombstone stays.
PropRowsMoveForward ==
    [][/\ \A c \in Cols :
             /\ diskDel[c] => diskDel'[c]
             /\ diskVer'[c] >= diskVer[c]
             /\ diskVer'[c] = diskVer[c] => diskParent'[c] = diskParent[c]
       /\ \A m \in Members :
             /\ memVer'[m] >= memVer[m]
             /\ memVer'[m] = memVer[m] => memDirect'[m] = memDirect[m]]_vars

=============================================================================
