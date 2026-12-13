----------------------- MODULE NestedCollections3Peer -----------------------
\* 3-peer distributed nested-collection authoring, local cycle validation,
\* offline 2-cycle & 3-cycle formation, online cycle breaking, out-of-order
\* per-tree sync, and per-peer crash/initCollectionParents convergence spec.
\*
\* Uses Mazurkiewicz canonical focus trace normal form: because non-authoring
\* steps on distinct peers touch disjoint state slices and commute across
\* peers (even past another peer's LocalWrite, which reads only the author's
\* local state and clock), scheduling non-authoring steps on the currently
\* focused author before each LocalWrite and draining p1 -> p2 -> p3 after
\* the final LocalWrite is 100% trace-equivalent to arbitrary interleavings.
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    MaxColOps,
    MaxMemOps,
    MaxCrashesPerPeer

Cols == {"c1", "c2", "c3"}
Peers == {"p1", "p2", "p3"}
None == "none"

ColLt(a, b) ==
    \/ (a = "c1" /\ b \in {"c2", "c3"})
    \/ (a = "c2" /\ b = "c3")

RECURSIVE SortCols(_)
SortCols(S) ==
    IF S = {} THEN <<>>
    ELSE LET minC == CHOOSE x \in S : \A y \in S \ {x} : ColLt(x, y)
         IN <<minC>> \o SortCols(S \ {minC})

Range(seq) == {seq[i] : i \in 1..Len(seq)}

RECURSIVE ExpandLoop(_, _, _)
ExpandLoop(out, idx, parentOf) ==
    IF idx > Len(out) THEN out
    ELSE LET cur == out[idx]
             p   == parentOf[cur]
             nextOut == IF p /= None /\ p \notin Range(out)
                        THEN Append(out, p)
                        ELSE out
         IN ExpandLoop(nextOut, idx + 1, parentOf)

ExpandCollections(directSet, parentOf) ==
    IF directSet = {} THEN <<>>
    ELSE ExpandLoop(SortCols(directSet), 1, parentOf)

RECURSIVE WalksToSelf(_, _, _, _)
WalksToSelf(selfId, cur, seen, parentMap) ==
    IF cur = None THEN FALSE
    ELSE IF cur = selfId THEN TRUE
    ELSE IF cur \in seen THEN FALSE
    ELSE WalksToSelf(selfId, parentMap[cur], seen \cup {cur}, parentMap)

\* Local validateParentCollection check against peer p's local view.
ValidLocalParent(selfId, newParent, parentMap) ==
    \/ newParent = None
    \/ (newParent \in Cols /\ ~WalksToSelf(selfId, newParent, {selfId}, parentMap))

-----------------------------------------------------------------------------
VARIABLES
    focus,
    clock,
    colChanges,
    memChanges,
    crashes,
    deliveredCol,
    deliveredMem,
    diskParent,
    diskVer,
    memDirect,
    memVer,
    matCols,
    colParent,
    acked,
    pendingSync

vars == <<focus, clock, colChanges, memChanges, crashes,
          deliveredCol, deliveredMem, diskParent, diskVer,
          memDirect, memVer, matCols, colParent, acked, pendingSync>>

Init ==
    /\ focus = "p1"
    /\ clock = 0
    /\ colChanges = {}
    /\ memChanges = {}
    /\ crashes      = [p \in Peers |-> 0]
    /\ deliveredCol = [p \in Peers |-> {}]
    /\ deliveredMem = [p \in Peers |-> {}]
    /\ diskParent   = [p \in Peers |-> [c \in Cols |-> None]]
    /\ diskVer      = [p \in Peers |-> [c \in Cols |-> 0]]
    /\ memDirect    = [p \in Peers |-> {"c1"}]
    /\ memVer       = [p \in Peers |-> 0]
    /\ matCols      = [p \in Peers |-> <<"c1">>]
    /\ colParent    = [p \in Peers |-> [c \in Cols |-> None]]
    /\ acked        = [p \in Peers |-> [c \in Cols |-> None]]
    /\ pendingSync  = [p \in Peers |-> {}]

RefinalizeOne(mat, direct, parentMap, cid) ==
    IF cid \in Range(mat)
    THEN ExpandCollections(direct, parentMap)
    ELSE mat

RECURSIVE RefinalizeList(_, _, _, _)
RefinalizeList(mat, direct, parentMap, cids) ==
    IF Len(cids) = 0 THEN mat
    ELSE LET nextMat == RefinalizeOne(mat, direct, parentMap, Head(cids))
         IN RefinalizeList(nextMat, direct, parentMap, Tail(cids))

AllDelivered(p) ==
    /\ deliveredCol[p] = {ch.id : ch \in colChanges}
    /\ deliveredMem[p] = {ch.id : ch \in memChanges}
    /\ pendingSync[p] = {}

AuthoringRemains ==
    \/ Cardinality(colChanges) < MaxColOps
    \/ Cardinality(memChanges) < MaxMemOps

LocalWriteCol(c, newP, nextFocus) ==
    /\ LET p == focus IN
       /\ Cardinality(colChanges) < MaxColOps
       /\ pendingSync[p] = {}
       /\ newP /= diskParent[p][c]
       /\ ValidLocalParent(c, newP, colParent[p])
       /\ LET v       == clock + 1
              ch      == [id |-> v, col |-> c, parent |-> newP]
              newCols == colChanges \cup {ch}
              more    == (Cardinality(newCols) < MaxColOps) \/ (Cardinality(memChanges) < MaxMemOps)
              newMap  == [colParent[p] EXCEPT ![c] = newP]
          IN /\ (IF more THEN nextFocus \in Peers ELSE nextFocus = "p1")
             /\ focus' = nextFocus
             /\ clock' = v
             /\ colChanges' = newCols
             /\ deliveredCol' = [deliveredCol EXCEPT ![p] = @ \cup {v}]
             /\ diskParent' = [diskParent EXCEPT ![p][c] = newP]
             /\ diskVer' = [diskVer EXCEPT ![p][c] = v]
             /\ colParent' = [colParent EXCEPT ![p] = newMap]
             /\ matCols' = [matCols EXCEPT ![p] = RefinalizeOne(@, memDirect[p], newMap, c)]
             /\ acked' = [acked EXCEPT ![p][c] = newP]
             /\ UNCHANGED <<memChanges, crashes, deliveredMem, memDirect, memVer, pendingSync>>

LocalWriteMem(newDirect, nextFocus) ==
    /\ LET p == focus IN
       /\ Cardinality(memChanges) < MaxMemOps
       /\ pendingSync[p] = {}
       /\ newDirect /= memDirect[p]
       /\ LET v       == clock + 1
              ch      == [id |-> v, direct |-> newDirect]
              newMems == memChanges \cup {ch}
              more    == (Cardinality(colChanges) < MaxColOps) \/ (Cardinality(newMems) < MaxMemOps)
          IN /\ (IF more THEN nextFocus \in Peers ELSE nextFocus = "p1")
             /\ focus' = nextFocus
             /\ clock' = v
             /\ memChanges' = newMems
             /\ deliveredMem' = [deliveredMem EXCEPT ![p] = @ \cup {v}]
             /\ memDirect' = [memDirect EXCEPT ![p] = newDirect]
             /\ memVer' = [memVer EXCEPT ![p] = v]
             /\ matCols' = [matCols EXCEPT ![p] = ExpandCollections(newDirect, colParent[p])]
             /\ UNCHANGED <<colChanges, crashes, deliveredCol, diskParent, diskVer, colParent, acked, pendingSync>>

ReceiveCol(ch) ==
    /\ LET p == focus IN
       /\ ch.col \notin pendingSync[p] \* per-collection tree.Lock()
       /\ ch.id \notin deliveredCol[p]
       /\ deliveredCol' = [deliveredCol EXCEPT ![p] = @ \cup {ch.id}]
       /\ IF ch.id > diskVer[p][ch.col]
          THEN /\ diskParent' = [diskParent EXCEPT ![p][ch.col] = ch.parent]
               /\ diskVer' = [diskVer EXCEPT ![p][ch.col] = ch.id]
          ELSE /\ UNCHANGED <<diskParent, diskVer>>
       /\ pendingSync' = [pendingSync EXCEPT ![p] = @ \cup {ch.col}]
       /\ UNCHANGED <<focus, clock, colChanges, memChanges, crashes, deliveredMem, memDirect, memVer, matCols, colParent, acked>>

ReceiveMem(ch) ==
    /\ LET p == focus IN
       /\ ch.id \notin deliveredMem[p]
       /\ deliveredMem' = [deliveredMem EXCEPT ![p] = @ \cup {ch.id}]
       /\ IF ch.id > memVer[p]
          THEN /\ memDirect' = [memDirect EXCEPT ![p] = ch.direct]
               /\ memVer' = [memVer EXCEPT ![p] = ch.id]
               /\ matCols' = [matCols EXCEPT ![p] = ExpandCollections(ch.direct, colParent[p])]
          ELSE /\ UNCHANGED <<memDirect, memVer, matCols>>
       /\ UNCHANGED <<focus, clock, colChanges, memChanges, crashes, deliveredCol, diskParent, diskVer, colParent, acked, pendingSync>>

RunSyncParentFromRow(c) ==
    /\ LET p == focus IN
       /\ c \in pendingSync[p]
       /\ LET nextP  == diskParent[p][c]
              prevP  == colParent[p][c]
              newMap == [colParent[p] EXCEPT ![c] = nextP]
          IN /\ colParent' = [colParent EXCEPT ![p] = newMap]
             /\ pendingSync' = [pendingSync EXCEPT ![p] = @ \ {c}]
             /\ IF prevP /= nextP
                THEN /\ matCols' = [matCols EXCEPT ![p] = RefinalizeOne(@, memDirect[p], newMap, c)]
                     /\ acked' = [acked EXCEPT ![p][c] = nextP]
                ELSE /\ UNCHANGED <<matCols, acked>>
             /\ UNCHANGED <<focus, clock, colChanges, memChanges, crashes, deliveredCol, deliveredMem, diskParent, diskVer, memDirect, memVer>>

CrashAndRecover ==
    /\ LET p == focus IN
       /\ crashes[p] < MaxCrashesPerPeer
       /\ pendingSync[p] /= {}
       /\ LET liveMap == diskParent[p]
              needSet == {c \in Cols : liveMap[c] /= acked[p][c]}
              sorted  == SortCols(needSet)
          IN /\ crashes' = [crashes EXCEPT ![p] = @ + 1]
             /\ colParent' = [colParent EXCEPT ![p] = liveMap]
             /\ pendingSync' = [pendingSync EXCEPT ![p] = {}]
             /\ matCols' = [matCols EXCEPT ![p] = RefinalizeList(@, memDirect[p], liveMap, sorted)]
             /\ acked' = [acked EXCEPT ![p] = liveMap]
             /\ UNCHANGED <<focus, clock, colChanges, memChanges, deliveredCol, deliveredMem, diskParent, diskVer, memDirect, memVer>>

AdvanceDrainPeer ==
    /\ ~AuthoringRemains
    /\ AllDelivered(focus)
    /\ focus \in {"p1", "p2"}
    /\ focus' = IF focus = "p1" THEN "p2" ELSE "p3"
    /\ UNCHANGED <<clock, colChanges, memChanges, crashes, deliveredCol, deliveredMem,
                   diskParent, diskVer, memDirect, memVer, matCols, colParent, acked, pendingSync>>

MemDirectChoices == {{"c1"}, {"c2"}, {"c3"}, {"c1", "c3"}}

Next ==
    \/ \E c \in Cols, newP \in Cols \cup {None}, nf \in Peers : LocalWriteCol(c, newP, nf)
    \/ \E d \in MemDirectChoices, nf \in Peers : LocalWriteMem(d, nf)
    \/ \E ch \in colChanges : ReceiveCol(ch)
    \/ \E ch \in memChanges : ReceiveMem(ch)
    \/ \E c \in Cols : RunSyncParentFromRow(c)
    \/ CrashAndRecover
    \/ AdvanceDrainPeer

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
InvNoDuplicatesInMaterialized ==
    \A p \in Peers :
        /\ Len(matCols[p]) <= Cardinality(Cols)
        /\ Cardinality(Range(matCols[p])) = Len(matCols[p])

InvLocalPassCompleteness ==
    \A p \in Peers :
        (pendingSync[p] = {}) =>
            /\ colParent[p] = diskParent[p]
            /\ matCols[p] = ExpandCollections(memDirect[p], diskParent[p])

InvMultiPeerConvergence ==
    \A p1, p2 \in Peers :
        (AllDelivered(p1) /\ AllDelivered(p2)) =>
            /\ diskParent[p1] = diskParent[p2]
            /\ colParent[p1]  = colParent[p2]
            /\ matCols[p1]    = matCols[p2]

InvDeadlockIsQuiescent ==
    (~ENABLED Next) =>
        /\ ~AuthoringRemains
        /\ \A p \in Peers : AllDelivered(p)

=============================================================================
