----------------------- MODULE NestedCollections3Peer -----------------------
\* Three replicas that change the parents of nested collections and one member's
\* collections while apart, then receive each other's changes in any order. A
\* replica refuses a local parent that closes a cycle it can see, but concurrent
\* changes can still form one. Checks that every replica ends with the same rows and
\* derived lists.
\*
\* Grain: a local write with its member pass; one change received; one collection
\* parent synced from its row with the pass over the member; a crash with the whole
\* recovery after it.
\* - A local write runs only when its author has no pending sync. The crash window
\*   between the write and its pass is covered by ReceiveCol here and by
\*   NestedCollectionsChunkedCrash.
\* - Local validation reads the cached parent map, so in the code two concurrent
\*   parent changes on one device can form a cycle too. Only cycle-safe expansion is
\*   guaranteed.
\*
\* Left out: collection deletion and passes in chunks (both in
\* NestedCollectionsChunkedCrash), member deletion, database failures, the ancestor
\* limit, and a local write that repeats the stored parent, which the code admits
\* without the cycle check (checkCollectionParents).
\*
\* Simplified:
\* - A member change sets all direct collections, and a list has them sorted; the
\*   code also merges single adds and pulls (OrderedSetCheck4) and keeps the stored
\*   order.
\* - Versions are one order over all trees; in the code each tree has its own. Two
\*   peers that each win one of two crossed conflicts (4 writes) are not covered.
\*
\* Only the peer in focus moves. Steps of different peers touch separate state, so
\* they can be reordered: a peer receives before its own write, and all of them run
\* to the end after the last write. This keeps every final state and every per-peer
\* state up to renaming peers (all peers start in the same state and p1 always writes
\* first). States where all peers are in sync before the last write are not visited;
\* smaller MaxColOps and MaxMemOps cover them.
\*
\* Variant injects one known mistake:
\*   "versionIgnored"     a received change lands whatever its version
\*   "recoverySkipped"    a reopened peer loads the parents but repeats no pass
\*   "firstParentOnly"    a list gets the parent of its first entry and no more
\*   "repeatedAncestor"   a list can get the same ancestor twice
\*   "oneHopCycleCheck"   a local parent is refused only when it is the collection
\*                        or the collection's direct child
\*   "remoteCycleWaits"   a received parent that fails the local cycle check is held back
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    MaxColOps,          \* collection parent changes, all peers together
    MaxMemOps,          \* changes of the member's direct collections, all peers together
    MaxCrashesPerPeer,
    Variant

ASSUME Variant \in {"correct", "versionIgnored", "recoverySkipped", "firstParentOnly",
                    "repeatedAncestor", "oneHopCycleCheck", "remoteCycleWaits"}

Cols == {"c1", "c2", "c3"}
Peers == {"p1", "p2", "p3"}
None == "none"
MemDirectChoices == {{"c1"}, {"c2"}, {"c3"}, {"c1", "c3"}}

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
    IF idx > Len(out) \/ (Variant = "firstParentOnly" /\ idx > 1) THEN out
    ELSE LET p    == parentOf[out[idx]]
             \* the length limit only keeps the mistake finite on a cycle
             adds == p /= None /\ (p \notin Range(out) \/ (Variant = "repeatedAncestor" /\ Len(out) < 4))
         IN ExpandLoop(IF adds THEN Append(out, p) ELSE out, idx + 1, parentOf)

ExpandCollections(directSet, parentOf) == ExpandLoop(SortCols(directSet), 1, parentOf)

\* With three collections no list has a third entry whose parent is missing, and no two
\* ancestors with a choice of order. This list has both.
ASSUME Variant = "firstParentOnly" \/
       ExpandCollections({"c1", "c2"}, [c1 |-> "a", c2 |-> "b", a |-> "x", b |-> None, x |-> None])
           = <<"c1", "c2", "a", "b", "x">>

RECURSIVE WalksToSelf(_, _, _, _)
WalksToSelf(selfId, cur, seen, parentMap) ==
    IF cur = None THEN FALSE
    ELSE IF cur = selfId THEN TRUE
    ELSE IF cur \in seen THEN FALSE
    ELSE WalksToSelf(selfId, parentMap[cur], seen \cup {cur}, parentMap)

\* validateParentCollection, against the author's cached parents.
ValidLocalParent(selfId, newParent, parentMap) ==
    IF newParent = None THEN TRUE
    ELSE IF Variant = "oneHopCycleCheck"
    THEN newParent /= selfId /\ parentMap[newParent] /= selfId
    ELSE ~WalksToSelf(selfId, newParent, {selfId}, parentMap)

-----------------------------------------------------------------------------
VARIABLES
    focus,         \* the peer that moves
    clock,         \* the last version written; versions are unique across peers
    colChanges,    \* every parent change written: [id, col, parent], id is the version
    memChanges,    \* every member change written: [id, direct]
    \* Below, one value per peer.
    crashes,
    deliveredCol,  \* the ids of the changes received or written
    deliveredMem,
    diskParent,    \* [Cols -> Cols \cup {None}]: the collection rows
    diskVer,
    memDirect,     \* any.directCollections of the member
    memVer,
    matCols,       \* any.collections of the member, derived
    colParent,     \* in-memory s.collectionParents
    acked,         \* [Cols -> parent]: the parent the last finished pass applied, in _meta
    pendingSync    \* collections written but not yet synced to colParent

vars == <<focus, clock, colChanges, memChanges, crashes,
          deliveredCol, deliveredMem, diskParent, diskVer,
          memDirect, memVer, matCols, colParent, acked, pendingSync>>

TypeOK ==
    /\ focus \in Peers
    /\ clock \in 0..(MaxColOps + MaxMemOps)
    /\ \A ch \in colChanges : ch.id \in 1..clock /\ ch.col \in Cols /\ ch.parent \in Cols \cup {None}
    /\ \A ch \in memChanges : ch.id \in 1..clock /\ ch.direct \subseteq Cols
    /\ crashes \in [Peers -> 0..MaxCrashesPerPeer]
    /\ deliveredCol \in [Peers -> SUBSET (1..clock)]
    /\ deliveredMem \in [Peers -> SUBSET (1..clock)]
    /\ diskParent \in [Peers -> [Cols -> Cols \cup {None}]]
    /\ diskVer \in [Peers -> [Cols -> 0..clock]]
    /\ memDirect \in [Peers -> SUBSET Cols]
    /\ memVer \in [Peers -> 0..clock]
    /\ matCols \in [Peers -> Seq(Cols)]
    /\ colParent \in [Peers -> [Cols -> Cols \cup {None}]]
    /\ acked \in [Peers -> [Cols -> Cols \cup {None}]]
    /\ pendingSync \in [Peers -> SUBSET Cols]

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

-----------------------------------------------------------------------------
\* The pass of collection cid over the member; only a member of cid changes.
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

\* nextFocus is the author of the next write. After the last one, p1, p2 and p3
\* finish in turn.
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

\* Waits for the collection's tree lock, held until its last change is synced.
ReceiveCol(ch) ==
    /\ LET p == focus IN
       /\ ch.col \notin pendingSync[p]
       /\ ch.id \notin deliveredCol[p]
       /\ Variant = "remoteCycleWaits" => ValidLocalParent(ch.col, ch.parent, colParent[p])
       /\ deliveredCol' = [deliveredCol EXCEPT ![p] = @ \cup {ch.id}]
       /\ IF ch.id > diskVer[p][ch.col] \/ Variant = "versionIgnored"
          THEN /\ diskParent' = [diskParent EXCEPT ![p][ch.col] = ch.parent]
               /\ diskVer' = [diskVer EXCEPT ![p][ch.col] = ch.id]
          ELSE /\ UNCHANGED <<diskParent, diskVer>>
       /\ pendingSync' = [pendingSync EXCEPT ![p] = @ \cup {ch.col}]
       /\ UNCHANGED <<focus, clock, colChanges, memChanges, crashes, deliveredMem, memDirect, memVer, matCols, colParent, acked>>

ReceiveMem(ch) ==
    /\ LET p == focus IN
       /\ ch.id \notin deliveredMem[p]
       /\ deliveredMem' = [deliveredMem EXCEPT ![p] = @ \cup {ch.id}]
       /\ IF ch.id > memVer[p] \/ Variant = "versionIgnored"
          THEN /\ memDirect' = [memDirect EXCEPT ![p] = ch.direct]
               /\ memVer' = [memVer EXCEPT ![p] = ch.id]
               /\ matCols' = [matCols EXCEPT ![p] = ExpandCollections(ch.direct, colParent[p])]
          ELSE /\ UNCHANGED <<memDirect, memVer, matCols>>
       /\ UNCHANGED <<focus, clock, colChanges, memChanges, crashes, deliveredCol, diskParent, diskVer, colParent, acked, pendingSync>>

\* syncCollectionParentFromRow: caches c's parent and runs the pass.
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

\* initCollectionParents: caches the live parents and repeats the pass of every
\* collection whose parent is not acked.
CrashAndRecover ==
    /\ LET p == focus IN
       /\ crashes[p] < MaxCrashesPerPeer
       /\ pendingSync[p] /= {}
       /\ LET liveMap == diskParent[p]
              needSet == {c \in Cols : liveMap[c] /= acked[p][c] /\ Variant /= "recoverySkipped"}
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

Step ==
    \/ \E c \in Cols, newP \in Cols \cup {None}, nf \in Peers : LocalWriteCol(c, newP, nf)
    \/ \E d \in MemDirectChoices, nf \in Peers : LocalWriteMem(d, nf)
    \/ \E ch \in colChanges : ReceiveCol(ch)
    \/ \E ch \in memChanges : ReceiveMem(ch)
    \/ \E c \in Cols : RunSyncParentFromRow(c)
    \/ AdvanceDrainPeer

Next == Step \/ CrashAndRecover

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Properties

InvNoDuplicatesInMaterialized ==
    \A p \in Peers :
        /\ Len(matCols[p]) <= Cardinality(Cols)
        /\ Cardinality(Range(matCols[p])) = Len(matCols[p])

InvLocalPassCompleteness ==
    \A p \in Peers :
        (pendingSync[p] = {}) =>
            /\ colParent[p] = diskParent[p]
            /\ matCols[p] = ExpandCollections(memDirect[p], diskParent[p])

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

\* The list part of InvLocalPassCompleteness without the operator under test.
InvExpansionIndependent ==
    \A p \in Peers :
        pendingSync[p] = {} => ExpansionOK(matCols[p], memDirect[p], diskParent[p])

InvMultiPeerConvergence ==
    \A p1, p2 \in Peers :
        (AllDelivered(p1) /\ AllDelivered(p2)) =>
            /\ diskParent[p1] = diskParent[p2]
            /\ colParent[p1]  = colParent[p2]
            /\ matCols[p1]    = matCols[p2]

\* Without a crash, the model stops only when every change is written, delivered and
\* synced.
InvDeadlockIsQuiescent ==
    (~ENABLED Step) =>
        /\ ~AuthoringRemains
        /\ \A p \in Peers : AllDelivered(p)

RECURSIVE Ancestors(_, _)
Ancestors(S, parentOf) ==
    LET N == S \cup ({parentOf[c] : c \in S} \ {None})
    IN IF N = S THEN S ELSE Ancestors(N, parentOf)

\* The local cycle check refuses a parent only when it closes a cycle, whatever other
\* cycles there are.
ASSUME Variant = "oneHopCycleCheck" \/
       \A map \in [Cols -> Cols \cup {None}], c, p \in Cols :
           ValidLocalParent(c, p, map) <=> c \notin Ancestors({p}, map)

\* An accepted local write never puts its collection on a cycle its author can see.
PropLocalWriteMakesNoCycle ==
    [][\A ch \in colChanges' \ colChanges :
         ch.parent /= None => ch.col \notin Ancestors({ch.parent}, colParent[focus])]_vars

=============================================================================
