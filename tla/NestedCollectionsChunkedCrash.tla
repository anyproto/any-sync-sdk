-------------------- MODULE NestedCollectionsChunkedCrash --------------------
\* Exhaustive multi-peer (N >= 3..4 offline peers) conflicting schedule + chunked member pass,
\* inter-chunk subscriber-dispatch unlock (dispatchPassChangesUnlocked), mid-chunk crash,
\* A->B->A dirty-flag recovery, collection tombstoning, and 2-/3-cycle + cycle-break verifier.
EXTENDS Naturals, Sequences, FiniteSets, TLC

Cols == {"c1", "c2", "c3"}
Members == {"m1", "m2"}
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

\* Effective live parent of collection c on disk (tombstoned collection contributes None,
\* matching LiveCollectionRowsFilter and syncCollectionParentFromRow in store.go).
EffectiveParent(dp, del) ==
    [c \in Cols |-> IF del[c] THEN None ELSE dp[c]]

CONSTANTS
    MaxEvents,                \* e.g. 3 or 4 concurrent offline peer changes
    MaxCrashes,               \* e.g. 1 or 2 mid-sync / mid-chunk crashes
    AllowUnlockBetweenChunks  \* TRUE models dispatchPassChangesUnlocked unlocking collectionPassMu

VARIABLES
    delivered,
    crashCount,
    diskParent,   \* [Cols -> Cols \cup {None}]
    diskVer,      \* [Cols -> Nat]
    diskDel,      \* [Cols -> BOOLEAN] (sticky collection tombstone _deletedAt)
    memDirect,    \* [Members -> SUBSET Cols]
    memVer,       \* [Members -> Nat]
    matCols,      \* [Members -> Seq(Cols)]
    colParent,    \* in-memory s.collectionParents
    acked,        \* _meta cp:<space>:<col> acked parentId
    dirty,        \* _meta cp:<space>:<col> dirty bool (set when !isLast /\ wrote)
    pendingSync,  \* SUBSET Cols awaiting syncCollectionParentFromRow
    activePass,   \* pass currently holding collectionPassMu
    pausedPasses  \* set of passes temporarily unlocked in dispatchPassChangesUnlocked

vars == <<delivered, crashCount, diskParent, diskVer, diskDel, memDirect, memVer,
          matCols, colParent, acked, dirty, pendingSync, activePass, pausedPasses>>

NoPass == [col |-> None, target |-> None, todo |-> <<>>]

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

\* Collection c's own tree.Lock() is held from before its apply WriteTx commits through the end
\* of its afterApply -> syncCollectionParentFromRow(c) (including all chunks and dispatchPassChangesUnlocked).
\* Distinct collections c' /= c and member objects m \in Members have separate tree.Lock()s and interleave freely.
ColTreeBusy(c) ==
    \/ c \in pendingSync
    \/ activePass.col = c
    \/ \E p \in pausedPasses : p.col = c

\* Deliver an inbound collection parent write with LWW version v (under c's tree.Lock()).
DeliverColSet(v, c, newP) ==
    /\ ~ColTreeBusy(c)
    /\ v \in 1..MaxEvents
    /\ v \notin delivered
    /\ delivered' = delivered \cup {v}
    /\ IF ~diskDel[c] /\ v > diskVer[c]
       THEN /\ diskParent' = [diskParent EXCEPT ![c] = newP]
            /\ diskVer' = [diskVer EXCEPT ![c] = v]
       ELSE /\ UNCHANGED <<diskParent, diskVer>>
    /\ pendingSync' = pendingSync \cup {c}
    /\ UNCHANGED <<crashCount, diskDel, memDirect, memVer, matCols, colParent, acked, dirty, activePass, pausedPasses>>

\* Deliver an inbound collection delete (sticky tombstone, under c's tree.Lock()).
DeliverColDelete(v, c) ==
    /\ ~ColTreeBusy(c)
    /\ v \in 1..MaxEvents
    /\ v \notin delivered
    /\ delivered' = delivered \cup {v}
    /\ diskDel' = [diskDel EXCEPT ![c] = TRUE]
    /\ pendingSync' = pendingSync \cup {c}
    /\ UNCHANGED <<crashCount, diskParent, diskVer, memDirect, memVer, matCols, colParent, acked, dirty, activePass, pausedPasses>>

\* Deliver an inbound member directCollections write (runs FinalizeCollections against live colParent).
DeliverMemSet(v, m, d) ==
    /\ v \in 1..MaxEvents
    /\ v \notin delivered
    /\ delivered' = delivered \cup {v}
    /\ IF v > memVer[m]
       THEN /\ memDirect' = [memDirect EXCEPT ![m] = d]
            /\ memVer' = [memVer EXCEPT ![m] = v]
            /\ matCols' = [matCols EXCEPT ![m] = ExpandCollections(d, colParent)]
       ELSE /\ UNCHANGED <<memDirect, memVer, matCols>>
    /\ UNCHANGED <<crashCount, diskParent, diskVer, diskDel, colParent, acked, dirty, pendingSync, activePass, pausedPasses>>

\* Start syncCollectionParentFromRow(c) under collectionPassMu (activePass = NoPass).
StartSyncParent(c) ==
    /\ activePass = NoPass
    /\ c \in pendingSync
    /\ LET eff == EffectiveParent(diskParent, diskDel)[c]
           prev == colParent[c]
           newMap == [colParent EXCEPT ![c] = eff]
           m1Hit == IF c \in Range(matCols["m1"]) THEN <<"m1">> ELSE <<>>
           m2Hit == IF c \in Range(matCols["m2"]) THEN <<"m2">> ELSE <<>>
           hits  == m1Hit \o m2Hit
       IN /\ colParent' = newMap
          /\ pendingSync' = pendingSync \ {c}
          /\ IF prev = eff
             THEN /\ UNCHANGED <<matCols, acked, dirty, activePass>>
             ELSE IF Len(hits) = 0
                  THEN /\ acked' = [acked EXCEPT ![c] = eff]
                       /\ dirty' = [dirty EXCEPT ![c] = FALSE]
                       /\ UNCHANGED <<matCols, activePass>>
                  ELSE /\ activePass' = [col |-> c, target |-> eff, todo |-> hits]
                       /\ UNCHANGED <<matCols, acked, dirty>>
          /\ UNCHANGED <<delivered, crashCount, diskParent, diskVer, diskDel, memDirect, memVer, pausedPasses>>

\* Execute 1 chunk (1 member m = Head(activePass.todo)) of refinalizeCollectionMembersLocked
\* while keeping collectionPassMu locked (or finishing the last chunk).
StepChunkKeepLock ==
    /\ activePass /= NoPass
    /\ LET c      == activePass.col
           target == activePass.target
           m      == Head(activePass.todo)
           rest   == Tail(activePass.todo)
           isLast == (Len(rest) = 0)
           newMat == ExpandCollections(memDirect[m], colParent)
           wrote  == (newMat /= matCols[m])
       IN /\ matCols' = [matCols EXCEPT ![m] = newMat]
          /\ IF isLast
             THEN /\ IF colParent[c] = target
                     THEN /\ acked' = [acked EXCEPT ![c] = target]
                          /\ dirty' = [dirty EXCEPT ![c] = FALSE]
                     ELSE /\ UNCHANGED <<acked, dirty>>
                  /\ activePass' = NoPass
             ELSE /\ IF wrote
                     THEN dirty' = [dirty EXCEPT ![c] = TRUE]
                     ELSE UNCHANGED dirty
                  /\ UNCHANGED acked
                  /\ IF wrote /\ colParent[c] /= target
                     THEN activePass' = NoPass
                     ELSE activePass' = [activePass EXCEPT !.todo = rest]
          /\ UNCHANGED <<delivered, crashCount, diskParent, diskVer, diskDel, memDirect, memVer, colParent, pendingSync, pausedPasses>>

\* Execute non-final chunk that wrote >=1 row and temporarily unlocks collectionPassMu
\* inside dispatchPassChangesUnlocked (store.go:2598-2605).
StepChunkUnlockForSubs ==
    /\ AllowUnlockBetweenChunks
    /\ activePass /= NoPass
    /\ Len(activePass.todo) > 1
    /\ LET c      == activePass.col
           target == activePass.target
           m      == Head(activePass.todo)
           rest   == Tail(activePass.todo)
           newMat == ExpandCollections(memDirect[m], colParent)
           wrote  == (newMat /= matCols[m])
       IN /\ wrote
          /\ matCols' = [matCols EXCEPT ![m] = newMat]
          /\ dirty' = [dirty EXCEPT ![c] = TRUE]
          /\ activePass' = NoPass
          /\ pausedPasses' = pausedPasses \cup {[col |-> c, target |-> target, todo |-> rest]}
          /\ UNCHANGED <<delivered, crashCount, diskParent, diskVer, diskDel, memDirect, memVer, colParent, acked, pendingSync>>

\* Re-acquire collectionPassMu on defer s.collectionPassMu.Lock() after dispatchPassChangesUnlocked
\* and check `if !isLast && s.CollectionParent(collectionId) != targetParent { return }` (store.go:2485).
ResumePausedPass(p) ==
    /\ activePass = NoPass
    /\ p \in pausedPasses
    /\ pausedPasses' = pausedPasses \ {p}
    /\ IF colParent[p.col] /= p.target
       THEN activePass' = NoPass
       ELSE activePass' = p
    /\ UNCHANGED <<delivered, crashCount, diskParent, diskVer, diskDel, memDirect, memVer, matCols, colParent, acked, dirty, pendingSync>>

RefinalizeAllSync(mat, c, liveMap) ==
    [m \in Members |->
        IF c \in Range(mat[m])
        THEN ExpandCollections(memDirect[m], liveMap)
        ELSE mat[m]]

RECURSIVE InitPassList(_, _, _)
InitPassList(mat, cids, liveMap) ==
    IF Len(cids) = 0 THEN mat
    ELSE LET nextMat == RefinalizeAllSync(mat, Head(cids), liveMap)
         IN InitPassList(nextMat, Tail(cids), liveMap)

\* Process crash followed by store reopen -> initCollectionParents(ctx) (store.go:2141-2250).
CrashAndReopen ==
    /\ crashCount < MaxCrashes
    /\ (pendingSync /= {} \/ activePass /= NoPass \/ pausedPasses /= {})
    /\ LET liveMap == EffectiveParent(diskParent, diskDel)
           needSet == {c \in Cols : liveMap[c] /= acked[c] \/ dirty[c]}
           sorted  == SortCols(needSet)
       IN /\ crashCount' = crashCount + 1
          /\ colParent' = liveMap
          /\ pendingSync' = {}
          /\ activePass' = NoPass
          /\ pausedPasses' = {}
          /\ matCols' = InitPassList(matCols, sorted, liveMap)
          /\ acked' = [c \in Cols |-> IF c \in needSet THEN liveMap[c] ELSE acked[c]]
          /\ dirty' = [c \in Cols |-> IF c \in needSet THEN FALSE ELSE dirty[c]]
          /\ UNCHANGED <<delivered, diskParent, diskVer, diskDel, memDirect, memVer>>

MemDirectChoices == {{"c1"}, {"c2"}, {"c3"}, {"c1", "c3"}}

Next ==
    \/ \E v \in 1..MaxEvents, c \in Cols, p \in Cols \cup {None} : DeliverColSet(v, c, p)
    \/ \E v \in 1..MaxEvents, c \in Cols : DeliverColDelete(v, c)
    \/ \E v \in 1..MaxEvents, m \in Members, d \in MemDirectChoices : DeliverMemSet(v, m, d)
    \/ \E c \in Cols : StartSyncParent(c)
    \/ StepChunkKeepLock
    \/ StepChunkUnlockForSubs
    \/ \E p \in pausedPasses : ResumePausedPass(p)
    \/ CrashAndReopen

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* INVARIANTS

Quiescent ==
    /\ pendingSync = {}
    /\ activePass = NoPass
    /\ pausedPasses = {}

TerminalQuiescent ==
    /\ delivered = 1..MaxEvents
    /\ Quiescent

InvCycleSafeBoundedUnique ==
    \A m \in Members :
        /\ Len(matCols[m]) <= Cardinality(Cols)
        /\ Cardinality(Range(matCols[m])) = Len(matCols[m])

InvQuiescentExactConvergence ==
    Quiescent =>
        LET truth == EffectiveParent(diskParent, diskDel)
        IN /\ colParent = truth
           /\ \A m \in Members : matCols[m] = ExpandCollections(memDirect[m], truth)

InvDeadlockIsQuiescent ==
    (~ENABLED Next) => TerminalQuiescent

=============================================================================
