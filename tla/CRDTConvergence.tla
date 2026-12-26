-------------------------- MODULE CRDTConvergence --------------------------
(***************************************************************************)
(* Concurrent $set and $unset changes on one existing record, delivered in *)
(* every order.                                                            *)
(*                                                                         *)
(* Init picks NumChanges changes; the version of a change is its index.    *)
(* One action, Deliver, applies one change whole. After every delivery the *)
(* record must match PlainDoc and HighestWriter for the changes applied so *)
(* far, whatever their order, and the `_ver` tree must be the one that     *)
(* version order gives.                                                    *)
(*                                                                         *)
(* Modes, by the paths and ops of the changes:                             *)
(*   "nested"  one op at depth 1 or 2                                      *)
(*   "deep"    one op at depth 1 to 3                                      *)
(*   "multi"   one or two ops at depth 1 to 3                              *)
(*                                                                         *)
(* Left out: creates, deletes, causal order and the unversioned ops (see   *)
(* CRDTDAG), and changes of three or more ops.                             *)
(***************************************************************************)
EXTENDS CRDTModel

CONSTANTS
    NumChanges,     \* Number of concurrent changes per scenario
    Mode            \* "nested" | "deep" | "multi"

ASSUME /\ Variant \in RecordVariants
       /\ Mode \in {"nested", "deep", "multi"}
       /\ NumChanges \in Nat \ {0}

VARIABLES
    changes,        \* Function [1..NumChanges -> Change]
    applied,        \* Subset of 1..NumChanges applied so far
    rec             \* Current record state

vars == <<changes, applied, rec>>

\* ---------------------------------------------------------------------------
\* Paths and ops per mode ("u" is a key no op names)
\* ---------------------------------------------------------------------------

NestedPaths == {<<"a">>, <<"b">>, <<"u">>}
               \cup {<<"a", k>> : k \in (Keys \cup {"u"})}
DeepPaths   == {<<"a">>, <<"a", "u">>, <<"a", "b">>, <<"a", "b", "u">>}
               \cup {<<"a", "b", k>> : k \in Keys}

CheckPaths ==
    IF Mode = "deep" THEN DeepPaths
    ELSE NestedPaths \cup {<<"a", "x", k>> : k \in {"z", "w", "u"}}

ScalarVals == {ScalarVal(s) : s \in Scalars}

NestedOps ==
    LET rootObjVals ==
            {EmptyObjVal}
            \cup {ObjVal(k :> ScalarVal(s)) : k \in Keys, s \in Scalars}
            \cup {ObjVal((k1 :> ScalarVal("s1")) @@ (k2 :> ScalarVal("s2"))) :
                    k1 \in Keys, k2 \in Keys}
    IN
    {SetOp(<<"a">>, v) : v \in (ScalarVals \cup rootObjVals)}
    \cup {SetOp(<<"a", k>>, v) : k \in Keys, v \in ScalarVals}
    \cup {UnsetOp(<<"a">>)}
    \cup {UnsetOp(<<"a", k>>) : k \in Keys}
    \cup {SetOp(<<"b">>, ScalarVal("s1"))}

DeepOps ==
    {SetOp(<<"a">>, v) : v \in {ScalarVal("s1"), EmptyObjVal,
                                ObjVal("b" :> ObjVal("x" :> ScalarVal("s1"))),
                                ObjVal("b" :> ScalarVal("s1"))}}
    \cup {SetOp(<<"a", "b">>, v) : v \in {ScalarVal("s2"), EmptyObjVal,
                                ObjVal("x" :> ScalarVal("s1")),
                                ObjVal("y" :> ScalarVal("s2"))}}
    \cup {SetOp(<<"a", "b", lk>>, v) : lk \in Keys, v \in ScalarVals}
    \cup {UnsetOp(<<"a">>), UnsetOp(<<"a", "b">>)}
    \cup {UnsetOp(<<"a", "b", lk>>) : lk \in Keys}

\* Two ops of one change share a version. Only here does an op meet a gate equal
\* to its own version, and only here does compaction find something to rewrite.
MultiOps ==
    {SetOp(<<"a">>, ScalarVal("s1")),
     SetOp(<<"a">>, ObjVal("x" :> ScalarVal("s1"))),
     SetOp(<<"a", "x">>, ScalarVal("s2")),
     SetOp(<<"a", "y">>, ScalarVal("s1")),
     SetOp(<<"a", "x", "z">>, ScalarVal("s1")),     \* these two make compaction
     SetOp(<<"a", "x", "w">>, ScalarVal("s2")),     \* rewrite the second level
     UnsetOp(<<"a">>),
     UnsetOp(<<"a", "x">>),
     SetOp(<<"b">>, ScalarVal("s1")),
     SetOp(<<"a">>, ObjVal(DefaultKey :> ScalarVal("s1")))}  \* a user key named "*"

BaseChanges ==
    CASE Mode = "nested" -> {Change(FALSE, <<op>>, TRUE) : op \in NestedOps}
      [] Mode = "deep"   -> {Change(FALSE, <<op>>, TRUE) : op \in DeepOps}
      [] Mode = "multi"  ->
            {Change(FALSE, ops, TRUE) : ops \in {<<o>> : o \in MultiOps} \cup (MultiOps \X MultiOps)}

\* The record as its create left it; every change is newer than the create.
InitialRec ==
    LiveRec(EmptyObjVal, ObjVer(IdField :> StrVer(0)), EmptyMap)

\* ---------------------------------------------------------------------------
\* State machine
\* ---------------------------------------------------------------------------

Init ==
    /\ changes \in [1..NumChanges -> BaseChanges]
    /\ applied = {}
    /\ rec = InitialRec

Deliver(v) ==
    /\ v \in (1..NumChanges) \ applied
    /\ applied' = applied \cup {v}
    /\ rec' = ApplyChange(rec, ChangeAt(changes, v))
    /\ UNCHANGED changes

\* Stutters at the end, so the checker's deadlock check still reports a stuck delivery.
Done ==
    /\ applied = 1..NumChanges
    /\ UNCHANGED vars

Next ==
    \/ \E v \in 1..NumChanges : Deliver(v)
    \/ Done

Spec == Init /\ [][Next]_vars

\* ---------------------------------------------------------------------------
\* Properties
\* ---------------------------------------------------------------------------

TypeOK ==
    /\ changes \in [1..NumChanges -> BaseChanges]
    /\ applied \subseteq 1..NumChanges
    /\ IsRecord(rec) /\ rec.state = "live"

\* The record after the changes of S in version order.
RefRec(chs, S) == ApplySorted(InitialRec, chs, S, NumChanges)

\* The document doesn't depend on the delivery order.
InvUserContentConverges == UserView(rec) = UserView(RefRec(changes, applied))

\* The `_ver` tree doesn't either, down to its compacted form.
InvCanonicalVerConverges == rec.ver = RefRec(changes, applied).ver

InvDocIsVersionOrderReplay == rec.doc = PlainDoc(changes, applied, NumChanges)

InvLookupIsHighestWriter ==
    \A p \in CheckPaths : GetRecordVersion(rec, p) = HighestWriter(changes, applied, p)

InvTracesExact ==
    rec.traces = ExpectedTraces(changes, {HighestWriter(changes, applied, p) : p \in CheckPaths} \ {0})

\* Applying a change again changes nothing.
InvIdempotent ==
    \A v \in applied : ApplyChange(rec, ChangeAt(changes, v)) = rec

\* Compaction keeps the version of every path and the set of versions in `_ver`.
InvCompactionLossless ==
    \A v \in 1..NumChanges :
        LET before == ApplyChangeUncompacted(rec, ChangeAt(changes, v)).ver
            after  == ApplyChange(rec, ChangeAt(changes, v)).ver
        IN /\ CollectVersionIds(before) = CollectVersionIds(after)
           /\ \A p \in CheckPaths : GetVersion(before, p) = GetVersion(after, p)

\* Compaction leaves nothing to rewrite (crdt-spec 7.1): no entry repeats its
\* level's `*`, and no inner node is a lone `*`.
RECURSIVE Reducible(_, _)
Reducible(n, isRoot) ==
    /\ n.kind = "obj"
    /\ \/ \E k \in DOMAIN n.m : Reducible(n.m[k], FALSE)
       \/ /\ DefaultKey \in DOMAIN n.m
          /\ \/ ~isRoot /\ DOMAIN n.m = {DefaultKey}
             \/ \E k \in DOMAIN n.m \ {DefaultKey} :
                    ~(isRoot /\ k = IdField) /\ n.m[k] = n.m[DefaultKey]

InvVerIrreducible == ~Reducible(rec.ver, TRUE)

=============================================================================
