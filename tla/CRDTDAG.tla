------------------------------ MODULE CRDTDAG ------------------------------
(***************************************************************************)
(* One record from its create to its delete, with changes delivered in     *)
(* every causal order.                                                     *)
(*                                                                         *)
(* Init picks NumChanges changes and their parents in the object tree; the *)
(* version of a change is its index. One action, Deliver, applies one      *)
(* change whole, after all its parents (crdt-spec 17). `applied` means     *)
(* delivered and applied: the apply gate, which can park a change, is in   *)
(* CRDTPark.                                                               *)
(*                                                                         *)
(* Modes, by the ops of the changes. The first three start from one root   *)
(* create, the others from an absent record:                               *)
(*   "dag_disjoint"        every op but $incGated, without the races below *)
(*   "dag_races"           $set and $unset racing $inc, $incGated,         *)
(*                         $addToSet and $pull, $addToSet racing $pull,    *)
(*                         and ops that meet a value of another type       *)
(*   "dag_incgated"        $incGated racing itself (crdt-spec 15.6)        *)
(*   "dag_lifecycle"       one op per change: upsert, strict modify or     *)
(*                         delete                                          *)
(*   "dag_lifecycle_wire"  also changes of two ops or none, without a      *)
(*                         trace, and $inc and $addToSet on absent fields  *)
(*                                                                         *)
(* The passing runs assume that a writer stores no strict modify of a      *)
(* record it lacks (StrictModifyHasCreator): LocalWrite refuses one.       *)
(*                                                                         *)
(* Variant adds two values to those of CRDTModel:                          *)
(*   "anyOrder"             a change is delivered before its parents       *)
(*   "rejectedWriteStored"  no such assumption: a writer stores a strict   *)
(*                          modify that its own device rejects             *)
(*                                                                         *)
(* Left out: nested fields (CRDTConvergence), handlers and object stamps   *)
(* (StampDAG has the stamps).                                              *)
(***************************************************************************)
EXTENDS CRDTModel

CONSTANTS
    NumChanges,     \* Total changes in the DAG
    Mode

LifecycleModes == {"dag_lifecycle", "dag_lifecycle_wire"}

ASSUME /\ Variant \in RecordVariants \cup {"anyOrder", "rejectedWriteStored"}
       /\ Mode \in {"dag_disjoint", "dag_races", "dag_incgated"} \cup LifecycleModes
       /\ NumChanges \in Nat \ {0}

VARIABLES
    changes,        \* [1..NumChanges -> Change]
    prevs,          \* [1..NumChanges -> SUBSET 1..NumChanges], DAG edges
    applied,        \* SUBSET 1..NumChanges applied so far
    rec             \* Current record state

vars == <<changes, prevs, applied, rec>>

\* ---------------------------------------------------------------------------
\* Changes per mode
\* ---------------------------------------------------------------------------

RootChange ==
    Change(TRUE, <<SetOp(<<"c">>, NumVal(0)),
                   SetOp(<<"tags">>, SetVal({"t0"})),
                   SetOp(<<"name">>, ScalarVal("s1"))>>, TRUE)

DisjointOps ==
    {IncOp(<<"c">>, 1),
     IncOp(<<"c">>, 2),
     AddToSetOp(<<"tags">>, "t1"),
     AddToSetOp(<<"tags">>, "t2"),
     PullOp(<<"tags">>, "t0"),
     SetOp(<<"name">>, ScalarVal("s2")),
     UnsetOp(<<"name">>),
     DeleteOp}

RaceOps ==
    {SetOp(<<"c">>, NumVal(5)),
     SetOp(<<"c">>, ScalarVal("s1")),       \* $inc and $incGated skip it
     UnsetOp(<<"c">>),
     IncOp(<<"c">>, 1),
     IncGatedOp(<<"c">>, 1),
     SetOp(<<"tags">>, SetVal({"t1"})),
     SetOp(<<"tags">>, ScalarVal("s1")),    \* $addToSet and $pull skip it
     UnsetOp(<<"tags">>),
     AddToSetOp(<<"tags">>, "t1"),
     AddToSetOp(<<"tags">>, "t2"),
     PullOp(<<"tags">>, "t1"),
     DeleteOp}

IncGatedOps ==
    {IncGatedOp(<<"c">>, 1),
     IncGatedOp(<<"c">>, 2)}

LifeModifyOps ==
    {SetOp(<<k>>, ScalarVal(s)) : k \in Keys, s \in Scalars}
    \cup {UnsetOp(<<k>>) : k \in Keys}

\* The SDK never sets upsert on a delete; the wire format allows it.
LifecycleChanges(allowUpsertDelete) ==
    {Change(u, <<op>>, t) : u \in BOOLEAN, op \in LifeModifyOps, t \in BOOLEAN}
    \cup {Change(u, <<DeleteOp>>, t) :
            u \in (IF allowUpsertDelete THEN BOOLEAN ELSE {FALSE}), t \in BOOLEAN}

WireChanges ==
    LET set1 == SetOp(<<"a">>, ScalarVal("s1"))
        set2 == SetOp(<<"a">>, ScalarVal("s2"))
        opLists ==
            {<<>>, <<set1>>, <<UnsetOp(<<"a">>)>>, <<DeleteOp>>,
             <<set1, set2>>, <<set1, DeleteOp>>, <<DeleteOp, set1>>,
             <<IncOp(<<"c">>, 1)>>, <<IncOp(<<"c">>, 2)>>,
             <<AddToSetOp(<<"tags">>, "t1")>>, <<AddToSetOp(<<"tags">>, "t2")>>}
    IN {Change(u, ops, TRUE) : u \in BOOLEAN, ops \in opLists}
       \cup {Change(u, ops, FALSE) : u \in BOOLEAN, ops \in {<<set1>>, <<DeleteOp>>}}

\* The change at version v.
Choices(v) ==
    LET children(ops) == IF v = 1 THEN {RootChange} ELSE {Change(FALSE, <<op>>, TRUE) : op \in ops}
    IN CASE Mode = "dag_disjoint"       -> children(DisjointOps)
         [] Mode = "dag_races"          -> children(RaceOps)
         [] Mode = "dag_incgated"       -> children(IncGatedOps)
         [] Mode = "dag_lifecycle"      -> {c \in LifecycleChanges(TRUE) : c.hasTrace}
         [] Mode = "dag_lifecycle_wire" -> WireChanges

Scenarios ==
    {f \in [1..NumChanges -> UNION {Choices(v) : v \in 1..NumChanges}] :
        \A v \in 1..NumChanges : f[v] \in Choices(v)}

\* ---------------------------------------------------------------------------
\* The DAG. Parents have lower versions, so 1..NumChanges is a causal order.
\* ---------------------------------------------------------------------------

RECURSIVE Ancestors(_, _)
Ancestors(p, v) ==
    p[v] \cup UNION {Ancestors(p, u) : u \in p[v]}

\* Any number of changes may have no parent.
ValidGeneralPrevs ==
    {p \in [1..NumChanges -> SUBSET (1..NumChanges)] :
        \A v \in 1..NumChanges : p[v] \subseteq 1..(v-1)}

\* Change 1 is the only root.
ValidRootedPrevs ==
    {p \in ValidGeneralPrevs : \A v \in 2..NumChanges : p[v] /= {}}

\* Every strict modify has a create among its ancestors. LocalWrite also stores one of
\* a record that was only deleted; it meets a tombstone on every device.
StrictModifyHasCreator(chs, p) ==
    \A v \in 1..NumChanges :
        (~chs[v].upsert /\ ~HasDelete(chs[v].ops)) =>
            \E u \in Ancestors(p, v) : chs[u].upsert /\ ~HasDelete(chs[u].ops)

\* ---------------------------------------------------------------------------
\* State machine
\* ---------------------------------------------------------------------------

Init ==
    /\ changes \in Scenarios
    /\ prevs \in (IF Mode \in LifecycleModes THEN ValidGeneralPrevs ELSE ValidRootedPrevs)
    /\ Variant = "rejectedWriteStored" \/ StrictModifyHasCreator(changes, prevs)
    /\ applied = {}
    /\ rec = AbsentRec

Deliver(v) ==
    /\ v \in (1..NumChanges) \ applied
    /\ Variant = "anyOrder" \/ prevs[v] \subseteq applied
    /\ applied' = applied \cup {v}
    /\ rec' = ApplyChange(rec, ChangeAt(changes, v))
    /\ UNCHANGED <<changes, prevs>>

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
    /\ \A v \in 1..NumChanges : changes[v] \in Choices(v)
    /\ prevs \in [1..NumChanges -> SUBSET (1..NumChanges)]
    /\ applied \subseteq 1..NumChanges
    /\ IsRecord(rec)

\* Every field the changes name, and "u", which none does. A delete names no field.
CheckPaths ==
    ({<<"u">>} \cup UNION {{changes[v].ops[i].path : i \in DOMAIN changes[v].ops} : v \in 1..NumChanges})
        \ {<<>>}

MinOf(S) == CHOOSE x \in S : \A y \in S : x <= y

Deletes == {v \in applied : \E i \in DOMAIN changes[v].ops : changes[v].ops[i].type = "delete"}
Upserts == {v \in applied : changes[v].upsert}

\* The record after the changes of S in version order.
RefRec(chs, S) == ApplySorted(AbsentRec, chs, S, NumChanges)

\* What the user sees doesn't depend on the delivery order.
InvUserContentConverges == UserView(rec) = UserView(RefRec(changes, applied))

\* A delete wins over everything, an upsert creates, a strict change creates nothing.
\* StrictModifyHasCreator keeps the last case out of the passing runs; ConformDAG has it.
InvStateFollowsApplied ==
    rec.state = IF Deletes /= {} THEN "tomb" ELSE IF Upserts /= {} THEN "live" ELSE "absent"

InvDocIsVersionOrderReplay ==
    rec.state = "live" => rec.doc = PlainDoc(changes, applied, NumChanges)

InvLookupIsHighestWriter ==
    rec.state = "live" =>
        \A p \in CheckPaths : GetRecordVersion(rec, p) = HighestWriter(changes, applied, p)

InvLiveMarkerIsOldestUpsert ==
    rec.state = "live" => rec.ver.m[IdField].v = MinOf(Upserts)

\* The first delivered delete writes `*` and `_deletedAt`; `_ver.id` is the older of
\* it and the oldest upsert (crdt-spec 3.4, 3.5). With concurrent deletes any of them
\* may be first, so the tombstone may differ between devices by that choice only.
InvTombstoneShape ==
    rec.state = "tomb" =>
        \E d \in Deletes :
            /\ Ancestors(prevs, d) \cap Deletes = {}
            /\ rec.deletedAt = d
            /\ rec.ver = ObjVer(IdField :> StrVer(MinOf(Upserts \cup {d})) @@ DefaultKey :> StrVer(d))

\* The versions `_ver` must hold, stated from the ops and `_deletedAt`, not by reading `_ver`.
ExpectedVersions ==
    IF rec.state = "tomb" THEN {rec.deletedAt, MinOf(Upserts \cup {rec.deletedAt})}
    ELSE {MinOf(Upserts)} \cup ({HighestWriter(changes, applied, p) : p \in CheckPaths} \ {0})

InvTracesExact ==
    rec.state /= "absent" => rec.traces = ExpectedTraces(changes, ExpectedVersions)

InvIdempotent ==
    \A v \in applied : ApplyChange(rec, ChangeAt(changes, v)) = rec

\* $inc writes no version, so only the replay cursor keeps it from counting twice.
InvIdempotentExceptInc ==
    \A v \in applied :
        (\A i \in DOMAIN changes[v].ops : changes[v].ops[i].type /= "$inc")
            => ApplyChange(rec, ChangeAt(changes, v)) = rec

\* A tombstone stays, and a later delete doesn't rewrite it (crdt-spec 3.4).
PropStickyTombstone ==
    [][rec.state = "tomb" =>
        /\ rec'.state = "tomb" /\ rec'.deletedAt = rec.deletedAt
        /\ rec'.ver.m[DefaultKey] = rec.ver.m[DefaultKey]]_vars

\* The documented races (mode "dag_races"): a $set or $unset older than a concurrent
\* $inc, $addToSet or $pull on its field, anything older than a concurrent $incGated of
\* its field, and concurrent $addToSet and $pull of one element.
HasUnversionedRace ==
    \E a, b \in applied \ {1} :
        LET opA == changes[a].ops[1]
            opB == changes[b].ops[1]
        IN /\ a < b
           /\ a \notin Ancestors(prevs, b)
           /\ opA.path = opB.path
           /\ \/ /\ opA.type \in {"$set", "$unset"}
                 /\ opB.type \in {"$inc", "$addToSet", "$pull"}
              \/ opB.type = "$incGated"
              \/ {opA.type, opB.type} = {"$addToSet", "$pull"} /\ opA.val = opB.val

InvReplayExceptUnversionedRaces == ~HasUnversionedRace => InvDocIsVersionOrderReplay

\* The ops that write a version change nothing when replayed.
InvVersionedOpsIdempotent ==
    ~HasUnversionedRace =>
        \A v \in applied : changes[v].ops[1].type \in {"$set", "$unset", "$incGated"} =>
            ApplyChange(rec, ChangeAt(changes, v)) = rec

=============================================================================
