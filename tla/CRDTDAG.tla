------------------------------ MODULE CRDTDAG ------------------------------
(***************************************************************************)
(* Causal-DAG delivery model for internal/crdt.                            *)
(*                                                                         *)
(* Models any-sync's prevIds invariant (crdt-spec.md §17): a receiver      *)
(* delivers change `v` only after every causal ancestor in `prevs[v]` has  *)
(* been applied. Every non-root change descends from a creating root, so   *)
(* strict modify-before-create is impossible.                              *)
(*                                                                         *)
(* Modes:                                                                  *)
(*   - "dag_commutative": $inc on counter field "c", $addToSet + $set on   *)
(*     set field "tags", $set/$unset on LWW field "name", and delete.      *)
(*   - "dag_incgated":    includes $incGated on "c" (expected to violate   *)
(*     InvUserContentConverges, reproducing crdt-spec.md §15.6).           *)
(***************************************************************************)
EXTENDS CRDTModel

CONSTANTS
    NumChanges,     \* Total changes including root create (v = 1)
    Mode            \* "dag_disjoint" | "dag_mixed_set" | "dag_incgated"

VARIABLES
    changes,        \* [1..NumChanges -> Change template]
    prevs,          \* [1..NumChanges -> SUBSET 1..NumChanges], DAG edges
    applied,        \* SUBSET 1..NumChanges applied so far
    rec             \* Current record state

vars == <<changes, prevs, applied, rec>>

\* ---------------------------------------------------------------------------
\* Operations
\* ---------------------------------------------------------------------------

SetOp(path, val)   == [type |-> "$set",      path |-> path, val |-> val]
UnsetOp(path)      == [type |-> "$unset",    path |-> path, val |-> NoneVal]
IncOp(path, d)     == [type |-> "$inc",      path |-> path, val |-> NumVal(d)]
IncGatedOp(path,d) == [type |-> "$incGated", path |-> path, val |-> NumVal(d)]
AddToSetOp(path,e) == [type |-> "$addToSet", path |-> path, val |-> ScalarVal(e)]
DeleteOp           == [type |-> "delete",    path |-> <<>>, val |-> NoneVal]

RootChange ==
    [upsert |-> TRUE,
     ops    |-> <<SetOp(<<"c">>, NumVal(0)),
                  SetOp(<<"tags">>, SetVal({})),
                  SetOp(<<"name">>, ScalarVal("s1"))>>,
     hasTrace |-> TRUE]

DisjointOps ==
    {IncOp(<<"c">>, 1),
     IncOp(<<"c">>, 2),
     AddToSetOp(<<"tags">>, "t1"),
     AddToSetOp(<<"tags">>, "t2"),
     SetOp(<<"name">>, ScalarVal("s2")),
     UnsetOp(<<"name">>),
     DeleteOp}

MixedSetOps ==
    DisjointOps \cup {SetOp(<<"tags">>, SetVal({"t1"}))}

IncGatedOps ==
    {IncGatedOp(<<"c">>, 1),
     IncGatedOp(<<"c">>, 2)}

ChildBaseChanges ==
    CASE Mode = "dag_disjoint" ->
        {[upsert |-> FALSE, ops |-> <<op>>, hasTrace |-> TRUE] : op \in DisjointOps}
      [] Mode = "dag_mixed_set" ->
        {[upsert |-> FALSE, ops |-> <<op>>, hasTrace |-> TRUE] : op \in MixedSetOps}
      [] Mode = "dag_incgated" ->
        {[upsert |-> FALSE, ops |-> <<op>>, hasTrace |-> TRUE] : op \in IncGatedOps}
      [] OTHER -> {}

ChangeAt(chs, v) ==
    [v |-> v, upsert |-> chs[v].upsert, ops |-> chs[v].ops, hasTrace |-> chs[v].hasTrace]

\* Valid DAGs: root 1 has no parents; every v >= 2 depends at least on 1
\* (directly or transitively via some non-empty subset of 1..(v-1)).
ValidPrevs ==
    {p \in [1..NumChanges -> SUBSET (1..NumChanges)] :
        /\ p[1] = {}
        /\ \A v \in 2..NumChanges : p[v] /= {} /\ p[v] \subseteq 1..(v-1)}

\* ---------------------------------------------------------------------------
\* Canonical topological order: 1..NumChanges is always valid because
\* prevs[v] \subseteq 1..(v-1).
\* ---------------------------------------------------------------------------

RECURSIVE ApplySorted(_, _, _, _)
ApplySorted(r, chs, idx, S) ==
    IF idx > NumChanges THEN r
    ELSE LET nextR == IF idx \in S THEN ApplyChange(r, ChangeAt(chs, idx)) ELSE r
         IN ApplySorted(nextR, chs, idx + 1, S)

RefRec(chs, S) == ApplySorted(AbsentRec, chs, 1, S)

UserView(r) ==
    CASE r.state = "absent" -> [state |-> "absent"]
      [] r.state = "tomb"   -> [state |-> "tomb"]
      [] r.state = "live"   -> [state |-> "live", doc |-> r.doc]

\* ---------------------------------------------------------------------------
\* State machine
\* ---------------------------------------------------------------------------

Init ==
    /\ changes \in {f \in [1..NumChanges -> ({RootChange} \cup ChildBaseChanges)] :
                        /\ f[1] = RootChange
                        /\ \A v \in 2..NumChanges : f[v] \in ChildBaseChanges}
    /\ prevs \in ValidPrevs
    /\ applied = {}
    /\ rec = AbsentRec

\* Causal delivery: v can be delivered only after all its DAG parents.
Deliver(v) ==
    /\ v \in (1..NumChanges) \ applied
    /\ prevs[v] \subseteq applied
    /\ applied' = applied \cup {v}
    /\ rec' = ApplyChange(rec, ChangeAt(changes, v))
    /\ UNCHANGED <<changes, prevs>>

Done ==
    /\ applied = 1..NumChanges
    /\ UNCHANGED vars

Next ==
    \/ \E v \in 1..NumChanges : Deliver(v)
    \/ Done

Spec == Init /\ [][Next]_vars

\* ---------------------------------------------------------------------------
\* Invariants
\* ---------------------------------------------------------------------------

InvUserContentConverges ==
    UserView(rec) = UserView(RefRec(changes, applied))

InvIdempotent ==
    \A v \in applied : ApplyChange(rec, ChangeAt(changes, v)) = rec

=============================================================================
