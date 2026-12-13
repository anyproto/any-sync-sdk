------------------------------ MODULE CRDTDAG ------------------------------
(***************************************************************************)
(* Causal-DAG delivery model for internal/crdt.                            *)
(*                                                                         *)
(* Models any-sync's PreviousIds invariant (crdt-spec.md §17): a receiver  *)
(* delivers change `v` only after every causal ancestor in `prevs[v]` has  *)
(* been applied.                                                           *)
(*                                                                         *)
(* Modes:                                                                  *)
(*   - "dag_disjoint":       root create + concurrent $inc (counter "c"),  *)
(*                           $addToSet ("tags", modeled as unordered set   *)
(*                           membership — Go appends in delivery order),   *)
(*                           $set/$unset ("name"), and delete.             *)
(*   - "dag_mixed_set":      adds $set on "tags" racing $addToSet.         *)
(*   - "dag_incgated":       $incGated on "c" (crdt-spec.md §15.6).        *)
(*   - "dag_lifecycle":      absent record -> upsert, strict modify        *)
(*                           (strictly requiring an upsert ancestor),      *)
(*                           and SDK-style delete (upsert = FALSE).        *)
(*   - "dag_lifecycle_wire": same, also allowing wire-level upsert=TRUE    *)
(*                           on delete.                                    *)
(***************************************************************************)
EXTENDS CRDTModel

CONSTANTS
    NumChanges,     \* Total changes in the DAG
    Mode            \* "dag_disjoint" | "dag_mixed_set" | "dag_incgated"
                    \* | "dag_lifecycle" | "dag_lifecycle_wire"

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

LifeModifyOps ==
    {SetOp(<<k>>, ScalarVal(s)) : k \in Keys, s \in Scalars}
    \cup {UnsetOp(<<k>>) : k \in Keys}

LifecycleChanges(allowUpsertDelete) ==
    {[upsert |-> u, ops |-> <<op>>, hasTrace |-> t] :
        u \in {FALSE, TRUE}, op \in LifeModifyOps, t \in {FALSE, TRUE}}
    \cup {[upsert |-> u, ops |-> <<DeleteOp>>, hasTrace |-> t] :
        u \in (IF allowUpsertDelete THEN {FALSE, TRUE} ELSE {FALSE}),
        t \in {FALSE, TRUE}}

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

IsLifecycleMode == Mode \in {"dag_lifecycle", "dag_lifecycle_wire"}

\* Transitive ancestors of node `v` in DAG `p` (where p[u] \subseteq 1..(u-1)).
RECURSIVE Ancestors(_, _)
Ancestors(p, v) ==
    p[v] \cup UNION {Ancestors(p, u) : u \in p[v]}

\* Rooted DAGs (v=1 is the creating root; every v >= 2 depends on 1).
ValidRootedPrevs ==
    {p \in [1..NumChanges -> SUBSET (1..NumChanges)] :
        /\ p[1] = {}
        /\ \A v \in 2..NumChanges : p[v] /= {} /\ p[v] \subseteq 1..(v-1)}

\* General DAGs (multiple concurrent creates/deletes can start at tree root).
ValidGeneralPrevs ==
    {p \in [1..NumChanges -> SUBSET (1..NumChanges)] :
        \A v \in 1..NumChanges : p[v] \subseteq 1..(v-1)}

\* any-sync causal rule: a strict modify (upsert=FALSE, non-delete) must have
\* an upsert creator in its causal ancestry.
StrictModifyHasCreator(chs, p) ==
    \A v \in 1..NumChanges :
        (~chs[v].upsert /\ ~HasDelete(chs[v].ops)) =>
            \E u \in Ancestors(p, v) : chs[u].upsert /\ ~HasDelete(chs[u].ops)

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

CreationMarker(r) ==
    IF r.state = "absent" THEN 0
    ELSE IF IdField \in DOMAIN r.ver.m THEN r.ver.m[IdField].v
    ELSE 0

TracesView(r) ==
    IF r.state = "absent" THEN EmptyMap ELSE r.traces

CheckPaths == {<<k>> : k \in (Keys \cup {"u"})}

\* ---------------------------------------------------------------------------
\* State machine
\* ---------------------------------------------------------------------------

Init ==
    /\ IF IsLifecycleMode THEN
           /\ changes \in [1..NumChanges -> LifecycleChanges(Mode = "dag_lifecycle_wire")]
           /\ prevs \in ValidGeneralPrevs
           /\ StrictModifyHasCreator(changes, prevs)
       ELSE
           /\ changes \in {f \in [1..NumChanges -> ({RootChange} \cup ChildBaseChanges)] :
                               /\ f[1] = RootChange
                               /\ \A v \in 2..NumChanges : f[v] \in ChildBaseChanges}
           /\ prevs \in ValidRootedPrevs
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
\* Invariants & Safety Properties
\* ---------------------------------------------------------------------------

InvUserContentConverges ==
    UserView(rec) = UserView(RefRec(changes, applied))

InvVersionLookupConverges ==
    LET ref == RefRec(changes, applied) IN
    \A p \in CheckPaths : GetRecordVersion(rec, p) = GetRecordVersion(ref, p)

InvCreationMarkerConverges ==
    CreationMarker(rec) = CreationMarker(RefRec(changes, applied))

InvTracesConverge ==
    TracesView(rec) = TracesView(RefRec(changes, applied))

\* Accepted two-delete exceptions (documented, not fixed):
\*   1. When two concurrent deletes race, the first delivered delete wins
\*      `_ver.*`, `_deletedAt`, and `_traces`.
\*   2. Final `_ver.id = min(all upsert versions, first delivered delete)`, so
\*      `_ver.id` depends on order only when two concurrent deletes race and
\*      the lower one is a non-upsert delete below every upsert version.
HasConcurrentDeletes ==
    \E d1, d2 \in applied :
        /\ d1 < d2
        /\ HasDelete(changes[d1].ops)
        /\ HasDelete(changes[d2].ops)
        /\ ~(d1 \in Ancestors(prevs, d2))

HasUnboundedConcurrentDeletes ==
    \E d1, d2 \in applied :
        /\ d1 < d2
        /\ HasDelete(changes[d1].ops)
        /\ HasDelete(changes[d2].ops)
        /\ ~(d1 \in Ancestors(prevs, d2))
        /\ ~changes[d1].upsert
        /\ \A u \in applied : changes[u].upsert => d1 < u

InvVersionLookupConvergesExceptConcurrentDeletes ==
    ~HasConcurrentDeletes => InvVersionLookupConverges

InvTracesConvergeExceptConcurrentDeletes ==
    ~HasConcurrentDeletes => InvTracesConverge

InvCreationMarkerConvergesExceptConcurrentDeletes ==
    ~HasUnboundedConcurrentDeletes => InvCreationMarkerConverges

InvIdempotent ==
    \A v \in applied : ApplyChange(rec, ChangeAt(changes, v)) = rec

InvCompactionLossless ==
    /\ CompactVersions(rec) = rec
    /\ \A v \in 1..NumChanges :
        LET u == ApplyChangeUncompacted(rec, ChangeAt(changes, v))
            c == CompactVersions(u)
        IN /\ (u.state = "absent" /\ c.state = "absent")
              \/ (u.state /= "absent" /\ c.state /= "absent"
                  /\ CollectVersionIds(u.ver) = CollectVersionIds(c.ver)
                  /\ \A p \in CheckPaths : GetVersion(u.ver, p) = GetVersion(c.ver, p))

PropStickyTombstone ==
    [][rec.state = "tomb" => rec'.state = "tomb"]_vars

=============================================================================
