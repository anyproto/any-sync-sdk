-------------------------- MODULE CRDTConvergence --------------------------
(***************************************************************************)
(* Exhaustive TLC model checker for the record CRDT in internal/crdt.      *)
(*                                                                         *)
(* Architecture:                                                           *)
(*   Init nondeterministically picks a scenario `changes` of `NumChanges`  *)
(*   distinct-version changes (v = 1..NumChanges) from the mode's op       *)
(*   alphabet. Next delivers any not-yet-applied change in arbitrary order.*)
(*                                                                         *)
(*   At every reachable state (for every subset `applied \subseteq 1..N`), *)
(*   we compare `rec` against `RefRec(changes, applied)` — the result of   *)
(*   applying the same subset in canonical sorted version order. Because   *)
(*   equality is an equivalence relation, matching the canonical reference *)
(*   across all delivery orders proves strong eventual consistency across  *)
(*   ALL pairs of delivery orders.                                         *)
(***************************************************************************)
EXTENDS CRDTModel

CONSTANTS
    NumChanges,     \* Number of concurrent changes per scenario (e.g. 3 or 4)
    Mode            \* "nested" | "nested_no_leaf_unset" | "deep" | "deep_set_only" | "lifecycle"

VARIABLES
    changes,        \* Function [1..NumChanges -> Change]
    applied,        \* Subset of 1..NumChanges applied so far
    rec             \* Current record state

vars == <<changes, applied, rec>>

\* ---------------------------------------------------------------------------
\* Path spaces & op alphabets per mode
\* ---------------------------------------------------------------------------

NestedPaths == {<<"a">>, <<"b">>, <<"u">>}
               \cup {<<"a", k>> : k \in (Keys \cup {"u"})}
DeepPaths   == {<<"a">>, <<"a", "u">>, <<"a", "b">>, <<"a", "b", "u">>}
               \cup {<<"a", "b", k>> : k \in Keys}
LifePaths   == {<<k>> : k \in (Keys \cup {"u"})}

CheckPaths ==
    CASE Mode \in {"nested", "nested_no_leaf_unset"} -> NestedPaths
      [] Mode \in {"deep", "deep_set_only"}          -> DeepPaths
      [] Mode = "lifecycle"                          -> LifePaths
      [] OTHER                                       -> LifePaths

\* Small scalar values used as $set payloads.
ScalarVals == {ScalarVal(s) : s \in Scalars}

\* Op constructors
SetOp(path, val) == [type |-> "$set",   path |-> path, val |-> val]
UnsetOp(path)    == [type |-> "$unset", path |-> path, val |-> NoneVal]
DeleteOp         == [type |-> "delete", path |-> <<>>, val |-> NoneVal]

\* Mode "nested": broad + leaf $set (scalar, object, empty object) & $unset
\* at depth 1 and 2 on an already-created live record, focusing on root key "a"
\* with child keys `Keys` plus a sibling root key "b" to test root-level `*`
\* non-invention.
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

\* Mode "deep": focused on depth 1..3 under root key "a", mid key "b", leaf Keys
\* to exhaustively test ancestor expansion and recursive mergeReplace.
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

\* Mode "lifecycle": absent -> upsert/strict/delete/sticky tombstone/_ver.id/_traces.
LifecycleOps ==
    {SetOp(<<k>>, ScalarVal(s)) : k \in Keys, s \in Scalars}
    \cup {UnsetOp(<<k>>) : k \in Keys}
    \cup {DeleteOp}

\* Change templates (version `v` is attached by index 1..NumChanges).
BaseChanges ==
    CASE Mode = "nested" ->
        {[upsert |-> FALSE, ops |-> <<op>>, hasTrace |-> TRUE] : op \in NestedOps}
      [] Mode = "nested_no_leaf_unset" ->
        {[upsert |-> FALSE, ops |-> <<op>>, hasTrace |-> TRUE] :
            op \in {o \in NestedOps : ~(o.type = "$unset" /\ Len(o.path) > 1)}}
      [] Mode = "deep" ->
        {[upsert |-> FALSE, ops |-> <<op>>, hasTrace |-> TRUE] : op \in DeepOps}
      [] Mode = "deep_set_only" ->
        {[upsert |-> FALSE, ops |-> <<op>>, hasTrace |-> TRUE] :
            op \in {o \in DeepOps : o.type = "$set"}}
      [] Mode = "lifecycle" ->
        {[upsert |-> u, ops |-> <<op>>, hasTrace |-> t] :
            u \in {FALSE, TRUE}, op \in LifecycleOps, t \in {FALSE, TRUE}}
      [] OTHER -> {}

ChangeAt(chs, v) ==
    [v |-> v, upsert |-> chs[v].upsert, ops |-> chs[v].ops, hasTrace |-> chs[v].hasTrace]

\* Initial record before the concurrent changes arrive.
InitialRec ==
    IF Mode = "lifecycle" THEN AbsentRec
    ELSE LiveRec(EmptyObjVal, ObjVer(IdField :> StrVer(0)), EmptyMap)

\* ---------------------------------------------------------------------------
\* Canonical reference: apply subset S in sorted version order 1..NumChanges
\* ---------------------------------------------------------------------------

RECURSIVE ApplySorted(_, _, _, _)
ApplySorted(r, chs, idx, S) ==
    IF idx > NumChanges THEN r
    ELSE LET nextR == IF idx \in S THEN ApplyChange(r, ChangeAt(chs, idx)) ELSE r
         IN ApplySorted(nextR, chs, idx + 1, S)

RefRec(chs, S) == ApplySorted(InitialRec, chs, 1, S)

\* ---------------------------------------------------------------------------
\* Projections for separate, pinpointed invariants
\* ---------------------------------------------------------------------------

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

\* 1. Strong Eventual Consistency on user-visible document content & tombstone status.
InvUserContentConverges ==
    UserView(rec) = UserView(RefRec(changes, applied))

\* 2. `_ver` lookup semantics converge for every path (enumerated and unenumerated).
InvVersionLookupConverges ==
    LET ref == RefRec(changes, applied) IN
    \A p \in CheckPaths : GetRecordVersion(rec, p) = GetRecordVersion(ref, p)

\* 3. Structural `_ver` tree converges to identical canonical form.
InvCanonicalVerConverges ==
    LET ref == RefRec(changes, applied) IN
    (rec.state = "absent" /\ ref.state = "absent")
    \/ (rec.state /= "absent" /\ ref.state /= "absent" /\ rec.ver = ref.ver)

\* 4. `_ver.id` creation-version marker converges.
InvCreationMarkerConverges ==
    CreationMarker(rec) = CreationMarker(RefRec(changes, applied))

\* 5. `_traces` map converges (keyed by live versionIds in `_ver`).
InvTracesConverge ==
    TracesView(rec) = TracesView(RefRec(changes, applied))

\* 6. Replaying any already-applied change is a complete no-op (cold-restore safety).
InvIdempotent ==
    \A v \in applied : ApplyChange(rec, ChangeAt(changes, v)) = rec

\* 7. Compaction never alters any path's GetVersion or the set of live versionIds
\*    (preserving gating and `_traces` GC), and is itself idempotent.
InvCompactionLossless ==
    /\ CompactVersions(rec) = rec
    /\ \A v \in 1..NumChanges :
        LET u == ApplyChangeUncompacted(rec, ChangeAt(changes, v))
            c == CompactVersions(u)
        IN /\ (u.state = "absent" /\ c.state = "absent")
              \/ (u.state /= "absent" /\ c.state /= "absent"
                  /\ CollectVersionIds(u.ver) = CollectVersionIds(c.ver)
                  /\ \A p \in CheckPaths : GetVersion(u.ver, p) = GetVersion(c.ver, p))

\* 8. Tombstones are sticky (action property).
PropStickyTombstone ==
    [][rec.state = "tomb" => rec'.state = "tomb"]_vars

=============================================================================
