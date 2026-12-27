----------------------------- MODULE CRDTModel -----------------------------
(***************************************************************************)
(* The record CRDT of internal/crdt (apply.go, versions.go, traces.go,     *)
(* modifier.go) as pure operators: ApplyChange(rec, ch) is the record      *)
(* after one change. CRDTConvergence and CRDTDAG deliver changes in every  *)
(* order and check the result against PlainDoc and HighestWriter below.    *)
(*                                                                         *)
(* A record is absent, live or a tombstone. It has a document of nested    *)
(* values, the `_ver` tree (`*` is the version of every key not listed),   *)
(* the creation marker `_ver.id`, and `_traces`.                           *)
(*                                                                         *)
(* VersionIds are the numbers 1..N; 0 is the empty version.                *)
(*                                                                         *)
(* Left out: declared set fields (OrderedSetCheck4 has them), handlers and *)
(* schema checks, local and injected writes (their versions come from      *)
(* other domains, crdt-spec 9.2), sibling writes. An undeclared array is a *)
(* set of elements, because Go keeps those in delivery order.              *)
(*                                                                         *)
(* Variant puts back one bug or mistake:                                   *)
(*   "maxLeafGate"            a broad write is gated by the newest version *)
(*                            below it, with no merge per leaf             *)
(*   "splitForgetsDefault"    splitting a covered `_ver` entry drops the   *)
(*                            version that covered it                      *)
(*   "collapseWithoutStar"    a level of equal versions collapses although *)
(*                            it has no `*`                                *)
(*   "compactsTopOnly"        compaction stops below the first level of   *)
(*                            `_ver`                                       *)
(*   "unsetSkipsMissing"      $unset of an absent path creates no parents  *)
(*   "deleteOverwritesMarker" a delete sets `_ver.id` to its own version   *)
(*   "upsertRevives"          an upsert recreates a deleted record         *)
(*   "tracesNotCollected"     `_traces` keeps versions that left `_ver`    *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Keys,           \* Finite set of user field names, e.g. {"a", "b"}
    Scalars,        \* Finite set of scalar values, e.g. {"s1", "s2"}
    Variant         \* "correct", or one of the mistakes above

RecordVariants ==
    {"correct", "maxLeafGate", "splitForgetsDefault", "collapseWithoutStar", "compactsTopOnly",
     "unsetSkipsMissing", "deleteOverwritesMarker", "upsertRevives", "tracesNotCollected"}

DefaultKey == "*"
IdField    == "id"

\* ---------------------------------------------------------------------------
\* Value constructors
\* ---------------------------------------------------------------------------

EmptyMap == [k \in {} |-> {}]

NoneVal      == [kind |-> "none"]
ScalarVal(s) == [kind |-> "scalar", s |-> s]
ObjVal(m)    == [kind |-> "obj",    m |-> m]
NumVal(n)    == [kind |-> "num",    n |-> n]
SetVal(S)    == [kind |-> "set",    set |-> S]

EmptyObjVal  == ObjVal(EmptyMap)

\* Map helper: return map m with key k mapped to v (adding or overwriting k).
MapPut(m, k, v) ==
    [x \in (DOMAIN m \cup {k}) |-> IF x = k THEN v ELSE m[x]]

\* Map helper: return map m without key k.
MapDel(m, k) ==
    [x \in (DOMAIN m \ {k}) |-> m[x]]

\* ---------------------------------------------------------------------------
\* _ver node constructors
\* ---------------------------------------------------------------------------

StrVer(v)   == [kind |-> "str", v |-> v]
ObjVer(m)   == [kind |-> "obj", m |-> m]
EmptyObjVer == ObjVer(EmptyMap)

\* ---------------------------------------------------------------------------
\* Record constructors
\* ---------------------------------------------------------------------------

AbsentRec == [state |-> "absent"]

LiveRec(doc, ver, traces) ==
    [state |-> "live", doc |-> doc, ver |-> ver, traces |-> traces]

TombRec(deletedAt, ver, traces) ==
    [state |-> "tomb", deletedAt |-> deletedAt, ver |-> ver, traces |-> traces]

\* ---------------------------------------------------------------------------
\* Version tree lookup: versions.go (maxVersion, getVersion, gateVersion)
\* ---------------------------------------------------------------------------

MaxSet(S) ==
    IF S = {} THEN 0
    ELSE CHOOSE x \in S : \A y \in S : x >= y

RECURSIVE MaxVersion(_)
MaxVersion(node) ==
    IF node.kind = "str" THEN node.v
    ELSE IF node.kind = "obj" THEN
        MaxSet({MaxVersion(node.m[k]) : k \in DOMAIN node.m})
    ELSE 0

RECURSIVE GetVersion(_, _)
GetVersion(node, path) ==
    IF path = <<>> THEN MaxVersion(node)
    ELSE IF node.kind = "str" THEN node.v
    ELSE IF node.kind = "obj" THEN
        LET key == Head(path) IN
        IF key \in DOMAIN node.m THEN
            GetVersion(node.m[key], Tail(path))
        ELSE IF DefaultKey \in DOMAIN node.m THEN
            node.m[DefaultKey].v
        ELSE 0
    ELSE 0

GetRecordVersion(rec, path) ==
    IF rec.state = "absent" THEN 0
    ELSE GetVersion(rec.ver, path)

\* Returns [hasSubtree |-> BOOLEAN, gate |-> Nat, subtree |-> VerNode]
RECURSIVE GateVersionNode(_, _)
GateVersionNode(node, path) ==
    IF path = <<>> THEN
        IF node.kind = "str" THEN
            [hasSubtree |-> FALSE, gate |-> node.v, subtree |-> EmptyObjVer]
        ELSE IF node.kind = "obj" THEN
            [hasSubtree |-> TRUE, gate |-> 0, subtree |-> node]
        ELSE
            [hasSubtree |-> FALSE, gate |-> 0, subtree |-> EmptyObjVer]
    ELSE IF node.kind = "str" THEN
        [hasSubtree |-> FALSE, gate |-> node.v, subtree |-> EmptyObjVer]
    ELSE IF node.kind = "obj" THEN
        LET key == Head(path) IN
        IF key \in DOMAIN node.m THEN
            GateVersionNode(node.m[key], Tail(path))
        ELSE IF DefaultKey \in DOMAIN node.m THEN
            [hasSubtree |-> FALSE, gate |-> node.m[DefaultKey].v, subtree |-> EmptyObjVer]
        ELSE
            [hasSubtree |-> FALSE, gate |-> 0, subtree |-> EmptyObjVer]
    ELSE
        [hasSubtree |-> FALSE, gate |-> 0, subtree |-> EmptyObjVer]

GateVersion(rec, path) ==
    IF rec.state = "absent" THEN
        [hasSubtree |-> FALSE, gate |-> 0, subtree |-> EmptyObjVer]
    ELSE IF Variant = "maxLeafGate" THEN
        [hasSubtree |-> FALSE, gate |-> GetVersion(rec.ver, path), subtree |-> EmptyObjVer]
    ELSE
        GateVersionNode(rec.ver, path)

\* ---------------------------------------------------------------------------
\* Version tree mutation: versions.go (setVersion, setVersionNodeAt)
\* ---------------------------------------------------------------------------

\* Expand/create intermediate child under object `node` for `key`,
\* preserving inherited `*` default when missing or collapsed.
DescendVerChild(node, key) ==
    IF Variant = "splitForgetsDefault" /\ ~(key \in DOMAIN node.m /\ node.m[key].kind = "obj") THEN
        EmptyObjVer
    ELSE IF key \in DOMAIN node.m THEN
        LET child == node.m[key] IN
        IF child.kind = "str" THEN
            ObjVer(DefaultKey :> child)
        ELSE IF child.kind = "obj" THEN
            child
        ELSE
            EmptyObjVer
    ELSE
        IF DefaultKey \in DOMAIN node.m /\ node.m[DefaultKey].kind = "str" THEN
            ObjVer(DefaultKey :> node.m[DefaultKey])
        ELSE
            EmptyObjVer

RECURSIVE SetVersionNodeAt(_, _, _)
SetVersionNodeAt(verNode, path, targetNode) ==
    IF path = <<>> THEN verNode
    ELSE
        LET key  == Head(path)
            rest == Tail(path)
        IN IF rest = <<>> THEN
            ObjVer(MapPut(verNode.m, key, targetNode))
        ELSE
            LET child   == DescendVerChild(verNode, key)
                updated == SetVersionNodeAt(child, rest, targetNode)
            IN ObjVer(MapPut(verNode.m, key, updated))

SetVersion(verNode, path, v) ==
    SetVersionNodeAt(verNode, path, StrVer(v))

\* ---------------------------------------------------------------------------
\* Version tree compaction: versions.go (IsCollapsible, compactSubtree)
\* ---------------------------------------------------------------------------

IsCollapsible(node) ==
    /\ node.kind = "obj"
    /\ DefaultKey \in DOMAIN node.m \/ Variant = "collapseWithoutStar"
    /\ \A k \in DOMAIN node.m :
        node.m[k].kind = "str" /\ node.m[k].v = MaxVersion(node)

RECURSIVE CompactSubtree(_, _)
CompactSubtree(node, isRoot) ==
    IF node.kind /= "obj" THEN node
    ELSE
        LET
            \* Pass 1: compact object children and collapse collapsible ones.
            afterChildren ==
                [k \in DOMAIN node.m |->
                    IF node.m[k].kind = "obj" THEN
                        LET c == IF Variant = "compactsTopOnly" /\ ~isRoot THEN node.m[k]
                                 ELSE CompactSubtree(node.m[k], FALSE)
                        IN
                        IF IsCollapsible(c) THEN StrVer(MaxVersion(c)) ELSE c
                    ELSE
                        node.m[k]
                ]
            hasDef == DefaultKey \in DOMAIN afterChildren
                      /\ afterChildren[DefaultKey].kind = "str"
            defVer == IF hasDef THEN afterChildren[DefaultKey].v ELSE 0
            \* Pass 2: drop explicit string entries equal to local `*`
            \* (except root `_ver.id` and `*` itself).
            keptKeys ==
                IF ~hasDef THEN DOMAIN afterChildren
                ELSE {k \in DOMAIN afterChildren :
                    \/ k = DefaultKey
                    \/ (isRoot /\ k = IdField)
                    \/ ~(afterChildren[k].kind = "str" /\ afterChildren[k].v = defVer)
                }
        IN ObjVer([k \in keptKeys |-> afterChildren[k]])

CompactVersions(rec) ==
    IF rec.state /= "live" THEN rec
    ELSE [rec EXCEPT !.ver = CompactSubtree(rec.ver, TRUE)]

\* ---------------------------------------------------------------------------
\* Nested document helpers: apply.go (Get, setNested, unsetNested)
\* ---------------------------------------------------------------------------

RECURSIVE GetNested(_, _)
GetNested(val, path) ==
    IF path = <<>> THEN val
    ELSE IF val.kind /= "obj" THEN NoneVal
    ELSE
        LET key == Head(path) IN
        IF key \in DOMAIN val.m THEN GetNested(val.m[key], Tail(path))
        ELSE NoneVal

RECURSIVE SetNested(_, _, _)
SetNested(doc, path, value) ==
    IF path = <<>> THEN doc
    ELSE
        LET key  == Head(path)
            rest == Tail(path)
            base == IF doc.kind = "obj" THEN doc ELSE EmptyObjVal
        IN IF rest = <<>> THEN
            ObjVal(MapPut(base.m, key, value))
        ELSE
            LET next == IF key \in DOMAIN base.m /\ base.m[key].kind = "obj"
                        THEN base.m[key]
                        ELSE EmptyObjVal
            IN ObjVal(MapPut(base.m, key, SetNested(next, rest, value)))

RECURSIVE UnsetNested(_, _)
UnsetNested(doc, path) ==
    IF path = <<>> THEN doc
    ELSE IF Variant = "unsetSkipsMissing" /\ GetNested(doc, path).kind = "none" THEN doc
    ELSE
        LET key  == Head(path)
            rest == Tail(path)
            base == IF doc.kind = "obj" THEN doc ELSE EmptyObjVal
        IN IF rest = <<>> THEN
            ObjVal(MapDel(base.m, key))
        ELSE
            LET next == IF key \in DOMAIN base.m /\ base.m[key].kind = "obj"
                        THEN base.m[key]
                        ELSE EmptyObjVal
            IN ObjVal(MapPut(base.m, key, UnsetNested(next, rest)))

\* ---------------------------------------------------------------------------
\* Broad write merge: apply.go (mergeReplace)
\* ---------------------------------------------------------------------------

\* Returns [val |-> Val, ver |-> VerNode, changed |-> BOOLEAN]
RECURSIVE MergeReplace(_, _, _, _)
MergeReplace(oldVal, verNode, newVal, v) ==
    IF DefaultKey \in DOMAIN verNode.m
       /\ verNode.m[DefaultKey].kind = "str"
       /\ verNode.m[DefaultKey].v >= v
    THEN
        [val |-> oldVal, ver |-> verNode, changed |-> FALSE]
    ELSE
        LET
            newIsObj == newVal.kind = "obj"
            explicitKeys == DOMAIN verNode.m \ {DefaultKey}
            \* For each explicit key in verNode, compute its merged contribution:
            \* [hasVal, val, survives, verEntry]
            perExisting ==
                [k \in explicitKeys |->
                    LET entry    == verNode.m[k]
                        incoming == IF newIsObj /\ k \in DOMAIN newVal.m
                                    THEN newVal.m[k]
                                    ELSE NoneVal
                        oldChild == IF oldVal.kind = "obj" /\ k \in DOMAIN oldVal.m
                                    THEN oldVal.m[k]
                                    ELSE NoneVal
                    IN IF entry.kind = "str" THEN
                        IF entry.v >= v THEN
                            [hasVal   |-> oldChild.kind /= "none",
                             val      |-> oldChild,
                             survives |-> TRUE,
                             verEntry |-> entry]
                        ELSE
                            [hasVal   |-> incoming.kind /= "none",
                             val      |-> incoming,
                             survives |-> FALSE,
                             verEntry |-> StrVer(v)]
                    ELSE \* entry.kind = "obj"
                        LET sub == MergeReplace(oldChild, entry, incoming, v)
                            subSurvives == ~(sub.ver.kind = "str" /\ sub.ver.v = v)
                        IN [hasVal   |-> sub.val.kind /= "none",
                            val      |-> sub.val,
                            survives |-> subSurvives,
                            verEntry |-> sub.ver]
                ]
            freshIncomingKeys ==
                IF newIsObj THEN DOMAIN newVal.m \ explicitKeys ELSE {}
            survivingKeys ==
                {k \in explicitKeys : perExisting[k].survives}
            outValKeys ==
                {k \in explicitKeys : perExisting[k].hasVal} \cup freshIncomingKeys
            outVal ==
                ObjVal([k \in outValKeys |->
                    IF k \in explicitKeys THEN perExisting[k].val
                    ELSE newVal.m[k]
                ])
            outVer ==
                ObjVer([k \in (survivingKeys \cup {DefaultKey}) |->
                    IF k = DefaultKey THEN StrVer(v)
                    ELSE perExisting[k].verEntry
                ])
        IN IF survivingKeys = {} THEN
            IF newVal.kind = "none" THEN
                [val |-> NoneVal, ver |-> StrVer(v), changed |-> TRUE]
            ELSE IF newIsObj THEN
                [val |-> outVal,  ver |-> StrVer(v), changed |-> TRUE]
            ELSE
                [val |-> newVal,  ver |-> StrVer(v), changed |-> TRUE]
        ELSE
            [val |-> outVal, ver |-> outVer, changed |-> TRUE]

\* ---------------------------------------------------------------------------
\* Individual ops: apply.go (gatedSet, gatedUnset, applyAddToSet, applyPull,
\*                           applyInc, applyIncGated)
\* ---------------------------------------------------------------------------

GatedSet(rec, v, path, value) ==
    LET g == GateVersion(rec, path) IN
    IF ~g.hasSubtree THEN
        IF g.gate >= v THEN rec
        ELSE [rec EXCEPT
                !.doc = SetNested(rec.doc, path, value),
                !.ver = SetVersion(rec.ver, path, v)]
    ELSE
        LET mr == MergeReplace(GetNested(rec.doc, path), g.subtree, value, v) IN
        IF ~mr.changed THEN rec
        ELSE
            LET newDoc == IF mr.val.kind = "none"
                          THEN UnsetNested(rec.doc, path)
                          ELSE SetNested(rec.doc, path, mr.val)
                newVer == SetVersionNodeAt(rec.ver, path, mr.ver)
            IN [rec EXCEPT !.doc = newDoc, !.ver = newVer]

GatedUnset(rec, v, path) ==
    LET g == GateVersion(rec, path) IN
    IF ~g.hasSubtree THEN
        IF g.gate >= v THEN rec
        ELSE [rec EXCEPT
                !.doc = UnsetNested(rec.doc, path),
                !.ver = SetVersion(rec.ver, path, v)]
    ELSE
        LET mr == MergeReplace(GetNested(rec.doc, path), g.subtree, NoneVal, v) IN
        IF ~mr.changed THEN rec
        ELSE
            LET newDoc == IF mr.val.kind = "none"
                          THEN UnsetNested(rec.doc, path)
                          ELSE SetNested(rec.doc, path, mr.val)
                newVer == SetVersionNodeAt(rec.ver, path, mr.ver)
            IN [rec EXCEPT !.doc = newDoc, !.ver = newVer]

ApplyAddToSet(rec, v, path, elem) ==
    IF GetRecordVersion(rec, path) >= v THEN rec
    ELSE
        LET existing == GetNested(rec.doc, path) IN
        IF existing.kind = "none" THEN
            [rec EXCEPT !.doc = SetNested(rec.doc, path, SetVal({elem.s}))]
        ELSE IF existing.kind = "set" THEN
            [rec EXCEPT !.doc = SetNested(rec.doc, path, SetVal(existing.set \cup {elem.s}))]
        ELSE rec

ApplyPull(rec, v, path, elem) ==
    IF GetRecordVersion(rec, path) >= v THEN rec
    ELSE
        LET existing == GetNested(rec.doc, path) IN
        IF existing.kind = "set" THEN
            [rec EXCEPT !.doc = SetNested(rec.doc, path, SetVal(existing.set \ {elem.s}))]
        ELSE rec

ApplyInc(rec, v, path, delta) ==
    IF GetRecordVersion(rec, path) >= v THEN rec
    ELSE
        LET existing == GetNested(rec.doc, path) IN
        IF existing.kind = "none" THEN
            [rec EXCEPT !.doc = SetNested(rec.doc, path, NumVal(delta.n))]
        ELSE IF existing.kind = "num" THEN
            [rec EXCEPT !.doc = SetNested(rec.doc, path, NumVal(existing.n + delta.n))]
        ELSE rec

ApplyIncGated(rec, v, path, delta) ==
    IF GetRecordVersion(rec, path) >= v THEN rec
    ELSE
        LET existing == GetNested(rec.doc, path) IN
        IF existing.kind = "none" THEN
            [rec EXCEPT
                !.doc = SetNested(rec.doc, path, NumVal(delta.n)),
                !.ver = SetVersion(rec.ver, path, v)]
        ELSE IF existing.kind = "num" THEN
            [rec EXCEPT
                !.doc = SetNested(rec.doc, path, NumVal(existing.n + delta.n)),
                !.ver = SetVersion(rec.ver, path, v)]
        ELSE rec

ApplySingleOp(rec, v, op) ==
    CASE op.type = "$set"      -> GatedSet(rec, v, op.path, op.val)
      [] op.type = "$unset"    -> GatedUnset(rec, v, op.path)
      [] op.type = "$addToSet" -> ApplyAddToSet(rec, v, op.path, op.val)
      [] op.type = "$pull"     -> ApplyPull(rec, v, op.path, op.val)
      [] op.type = "$inc"      -> ApplyInc(rec, v, op.path, op.val)
      [] op.type = "$incGated" -> ApplyIncGated(rec, v, op.path, op.val)
      [] OTHER                 -> rec

RECURSIVE ApplyOps(_, _, _)
ApplyOps(rec, v, ops) ==
    IF ops = <<>> THEN rec
    ELSE ApplyOps(ApplySingleOp(rec, v, Head(ops)), v, Tail(ops))

\* ---------------------------------------------------------------------------
\* Creation marker & _traces GC: apply.go, traces.go, modifier.go
\* ---------------------------------------------------------------------------

LowerCreationMarker(ver, v) ==
    IF ~(IdField \in DOMAIN ver.m) \/ v < ver.m[IdField].v THEN
        [changed |-> TRUE, ver |-> ObjVer(MapPut(ver.m, IdField, StrVer(v)))]
    ELSE
        [changed |-> FALSE, ver |-> ver]

RECURSIVE CollectVersionIds(_)
CollectVersionIds(node) ==
    IF node.kind = "str" THEN
        IF node.v = 0 THEN {} ELSE {node.v}
    ELSE IF node.kind = "obj" THEN
        UNION {CollectVersionIds(node.m[k]) : k \in DOMAIN node.m}
    ELSE {}

UpdateTraces(rec, v, hasTrace) ==
    IF rec.state = "absent" THEN rec
    ELSE
        LET inUse == CollectVersionIds(rec.ver)
            \* Step 1 & 2: stamp or clear entry for `v` if `v` landed in `_ver`.
            afterStamp ==
                IF v \in inUse THEN
                    IF hasTrace THEN MapPut(rec.traces, v, v)
                    ELSE MapDel(rec.traces, v)
                ELSE rec.traces
            \* Step 3: GC entries whose versionId is no longer in `_ver`.
            gcKeys == IF Variant = "tracesNotCollected" THEN DOMAIN afterStamp
                      ELSE DOMAIN afterStamp \cap inUse
            gcTraces == [k \in gcKeys |-> afterStamp[k]]
        IN [rec EXCEPT !.traces = gcTraces]

\* ---------------------------------------------------------------------------
\* Full record change apply: modifier.go (recordModifier.Modify)
\* ---------------------------------------------------------------------------

HasDelete(ops) ==
    \E i \in 1..Len(ops) : ops[i].type = "delete"

\* `_ver.id` of a new tombstone: the older of the record's creation and the delete.
TombstoneMarker(rec, v) ==
    IF rec.state = "live" /\ IdField \in DOMAIN rec.ver.m /\ rec.ver.m[IdField].v < v
       /\ Variant /= "deleteOverwritesMarker"
    THEN rec.ver.m[IdField].v
    ELSE v

\* ch = [v |-> Nat, upsert |-> BOOLEAN, ops |-> Seq(Op), hasTrace |-> BOOLEAN]
ApplyChangeUncompacted(rec, ch) ==
    LET v == ch.v IN
    IF HasDelete(ch.ops) THEN
        IF rec.state = "tomb" THEN
            LET lc == LowerCreationMarker(rec.ver, v) IN
            IF ch.upsert /\ lc.changed THEN
                UpdateTraces([rec EXCEPT !.ver = lc.ver], v, ch.hasTrace)
            ELSE rec
        ELSE
            LET marker == TombstoneMarker(rec, v)
                tombVer == ObjVer((IdField :> StrVer(marker)) @@ (DefaultKey :> StrVer(v)))
                baseTraces == IF rec.state = "live" THEN rec.traces ELSE EmptyMap
                tomb == TombRec(v, tombVer, baseTraces)
            IN UpdateTraces(tomb, v, ch.hasTrace)
    ELSE IF rec.state = "absent" \/ (Variant = "upsertRevives" /\ rec.state = "tomb" /\ ch.upsert) THEN
        IF ~ch.upsert THEN rec
        ELSE
            LET created == LiveRec(EmptyObjVal, ObjVer(IdField :> StrVer(v)), EmptyMap)
                afterOps == ApplyOps(created, v, ch.ops)
            IN UpdateTraces(afterOps, v, ch.hasTrace)
    ELSE IF rec.state = "tomb" THEN
        LET lc == LowerCreationMarker(rec.ver, v) IN
        IF ch.upsert /\ lc.changed THEN
            UpdateTraces([rec EXCEPT !.ver = lc.ver], v, ch.hasTrace)
        ELSE rec
    ELSE \* rec.state = "live"
        LET ver0 == IF ch.upsert THEN LowerCreationMarker(rec.ver, v).ver ELSE rec.ver
            rec0 == [rec EXCEPT !.ver = ver0]
            afterOps == ApplyOps(rec0, v, ch.ops)
        IN UpdateTraces(afterOps, v, ch.hasTrace)

ApplyChange(rec, ch) ==
    CompactVersions(ApplyChangeUncompacted(rec, ch))

\* ---------------------------------------------------------------------------
\* Shared by the delivery models: ops, scenarios, projections
\* ---------------------------------------------------------------------------

SetOp(path, val)    == [type |-> "$set",      path |-> path, val |-> val]
UnsetOp(path)       == [type |-> "$unset",    path |-> path, val |-> NoneVal]
IncOp(path, d)      == [type |-> "$inc",      path |-> path, val |-> NumVal(d)]
IncGatedOp(path, d) == [type |-> "$incGated", path |-> path, val |-> NumVal(d)]
AddToSetOp(path, e) == [type |-> "$addToSet", path |-> path, val |-> ScalarVal(e)]
PullOp(path, e)     == [type |-> "$pull",     path |-> path, val |-> ScalarVal(e)]
DeleteOp            == [type |-> "delete",    path |-> <<>>, val |-> NoneVal]

Change(upsert, ops, hasTrace) == [upsert |-> upsert, ops |-> ops, hasTrace |-> hasTrace]

\* A scenario `chs` is a sequence of changes; the index is the version.
ChangeAt(chs, v) ==
    [v |-> v, upsert |-> chs[v].upsert, ops |-> chs[v].ops, hasTrace |-> chs[v].hasTrace]

\* `start` after the changes of S with versions up to n, in version order.
RECURSIVE ApplySorted(_, _, _, _)
ApplySorted(start, chs, S, n) ==
    IF n = 0 THEN start
    ELSE LET before == ApplySorted(start, chs, S, n - 1) IN
         IF n \in S THEN ApplyChange(before, ChangeAt(chs, n)) ELSE before

UserView(r) ==
    IF r.state = "live" THEN [state |-> "live", doc |-> r.doc] ELSE [state |-> r.state]

IsRecord(r) ==
    /\ r.state \in {"absent", "live", "tomb"}
    /\ r.state = "live" => r.doc.kind = "obj"
    /\ r.state /= "absent" => r.ver.kind = "obj" /\ DOMAIN r.traces \subseteq Nat

\* ---------------------------------------------------------------------------
\* The expected result, from the ops alone: no gates, no merges
\* ---------------------------------------------------------------------------

RECURSIVE PlainPut(_, _, _)
PlainPut(doc, path, val) ==
    LET m   == IF doc.kind = "obj" THEN doc.m ELSE EmptyMap
        k   == Head(path)
        old == IF k \in DOMAIN m THEN m[k] ELSE NoneVal
        new == IF Len(path) = 1 THEN val ELSE PlainPut(old, Tail(path), val)
    IN ObjVal(IF new.kind = "none" THEN MapDel(m, k) ELSE MapPut(m, k, new))

PlainOp(doc, op) ==
    LET old  == GetNested(doc, op.path)
        num  == IF old.kind = "num" THEN old.n ELSE 0
        tags == IF old.kind = "set" THEN old.set ELSE {}
    IN CASE op.type \in {"$set", "$unset"} -> PlainPut(doc, op.path, op.val)
         [] op.type \in {"$inc", "$incGated"} /\ old.kind \in {"none", "num"} ->
                PlainPut(doc, op.path, NumVal(num + op.val.n))
         [] op.type = "$addToSet" /\ old.kind \in {"none", "set"} ->
                PlainPut(doc, op.path, SetVal(tags \cup {op.val.s}))
         [] op.type = "$pull" /\ old.kind = "set" ->
                PlainPut(doc, op.path, SetVal(tags \ {op.val.s}))
         [] OTHER -> doc    \* an op skips a value of another type

\* The ops of one change run last to first: they share a version, so the first
\* one to write a path keeps it.
RECURSIVE PlainOps(_, _)
PlainOps(doc, ops) ==
    IF ops = <<>> THEN doc ELSE PlainOp(PlainOps(doc, Tail(ops)), Head(ops))

\* The document: plain edits in version order, for a scenario without a delete.
RECURSIVE PlainDoc(_, _, _)
PlainDoc(chs, S, n) ==
    IF n = 0 THEN EmptyObjVal
    ELSE LET before == PlainDoc(chs, S, n - 1) IN
         IF n \in S THEN PlainOps(before, chs[n].ops) ELSE before

IsPrefix(p, q) == Len(p) <= Len(q) /\ SubSeq(q, 1, Len(p)) = p

\* The version of path p: the newest change in S with a $set or $unset at p,
\* above it or below it.
HighestWriter(chs, S, p) ==
    MaxSet({v \in S : \E i \in DOMAIN chs[v].ops :
                LET op == chs[v].ops[i] IN
                op.type \in {"$set", "$unset"} /\ (IsPrefix(op.path, p) \/ IsPrefix(p, op.path))})

\* `_traces`, given the versions that `_ver` must hold: the traced ones (crdt-spec 3.6).
ExpectedTraces(chs, versions) == [v \in {u \in versions : chs[u].hasTrace} |-> v]

=============================================================================
