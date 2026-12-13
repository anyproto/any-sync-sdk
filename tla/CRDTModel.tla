----------------------------- MODULE CRDTModel -----------------------------
(***************************************************************************)
(* Pure functional TLA+ specification of the record CRDT in                *)
(* internal/crdt (apply.go, versions.go, traces.go, controller.go).        *)
(*                                                                         *)
(* Models:                                                                 *)
(*   - Nested JSON-like values: absent, scalar, object (including {}),     *)
(*     number ($inc / $incGated), and unordered set ($addToSet / $pull;    *)
(*     Go appends elements in delivery order, so SetVal models membership  *)
(*     only, not stored array order).                                      *)
(*   - Hierarchical `_ver` tree with `*` default key, ancestor expansion,  *)
(*     per-leaf `mergeReplace`, and lossless bottom-up `compactVersions`.  *)
(*   - Record lifecycle: absent, live, sticky tombstone, upsert vs strict, *)
(*     `_ver.id` min-rule creation marker, and `_traces` stamping + GC.    *)
(*                                                                         *)
(* VersionIds are modeled as natural numbers 1..N (0 = "" sentinel),       *)
(* matching any-sync's peer-local total order within one object tree.      *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Keys,           \* Finite set of user field names, e.g. {"a", "b"}
    Scalars         \* Finite set of scalar values, e.g. {"s1", "s2"}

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
    ELSE
        GateVersionNode(rec.ver, path)

\* ---------------------------------------------------------------------------
\* Version tree mutation: versions.go (setVersion, setVersionNodeAt)
\* ---------------------------------------------------------------------------

\* Expand/create intermediate child under object `node` for `key`,
\* preserving inherited `*` default when missing or collapsed.
DescendVerChild(node, key) ==
    IF key \in DOMAIN node.m THEN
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
    /\ DefaultKey \in DOMAIN node.m
    /\ node.m[DefaultKey].kind = "str"
    /\ \A k \in DOMAIN node.m :
        node.m[k].kind = "str" /\ node.m[k].v = node.m[DefaultKey].v

RECURSIVE CompactSubtree(_, _)
CompactSubtree(node, isRoot) ==
    IF node.kind /= "obj" THEN node
    ELSE
        LET
            \* Pass 1: compact object children and collapse collapsible ones.
            afterChildren ==
                [k \in DOMAIN node.m |->
                    IF node.m[k].kind = "obj" THEN
                        LET c == CompactSubtree(node.m[k], FALSE) IN
                        IF IsCollapsible(c) THEN c.m[DefaultKey] ELSE c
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
                IF newIsObj THEN DOMAIN newVal.m \ DOMAIN verNode.m ELSE {}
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
\* Creation marker & _traces GC: apply.go, traces.go, controller.go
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
            gcKeys == DOMAIN afterStamp \cap inUse
            gcTraces == [k \in gcKeys |-> afterStamp[k]]
        IN [rec EXCEPT !.traces = gcTraces]

\* ---------------------------------------------------------------------------
\* Full record change apply: controller.go (recordModifier.Modify)
\* ---------------------------------------------------------------------------

HasDelete(ops) ==
    \E i \in 1..Len(ops) : ops[i].type = "delete"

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
            LET preservedId ==
                    IF rec.state = "live" /\ IdField \in DOMAIN rec.ver.m /\ rec.ver.m[IdField].v < v
                    THEN rec.ver.m[IdField].v
                    ELSE v
                tombVer == ObjVer((IdField :> StrVer(preservedId)) @@ (DefaultKey :> StrVer(v)))
                baseTraces == IF rec.state = "live" THEN rec.traces ELSE EmptyMap
                tomb == TombRec(v, tombVer, baseTraces)
            IN UpdateTraces(tomb, v, ch.hasTrace)
    ELSE IF rec.state = "absent" THEN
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

=============================================================================
