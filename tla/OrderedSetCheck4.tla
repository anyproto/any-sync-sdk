-------------------------- MODULE OrderedSetCheck4 --------------------------
(***************************************************************************)
(* One declared array field on one live record: an LWW element set         *)
(* (internal/crdt/sets.go, applySetReplace and applySetElemOp). Four       *)
(* concurrent changes with versions 1..4 are applied in every order.       *)
(*                                                                         *)
(* Grain: a state is one history, a menu change per version. Applying a    *)
(* change with all its ops is one atomic step, computed in the invariants. *)
(*                                                                         *)
(* Left out: tombstones, _traces, compaction and _ver.id (CRDTModel has    *)
(* them, without per-element versions); rejected elements, non-array       *)
(* values and a record repeated in one change. Element identity stands for *)
(* elemHash and canonEqual. The array is always sorted; the code skips the *)
(* sort where the order already holds. NestedSetCheck covers writes to the *)
(* object above the array.                                                 *)
(*                                                                         *)
(* Variant injects one known mistake:                                      *)
(*   "gateCurrent"      OrderedSetCheck4 only: an op is gated on what its  *)
(*                      own change already did                             *)
(*   "setDropsNewer"    $set/$unset drops newer element versions           *)
(*   "elemGateBaseOnly" $addToSet/$pull ignores the element's own version  *)
(*   "childGateCurrent" NestedSetCheck only: a write to the parent gates   *)
(*                      the array on what its own change already did       *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets

CONSTANT Variant

ASSUME Variant \in {"correct", "gateCurrent", "setDropsNewer", "elemGateBaseOnly", "childGateCurrent"}

Elements == {"a", "b", "c"}

SeqElems(seq) == {seq[i] : i \in 1..Len(seq)}

FilterSeq(seq, keep) == SelectSeq(seq, LAMBDA x : x \in keep)

MapPut(m, k, v) ==
    [x \in (DOMAIN m \cup {k}) |-> IF x = k THEN v ELSE m[x]]

\* The array and its _ver entry: base is the "." version (or the plain string), em the element versions.
NoElemVers == [x \in {} |-> 0]
InitState == [present |-> FALSE, arr |-> <<>>, verKind |-> "str", base |-> 0, em |-> NoElemVers]

ElemVer(st, e) ==
    IF st.verKind = "set" /\ e \in DOMAIN st.em THEN st.em[e]
    ELSE st.base

RECURSIVE InsertByVer(_, _, _)
InsertByVer(x, sortedSeq, vMap) ==
    IF sortedSeq = <<>> THEN <<x>>
    ELSE LET h == Head(sortedSeq) IN
         IF vMap[x] < vMap[h] THEN <<x>> \o sortedSeq
         ELSE <<h>> \o InsertByVer(x, Tail(sortedSeq), vMap)

RECURSIVE StableSortByVer(_, _)
StableSortByVer(seq, vMap) ==
    IF seq = <<>> THEN <<>>
    ELSE LET init == SubSeq(seq, 1, Len(seq) - 1)
             last == seq[Len(seq)]
         IN InsertByVer(last, StableSortByVer(init, vMap), vMap)

\* One op of the change at version v. Every op is gated on stEntry, the state before the change,
\* so a later op of the same change still applies over an earlier one.
\* $set/$unset keeps the elements with a version above v.
ApplySingleOp(st, stEntry, v, op) ==
    CASE op.kind \in {"set", "unset"} ->
        IF stEntry.base >= v THEN st
        ELSE
            LET isUnset  == (op.kind = "unset")
                survKeys == IF st.verKind = "set" /\ Variant /= "setDropsNewer"
                            THEN {e \in DOMAIN st.em : st.em[e] > v}
                            ELSE {}
                rawIn    == IF isUnset THEN <<>> ELSE op.seq
            IN IF survKeys = {} THEN
                   [present |-> ~isUnset, arr |-> rawIn, verKind |-> "str", base |-> v, em |-> NoElemVers]
               ELSE
                   LET fromIn    == FilterSeq(rawIn, Elements \ survKeys)
                       keptSurv  == FilterSeq(st.arr, survKeys)
                       combined  == fromIn \o keptSurv
                       mergedEm  == [e \in survKeys |-> st.em[e]]
                       vMap      == [e \in SeqElems(combined) |-> IF e \in survKeys THEN mergedEm[e] ELSE v]
                       sortedArr == StableSortByVer(combined, vMap)
                   IN [present |-> TRUE, arr |-> sortedArr, verKind |-> "set", base |-> v, em |-> mergedEm]
      [] op.kind \in {"add", "pull"} ->
        LET e == op.elem IN
        IF stEntry.base >= v \/ (ElemVer(stEntry, e) >= v /\ Variant /= "elemGateBaseOnly") THEN st
        ELSE
            LET withoutE == FilterSeq(st.arr, Elements \ {e})
                rawArr   == IF op.kind = "add" THEN withoutE \o <<e>> ELSE withoutE
            IN IF st.base = v /\ st.verKind = "str" THEN
                   [present |-> TRUE, arr |-> rawArr, verKind |-> "str", base |-> v, em |-> NoElemVers]
               ELSE
                   LET nextEm  == IF st.base = v THEN st.em ELSE MapPut(st.em, e, v)
                       vMap    == [x \in SeqElems(rawArr) |-> IF x \in DOMAIN nextEm THEN nextEm[x] ELSE st.base]
                       nextArr == StableSortByVer(rawArr, vMap)
                   IN [present |-> TRUE, arr |-> nextArr, verKind |-> "set", base |-> st.base, em |-> nextEm]

RECURSIVE ApplyOps(_, _, _, _, _)
ApplyOps(st, stEntry, v, ops, idx) ==
    IF idx > Len(ops) THEN st
    ELSE LET gate == IF Variant = "gateCurrent" THEN st ELSE stEntry
         IN ApplyOps(ApplySingleOp(st, gate, v, ops[idx]), stEntry, v, ops, idx + 1)

ApplyChange(st, ch) == ApplyOps(st, st, ch.v, ch.ops, 1)

ChangeMenu(v) ==
    { [v |-> v, ops |-> <<[kind |-> "unset"]>>],
      [v |-> v, ops |-> <<[kind |-> "set", seq |-> <<>>]>>],
      [v |-> v, ops |-> <<[kind |-> "set", seq |-> <<"a", "b">>]>>],
      [v |-> v, ops |-> <<[kind |-> "set", seq |-> <<"b", "a">>]>>],
      [v |-> v, ops |-> <<[kind |-> "set", seq |-> <<"b", "a", "b">>]>>],
      [v |-> v, ops |-> <<[kind |-> "set", seq |-> <<"c", "b", "a">>]>>],
      [v |-> v, ops |-> <<[kind |-> "add", elem |-> "a"]>>],
      [v |-> v, ops |-> <<[kind |-> "add", elem |-> "b"]>>],
      [v |-> v, ops |-> <<[kind |-> "pull", elem |-> "a"]>>],
      [v |-> v, ops |-> <<[kind |-> "pull", elem |-> "b"]>>],
      [v |-> v, ops |-> <<[kind |-> "add", elem |-> "c"], [kind |-> "add", elem |-> "a"]>>],
      [v |-> v, ops |-> <<[kind |-> "pull", elem |-> "a"], [kind |-> "add", elem |-> "a"]>>],
      [v |-> v, ops |-> <<[kind |-> "add", elem |-> "a"], [kind |-> "pull", elem |-> "a"]>>],
      [v |-> v, ops |-> <<[kind |-> "set", seq |-> <<"b", "a">>], [kind |-> "add", elem |-> "b"]>>],
      [v |-> v, ops |-> <<[kind |-> "set", seq |-> <<"b", "a">>], [kind |-> "pull", elem |-> "b"]>>],
      [v |-> v, ops |-> <<[kind |-> "add", elem |-> "c"], [kind |-> "set", seq |-> <<"b", "a">>]>>],
      [v |-> v, ops |-> <<[kind |-> "set", seq |-> <<"a">>], [kind |-> "set", seq |-> <<"b", "c">>]>>],
      [v |-> v, ops |-> <<[kind |-> "unset"], [kind |-> "add", elem |-> "a"]>>] }

Perms4 == { p \in [1..4 -> 1..4] : {p[1], p[2], p[3], p[4]} = 1..4 }

RunOrder4(chs, perm) ==
    LET s1 == ApplyChange(InitState, chs[perm[1]])
        s2 == ApplyChange(s1, chs[perm[2]])
        s3 == ApplyChange(s2, chs[perm[3]])
        s4 == ApplyChange(s3, chs[perm[4]])
    IN s4

VARIABLES c1, c2, c3, c4   \* the change at each version

Init ==
    /\ c1 \in ChangeMenu(1)
    /\ c2 \in ChangeMenu(2)
    /\ c3 \in ChangeMenu(3)
    /\ c4 \in ChangeMenu(4)

Next == UNCHANGED <<c1, c2, c3, c4>>

TypeOK ==
    /\ c1 \in ChangeMenu(1)
    /\ c2 \in ChangeMenu(2)
    /\ c3 \in ChangeMenu(3)
    /\ c4 \in ChangeMenu(4)

InvAllPermutationsConverge4 ==
    LET chs == <<c1, c2, c3, c4>>
        ref == RunOrder4(chs, <<1,2,3,4>>)
    IN \A p \in Perms4 : RunOrder4(chs, p) = ref

InvReplayIdempotent4 ==
    LET ref == RunOrder4(<<c1, c2, c3, c4>>, <<1,2,3,4>>)
    IN \A ch \in {c1, c2, c3, c4} : ApplyChange(ref, ch) = ref

-----------------------------------------------------------------------------
\* The promised array (docs/crdt-spec.md 5.3, 5.4, 15.4), stated without ApplyChange.

\* The ops of the changes in H, ordered by version, then by index in the change.
OpsOf(H) == UNION {{[v |-> ch.v, i |-> i, op |-> ch.ops[i]] : i \in 1..Len(ch.ops)} : ch \in H}
Pos(o) == 10 * o.v + o.i
Latest(O) == CHOOSE o \in O : \A p \in O : Pos(p) <= Pos(o)

\* Element ops O over seq: the last op on an element decides; added elements follow in op order.
Over(seq, O) ==
    LET touched == {o.op.elem : o \in O}
        last    == {Latest({o \in O : o.op.elem = e}) : e \in touched}
        adds    == {o \in last : o.op.kind = "add"}
        Rank(o) == Cardinality({p \in adds : Pos(p) <= Pos(o)})
    IN FilterSeq(seq, Elements \ touched)
       \o [i \in 1..Cardinality(adds) |-> (CHOOSE o \in adds : Rank(o) = i).op.elem]

\* The last whole-field op is the base. Element ops after it in its own change edit its array and
\* leave no version; element ops of higher versions follow the base array and keep their versions.
Reference(H) ==
    LET all   == OpsOf(H)
        whole == {o \in all : o.op.kind \in {"set", "unset"}}
        base  == Latest(whole \cup {[v |-> 0, i |-> 0, op |-> [kind |-> "unset"]]})
        seq   == IF base.op.kind = "set" THEN base.op.seq ELSE <<>>
        own   == {o \in all \ whole : o.v = base.v /\ o.i > base.i}
        above == {o \in all \ whole : o.v > base.v}
    IN [present |-> base.op.kind = "set" \/ own \cup above /= {},
        arr |-> Over(Over(seq, own), above),
        verKind |-> IF above = {} THEN "str" ELSE "set",
        base |-> base.v,
        em |-> [e \in {o.op.elem : o \in above} |-> Latest({o \in above : o.op.elem = e}).v]]

\* With InvAllPermutationsConverge4: every delivery order ends in the promised array and versions.
InvMatchesReference ==
    RunOrder4(<<c1, c2, c3, c4>>, <<1,2,3,4>>) = Reference({c1, c2, c3, c4})
=============================================================================
