-------------------------- MODULE OrderedSetCheck4 --------------------------
EXTENDS Integers, Sequences, FiniteSets, TLC

Elements == {"a", "b", "c"}

RECURSIVE Dedup(_, _)
Dedup(seq, seen) ==
    IF seq = <<>> THEN <<>>
    ELSE LET h == Head(seq) IN
         IF h \in seen THEN Dedup(Tail(seq), seen)
         ELSE <<h>> \o Dedup(Tail(seq), seen \cup {h})

SeqElems(seq) == {seq[i] : i \in 1..Len(seq)}

RECURSIVE FilterSeq(_, _)
FilterSeq(seq, keep) ==
    IF seq = <<>> THEN <<>>
    ELSE LET h == Head(seq) IN
         IF h \in keep THEN <<h>> \o FilterSeq(Tail(seq), keep)
         ELSE FilterSeq(Tail(seq), keep)

MapPut(m, k, v) ==
    [x \in (DOMAIN m \cup {k}) |-> IF x = k THEN v ELSE m[x]]

InitState == [present |-> FALSE, arr |-> <<>>, verKind |-> "str", base |-> 0, em |-> [x \in {} |-> 0]]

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

\* Single op step inside a change at version `v`, given `stEntry` (state before this change started):
\* Notice:
\*   - Whole-field $set/$unset is gated if `stEntry.base >= v`; inside the same change, a later $set/$unset
\*     replaces any earlier intra-change ops at `< v` or `== v`, keeping only `survKeys` with `em[e] > v`.
\*   - Element $addToSet/$pull is gated if `stEntry.base >= v` OR `ElemVer(stEntry, e) >= v`;
\*     inside the same change, if an earlier op in this change was $set/$unset (so `st.base = v`),
\*     a subsequent $addToSet/$pull in the SAME change still applies.
ApplySingleOp(st, stEntry, v, op) ==
    CASE op.kind \in {"set", "unset"} ->
        IF stEntry.base >= v THEN st
        ELSE
            LET isUnset  == (op.kind = "unset")
                survKeys == IF st.verKind = "set"
                            THEN {e \in DOMAIN st.em : st.em[e] > v}
                            ELSE {}
            IN IF survKeys = {} THEN
                   IF isUnset THEN [present |-> FALSE, arr |-> <<>>, verKind |-> "str", base |-> v, em |-> [x \in {} |-> 0]]
                   ELSE [present |-> TRUE, arr |-> op.seq, verKind |-> "str", base |-> v, em |-> [x \in {} |-> 0]]
               ELSE
                   LET rawIn     == IF isUnset THEN <<>> ELSE op.seq
                       fromIn    == FilterSeq(rawIn, Elements \ survKeys)
                       keptSurv  == FilterSeq(st.arr, survKeys)
                       combined  == fromIn \o keptSurv
                       mergedEm  == [e \in survKeys |-> st.em[e]]
                       vMap      == [e \in SeqElems(combined) |-> IF e \in survKeys THEN mergedEm[e] ELSE v]
                       sortedArr == StableSortByVer(combined, vMap)
                   IN [present |-> TRUE, arr |-> sortedArr, verKind |-> "set", base |-> v, em |-> mergedEm]
      [] op.kind \in {"add", "pull"} ->
        LET e == op.elem IN
        IF stEntry.base >= v \/ ElemVer(stEntry, e) >= v THEN st
        ELSE
            LET baseEm   == IF st.verKind = "set" THEN st.em ELSE [x \in {} |-> 0]
                withoutE == FilterSeq(st.arr, Elements \ {e})
                rawArr   == IF op.kind = "add" THEN withoutE \o <<e>> ELSE withoutE
            IN IF st.base = v /\ st.verKind = "str" THEN
                   [present |-> TRUE, arr |-> rawArr, verKind |-> "str", base |-> v, em |-> [x \in {} |-> 0]]
               ELSE
                   LET nextEm  == IF st.base = v THEN baseEm ELSE MapPut(baseEm, e, v)
                       vMap    == [x \in SeqElems(rawArr) |-> IF x \in DOMAIN nextEm THEN nextEm[x] ELSE st.base]
                       nextArr == StableSortByVer(rawArr, vMap)
                   IN [present |-> TRUE, arr |-> nextArr, verKind |-> "set", base |-> st.base, em |-> nextEm]

RECURSIVE ApplyOps(_, _, _, _, _)
ApplyOps(st, stEntry, v, ops, idx) ==
    IF idx > Len(ops) THEN st
    ELSE ApplyOps(ApplySingleOp(st, stEntry, v, ops[idx]), stEntry, v, ops, idx + 1)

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
      [v |-> v, ops |-> <<[kind |-> "add", elem |-> "b"], [kind |-> "add", elem |-> "a"]>>],
      [v |-> v, ops |-> <<[kind |-> "pull", elem |-> "a"], [kind |-> "add", elem |-> "a"]>>],
      [v |-> v, ops |-> <<[kind |-> "add", elem |-> "a"], [kind |-> "pull", elem |-> "a"]>>],
      [v |-> v, ops |-> <<[kind |-> "set", seq |-> <<"b", "a">>], [kind |-> "add", elem |-> "c"]>>],
      [v |-> v, ops |-> <<[kind |-> "set", seq |-> <<"b", "a">>], [kind |-> "pull", elem |-> "b"]>>],
      [v |-> v, ops |-> <<[kind |-> "add", elem |-> "c"], [kind |-> "set", seq |-> <<"b", "a">>]>>] }

Perms4 == { p \in [1..4 -> 1..4] : {p[1], p[2], p[3], p[4]} = 1..4 }

RunOrder4(chs, perm) ==
    LET s1 == ApplyChange(InitState, chs[perm[1]])
        s2 == ApplyChange(s1, chs[perm[2]])
        s3 == ApplyChange(s2, chs[perm[3]])
        s4 == ApplyChange(s3, chs[perm[4]])
    IN s4

VARIABLES c1, c2, c3, c4

Init ==
    /\ c1 \in ChangeMenu(1)
    /\ c2 \in ChangeMenu(2)
    /\ c3 \in ChangeMenu(3)
    /\ c4 \in ChangeMenu(4)

Next == UNCHANGED <<c1, c2, c3, c4>>

InvAllPermutationsConverge4 ==
    LET chs == <<c1, c2, c3, c4>>
        ref == RunOrder4(chs, <<1,2,3,4>>)
    IN \A p \in Perms4 : RunOrder4(chs, p) = ref

InvReplayIdempotent4 ==
    LET chs == <<c1, c2, c3, c4>>
        ref == RunOrder4(chs, <<1,2,3,4>>)
    IN /\ ApplyChange(ref, c1) = ref
       /\ ApplyChange(ref, c2) = ref
       /\ ApplyChange(ref, c3) = ref
       /\ ApplyChange(ref, c4) = ref

IsPureSet(ch) == Len(ch.ops) = 1 /\ ch.ops[1].kind = "set"

\* A history whose winning change is a pure $set returns its $set array
\* byte-for-byte unchanged (repeats included); combined with InvAllPermutationsConverge4,
\* any $set with no newer element op above it preserves its array unchanged.
InvSetWithNoNewerElemOpUnchanged ==
    LET chs == <<c1, c2, c3, c4>>
        ref == RunOrder4(chs, <<1,2,3,4>>)
    IN IsPureSet(c4) => (ref.arr = c4.ops[1].seq /\ ref.verKind = "str")
=============================================================================
