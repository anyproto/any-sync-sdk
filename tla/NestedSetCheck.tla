--------------------------- MODULE NestedSetCheck ---------------------------
(***************************************************************************)
(* A declared array inside an object: meta.tags next to the scalar         *)
(* meta.note. Adds to OrderedSetCheck4 the $set and $unset of meta itself  *)
(* (mergeReplace over a set _ver node), as on an object field of a         *)
(* dataset. An objects row ({ownerId}.{propId}) takes only the $unset.     *)
(*                                                                         *)
(* Grain, omissions and Variant as in OrderedSetCheck4. One nesting level. *)
(***************************************************************************)
EXTENDS OrderedSetCheck4

\* own: the version meta's children inherit (_ver.meta, or its "*").
\* tags.base and noteV hold the inherited version when the child has no entry of its own.
NInitState == [meta |-> FALSE, own |-> 0, tags |-> InitState, note |-> "", noteV |-> 0]

\* What a write to meta does to the array: $set meta.tags where the payload has tags, else $unset.
OnTags(op) ==
    CASE op.kind = "setMeta" /\ op.hasTags -> [kind |-> "set", seq |-> op.seq]
      [] op.kind \in {"setMeta", "unsetMeta"} -> [kind |-> "unset"]
      [] OTHER -> op

\* The array child is gated on its version before the change, like every op on the array;
\* the scalar child on its current one.
WriteMeta(st, stEntry, v, op) ==
    IF st.own >= v THEN st
    ELSE
        LET gate  == IF Variant = "childGateCurrent" /\ st.tags.verKind = "str" THEN st.tags ELSE stEntry.tags
            tags  == ApplySingleOp(st.tags, gate, v, OnTags(op))
            noteWins == st.noteV >= v
            tagsWin  == tags.verKind = "set" \/ gate.base >= v
        IN [meta |-> op.kind = "setMeta" \/ noteWins \/ tagsWin, own |-> v, tags |-> tags,
            note |-> IF noteWins THEN st.note ELSE IF op.kind = "setMeta" THEN op.note ELSE "",
            noteV |-> IF noteWins THEN st.noteV ELSE v]

NApplyOp(st, stEntry, v, op) ==
    CASE op.kind \in {"setMeta", "unsetMeta"} -> WriteMeta(st, stEntry, v, op)
      [] op.kind = "note" ->
           IF st.noteV >= v THEN st ELSE [st EXCEPT !.meta = TRUE, !.note = op.val, !.noteV = v]
      [] OTHER ->
           \* An $unset that passes its gate leaves meta as {} even with no array to remove.
           LET tags   == ApplySingleOp(st.tags, stEntry.tags, v, op)
               landed == tags /= st.tags \/ (op.kind = "unset" /\ stEntry.tags.base < v)
           IN IF landed THEN [st EXCEPT !.meta = TRUE, !.tags = tags] ELSE st

RECURSIVE NApplyOps(_, _, _, _)
NApplyOps(st, stEntry, v, ops) ==
    IF ops = <<>> THEN st ELSE NApplyOps(NApplyOp(st, stEntry, v, Head(ops)), stEntry, v, Tail(ops))

NApplyChange(st, ch) == NApplyOps(st, st, ch.v, ch.ops)

\* At most one write to meta or note per change: of two, the code keeps the first and
\* NReference the last.
NMenu(v) == {[v |-> v, ops |-> ops] : ops \in {
    <<[kind |-> "unsetMeta"]>>,
    <<[kind |-> "setMeta", hasTags |-> FALSE, note |-> "m"]>>,
    <<[kind |-> "setMeta", hasTags |-> TRUE, seq |-> <<"b", "a", "b">>, note |-> ""]>>,
    <<[kind |-> "note", val |-> "n"]>>,
    <<[kind |-> "unset"]>>,
    <<[kind |-> "set", seq |-> <<"b", "a">>]>>,
    <<[kind |-> "add", elem |-> "a"]>>,
    <<[kind |-> "add", elem |-> "c"]>>,
    <<[kind |-> "pull", elem |-> "a"]>>,
    <<[kind |-> "set", seq |-> <<"b", "a">>], [kind |-> "setMeta", hasTags |-> FALSE, note |-> ""]>>,
    <<[kind |-> "add", elem |-> "c"], [kind |-> "unsetMeta"]>>,
    <<[kind |-> "unsetMeta"], [kind |-> "add", elem |-> "a"]>>,
    <<[kind |-> "unsetMeta"], [kind |-> "unset"]>>,
    <<[kind |-> "setMeta", hasTags |-> TRUE, seq |-> <<"b", "a">>, note |-> "x"], [kind |-> "pull", elem |-> "b"]>> }}

NInit == c1 \in NMenu(1) /\ c2 \in NMenu(2) /\ c3 \in NMenu(3) /\ c4 \in NMenu(4)

NTypeOK ==
    /\ c1 \in NMenu(1)
    /\ c2 \in NMenu(2)
    /\ c3 \in NMenu(3)
    /\ c4 \in NMenu(4)

NRun(perm) ==
    LET chs == <<c1, c2, c3, c4>>
    IN NApplyChange(NApplyChange(NApplyChange(NApplyChange(NInitState,
         chs[perm[1]]), chs[perm[2]]), chs[perm[3]]), chs[perm[4]])

InvNestedConverges ==
    LET ref == NRun(<<1,2,3,4>>)
    IN \A p \in Perms4 : NRun(p) = ref

InvNestedReplayIdempotent ==
    LET ref == NRun(<<1,2,3,4>>)
    IN \A ch \in {c1, c2, c3, c4} : NApplyChange(ref, ch) = ref

\* The promised object, stated without NApplyChange and OnTags. For the array, a write to meta is
\* the whole-field write it carries. The last write to note or meta decides the note, and meta
\* exists if the last write to it was a $set or any child was written after it.
NReference(H) ==
    LET OnArray(op) == IF op.kind \notin {"setMeta", "unsetMeta"} THEN op
                       ELSE IF "seq" \in DOMAIN op THEN [kind |-> "set", seq |-> op.seq]
                       ELSE [kind |-> "unset"]
        ArrayOps(ch) ==
            LET s == SelectSeq(ch.ops, LAMBDA op : op.kind /= "note")
            IN [v |-> ch.v, ops |-> [i \in 1..Len(s) |-> OnArray(s[i])]]
        all      == OpsOf(H)
        onMeta   == {o \in all : o.op.kind \in {"setMeta", "unsetMeta"}}
        start    == [v |-> 0, i |-> 0, op |-> [kind |-> "unsetMeta"]]
        lastMeta == Latest(onMeta \cup {start})
        lastNote == Latest(onMeta \cup {start} \cup {o \in all : o.op.kind = "note"})
    IN [meta |-> lastMeta.op.kind = "setMeta" \/ \E o \in all : Pos(o) > Pos(lastMeta),
        own |-> lastMeta.v,
        tags |-> Reference({ArrayOps(ch) : ch \in H}),
        note |-> CASE lastNote.op.kind = "note" -> lastNote.op.val
                   [] lastNote.op.kind = "setMeta" -> lastNote.op.note
                   [] OTHER -> "",
        noteV |-> lastNote.v]

InvNestedMatchesReference == NRun(<<1,2,3,4>>) = NReference({c1, c2, c3, c4})
=============================================================================
