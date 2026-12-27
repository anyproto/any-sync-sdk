----------------------------- MODULE ConformDAG -----------------------------
\* Every transition of CRDTDAG, one state each, for conformance_test.go, in every
\* order. A strict modify may lack an older creator: the test drives the Controller
\* directly, without the gate and LocalWrite, which rule that out.
EXTENDS CRDTDAG
VARIABLES pre, ev
cvars == <<changes, prevs, applied, rec, pre, ev>>

\* Every op kind on every field, including the documented non-convergent races.
AllOps ==
    DisjointOps \cup RaceOps \cup IncGatedOps

Templates(v) ==
    IF Mode \in LifecycleModes THEN LifecycleChanges(TRUE) \cup WireChanges
    ELSE IF v = 1 THEN {RootChange}
    ELSE {Change(FALSE, <<op>>, TRUE) : op \in AllOps}
         \* An op meets what a $set or $unset of its own change wrote.
         \cup {Change(FALSE, ops, TRUE) : ops \in {p \in RaceOps \X RaceOps :
                 /\ v = 2 /\ p[1].path = p[2].path
                 /\ p[1].type \in {"$set", "$unset"}
                 /\ p[2].type \notin {"$set", "$unset"}}}

CInit == /\ changes = <<>> /\ prevs = <<>> /\ applied = {}
         /\ rec = AbsentRec /\ pre = AbsentRec /\ ev = [k |-> "init"]

Step(k, ch) == /\ pre' = rec
               /\ rec' = ApplyChange(rec, ch)
               /\ ev'  = [k |-> k, ch |-> ch]
               /\ UNCHANGED <<changes, prevs>>

CDeliver(v) ==
    /\ v \in (1..NumChanges) \ applied
    /\ ev.k /= "replay"
    /\ applied' = applied \cup {v}
    /\ \E t \in Templates(v) :
        Step("deliver", ChangeAt([u \in {v} |-> t], v))
CReplay == ev.k = "deliver" /\ Step("replay", ev.ch) /\ UNCHANGED applied

CSpec == CInit /\ [][CReplay \/ \E v \in 1..NumChanges : CDeliver(v)]_cvars
=============================================================================
