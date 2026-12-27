------------------------- MODULE ConformConvergence -------------------------
\* Every transition (pre, change) -> post of CRDTConvergence, one state each,
\* for conformance_test.go. MaxOps = 2 adds every two-op change.
EXTENDS CRDTConvergence
CONSTANT MaxOps
VARIABLES pre, ev
cvars == <<changes, applied, rec, pre, ev>>

Templates ==
    BaseChanges \cup
    IF MaxOps < 2 THEN {}
    ELSE {[a EXCEPT !.ops = a.ops \o b.ops] : a \in BaseChanges, b \in BaseChanges}

CInit == changes = <<>> /\ applied = {} /\ rec = InitialRec /\ pre = InitialRec /\ ev = [k |-> "init"]

Step(k, ch) == /\ pre' = rec
               /\ rec' = ApplyChange(rec, ch)
               /\ ev'  = [k |-> k, ch |-> ch]
               /\ UNCHANGED changes

CDeliver(v) == /\ v \in (1..NumChanges) \ applied
               /\ ev.k /= "replay"
               /\ applied' = applied \cup {v}
               /\ \E t \in Templates :
                    Step("deliver", ChangeAt([u \in {v} |-> t], v))
CReplay == ev.k = "deliver" /\ Step("replay", ev.ch) /\ UNCHANGED applied

CSpec == CInit /\ [][CReplay \/ \E v \in 1..NumChanges : CDeliver(v)]_cvars
=============================================================================
