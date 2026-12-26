-------------------------- MODULE ConformNestedSet --------------------------
\* Every transition of NestedSetCheck, one state each, for conformance_test.go.
EXTENDS NestedSetCheck
VARIABLES applied, rec, pre, ev
cvars == <<c1, c2, c3, c4, applied, rec, pre, ev>>

CInit == /\ c1 = 0 /\ c2 = 0 /\ c3 = 0 /\ c4 = 0
         /\ applied = {} /\ rec = NInitState /\ pre = NInitState /\ ev = [k |-> "init"]

Step(k, ch) == /\ pre' = rec
               /\ rec' = NApplyChange(rec, ch)
               /\ ev'  = [k |-> k, ch |-> ch]
               /\ UNCHANGED <<c1, c2, c3, c4>>

CDeliver(v) == /\ v \notin applied
               /\ ev.k /= "replay"
               /\ applied' = applied \cup {v}
               /\ \E ch \in NMenu(v) : Step("deliver", ch)
CReplay == ev.k = "deliver" /\ Step("replay", ev.ch) /\ UNCHANGED applied

CSpec == CInit /\ [][CReplay \/ \E v \in 1..4 : CDeliver(v)]_cvars
=============================================================================
