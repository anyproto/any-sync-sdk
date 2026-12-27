------------------------------ MODULE StampDAG ------------------------------
(***************************************************************************)
(* The stamp a change leaves on its object's `objects` row, modifiedAt and *)
(* modifiedBy (applyObjectStamps; crdt-spec 8): the version of the newest  *)
(* change that stamped.                                                    *)
(*                                                                         *)
(* Scenarios and grain are those of CRDTDAG: delivering a change applies   *)
(* it to the record and stamps the row in one step.                        *)
(*                                                                         *)
(* StampRule:                                                              *)
(*   "correct"         a change with a well-formed op (here every op is)   *)
(*                     that meets a tombstone stamps too                   *)
(*   "skipsTombstone"  a mistake: such a change doesn't stamp              *)
(*                                                                         *)
(* Left out, and the stamp can still differ between devices in each:       *)
(*   - a change that applies while the create of the `objects` row is      *)
(*     parked: it leaves no stamp (docs/data-structure.md);                *)
(*   - a change whose every op a handler rejects: it stamps nothing on a   *)
(*     live record, but it does on a tombstone (crdt-spec 8);              *)
(*   - an upsert without ops: it stamps only when it creates the record.   *)
(* Also left out: a deleted `objects` row and the row's other fields.      *)
(***************************************************************************)
EXTENDS CRDTDAG

CONSTANT StampRule

ASSUME StampRule \in {"correct", "skipsTombstone"}

VARIABLE stamp      \* version of the change that wrote modifiedAt, 0 for none

\* Change ch meets record r. It stamps when it creates or deletes the record, or
\* has ops for a live one or a tombstone, even if they lose to a newer version.
Stamps(r, ch) ==
    CASE r.state = "absent" -> ch.upsert \/ HasDelete(ch.ops)
      [] r.state = "live"   -> ch.ops /= <<>>
      [] r.state = "tomb"   -> StampRule = "correct" /\ ch.ops /= <<>>

StampInit == Init /\ stamp = 0

StampDeliver(v) ==
    /\ Deliver(v)
    /\ stamp' = IF Stamps(rec, ChangeAt(changes, v)) /\ v > stamp THEN v ELSE stamp

StampNext ==
    \/ \E v \in 1..NumChanges : StampDeliver(v)
    \/ Done /\ UNCHANGED stamp

StampSpec == StampInit /\ [][StampNext]_<<vars, stamp>>

StampTypeOK == TypeOK /\ stamp \in 0..NumChanges

\* The stamp after the applied changes up to version n, in version order.
RECURSIVE StampInOrder(_)
StampInOrder(n) ==
    IF n = 0 THEN 0
    ELSE IF n \in applied /\ Stamps(ApplySorted(AbsentRec, changes, applied, n - 1), ChangeAt(changes, n)) THEN n
    ELSE StampInOrder(n - 1)

\* Devices with the same changes show the same modifiedAt.
InvStampConverges == stamp = StampInOrder(NumChanges)

\* It is that of the newest change.
InvStampIsNewestChange == stamp = MaxSet(applied)

=============================================================================
