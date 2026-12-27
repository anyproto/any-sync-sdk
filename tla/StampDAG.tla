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
(*   "shipped"   a change that meets a tombstone doesn't stamp. The code   *)
(*               does this, and the stamp differs between devices.         *)
(*   "proposed"  such a change stamps too. Not in the code.                *)
(*                                                                         *)
(* Left out, and the stamp can still differ between devices in each:       *)
(*   - a change that applies while the create of the `objects` row is      *)
(*     parked: it leaves no stamp (docs/data-structure.md);                *)
(*   - a change whose every op a handler rejects: it stamps nothing on a   *)
(*     live record, but under "proposed" it does on a tombstone;           *)
(*   - an upsert without ops: it stamps nothing on a live record.          *)
(* Also left out: a deleted `objects` row and the row's other fields.      *)
(***************************************************************************)
EXTENDS CRDTDAG

CONSTANT StampRule

ASSUME StampRule \in {"shipped", "proposed"}

VARIABLE stamp      \* version of the change that wrote modifiedAt, 0 for none

\* Change ch meets record r. It stamps when it creates or deletes the record, or
\* edits a live one, even if the edit loses to a newer version.
Stamps(r, ch) ==
    CASE r.state = "absent" -> ch.upsert \/ HasDelete(ch.ops)
      [] r.state = "live"   -> ch.ops /= <<>>
      [] r.state = "tomb"   -> StampRule = "proposed"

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

\* It is that of the newest change ("proposed" only: under "shipped" a change made
\* after a delete never stamps).
InvStampIsNewestChange == stamp = MaxSet(applied)

=============================================================================
