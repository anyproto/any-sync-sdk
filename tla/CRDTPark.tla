------------------------------ MODULE CRDTPark ------------------------------
(***************************************************************************)
(* The schema gate (gateFor) and the drain of _detached (Store.Drain) in   *)
(* front of the record apply. any-sync delivers a change after its         *)
(* ancestors, but the gate parks a change until its definitions arrive, so *)
(* a change could overtake its own ancestor.                               *)
(*                                                                         *)
(* Gate, which changes park:                                               *)
(*   "behind"  the rule of the code: a change that misses a definition of  *)
(*             its own, and every change with an earlier parked one. A     *)
(*             definition that never arrives holds back all later changes  *)
(*             of the object to that dataset, until its owner is deleted.  *)
(*   "own"     a mistake: only a change that misses a definition of its    *)
(*             own. A write that overtakes the parked create of its record *)
(*             is lost.                                                    *)
(*   "strict"  a mistake: behind an earlier parked change, only a          *)
(*             non-upsert change of a record absent here. An upserted $inc *)
(*             is still lost.                                              *)
(* A change held by "strict" or "behind" waits for the definitions of the  *)
(* rows before it as well as its own.                                      *)
(*                                                                         *)
(* Grain: one delivery, or one drained row, with its apply. One record,    *)
(* one op per change; a definition never disappears.                       *)
(* Left out: the cursor, crashes and wake-ups (CursorWindowCheck.tla); the *)
(* device's own writes, which skip the gate: while a record is absent      *)
(* because its create is parked, LocalWrite refuses a strict one, and an   *)
(* upserted $inc is lost.                                                  *)
(*                                                                         *)
(* Variant injects one mistake:                                            *)
(*   "drainAnyOrder"     the drain skips an earlier ready row              *)
(*   "ownWaitsOnly"      a held change that misses definitions of its own  *)
(*                       does not also wait for those of the rows before   *)
(*   "heldDropsOwn"      a held change waits only for the rows before it   *)
(*   "drainByOnePair"    the drain looks rows up by a single definition,   *)
(*                       so it never finds one that waits for two          *)
(*   "heldWhileAbsent"   "behind" holds a change only while the record is  *)
(*                       absent; it takes three changes to go wrong        *)
(*   "namesOne"          a change names only one of the definitions it     *)
(*                       uses. This is the shipped code, an open bug: the  *)
(*                       writer names the newest of each owner, and x and  *)
(*                       y are concurrent definitions of one owner.        *)
(*   "modifyNamesNone"   a strict change names no definition. This is the  *)
(*                       shipped code, an open bug: Modify on `objects`    *)
(*                       writes no DataVersion, while a create names the   *)
(*                       definitions it uses.                              *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, Sequences

CONSTANTS
    Keys, Scalars, NumChanges,  \* of CRDTDAG
    Pairs,      \* the definitions a change can wait for
    Gate,
    Variant

ASSUME /\ Gate \in {"own", "strict", "behind"}
       /\ Variant \in {"correct", "drainAnyOrder", "ownWaitsOnly", "heldDropsOwn", "drainByOnePair",
                       "heldWhileAbsent", "namesOne", "modifyNamesNone"}

VARIABLES
    changes, prevs, applied, rec,   \* of CRDTDAG; applied: delivered, parked or not
    needs,      \* [Ids -> SUBSET Pairs]: the definitions a change is written against
    known,      \* definitions that are here
    parked,     \* SUBSET Ids: the rows of _detached
    waits       \* [Ids -> SUBSET Pairs]: what a parked row waits for, {} otherwise

vars == <<changes, prevs, applied, rec, needs, known, parked, waits>>

D == INSTANCE CRDTDAG WITH Mode <- "dag_lifecycle", Variant <- "correct"

Ids == 1..NumChanges

\* ---------------------------------------------------------------------------
\* Histories
\* ---------------------------------------------------------------------------

CreateNumber == D!Change(TRUE, <<D!SetOp(<<"n">>, D!NumVal(5))>>, TRUE)
IncNumber    == D!Change(TRUE, <<D!IncOp(<<"n">>, 1)>>, TRUE)

Templates == {c \in D!LifecycleChanges(FALSE) : c.hasTrace}
             \cup {CreateNumber, IncNumber}

\* $inc converges only while no $set of its field is concurrent with it.
NumberCreatedOnceBeforeIncs(chs, p) ==
    LET creates == {v \in Ids : chs[v] = CreateNumber} IN
    /\ Cardinality(creates) <= 1
    /\ \A v \in Ids : chs[v] = IncNumber => creates \cap D!Ancestors(p, v) /= {}

Init ==
    /\ changes \in [Ids -> Templates]
    /\ prevs \in D!ValidGeneralPrevs
    /\ D!StrictModifyHasCreator(changes, prevs)
    /\ NumberCreatedOnceBeforeIncs(changes, prevs)
    /\ needs \in [Ids -> SUBSET Pairs]
    /\ applied = {} /\ rec = D!AbsentRec
    /\ known = {} /\ parked = {} /\ waits = [v \in Ids |-> {}]

\* ---------------------------------------------------------------------------
\* Gate and drain
\* ---------------------------------------------------------------------------

\* The definitions the change names, which are all the gate can look at.
Named(v)   ==
    CASE Variant = "namesOne" /\ needs[v] /= {}            -> {CHOOSE p \in needs[v] : TRUE}
      [] Variant = "modifyNamesNone" /\ ~changes[v].upsert -> {}
      [] OTHER                                             -> needs[v]
Missing(v) == Named(v) \ known
Before(v)  == {u \in parked : u < v}

Held(v) ==
    /\ Before(v) /= {}
    /\ \/ Gate = "behind" /\ (Variant = "heldWhileAbsent" => rec.state = "absent")
       \/ Gate = "strict" /\ rec.state = "absent" /\ ~changes[v].upsert

WaitsFor(v) ==
    IF Held(v) /\ ~(Variant = "ownWaitsOnly" /\ Missing(v) /= {})
    THEN (IF Variant = "heldDropsOwn" THEN {} ELSE Missing(v))
         \cup UNION {waits[u] : u \in Before(v)}
    ELSE Missing(v)

\* The handler drops a value whose definition is not here; $unset and delete still apply.
AsApplied(v) ==
    LET ch == D!ChangeAt(changes, v) IN
    IF needs[v] \subseteq known \/ ch.ops[1].type \in {"$unset", "delete"} THEN ch
    ELSE [ch EXCEPT !.ops = <<>>]

Deliver(v) ==
    /\ v \notin applied /\ prevs[v] \subseteq applied
    /\ applied' = applied \cup {v}
    /\ IF Missing(v) /= {} \/ Held(v)
       THEN parked' = parked \cup {v} /\ waits' = [waits EXCEPT ![v] = WaitsFor(v)] /\ UNCHANGED rec
       ELSE rec' = D!ApplyChange(rec, AsApplied(v)) /\ UNCHANGED <<parked, waits>>
    /\ UNCHANGED <<changes, prevs, needs, known>>

DefinitionArrives(p) ==
    /\ p \notin known /\ known' = known \cup {p}
    /\ UNCHANGED <<changes, prevs, applied, rec, needs, parked, waits>>

Ready ==
    {v \in parked : /\ waits[v] \subseteq known
                    /\ Variant = "drainByOnePair" => Cardinality(waits[v]) = 1}

Drain(v) ==
    /\ v \in Ready /\ (Variant /= "drainAnyOrder" => \A u \in Ready : v <= u)
    /\ rec' = D!ApplyChange(rec, AsApplied(v))
    /\ parked' = parked \ {v} /\ waits' = [waits EXCEPT ![v] = {}]
    /\ UNCHANGED <<changes, prevs, applied, needs, known>>

Next ==
    \/ \E v \in Ids : Deliver(v) \/ Drain(v)
    \/ \E p \in Pairs : DefinitionArrives(p)

Spec == Init /\ [][Next]_vars

\* ---------------------------------------------------------------------------
\* Properties
\* ---------------------------------------------------------------------------

TypeOK ==
    /\ changes \in [Ids -> Templates]
    /\ prevs \in D!ValidGeneralPrevs
    /\ applied \subseteq Ids
    /\ D!IsRecord(rec)
    /\ needs \in [Ids -> SUBSET Pairs]
    /\ known \subseteq Pairs
    /\ parked \subseteq applied
    /\ waits \in [Ids -> SUBSET Pairs]

Drained == applied = Ids /\ parked = {}

\* The record is the plain replay of all changes in OrderId order: no write is lost.
InvDrainedKeepsEveryWrite ==
    Drained => D!InvStateFollowsApplied /\ D!InvDocIsVersionOrderReplay

\* So are its versions, creation marker, tombstone and traces.
InvDrainedVersionsExact ==
    Drained => /\ D!InvLookupIsHighestWriter /\ D!InvLiveMarkerIsOldestUpsert
               /\ D!InvTombstoneShape /\ D!InvTracesExact

\* A change applies only once its own definitions are here.
InvAppliedHasDefinitions == \A v \in applied \ parked : needs[v] \subseteq known

\* A step that changes nothing counts as rest.
InvStuckIsDrained == (~ENABLED <<Next>>_vars) => Drained
=============================================================================
