--------------------- MODULE OffloadRosterJournalCrash ---------------------
\* Formal TLA+ specification of dropSpaceCollections / spaceObjectIds / PurgeSpaceMetaExact
\* across spaces A and B, consumer collection search_objects, mid-sweep crashes,
\* retry journal (<space>__offload), foreign re-materialization (_meta.sp = B),
\* transient enumeration errors (enumErr), and serialized concurrent sweeps (sweepMu).
EXTENDS Naturals, FiniteSets, TLC

Spaces == {"A", "B"}
None == "none"
\* ownA: in A_objects AND consumer search_objects, _meta.sp = A
\* metaPayA: meta-only payloads object (_meta.sp = A, not in A_objects)
\* sharedAB: in BOTH A_objects and B_objects, _meta.sp = A
\* takenByB: meta-only object of A (_meta.sp = A) that B can materialize (_meta.sp = B)
Objs == {"ownA", "metaPayA", "sharedAB", "takenByB"}

VARIABLES
    roster,         \* [Spaces -> SUBSET Objs]: <space>_objects rows (or {} once dropped)
    rosterExists,   \* [Spaces -> BOOLEAN]: <space>_objects collection exists
    consumerSearch, \* SUBSET Objs: consumer collection search_objects (NOT a space ID!)
    journal,        \* [Spaces -> SUBSET Objs]: <space>__offload rows
    journalExists,  \* [Spaces -> BOOLEAN]: <space>__offload collection exists
    metaOwner,      \* [Objs -> Spaces \cup {None}]: _meta[obj].sp (None = row deleted)
    spaceMetaRow,   \* [Spaces -> BOOLEAN]: _meta["space:" + s] exists
    objDataExists,  \* [Objs -> BOOLEAN]: <obj>_<dataset> collection exists
    bTookOver,      \* BOOLEAN: space B materialized takenByB
    sweepOwner,     \* Spaces \cup {None}: space currently holding s.sweepMu
    sweepStage,     \* "idle" | "enumerated" | "meta_purged" | "data_dropped"
    vettedIds,      \* SUBSET Objs computed by spaceObjectIds
    metaOnlyIds,    \* SUBSET Objs computed by spaceObjectIds
    cleanDone,      \* [Spaces -> BOOLEAN]: space completed a full clean dropSpaceCollections
    bOffloadEnabled \* BOOLEAN: chosen nondeterministically (A-only offload vs A+B offload)

vars == <<roster, rosterExists, consumerSearch, journal, journalExists, metaOwner,
          spaceMetaRow, objDataExists, bTookOver, sweepOwner, sweepStage,
          vettedIds, metaOnlyIds, cleanDone, bOffloadEnabled>>

Init ==
    /\ roster = [s \in Spaces |-> IF s = "A" THEN {"ownA", "sharedAB"} ELSE {"sharedAB"}]
    /\ rosterExists = [s \in Spaces |-> TRUE]
    /\ consumerSearch = {"ownA", "sharedAB"}
    /\ journal = [s \in Spaces |-> {}]
    /\ journalExists = [s \in Spaces |-> FALSE]
    /\ metaOwner = [o \in Objs |-> "A"]
    /\ spaceMetaRow = [s \in Spaces |-> TRUE]
    /\ objDataExists = [o \in Objs |-> TRUE]
    /\ bTookOver = FALSE
    /\ sweepOwner = None
    /\ sweepStage = "idle"
    /\ vettedIds = {}
    /\ metaOnlyIds = {}
    /\ cleanDone = [s \in Spaces |-> FALSE]
    /\ bOffloadEnabled \in {FALSE, TRUE}

\* Other KNOWN space rosters (consumerSearch is ignored because "search" fails isSpaceId!)
ClaimedByOtherSpace(s, o) ==
    \E other \in Spaces \ {s} : rosterExists[other] /\ o \in roster[other]

\* Journal entries in <s>__offload are accepted ONLY if _meta[o] is gone (None) or still sp == s
ValidJournalId(s, o) ==
    /\ journalExists[s]
    /\ o \in journal[s]
    /\ (metaOwner[o] = None \/ metaOwner[o] = s)

\* Exact spaceObjectIds computation (all iterators closed before checks)
ComputeVetted(s) ==
    LET fromRoster  == IF rosterExists[s] THEN {o \in roster[s] : ~ClaimedByOtherSpace(s, o)} ELSE {}
        fromJournal == {o \in Objs : ValidJournalId(s, o) /\ ~ClaimedByOtherSpace(s, o)}
        fromMeta    == {o \in Objs : metaOwner[o] = s /\ ~ClaimedByOtherSpace(s, o)}
    IN [all      |-> fromRoster \cup fromJournal \cup fromMeta,
        metaOnly |-> fromMeta \ (fromRoster \cup fromJournal)]

\* 1. Begin dropSpaceCollections(s) under s.sweepMu: enumerate succeeds
BeginSweepEnumOk(s) ==
    /\ sweepOwner = None
    /\ ~cleanDone[s]
    /\ (s = "A" \/ bOffloadEnabled)
    /\ LET res == ComputeVetted(s)
       IN /\ sweepOwner' = s
          /\ sweepStage' = "enumerated"
          /\ vettedIds' = res.all
          /\ metaOnlyIds' = res.metaOnly
    /\ UNCHANGED <<roster, rosterExists, consumerSearch, journal, journalExists,
                   metaOwner, spaceMetaRow, objDataExists, bTookOver, cleanDone, bOffloadEnabled>>

\* 1b. Begin dropSpaceCollections(s) with transient roster/meta read error (enumErr != nil):
\*     MUST abort BEFORE purgeMetaChunk without mutating _meta or collections!
BeginSweepEnumErrAbort(s) ==
    /\ sweepOwner = None
    /\ ~cleanDone[s]
    /\ (s = "A" \/ bOffloadEnabled)
    /\ UNCHANGED vars

\* 2. Commit purgeMetaChunk: stashes metaOnlyIds in <s>__offload and runs PurgeSpaceMetaExact
\*    (deletes ONLY vettedIds + space:<s>, preserving foreign-rostered sharedAB's _meta!)
StepPurgeMetaChunk ==
    /\ sweepOwner /= None
    /\ sweepStage = "enumerated"
    /\ LET s == sweepOwner
       IN /\ IF metaOnlyIds /= {}
             THEN /\ journalExists' = [journalExists EXCEPT ![s] = TRUE]
                  /\ journal' = [journal EXCEPT ![s] = journal[s] \cup metaOnlyIds]
             ELSE UNCHANGED <<journal, journalExists>>
          /\ metaOwner' = [o \in Objs |-> IF o \in vettedIds THEN None ELSE metaOwner[o]]
          /\ spaceMetaRow' = [spaceMetaRow EXCEPT ![s] = FALSE]
          /\ sweepStage' = "meta_purged"
    /\ UNCHANGED <<roster, rosterExists, consumerSearch, objDataExists, bTookOver,
                   sweepOwner, vettedIds, metaOnlyIds, cleanDone, bOffloadEnabled>>

\* 3. Commit dropChunk: drops <obj>_<dataset> for o \in vettedIds
StepDropDataChunk ==
    /\ sweepOwner /= None
    /\ sweepStage = "meta_purged"
    /\ objDataExists' = [o \in Objs |-> IF o \in vettedIds THEN FALSE ELSE objDataExists[o]]
    /\ sweepStage' = "data_dropped"
    /\ UNCHANGED <<roster, rosterExists, consumerSearch, journal, journalExists,
                   metaOwner, spaceMetaRow, bTookOver, sweepOwner, vettedIds,
                   metaOnlyIds, cleanDone, bOffloadEnabled>>

\* 4. Commit finalDrop: drops <s>_objects and <s>__offload LAST, releases sweepMu
StepFinalDrop ==
    /\ sweepOwner /= None
    /\ sweepStage = "data_dropped"
    /\ LET s == sweepOwner
       IN /\ roster' = [roster EXCEPT ![s] = {}]
          /\ rosterExists' = [rosterExists EXCEPT ![s] = FALSE]
          /\ journal' = [journal EXCEPT ![s] = {}]
          /\ journalExists' = [journalExists EXCEPT ![s] = FALSE]
          /\ cleanDone' = [cleanDone EXCEPT ![s] = TRUE]
          /\ sweepOwner' = None
          /\ sweepStage' = "idle"
          /\ vettedIds' = {}
          /\ metaOnlyIds' = {}
    /\ UNCHANGED <<consumerSearch, metaOwner, spaceMetaRow, objDataExists, bTookOver, bOffloadEnabled>>

\* Mid-sweep crash / ctx cancellation between chunks (releases sweepMu; committed chunks persist!)
MidSweepAbort ==
    /\ sweepOwner /= None
    /\ sweepStage \in {"enumerated", "meta_purged", "data_dropped"}
    /\ sweepOwner' = None
    /\ sweepStage' = "idle"
    /\ vettedIds' = {}
    /\ metaOnlyIds' = {}
    /\ UNCHANGED <<roster, rosterExists, consumerSearch, journal, journalExists,
                   metaOwner, spaceMetaRow, objDataExists, bTookOver, cleanDone, bOffloadEnabled>>

\* Space B materializes takenByB while B is live and no sweep tx holds write lock
SpaceBMaterializesTakenByB ==
    /\ sweepOwner = None
    /\ ~bOffloadEnabled
    /\ ~cleanDone["B"]
    /\ ~bTookOver
    /\ bTookOver' = TRUE
    /\ metaOwner' = [metaOwner EXCEPT !["takenByB"] = "B"]
    /\ objDataExists' = [objDataExists EXCEPT !["takenByB"] = TRUE]
    /\ UNCHANGED <<roster, rosterExists, consumerSearch, journal, journalExists,
                   spaceMetaRow, sweepOwner, sweepStage, vettedIds, metaOnlyIds,
                   cleanDone, bOffloadEnabled>>

TerminalStutter ==
    /\ cleanDone["A"]
    /\ (~bOffloadEnabled \/ cleanDone["B"])
    /\ sweepOwner = None
    /\ UNCHANGED vars

Next ==
    \/ \E s \in Spaces : BeginSweepEnumOk(s)
    \/ \E s \in Spaces : BeginSweepEnumErrAbort(s)
    \/ StepPurgeMetaChunk
    \/ StepDropDataChunk
    \/ StepFinalDrop
    \/ MidSweepAbort
    \/ SpaceBMaterializesTakenByB
    \/ TerminalStutter

-----------------------------------------------------------------------------
\* Safety Invariants
-----------------------------------------------------------------------------

InvForeignDataAndMetaPreserved ==
    (~bOffloadEnabled) =>
        /\ objDataExists["sharedAB"]
        /\ metaOwner["sharedAB"] /= None
        /\ (bTookOver => (objDataExists["takenByB"] /\ metaOwner["takenByB"] = "B"))

InvSoleOwnedReclaimedAfterCleanA ==
    cleanDone["A"] =>
        /\ ~objDataExists["ownA"]
        /\ ~objDataExists["metaPayA"]
        /\ ~rosterExists["A"]
        /\ ~journalExists["A"]
        /\ ~spaceMetaRow["A"]

InvNoMutualRosterLeak ==
    (cleanDone["A"] /\ cleanDone["B"]) =>
        /\ ~objDataExists["sharedAB"]
        /\ metaOwner["sharedAB"] = None
        /\ ~rosterExists["B"]
        /\ ~journalExists["B"]
        /\ ~spaceMetaRow["B"]

=============================================================================
