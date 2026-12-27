#!/bin/sh
# Runs the configs of the CRDT models and compares each verdict, and the distinct states
# of each passing run, with the expected ones. Exits 1 on any difference.
# Usage: tla/check.sh [quick|all] [config | config/override ...]
#   quick (default) skips the long passing runs
# TLA_CHECK is the checker command: "tlx check -tlc" (default; counts states as TLC does)
# or "tlc". TLA_WORKERS: default auto.
set -u
cd "$(dirname "$0")" || exit 2
mode=${1:-quick}; [ $# -gt 0 ] && shift
case "$mode" in quick|all) ;; *) echo "usage: check.sh [quick|all] [config ...]" >&2; exit 2 ;; esac
only=" $* "
tmp=$(mktemp -d) || exit 2; trap 'rm -rf "$tmp"' EXIT; trap 'exit 2' HUP INT TERM
bad=0; ran=" "
# check speed module config override want distinct
#   override: "-", or "NAME=VALUE" replacing one constant of the config
#   want:     "ok", or the property that must break
#   distinct: "-" for a run that must fail, where the count depends on timing
check() {
    [ "$1" = slow ] && [ "$mode" = quick ] && return
    name=$3; [ "$4" = - ] || name="$3/${4#Variant=}"
    [ "$only" = "  " ] || case "$only" in *" $name "*|*" $3 "*) ;; *) return ;; esac
    ran="$ran$name $3 "
    cfg="$tmp/$3.cfg"; const=${4%%=*}; val=${4#*=}
    case "$val" in [0-9]*|-) ;; *) val="\"$val\"" ;; esac
    if [ "$4" = - ]; then cp "$3.cfg" "$cfg"
    else
        sed "s/\($const = \).*/\1$val/" "$3.cfg" > "$cfg"
        if cmp -s "$3.cfg" "$cfg"; then echo "FAIL $name: $3.cfg has no $const to replace"; bad=1; return; fi
        # Only the named property is checked, so the verdict doesn't depend on which one
        # breaks first. The property lists come last in every config.
        if [ "$5" != ok ]; then
            grep -qw "$5" "$3.cfg" || { echo "FAIL $name: $3.cfg doesn't check $5"; bad=1; return; }
            kind=INVARIANT; case "$5" in Prop*) kind=PROPERTY ;; esac
            { sed '/^INVARIANT/,$d; /^PROPERT/,$d' "$cfg"; echo "$kind $5"; } > "$cfg.1"; mv "$cfg.1" "$cfg"
        fi
    fi
    rm -rf "$tmp/states"
    out=$(${TLA_CHECK:-tlx check -tlc} "$2.tla" -config "$cfg" -workers "${TLA_WORKERS:-auto}" -metadir "$tmp/states" 2>&1)
    n=$(printf '%s\n' "$out" | sed -n 's/.* states generated, \([0-9]*\) distinct states found.*/\1/p' | tail -1)
    if printf '%s\n' "$out" | grep -q 'No error has been found'; then got=ok
    else got=$(printf '%s\n' "$out" | sed -nE 's/^Error: .* ([A-Za-z0-9_]+) (is|was) violated.*/\1/p' | head -1); fi
    if [ "$got" = "$5" ] && { [ "$6" = - ] || [ "$n" = "$6" ]; }; then
        if [ "$5" = ok ]; then echo "PASS $name: ok ($n distinct)"; else echo "PASS $name: breaks $5"; fi
    else
        echo "FAIL $name: want $5 ($6), got ${got:-no verdict} (${n:-0})"; bad=1
        [ -n "$got" ] || printf '%s\n' "$out" | tail -n 5 | sed 's/^/  /'
    fi
}

# 1. Passing: no counterexample at these bounds.
check fast CRDTConvergence NestedLWW - ok 39304
check slow CRDTConvergence NestedLWW NumChanges=4 ok 1336336
check fast CRDTConvergence DeepNestedLWW - ok 32768
check slow CRDTConvergence DeepNestedLWW NumChanges=4 ok 1048576
check fast CRDTConvergence MultiOpLWW - ok 48400
check fast CRDTDAG DAGDisjoint - ok 65269
check fast CRDTDAG DAGUnversionedRaces - ok 223657
check fast CRDTDAG DAGLifecycle - ok 254688
check fast CRDTDAG DAGLifecycleWire - ok 318570
check fast StampDAG StampDAG - ok 4056
check fast StampDAG StampDAG Mode=dag_disjoint ok 833
check fast OrderedSetCheck4 OrderedSetCheck4 - ok 104976
check fast NestedSetCheck NestedSetCheck - ok 38416
check fast CRDTPark CRDTPark - ok 23010
check fast CRDTPark CRDTPark3 - ok 98605
check slow CRDTPark CRDTPark NumChanges=3 ok 5215625
check fast CursorWindowCheck CursorWindowCheck - ok 761257
check slow CursorWindowCheck CursorWindowCheck MaxFails=2 ok 1971059
check slow CursorWindowCheck CursorWindowCheck NumChanges=4 ok 11837536
check fast ReindexCrash ReindexCrash - ok 13032
check fast RowEvents RowEvents - ok 6165
check fast NestedCollectionsChunkedCrash NestedCollectionsChunkedCrash - ok 168896
check slow NestedCollectionsChunkedCrash NestedCollectionsChunkedCrash4 - ok 5964012
check fast NestedCollections3Peer NestedCollections3PeerMemberRace - ok 82651
check fast NestedCollections3Peer NestedCollections3Peer MaxColOps=2 ok 314458
check slow NestedCollections3Peer NestedCollections3Peer - ok 26080156
check fast NestedCollections3Peer NestedCollections3PeerCycleBreak MaxColOps=3 ok 338821
check slow NestedCollections3Peer NestedCollections3PeerCycleBreak - ok 18520843

# 2. Documented boundaries: the property doesn't hold, by decision.
check fast CRDTDAG DAGRacesDiverge - InvUserContentConverges -
check fast CRDTDAG DAGIncReplay - InvIdempotent -
check fast CRDTDAG IncGatedDiverge - InvUserContentConverges -

# 3. Deliberate mistakes: the named property must catch each.
check fast CRDTConvergence MultiOpLWW Variant=maxLeafGate InvUserContentConverges -
check fast CRDTConvergence MultiOpLWW Variant=splitForgetsDefault InvLookupIsHighestWriter -
check fast CRDTConvergence MultiOpLWW Variant=splitForgetsDefault InvIdempotent -
check fast CRDTConvergence MultiOpLWW Variant=collapseWithoutStar InvCompactionLossless -
check fast CRDTConvergence MultiOpLWW Variant=collapseWithoutStar InvCanonicalVerConverges -
check fast CRDTConvergence MultiOpLWW Variant=compactsTopOnly InvVerIrreducible -
check fast CRDTConvergence MultiOpLWW Variant=unsetSkipsMissing InvDocIsVersionOrderReplay -
check fast CRDTConvergence MultiOpLWW Variant=tracesNotCollected InvTracesExact -
check fast CRDTDAG DAGLifecycle Variant=deleteOverwritesMarker InvTombstoneShape -
check fast CRDTDAG DAGLifecycle Variant=upsertRevives InvStateFollowsApplied -
check fast CRDTDAG DAGLifecycle Variant=upsertRevives InvLiveMarkerIsOldestUpsert -
check fast CRDTDAG DAGLifecycle Variant=upsertRevives PropStickyTombstone -
check fast CRDTDAG DAGLifecycleWire Variant=upsertRevives InvIdempotentExceptInc -
check fast CRDTDAG DAGLifecycle Variant=tracesNotCollected InvTracesExact -
check fast CRDTDAG DAGLifecycle Variant=anyOrder InvUserContentConverges -
check fast CRDTDAG DAGLifecycle Variant=rejectedWriteStored InvUserContentConverges -
check fast CRDTDAG DAGUnversionedRaces Variant=anyOrder InvReplayExceptUnversionedRaces -
check fast CRDTDAG DAGUnversionedRaces Variant=anyOrder InvVersionedOpsIdempotent -
check fast CRDTDAG DAGDisjoint Variant=anyOrder InvLookupIsHighestWriter -
check fast CRDTDAG DAGDisjoint Variant=anyOrder InvDocIsVersionOrderReplay -
check fast OrderedSetCheck4 OrderedSetCheck4 Variant=gateCurrent InvMatchesReference -
check fast OrderedSetCheck4 OrderedSetCheck4 Variant=setDropsNewer InvAllPermutationsConverge4 -
check fast OrderedSetCheck4 OrderedSetCheck4 Variant=elemGateBaseOnly InvReplayIdempotent4 -
check fast NestedSetCheck NestedSetCheck Variant=childGateCurrent InvNestedConverges -
check fast NestedSetCheck NestedSetCheck Variant=childGateCurrent InvNestedMatchesReference -
check fast NestedSetCheck NestedSetCheck Variant=elemGateBaseOnly InvNestedReplayIdempotent -
check fast StampDAG StampDAG StampRule=skipsTombstone InvStampConverges -
check fast StampDAG StampDAG StampRule=skipsTombstone InvStampIsNewestChange -
check fast CRDTPark CRDTPark Gate=own InvDrainedKeepsEveryWrite -
# Narrower than the gate of the code: an upserted $inc is still lost.
check fast CRDTPark CRDTPark Gate=strict InvDrainedKeepsEveryWrite -
check fast CRDTPark CRDTPark Variant=drainAnyOrder InvDrainedKeepsEveryWrite -
check fast CRDTPark CRDTPark Variant=drainAnyOrder InvDrainedVersionsExact -
check fast CRDTPark CRDTPark Variant=ownWaitsOnly InvDrainedKeepsEveryWrite -
check fast CRDTPark CRDTPark Variant=heldDropsOwn InvAppliedHasDefinitions -
check fast CRDTPark CRDTPark Variant=drainByOnePair InvStuckIsDrained -
check fast CRDTPark CRDTPark3 Variant=heldWhileAbsent InvDrainedKeepsEveryWrite -
check fast CursorWindowCheck CursorWindowCheck Variant=doneIsLast InvDetachedBehindCursor -
check fast CursorWindowCheck CursorWindowCheck Variant=doneIsLast InvAtMostOnce -
check fast CursorWindowCheck CursorWindowCheck Variant=scanEndIsEnd InvGapMarked -
check fast CursorWindowCheck CursorWindowCheck Variant=noCatchUpFirst InvQuiescentNoLoss -
check fast CursorWindowCheck CursorWindowCheck Variant=noRecheck InvStuckIsQuiescent -
check fast CursorWindowCheck CursorWindowCheck Variant=gateOpen InvGatedNeedsSchema -
check fast CursorWindowCheck CursorWindowCheck Variant=arrivalOrder InvCanonicalRebuildOrder -
check fast ReindexCrash ReindexCrash Variant=noWipedMark InvEachChangeOnce -
check fast ReindexCrash ReindexCrash Variant=noWipedMark InvRowsBuiltByCurrentHandler -
check fast ReindexCrash ReindexCrash Variant=wipeFirst InvLocalValueSurvives -
check fast ReindexCrash ReindexCrash Variant=leavesInMemory InvLocalValueSurvives -
check fast ReindexCrash ReindexCrash Variant=leavesNotMerged InvLocalValueSurvives -
check fast ReindexCrash ReindexCrash Variant=restoreFirst InvLocalValueSurvives -
check fast ReindexCrash ReindexCrash Variant=marksStay InvRebuildEnds -
check fast ReindexCrash ReindexCrash Variant=resetKeepsWiped InvEachChangeOnce -
check fast RowEvents RowEvents Variant=countAfterSnapshot InvWindowEqualsStorage -
check fast RowEvents RowEvents Variant=noCaptureNoEvent InvWindowEqualsStorage -
check fast RowEvents RowEvents Variant=snapshotUnfenced InvWindowEqualsStorage -
check fast RowEvents RowEvents Variant=staleEventRetried InvEndsSettled -
check fast RowEvents RowEvents Variant=ownShipsCapture InvWindowEqualsStorage -
check fast RowEvents RowEvents Variant=markAfterCommit InvWindowEqualsStorage -
check fast RowEvents RowEvents Variant=markReadBeforeLock InvWindowEqualsStorage -
check fast NestedCollectionsChunkedCrash NestedCollectionsChunkedCrash Variant=noTreeLock InvQuiescentExactConvergence -
check fast NestedCollectionsChunkedCrash NestedCollectionsChunkedCrash Variant=ackAtStart InvQuiescentExactConvergence -
check fast NestedCollectionsChunkedCrash NestedCollectionsChunkedCrash Variant=ackAtStart InvAckSettled -
check fast NestedCollectionsChunkedCrash NestedCollectionsChunkedCrash Variant=staleParents InvQuiescentExactConvergence -
check fast NestedCollectionsChunkedCrash NestedCollectionsChunkedCrash Variant=passNotResumed InvDeadlockIsQuiescent -
check fast NestedCollectionsChunkedCrash NestedCollectionsChunkedCrash Variant=deletedKeepsParent InvQuiescentIndependent -
check fast NestedCollectionsChunkedCrash NestedCollectionsChunkedCrash Variant=setRevivesDeleted PropRowsMoveForward -
check fast NestedCollections3Peer NestedCollections3PeerMemberRace Variant=versionIgnored InvMultiPeerConvergence -
check fast NestedCollections3Peer NestedCollections3PeerCycleBreak Variant=versionIgnored InvMultiPeerConvergence -
check fast NestedCollections3Peer NestedCollections3PeerMemberRace Variant=recoverySkipped InvLocalPassCompleteness -
check fast NestedCollections3Peer NestedCollections3PeerMemberRace Variant=firstParentOnly InvExpansionIndependent -
check fast NestedCollections3Peer NestedCollections3PeerMemberRace Variant=repeatedAncestor InvNoDuplicatesInMaterialized -
check fast NestedCollections3Peer NestedCollections3PeerCycleBreak Variant=oneHopCycleCheck PropLocalWriteMakesNoCycle -
check fast NestedCollections3Peer NestedCollections3PeerCycleBreak Variant=remoteCycleWaits InvDeadlockIsQuiescent -

# 4. Open bugs: the rule of the shipped code, which must fail until the code is fixed.
# After a fix, move the row to group 3 and update the module's header.
check fast CRDTPark CRDTPark Variant=namesOne InvAppliedHasDefinitions -
check fast CRDTPark CRDTPark Variant=modifyNamesNone InvDrainedKeepsEveryWrite -

for r in $only; do
    case "$ran" in *" $r "*) ;; *) echo "not run: $r (unknown, or a long run, which needs all)" >&2; bad=1 ;; esac
done
exit $bad
