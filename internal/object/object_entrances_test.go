package object

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
)

// failApplies makes the apply of each named change fail as many times
// as given.
func failApplies(ctrl *crdt.Controller, fails map[string]int) {
	ctrl.SetApplyHook(func(_ context.Context, ch *crdt.Change, _ []string, _ *crdt.ApplyResult) error {
		if fails[ch.ChangeId] > 0 {
			fails[ch.ChangeId]--
			return errors.New("disk")
		}
		return nil
	})
}

// requireBlocks checks that records rec-<n> hold v<n>.
func requireBlocks(t *testing.T, o *Object, ns ...int) {
	t.Helper()
	want := map[string]string{}
	for _, n := range ns {
		want[recId(n)] = fmt.Sprintf("v%d", n)
	}
	requireRecords(t, o, want)
}

func requireNoBlocks(t *testing.T, o *Object, ns ...int) {
	t.Helper()
	for _, n := range ns {
		assert.Nil(t, o.ctrl.Get(context.Background(), "blocks", recId(n)), recId(n))
	}
}

// requireReplayed checks that events were applied by a replay, with
// ascending versions.
func requireReplayed(t *testing.T, events []applyEvent) {
	t.Helper()
	for i, e := range events {
		assert.True(t, e.replaying, e.changeId)
		assert.NotEmpty(t, e.versionId, e.changeId)
		if i > 0 {
			assert.Less(t, events[i-1].versionId, e.versionId, "tree order")
		}
	}
}

func nameOp(t *testing.T, field, val string) []crdt.Op {
	return []crdt.Op{recordOp(t, field, val)}
}

// Load at watermark 0 applies every stored change once, in tree order, in one replay batch.
func TestReplayOpen_AppliesEveryStoredChangeOnce(t *testing.T) {
	f := newRealFixture(t)
	ids := f.authorN(5)
	f.storeEach(ids...)
	h := newHooks()
	ctrl := f.controller()
	require.Zero(t, ctrl.MaxAddSeq())

	o := f.load(h.config(ctrl))

	assert.Equal(t, ids, h.offered)
	assert.Equal(t, ids, h.appliedIds(0))
	requireReplayed(t, h.applies)
	assert.Equal(t, 1, h.replays)
	assert.Empty(t, h.gaps)
	assert.Equal(t, f.addSeqOf(ids[4]), ctrl.MaxAddSeq())
	assert.Equal(t, uint64(5), ctrl.MaxAddSeq())
	requireBlocks(t, o, 1, 2, 3, 4, 5)
}

// Load with the db's watermark at change k applies only the changes after k.
func TestReplayOpen_WatermarkSkipsAppliedChanges(t *testing.T) {
	f := newRealFixture(t)
	ids := f.authorN(5)
	f.storeEach(ids[:3]...)
	first := f.load(newHooks().config(f.controller()))
	require.NoError(t, first.Close())

	f.storeEach(ids[3:]...)
	h := newHooks()
	ctrl := f.controller()
	require.Equal(t, f.addSeqOf(ids[2]), ctrl.MaxAddSeq(), "seeded from the db")

	o := f.load(h.config(ctrl))

	assert.Equal(t, ids[3:], h.offered)
	assert.Equal(t, ids[3:], h.appliedIds(0))
	requireReplayed(t, h.applies)
	assert.Equal(t, 1, h.replays)
	assert.Equal(t, f.addSeqOf(ids[4]), ctrl.MaxAddSeq())
	requireBlocks(t, o, 1, 2, 3, 4, 5)
}

// pendingAtOpen loads 2 stored changes, then stores 5 past the
// watermark (one, three sharing an AddSeq, one); it returns a reopened
// controller and the pending ids.
func pendingAtOpen(t *testing.T, f *realFixture) (*crdt.Controller, []string) {
	t.Helper()
	ids := f.authorN(7)
	f.storeEach(ids[:2]...)
	first := f.load(newHooks().config(f.controller()))
	require.NoError(t, first.Close())
	f.store(ids[2])
	f.store(ids[3:6]...)
	f.store(ids[6])
	require.Equal(t, f.addSeqOf(ids[3]), f.addSeqOf(ids[5]))
	return f.controller(), ids[2:]
}

// Changes pending at open apply once each, in order, across New and ColdRestore; a seeded gap closes once.
func TestReplayOpen_PendingChangesApplyOnceInOrder(t *testing.T) {
	f := newRealFixture(t)
	ctrl, pending := pendingAtOpen(t, f)
	h := newHooks()
	cfg := h.config(ctrl)
	cfg.ApplyGap = true

	o := f.load(cfg)

	assert.Equal(t, pending, h.offered)
	assert.Equal(t, pending, h.appliedIds(0))
	requireReplayed(t, h.applies)
	assert.Equal(t, 1, h.replays)
	assert.Equal(t, []bool{false}, h.gaps)
	assert.Equal(t, f.addSeqOf(pending[4]), ctrl.MaxAddSeq())
	requireBlocks(t, o, 1, 2, 3, 4, 5, 6, 7)
}

// New suppresses the open-time listener replay; ColdRestore offers and applies pending changes once.
func TestEntranceAtOpen_ListenerReplayDeferredToColdRestore(t *testing.T) {
	f := newRealFixture(t)
	ctrl, pending := pendingAtOpen(t, f)
	h := newHooks()
	cfg := h.config(ctrl)
	cfg.ApplyGap = true
	f.callbacks = nil

	o := f.open(cfg)

	assert.Equal(t, []string{"rebuild"}, f.callbacks, "the sync tree build fires Rebuild once")
	assert.Empty(t, h.offered, "nothing offered during New")
	assert.Empty(t, h.applies, "nothing applied during New")
	assert.Zero(t, h.replays)
	assert.Empty(t, h.gaps)

	require.NoError(t, o.ColdRestore(f.ctx))
	assert.Equal(t, pending, h.offered)
	assert.Equal(t, pending, h.appliedIds(0))
	for _, e := range h.applies {
		assert.True(t, e.bound, "applied after New bound the tree: %s", e.changeId)
		assert.True(t, e.replaying, e.changeId)
	}
	assert.Equal(t, 1, h.replays)
	assert.Equal(t, []bool{false}, h.gaps, "gap closed during ColdRestore")
	assert.Equal(t, f.addSeqOf(pending[4]), ctrl.MaxAddSeq())
}

// A held tail change is offered and parked once by ColdRestore, advancing the cursor so subsequent replays skip it.
func TestEntranceAtOpen_HeldTailChangeOfferedOnceByColdRestore(t *testing.T) {
	f := newRealFixture(t)
	ids := f.authorN(3)
	f.storeEach(ids...)
	h := newHooks()
	h.hold[ids[2]] = true
	ctrl := f.controller()

	o := f.open(h.config(ctrl))
	assert.Empty(t, h.offered)
	assert.Empty(t, h.applies)

	require.NoError(t, o.ColdRestore(f.ctx))
	assert.Equal(t, ids, h.offered)
	assert.Equal(t, ids[:2], h.appliedIds(0))
	assert.Len(t, h.parked, 1)
	assert.Equal(t, f.addSeqOf(ids[2]), ctrl.MaxAddSeq())

	require.NoError(t, o.ColdRestore(f.ctx))
	assert.Equal(t, ids, h.offered, "parked tail is not re-offered")
	assert.Len(t, h.parked, 1)
}

// An apply error in ColdRestore leaves a gap; a second ColdRestore retries from the failed change and closes the gap.
func TestEntranceAtOpen_ColdRestoreErrorRetriedByNextColdRestore(t *testing.T) {
	f := newRealFixture(t)
	ids := f.authorN(3)
	f.storeEach(ids...)
	h := newHooks()
	ctrl := f.controller()
	failApplies(ctrl, map[string]int{ids[1]: 1})

	o := f.open(h.config(ctrl))
	assert.Empty(t, h.offered)

	require.ErrorContains(t, o.ColdRestore(f.ctx), "apply "+ids[1])
	assert.Equal(t, ids[:2], h.offered)
	assert.Equal(t, ids[:1], h.appliedIds(0))
	assert.Equal(t, []bool{true}, h.gaps)
	assert.Equal(t, f.addSeqOf(ids[0]), ctrl.MaxAddSeq())

	require.NoError(t, o.ColdRestore(f.ctx))
	assert.Equal(t, []string{ids[0], ids[1], ids[1], ids[2]}, h.offered)
	assert.Equal(t, ids, h.appliedIds(0))
	assert.Equal(t, []bool{true, false}, h.gaps)
	assert.Equal(t, 2, h.replays)
	assert.Equal(t, f.addSeqOf(ids[2]), ctrl.MaxAddSeq())
}

// Inbound Update applies only new changes, once; a shared-AddSeq batch applies whole; a redelivery applies nothing.
func TestReplayLive_UpdateAppliesOnlyNewChanges(t *testing.T) {
	f := newRealFixture(t)
	ids := f.authorN(6)
	f.storeEach(ids[:2]...)
	h := newHooks()
	ctrl := f.controller()
	o := f.load(h.config(ctrl))
	require.Equal(t, ids[:2], h.appliedIds(0))

	m := h.mark()
	res, err := f.deliver(o, ids[2])
	require.NoError(t, err)
	require.Equal(t, objecttree.Append, res.Mode)
	assert.Equal(t, ids[2:3], h.offered[m.offered:])
	assert.Equal(t, ids[2:3], h.appliedIds(m.applied))
	assert.Equal(t, m.replays+1, h.replays)
	assert.Equal(t, f.addSeqOf(ids[2]), ctrl.MaxAddSeq())

	m = h.mark()
	res, err = f.deliver(o, ids[3:6]...)
	require.NoError(t, err)
	require.Equal(t, objecttree.Append, res.Mode)
	seq := f.addSeqOf(ids[3])
	assert.Equal(t, ids[3:6], h.offered[m.offered:])
	assert.Equal(t, ids[3:6], h.appliedIds(m.applied))
	for _, e := range h.applies[m.applied:] {
		assert.Equal(t, seq, e.addSeq, "one AddSeq for the batch")
		assert.True(t, e.bound)
	}
	requireReplayed(t, h.applies)
	assert.Equal(t, m.replays+1, h.replays, "one AfterReplay for the batch")
	assert.Equal(t, seq, ctrl.MaxAddSeq())

	m = h.mark()
	res, err = f.deliver(o, ids[4])
	require.NoError(t, err)
	assert.Equal(t, objecttree.Nothing, res.Mode)
	assert.Equal(t, m, h.mark())
	assert.Empty(t, h.gaps)
	requireBlocks(t, o, 1, 2, 3, 4, 5, 6)
}

// Rebuild, fired by a concurrent change or called directly, applies nothing twice.
func TestReplayLive_RebuildAppliesNothingTwice(t *testing.T) {
	f := newRealFixture(t)
	ids := f.authorN(4)
	f.storeEach(ids[:3]...)
	h := newHooks()
	ctrl := f.controller()
	o := f.load(h.config(ctrl))

	other := f.newAuthor()
	concurrent := f.sign(other, setRecord(t, "b-1", "name", "vb"))
	m := h.mark()
	res, err := f.deliver(o, concurrent)
	require.NoError(t, err)
	require.Equal(t, objecttree.Rebuild, res.Mode, "a change off the last head fires Rebuild")
	assert.Equal(t, []string{concurrent}, h.offered[m.offered:])
	assert.Equal(t, []string{concurrent}, h.appliedIds(m.applied))
	assert.Equal(t, m.replays+1, h.replays)
	assert.Equal(t, f.addSeqOf(concurrent), ctrl.MaxAddSeq())

	m = h.mark()
	o.Tree().Lock()
	require.NoError(t, o.Rebuild(o.Tree()))
	require.NoError(t, o.Update(o.Tree()))
	o.Tree().Unlock()
	assert.Equal(t, m, h.mark(), "a callback with nothing new applies nothing")

	_, err = f.deliver(o, ids[3])
	require.NoError(t, err)
	assert.Equal(t, ids[3:], h.offered[m.offered:])
	assert.Equal(t, ids[3:], h.appliedIds(m.applied))
	requireBlocks(t, o, 1, 2, 3, 4)
	requireRecords(t, o, map[string]string{"b-1": "vb"})
	assert.Empty(t, h.gaps)
}

// A second ColdRestore offers and applies nothing.
func TestColdRestore_SecondCallAppliesNothing(t *testing.T) {
	f := newRealFixture(t)
	ctrl, pending := pendingAtOpen(t, f)
	h := newHooks()
	o := f.load(h.config(ctrl))
	require.Equal(t, pending, h.appliedIds(0))

	m := h.mark()
	max := ctrl.MaxAddSeq()
	require.NoError(t, o.ColdRestore(f.ctx))
	assert.Equal(t, m, h.mark())
	assert.Equal(t, max, ctrl.MaxAddSeq())
}

// A held change is passed over and never re-offered; its ApplyDecoded drain applies it without moving the watermark.
func TestReplayGate_HeldChangeIsPassedAndNotOfferedAgain(t *testing.T) {
	f := newRealFixture(t)
	ids := f.authorN(5)
	f.storeEach(ids[:4]...)
	h := newHooks()
	h.hold[ids[1]] = true
	ctrl := f.controller()

	o := f.load(h.config(ctrl))
	assert.Equal(t, ids[:4], h.offered, "offered once")
	assert.Equal(t, []string{ids[0], ids[2], ids[3]}, h.appliedIds(0))
	assert.Equal(t, 1, h.replays)
	assert.Greater(t, ctrl.MaxAddSeq(), f.addSeqOf(ids[1]))
	assert.Equal(t, f.addSeqOf(ids[3]), ctrl.MaxAddSeq())
	assert.Empty(t, h.gaps)
	requireNoBlocks(t, o, 2)

	m := h.mark()
	_, err := f.deliver(o, ids[4])
	require.NoError(t, err)
	require.NoError(t, o.ColdRestore(f.ctx))
	assert.Equal(t, ids[4:], h.offered[m.offered:])
	assert.Equal(t, ids[4:], h.appliedIds(m.applied))

	require.Len(t, h.parked, 1)
	m = h.mark()
	max := ctrl.MaxAddSeq()
	require.NoError(t, drain(f.ctx, o, h.parked[0]))
	require.Equal(t, ids[1:2], h.appliedIds(m.applied))
	drained := h.applies[m.applied]
	assert.False(t, drained.replaying)
	assert.Equal(t, f.addSeqOf(ids[1]), drained.addSeq)
	assert.Equal(t, m.replays, h.replays, "a drain is no replay batch")
	assert.Equal(t, m.offered, len(h.offered), "a drain bypasses the gate")
	assert.Equal(t, max, ctrl.MaxAddSeq())
	requireBlocks(t, o, 1, 2, 3, 4, 5)
}

// A replay warms the changes of a chunk ahead of its transaction. A
// chunk of one change, as the end of a replay or a single delivery can
// be, is not warmed.
func TestReplayGate_OnlyChunksAreWarmed(t *testing.T) {
	f := newRealFixture(t)
	ids := f.authorN(ReplayBatchChunk + 1)
	f.storeEach(ids...)
	h := newHooks()
	cfg := h.config(f.controller())
	var warmed []string
	cfg.WarmGate = func(_ context.Context, ch *crdt.Change) { warmed = append(warmed, ch.ChangeId) }

	o := f.load(cfg)

	assert.Equal(t, ids[:ReplayBatchChunk], warmed)

	warmed = nil
	_, err := f.deliver(o, f.authorN(1)[0])
	require.NoError(t, err)
	assert.Empty(t, warmed)
	blocks := make([]int, ReplayBatchChunk+2)
	for i := range blocks {
		blocks[i] = i + 1
	}
	requireBlocks(t, o, blocks...)
}

// A held tail change advances the replay cursor in its park tx and is never re-offered; draining applies it once.
func TestReplayGate_HeldTailChangeAdvancesCursor(t *testing.T) {
	f := newRealFixture(t)
	ids := f.authorN(3)
	f.storeEach(ids[0])
	h := newHooks()
	ctrl := f.controller()
	o := f.load(h.config(ctrl))

	h.hold[ids[2]] = true
	_, err := f.deliver(o, ids[1])
	require.NoError(t, err)
	m := h.mark()
	_, err = f.deliver(o, ids[2])
	require.NoError(t, err)
	assert.Equal(t, ids[2:], h.offered[m.offered:])
	assert.Equal(t, m.applied, len(h.applies))
	assert.Equal(t, m.replays, h.replays, "no AfterReplay when nothing applied")
	assert.Equal(t, f.addSeqOf(ids[2]), ctrl.MaxAddSeq(), "parking advances the replay cursor")

	require.NoError(t, o.ColdRestore(f.ctx))
	assert.Equal(t, ids[2:], h.offered[m.offered:], "not re-offered after parking")
	require.Len(t, h.parked, 1)

	require.NoError(t, drain(f.ctx, o, h.parked[0]))
	assert.Equal(t, f.addSeqOf(ids[2]), ctrl.MaxAddSeq())
	m = h.mark()
	require.NoError(t, o.ColdRestore(f.ctx))
	assert.Equal(t, m, h.mark())
	assert.Empty(t, h.gaps)
	requireBlocks(t, o, 1, 2, 3)
}

// pendingGap loads one stored change, then delivers next with its apply
// failing the given number of times, leaving an open apply gap.
func pendingGap(t *testing.T, next crdt.Change, failures int) (f *realFixture, o *Object, h *hooks) {
	t.Helper()
	f = newRealFixture(t)
	first := f.authorN(1)
	f.store(first...)
	h = newHooks()
	ctrl := f.controller()
	o = f.load(h.config(ctrl))
	id := f.author1(next)
	failApplies(ctrl, map[string]int{id: failures})
	_, err := f.deliver(o, id)
	require.ErrorContains(t, err, "apply "+id)
	require.Equal(t, []bool{true}, h.gaps)
	require.Equal(t, f.addSeqOf(first[0]), ctrl.MaxAddSeq())
	return f, o, h
}

// With the gap set, LocalWriteIf catches up, closes the gap, then writes; another dataset's change passes the precondition.
func TestLocalWriteIf_GapCatchUpRunsBeforeWrite(t *testing.T) {
	f, o, h := pendingGap(t, nameChange(t, "other", "o-1", "peer"), 1)
	pendingId := h.offered[len(h.offered)-1]
	since := h.applies[0].applySeq
	m := h.mark()

	res, err := o.LocalWriteIf(f.ctx, setRecord(t, "w-1", "name", "mine"), &since)
	require.NoError(t, err)

	assert.Equal(t, []string{pendingId, res.ChangeId}, h.appliedIds(m.applied))
	caughtUp, write := h.applies[m.applied], h.applies[m.applied+1]
	assert.True(t, caughtUp.replaying)
	assert.False(t, write.replaying)
	assert.Equal(t, res.VersionId, write.versionId)
	assert.Equal(t, []string{pendingId}, h.offered[m.offered:], "the write is not gated")
	assert.Equal(t, m.replays+1, h.replays)
	assert.Equal(t, []bool{true, false}, h.gaps)
	assert.Equal(t, f.addSeqOf(res.ChangeId), o.ctrl.MaxAddSeq())
	assert.Greater(t, write.addSeq, caughtUp.addSeq)
	requireRecords(t, o, map[string]string{"w-1": "mine"})
}

// A caught-up change to the written dataset fails the precondition: nothing reaches the tree, the gap still closes.
func TestLocalWriteIf_CaughtUpChangeFailsPrecondition(t *testing.T) {
	f, o, h := pendingGap(t, setRecord(t, "p-1", "name", "peer"), 1)
	since := h.applies[0].applySeq
	heads := o.Tree().Heads()
	m := h.mark()

	_, err := o.LocalWriteIf(f.ctx, setRecord(t, "w-1", "name", "mine"), &since)
	require.ErrorIs(t, err, crdt.ErrPreconditionFailed)

	assert.Len(t, h.applies, m.applied+1, "only the catch-up applied")
	assert.Equal(t, []bool{true, false}, h.gaps)
	assert.Equal(t, heads, o.Tree().Heads(), "nothing added to the tree")
	requireRecords(t, o, map[string]string{"p-1": "peer"})
	assert.Nil(t, o.ctrl.Get(f.ctx, "blocks", "w-1"))
}

// A failed catch-up fails the write before the tree and keeps the gap.
func TestLocalWriteIf_FailedCatchUpWritesNothing(t *testing.T) {
	f, o, h := pendingGap(t, setRecord(t, "p-1", "name", "peer"), 2)
	heads := o.Tree().Heads()
	max := o.ctrl.MaxAddSeq()
	m := h.mark()

	_, err := o.LocalWriteIf(f.ctx, setRecord(t, "w-1", "name", "mine"), nil)
	require.ErrorContains(t, err, "catch up")

	assert.Equal(t, m.applied, len(h.applies))
	assert.Equal(t, m.offered+1, len(h.offered), "the catch-up offered the stored change")
	assert.Equal(t, []bool{true}, h.gaps)
	assert.Equal(t, heads, o.Tree().Heads())
	assert.Equal(t, max, o.ctrl.MaxAddSeq())
}

// LocalSet applies outside the tree and the watermark, stamping the field's next local version.
func TestLocalSet_AppliesWithoutTreeContent(t *testing.T) {
	f := newRealFixture(t)
	f.storeEach(f.authorN(1)...)
	h := newHooks()
	o := f.load(h.config(f.controller()))
	heads, max := o.Tree().Heads(), o.ctrl.MaxAddSeq()
	m := h.mark()

	set := func(val string) WriteResult {
		res, err := o.LocalSet(f.ctx, crdt.Change{
			Dataset:     "flags",
			DataVersion: "test-v1",
			Records:     []crdt.RecordChange{{Id: "f-1", Upsert: true, Ops: nameOp(t, "seen", val)}},
		})
		require.NoError(t, err)
		require.Empty(t, res.Rejections)
		return res
	}
	first := set("a")
	second := set("b")

	assert.Equal(t, crdt.NextVersion(""), first.VersionId)
	assert.Equal(t, crdt.NextVersion(first.VersionId), second.VersionId)
	require.Len(t, h.applies, m.applied+2)
	for i, e := range h.applies[m.applied:] {
		assert.True(t, e.local)
		assert.False(t, e.replaying)
		assert.Empty(t, e.changeId)
		assert.Zero(t, e.addSeq)
		assert.Equal(t, []crdt.VersionId{first.VersionId, second.VersionId}[i], e.versionId)
	}
	assert.Equal(t, m.offered, len(h.offered))
	assert.Equal(t, m.replays, h.replays)
	assert.Equal(t, heads, o.Tree().Heads())
	assert.Equal(t, max, o.ctrl.MaxAddSeq())
	rec := o.ctrl.Get(f.ctx, "flags", "f-1")
	require.NotNil(t, rec)
	assert.Equal(t, "b", rec.GetString("seen"))
	assert.Equal(t, second.VersionId, crdt.GetRecordVersion(rec, "seen"))

	m = h.mark()
	require.NoError(t, o.ColdRestore(f.ctx))
	assert.Equal(t, m, h.mark(), "nothing in the tree to replay")
}

// InjectedSet applies outside the tree and the watermark with the caller's version; no version is refused.
func TestInjectedSet_AppliesWithoutTreeContent(t *testing.T) {
	f := newRealFixture(t)
	f.storeEach(f.authorN(1)...)
	h := newHooks()
	o := f.load(h.config(f.controller()))
	heads, max := o.Tree().Heads(), o.ctrl.MaxAddSeq()
	m := h.mark()
	ch := crdt.Change{
		Dataset:     "flags",
		DataVersion: "test-v1",
		Records:     []crdt.RecordChange{{Id: "f-1", Upsert: true, Ops: nameOp(t, "mirror", "m")}},
	}

	_, err := o.InjectedSet(f.ctx, ch)
	require.ErrorContains(t, err, "VersionId")
	assert.Equal(t, m, h.mark())

	ch.VersionId = "zz01"
	res, err := o.InjectedSet(f.ctx, ch)
	require.NoError(t, err)
	require.Empty(t, res.Rejections)
	assert.Equal(t, crdt.VersionId("zz01"), res.VersionId)

	require.Len(t, h.applies, m.applied+1)
	e := h.applies[m.applied]
	assert.True(t, e.injected)
	assert.False(t, e.replaying)
	assert.Empty(t, e.changeId)
	assert.Zero(t, e.addSeq)
	assert.Equal(t, crdt.VersionId("zz01"), e.versionId)
	assert.Equal(t, m.offered, len(h.offered))
	assert.Equal(t, m.replays, h.replays)
	assert.Equal(t, heads, o.Tree().Heads())
	assert.Equal(t, max, o.ctrl.MaxAddSeq())
	rec := o.ctrl.Get(f.ctx, "flags", "f-1")
	require.NotNil(t, rec)
	assert.Equal(t, "m", rec.GetString("mirror"))
	assert.Equal(t, crdt.VersionId("zz01"), crdt.GetRecordVersion(rec, "mirror"))
}

// An apply error halts the replay at the last applied change; the next replay re-offers from the failed one.
func TestReplay_ApplyErrorStopsWatermarkAtLastApplied(t *testing.T) {
	f := newRealFixture(t)
	ids := f.authorN(4)
	f.store(ids[0])
	h := newHooks()
	ctrl := f.controller()
	o := f.load(h.config(ctrl))
	failApplies(ctrl, map[string]int{ids[1]: 1, ids[2]: 1})

	_, err := f.deliver(o, ids[1])
	require.ErrorContains(t, err, "apply "+ids[1])
	assert.Equal(t, []bool{true}, h.gaps)
	assert.Equal(t, f.addSeqOf(ids[0]), ctrl.MaxAddSeq())

	m := h.mark()
	_, err = f.deliver(o, ids[2])
	require.ErrorContains(t, err, "apply "+ids[2])
	assert.Equal(t, ids[1:3], h.offered[m.offered:], "one replay: the earlier failed change, then the new one")
	assert.Equal(t, ids[1:2], h.appliedIds(m.applied))
	assert.Equal(t, m.replays+1, h.replays, "AfterReplay runs on the error path")
	assert.Equal(t, []bool{true}, h.gaps, "the gap stays open")
	assert.Equal(t, f.addSeqOf(ids[1]), ctrl.MaxAddSeq())

	m = h.mark()
	_, err = f.deliver(o, ids[3])
	require.NoError(t, err)
	assert.Equal(t, ids[2:4], h.offered[m.offered:])
	assert.Equal(t, ids[2:4], h.appliedIds(m.applied))
	assert.Equal(t, []bool{true, false}, h.gaps)
	assert.Equal(t, f.addSeqOf(ids[3]), ctrl.MaxAddSeq())
	requireBlocks(t, o, 1, 2, 3, 4)
}

// An apply error mid shared-AddSeq batch persists the active window cursor and replays the remaining batch items on the next pass.
func TestReplay_ApplyErrorInsideSharedAddSeqBatchResumesWindow(t *testing.T) {
	f := newRealFixture(t)
	ids := f.authorN(5)
	f.store(ids[0])
	h := newHooks()
	ctrl := f.controller()
	o := f.load(h.config(ctrl))
	failApplies(ctrl, map[string]int{ids[2]: 1})

	m := h.mark()
	_, err := f.deliver(o, ids[1:4]...)
	require.ErrorContains(t, err, "apply "+ids[2])
	batchSeq := f.addSeqOf(ids[1])
	assert.Equal(t, ids[1:3], h.offered[m.offered:])
	assert.Equal(t, ids[1:2], h.appliedIds(m.applied))
	assert.Equal(t, []bool{true}, h.gaps)
	assert.Equal(t, f.addSeqOf(ids[0]), ctrl.MaxAddSeq(), "MaxAddSeq stays at the completed batch")
	require.NotNil(t, ctrl.ReplayWindow())
	assert.Equal(t, batchSeq, ctrl.ReplayWindow().Target)

	m = h.mark()
	_, err = f.deliver(o, ids[4])
	require.NoError(t, err)
	assert.Equal(t, ids[2:5], h.offered[m.offered:], "resumes from the failed item without re-offering ids[1]")
	assert.Equal(t, ids[2:5], h.appliedIds(m.applied))
	assert.Equal(t, []bool{true, false}, h.gaps)
	assert.Nil(t, ctrl.ReplayWindow())
	assert.Equal(t, f.addSeqOf(ids[4]), ctrl.MaxAddSeq())

	m = h.mark()
	require.NoError(t, o.ColdRestore(f.ctx))
	assert.Equal(t, m, h.mark())
	requireBlocks(t, o, 1, 2, 3, 4, 5)
}

func TestApplyClaimedBatch_SavepointIsolatesFailedItem(t *testing.T) {
	f := newRealFixture(t)
	ids := f.authorN(3)
	f.storeEach(ids...)
	h := newHooks()
	for _, id := range ids {
		h.hold[id] = true
	}
	ctrl := f.controller()
	o := f.load(h.config(ctrl))
	require.Len(t, h.parked, 3)

	detColl, err := f.sdkDB.Collection(f.ctx, "_test_detached")
	require.NoError(t, err)
	for _, p := range h.parked {
		require.NoError(t, detColl.UpsertOne(f.ctx, anyenc.MustParseJson(fmt.Sprintf(`{"id":%q}`, p.env.ChangeId))))
	}

	buildBatch := func() []ClaimedChange {
		out := make([]ClaimedChange, len(h.parked))
		for i, p := range h.parked {
			ch, derr := NewCodec().Decode(p.raw)
			require.NoError(t, derr)
			ch.SpaceId, ch.ObjectId, ch.ChangeId = p.env.SpaceId, p.env.ObjectId, p.env.ChangeId
			ch.AddSeq, ch.VersionId, ch.Timestamp = p.env.AddSeq, p.env.VersionId, p.env.Timestamp
			cid := ch.ChangeId
			out[i] = ClaimedChange{
				Change: ch,
				ClaimInTx: func(txCtx context.Context) (bool, error) {
					doc, ferr := detColl.FindId(txCtx, cid)
					if ferr != nil {
						return false, nil
					}
					if doc == nil {
						return false, nil
					}
					return true, detColl.DeleteId(txCtx, cid)
				},
			}
		}
		return out
	}

	failApplies(ctrl, map[string]int{ids[1]: 1})
	committed, berr := o.ApplyClaimedBatch(f.ctx, buildBatch())
	require.ErrorContains(t, berr, "disk")
	assert.Equal(t, 1, committed)
	assert.Equal(t, []string{ids[0]}, h.appliedIds(0))
	requireBlocks(t, o, 1)
	requireNoBlocks(t, o, 2, 3)

	// Failed item's savepoint rolled back its _detached delete and halted later items so strict updates cannot overtake it.
	_, err = detColl.FindId(f.ctx, ids[0])
	require.Error(t, err)
	doc1, err := detColl.FindId(f.ctx, ids[1])
	require.NoError(t, err)
	require.NotNil(t, doc1)
	doc2, err := detColl.FindId(f.ctx, ids[2])
	require.NoError(t, err)
	require.NotNil(t, doc2)

	committed, berr = o.ApplyClaimedBatch(f.ctx, buildBatch())
	require.NoError(t, berr)
	assert.Equal(t, 2, committed)
	assert.Equal(t, []string{ids[0], ids[1], ids[2]}, h.appliedIds(0))
	requireBlocks(t, o, 1, 2, 3)
}

func TestApplyClaimedBatch_CancelledStepEmitsNoEvent(t *testing.T) {
	f := newRealFixture(t)
	ids := f.authorN(4)
	f.storeEach(ids...)
	h := newHooks()
	for _, id := range ids {
		h.hold[id] = true
	}
	ctrl := f.controller()
	o := f.load(h.config(ctrl))
	require.Len(t, h.parked, 4)

	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	items := make([]ClaimedChange, len(h.parked))
	for i, p := range h.parked {
		ch, err := NewCodec().Decode(p.raw)
		require.NoError(t, err)
		ch.SpaceId, ch.ObjectId, ch.ChangeId = p.env.SpaceId, p.env.ObjectId, p.env.ChangeId
		ch.AddSeq, ch.VersionId, ch.Timestamp = p.env.AddSeq, p.env.VersionId, p.env.Timestamp
		idx := i
		items[i] = ClaimedChange{
			Change: ch,
			ClaimInTx: func(context.Context) (bool, error) {
				if idx == 2 {
					cancel()
					return false, context.Canceled
				}
				return true, nil
			},
		}
	}

	committed, err := o.ApplyClaimedBatch(ctx, items)
	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, 2, committed)
	assert.Equal(t, []string{ids[0], ids[1]}, h.appliedIds(0), "cancelled step and remaining steps emit no AfterApply event")
	requireBlocks(t, o, 1, 2)
	requireNoBlocks(t, o, 3, 4)
}

var errInjectedTopCommit = errors.New("object: injected top-level commit failure")

type failCommitDB struct {
	anystore.DB
	mu    sync.Mutex
	depth int
	armed bool
}

func (d *failCommitDB) setArmed(v bool) {
	d.mu.Lock()
	d.armed = v
	d.mu.Unlock()
}

type failCommitTx struct {
	anystore.WriteTx
	db   *failCommitDB
	fail bool
	done bool
}

func (d *failCommitDB) WriteTx(ctx context.Context) (anystore.WriteTx, error) {
	tx, err := d.DB.WriteTx(ctx)
	if err != nil {
		return nil, err
	}
	d.mu.Lock()
	top := d.depth == 0
	d.depth++
	fail := top && d.armed
	if fail {
		d.armed = false
	}
	d.mu.Unlock()
	return &failCommitTx{WriteTx: tx, db: d, fail: fail}, nil
}

func (t *failCommitTx) finishOnce() {
	if !t.done {
		t.done = true
		t.db.mu.Lock()
		t.db.depth--
		t.db.mu.Unlock()
	}
}

func (t *failCommitTx) Commit() error {
	t.finishOnce()
	if t.fail {
		_ = t.WriteTx.Rollback()
		return errInjectedTopCommit
	}
	return t.WriteTx.Commit()
}

func (t *failCommitTx) Rollback() error {
	t.finishOnce()
	return t.WriteTx.Rollback()
}

func TestReplayAndClaimedBatch_FailedCommitNotifiesNothing(t *testing.T) {
	f := newRealFixture(t)
	fdb := &failCommitDB{DB: f.sdkDB}
	f.sdkDB = fdb
	ids := f.authorN(4)
	f.store(ids...)

	h := newHooks()
	h.hold[ids[1]] = true
	var parkedIds []string
	cfg := h.config(f.controller())
	baseGate := cfg.Gate
	cfg.Gate = func(ctx context.Context, ch *crdt.Change, raw []byte) (GateVerdict, error) {
		v, err := baseGate(ctx, ch, raw)
		if v.Park {
			cid := ch.ChangeId
			v.OnParked = func(context.Context) { parkedIds = append(parkedIds, cid) }
		}
		return v, err
	}
	o := f.open(cfg)

	fdb.setArmed(true)
	require.ErrorIs(t, o.ColdRestore(f.ctx), errInjectedTopCommit)
	assert.Empty(t, h.appliedIds(0))
	assert.Empty(t, parkedIds)
	assert.Equal(t, uint64(0), o.Controller().MaxAddSeq())
	requireNoBlocks(t, o, 1, 2, 3, 4)

	h.parked = nil
	require.NoError(t, o.ColdRestore(f.ctx))
	assert.Equal(t, []string{ids[0], ids[2], ids[3]}, h.appliedIds(0))
	assert.Equal(t, []string{ids[1]}, parkedIds)
	requireBlocks(t, o, 1, 3, 4)

	// ApplyClaimedBatch also withholds AfterApply and rolls back state on top-level commit failure.
	require.Len(t, h.parked, 1)
	p := h.parked[0]
	ch, err := NewCodec().Decode(p.raw)
	require.NoError(t, err)
	ch.SpaceId, ch.ObjectId, ch.ChangeId = p.env.SpaceId, p.env.ObjectId, p.env.ChangeId
	ch.AddSeq, ch.VersionId, ch.Timestamp = p.env.AddSeq, p.env.VersionId, p.env.Timestamp
	claimed := []ClaimedChange{{Change: ch}}
	fdb.setArmed(true)
	n, err := o.ApplyClaimedBatch(f.ctx, claimed)
	require.Error(t, err)
	assert.Equal(t, 0, n)
	assert.Equal(t, []string{ids[0], ids[2], ids[3]}, h.appliedIds(0))
	requireNoBlocks(t, o, 2)

	n, err = o.ApplyClaimedBatch(f.ctx, claimed)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	assert.Equal(t, []string{ids[0], ids[2], ids[3], ids[1]}, h.appliedIds(0))
	requireBlocks(t, o, 1, 2, 3, 4)
}
