package object

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
)

// storeInboundN appends n peer changes sharing one addSeq, each
// creating record rec-<i>.
func storeInboundN(t *testing.T, o *Object, tree *fakeLocalWriteTree, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		payload, err := o.codec.Encode(new(setRecord(t, fmt.Sprintf("rec-%d", i), "name", fmt.Sprintf("v%d", i))))
		require.NoError(t, err)
		tree.stored = append(tree.stored, &objecttree.Change{
			Id:       fmt.Sprintf("ch-in-%d", i),
			OrderId:  fmt.Sprintf("a%09d", i),
			AddSeq:   7,
			Data:     payload,
			Identity: tree.root.Identity,
		})
	}
}

// A replay never applies a change while the storage cursor is open:
// the cursor holds a space db read connection, and the apply waits for
// the SDK db writer.
func TestReplay_AppliesWithCursorClosed(t *testing.T) {
	o, tree := newLocalWriteFixture(t, "blocks", &crdt.DefaultHandler{})
	storeInboundN(t, o, tree, 3)
	var order []string
	o.ctrl.SetApplyHook(func(_ context.Context, ch *crdt.Change, _ []string, _ *crdt.ApplyResult) error {
		order = append(order, ch.ChangeId)
		assert.False(t, tree.cursorOpen, "apply ran under the open cursor")
		return nil
	})

	require.NoError(t, o.Update(tree))
	assert.Equal(t, []string{"ch-in-0", "ch-in-1", "ch-in-2"}, order)
	assert.Equal(t, uint64(7), o.ctrl.MaxAddSeq())
	assert.False(t, o.applyGap)
	// Each change decoded from its own payload, not from the cursor's
	// reused buffer.
	requireRecords(t, o, map[string]string{"rec-0": "v0", "rec-1": "v1", "rec-2": "v2"})
}

// A replay whose context has ended stops reading the cursor, applies
// nothing and reports the gap.
func TestReplay_EndedContextStopsCursor(t *testing.T) {
	o, tree := newLocalWriteFixture(t, "blocks", &crdt.DefaultHandler{})
	storeInboundN(t, o, tree, 2)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	require.ErrorIs(t, o.ColdRestore(ctx), context.Canceled)
	assert.Nil(t, o.ctrl.Get(context.Background(), "blocks", "rec-0"))
	assert.True(t, o.applyGap)
}

// The cursor fails after yielding changes: they are applied and the
// cursor error is returned.
func TestReplay_CursorErrorAppliesBufferedChanges(t *testing.T) {
	o, tree := newLocalWriteFixture(t, "blocks", &crdt.DefaultHandler{})
	storeInboundN(t, o, tree, 2)
	tree.cursorErr = errors.New("cursor")

	require.ErrorContains(t, o.Update(tree), "cursor")
	requireRecords(t, o, map[string]string{"rec-0": "v0", "rec-1": "v1"})
	assert.True(t, o.applyGap)
}

// Both the cursor and an apply fail: the apply error, which halted the
// replay, is the one returned.
func TestReplay_ApplyErrorOutranksCursorError(t *testing.T) {
	o, tree := newLocalWriteFixture(t, "blocks", &crdt.DefaultHandler{})
	storeInboundN(t, o, tree, 2)
	tree.cursorErr = errors.New("cursor")
	o.ctrl.SetApplyHook(failOnce())

	require.ErrorContains(t, o.Update(tree), "apply ch-in-0")
	assert.Nil(t, o.ctrl.Get(context.Background(), "blocks", "rec-1"))
	assert.True(t, o.applyGap)
}

func TestReplay_IncompleteScanNeverSkipsLowerAddSeqTail(t *testing.T) {
	t.Run("fresh window", func(t *testing.T) {
		o, tree := newLocalWriteFixture(t, "blocks", &crdt.DefaultHandler{})
		addChange := func(id, ord string, seq uint64, recId, val string) {
			payload, err := o.codec.Encode(new(setRecord(t, recId, "name", val)))
			require.NoError(t, err)
			tree.stored = append(tree.stored, &objecttree.Change{
				Id: id, OrderId: ord, AddSeq: seq, Data: payload, Identity: tree.root.Identity,
			})
		}
		addChange("ch-a", "0001", 5, "rec-a", "va")
		addChange("ch-b", "0002", 10, "rec-b", "vb")
		addChange("ch-c", "0003", 2, "rec-c", "vc")

		tree.cursorErr = errors.New("no read key")
		tree.cursorErrAtId = "ch-c"
		require.ErrorContains(t, o.Update(tree), "no read key")
		requireRecords(t, o, map[string]string{"rec-a": "va", "rec-b": "vb"})
		assert.Zero(t, o.ctrl.MaxAddSeq(), "incomplete scan must not advance completed MaxAddSeq past unscanned tail")

		tree.cursorErr = nil
		tree.cursorErrAtId = ""
		require.NoError(t, o.Update(tree))
		requireRecords(t, o, map[string]string{"rec-a": "va", "rec-b": "vb", "rec-c": "vc"})
		assert.Equal(t, uint64(10), o.ctrl.MaxAddSeq())
		assert.Nil(t, o.ctrl.ReplayWindow())
	})

	t.Run("active window with afterWin", func(t *testing.T) {
		o, tree := newLocalWriteFixture(t, "blocks", &crdt.DefaultHandler{})
		addChange := func(id, ord string, seq uint64, recId, val string) {
			payload, err := o.codec.Encode(new(setRecord(t, recId, "name", val)))
			require.NoError(t, err)
			tree.stored = append(tree.stored, &objecttree.Change{
				Id: id, OrderId: ord, AddSeq: seq, Data: payload, Identity: tree.root.Identity,
			})
		}
		require.NoError(t, o.ctrl.AdvanceCursor(context.Background(), crdt.CursorPos{
			MaxAddSeq: 0,
			Window:    &crdt.ReplayWindow{Target: 10, OrderId: "0003"},
		}, nil))
		addChange("ch-b", "0005", 12, "rec-b", "vb")
		addChange("ch-c", "0006", 8, "rec-c", "vc")

		tree.cursorErr = errors.New("no read key")
		tree.cursorErrAtId = "ch-c"
		require.ErrorContains(t, o.Update(tree), "no read key")
		assert.Zero(t, o.ctrl.MaxAddSeq(), "incomplete scan must not close active window")

		tree.cursorErr = nil
		tree.cursorErrAtId = ""
		require.NoError(t, o.Update(tree))
		requireRecords(t, o, map[string]string{"rec-b": "vb", "rec-c": "vc"})
		assert.Equal(t, uint64(12), o.ctrl.MaxAddSeq())
		assert.Nil(t, o.ctrl.ReplayWindow())
	})
}

func TestReplay_CrossBatchOrderIdInversionAdvancesSuffixMin(t *testing.T) {
	o, tree := newLocalWriteFixture(t, "blocks", &crdt.DefaultHandler{})
	addChange := func(id, ord string, seq uint64, recId, val string) {
		payload, err := o.codec.Encode(new(setRecord(t, recId, "name", val)))
		require.NoError(t, err)
		tree.stored = append(tree.stored, &objecttree.Change{
			Id: id, OrderId: ord, AddSeq: seq, Data: payload, Identity: tree.root.Identity,
		})
	}
	addChange("ch-a", "0001", 10, "rec-a", "va")
	addChange("ch-b", "0002", 5, "rec-b", "vb")
	addChange("ch-c", "0003", 8, "rec-c", "vc")

	var calls int
	o.ctrl.SetApplyHook(func(_ context.Context, ch *crdt.Change, _ []string, _ *crdt.ApplyResult) error {
		calls++
		if calls == 3 {
			return errors.New("stop at ch-c")
		}
		return nil
	})
	require.ErrorContains(t, o.Update(tree), "stop at ch-c")
	assert.Equal(t, uint64(7), o.ctrl.MaxAddSeq(), "sufMin[2]-1 advances completed floor to 7")
	require.NotNil(t, o.ctrl.ReplayWindow())
	assert.Equal(t, crdt.ReplayWindow{Target: 10, OrderId: "0002"}, *o.ctrl.ReplayWindow())

	o.ctrl.SetApplyHook(nil)
	require.NoError(t, o.Update(tree))
	requireRecords(t, o, map[string]string{"rec-a": "va", "rec-b": "vb", "rec-c": "vc"})
	assert.Equal(t, uint64(10), o.ctrl.MaxAddSeq())
	assert.Nil(t, o.ctrl.ReplayWindow())
}

func TestReplay_RebuildPendingBlocksWritesAndFlagsGap(t *testing.T) {
	ctx := context.Background()
	o, tree := newLocalWriteFixture(t, "blocks", &crdt.DefaultHandler{})
	storeInboundN(t, o, tree, 1)

	require.NoError(t, o.ctrl.ResetForReindex(ctx, nil))
	require.False(t, o.ctrl.ReplayReady())

	require.NoError(t, o.Update(tree))
	assert.True(t, o.applyGap, "Update while !ReplayReady must record applyGap")
	assert.Nil(t, o.ctrl.Get(ctx, "blocks", "rec-0"))

	o.setApplyGap(false)
	require.NoError(t, o.Rebuild(tree))
	assert.True(t, o.applyGap, "Rebuild while !ReplayReady must record applyGap")

	_, err := o.LocalWrite(ctx, setRecord(t, "rec-w", "name", "vw"))
	require.ErrorContains(t, err, "rebuild pending")
	_, err = o.LocalSet(ctx, setRecord(t, "rec-l", "name", "vl"))
	require.ErrorContains(t, err, "rebuild pending")
	inj := setRecord(t, "rec-i", "name", "vi")
	inj.VersionId = "v-inj"
	_, err = o.InjectedSet(ctx, inj)
	require.ErrorContains(t, err, "rebuild pending")

	require.NoError(t, o.ctrl.MarkReindexWiped(ctx))
	require.True(t, o.ctrl.ReplayReady())
	o.setApplyGap(false)
	require.NoError(t, o.Update(tree))
	assert.True(t, o.applyGap, "Update leaves a change to the rebuild in flight")
	o.setApplyGap(false)
	require.NoError(t, o.Rebuild(tree))
	assert.True(t, o.applyGap, "Rebuild leaves a change to the rebuild in flight")
	assert.Nil(t, o.ctrl.Get(ctx, "blocks", "rec-0"))

	require.NoError(t, o.ColdRestore(ctx))
	assert.False(t, o.applyGap)
	requireRecords(t, o, map[string]string{"rec-0": "v0"})
}
