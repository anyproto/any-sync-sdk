package spaceobjects

import (
	"context"
	"fmt"
	"sort"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
)

// ltOnce is the probe count of ids each applied exactly once.
func ltOnce(ids []string) map[string]int {
	out := make(map[string]int, len(ids))
	for _, id := range ids {
		out[id] = 1
	}
	return out
}

func ltSorted(ids []string) []string {
	out := append([]string(nil), ids...)
	sort.Strings(out)
	return out
}

// ltExpectedTexts is each record's text after n history writes.
func ltExpectedTexts(n int) map[string]string {
	out := map[string]string{}
	for i := 0; i < n; i++ {
		out[ltRecords[i%len(ltRecords)]] = fmt.Sprintf("v%d", i)
	}
	return out
}

func ltHandlerVersions(t *testing.T, st *Store) map[string]int {
	t.Helper()
	hv, err := st.handlerVersions()
	require.NoError(t, err)
	return hv
}

// interrupt runs the version-2 load of objectId on db, cancels it inside
// the at-th synced apply, before that apply commits, and returns what it
// left on disk.
func (e *loadEnv) interrupt(t *testing.T, db, objectId string, at int) ltState {
	t.Helper()
	s := e.open(t, db, 2)
	ctx, cancel := context.WithCancel(e.ctx)
	defer cancel()
	e.probe.reset(at, cancel)
	_, err := s.st.Get(ctx, objectId)
	require.ErrorIs(t, err, context.Canceled)
	e.probe.reset(0, nil)
	mid := s.state(objectId)
	s.close()
	return mid
}

// A batch of ltBatchN changes shares one AddSeq; ltBatchK of them commit
// before an interruption.
const (
	ltBatchN = 8
	ltBatchK = 3
)

// ltGroupRecords is the records batch changes from..to-1 create, sorted.
func ltGroupRecords(from, to int) []string {
	var out []string
	for i := from; i < to; i++ {
		out = append(out, ltGroupRecord(i))
	}
	return ltSorted(out)
}

// ltRowIds is the sorted record ids of rows.
func ltRowIds(rows map[string]string) []string {
	var out []string
	for id := range rows {
		out = append(out, id)
	}
	return ltSorted(out)
}

// ltPick is rows restricted to ids.
func ltPick(rows map[string]string, ids []string) map[string]string {
	out := make(map[string]string, len(ids))
	for _, id := range ids {
		if raw, ok := rows[id]; ok {
			out[id] = raw
		}
	}
	return out
}

// ltDropGeneration drops the per-database generation id from a dump.
func ltDropGeneration(dump map[string][]map[string]any) {
	for _, doc := range dump[crdt.MetaCollectionName] {
		delete(doc, "gen")
	}
}

// ltAppliedSuffix asserts applies are the changes after the first k of
// ids, each once, and returns k.
func ltAppliedSuffix(t *testing.T, ids []string, applies map[string]int) int {
	t.Helper()
	k := len(ids) - len(applies)
	require.Greater(t, k, 0)
	require.Less(t, k, len(ids))
	assert.Equal(t, ltOnce(ids[k:]), applies)
	return k
}

// First restore: every change applied once, writer's rows, current versions, read state seeded.
func TestLoad_FirstRestore(t *testing.T) {
	env := newLoadEnv(t, "a")
	w := env.open(t, "writer", 1)
	objectId, ids := w.createWithHistory(6)
	head := w.get(objectId).Controller().MaxAddSeq()
	written := w.state(objectId).rows
	w.close()

	r := env.open(t, "reader", 1)
	samples := env.probe.sampleRebuilding(r.st, objectId)
	r.get(objectId)
	applies, _ := env.probe.snapshot()
	assert.Equal(t, ltOnce(ids), applies)
	assert.NotEmpty(t, samples())
	assert.NotContains(t, samples(), true, "not a rebuild")

	st := r.state(objectId)
	assert.Equal(t, ltNormalize(t, written), ltNormalize(t, st.rows))
	assert.Equal(t, ltExpectedTexts(6), ltTexts(t, st.rows))
	assert.Equal(t, head, st.addSeq)
	assert.Equal(t, ltHandlerVersions(t, r.st), st.versions)
	assert.False(t, st.pendingLeaves)

	seeded, unread := r.readState(objectId)
	assert.True(t, seeded)
	assert.Empty(t, unread, "history present at first sight counts read")
}

// Warm reopen: nothing applied; rows, _meta, history index and read state unchanged.
func TestLoad_WarmReopen(t *testing.T) {
	env := newLoadEnv(t, "a")
	w := env.open(t, "writer", 1)
	objectId, _ := w.createWithHistory(6)
	w.close()
	r := env.open(t, "reader", 1)
	r.get(objectId)
	before := r.state(objectId)
	historyBefore := r.historyChangeIds(objectId)
	seededBefore, unreadBefore := r.readState(objectId)
	r.close()

	r = env.open(t, "reader", 1)
	r.get(objectId)
	_, total := env.probe.snapshot()
	assert.Zero(t, total)
	assert.Equal(t, before, r.state(objectId))
	assert.Equal(t, historyBefore, r.historyChangeIds(objectId))
	seeded, unread := r.readState(objectId)
	assert.Equal(t, seededBefore, seeded)
	assert.Equal(t, unreadBefore, unread)
}

// Stale rebuild: fresh rows, local values back, history collection dropped, stale, _meta finished, read state kept.
func TestLoad_StaleRebuild(t *testing.T) {
	env := newLoadEnv(t, "a")
	setup := ltRebuildSetup(t, env, "subject")
	id := setup.objectId

	ref := env.open(t, "reference", 2)
	ref.get(id)
	fresh := ref.state(id).rows
	ref.close()

	s := env.open(t, "subject", 2)
	samples := env.probe.sampleRebuilding(s.st, id)
	s.get(id)
	applies, _ := env.probe.snapshot()
	assert.Equal(t, ltOnce(setup.changeIds), applies)
	assert.NotEmpty(t, samples())
	assert.NotContains(t, samples(), false, "rebuilding for the whole replay")
	assert.False(t, s.st.Rebuilding(id))

	st := s.state(id)
	assert.Equal(t, ltNormalize(t, fresh, ltPin), ltNormalize(t, st.rows, ltPin))
	assert.Equal(t, 7, ltPinOf(t, st.rows, "r0"))
	assert.Equal(t, -1, ltPinOf(t, st.rows, "r1"))
	assert.Equal(t, 9, ltPinOf(t, st.rows, "r2"))
	assert.False(t, st.historyColl)
	assert.True(t, st.stale)
	assert.False(t, st.pendingLeaves)
	assert.Equal(t, ltHandlerVersions(t, s.st), st.versions)
	assert.Equal(t, 2, st.versions[ltDataset])
	assert.Equal(t, setup.head, st.addSeq)

	seeded, unread := s.readState(id)
	assert.True(t, seeded)
	assert.Equal(t, setup.unread, unread, "the replay tracks nothing")
}

// Resumed rebuild: replays only past the persisted watermark and ends on a clean rebuild's rows, local values restored once.
func TestLoad_ResumedRebuild(t *testing.T) {
	env := newLoadEnv(t, "a")
	setup := ltRebuildSetup(t, env, "clean", "subject")
	id := setup.objectId

	c := env.open(t, "clean", 2)
	c.get(id)
	clean := c.state(id)
	c.close()

	mid := env.interrupt(t, "subject", id, 5)
	assert.True(t, mid.pendingLeaves)
	assert.Greater(t, mid.addSeq, uint64(0))
	assert.Less(t, mid.addSeq, setup.head)
	assert.NotEmpty(t, mid.rows)
	assert.NotEqual(t, ltTexts(t, clean.rows), ltTexts(t, mid.rows), "rows part-built")
	assert.False(t, mid.historyColl)
	assert.False(t, mid.stale)

	s := env.open(t, "subject", 2)
	assert.Equal(t, ltHandlerVersions(t, s.st), mid.versions, "the next load resumes, not restarts")
	samples := env.probe.sampleRebuilding(s.st, id)
	s.get(id)
	applies, _ := env.probe.snapshot()
	ltAppliedSuffix(t, setup.changeIds, applies)
	assert.NotEmpty(t, samples())
	assert.NotContains(t, samples(), false, "rebuilding for the whole replay")
	assert.False(t, s.st.Rebuilding(id))

	st := s.state(id)
	// A second restore would move the local fields' versions.
	assert.Equal(t, ltNormalize(t, clean.rows), ltNormalize(t, st.rows))
	assert.Equal(t, 7, ltPinOf(t, st.rows, "r0"))
	assert.Equal(t, 9, ltPinOf(t, st.rows, "r2"))
	assert.False(t, st.pendingLeaves)
	assert.True(t, st.stale)
	assert.Equal(t, ltHandlerVersions(t, s.st), st.versions)
	assert.Equal(t, setup.head, st.addSeq)

	seeded, unread := s.readState(id)
	assert.True(t, seeded)
	assert.Equal(t, setup.unread, unread, "the replay tracks nothing")
}

// Changes stored past the watermark: each applied once, indexed, stale mark kept, tracked unread.
func TestLoad_ChangesPastWatermark(t *testing.T) {
	env := newLoadEnv(t, "a")
	w := env.open(t, "writer", 1)
	objectId, _ := w.createWithHistory(6)
	w.close()
	r := env.open(t, "reader", 1)
	r.get(objectId)
	staleBefore := r.state(objectId).stale
	r.close()

	w = env.open(t, "writer", 1)
	obj := w.get(objectId)
	more := w.appendHistory(obj, 6, 4)
	head := obj.Controller().MaxAddSeq()
	w.close()

	r = env.open(t, "reader", 1)
	samples := env.probe.sampleRebuilding(r.st, objectId)
	r.get(objectId)
	applies, _ := env.probe.snapshot()
	assert.Equal(t, ltOnce(more), applies)
	assert.NotContains(t, samples(), true)

	st := r.state(objectId)
	assert.Equal(t, ltExpectedTexts(10), ltTexts(t, st.rows))
	assert.Equal(t, head, st.addSeq)
	assert.Subset(t, r.historyChangeIds(objectId), more)
	assert.Equal(t, staleBefore, st.stale)

	seeded, unread := r.readState(objectId)
	assert.True(t, seeded)
	assert.Equal(t, ltSorted(more), unread)
}

// Tree from another device: root-only at open and seeded there; history then lands as one live batch, indexed and unread.
func TestLoad_TreeFromPeer(t *testing.T) {
	a := newLoadEnv(t, "a")
	b := newLoadEnv(t, "b")
	require.Equal(t, a.spaceId, b.spaceId)
	w := a.open(t, "writer", 1)
	objectId, ids := w.createWithHistory(6)
	written := w.state(objectId).rows
	w.close()
	payload := a.treePayload(t, objectId)
	require.Len(t, payload.Changes, len(ids))

	r := b.open(t, "reader", 1)
	b.probe.reset(0, nil)
	obj, err := r.st.PutTreeFromPayload(b.ctx, payload)
	require.NoError(t, err)
	_, total := b.probe.snapshot()
	assert.Zero(t, total, "the put stores the root only")
	assert.Zero(t, obj.Controller().MaxAddSeq())
	seeded, unread := r.readState(objectId)
	assert.True(t, seeded)
	assert.Empty(t, unread)

	b.deliver(t, obj, payload)
	applies, _ := b.probe.snapshot()
	assert.Equal(t, ltOnce(ids), applies)
	st := r.state(objectId)
	assert.Equal(t, ltTexts(t, written), ltTexts(t, st.rows))
	assert.Equal(t, ltSorted(ids), r.historyChangeIds(objectId))
	assert.False(t, st.stale)
	seeded, unread = r.readState(objectId)
	assert.True(t, seeded)
	assert.Equal(t, ltSorted(ids), unread, "the seed covered the root only")
}

// Current behavior: the tree-open listener replay writes per-change history rows before the first-replay skip is set.
func TestLoad_HistoryIndexedAtTreeOpen(t *testing.T) {
	t.Run("first restore", func(t *testing.T) {
		env := newLoadEnv(t, "a")
		w := env.open(t, "writer", 1)
		objectId, ids := w.createWithHistory(6)
		w.close()
		r := env.open(t, "reader", 1)
		r.get(objectId)
		assert.Equal(t, ltSorted(ids), r.historyChangeIds(objectId))
		assert.False(t, r.state(objectId).stale)
	})
	t.Run("resumed rebuild", func(t *testing.T) {
		env := newLoadEnv(t, "a")
		setup := ltRebuildSetup(t, env, "subject")
		env.interrupt(t, "subject", setup.objectId, 5)
		s := env.open(t, "subject", 2)
		s.get(setup.objectId)
		applies, _ := env.probe.snapshot()
		k := ltAppliedSuffix(t, setup.changeIds, applies)
		assert.Equal(t, ltSorted(setup.changeIds[k:]), s.historyChangeIds(setup.objectId))
		assert.True(t, s.state(setup.objectId).stale)
	})
}

// Agreed behavior: the first replay of a load writes no per-change history rows and marks the object stale.
func TestLoad_FirstReplaySkipsHistoryIndex(t *testing.T) {
	t.Skip("waits for the removal of the replay the tree listener runs at tree open")
	t.Run("first restore", func(t *testing.T) {
		env := newLoadEnv(t, "a")
		w := env.open(t, "writer", 1)
		objectId, _ := w.createWithHistory(6)
		w.close()
		r := env.open(t, "reader", 1)
		r.get(objectId)
		st := r.state(objectId)
		assert.Zero(t, st.historyRows)
		assert.True(t, st.stale)
	})
	t.Run("resumed rebuild", func(t *testing.T) {
		env := newLoadEnv(t, "a")
		setup := ltRebuildSetup(t, env, "subject")
		env.interrupt(t, "subject", setup.objectId, 5)
		s := env.open(t, "subject", 2)
		s.get(setup.objectId)
		st := s.state(setup.objectId)
		assert.Zero(t, st.historyRows)
		assert.True(t, st.stale)
	})
}

// Current behavior: a load interrupted inside a batch sharing one AddSeq loses the rest of the batch for good.
func TestLoad_InterruptedInsideSharedAddSeqBatch(t *testing.T) {
	t.Run("stale rebuild", func(t *testing.T) {
		g := ltGroupSetup(t, ltBatchN, "clean", "cancelled", "killed")
		env, id := g.env, g.objectId
		c := env.open(t, "clean", 2)
		c.get(id)
		clean := c.state(id)
		c.close()
		require.Equal(t, ltGroupRecords(0, ltBatchN), ltRowIds(clean.rows))

		mid := env.interrupt(t, "cancelled", id, ltBatchK+1)
		assert.Equal(t, ltGroupRecords(0, ltBatchK), ltRowIds(mid.rows))
		assert.Equal(t, g.addSeq, mid.addSeq, "the batch's first commit moves the watermark past the whole batch")
		assert.True(t, mid.pendingLeaves)
		assert.False(t, mid.stale)

		// A process killed inside the same apply leaves the same database.
		env = env.killedLoad(t, ltKill{DB: "killed", ObjectId: id, Version: 2, At: ltBatchK + 1})
		cancelled, killed := env.dumpDB(t, "cancelled"), env.dumpDB(t, "killed")
		ltDropGeneration(cancelled)
		ltDropGeneration(killed)
		assert.Equal(t, cancelled, killed)

		for _, db := range []string{"cancelled", "killed"} {
			s := env.open(t, db, 2)
			s.get(id)
			applies, _ := env.probe.snapshot()
			assert.Empty(t, applies, db)
			st := s.state(id)
			assert.Equal(t, ltGroupRecords(0, ltBatchK), ltRowIds(st.rows), db)
			assert.Equal(t, ltPick(ltNormalize(t, clean.rows), ltGroupRecords(0, ltBatchK)), ltNormalize(t, st.rows), db)
			assert.Equal(t, g.addSeq, st.addSeq, db)
			assert.Equal(t, ltHandlerVersions(t, s.st), st.versions, db)
			assert.False(t, st.pendingLeaves, db)
			assert.True(t, st.stale, db)
			assert.False(t, st.historyColl, db)
			s.close()

			s = env.open(t, db, 2)
			s.get(id)
			applies, _ = env.probe.snapshot()
			assert.Empty(t, applies, db)
			assert.Equal(t, st, s.state(id), db)
			s.close()
		}
	})
	t.Run("first restore", func(t *testing.T) {
		g := ltGroupSetup(t, ltBatchN, "clean")
		env, id := g.env, g.objectId
		c := env.open(t, "clean", 1)
		clean := c.state(id)
		c.close()

		// The tree-open replay runs on a context no load cancels; only a kill interrupts it.
		env = env.killedLoad(t, ltKill{DB: "subject", ObjectId: id, Version: 1, At: ltBatchK + 1})
		s := env.open(t, "subject", 1)
		mid := s.state(id)
		assert.Equal(t, ltGroupRecords(0, ltBatchK), ltRowIds(mid.rows))
		assert.Equal(t, g.addSeq, mid.addSeq)
		seeded, _ := s.readState(id)
		assert.False(t, seeded)

		s.get(id)
		applies, _ := env.probe.snapshot()
		assert.Empty(t, applies)
		st := s.state(id)
		assert.Equal(t, mid, st)
		assert.Equal(t, ltPick(ltNormalize(t, clean.rows), ltGroupRecords(0, ltBatchK)), ltNormalize(t, st.rows))
		assert.Equal(t, ltHandlerVersions(t, s.st), st.versions)
		assert.Equal(t, ltSorted(g.changeIds[:ltBatchK]), s.historyChangeIds(id))
		assert.False(t, st.stale, "the partial history index carries no stale mark")
		seeded, unread := s.readState(id)
		assert.True(t, seeded)
		assert.Empty(t, unread, "seeded at heads, past the lost changes")
		s.close()

		s = env.open(t, "subject", 1)
		s.get(id)
		applies, _ = env.probe.snapshot()
		assert.Empty(t, applies)
		assert.Equal(t, st, s.state(id))
	})
}

// Agreed behavior: a load interrupted inside a batch sharing one AddSeq applies the rest of the batch once on the next load.
func TestLoad_InterruptedBatchReplaysTheRest(t *testing.T) {
	t.Skip("waits for the replay cursor")
	t.Run("stale rebuild", func(t *testing.T) {
		g := ltGroupSetup(t, ltBatchN, "clean", "subject")
		env, id := g.env, g.objectId
		c := env.open(t, "clean", 2)
		c.get(id)
		clean := c.state(id)
		c.close()

		env.interrupt(t, "subject", id, ltBatchK+1)
		s := env.open(t, "subject", 2)
		s.get(id)
		applies, _ := env.probe.snapshot()
		assert.Equal(t, ltOnce(g.changeIds[ltBatchK:]), applies)
		st := s.state(id)
		assert.Equal(t, ltNormalize(t, clean.rows), ltNormalize(t, st.rows))
		assert.Equal(t, g.addSeq, st.addSeq)
		assert.False(t, st.pendingLeaves)
	})
	t.Run("first restore", func(t *testing.T) {
		g := ltGroupSetup(t, ltBatchN, "clean")
		env, id := g.env, g.objectId
		c := env.open(t, "clean", 1)
		clean := c.state(id)
		c.close()

		env = env.killedLoad(t, ltKill{DB: "subject", ObjectId: id, Version: 1, At: ltBatchK + 1})
		s := env.open(t, "subject", 1)
		s.get(id)
		applies, _ := env.probe.snapshot()
		assert.Equal(t, ltOnce(g.changeIds[ltBatchK:]), applies)
		st := s.state(id)
		assert.Equal(t, ltNormalize(t, clean.rows), ltNormalize(t, st.rows))
		assert.Equal(t, g.addSeq, st.addSeq)
	})
}
