package spaceobjects

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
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
	out := slices.Clone(ids)
	slices.Sort(out)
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
	return map[string]int{ltDataset: hv[ltDataset]}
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
	// The loader runs here: a cache load does not end with its caller.
	_, err := s.st.load(ctx, objectId, loadInput{})
	require.ErrorIs(t, err, context.Canceled)
	e.probe.reset(0, nil)
	mid := s.state(objectId)
	s.close()
	return mid
}

// A batch of ltBatchN changes shares one AddSeq; one ReplayBatchChunk of them
// commits its WriteTx before an interruption hits the next chunk.
const (
	ltBatchK = object.ReplayBatchChunk
	ltBatchN = ltBatchK + 6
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
	assert.True(t, mid.stale)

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

// Agreed behavior: the first replay of a load writes no per-change history rows and marks the object stale.
func TestLoad_FirstReplaySkipsHistoryIndex(t *testing.T) {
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

// Agreed behavior: a load interrupted inside a batch sharing one AddSeq applies the rest of the batch once on the next load.
func TestLoad_InterruptedBatchReplaysTheRest(t *testing.T) {
	t.Run("stale rebuild", func(t *testing.T) {
		g := ltGroupSetup(t, ltBatchN, "clean", "subject", "killed")
		env, id := g.env, g.objectId
		c := env.open(t, "clean", 2)
		c.get(id)
		clean := c.state(id)
		c.close()

		mid := env.interrupt(t, "subject", id, ltBatchK+1)
		assert.Equal(t, ltGroupRecords(0, ltBatchK), ltRowIds(mid.rows))
		assert.Zero(t, mid.addSeq, "completed AddSeq watermark stays at 0 until the shared-AddSeq window closes")
		assert.True(t, mid.pendingLeaves)

		env = env.killedLoad(t, ltKill{DB: "killed", ObjectId: id, Version: 2, At: ltBatchK + 1})
		cancelled, killed := env.dumpDB(t, "subject"), env.dumpDB(t, "killed")
		ltDropGeneration(cancelled)
		ltDropGeneration(killed)
		assert.Equal(t, cancelled, killed)

		for _, db := range []string{"subject", "killed"} {
			s := env.open(t, db, 2)
			s.get(id)
			applies, _ := env.probe.snapshot()
			assert.Equal(t, ltOnce(g.changeIds[ltBatchK:]), applies, db)
			st := s.state(id)
			assert.Equal(t, ltNormalize(t, clean.rows), ltNormalize(t, st.rows), db)
			assert.Equal(t, g.addSeq, st.addSeq, db)
			assert.False(t, st.pendingLeaves, db)
			assert.False(t, st.historyColl, db)
			assert.True(t, st.stale, db)
			assert.Equal(t, ltHandlerVersions(t, s.st), st.versions, db)
			s.close()

			// Third load applies nothing and keeps identical state.
			s = env.open(t, db, 2)
			s.get(id)
			_, total := env.probe.snapshot()
			assert.Zero(t, total, db)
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

		env = env.killedLoad(t, ltKill{DB: "subject", ObjectId: id, Version: 1, At: ltBatchK + 1})
		s := env.open(t, "subject", 1)
		mid := s.state(id)
		assert.Equal(t, ltGroupRecords(0, ltBatchK), ltRowIds(mid.rows))
		assert.Zero(t, mid.addSeq)
		assert.Zero(t, mid.historyRows)
		assert.True(t, mid.stale)

		s.get(id)
		applies, _ := env.probe.snapshot()
		assert.Equal(t, ltOnce(g.changeIds[ltBatchK:]), applies)
		st := s.state(id)
		assert.Equal(t, ltNormalize(t, clean.rows), ltNormalize(t, st.rows))
		assert.Equal(t, g.addSeq, st.addSeq)
		assert.False(t, st.historyColl)
		assert.True(t, st.stale)
		assert.Equal(t, ltHandlerVersions(t, s.st), st.versions)
		seeded, unread := s.readState(id)
		assert.True(t, seeded)
		assert.Empty(t, unread)
		s.close()

		s = env.open(t, "subject", 1)
		s.get(id)
		_, total := env.probe.snapshot()
		assert.Zero(t, total)
		assert.Equal(t, st, s.state(id))
		s.close()
	})
}

func TestLoad_UnwipedRebuildAlwaysWipesOnResume(t *testing.T) {
	env := newLoadEnv(t, "a")
	setup := ltRebuildSetup(t, env, "clean", "subject")
	id := setup.objectId

	c := env.open(t, "clean", 2)
	c.get(id)
	clean := c.state(id)
	c.close()

	// Simulate a crash after ResetForReindex committed (rp=true, rw=false) and after
	// hv was already stamped to 2, before wipeMaterialized ran — leaving a bogus row on disk.
	s := env.open(t, "subject", 2)
	ctrl, err := s.st.newController(env.ctx, id)
	require.NoError(t, err)
	leaves, err := s.st.captureLocalLeaves(env.ctx, id, ctrl)
	require.NoError(t, err)
	require.NoError(t, ctrl.ResetForReindex(env.ctx, leaves))
	metaColl, err := s.db.Collection(env.ctx, crdt.MetaCollectionName)
	require.NoError(t, err)
	require.NoError(t, ctrl.PersistMeta(env.ctx, metaColl))
	coll, err := s.db.Collection(env.ctx, id+"_"+ltDataset)
	require.NoError(t, err)
	require.NoError(t, coll.UpsertOne(env.ctx, anyenc.MustParseJson(`{"id":"ghost","text":"unwiped"}`)))
	s.close()

	// Next load sees len(stale)==0 && ReindexPending() && !ReindexWiped(): must wipe "ghost" and rebuild cleanly.
	s = env.open(t, "subject", 2)
	s.get(id)
	st := s.state(id)
	assert.NotContains(t, st.rows, "ghost")
	assert.Equal(t, ltNormalize(t, clean.rows), ltNormalize(t, st.rows))
	assert.False(t, st.pendingLeaves)
	s.close()
}
