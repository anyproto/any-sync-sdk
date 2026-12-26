package spaceobjects

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/treestorage"
	"github.com/anyproto/any-sync/commonspace/objecttreebuilder"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/handler"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/readstate"
	"github.com/anyproto/any-sync-sdk/internal/subscribe"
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
	// hv was already stamped to 2, before the wipe ran — leaving a bogus row on disk.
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

const (
	ltSecondDataset     = "lt_second"
	ltSecondDataVersion = "lt-second-v1"
)

// ltSecondTypes adds a second tracked dataset to the fixture's.
func ltSecondTypes(version int, probe *ltProbe) []handler.Type {
	second := ltTypes(1, probe)[0]
	second.Id, second.Name = "loadtest-second", "Second"
	second.Datasets[0].Name = ltSecondDataset
	second.Datasets[0].DataVersion = ltSecondDataVersion
	return append(ltTypes(version, probe), second)
}

// unreadScansDB counts the scans of the unread set a store runs.
type unreadScansDB struct {
	anystore.DB
	scans atomic.Int64
}

func (d *unreadScansDB) Collection(ctx context.Context, name string, opts ...anystore.CollectionOptions) (anystore.Collection, error) {
	coll, err := d.DB.Collection(ctx, name, opts...)
	if err != nil || name != readstate.UnreadCollectionName {
		return coll, err
	}
	return &unreadScansColl{Collection: coll, db: d}, nil
}

type unreadScansColl struct {
	anystore.Collection
	db *unreadScansDB
}

func (c *unreadScansColl) Find(filter any) anystore.Query {
	c.db.scans.Add(1)
	return c.Collection.Find(filter)
}

// writeSecond stores one synced change of the second dataset.
func (s *loadSession) writeSecond(obj *object.Object, record string) string {
	s.t.Helper()
	a := &anyenc.Arena{}
	res, err := obj.LocalWrite(s.env.ctx, crdt.Change{
		Dataset:     ltSecondDataset,
		DataVersion: ltSecondDataVersion,
		Records: []crdt.RecordChange{{Id: record, Upsert: true, Ops: []crdt.Op{
			{Type: crdt.OpSet, Path: []string{ltText}, Payload: a.NewString("second " + record)},
		}}},
	})
	require.NoError(s.t, err)
	require.Empty(s.t, res.Rejections)
	return res.ChangeId
}

// remove stores one synced delete of a record of the first dataset.
func (s *loadSession) remove(obj *object.Object, record string) string {
	s.t.Helper()
	res, err := obj.LocalWrite(s.env.ctx, crdt.Change{Dataset: ltDataset, DataVersion: ltDataVersion,
		Records: []crdt.RecordChange{{Id: record, Ops: []crdt.Op{{Type: crdt.OpDelete}}}}})
	require.NoError(s.t, err)
	require.Empty(s.t, res.Rejections)
	return res.ChangeId
}

// cut loads objectId and cancels the load inside its at-th synced apply.
// The sweep is off: it would run a cut rebuild again at once.
func (s *loadSession) cut(objectId string, at int) {
	s.t.Helper()
	s.st.stopSweep()
	ctx, cancel := context.WithCancel(s.env.ctx)
	defer cancel()
	s.env.probe.reset(at, cancel)
	_, err := s.st.load(ctx, objectId, loadInput{})
	require.ErrorIs(s.t, err, context.Canceled)
	s.env.probe.reset(0, nil)
}

func (s *loadSession) unreadCounts(objectId string) map[string]int {
	s.t.Helper()
	counts, err := s.st.ReadState().Counts(s.env.ctx, objectId)
	require.NoError(s.t, err)
	return counts
}

// ltParked is a device whose older build read an object's first changes
// and parked two changes of a dataset it lacked.
type ltParked struct {
	env      *loadEnv
	objectId string
	first    []string
	second   []string
}

func ltParkedSetup(t *testing.T) ltParked {
	t.Helper()
	a, b := newLoadEnv(t, "a"), newLoadEnv(t, "b")
	w := a.openTypes(t, "live", ltSecondTypes(1, a.probe))
	objectId, first := w.createWithHistory(2)

	old := b.open(t, "live", 1)
	obj, err := old.st.PutTreeFromPayload(b.ctx, a.treePayload(t, objectId))
	require.NoError(t, err)
	b.deliver(t, obj, a.treePayload(t, objectId))
	_, unread := old.readState(objectId)
	require.Equal(t, ltSorted(first), unread)
	second := []string{w.writeSecond(w.get(objectId), "s1"), w.writeSecond(w.get(objectId), "s2")}
	b.deliver(t, obj, a.treePayload(t, objectId))
	require.Len(t, countDetached(t, b.ctx, old.st), 2)
	_, unread = old.readState(objectId)
	require.Equal(t, ltSorted(first), unread, "a parked change is not unread yet")
	old.close()
	return ltParked{env: b, objectId: objectId, first: first, second: second}
}

// Changes stored past the watermark are unread after the load, rebuild or not.
func TestLoad_RebuildTracksChangesPastTheWatermark(t *testing.T) {
	for _, version := range []int{1, 2} {
		t.Run(fmt.Sprintf("handler version %d", version), func(t *testing.T) {
			env := newLoadEnv(t, "a")
			w := env.open(t, "writer", 1)
			objectId, _ := w.createWithHistory(6)
			w.close()
			r := env.open(t, "reader", 1)
			r.get(objectId)
			seeded, unread := r.readState(objectId)
			require.True(t, seeded)
			require.Empty(t, unread)
			r.close()

			w = env.open(t, "writer", 1)
			more := w.appendHistory(w.get(objectId), 6, 4)
			w.close()

			r = env.open(t, "reader", version)
			r.get(objectId)
			assert.Equal(t, ltExpectedTexts(10), ltTexts(t, r.state(objectId).rows))
			_, unread = r.readState(objectId)
			assert.Equal(t, ltSorted(more), unread)
			assert.Equal(t, map[string]int{"note": len(more)}, r.unreadCounts(objectId))
		})
	}
}

// Changes an older build parked are unread once the dataset is here,
// whether a drain or a rebuild applies them.
func TestLoad_RebuildTracksParkedChanges(t *testing.T) {
	for _, version := range []int{1, 2} {
		for _, drainFirst := range []bool{false, true} {
			t.Run(fmt.Sprintf("handler version %d, drain first %v", version, drainFirst), func(t *testing.T) {
				p := ltParkedSetup(t)
				r := p.env.openTypes(t, "live", ltSecondTypes(version, p.env.probe))
				if drainFirst {
					require.NoError(t, r.st.Drain(p.env.ctx))
					r.get(p.objectId)
				} else {
					r.get(p.objectId)
					require.NoError(t, r.st.Drain(p.env.ctx))
				}
				require.Empty(t, countDetached(t, p.env.ctx, r.st))
				coll, err := r.db.OpenCollection(p.env.ctx, p.objectId+"_"+ltSecondDataset)
				require.NoError(t, err)
				require.Len(t, r.docs(coll), 2)
				_, unread := r.readState(p.objectId)
				assert.Equal(t, ltSorted(slices.Concat(p.first, p.second)), unread)
				assert.Equal(t, map[string]int{"note": 4}, r.unreadCounts(p.objectId))
			})
		}
	}
}

// A delete stored past the watermark clears the unread message it deletes.
func TestLoad_RebuildClearsADeletedUnreadMessage(t *testing.T) {
	for _, version := range []int{1, 2} {
		t.Run(fmt.Sprintf("handler version %d", version), func(t *testing.T) {
			env := newLoadEnv(t, "a")
			w := env.open(t, "writer", 1)
			objectId, _ := w.createWithHistory(3)
			w.close()
			r := env.open(t, "reader", 1)
			r.get(objectId)
			r.close()

			w = env.open(t, "writer", 1)
			msg := w.write(w.get(objectId), "m1", "hello")
			w.close()
			r = env.open(t, "reader", 1)
			r.get(objectId)
			_, unread := r.readState(objectId)
			require.Equal(t, []string{msg}, unread)
			r.close()

			w = env.open(t, "writer", 1)
			w.remove(w.get(objectId), "m1")
			w.close()

			r = env.open(t, "reader", version)
			r.get(objectId)
			_, unread = r.readState(objectId)
			assert.NotContains(t, unread, msg)
		})
	}
}

// The test classifier tracks deletes, so an applied delete is unread
// itself. A rebuild that replays it keeps that entry.
func TestLoad_RebuildKeepsAnUnreadDelete(t *testing.T) {
	env := newLoadEnv(t, "a")
	w := env.open(t, "writer", 1)
	objectId, _ := w.createWithHistory(3)
	r := env.open(t, "reader", 1)
	r.get(objectId)
	r.close()
	del := w.remove(w.get(objectId), ltRecords[1])
	w.close()
	r = env.open(t, "reader", 1)
	r.get(objectId)
	_, unread := r.readState(objectId)
	require.Equal(t, []string{del}, unread)
	r.close()

	r = env.open(t, "reader", 2)
	r.get(objectId)
	_, unread = r.readState(objectId)
	assert.Equal(t, []string{del}, unread)
	assert.Equal(t, map[string]int{"note": 1}, r.unreadCounts(objectId))
}

// Two datasets of one object hold a record under the same id. A delete in
// one keeps the other's unread record.
func TestLoad_DeleteKeepsAnUnreadRecordOfAnotherDataset(t *testing.T) {
	env := newLoadEnv(t, "a")
	w := env.openTypes(t, "writer", ltSecondTypes(1, env.probe))
	objectId, _ := w.createWithHistory(1)
	r := env.openTypes(t, "reader", ltSecondTypes(1, env.probe))
	r.get(objectId)
	r.close()
	obj := w.get(objectId)
	w.write(obj, "m1", "x")
	other := w.writeSecond(obj, "m1")
	del := w.remove(obj, "m1")
	w.close()

	r = env.openTypes(t, "reader", ltSecondTypes(1, env.probe))
	r.get(objectId)
	_, unread := r.readState(objectId)
	assert.Equal(t, ltSorted([]string{del, other}), unread)
	assert.Equal(t, map[string]int{"note": 2}, r.unreadCounts(objectId))
}

// Two datasets of one object hold a record under the same id. A rebuild
// that replays the delete in one keeps the other's unread record.
func TestLoad_RebuildKeepsAnUnreadRecordOfAnotherDataset(t *testing.T) {
	env := newLoadEnv(t, "a")
	w := env.openTypes(t, "writer", ltSecondTypes(1, env.probe))
	objectId, _ := w.createWithHistory(1)
	r := env.openTypes(t, "reader", ltSecondTypes(1, env.probe))
	r.get(objectId)
	r.close()
	obj := w.get(objectId)
	w.write(obj, "m1", "x")
	del := w.remove(obj, "m1")
	other := w.writeSecond(obj, "m1")
	w.close()
	r = env.openTypes(t, "reader", ltSecondTypes(1, env.probe))
	r.get(objectId)
	_, unread := r.readState(objectId)
	require.Equal(t, ltSorted([]string{del, other}), unread)
	r.close()

	r = env.openTypes(t, "reader", ltSecondTypes(2, env.probe))
	r.get(objectId)
	_, unread = r.readState(objectId)
	assert.Equal(t, ltSorted([]string{del, other}), unread)
	assert.Equal(t, map[string]int{"note": 2}, r.unreadCounts(objectId))
}

// A rebuild replays every delete the object has applied. It reads the
// object's unread records once, not once per delete.
func TestLoad_RebuildReadsTheUnreadRecordsOnce(t *testing.T) {
	const deletes = 40
	env := newLoadEnv(t, "a")
	w := env.open(t, "writer", 1)
	objectId, _ := w.createWithHistory(1)
	obj := w.get(objectId)
	for i := range deletes {
		w.write(obj, fmt.Sprintf("d%d", i), "x")
	}
	for i := range deletes {
		w.remove(obj, fmt.Sprintf("d%d", i))
	}
	r := env.open(t, "reader", 1)
	r.get(objectId)
	r.close()
	msg := w.write(obj, "u1", "y")
	w.close()
	r = env.open(t, "reader", 1)
	r.get(objectId)
	r.close()

	probe := &unreadScansDB{}
	env.wrapDB = func(db anystore.DB) anystore.DB {
		probe.DB = db
		return probe
	}
	r = env.open(t, "reader", 2)
	r.get(objectId)
	scans := probe.scans.Load()
	_, unread := r.readState(objectId)
	assert.Equal(t, []string{msg}, unread)
	assert.Less(t, scans, int64(deletes/4))
}

// A build that lacks a dataset rewinds an object with parked changes of
// it and is cut. The build that has the dataset finishes the rebuild and
// tracks those changes: they apply for the first time.
func TestLoad_CutRebuildTracksChangesParkedForAnUnknownDataset(t *testing.T) {
	p := ltParkedSetup(t)
	r := p.env.open(t, "live", 2)
	r.cut(p.objectId, 1)
	r.close()

	r = p.env.openTypes(t, "live", ltSecondTypes(2, p.env.probe))
	r.get(p.objectId)
	require.NoError(t, r.st.Drain(p.env.ctx))
	require.Empty(t, countDetached(t, p.env.ctx, r.st))
	coll, err := r.db.OpenCollection(p.env.ctx, p.objectId+"_"+ltSecondDataset)
	require.NoError(t, err)
	require.Len(t, r.docs(coll), 2)
	_, unread := r.readState(p.objectId)
	assert.Equal(t, ltSorted(slices.Concat(p.first, p.second)), unread)
	assert.Equal(t, map[string]int{"note": 4}, r.unreadCounts(p.objectId))
}

// A build that tracked no reads loaded the object. The first load that
// tracks them seeds it from the frontier another device published, and
// everything past that frontier is unread: the rebuild it runs does not
// limit the seed to the changes it applies for the first time.
func TestLoad_RebuildOfAnUnseededObjectTracksPastThePublishedFrontier(t *testing.T) {
	env := newLoadEnv(t, "a")
	w := env.open(t, "writer", 1)
	objectId, first := w.createWithHistory(3)
	untracked := ltTypes(1, env.probe)
	untracked[0].Datasets[0].ReadTracking = nil
	r := env.openTypes(t, "reader", untracked)
	r.get(objectId)
	require.Nil(t, r.st.ReadState())
	r.close()
	later := w.appendHistory(w.get(objectId), 3, 2)
	w.close()

	r = env.open(t, "reader", 2)
	r.st.seedHeads = func(context.Context, string) ([][]string, error) {
		return [][]string{{first[1]}}, nil
	}
	r.get(objectId)
	seeded, unread := r.readState(objectId)
	assert.True(t, seeded)
	assert.Equal(t, ltSorted(append([]string{first[2]}, later...)), unread)
}

// No device published a frontier for an object this store never seeded.
// The rebuild that first tracks it seeds everything it restores as read,
// and a change that arrives afterwards is unread.
func TestLoad_RebuildOfAnUnseededObjectSeedsWhatItRestores(t *testing.T) {
	env := newLoadEnv(t, "a")
	w := env.open(t, "writer", 1)
	objectId, _ := w.createWithHistory(3)
	untracked := ltTypes(1, env.probe)
	untracked[0].Datasets[0].ReadTracking = nil
	r := env.openTypes(t, "reader", untracked)
	r.get(objectId)
	require.Nil(t, r.st.ReadState())
	r.close()
	w.appendHistory(w.get(objectId), 3, 2)

	r = env.open(t, "reader", 2)
	obj := r.get(objectId)
	assert.False(t, obj.Controller().ReindexPending())
	seeded, unread := r.readState(objectId)
	assert.True(t, seeded)
	assert.Empty(t, unread)
	r.close()

	newest := w.appendHistory(w.get(objectId), 5, 1)
	w.close()
	r = env.open(t, "reader", 2)
	r.get(objectId)
	_, unread = r.readState(objectId)
	assert.Equal(t, newest, unread)
}

// A forced rebuild rewinds twice: at Reindex and at the load it starts.
// The second rewind keeps what the first recorded.
func TestLoad_ForcedRebuildClassifiesOnlyParkedChanges(t *testing.T) {
	p := ltParkedSetup(t)
	var classified []string
	types := ltSecondTypes(1, p.env.probe)
	for i := range types {
		rt := *types[i].Datasets[0].ReadTracking
		classify := rt.Classify
		rt.Classify = func(ctx *crdt.ChangeCtx, rec *crdt.RecordChange) crdt.ReadClassification {
			classified = append(classified, ctx.Change.ChangeId)
			return classify(ctx, rec)
		}
		types[i].Datasets[0].ReadTracking = &rt
	}
	r := p.env.openTypes(t, "live", types)
	require.Len(t, countDetached(t, p.env.ctx, r.st), 2)

	require.NoError(t, r.st.Reindex(p.env.ctx, p.objectId))
	assert.ElementsMatch(t, p.second, classified, "what was applied before is not classified again")
	require.Empty(t, countDetached(t, p.env.ctx, r.st))
	_, unread := r.readState(p.objectId)
	assert.Equal(t, ltSorted(slices.Concat(p.first, p.second)), unread)
	assert.Equal(t, map[string]int{"note": 4}, r.unreadCounts(p.objectId))

	classified = nil
	require.NoError(t, r.st.Reindex(p.env.ctx, p.objectId))
	assert.Empty(t, classified, "the finished rebuild left no baseline behind")
	assert.Equal(t, map[string]int{"note": 4}, r.unreadCounts(p.objectId))
}

// A rebuild cut after it tracked some new changes tracks the rest when it
// resumes, and each once when a newer handler version rebuilds from the start.
func TestLoad_CutRebuildTracksEachNewChangeOnce(t *testing.T) {
	for _, version := range []int{2, 3} {
		t.Run(fmt.Sprintf("next load at handler version %d", version), func(t *testing.T) {
			env := newLoadEnv(t, "a")
			w := env.open(t, "writer", 1)
			objectId, _ := w.createWithHistory(6)
			w.close()
			r := env.open(t, "reader", 1)
			r.get(objectId)
			r.close()
			w = env.open(t, "writer", 1)
			more := w.appendHistory(w.get(objectId), 6, 4)
			w.close()

			r = env.open(t, "reader", 2)
			r.cut(objectId, 9)
			_, unread := r.readState(objectId)
			require.Equal(t, ltSorted(more[:2]), unread, "the cut rebuild tracked what it applied")
			r.close()

			r = env.open(t, "reader", version)
			r.get(objectId)
			assert.Equal(t, ltExpectedTexts(10), ltTexts(t, r.state(objectId).rows))
			_, unread = r.readState(objectId)
			assert.Equal(t, ltSorted(more), unread)
			assert.Equal(t, map[string]int{"note": len(more)}, r.unreadCounts(objectId))
		})
	}
}

// The test classifier tracks deletes. A rebuild cut after it tracked a new
// delete starts over at a newer handler version: the delete's entry stays
// as the first run made it.
func TestLoad_RerunRebuildKeepsATrackedDeleteEntry(t *testing.T) {
	env := newLoadEnv(t, "a")
	w := env.open(t, "writer", 1)
	objectId, _ := w.createWithHistory(6)
	w.close()
	r := env.open(t, "reader", 1)
	r.get(objectId)
	r.close()
	w = env.open(t, "writer", 1)
	obj := w.get(objectId)
	del := w.remove(obj, ltRecords[1])
	// Values 8 and 9 go to the records still there.
	w.appendHistory(obj, 8, 2)
	w.close()

	stateSeq := func(s *loadSession) uint64 {
		entries, _, err := s.st.ReadState().UnreadEntries(env.ctx, objectId)
		require.NoError(t, err)
		i := slices.IndexFunc(entries, func(e readstate.Entry) bool { return e.ChangeId == del })
		require.GreaterOrEqual(t, i, 0, "the delete is unread")
		return entries[i].StateSeq
	}
	r = env.open(t, "reader", 2)
	// The probe does not count the delete: the cut is at the last write.
	r.cut(objectId, 8)
	first := stateSeq(r)
	r.close()

	r = env.open(t, "reader", 3)
	r.get(objectId)
	assert.Equal(t, first, stateSeq(r))
	assert.Equal(t, map[string]int{"note": 3}, r.unreadCounts(objectId))
}

// A store that tracks no reads records no baseline.
func TestLoad_RebuildWithoutReadTrackingRecordsNoBaseline(t *testing.T) {
	untracked := func(version int, probe *ltProbe) []handler.Type {
		types := ltTypes(version, probe)
		types[0].Datasets[0].ReadTracking = nil
		return types
	}
	env := newLoadEnv(t, "a")
	s := env.openTypes(t, "sdk", untracked(1, env.probe))
	objectId, _ := s.createWithHistory(3)
	require.NoError(t, s.st.Park(env.ctx, DetachedRow{ChangeId: "parked", SpaceId: env.spaceId, ObjectId: objectId, Dataset: ltDataset}))
	s.close()

	s = env.openTypes(t, "sdk", untracked(2, env.probe))
	require.Nil(t, s.st.ReadState())
	s.cut(objectId, 2)

	require.Empty(t, countDetached(t, env.ctx, s.st), "the rewind unparks")
	metaColl, err := s.db.Collection(env.ctx, crdt.MetaCollectionName)
	require.NoError(t, err)
	row, ok, err := crdt.ReadMetaRow(env.ctx, metaColl, objectId)
	require.NoError(t, err)
	require.True(t, ok)
	require.True(t, row.ReindexPending)
	assert.Nil(t, row.ReindexBaseline)
	names, err := s.db.GetCollectionNames(env.ctx)
	require.NoError(t, err)
	assert.NotContains(t, names, crdt.ReindexParkedCollectionName)
}

// A parked change of another object is not this rebuild's: the rewind
// keeps it and creates no table for it.
func TestLoad_RebuildLeavesTheParkedChangesOfOtherObjects(t *testing.T) {
	env := newLoadEnv(t, "a")
	s := env.open(t, "sdk", 1)
	objectId, _ := s.createWithHistory(3)
	require.NoError(t, s.st.Park(env.ctx, DetachedRow{ChangeId: "parked", SpaceId: env.spaceId, ObjectId: "another", Dataset: ltDataset}))
	s.close()

	s = env.open(t, "sdk", 2)
	s.cut(objectId, 2)
	names, err := s.db.GetCollectionNames(env.ctx)
	require.NoError(t, err)
	assert.NotContains(t, names, crdt.ReindexParkedCollectionName)
	s.get(objectId)
	assert.Len(t, countDetached(t, env.ctx, s.st), 1)
}

// builtTrees keeps the trees a store's loads built, by id.
type builtTrees struct {
	mu    sync.Mutex
	trees map[string]objecttree.ObjectTree
}

func (b *builtTrees) of(id string) objecttree.ObjectTree {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.trees[id]
}

// watchedTreeSpace is a space that records the trees it builds.
type watchedTreeSpace struct {
	commonspace.Space
	built *builtTrees
}

func (s watchedTreeSpace) TreeBuilder() objecttreebuilder.TreeBuilder {
	return watchedTreeBuilder{TreeBuilder: s.Space.TreeBuilder(), built: s.built}
}

type watchedTreeBuilder struct {
	objecttreebuilder.TreeBuilder
	built *builtTrees
}

func (b watchedTreeBuilder) BuildTree(ctx context.Context, id string, opts objecttreebuilder.BuildTreeOpts) (objecttree.ObjectTree, error) {
	tree, err := b.TreeBuilder.BuildTree(ctx, id, opts)
	if err == nil {
		b.built.mu.Lock()
		b.built.trees[id] = tree
		b.built.mu.Unlock()
	}
	return tree, err
}

// ltLate is an object the reader holds with read history, and one change
// another device wrote on top of it that the reader has not received.
type ltLate struct {
	r        *loadEnv
	objectId string
	// before is the reader's unread entries; live is the late change.
	before  []string
	live    string
	payload treestorage.TreeStorageCreatePayload
}

func newLTLate(t *testing.T) *ltLate {
	t.Helper()
	w, r := newLoadEnv(t, "w"), newLoadEnv(t, "r")
	l := &ltLate{r: r}
	s := r.open(t, "sdk", 1)
	l.objectId, _ = s.createWithHistory(3)
	seeded, before := s.readState(l.objectId)
	require.True(t, seeded)
	l.before = before
	base := r.treePayload(t, l.objectId)
	s.close()
	writer := w.open(t, "sdk", 1)
	obj, err := writer.st.PutTreeFromPayload(w.ctx, base)
	require.NoError(t, err)
	w.deliver(t, obj, base)
	l.live = writer.write(obj, "live", "late")
	l.payload = w.treePayload(t, l.objectId)
	return l
}

// cutWithoutBaseline leaves the reader a rebuild in flight that a build
// without read tracking started.
func (l *ltLate) cutWithoutBaseline(t *testing.T) {
	t.Helper()
	types := ltTypes(2, l.r.probe)
	types[0].Datasets[0].ReadTracking = nil
	s := l.r.openTypes(t, "sdk", types)
	s.cut(l.objectId, 2)
	s.close()
}

// deliver adds the late change to tree as sync does.
func (l *ltLate) deliver(tree objecttree.ObjectTree) error {
	_, err := tree.AddRawChanges(l.r.ctx, objecttree.RawChangesPayload{NewHeads: l.payload.Heads, RawChanges: l.payload.Changes})
	return err
}

// applied reports whether the late change's row is committed.
func (l *ltLate) applied(s *loadSession) bool {
	coll, err := s.db.OpenCollection(l.r.ctx, l.objectId+"_"+ltDataset)
	if err != nil {
		return false
	}
	_, err = coll.FindId(l.r.ctx, "live")
	return err == nil
}

// requireTracked checks that the reader applied the late change and holds
// it unread next to the entries it had.
func (l *ltLate) requireTracked(t *testing.T, s *loadSession) {
	t.Helper()
	require.True(t, l.applied(s), "the late change is applied")
	_, unread := s.readState(l.objectId)
	assert.ElementsMatch(t, append(slices.Clone(l.before), l.live), unread)
}

// A rebuild left in flight by a build that recorded no baseline classifies
// nothing. A change that arrives once that rebuild has finished, before
// its load returns, is a live change and is tracked.
func TestLoad_ChangeAfterARebuildWithoutBaselineIsTracked(t *testing.T) {
	l := newLTLate(t)
	l.cutWithoutBaseline(t)

	s := l.r.open(t, "sdk", 2)
	var fired atomic.Bool
	var deliverErr error
	done, seen := make(chan struct{}), make(chan bool, 1)
	none := func(func(string, *anyenc.Value)) error { return nil }
	sub, err := s.st.engine.Subscribe(subscribe.SubConfig{
		Scope: subscribe.Scope{ObjectId: l.objectId, Dataset: ltDataset},
		// The engine re-reads the object's windows at the end of the load.
		Refill: func(source any) (subscribe.RefillRead, error) {
			obj, _ := source.(*object.Object)
			if ls := s.st.loadOf(l.objectId); obj != nil && ls != nil && ls.flags.Load()&loadFlagRebuilding == 0 && fired.CompareAndSwap(false, true) {
				go func() {
					defer close(done)
					tree := obj.Tree()
					tree.Lock()
					defer tree.Unlock()
					deliverErr = l.deliver(tree)
				}()
				// The apply commits, then waits for the engine this read holds.
				deadline := time.Now().Add(10 * time.Second)
				for !l.applied(s) && time.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
				}
				seen <- l.applied(s)
			}
			return subscribe.RefillRead{Rows: none, Close: func() {}}, nil
		},
	}, none)
	require.NoError(t, err)
	t.Cleanup(func() { _ = sub.Close() })
	t.Cleanup(func() {
		if fired.Load() {
			<-done
		}
	})
	s.get(l.objectId)
	require.True(t, fired.Load())
	require.True(t, <-seen, "the change applies while the load's tail runs")
	<-done
	require.NoError(t, deliverErr)
	l.requireTracked(t, s)
}

// The final stamp of a rebuild is written under the tree lock: a change
// cannot apply between the replay and the stamp, where a rebuild without
// a baseline would leave it untracked for good.
func TestLoad_ChangeCannotApplyDuringTheFinalStampOfARebuild(t *testing.T) {
	l := newLTLate(t)
	l.cutWithoutBaseline(t)

	s := l.r.open(t, "sdk", 2)
	built := &builtTrees{trees: map[string]objecttree.ObjectTree{}}
	s.st.cs = watchedTreeSpace{Space: s.st.cs, built: built}
	p := &wipeProbeDB{DB: s.st.db}
	s.st.db = p
	replayed := func() bool {
		coll, err := s.db.OpenCollection(l.r.ctx, l.objectId+"_"+ltDataset)
		if err != nil {
			return false
		}
		_, err = coll.FindId(l.r.ctx, ltRecords[2])
		return err == nil
	}
	var fired, sawLocked atomic.Bool
	var deliverErr error
	// The first write after the replay that finds the tree lock free.
	p.onWrite(func() {
		tree := built.of(l.objectId)
		if tree == nil || fired.Load() || !replayed() {
			return
		}
		if !tree.TryLock() {
			sawLocked.Store(true)
			return
		}
		defer tree.Unlock()
		fired.Store(true)
		deliverErr = l.deliver(tree)
	})
	obj := s.get(l.objectId)
	p.onWrite(nil)
	if !fired.Load() {
		l.r.deliver(t, obj, l.payload)
	}
	require.NoError(t, deliverErr)
	assert.True(t, sawLocked.Load(), "the final stamp holds the tree lock")
	l.requireTracked(t, s)
}

// A change that arrives while a rebuild rewinds and wipes waits for the
// tree lock, is left to the replay and is tracked as the rebuild's
// baseline says.
func TestLoad_ChangeDuringTheWipeOfARebuildIsReplayed(t *testing.T) {
	l := newLTLate(t)

	s := l.r.open(t, "sdk", 2)
	built := &builtTrees{trees: map[string]objecttree.ObjectTree{}}
	s.st.cs = watchedTreeSpace{Space: s.st.cs, built: built}
	p := &wipeProbeDB{DB: s.st.db}
	s.st.db = p
	var fired, locked atomic.Bool
	var deliverErr error
	started, done := make(chan struct{}), make(chan struct{})
	// The rewind is the first write of the load.
	p.onWrite(func() {
		tree := built.of(l.objectId)
		if tree == nil || !fired.CompareAndSwap(false, true) {
			return
		}
		if tree.TryLock() {
			tree.Unlock()
		} else {
			locked.Store(true)
		}
		go func() {
			defer close(done)
			close(started)
			tree.Lock()
			defer tree.Unlock()
			deliverErr = l.deliver(tree)
		}()
		<-started
	})
	t.Cleanup(func() {
		if fired.Load() {
			<-done
		}
	})
	s.get(l.objectId)
	require.True(t, fired.Load())
	<-done
	require.NoError(t, deliverErr)
	assert.True(t, locked.Load(), "the wipe holds the tree lock")
	// A change stored after the replay is applied by the next Get.
	s.get(l.objectId)
	l.requireTracked(t, s)
}

// A purge of an object whose rebuild was cut removes what the rewind recorded.
func TestLoad_PurgeRemovesACutRebuildsParkedIds(t *testing.T) {
	purges := map[string]func(st *Store, ctx context.Context, objectId string) error{
		"one object": func(st *Store, ctx context.Context, objectId string) error { return st.purgeObject(ctx, objectId) },
		"a batch": func(st *Store, ctx context.Context, objectId string) error {
			return st.PurgeObjects(ctx, []string{objectId})
		},
	}
	for name, purge := range purges {
		t.Run(name, func(t *testing.T) {
			p := ltParkedSetup(t)
			r := p.env.openTypes(t, "live", ltSecondTypes(2, p.env.probe))
			r.cut(p.objectId, 1)
			owners, err := crdt.ReindexParkedOwners(p.env.ctx, r.db)
			require.NoError(t, err)
			require.Equal(t, []string{p.objectId}, owners)

			require.NoError(t, purge(r.st, p.env.ctx, p.objectId))
			owners, err = crdt.ReindexParkedOwners(p.env.ctx, r.db)
			require.NoError(t, err)
			assert.Empty(t, owners)
		})
	}
}

func TestLoadState_TrackFromBaseline(t *testing.T) {
	base := &crdt.ReindexBaseline{MaxAddSeq: 3}
	tests := []struct {
		name     string
		flags    uint32
		base     *crdt.ReindexBaseline
		wantBase *crdt.ReindexBaseline
		wantSkip bool
	}{
		{"a rebuild with a baseline tracks from it", loadFlagRebuilding | loadFlagSkipReadTrack, base, base, false},
		{"a rebuild without one skips", loadFlagRebuilding | loadFlagSkipReadTrack, nil, nil, true},
		{"a first-sight seed skips", loadFlagSeedPending | loadFlagSkipReadTrack, base, nil, true},
		{"a seed from published heads tracks all", loadFlagSeedPending, base, nil, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ls := &loadState{}
			ls.addFlags(tc.flags)
			ls.trackFromBaseline(tc.base)
			assert.Same(t, tc.wantBase, ls.readBaseline.Load())
			assert.Equal(t, tc.wantSkip, ls.flags.Load()&loadFlagSkipReadTrack != 0)
		})
	}
}

func TestUnparkForBaseline(t *testing.T) {
	env := newLoadEnv(t, "a")
	types := ltTypes(1, env.probe)
	plain := ltTypes(1, env.probe)[0]
	plain.Id, plain.Name = "loadtest-plain", "Plain"
	plain.Datasets[0].Name = "lt_plain"
	plain.Datasets[0].ReadTracking = nil
	s := env.openTypes(t, "sdk", append(types, plain))
	park := func(objectId string, datasets map[string]string) {
		for name, dataset := range datasets {
			require.NoError(t, s.st.Park(env.ctx, DetachedRow{ChangeId: objectId + "-" + name, SpaceId: env.spaceId, ObjectId: objectId, Dataset: dataset}))
		}
	}
	rows := map[string]string{"tracked": ltDataset, "untracked": "lt_plain", "unnamed": "", "unknown": "lt_later"}
	park("obj1", rows)
	park("other", map[string]string{"kept": ltDataset})
	coll, err := s.st.Detached(env.ctx)
	require.NoError(t, err)
	unpark := func(objectId string) []string {
		tx, err := s.db.WriteTx(env.ctx)
		require.NoError(t, err)
		ids, err := s.st.unparkForBaseline(tx.Context(), coll, objectId)
		require.NoError(t, err)
		require.NoError(t, tx.Commit())
		return ids
	}

	// A later build or a module may track a dataset nothing declares yet.
	assert.ElementsMatch(t, []string{"obj1-tracked", "obj1-unnamed", "obj1-unknown"}, unpark("obj1"))

	left := countDetached(t, env.ctx, s.st)
	require.Len(t, left, 1)
	assert.Equal(t, "other-kept", left[0].ChangeId)
}

// A change the rebuild replays was classified when it first applied. Its
// landed delete clears what older changes of its dataset left unread on
// the record, and nothing else.
func TestReadApplyHook_ReplayedDeleteClearsOlderEntriesOfItsDataset(t *testing.T) {
	env := newLoadEnv(t, "a")
	w := env.openTypes(t, "writer", ltSecondTypes(1, env.probe))
	objectId, _ := w.createWithHistory(3)
	w.close()
	r := env.openTypes(t, "reader", ltSecondTypes(1, env.probe))
	obj := r.get(objectId)
	_, unread := r.readState(objectId)
	require.Empty(t, unread)

	hook := r.st.readApplyHook(obj.Controller())
	ls := r.st.beginLoad(objectId)
	defer r.st.endLoad(objectId, ls)
	// A change at or below the cursor had applied: the hook replays it.
	const cursor, replayed, firstApplied = 100, 50, 200
	ls.readBaseline.Store(&crdt.ReindexBaseline{MaxAddSeq: cursor})
	type step struct {
		id, dataset, version string
		record               string
		addSeq               uint64
		op                   crdt.OpType
		lost                 bool
	}
	apply := func(st step) {
		t.Helper()
		if st.record == "" {
			st.record = "m1"
		}
		ch := &crdt.Change{
			ObjectId: objectId, ChangeId: st.id, Dataset: st.dataset, DataVersion: ltDataVersion,
			VersionId: crdt.VersionId(st.version), AddSeq: st.addSeq, Route: crdt.RouteSynced,
			Records: []crdt.RecordChange{{Id: st.record, Ops: []crdt.Op{{Type: st.op}}}},
		}
		require.True(t, ch.IsSynced())
		applied := crdt.AppliedRecord{Id: st.record, Wrote: !st.lost, Deleted: !st.lost && st.op == crdt.OpDelete}
		tx, err := r.db.WriteTx(env.ctx)
		require.NoError(t, err)
		require.NoError(t, hook(tx.Context(), ch, []string{st.record}, &crdt.ApplyResult{Records: []crdt.AppliedRecord{applied}}))
		require.NoError(t, tx.Commit())
	}
	unreadIds := func() []string {
		t.Helper()
		_, ids := r.readState(objectId)
		return ids
	}

	apply(step{id: "older", dataset: ltDataset, version: "a2", addSeq: firstApplied, op: crdt.OpSet})
	apply(step{id: "other-dataset", dataset: ltSecondDataset, version: "a3", addSeq: firstApplied, op: crdt.OpSet})
	apply(step{id: "newer", dataset: ltDataset, version: "a7", addSeq: firstApplied, op: crdt.OpSet})
	all := []string{"newer", "older", "other-dataset"}
	require.Equal(t, all, unreadIds())

	apply(step{id: "replayed-set", dataset: ltDataset, version: "a5", addSeq: replayed, op: crdt.OpSet})
	assert.Equal(t, all, unreadIds(), "a replayed change is not tracked")

	apply(step{id: "lost-delete", dataset: ltDataset, version: "a5", addSeq: replayed, op: crdt.OpDelete, lost: true})
	assert.Equal(t, all, unreadIds(), "a delete that did not land clears nothing")

	apply(step{id: "replayed-delete", dataset: ltDataset, version: "a5", addSeq: replayed, op: crdt.OpDelete})
	assert.Equal(t, []string{"newer", "other-dataset"}, unreadIds())
	assert.Equal(t, map[string]int{"note": 2}, r.unreadCounts(objectId))

	// A replayed delete that is unread itself keeps its own entry.
	apply(step{id: "newer", dataset: ltDataset, version: "a7", addSeq: replayed, op: crdt.OpDelete})
	assert.Equal(t, []string{"newer", "other-dataset"}, unreadIds())

	// A message that arrived after the delete of its record had applied is
	// made unread by the rebuild and cleared where the replay deletes it.
	apply(step{id: "late-message", dataset: ltDataset, record: "m2", version: "b1", addSeq: firstApplied, op: crdt.OpSet})
	require.Equal(t, []string{"late-message", "newer", "other-dataset"}, unreadIds())
	apply(step{id: "old-delete", dataset: ltDataset, record: "m2", version: "b2", addSeq: replayed, op: crdt.OpDelete})
	assert.Equal(t, []string{"newer", "other-dataset"}, unreadIds())
	assert.Equal(t, map[string]int{"note": 2}, r.unreadCounts(objectId))
}
