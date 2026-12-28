package spaceobjects

import (
	"context"
	"fmt"
	"maps"
	"math/rand"
	"slices"
	"testing"

	"github.com/anyproto/any-sync/commonspace/headsync/headstorage"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/treechangeproto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
)

// snapshotEvery makes every write past n loaded changes a tree snapshot.
func snapshotEvery(t *testing.T, n int64) {
	t.Helper()
	prev := object.SnapshotInterval.Swap(n)
	prevJitter := object.SnapshotJitter.Swap(0)
	t.Cleanup(func() {
		object.SnapshotInterval.Store(prev)
		object.SnapshotJitter.Store(prevJitter)
	})
}

// forkedSnapshots counts the snapshots of the object's stored tree and those
// among them that share their parent snapshot with another one.
func (e *loadEnv) forkedSnapshots(t *testing.T, objectId string) (snapshots, forked int) {
	t.Helper()
	children := map[string]int{}
	err := e.treeStorage(t, objectId).GetAfterOrder(e.ctx, "", func(_ context.Context, sc objecttree.StorageChange) (bool, error) {
		var raw treechangeproto.RawTreeChange
		if err := raw.UnmarshalVT(sc.RawChange); err != nil || sc.Id == objectId {
			return err == nil, err
		}
		var ch treechangeproto.TreeChange
		if err := ch.UnmarshalVT(raw.Payload); err != nil {
			return false, err
		}
		if ch.IsSnapshot {
			children[ch.SnapshotBaseId]++
		}
		return true, nil
	})
	require.NoError(t, err)
	for _, n := range children {
		snapshots += n
		if n > 1 {
			forked += n
		}
	}
	return snapshots, forked
}

// requireOrderedBelowRoot checks that every stored change missing from the
// loaded tree is ordered before the tree's root, and counts them.
func (e *loadEnv) requireOrderedBelowRoot(t *testing.T, tree objecttree.ObjectTree) (below int) {
	t.Helper()
	tree.Lock()
	defer tree.Unlock()
	err := e.treeStorage(t, tree.Id()).GetAfterOrder(e.ctx, "", func(_ context.Context, sc objecttree.StorageChange) (bool, error) {
		if !tree.HasChanges(sc.Id) {
			below++
			require.Less(t, sc.OrderId, tree.Root().OrderId)
		}
		return true, nil
	})
	require.NoError(t, err)
	return below
}

// Two devices write at the same time, snapshots included, and exchange their
// trees in a random pattern. Both end with the same rows, and a replay of
// either tree rebuilds them.
func TestTreeSnapshots_ConcurrentWritersConverge(t *testing.T) {
	snapshotEvery(t, 4)
	envs := []*loadEnv{newLoadEnv(t, "a"), newLoadEnv(t, "b")}
	sessions := []*loadSession{envs[0].open(t, "live", 1), envs[1].open(t, "live", 1)}
	var snapshots, forked, below int
	for seed := range int64(12) {
		rnd := rand.New(rand.NewSource(seed))
		objectId, _ := sessions[0].createWithHistory(1)
		obj, err := sessions[1].st.PutTreeFromPayload(envs[1].ctx, envs[0].treePayload(t, objectId))
		require.NoError(t, err)
		objs := []*object.Object{sessions[0].get(objectId), obj}
		send := func(from int) { envs[1-from].deliver(t, objs[1-from], envs[from].treePayload(t, objectId)) }
		send(0)
		for round := range 10 {
			for i, s := range sessions {
				for n := range rnd.Intn(5) {
					s.write(objs[i], ltRecords[rnd.Intn(len(ltRecords))], fmt.Sprint(envs[i].device, round, n))
				}
			}
			if rnd.Intn(3) > 0 {
				send(rnd.Intn(2))
			}
			if rnd.Intn(4) == 0 { // the next load starts at the last common snapshot
				i := rnd.Intn(2)
				sessions[i].st.Drop(objectId)
				objs[i] = sessions[i].get(objectId)
			}
			for i, e := range envs {
				below += e.requireOrderedBelowRoot(t, objs[i].Tree())
			}
		}
		send(0)
		send(1)

		want := ltTexts(t, sessions[0].state(objectId).rows)
		assert.Equal(t, want, ltTexts(t, sessions[1].state(objectId).rows), "seed %d", seed)
		for i, e := range envs {
			fresh := e.open(t, fmt.Sprint("fresh", seed), 1)
			fresh.get(objectId)
			assert.Equal(t, want, ltTexts(t, fresh.state(objectId).rows), "seed %d, replay on %s", seed, e.device)
			assert.Equal(t, ltNormalize(t, sessions[i].state(objectId).rows, crdt.AddSeqField), ltNormalize(t, fresh.state(objectId).rows, crdt.AddSeqField), "seed %d, versions on %s", seed, e.device)
			fresh.close()
		}
		n, f := envs[0].forkedSnapshots(t, objectId)
		snapshots, forked = snapshots+n, forked+f
	}
	assert.Greater(t, snapshots, 12)
	assert.Greater(t, forked, 2, "some snapshots were written concurrently")
	assert.Positive(t, below, "some trees were loaded from a snapshot")
}

// Changes a device parked because it lacked their dataset apply once it has
// it, also when the tree is loaded from a snapshot above them.
func TestTreeSnapshots_ParkedChangesBelowTheSnapshotApply(t *testing.T) {
	snapshotEvery(t, 4)
	a, b := newLoadEnv(t, "a"), newLoadEnv(t, "b")
	w := a.open(t, "live", 1)
	objectId, ids := w.createWithHistory(10)
	payload := a.treePayload(t, objectId)

	old := b.openTypes(t, "live", nil)
	obj, err := old.st.PutTreeFromPayload(b.ctx, payload)
	require.NoError(t, err)
	b.deliver(t, obj, payload)
	require.Len(t, countDetached(t, b.ctx, old.st), len(ids))
	require.Empty(t, old.state(objectId).rows)
	old.close()

	r := b.open(t, "live", 1)
	tree := r.get(objectId).Tree()
	tree.Lock()
	first := tree.HasChanges(ids[0])
	tree.Unlock()
	require.False(t, first, "loaded from a snapshot")
	require.NoError(t, r.st.Drain(b.ctx))
	require.Empty(t, countDetached(t, b.ctx, r.st))
	assert.Equal(t, ltTexts(t, w.state(objectId).rows), ltTexts(t, r.state(objectId).rows))
	applies, _ := b.probe.snapshot()
	assert.Equal(t, ltSorted(ids), slices.Sorted(maps.Keys(applies)))
	assert.Zero(t, b.probe.unsigned, "each change keeps its author and parents")
}

// The one-time repair marks the objects whose tree loads from a snapshot, and
// leaves a deleted one to its purge.
func TestTreeSnapshots_RepairMarksLiveTreesWithSnapshots(t *testing.T) {
	snapshotEvery(t, 4)
	e := newLoadEnv(t, "a")
	s := e.open(t, "live", 1)
	live, _ := s.createWithHistory(10)
	deleted, _ := s.createWithHistory(10)
	short, _ := s.createWithHistory(2)
	status := headstorage.DeletedStatusQueued
	require.NoError(t, s.st.cs.Storage().HeadStorage().UpdateEntry(e.ctx, headstorage.HeadsUpdate{Id: deleted, DeletedStatus: &status}))
	meta, err := s.st.metaCollection(e.ctx)
	require.NoError(t, err)
	version := func(objectId string) int {
		row, ok, err := crdt.ReadMetaRow(e.ctx, meta, objectId)
		require.NoError(t, err)
		require.True(t, ok)
		return row.HandlerVersions[ltDataset]
	}
	done, err := crdt.SnapshotRowsMarked(e.ctx, meta, e.spaceId)
	require.NoError(t, err)
	require.True(t, done, "opening the store ran the pass")
	require.NoError(t, meta.DeleteId(e.ctx, crdt.SpaceMetaKey(e.spaceId)))

	require.NoError(t, s.st.markSnapshotRows(e.ctx))
	assert.Zero(t, version(live))
	assert.Equal(t, 1, version(deleted))
	assert.Equal(t, 1, version(short))
}
