package spaceobjects

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	anystorev1 "github.com/anyproto/any-store"
	anyencv1 "github.com/anyproto/any-store/anyenc"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/treechangeproto"
	"github.com/anyproto/any-sync/commonspace/object/tree/treestorage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/space"
)

// inspectTree is the inspection's entry for one load-test object.
func (s *loadSession) inspectTree(objectId string) space.PayloadsTreeInfo {
	s.t.Helper()
	insp, err := s.st.InspectTreeIdsByChangeType(s.env.ctx, ltChangeType)
	require.NoError(s.t, err)
	i := slices.IndexFunc(insp.Materialized, func(info space.PayloadsTreeInfo) bool { return info.TreeId == objectId })
	require.GreaterOrEqual(s.t, i, 0, "tree %s is materialized", objectId)
	return insp.Materialized[i]
}

// maxNonRootAddSeq is the highest stored AddSeq of the object's non-root changes.
func (e *loadEnv) maxNonRootAddSeq(t *testing.T, objectId string) uint64 {
	t.Helper()
	seqs := e.addSeqs(t, objectId)
	delete(seqs, objectId)
	require.NotEmpty(t, seqs)
	return slices.Max(slices.Collect(maps.Values(seqs)))
}

func (e *loadEnv) changesColl(t *testing.T) anystorev1.Collection {
	t.Helper()
	coll, err := e.space(t).Storage().AnyStore().OpenCollection(e.ctx, objecttree.CollName)
	require.NoError(t, err)
	return coll
}

func TestInspect_RootOnlyTreeIsComplete(t *testing.T) {
	env := newLoadEnv(t, "d1")
	s := env.open(t, "sdk", 1)
	obj, err := s.st.Create(env.ctx, CreateOpts{ChangeType: ltChangeType})
	require.NoError(t, err)

	info := s.inspectTree(obj.Id())
	assert.Zero(t, info.MaxStoredAddSeq)
	assert.Zero(t, info.MaxAddSeq)
	assert.True(t, info.Complete())
}

func TestInspect_SpaceWatermarks(t *testing.T) {
	env := newLoadEnv(t, "d1")
	s := env.open(t, "sdk", 1)
	objectId, _ := s.createWithHistory(2)

	insp, err := s.st.InspectTreeIdsByChangeType(env.ctx, ltChangeType)
	require.NoError(t, err)
	gen, err := s.st.Generation(env.ctx)
	require.NoError(t, err)
	maxApply, err := s.st.MaxApplySeq(env.ctx)
	require.NoError(t, err)
	maxLast, err := env.space(t).Storage().HeadStorage().MaxLastAddSeq(env.ctx)
	require.NoError(t, err)

	assert.Equal(t, gen, insp.Generation)
	assert.NotEmpty(t, insp.Generation)
	assert.Equal(t, maxApply, insp.MaxApplySeq)
	assert.NotZero(t, insp.MaxApplySeq)
	assert.Equal(t, maxLast, insp.MaxLastAddSeq)
	assert.Equal(t, env.maxNonRootAddSeq(t, objectId), insp.MaxLastAddSeq)
}

// A change another store wrote is stored but not projected here until a replay.
func TestInspect_UnprojectedChangeCompletesAfterReplay(t *testing.T) {
	env := newLoadEnv(t, "d1")
	w := env.open(t, "writer", 1)
	objectId, _ := w.createWithHistory(3)
	stored := env.maxNonRootAddSeq(t, objectId)

	written := w.inspectTree(objectId)
	assert.Equal(t, stored, written.MaxStoredAddSeq)
	assert.Equal(t, stored, written.MaxAddSeq)
	assert.True(t, written.Complete())
	w.close()

	r := env.open(t, "reader", 1)
	before := r.inspectTree(objectId)
	assert.Equal(t, stored, before.MaxStoredAddSeq)
	assert.Less(t, before.MaxAddSeq, before.MaxStoredAddSeq)
	assert.False(t, before.Complete())

	r.get(objectId)
	after := r.inspectTree(objectId)
	assert.Equal(t, stored, after.MaxStoredAddSeq)
	assert.Equal(t, stored, after.MaxAddSeq)
	assert.True(t, after.Complete())
}

// A redelivery of known changes moves the head's LastAddSeq and stores no row.
func TestInspect_RedeliveryKeepsMaxStoredAddSeq(t *testing.T) {
	env := newLoadEnv(t, "d1")
	s := env.open(t, "sdk", 1)
	objectId, _ := s.createWithHistory(3)
	before := s.inspectTree(objectId)
	require.True(t, before.Complete())

	ts := env.treeStorage(t, objectId)
	var known []objecttree.StorageChange
	require.NoError(t, ts.GetAfterOrder(env.ctx, "", func(_ context.Context, sc objecttree.StorageChange) (bool, error) {
		if sc.Id != objectId {
			// The iterator reuses its buffers.
			sc.RawChange = slices.Clone(sc.RawChange)
			known = append(known, sc)
		}
		return true, nil
	}))
	require.Len(t, known, 3)
	heads, err := ts.Heads(env.ctx)
	require.NoError(t, err)
	snapshot, err := ts.CommonSnapshot(env.ctx)
	require.NoError(t, err)
	require.NoError(t, ts.AddAllNoError(env.ctx, known, heads, snapshot))

	after := s.inspectTree(objectId)
	assert.Greater(t, after.LastAddSeq, before.LastAddSeq)
	assert.Equal(t, before.MaxStoredAddSeq, after.MaxStoredAddSeq)
	assert.Less(t, after.MaxAddSeq, after.LastAddSeq)
	assert.True(t, after.Complete())
}

// An unattached row carries no order id; a replay never reaches it.
func TestInspect_UnattachedRowIgnored(t *testing.T) {
	env := newLoadEnv(t, "d1")
	s := env.open(t, "sdk", 1)
	objectId, _ := s.createWithHistory(2)
	before := s.inspectTree(objectId)
	require.True(t, before.Complete())

	a := &anyencv1.Arena{}
	doc := a.NewObject()
	doc.Set("id", a.NewString("unattached-change"))
	doc.Set(objecttree.TreeKey, a.NewString(objectId))
	doc.Set(objecttree.OrderKey, a.NewString(""))
	doc.Set(objecttree.AddSeqKey, a.NewNumberInt(int(before.MaxStoredAddSeq)+1000))
	require.NoError(t, env.changesColl(t).Insert(env.ctx, doc))

	after := s.inspectTree(objectId)
	assert.Equal(t, before.MaxStoredAddSeq, after.MaxStoredAddSeq)
	assert.True(t, after.Complete())
}

func TestInspect_MaxStoredAddSeqProbesAddSeqIndex(t *testing.T) {
	env := newLoadEnv(t, "d1")
	s := env.open(t, "sdk", 1)
	objectId, _ := s.createWithHistory(2)
	root, err := env.treeStorage(t, objectId).Root(env.ctx)
	require.NoError(t, err)
	changes := env.changesColl(t)

	got, err := maxStoredAddSeq(env.ctx, changes, objectId, root.OrderId)
	require.NoError(t, err)
	assert.Equal(t, env.maxNonRootAddSeq(t, objectId), got)

	none, err := maxStoredAddSeq(env.ctx, changes, "no-such-tree", root.OrderId)
	require.NoError(t, err)
	assert.Zero(t, none)

	plan, err := maxStoredAddSeqQuery(changes, objectId, root.OrderId).Explain(env.ctx)
	require.NoError(t, err)
	addSeqIdx := strings.Join([]string{objecttree.TreeKey, objecttree.AddSeqKey, objecttree.OrderKey}, ",")
	used := slices.IndexFunc(plan.Indexes, func(i anystorev1.IndexExplain) bool { return i.Used })
	require.GreaterOrEqual(t, used, 0, "an index drives the probe")
	assert.Equal(t, addSeqIdx, plan.Indexes[used].Name)
	assert.NotContains(t, strings.Join(plan.SqliteExplain, "\n"), "TEMP B-TREE", "the index order answers the sort")
}

func TestInspect_StaleMetaRow(t *testing.T) {
	env := newLoadEnv(t, "d1")
	s := env.open(t, "sdk", 1)
	objectId, _ := s.createWithHistory(3)
	current := s.inspectTree(objectId)
	assert.False(t, current.Stale)
	assert.True(t, current.Complete())
	s.close()

	// The same db under a newer handler version: the row is behind the spec.
	s = env.open(t, "sdk", 2)
	behind := s.inspectTree(objectId)
	assert.True(t, behind.Stale)
	assert.Equal(t, behind.MaxStoredAddSeq, behind.MaxAddSeq)
	assert.False(t, behind.Complete())

	s.get(objectId)
	rebuilt := s.inspectTree(objectId)
	assert.False(t, rebuilt.Stale)
	assert.True(t, rebuilt.Complete())
}

func TestInspect_HealthFromDetached(t *testing.T) {
	env := newLoadEnv(t, "d1")
	s := env.open(t, "sdk", 1)
	objectId, _ := s.createWithHistory(2)
	otherId, _ := s.createWithHistory(1)
	healthy := s.inspectTree(objectId)
	assert.Equal(t, space.ObjectHealth{ObjectId: objectId}, healthy.Health)
	require.True(t, healthy.Complete())

	for i, ts := range []int64{1700000100, 1700000050} {
		require.NoError(t, s.st.Park(env.ctx, DetachedRow{
			ChangeId:  fmt.Sprintf("parked-%d", i),
			SpaceId:   env.spaceId,
			ObjectId:  objectId,
			AddSeq:    healthy.MaxAddSeq,
			Timestamp: ts,
			Payload:   []byte{1},
		}))
	}
	parked := s.inspectTree(objectId)
	assert.Equal(t, 2, parked.Health.ParkedCount)
	assert.Equal(t, time.Unix(1700000050, 0).UTC(), parked.Health.OldestParkedAt)
	assert.False(t, parked.Complete())
	assert.True(t, s.inspectTree(otherId).Complete(), "another object's parked changes do not count")

	for i := range 2 {
		require.NoError(t, s.st.Unpark(env.ctx, objectId, fmt.Sprintf("parked-%d", i)))
	}
	require.True(t, s.inspectTree(objectId).Complete())

	metaColl, err := s.db.OpenCollection(env.ctx, crdt.MetaCollectionName)
	require.NoError(t, err)
	require.NoError(t, crdt.WriteMetaRow(env.ctx, metaColl, crdt.MetaWrite{
		ObjectId:     objectId,
		SpaceId:      env.spaceId,
		MaxAddSeq:    healthy.MaxAddSeq,
		UpgradeMarks: map[string]int{crdt.ProtoUpgradeKey: crdt.SupportedProtoVersion},
	}))
	marked := s.inspectTree(objectId)
	assert.Equal(t, map[string]int{crdt.ProtoUpgradeKey: crdt.SupportedProtoVersion}, marked.Health.UpgradeMarks)
	assert.True(t, marked.Health.NeedsClientUpgrade())
	assert.False(t, marked.Complete())
}

// A projection read that opened before the space's first parked change finds
// nothing parked: the collection is not in its snapshot.
func TestInspect_FirstParkDuringTheProjectionRead(t *testing.T) {
	env := newLoadEnv(t, "d1")
	s := env.open(t, "sdk", 1)
	objectId, _ := s.createWithHistory(1)

	tx, err := s.db.ReadTx(env.ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Commit() }()
	// The first read pins the snapshot.
	_, _, err = s.st.CommittedWatermark(tx.Context())
	require.NoError(t, err)
	require.NoError(t, s.st.Park(env.ctx, DetachedRow{ChangeId: "parked", SpaceId: env.spaceId, ObjectId: objectId, Payload: []byte{1}}))

	parked, err := s.st.parkedByObject(tx.Context())
	require.NoError(t, err)
	assert.Empty(t, parked)
	assert.Equal(t, 1, s.inspectTree(objectId).Health.ParkedCount, "a later inspection counts it")
}

// A tree deleted between the storage and the projection read is left out: its
// rows are gone, and so is what made it incomplete.
func TestInspect_TreeDeletedBetweenTheReads(t *testing.T) {
	env := newLoadEnv(t, "d1")
	s := env.open(t, "sdk", 1)
	deletedId, _ := s.createWithHistory(2)
	keptId, _ := s.createWithHistory(1)
	require.NoError(t, s.st.Park(env.ctx, DetachedRow{ChangeId: "parked", SpaceId: env.spaceId, ObjectId: deletedId, Payload: []byte{1}}))
	require.False(t, s.inspectTree(deletedId).Complete())

	snap, err := s.st.inspectStorage(env.ctx, env.space(t).Storage(), ltChangeType)
	require.NoError(t, err)
	require.True(t, slices.ContainsFunc(snap.trees, func(tree storedTree) bool { return tree.id == deletedId }))
	require.NoError(t, s.st.DeleteTree(env.ctx, deletedId))
	insp, err := s.st.inspectProjection(env.ctx, snap, ltChangeType)
	require.NoError(t, err)

	ids := make([]string, 0, len(insp.Materialized))
	for _, info := range insp.Materialized {
		ids = append(ids, info.TreeId)
	}
	assert.Equal(t, []string{keptId}, ids)
	assert.Empty(t, insp.Unresolved)
}

// A trailing change with an empty payload applies nothing and still moves
// the watermark to its add-seq.
func TestInspect_EmptyTrailingChangeCompletes(t *testing.T) {
	env := newLoadEnv(t, "d1")
	s := env.open(t, "sdk", 1)
	objectId, _ := s.createWithHistory(2)
	obj := s.get(objectId)
	rows := s.state(objectId).rows

	tree := obj.Tree()
	tree.Lock()
	res, err := tree.AddContent(env.ctx, objecttree.SignableChangeContent{
		Key:               env.signKey,
		ShouldBeEncrypted: true,
	})
	tree.Unlock()
	require.NoError(t, err)
	require.Len(t, res.Added, 1)
	emptySeq := env.addSeqs(t, objectId)[res.Added[0].Id]

	stored := s.inspectTree(objectId)
	assert.Equal(t, emptySeq, stored.MaxStoredAddSeq)
	assert.Less(t, stored.MaxAddSeq, emptySeq)
	assert.False(t, stored.Complete())
	s.close()

	s = env.open(t, "sdk", 1)
	s.get(objectId)
	replayed := s.inspectTree(objectId)
	assert.Equal(t, emptySeq, replayed.MaxStoredAddSeq)
	assert.Equal(t, emptySeq, replayed.MaxAddSeq)
	assert.True(t, replayed.Complete())
	applies, _ := env.probe.snapshot()
	assert.Empty(t, applies, "the empty change applies no record")
	assert.Equal(t, rows, s.state(objectId).rows)
}

// While changes arrive one by one, a tree that reports Complete has every
// change stored when its storage was read projected; reporting incomplete is
// always allowed.
func TestInspect_ConcurrentWriterNeverFalselyComplete(t *testing.T) {
	const n = 40
	a := newLoadEnv(t, "a")
	w := a.open(t, "writer", 1)
	obj, err := w.st.Create(a.ctx, CreateOpts{ChangeType: ltChangeType})
	require.NoError(t, err)
	objectId := obj.Id()
	changeIds := make([]string, n)
	for i := range n {
		changeIds[i] = w.write(obj, ltGroupRecord(i), fmt.Sprintf("v%d", i))
	}
	w.close()
	payload := a.treePayload(t, objectId)
	a.closeApp()
	require.Len(t, payload.Changes, n)

	b := newLoadEnv(t, "b")
	r := b.open(t, "receiver", 1)
	received, err := r.st.PutTreeFromPayload(b.ctx, treestorage.TreeStorageCreatePayload{
		RootRawChange: payload.RootRawChange,
		Heads:         []string{objectId},
	})
	require.NoError(t, err)

	// Each apply lingers, so inspections land between a change's storage
	// commit and its projection.
	b.probe.mu.Lock()
	b.probe.sample = func() { time.Sleep(time.Millisecond) }
	b.probe.mu.Unlock()

	deliverErr := make(chan error, 1)
	go func() {
		defer close(deliverErr)
		tree := received.Tree()
		for _, ch := range payload.Changes {
			tree.Lock()
			_, aerr := tree.AddRawChanges(b.ctx, objecttree.RawChangesPayload{
				NewHeads:   []string{ch.Id},
				RawChanges: []*treechangeproto.RawTreeChangeWithId{ch},
			})
			tree.Unlock()
			if aerr != nil {
				deliverErr <- aerr
				return
			}
		}
	}()

	maxSeq := func(seqs map[string]uint64) (out uint64) {
		for _, id := range changeIds {
			out = max(out, seqs[id])
		}
		return out
	}
	// check asserts the invariant on one inspection.
	check := func() space.PayloadsTreeInfo {
		storedBefore := maxSeq(b.addSeqs(t, objectId))
		info := r.inspectTree(objectId)
		// Rows read after the inspection: a projected change stays projected,
		// and a change stored later carries a higher add-seq.
		seqs := b.addSeqs(t, objectId)
		rows := r.state(objectId).rows
		assert.GreaterOrEqual(t, info.MaxStoredAddSeq, storedBefore, "the storage read sees every change stored before it")
		assert.LessOrEqual(t, info.MaxStoredAddSeq, maxSeq(seqs))
		if !info.Complete() {
			return info
		}
		for i, id := range changeIds {
			if seq, stored := seqs[id]; stored && seq <= info.MaxStoredAddSeq {
				assert.Contains(t, rows, ltGroupRecord(i), "change %d (add-seq %d) is stored and not projected", i, seq)
			}
		}
		return info
	}
	for delivering := true; delivering; {
		select {
		case derr, failed := <-deliverErr:
			require.False(t, failed, "deliver: %v", derr)
			delivering = false
		default:
			check()
		}
	}
	final := check()
	assert.True(t, final.Complete())
	assert.Equal(t, b.maxNonRootAddSeq(t, objectId), final.MaxStoredAddSeq)
	assert.Len(t, r.state(objectId).rows, n)
}
