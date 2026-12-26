package spaceobjects

import (
	"testing"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/handler"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
)

// Changes stored past the watermark, then a load at a newer or the same handler version.
func TestReview06_UnreadPastWatermark(t *testing.T) {
	for _, version := range []int{1, 2} {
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
		assert.Equal(t, ltExpectedTexts(10), ltTexts(t, r.state(objectId).rows), "handler version %d", version)
		_, unread = r.readState(objectId)
		t.Logf("handler version %d: want %d unread, got %d", version, len(more), len(unread))
		assert.Equal(t, ltSorted(more), unread, "handler version %d", version)
		r.close()
	}
}

// zzTypes adds a second tracked dataset to the fixture's.
func zzTypes(version int, probe *ltProbe) []handler.Type {
	types := ltTypes(version, probe)
	second := ltTypes(1, probe)[0]
	second.Id, second.Name = "loadtest-second", "Second"
	second.Datasets[0].Name = "lt_second"
	second.Datasets[0].DataVersion = "lt-second-v1"
	return append(types, second)
}

func zzWriteSecond(t *testing.T, s *loadSession, obj *object.Object, id string) string {
	t.Helper()
	a := &anyenc.Arena{}
	res, err := obj.LocalWrite(s.env.ctx, crdt.Change{Dataset: "lt_second", DataVersion: "lt-second-v1",
		Records: []crdt.RecordChange{{Id: id, Upsert: true, Ops: []crdt.Op{
			{Type: crdt.OpSet, Path: []string{ltText}, Payload: a.NewString("second " + id)},
		}}}})
	require.NoError(t, err)
	require.Empty(t, res.Rejections)
	return res.ChangeId
}

// An older build parks the changes of a dataset it lacks. The newer build has
// the dataset, with the first dataset's handler version bumped or not.
func TestReview06_UnreadParked(t *testing.T) {
	for _, version := range []int{1, 2} {
		a, b := newLoadEnv(t, "a"), newLoadEnv(t, "b")
		w := a.openTypes(t, "live", zzTypes(1, a.probe))
		objectId, first := w.createWithHistory(2)

		old := b.open(t, "live", 1)
		obj, err := old.st.PutTreeFromPayload(b.ctx, a.treePayload(t, objectId))
		require.NoError(t, err)
		b.deliver(t, obj, a.treePayload(t, objectId))
		_, unread := old.readState(objectId)
		require.Equal(t, ltSorted(first), unread)
		second := []string{zzWriteSecond(t, w, w.get(objectId), "s1"), zzWriteSecond(t, w, w.get(objectId), "s2")}
		b.deliver(t, obj, a.treePayload(t, objectId))
		require.Len(t, countDetached(t, b.ctx, old.st), 2)
		_, unread = old.readState(objectId)
		require.Equal(t, ltSorted(first), unread, "a parked change is not unread yet")
		old.close()

		r := b.openTypes(t, "live", zzTypes(version, b.probe))
		r.get(objectId)
		require.NoError(t, r.st.Drain(b.ctx))
		require.Empty(t, countDetached(t, b.ctx, r.st))
		coll, err := r.db.OpenCollection(b.ctx, objectId+"_lt_second")
		require.NoError(t, err)
		require.Len(t, r.docs(coll), 2, "both messages are in the rows")
		_, unread = r.readState(objectId)
		t.Logf("handler version %d: want %d unread, got %d", version, len(first)+len(second), len(unread))
		assert.Equal(t, ltSorted(append(first, second...)), unread, "handler version %d", version)
		r.close()
	}
}

func TestReview06_UnreadParkedDrainFirst(t *testing.T) {
	for _, version := range []int{1, 2} {
		a, b := newLoadEnv(t, "a"), newLoadEnv(t, "b")
		w := a.openTypes(t, "live", zzTypes(1, a.probe))
		objectId, first := w.createWithHistory(2)

		old := b.open(t, "live", 1)
		obj, err := old.st.PutTreeFromPayload(b.ctx, a.treePayload(t, objectId))
		require.NoError(t, err)
		b.deliver(t, obj, a.treePayload(t, objectId))
		_, unread := old.readState(objectId)
		require.Equal(t, ltSorted(first), unread)
		second := []string{zzWriteSecond(t, w, w.get(objectId), "s1"), zzWriteSecond(t, w, w.get(objectId), "s2")}
		b.deliver(t, obj, a.treePayload(t, objectId))
		require.Len(t, countDetached(t, b.ctx, old.st), 2)
		_, unread = old.readState(objectId)
		require.Equal(t, ltSorted(first), unread, "a parked change is not unread yet")
		old.close()

		r := b.openTypes(t, "live", zzTypes(version, b.probe))
		require.NoError(t, r.st.Drain(b.ctx))
		r.get(objectId)
		require.Empty(t, countDetached(t, b.ctx, r.st))
		coll, err := r.db.OpenCollection(b.ctx, objectId+"_lt_second")
		require.NoError(t, err)
		require.Len(t, r.docs(coll), 2, "both messages are in the rows")
		_, unread = r.readState(objectId)
		t.Logf("handler version %d: want %d unread, got %d", version, len(first)+len(second), len(unread))
		assert.Equal(t, ltSorted(append(first, second...)), unread, "handler version %d", version)
		r.close()
	}
}

// An unread message is deleted; the delete is stored past the watermark.
func TestReview06_DeletePastWatermark(t *testing.T) {
	for _, version := range []int{1, 2} {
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
		_, err := w.get(objectId).LocalWrite(env.ctx, crdt.Change{Dataset: ltDataset, DataVersion: ltDataVersion,
			Records: []crdt.RecordChange{{Id: "m1", Ops: []crdt.Op{{Type: crdt.OpDelete}}}}})
		require.NoError(t, err)
		w.close()

		r = env.open(t, "reader", version)
		r.get(objectId)
		t.Logf("handler version %d: m1 row %s", version, func() string {
			v, _ := anyenc.Parse([]byte(r.state(objectId).rows["m1"]))
			return v.String()
		}())
		_, unread = r.readState(objectId)
		assert.NotContains(t, unread, msg, "handler version %d: the deleted message is still unread", version)
		r.close()
	}
}
