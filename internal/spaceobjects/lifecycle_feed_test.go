package spaceobjects

import (
	"testing"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
)

// A load that replays stored changes without writing a row gives the
// object one new entry in the change feed; a load with nothing to
// replay gives none.
func TestLoad_ReplayWithoutRowsNamesTheObjectInTheFeed(t *testing.T) {
	env := newLoadEnv(t, "a")
	w := env.open(t, "writer", 1)
	objectId, _ := w.createWithHistory(2)
	w.close()

	r := env.open(t, "reader", 1)
	before := r.get(objectId).Controller().MaxApplySeq()
	require.Positive(t, before)
	r.close()

	// The writer stores a change of a dataset the reader does not know.
	types := ltTypes(1, env.probe)
	extra := types[0].Datasets[0]
	extra.Name, extra.DataVersion, extra.ReadTracking = "lt_extra", "lt-extra-v1", nil
	types[0].Datasets = append(types[0].Datasets, extra)
	w = env.openTypes(t, "writer", types)
	a := &anyenc.Arena{}
	res, err := w.get(objectId).LocalWrite(env.ctx, crdt.Change{
		Dataset:     extra.Name,
		DataVersion: extra.DataVersion,
		Records: []crdt.RecordChange{{Id: "x0", Upsert: true, Ops: []crdt.Op{
			{Type: crdt.OpSet, Path: []string{ltText}, Payload: a.NewString("v")},
		}}},
	})
	require.NoError(t, err)
	require.Empty(t, res.Rejections)
	w.close()

	feed := func(s *loadSession) *[]ObjectChange {
		var got []ObjectChange
		s.t.Cleanup(s.st.SubscribeChanges(func(c ObjectChange) { got = append(got, c) }))
		return &got
	}
	// A load that failed for the missing read key left the object gapped.
	r = env.open(t, "reader", 1)
	gaps := NewGapSet()
	gaps.Set(objectId, true)
	r.st.SetGapSet(gaps)
	got := feed(r)
	named := r.get(objectId).Controller().MaxApplySeq()
	assert.Greater(t, named, before)
	assert.Equal(t, []ObjectChange{{ObjectId: objectId, ApplySeq: named}}, *got)
	assert.False(t, gaps.Has(objectId))
	r.close()

	r = env.open(t, "reader", 1)
	got = feed(r)
	assert.Equal(t, named, r.get(objectId).Controller().MaxApplySeq(), "the entry is stored")
	assert.Empty(t, *got)
}
