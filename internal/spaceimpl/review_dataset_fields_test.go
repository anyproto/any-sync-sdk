package spaceimpl

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/space"
)

// The same race on a runtime records dataset: A and C each add a field.
func TestReview04_ConcurrentDatasetFields(t *testing.T) {
	a, b, c := rvDevice(t, "a"), rvDevice(t, "b"), rvDevice(t, "c")
	lost, tried := 0, 0
	for range 10 {
		typ, err := a.sp.Types().Create(a.ctx, space.TypeCreateParams{Name: "Task"})
		require.NoError(t, err)
		_, err = a.sp.Types().AddPart(a.ctx, typ, space.PartDraft{Key: "log", Datasets: []space.DatasetDraft{{
			Key: "log", IdRule: space.IdUser, Fields: []space.DatasetFieldDraft{{Key: "title", Kind: space.PropertyKindString}}}}})
		require.NoError(t, err)
		defs, err := a.sp.Types().Datasets(a.ctx, typ)
		require.NoError(t, err)
		require.Len(t, defs, 1)
		b.sync(a, typ)
		c.sync(a, typ)
		obj, err := a.sp.Objects().Create(a.ctx, space.CreateObjectOpts{Type: typ})
		require.NoError(t, err)
		_, err = a.sp.Types().AddDatasetField(a.ctx, typ, defs[0].Id, space.DatasetFieldDraft{Key: "one", Kind: space.PropertyKindString})
		require.NoError(t, err)
		_, err = c.sp.Types().AddDatasetField(c.ctx, typ, defs[0].Id, space.DatasetFieldDraft{Key: "two", Kind: space.PropertyKindString})
		require.NoError(t, err)
		b.sync(c, typ)
		a.sync(c, typ)
		ds := typ + "_log"
		res, err := a.sp.Modify(a.ctx, space.ModifyBatch{ObjectId: obj, Dataset: ds, Records: []space.RecordModify{{Id: "r1", Upsert: true, Ops: []space.Op{
			{Type: space.OpSet, Path: "title", Value: "t"}, {Type: space.OpSet, Path: "one", Value: "1"}, {Type: space.OpSet, Path: "two", Value: "2"}}}}})
		require.NoError(t, err)
		require.Empty(t, res.Rejections)
		b.sync(a, obj)
		b.sync(a, typ)
		require.NoError(t, b.store.Drain(b.ctx))
		get := func(d *rvDev) [3]string {
			o, err := d.store.Get(d.ctx, obj)
			require.NoError(t, err)
			require.ElementsMatch(t, a.heads(obj), o.Tree().Heads())
			r := o.Controller().Get(d.ctx, ds, "r1")
			if r == nil {
				return [3]string{"no row"}
			}
			return [3]string{r.GetString("title"), r.GetString("one"), r.GetString("two")}
		}
		tried++
		if x, y := get(a), get(b); x != y {
			if lost++; lost == 1 {
				t.Logf("A %q, B %q", x, y)
			}
		}
	}
	t.Logf("dataset fields: rows differ %d of %d", lost, tried)
	assert.Zero(t, lost)
}
