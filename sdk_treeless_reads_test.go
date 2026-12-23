package anysyncsdk

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/space"
)

// treelessFixture is an account reopened over a space with one derived
// object of 8 records, r1..r8 by n, and no object loaded since.
type treelessFixture struct {
	ctx    context.Context
	sdk    *SDK
	sp     space.Space
	objId  string
	collId string
}

var treelessSeed = []byte("treeless-reads")

func (f *treelessFixture) derive(collections ...string) (string, error) {
	return f.sp.Objects().Derive(f.ctx, space.DeriveObjectOpts{Seed: treelessSeed, Type: "wm-blocks-type", Collections: collections})
}

func (f *treelessFixture) write(t *testing.T, id string, n int) {
	t.Helper()
	_, err := f.sp.Modify(f.ctx, space.ModifyBatch{ObjectId: f.objId, Dataset: wmDataset, Records: []space.RecordModify{{
		Id: id, Upsert: true, Ops: []space.Op{{Type: space.OpSet, Path: "n", Value: n}},
	}}})
	require.NoError(t, err)
}

func (f *treelessFixture) loaded(t *testing.T) bool {
	t.Helper()
	st, err := f.sdk.spaces.StoreFor(f.ctx, f.sp.Id())
	require.NoError(t, err)
	return st.PeekLoaded(f.objId) != nil
}

func (f *treelessFixture) window() space.Query {
	return f.sp.Query(f.objId, wmDataset).Sort("n").Limit(3)
}

func newTreelessFixture(t *testing.T) *treelessFixture {
	t.Helper()
	dataDir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	t.Cleanup(cancel)
	f := &treelessFixture{ctx: ctx}
	var err error
	f.sdk, err = Open(ctx, wmConfig(t, dataDir), wmProvider(t, dataDir))
	require.NoError(t, err)
	f.sp, err = f.sdk.Spaces().Create(ctx, space.CreateRequest{Name: "Treeless"})
	require.NoError(t, err)
	spaceId := f.sp.Id()
	f.collId, err = f.sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "C"})
	require.NoError(t, err)
	f.objId, err = f.derive()
	require.NoError(t, err)
	for i := 1; i <= 8; i++ {
		f.write(t, fmt.Sprintf("r%d", i), i)
	}
	require.NoError(t, f.sdk.Close())

	f.sdk, err = Open(ctx, wmConfig(t, dataDir), wmProvider(t, dataDir))
	require.NoError(t, err)
	t.Cleanup(func() { _ = f.sdk.Close() })
	f.sp, err = f.sdk.Spaces().Get(ctx, spaceId)
	require.NoError(t, err)
	require.False(t, f.loaded(t))
	return f
}

func TestTreelessReads_LeaveTheObjectUnloaded(t *testing.T) {
	f := newTreelessFixture(t)

	rows, err := f.window().All(f.ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{"r1", "r2", "r3"}, idsOfRows(rows))
	n, err := f.sp.Query(f.objId, wmDataset).Count(f.ctx)
	require.NoError(t, err)
	assert.Equal(t, 8, n)
	one, err := f.sp.Query(f.objId, wmDataset).Filter(map[string]any{"n": 5}).One(f.ctx)
	require.NoError(t, err)
	assert.Equal(t, "r5", one.GetString("id"))
	n, err = f.sp.Aggregate(f.objId, wmDataset, `[{"$match":{"n":{"$gt":6}}}]`).Count(f.ctx)
	require.NoError(t, err)
	assert.Equal(t, 2, n)
	_, err = f.sp.Query(f.objId, "no-such-dataset").All(f.ctx)
	assert.ErrorIs(t, err, space.ErrDatasetUnknown)
	res, err := f.window().Subscribe(f.ctx, space.QueryOpts{})
	require.NoError(t, err)
	defer func() { _ = res.Sub.Close() }()
	assert.Equal(t, []string{"r1", "r2", "r3"}, idsOfRows(res.Initial))
	assert.False(t, f.loaded(t))

	// The first write loads the object; the window opened without it
	// follows and refills past its edge.
	f.write(t, "r1", 100)
	require.True(t, f.loaded(t))
	view := map[string]struct{}{"r1": {}, "r2": {}, "r3": {}}
	want := map[string]struct{}{"r2": {}, "r3": {}, "r4": {}}
	for !assert.ObjectsAreEqual(want, view) {
		evs, err := res.Sub.Events().Wait(f.ctx)
		require.NoError(t, err, "view %v, sub err %v", view, res.Sub.Err())
		for _, ev := range evs {
			for _, r := range ev.Added {
				view[r.Id] = struct{}{}
			}
			for _, r := range ev.Removed {
				delete(view, r.Id)
			}
		}
	}
	assert.NoError(t, res.Sub.Err())
}

func TestTreelessReads_DeriveLoadsOnlyToWrite(t *testing.T) {
	f := newTreelessFixture(t)

	id, err := f.derive()
	require.NoError(t, err)
	assert.Equal(t, f.objId, id)
	assert.False(t, f.loaded(t), "nothing to change")

	id, err = f.derive(f.collId)
	require.NoError(t, err)
	assert.Equal(t, f.objId, id)
	assert.True(t, f.loaded(t), "a new collection is a write")
	row, err := f.sp.Objects().Get(f.ctx, f.objId)
	require.NoError(t, err)
	assert.Contains(t, row.String(), f.collId)
}
