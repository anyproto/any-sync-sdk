package spaceimpl

import (
	"context"
	"testing"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/spaceobjects"
	"github.com/anyproto/any-sync-sdk/space"
)

// A refill with no apply behind it reads through the loaded object, else
// through the window's own controller, and never loads the object.
func TestObjectWindow_RefillWithoutALoadedObject(t *testing.T) {
	ctx := context.Background()
	s, objectId := newOfflineSpace(t)
	_, err := s.Modify(ctx, space.ModifyBatch{ObjectId: objectId, Dataset: "wt_notes", Records: []space.RecordModify{
		{Id: "r1", Upsert: true, Ops: []space.Op{{Type: space.OpSet, Path: "title", Value: "one"}}},
		{Id: "r2", Upsert: true, Ops: []space.Op{{Type: space.OpSet, Path: "title", Value: "two"}}},
	}})
	require.NoError(t, err)
	gaps := spaceobjects.NewGapSet()
	s.store.SetGapSet(gaps)
	s.store.Drop(objectId)

	ctrl, err := s.store.ReadController(ctx, objectId, "wt_notes")
	require.NoError(t, err)
	require.Nil(t, s.store.PeekLoaded(objectId))
	w := objectWindow{ctrl: ctrl, objectId: objectId, dataset: "wt_notes"}
	refill := func(w objectWindow) ([]string, error) {
		read, err := newRefill(refillSpec{ctx: ctx, store: s.store, source: objectSource(s.store, w)})(nil)
		if err != nil {
			return nil, err
		}
		defer read.Close()
		var ids []string
		err = read.Rows(func(id string, _ *anyenc.Value) { ids = append(ids, id) })
		return ids, err
	}

	ids, err := refill(w)
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"r1", "r2"}, ids)
	assert.Nil(t, s.store.PeekLoaded(objectId))

	// The object's load closed the window's handles, and its own close
	// closed them again.
	obj, err := s.store.Get(ctx, objectId)
	require.NoError(t, err)
	assert.Same(t, obj.Controller(), w.controller(s.store, nil))
	s.store.Drop(objectId)
	assert.Same(t, ctrl, w.controller(s.store, nil))
	ids, err = refill(w)
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"r1", "r2"}, ids)

	_, err = refill(objectWindow{objectId: objectId, dataset: "wt_notes"})
	assert.ErrorIs(t, err, errRefillNoObject, "opened before the object was here")
	unknown := w
	unknown.dataset = "no-such-dataset"
	_, err = refill(unknown)
	assert.ErrorIs(t, err, errRefillNoObject)
	gaps.Set(objectId, true)
	_, err = refill(w)
	assert.ErrorIs(t, err, errRefillNoObject, "rows that may lack a record")
}
