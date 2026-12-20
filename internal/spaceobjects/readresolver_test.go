package spaceobjects

import (
	"context"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/handler"
	"github.com/anyproto/any-sync-sdk/internal/readstate"
)

// A store with a tracked dataset wires its engine to the resolver and
// the loader. Built without a space, the resolver refuses and the
// engine's loader fails with the store's "no space" error: the merge
// ends with that error, not the refusal, and commits nothing.
func TestReadResolver_StoreWithoutSpaceRefusesThenFailsLoad(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, t.TempDir()+"/test.db", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	tracked := []handler.Type{{Id: "t", Name: "T", Datasets: []handler.Dataset{{
		Name: "msgs", Handler: handler.DefaultHandler{}, Schema: handler.Schema{Dynamic: true},
		ReadTracking: &handler.ReadTracking{
			Classify: func(*handler.ChangeCtx, *handler.RecordChange) handler.ReadClassification {
				return handler.ReadClassification{Track: true}
			},
		},
	}}}}
	s := NewStore(StoreConfig{DB: db, SpaceId: "spaceA", ExtTypes: tracked})
	eng := s.ReadState()
	require.NotNil(t, eng)

	_, _, _, err = s.readResolver()(ctx, "obj", "c1")
	require.ErrorIs(t, err, readstate.ErrSpaceNotResident)

	err = eng.WriteTx(ctx, func(txCtx context.Context) error {
		_, err := eng.MergeHeads(txCtx, "obj", []string{"c1"})
		return err
	})
	require.ErrorIs(t, err, errNoSpace, "the loader ran and its error surfaced")
	heads, _, err := eng.Frontier(ctx, "obj")
	require.NoError(t, err)
	require.Empty(t, heads, "nothing committed")
}
