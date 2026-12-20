package spaceobjects

import (
	"context"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/stretchr/testify/assert"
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
	t.Cleanup(func() { _ = s.Close() })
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

// TestReadResolver_ClosedStoreIsNotResident checks that once the Store
// closed with its space, the resolver reports the space not resident, and
// a mark in a write tx over that resolver ends with ErrSpaceNotResident,
// never with a storage error.
func TestReadResolver_ClosedStoreIsNotResident(t *testing.T) {
	env := newLoadEnv(t, "a")
	sess := env.open(t, "sdk", 1)
	objectId, changeIds := sess.createWithHistory(2)
	resolve := sess.st.readResolver()
	_, _, ok, err := resolve(env.ctx, objectId, changeIds[0])
	require.NoError(t, err)
	require.True(t, ok)
	// The engine a merge or mark took before the close.
	eng := readstate.New(sess.db, env.spaceId, sess.st.applySeqs.Next, resolve, sess.st.readLoader())
	require.NoError(t, eng.Open(env.ctx))

	require.NoError(t, env.app.EvictSpace(env.ctx, env.spaceId))
	require.NoError(t, sess.st.Close())

	_, _, _, err = resolve(env.ctx, objectId, changeIds[0])
	assert.ErrorIs(t, err, readstate.ErrSpaceNotResident)
	err = eng.WriteTx(env.ctx, func(txCtx context.Context) error {
		_, err := eng.MarkRead(txCtx, objectId, []string{"change-of-another-device"})
		return err
	})
	assert.ErrorIs(t, err, readstate.ErrSpaceNotResident)
}

// TestReadState_ClosedStoreRefusesWriteTx checks that once the Store
// closed, its own read-state engine refuses a write tx with
// ErrSpaceNotResident without running it, though its space is still
// loaded.
func TestReadState_ClosedStoreRefusesWriteTx(t *testing.T) {
	env := newLoadEnv(t, "a")
	sess := env.open(t, "sdk", 1)
	objectId, changeIds := sess.createWithHistory(2)
	eng := sess.st.ReadState()
	require.NotNil(t, eng)

	require.NoError(t, sess.st.Close())
	ran := false
	err := eng.WriteTx(env.ctx, func(txCtx context.Context) error {
		ran = true
		_, err := eng.MarkRead(txCtx, objectId, changeIds)
		return err
	})
	require.ErrorIs(t, err, readstate.ErrSpaceNotResident)
	assert.False(t, ran, "the tx body ran")
}
