package spaceobjects

import (
	"context"
	"path/filepath"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/object"
)

// A store built without a space refuses every tree operation with
// errNoSpace instead of panicking, and serves its database reads.
func TestStore_WithoutSpace(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "sdk.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	st := NewStore(StoreConfig{DB: db, SpaceId: "spaceA", Alloc: object.NewVersionAllocator("")})
	t.Cleanup(func() { _ = st.Close() })
	require.NoError(t, st.EnsureApplySeq(ctx))

	_, err = st.Get(ctx, "obj")
	require.ErrorIs(t, err, errNoSpace, "Get")
	_, err = st.Create(ctx, CreateOpts{})
	require.ErrorIs(t, err, errNoSpace, "Create")
	_, err = st.Derive(ctx, DeriveOpts{ChangePayload: []byte("test/nospace")})
	require.ErrorIs(t, err, errNoSpace, "Derive")
	_, err = st.HasTree(ctx, "obj")
	require.ErrorIs(t, err, errNoSpace, "HasTree")
	_, err = st.TreeEntries(ctx, []string{"obj"})
	require.ErrorIs(t, err, errNoSpace, "TreeEntries")
	_, err = st.TreeIdsByChangeType(ctx, "any")
	require.ErrorIs(t, err, errNoSpace, "TreeIdsByChangeType")
	require.ErrorIs(t, st.DeleteTree(ctx, "obj"), errNoSpace, "DeleteTree")
	assert.False(t, st.HoldsTree(ctx, "obj"))
	assert.Nil(t, st.PeekLoaded("obj"))

	_, err = st.Generation(ctx)
	require.NoError(t, err)
	seq, err := st.MaxApplySeq(ctx)
	require.NoError(t, err)
	assert.Zero(t, seq)
	changed, err := st.ChangedObjects(ctx, 0, 10)
	require.NoError(t, err)
	assert.Empty(t, changed)
	parked, err := st.ParkedObjects(ctx)
	require.NoError(t, err)
	assert.Empty(t, parked)
	_, err = st.Health(ctx)
	require.NoError(t, err)
}
