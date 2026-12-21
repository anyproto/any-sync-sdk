package anysyncsdk

import (
	"context"
	"testing"
	"time"

	"github.com/anyproto/any-sync/commonspace/object/accountdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/spaceimpl"
	"github.com/anyproto/any-sync-sdk/internal/techspace"
	"github.com/anyproto/any-sync-sdk/space"
)

// A 1-1 deleted and added again at once, offline, ends Active and loaded
// over its storage each time while the deletion reconciler runs its
// passes back to back; the next session's boot keeps it.
func TestSDK_Sections_OneToOneRecreatedRightAfterDelete(t *testing.T) {
	defer spaceimpl.SetDeletionReconcileIntervalForTest(time.Millisecond)()
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	sdk, closeSDK := openOffline(t, ctx, dir)
	waitBoot(t, ctx, sdk)
	peer, err := accountdata.NewRandom()
	require.NoError(t, err)
	peerId := peer.SignKey.GetPublic().Account()
	one, err := sdk.Spaces().OneToOne(ctx, peerId)
	require.NoError(t, err)
	id := one.Id()

	const rounds = 6
	for round := range rounds {
		require.NoError(t, sdk.Spaces().Delete(ctx, id), "round %d", round)
		quick, cancelQuick := context.WithTimeout(ctx, admissionCallTimeout)
		one, err = sdk.Spaces().OneToOne(quick, peerId)
		cancelQuick()
		require.NoError(t, err, "the 1-1 is added again right after its delete, round %d", round)
		requireActiveOneToOne(t, ctx, sdk, one)
	}
	require.NoError(t, closeSDK())

	sdk, ctx = admissionSDK(t, dir)
	reopened, err := sdk.Spaces().Get(ctx, id)
	require.NoError(t, err)
	requireActiveOneToOne(t, ctx, sdk, reopened)
}

// requireActiveOneToOne checks that sp's 1-1 is active, loaded and
// stored, and that sp writes.
func requireActiveOneToOne(t *testing.T, ctx context.Context, sdk *SDK, sp space.Space) {
	t.Helper()
	rec, ok := sdk.tsp.Get(ctx, sp.Id())
	require.True(t, ok)
	assert.Equal(t, techspace.StatusActive, rec.RemoteStatus)
	assert.Equal(t, techspace.StatusActive, rec.LocalStatus)
	assert.True(t, resident(sdk, sp.Id()), "the 1-1 is loaded")
	assert.True(t, sdk.app.SpaceExists(sp.Id()), "the 1-1 is stored")
	wmWrite(t, ctx, sp, 1)
}
