package anysyncsdk

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/space"
)

// A derived space's row carries its ACL-sourced state right after
// Derive: the watchers the load starts find the row.
func TestSDK_Derive_RowIsMirroredAtOnce(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	sdk, closeSDK := openOffline(t, ctx, t.TempDir())
	defer func() { assert.NoError(t, closeSDK()) }()
	waitBoot(t, ctx, sdk)

	sp, err := sdk.Spaces().Derive(ctx, space.DeriveRequest{Seed: []byte("derive-mirror"), Name: "derived"})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		rec, ok := sdk.tsp.Get(ctx, sp.Id())
		return ok && rec.PushKeys != nil && rec.OwnRole == space.PermissionOwner
	}, 5*time.Second, 20*time.Millisecond, "the row gets the push keys and the own role without waiting for a mirror retry")
}
