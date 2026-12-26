package anysyncsdk

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/space"
)

// A device whose storage holds a space's trees but no rows of them yet (a sync
// that stored them and could not read them, "tree parked: no read key"). It
// restarts while the key is still missing, then again once the key is here.
func TestReview02_BootWithoutTheKeyThenWithIt(t *testing.T) {
	dataDir := t.TempDir()
	provider := wmProvider(t, dataDir)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	const n = 5
	var spaceId string
	var objs []string
	{
		sdk, err := Open(ctx, gbConfig(t, dataDir), provider)
		require.NoError(t, err)
		sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "GB3"})
		require.NoError(t, err)
		spaceId = sp.Id()
		typeId, err := sp.Types().Create(ctx, space.TypeCreateParams{Name: "Task"})
		require.NoError(t, err)
		for range n {
			id, err := sp.Objects().Create(ctx, space.CreateObjectOpts{Type: typeId})
			require.NoError(t, err)
			objs = append(objs, id)
		}
		c, err := sp.QueryObjects().Count(ctx)
		require.NoError(t, err)
		t.Logf("written: %d rows in objects", c)
		require.NoError(t, sdk.Close())
	}
	gbWipeProjection(t, dataDir)

	// Boot 1: the space loads, its read keys are not here.
	{
		opened := make(chan *SDK, 1)
		bootstrapTestHook = func(hctx context.Context) {
			sdk := <-opened
			_, err := sdk.spaces.StoreFor(hctx, spaceId)
			require.NoError(t, err)
			h, ok := sdk.app.PickSpace(hctx, spaceId)
			require.True(t, ok)
			acl := h.Inner().Acl()
			acl.Lock()
			clear(acl.AclState().Keys())
			acl.Unlock()
		}
		t.Cleanup(func() { bootstrapTestHook = nil })
		sdk, err := Open(ctx, gbConfig(t, dataDir), provider)
		require.NoError(t, err)
		opened <- sdk
		<-sdk.BootstrapDone()
		sp, err := sdk.Spaces().Get(ctx, spaceId)
		require.NoError(t, err)
		c, err := sp.QueryObjects().Count(ctx)
		require.NoError(t, err)
		t.Logf("boot 1, no key: %d rows in objects, caught up=%v", c, sdk.isCaughtUp(spaceId))
		require.NoError(t, sdk.Close())
		bootstrapTestHook = nil
		t.Logf("saved space watermark: %d", wmRead(t, dataDir, spaceId))
	}

	// Boot 2 and 3: the keys are read from the stored ACL again.
	for boot := 2; boot <= 3; boot++ {
		sdk, err := Open(ctx, gbConfig(t, dataDir), provider)
		require.NoError(t, err)
		<-sdk.BootstrapDone()
		sp, err := sdk.Spaces().Get(ctx, spaceId)
		require.NoError(t, err)
		time.Sleep(time.Second)
		c, err := sp.QueryObjects().Count(ctx)
		require.NoError(t, err)
		t.Logf("boot %d, with the key: %d rows in objects", boot, c)
		if boot == 3 && c < n {
			rows, lerr := sp.Objects().Get(ctx, objs[0])
			t.Logf("direct Get of one object: row=%s err=%v", rows, lerr)
			c2, cerr := sp.QueryObjects().Count(ctx)
			require.NoError(t, cerr)
			t.Logf("after it: %d rows in objects", c2)
		}
		if boot == 3 {
			require.GreaterOrEqual(t, c, n, "objects in storage never reach the queries")
		}
		require.NoError(t, sdk.Close())
		t.Logf("saved space watermark after boot %d: %d", boot, wmRead(t, dataDir, spaceId))
	}
}
