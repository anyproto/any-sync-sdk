package anysyncsdk

import (
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/space"
)

// List answers from the rows: it returns while the load of a listed
// space is held, and the row of a space that is not loaded still names
// its author and type.
func TestSDK_List_AnswersFromRows(t *testing.T) {
	sdk, ctx := admissionSDK(t, t.TempDir())
	created, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "Listed"})
	require.NoError(t, err)
	id := created.Id()
	indexId, err := space.SpaceIndexObjectId(id)
	require.NoError(t, err)
	assert.Equal(t, created.SpaceIndexObjectId(), indexId)
	account := sdk.Account().Id()
	require.Eventually(t, func() bool {
		rec, ok := sdk.tsp.Get(ctx, id)
		return ok && rec.Owner == account
	}, 10*time.Second, 20*time.Millisecond, "the row names the owner")
	waitBoot(t, ctx, sdk)
	require.NoError(t, sdk.Spaces().Evict(ctx, id))
	require.False(t, resident(sdk, id))
	gate := holdAdmission(t, sdk, id)
	loaded := make(chan error, 1)
	go func() {
		_, err := sdk.app.GetSpace(ctx, id)
		loaded <- err
	}()
	gate.waitHeld(t)

	start := time.Now()
	list, err := sdk.Spaces().List(ctx)
	require.NoError(t, err)
	assert.Less(t, time.Since(start), 500*time.Millisecond, "List does not wait for the load")
	idx := slices.IndexFunc(list, func(info space.SpaceInfo) bool { return info.Id == id })
	require.GreaterOrEqual(t, idx, 0)
	assert.Equal(t, account, list[idx].Author)
	assert.Equal(t, space.SpaceTypeAny, list[idx].SpaceType)

	gate.release()
	require.NoError(t, <-loaded)
}

func TestSpaceIndexObjectId_BadId(t *testing.T) {
	for _, id := range []string{
		"",
		"no-dot",
		"bafyreibls6gvs7tnqnbci2hvum3apmggkuqicuidkg2iwmivk47kqxride",
		"bafyreibls6gvs7tnqnbci2hvum3apmggkuqicuidkg2iwmivk47kqxride.",
		"not-a-cid.1ufw88v1uozle",
		"bafyreibls6gvs7tnqnbci2hvum3apmggkuqicuidkg2iwmivk47kqxride.1-2",
		".1ufw88v1uozle",
		"bafyreibls6gvs7tnqnbci2hvum3apmggkuqicuidkg2iwmivk47kqxride.zzzzzzzzzzzzzzzzzzzz",
	} {
		_, err := space.SpaceIndexObjectId(id)
		assert.ErrorIs(t, err, space.ErrBadSpaceId, "%q", id)
	}
}
