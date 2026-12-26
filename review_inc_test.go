package anysyncsdk

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/space"
)

// An upserted $inc on top of a created number, over a rebuilt projection.
func TestReview01_UpsertIncSurvivesProjectionRebuild(t *testing.T) {
	dataDir := t.TempDir()
	provider := wmProvider(t, dataDir)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	sdk, err := Open(ctx, gbConfig(t, dataDir), provider)
	require.NoError(t, err)
	sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "GB4"})
	require.NoError(t, err)
	spaceId := sp.Id()
	typeId, err := sp.Types().Create(ctx, space.TypeCreateParams{Name: "Task"})
	require.NoError(t, err)
	propId, err := sp.Types().AddProperty(ctx, typeId, space.PropertyDraft{Name: "Points", Kind: space.PropertyKindNumber})
	require.NoError(t, err)
	var objs []string
	for range 16 {
		id, err := sp.Objects().Create(ctx, space.CreateObjectOpts{Type: typeId, InitialProperties: map[string]map[string]any{typeId: {propId: 10}}})
		require.NoError(t, err)
		res, err := sp.Modify(ctx, space.ModifyBatch{ObjectId: id, Dataset: "objects", Records: []space.RecordModify{{Id: id, Upsert: true, Ops: []space.Op{
			{Type: space.OpInc, Path: typeId + "." + propId, Value: 5}}}}})
		require.NoError(t, err)
		require.Empty(t, res.Rejections)
		objs = append(objs, id)
	}
	require.NoError(t, sdk.Close())
	gbWipeProjection(t, dataDir)
	sp = gbBoot(t, ctx, dataDir, spaceId, provider)
	require.Eventually(t, func() bool {
		for _, id := range objs {
			row, err := sp.Objects().Get(ctx, id)
			if err != nil || row.GetString("any", "type") == "" {
				return false
			}
		}
		return true
	}, 20*time.Second, 50*time.Millisecond)
	time.Sleep(500 * time.Millisecond)
	before, bad := 0, 0
	for _, id := range objs {
		if id < typeId {
			before++
		}
		row, err := sp.Objects().Get(ctx, id)
		require.NoError(t, err)
		if got := row.GetInt(typeId, propId); got != 15 {
			bad++
			if bad == 1 {
				t.Logf("points = %d, want 15", got)
			}
		}
	}
	t.Logf("%d of 16 objects sort before their type; %d show a wrong number", before, bad)
	require.Zero(t, bad)
}
