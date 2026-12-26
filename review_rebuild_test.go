package anysyncsdk

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/auth"
	"github.com/anyproto/any-sync-sdk/config"
	"github.com/anyproto/any-sync-sdk/space"
)

func gbConfig(t *testing.T, dataDir string) config.Config {
	cfg := wmConfig(t, dataDir)
	off := false
	cfg.P2P.Enabled = &off
	return cfg
}

// gbWipeProjection removes sdk.db; any-sync's own storage stays.
func gbWipeProjection(t *testing.T, dataDir string) {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(dataDir, "sdk.db*"))
	require.NoError(t, err)
	require.NotEmpty(t, matches)
	for _, m := range matches {
		require.NoError(t, os.Remove(m))
	}
}

func gbBoot(t *testing.T, ctx context.Context, dataDir, spaceId string, provider auth.Provider) space.Space {
	t.Helper()
	sdk, err := Open(ctx, gbConfig(t, dataDir), provider)
	require.NoError(t, err)
	t.Cleanup(func() { _ = sdk.Close() })
	select {
	case <-sdk.BootstrapDone():
	case <-ctx.Done():
		t.Fatal("bootstrap did not complete")
	}
	sp, err := sdk.Spaces().Get(ctx, spaceId)
	require.NoError(t, err)
	return sp
}

// Public API only. Session 1 writes objects of a user-defined type and then
// edits them the way any-ui does (Modify on `objects`, upsert:false). sdk.db is
// then removed, as after a rebuild; any-sync's storage stays. Session 2 boots.
func TestReview01_StrictEditSurvivesProjectionRebuild(t *testing.T) {
	dataDir := t.TempDir()
	provider := wmProvider(t, dataDir)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	var (
		spaceId, typeId, propId, collId string
		objs                            []string
	)
	const n = 16
	{
		sdk, err := Open(ctx, gbConfig(t, dataDir), provider)
		require.NoError(t, err)
		sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "GB"})
		require.NoError(t, err)
		spaceId = sp.Id()
		typeId, err = sp.Types().Create(ctx, space.TypeCreateParams{Name: "Task"})
		require.NoError(t, err)
		propId, err = sp.Types().AddProperty(ctx, typeId, space.PropertyDraft{Name: "Title", Kind: space.PropertyKindString})
		require.NoError(t, err)
		collId, err = sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "Inbox"})
		require.NoError(t, err)
		for i := 0; i < n; i++ {
			id, err := sp.Objects().Create(ctx, space.CreateObjectOpts{Type: typeId, InitialProperties: map[string]map[string]any{typeId: {propId: "t"}}})
			require.NoError(t, err)
			res, err := sp.Modify(ctx, space.ModifyBatch{ObjectId: id, Dataset: "objects", Records: []space.RecordModify{{Id: id, Ops: []space.Op{
				{Type: space.OpAddToSet, Path: "any.directCollections", Value: collId},
				{Type: space.OpSet, Path: "any.description", Value: "edited"},
			}}}})
			require.NoError(t, err)
			require.Empty(t, res.Rejections)
			objs = append(objs, id)
		}
		for _, id := range objs {
			row, err := sp.Objects().Get(ctx, id)
			require.NoError(t, err)
			require.Equal(t, "edited", row.GetString("any", "description"))
		}
		require.NoError(t, sdk.Close())
	}

	gbWipeProjection(t, dataDir)
	sp := gbBoot(t, ctx, dataDir, spaceId, provider)
	// Let the drain worker finish: every object holds its created value.
	var rows map[string]*anyenc.Value
	require.Eventually(t, func() bool {
		rows = map[string]*anyenc.Value{}
		for _, id := range objs {
			row, err := sp.Objects().Get(ctx, id)
			if err != nil || row.GetString(typeId, propId) != "t" {
				return false
			}
			rows[id] = row
		}
		return true
	}, 20*time.Second, 50*time.Millisecond, "creates drained")
	time.Sleep(500 * time.Millisecond)
	beforeType, lost := 0, 0
	for _, id := range objs {
		if id < typeId {
			beforeType++
		}
		row, err := sp.Objects().Get(ctx, id)
		require.NoError(t, err)
		if row.GetString("any", "description") != "edited" {
			lost++
			if lost <= 2 {
				t.Logf("lost edit: object %s (sorts before its type: %v): %s", id[len(id)-6:], id < typeId, row.Get("any"))
			}
		}
	}
	t.Logf("%d of %d objects sort before their type; %d lost the strict edit", beforeType, n, lost)
	require.Zero(t, lost, "edits of %d objects are gone after the rebuild", lost)
}
