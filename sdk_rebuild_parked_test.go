package anysyncsdk

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/space"
)

// Edits of an object outlive a rebuild of sdk.db from any-sync's storage, also
// when the object loads before its type and its create is parked.
func TestSDK_RebuildKeepsEditsBehindParkedCreate(t *testing.T) {
	for name, tc := range map[string]struct {
		record  space.RecordModify // of the edit; the ids are filled in
		op      func(typeId, propId string) space.Op
		current func(row *anyenc.Value, typeId, propId string) any
		want    any
	}{
		"strict modify": {
			op: func(string, string) space.Op {
				return space.Op{Type: space.OpSet, Path: "any.description", Value: "edited"}
			},
			current: func(row *anyenc.Value, _, _ string) any { return row.GetString("any", "description") },
			want:    "edited",
		},
		"upserted inc": {
			record: space.RecordModify{Upsert: true},
			op: func(typeId, propId string) space.Op {
				return space.Op{Type: space.OpInc, Path: typeId + "." + propId, Value: 5}
			},
			current: func(row *anyenc.Value, typeId, propId string) any { return row.GetInt(typeId, propId) },
			want:    15,
		},
	} {
		t.Run(name, func(t *testing.T) {
			dataDir := t.TempDir()
			provider := wmProvider(t, dataDir)
			cfg := wmConfig(t, dataDir)
			off := false
			cfg.P2P.Enabled = &off
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()

			sdk, err := Open(ctx, cfg, provider)
			require.NoError(t, err)
			sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "Rebuild"})
			require.NoError(t, err)
			typeId, err := sp.Types().Create(ctx, space.TypeCreateParams{Name: "Task"})
			require.NoError(t, err)
			propId, err := sp.Types().AddProperty(ctx, typeId, space.PropertyDraft{Name: "Points", Kind: space.PropertyKindNumber})
			require.NoError(t, err)
			// Objects load in id order: some of these sort before the type, some after.
			var objs []string
			for before, after := 0, 0; before < 3 || after < 3; {
				require.Less(t, len(objs), 64)
				id, err := sp.Objects().Create(ctx, space.CreateObjectOpts{Type: typeId,
					InitialProperties: map[string]map[string]any{typeId: {propId: 10}}})
				require.NoError(t, err)
				rec := tc.record
				rec.Id, rec.Ops = id, []space.Op{tc.op(typeId, propId)}
				res, err := sp.Modify(ctx, space.ModifyBatch{ObjectId: id, Dataset: "objects", Records: []space.RecordModify{rec}})
				require.NoError(t, err)
				require.Empty(t, res.Rejections)
				objs = append(objs, id)
				if id < typeId {
					before++
				} else {
					after++
				}
			}
			spaceId := sp.Id()
			require.NoError(t, sdk.Close())
			files, err := filepath.Glob(filepath.Join(dataDir, "sdk.db*"))
			require.NoError(t, err)
			require.NotEmpty(t, files)
			for _, f := range files {
				require.NoError(t, os.Remove(f))
			}

			sdk, err = Open(ctx, cfg, provider)
			require.NoError(t, err)
			defer func() { require.NoError(t, sdk.Close()) }()
			<-sdk.BootstrapDone()
			sp, err = sdk.Spaces().Get(ctx, spaceId)
			require.NoError(t, err)
			for _, id := range objs {
				require.Eventually(t, func() bool {
					row, err := sp.Objects().Get(ctx, id)
					return err == nil && tc.current(row, typeId, propId) == tc.want
				}, 20*time.Second, 20*time.Millisecond, "object %s, sorts before its type: %v", id, id < typeId)
			}
		})
	}
}
