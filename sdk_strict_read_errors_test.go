package anysyncsdk

import (
	"bytes"
	"context"
	"testing"
	"time"

	anyencv1 "github.com/anyproto/any-store/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/config"
	"github.com/anyproto/any-sync-sdk/internal/files/gc"
	"github.com/anyproto/any-sync-sdk/internal/files/status"
	filestore "github.com/anyproto/any-sync-sdk/internal/files/store"
	"github.com/anyproto/any-sync-sdk/space"
)

func TestSDK_StrictPayloadsRunFileJobAndFreeUpBlockedError(t *testing.T) {
	origGrace := gc.UnreferencedGrace
	gc.UnreferencedGrace = -time.Second
	t.Cleanup(func() { gc.UnreferencedGrace = origGrace })

	dataDir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	cfg := wmConfig(t, dataDir)
	off := false
	cfg.P2P = config.P2P{Enabled: &off}

	sdk, err := Open(ctx, cfg, wmProvider(t, dataDir))
	require.NoError(t, err)
	defer func() { _ = sdk.Close() }()

	// Create one healthy space and one space whose payloads tree root will be damaged.
	spHealthy, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "Healthy"})
	require.NoError(t, err)
	ownerHealthy, err := spHealthy.Objects().Create(ctx, space.CreateObjectOpts{Type: "wm-blocks-type"})
	require.NoError(t, err)

	spBroken, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "Broken"})
	require.NoError(t, err)
	ownerBroken, err := spBroken.Objects().Create(ctx, space.CreateObjectOpts{Type: "wm-blocks-type"})
	require.NoError(t, err)

	// Attach content-addressed files (> inline cutoff) to both spaces.
	healthyData := bytes.Repeat([]byte("h"), 300*1024)
	healthyFile, err := spHealthy.Files().Attach(ctx, ownerHealthy, bytes.NewReader(healthyData), space.AttachOpts{Name: "healthy.bin"})
	require.NoError(t, err)
	require.NoError(t, spHealthy.Files().Delete(ctx, healthyFile.FileId))

	brokenData := bytes.Repeat([]byte("b"), 300*1024)
	brokenFile, err := spBroken.Files().Attach(ctx, ownerBroken, bytes.NewReader(brokenData), space.AttachOpts{Name: "broken.bin"})
	require.NoError(t, err)

	// Fresh space InspectObjects must report zero unresolved trees and 1 materialized payloads tree.
	inspector, ok := spBroken.Payloads().(space.PayloadsInspector)
	require.True(t, ok)
	insp, err := inspector.InspectObjects(ctx)
	require.NoError(t, err)
	assert.Empty(t, insp.Unresolved)
	require.Len(t, insp.Materialized, 1)
	payloadsObjId := insp.Materialized[0].TreeId

	// Clear the KV file index entry for brokenFile so RunFileJob falls back to tree scanning,
	// and damage the payloads tree root so InspectTreeIdsByChangeType marks it unresolved.
	kvColl, err := sdk.db.OpenCollection(ctx, filestore.KVCollection)
	require.NoError(t, err)
	require.NoError(t, kvColl.DeleteId(ctx, filestore.FileIndexKey(spBroken.Id(), brokenFile.FileId)))

	handle, err := sdk.app.GetSpace(ctx, spBroken.Id())
	require.NoError(t, err)
	changesColl, err := handle.Inner().Storage().AnyStore().OpenCollection(ctx, "changes")
	require.NoError(t, err)
	rootDoc, err := changesColl.FindId(ctx, payloadsObjId)
	require.NoError(t, err)
	arena := &anyencv1.Arena{}
	corruptDoc, err := anyencv1.Parse(rootDoc.Value().MarshalTo(nil))
	require.NoError(t, err)
	corruptDoc.Set("r", arena.NewBinary([]byte("corrupt-root-bytes")))
	require.NoError(t, changesColl.UpsertOne(ctx, corruptDoc))

	// RunFileJob must return an error (retaining the pending upload job instead of dropping it).
	err = sdk.spaces.RunFileJob(ctx, status.Job{
		Kind:    status.KindDurable,
		SpaceId: spBroken.Id(),
		FileId:  brokenFile.FileId,
	})
	require.Error(t, err)

	// FreeUpFileCache must reclaim healthy space bytes, retain broken space bytes,
	// and surface *FileCacheBlockedError alongside the reclaimed byte count.
	beforeSize, err := sdk.FileCacheSize(ctx)
	require.NoError(t, err)
	require.Positive(t, beforeSize)

	freed, err := sdk.FreeUpFileCache(ctx, 1<<30)
	var blocked *FileCacheBlockedError
	require.ErrorAs(t, err, &blocked)
	assert.Equal(t, []string{spBroken.Id()}, blocked.SpaceIds)
	assert.Positive(t, freed, "healthy space CAR must be reclaimed")

	afterSize, err := sdk.FileCacheSize(ctx)
	require.NoError(t, err)
	assert.Positive(t, afterSize, "broken space CAR must be retained")
	assert.Equal(t, beforeSize-freed, afterSize)
}
