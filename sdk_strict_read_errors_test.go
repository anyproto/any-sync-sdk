package anysyncsdk

import (
	"bytes"
	"context"
	"testing"
	"time"

	anyencv1 "github.com/anyproto/any-store/anyenc"
	"github.com/anyproto/any-sync/commonspace/headsync/headstorage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/config"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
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

func TestLocalPurgeTreesDoNotLeaveUnresolvedEntries(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// 1. Tech-space profile icon + Spaces().Create + Spaces().Delete (DropAccountValues)
	// must keep SpaceFiles, FreeUpFileCache, and Files().Get healthy before and after restart.
	dataDir := t.TempDir()
	sdk, err := Open(ctx, offlineConfig(t, dataDir), wmProvider(t, dataDir))
	require.NoError(t, err)

	icon := bytes.Repeat([]byte{0x89, 'P', 'N', 'G'}, 2048)
	// When offline, SetIcon attaches the tech-space file and writes the profile row
	// before failing the coordinator push. Verify the tech-space file is present.
	meta, _ := sdk.Account().SetIcon(ctx, bytes.NewReader(icon), space.IconOpts{Name: "avatar.png", Mime: "image/png"})
	require.NotEmpty(t, meta.IconCID)
	techId := sdk.TechSpaceId()
	require.NotEmpty(t, techId)
	techFiles, err := sdk.spaces.SpaceFiles(ctx, techId)
	require.NoError(t, err)
	require.NotEmpty(t, techFiles)

	sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "ToDelete"})
	require.NoError(t, err)
	createdId := sp.Id()

	// Refused Objects().Create and Types().Create run local DeleteTree cleanup
	// and must not wedge inspection, SpaceFiles, FreeUpFileCache, or Files().Get.
	_, err = sp.Objects().Create(ctx, space.CreateObjectOpts{
		Type:              "wm-blocks-type",
		InitialProperties: map[string]map[string]any{"nonexistent-type": {"bad": 1}},
	})
	require.Error(t, err)
	_, err = sp.Types().Create(ctx, space.TypeCreateParams{
		Name: "BadType",
		Meta: map[string]any{"a.b": "v"},
	})
	require.Error(t, err)
	inspector, ok := sp.Payloads().(space.PayloadsInspector)
	require.True(t, ok)
	insp, err := inspector.InspectObjects(ctx)
	require.NoError(t, err)
	assert.Empty(t, insp.Unresolved, "refused creates must not leave unresolved trees")
	_, err = sdk.spaces.SpaceFiles(ctx, sp.Id())
	require.NoError(t, err)
	_, err = sdk.FreeUpFileCache(ctx, 1<<20)
	require.NoError(t, err)
	_, err = sp.Files().Get(ctx, "unknown-file-id")
	require.ErrorIs(t, err, space.ErrNotFound)

	// Delete the user space (triggers tech-space DropAccountValues local tree purge).
	require.NoError(t, sdk.Spaces().Delete(ctx, createdId))

	_, err = sdk.spaces.SpaceFiles(ctx, techId)
	require.NoError(t, err, "SpaceFiles on tech space must succeed after deleting a space")
	_, err = sdk.FreeUpFileCache(ctx, 1<<20)
	require.NoError(t, err, "FreeUpFileCache must not report blocked spaces after space deletion")
	_, err = sdk.spaces.TechFileRow(ctx, "unknown-tech-file")
	require.ErrorIs(t, err, space.ErrNotFound, "unknown file lookup on tech space must return ErrNotFound")
	require.NoError(t, sdk.Close())

	// Reopen the same store: still healthy after restart.
	sdk2, err := Open(ctx, offlineConfig(t, dataDir), wmProvider(t, dataDir))
	require.NoError(t, err)
	defer func() { _ = sdk2.Close() }()

	_, err = sdk2.spaces.SpaceFiles(ctx, techId)
	require.NoError(t, err, "SpaceFiles on tech space must stay healthy after restart")
	_, err = sdk2.FreeUpFileCache(ctx, 1<<20)
	require.NoError(t, err)
	_, err = sdk2.spaces.TechFileRow(ctx, "unknown-tech-file")
	require.ErrorIs(t, err, space.ErrNotFound)

	// 2. Upgraded/pre-existing store already containing leftover headstorage entries
	// with DeletedStatusNotDeleted and missing treestorage:
	//   - purged materialized tree (_meta.del=true) -> resolved cleanly
	//   - aborted root-only create (no _meta, no <id>_payloads) -> resolved cleanly
	//   - live materialized object (_meta.del=false, missing treestorage) -> STILL Unresolved!
	sp2, err := sdk2.Spaces().Create(ctx, space.CreateRequest{Name: "UpgradedStore"})
	require.NoError(t, err)
	handle, err := sdk2.app.GetSpace(ctx, sp2.Id())
	require.NoError(t, err)
	hs := handle.Inner().Storage().HeadStorage()

	addOrphanHead := func(id string) {
		snap := id
		require.NoError(t, hs.UpdateEntry(ctx, headstorage.HeadsUpdate{
			Id:             id,
			Heads:          []string{id},
			CommonSnapshot: &snap,
		}))
	}
	addOrphanHead("legacy-aborted-create")
	addOrphanHead("legacy-purged-carrier")
	metaColl, err := sdk2.db.Collection(ctx, crdt.MetaCollectionName)
	require.NoError(t, err)
	require.NoError(t, crdt.PersistDeletionMark(ctx, metaColl, crdt.DeletionMark{
		ObjectId: "legacy-purged-carrier",
		SpaceId:  sp2.Id(),
		ApplySeq: 99,
	}))

	_, err = sdk2.spaces.SpaceFiles(ctx, sp2.Id())
	require.NoError(t, err, "legacy local-purge head entries must not block SpaceFiles")
	_, err = sdk2.FreeUpFileCache(ctx, 1<<20)
	require.NoError(t, err)
	_, err = sp2.Files().Get(ctx, "unknown-upgraded-file")
	require.ErrorIs(t, err, space.ErrNotFound)

	// A genuinely damaged live object (_meta present with del=false, missing treestorage)
	// must still be flagged as Unresolved and fail SpaceFiles closed.
	addOrphanHead("damaged-live-tree")
	require.NoError(t, crdt.WriteMetaRow(ctx, metaColl, crdt.MetaWrite{
		ObjectId:  "damaged-live-tree",
		SpaceId:   sp2.Id(),
		MaxAddSeq: 5,
	}))
	insp2, err := sp2.Payloads().(space.PayloadsInspector).InspectObjects(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{"damaged-live-tree"}, insp2.Unresolved)
	_, err = sdk2.spaces.SpaceFiles(ctx, sp2.Id())
	require.Error(t, err)
}
