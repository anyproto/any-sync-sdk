package anysyncsdk

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-sync/commonspace/headsync/headstorage"
	"github.com/ipfs/go-cid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/files/carfile"
	"github.com/anyproto/any-sync-sdk/internal/files/gc"
	"github.com/anyproto/any-sync-sdk/internal/files/status"
	filestore "github.com/anyproto/any-sync-sdk/internal/files/store"
	"github.com/anyproto/any-sync-sdk/space"
)

func createSpaceWithFiles(t *testing.T, ctx context.Context, sdk *SDK, files int) (space.Space, []space.FileInfo) {
	t.Helper()
	sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "S"})
	require.NoError(t, err)
	var out []space.FileInfo
	for i := range files {
		owner, err := sp.Objects().Create(ctx, space.CreateObjectOpts{Type: "wm-blocks-type"})
		require.NoError(t, err)
		f, err := sp.Files().Attach(ctx, owner, bytes.NewReader(bytes.Repeat([]byte(fmt.Sprintf("%08d", i)), 1<<10)), space.AttachOpts{Name: "a"})
		require.NoError(t, err)
		out = append(out, f)
	}
	return sp, out
}

func fileIndexOf(ctx context.Context, sdk *SDK, spaceId, fileId string) (string, error) {
	kv, err := sdk.db.OpenCollection(ctx, filestore.KVCollection)
	if err != nil {
		return "", err
	}
	doc, err := kv.FindId(ctx, filestore.FileIndexKey(spaceId, fileId))
	if err != nil {
		return "", err
	}
	return string(doc.Value().GetStringBytes("v")), nil
}

func TestSDK_LostPayloadsTreeKeepsBytes(t *testing.T) {
	orig := gc.UnreferencedGrace
	gc.UnreferencedGrace = -time.Second
	t.Cleanup(func() { gc.UnreferencedGrace = orig })

	dataDir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	sdk, err := Open(ctx, offlineConfig(t, dataDir), wmProvider(t, dataDir))
	require.NoError(t, err)
	defer func() { _ = sdk.Close() }()

	sp, files := createSpaceWithFiles(t, ctx, sdk, 2)
	lost := files[0]
	treeId, err := fileIndexOf(ctx, sdk, sp.Id(), lost.FileId)
	require.NoError(t, err)

	h, err := sdk.app.GetSpace(ctx, sp.Id())
	require.NoError(t, err)
	for _, name := range []string{"heads", "changes"} {
		coll, err := h.Inner().Storage().AnyStore().OpenCollection(ctx, name)
		require.NoError(t, err)
		_ = coll.DeleteId(ctx, treeId)
	}
	kv, err := sdk.db.OpenCollection(ctx, filestore.KVCollection)
	require.NoError(t, err)
	require.NoError(t, kv.DeleteId(ctx, filestore.FileIndexKey(sp.Id(), lost.FileId)))
	require.NoError(t, sdk.spaces.Evict(ctx, sp.Id()))
	sp, err = sdk.Spaces().Get(ctx, sp.Id())
	require.NoError(t, err)

	require.Error(t, sdk.spaces.RunFileJob(ctx, status.Job{Kind: status.KindDurable, SpaceId: sp.Id(), FileId: lost.FileId}))
	require.NoError(t, sdk.SweepFileCache(ctx))
	require.NoError(t, sdk.SweepFileCache(ctx))
	_, err = sdk.FreeUpFileCache(ctx, 1<<30)
	var blocked *FileCacheBlockedError
	require.ErrorAs(t, err, &blocked)

	coll, err := sdk.db.OpenCollection(ctx, filestore.FilesCollection)
	require.NoError(t, err)
	doc, err := coll.FindId(ctx, sp.Id()+"/"+lost.RootCid)
	require.NoError(t, err)
	assert.Equal(t, filestore.StateComplete, string(doc.Value().GetStringBytes("st")))

	list, err := sp.Files().List(ctx, space.FileListOpts{})
	require.NoError(t, err)
	assert.Len(t, list, 1)
}

func TestSDK_FirstAttachDuringInspection(t *testing.T) {
	dataDir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	sdk, err := Open(ctx, offlineConfig(t, dataDir), wmProvider(t, dataDir))
	require.NoError(t, err)
	defer func() { _ = sdk.Close() }()

	sp, _ := createSpaceWithFiles(t, ctx, sdk, 1)
	workCtx, stopWork := context.WithCancel(ctx)
	done := make(chan struct{})
	defer func() {
		stopWork()
		<-done
	}()
	go func() {
		defer close(done)
		for i := range 300 {
			owner, err := sp.Objects().Create(workCtx, space.CreateObjectOpts{Type: "wm-blocks-type"})
			if workCtx.Err() != nil {
				return
			}
			if !assert.NoError(t, err) {
				return
			}
			_, err = sp.Files().Attach(workCtx, owner, bytes.NewReader([]byte(fmt.Sprintf("inline %d", i))), space.AttachOpts{Name: "a"})
			if workCtx.Err() != nil {
				return
			}
			if !assert.NoError(t, err) {
				return
			}
		}
	}()
	insp := sp.Payloads().(space.PayloadsInspector)
	for running := true; running; {
		select {
		case <-done:
			running = false
		default:
		}
		res, err := insp.InspectObjects(ctx)
		require.NoError(t, err)
		require.Empty(t, res.Unresolved)
	}
}

func TestSDK_DeleteDuringInspection(t *testing.T) {
	dataDir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	sdk, err := Open(ctx, offlineConfig(t, dataDir), wmProvider(t, dataDir))
	require.NoError(t, err)
	defer func() { _ = sdk.Close() }()

	sp, files := createSpaceWithFiles(t, ctx, sdk, 100)
	insp := sp.Payloads().(space.PayloadsInspector)
	workCtx, stopWork := context.WithCancel(ctx)
	done := make(chan struct{})
	defer func() {
		stopWork()
		<-done
	}()
	go func() {
		defer close(done)
		for _, f := range files[1:] {
			err := sp.Objects().Delete(workCtx, f.ObjectId)
			if workCtx.Err() != nil {
				return
			}
			if !assert.NoError(t, err) {
				return
			}
		}
	}()
	for running := true; running; {
		select {
		case <-done:
			running = false
		default:
		}
		res, err := insp.InspectObjects(ctx)
		require.NoError(t, err)
		require.Empty(t, res.Unresolved)
	}

	treeId, err := fileIndexOf(ctx, sdk, sp.Id(), files[0].FileId)
	require.NoError(t, err)
	h, err := sdk.app.GetSpace(ctx, sp.Id())
	require.NoError(t, err)
	queued := headstorage.DeletedStatusQueued
	require.NoError(t, h.Inner().Storage().HeadStorage().UpdateEntry(ctx, headstorage.HeadsUpdate{
		Id:            treeId,
		DeletedStatus: &queued,
	}))
	res, err := insp.InspectObjects(ctx)
	require.NoError(t, err)
	assert.Empty(t, res.Unresolved)
}

func TestSDK_MarkTreeDeletedMetaOnlyNotUnresolved(t *testing.T) {
	dataDir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	sdk, err := Open(ctx, offlineConfig(t, dataDir), wmProvider(t, dataDir))
	require.NoError(t, err)
	defer func() { _ = sdk.Close() }()

	sp, files := createSpaceWithFiles(t, ctx, sdk, 1)
	treeId, err := fileIndexOf(ctx, sdk, sp.Id(), files[0].FileId)
	require.NoError(t, err)

	h, err := sdk.app.GetSpace(ctx, sp.Id())
	require.NoError(t, err)
	for _, name := range []string{"heads", "changes"} {
		coll, err := h.Inner().Storage().AnyStore().OpenCollection(ctx, name)
		require.NoError(t, err)
		_ = coll.DeleteId(ctx, treeId)
	}
	metaColl, err := sdk.db.OpenCollection(ctx, crdt.MetaCollectionName)
	require.NoError(t, err)
	require.NoError(t, crdt.PersistDeletionMark(ctx, metaColl, crdt.DeletionMark{
		ObjectId: treeId,
		SpaceId:  sp.Id(),
		ApplySeq: 1,
	}))

	res, err := sp.Payloads().(space.PayloadsInspector).InspectObjects(ctx)
	require.NoError(t, err)
	assert.Empty(t, res.Unresolved)
}

func TestSDK_FreeUpWithMissingSpaceStore(t *testing.T) {
	dataDir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	sdk, err := Open(ctx, offlineConfig(t, dataDir), wmProvider(t, dataDir))
	require.NoError(t, err)

	sp, _ := createSpaceWithFiles(t, ctx, sdk, 1)
	derived, err := sdk.Spaces().Derive(ctx, space.DeriveRequest{Name: "D", Seed: []byte("derived-missing-store")})
	require.NoError(t, err)
	dOwner, err := derived.Objects().Create(ctx, space.CreateObjectOpts{Type: "wm-blocks-type"})
	require.NoError(t, err)
	_, err = derived.Files().Attach(ctx, dOwner, bytes.NewReader(bytes.Repeat([]byte("d"), 1<<13)), space.AttachOpts{Name: "d"})
	require.NoError(t, err)
	require.NoError(t, sdk.Close())

	for _, spaceId := range []string{sp.Id(), derived.Id()} {
		paths, err := filepath.Glob(filepath.Join(dataDir, "anysync", spaceId+".db*"))
		require.NoError(t, err)
		require.NotEmpty(t, paths)
		for _, p := range paths {
			require.NoError(t, os.Remove(p))
		}
	}

	sdk, err = Open(ctx, offlineConfig(t, dataDir), wmProvider(t, dataDir))
	require.NoError(t, err)
	defer func() { _ = sdk.Close() }()

	start := time.Now()
	_, err = sdk.FreeUpFileCache(ctx, 1<<30)
	var blocked *FileCacheBlockedError
	require.ErrorAs(t, err, &blocked)
	assert.ElementsMatch(t, []string{sp.Id(), derived.Id()}, blocked.SpaceIds)
	assert.Less(t, time.Since(start), 5*time.Second)

	// Missing derived space must not be re-seeded on disk by GC.
	assert.False(t, sdk.app.SpaceExists(derived.Id()))
	size, err := sdk.FileCacheSize(ctx)
	require.NoError(t, err)
	assert.Positive(t, size)
}

func TestSDK_DeletedSpaceFilesGoAtStart(t *testing.T) {
	dataDir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	sdk, err := Open(ctx, offlineConfig(t, dataDir), wmProvider(t, dataDir))
	require.NoError(t, err)

	gone, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "Gone"})
	require.NoError(t, err)
	goneRowOnly, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "GoneRowOnly"})
	require.NoError(t, err)
	live, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "Live"})
	require.NoError(t, err)
	require.NoError(t, sdk.Spaces().Delete(ctx, gone.Id()))
	require.NoError(t, sdk.Spaces().Delete(ctx, goneRowOnly.Id()))

	// A job queued for a deleted space is dropped when it runs.
	require.NoError(t, sdk.filesQueue.Enqueue(ctx, status.KindPin, gone.Id(), "late-file"))
	require.Eventually(t, func() bool {
		jobs, err := sdk.filesQueue.ListSpace(ctx, gone.Id())
		return err == nil && len(jobs) == 0
	}, 5*time.Second, 10*time.Millisecond)

	// Plant a row-only files_local orphan (no space dir on disk) for goneRowOnly.
	filesColl, err := sdk.db.OpenCollection(ctx, filestore.FilesCollection)
	require.NoError(t, err)
	var a anyenc.Arena
	doc := a.NewObject()
	doc.Set("id", a.NewString(goneRowOnly.Id()+"/bafybeigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi"))
	doc.Set("sp", a.NewString(goneRowOnly.Id()))
	doc.Set("root", a.NewString("bafybeigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi"))
	doc.Set("st", a.NewString(filestore.StateComplete))
	doc.Set("sz", a.NewNumberFloat64(4096))
	doc.Set("la", a.NewNumberInt(1))
	require.NoError(t, filesColl.UpsertOne(ctx, doc))

	var root string
	require.NoError(t, filepath.WalkDir(dataDir, func(p string, d os.DirEntry, err error) error {
		if err == nil && d.IsDir() && d.Name() == "files" {
			root = p
		}
		return nil
	}))
	require.NotEmpty(t, root)
	for _, id := range []string{gone.Id(), live.Id()} {
		require.NoError(t, os.MkdirAll(filepath.Join(root, id, "xx"), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(root, id, "xx", "late.car"), []byte("x"), 0o644))
	}
	require.NoError(t, sdk.Close())

	sdk, err = Open(ctx, offlineConfig(t, dataDir), wmProvider(t, dataDir))
	require.NoError(t, err)
	defer func() { _ = sdk.Close() }()
	require.NoDirExists(t, filepath.Join(root, gone.Id()))
	require.DirExists(t, filepath.Join(root, live.Id()))
	_, err = sdk.FreeUpFileCache(ctx, 1<<30)
	require.NoError(t, err, "row-only orphan for deleted space must be swept at startup")
}

func TestSDK_AdvertiseFnFailsClosedOnLookupError(t *testing.T) {
	dataDir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	sdk, err := Open(ctx, offlineConfig(t, dataDir), wmProvider(t, dataDir))
	require.NoError(t, err)

	sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "Adv"})
	require.NoError(t, err)
	assert.False(t, shouldAdvertiseSpace(sdk.tsp, sdk.tsp.SpaceId()))
	assert.True(t, shouldAdvertiseSpace(sdk.tsp, sp.Id()))
	assert.True(t, shouldAdvertiseSpace(sdk.tsp, "unknown-space.1"))

	// Once techspace closes, Lookup fails and advertising must fail closed.
	require.NoError(t, sdk.Close())
	assert.False(t, shouldAdvertiseSpace(sdk.tsp, sp.Id()))
}

func TestSDK_ConcurrentDeleteOffloadAndFileWork(t *testing.T) {
	dataDir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	sdk, err := Open(ctx, offlineConfig(t, dataDir), wmProvider(t, dataDir))
	require.NoError(t, err)
	defer func() { _ = sdk.Close() }()

	sp, files := createSpaceWithFiles(t, ctx, sdk, 1)
	f := files[0]
	rootCid, err := cid.Decode(f.RootCid)
	require.NoError(t, err)

	// Capture a valid CAR header + index before deletion to test CreateSparse
	// against both the deleted space and a foreign contact-avatar space.
	sdkFilesStore, ok := sdk.account.limitsKV.(*filestore.Store)
	require.True(t, ok)
	h, err := sdkFilesStore.Open(ctx, sp.Id(), rootCid)
	require.NoError(t, err)
	info, err := sdkFilesStore.Info(ctx, sp.Id(), rootCid)
	require.NoError(t, err)
	carBytes, err := io.ReadAll(io.NewSectionReader(h, 0, info.Size))
	require.NoError(t, err)
	require.NoError(t, h.Close())
	hdr, err := carfile.ParseHeader(carBytes[:4096])
	require.NoError(t, err)
	headRange, indexRange := carBytes[:4096], carBytes[hdr.IndexOffset:]

	// Open a takeoverReader before Delete so Close races offloadSpaceStorage.
	rd, err := sp.Files().Open(ctx, f.FileId, space.VariantOriginal)
	require.NoError(t, err)

	start := make(chan struct{})
	var wg sync.WaitGroup
	var delErr error
	wg.Add(4)
	go func() {
		defer wg.Done()
		<-start
		delErr = sdk.Spaces().Delete(ctx, sp.Id())
	}()
	go func() {
		defer wg.Done()
		<-start
		_ = rd.Close()
	}()
	go func() {
		defer wg.Done()
		<-start
		_ = sdk.spaces.RunFileJob(ctx, status.Job{Kind: status.KindDurable, SpaceId: sp.Id(), FileId: f.FileId})
	}()
	go func() {
		defer wg.Done()
		<-start
		_ = sdk.filesQueue.Enqueue(ctx, status.KindPin, sp.Id(), f.FileId)
	}()
	close(start)
	wg.Wait()
	require.NoError(t, delErr)

	// Post-delete: deleted space rejects CreateSparse, while a
	// foreign contact-avatar tech space (!ok in tsp.Lookup) is still allowed.
	const foreignAvatarSpace = "bafyreia756bc7zleehqtrlusiluqayvwobzhj5qzvuy4gbfkfzbezm6wsy.9"
	_, err = sdkFilesStore.CreateSparse(ctx, sp.Id(), headRange, indexRange, f.FileId)
	require.ErrorIs(t, err, filestore.ErrSpaceDeleted)
	_, err = sdkFilesStore.CreateSparse(ctx, foreignAvatarSpace, headRange, indexRange, "identity/contact-1")
	require.NoError(t, err)
}
