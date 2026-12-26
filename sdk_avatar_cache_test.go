package anysyncsdk

import (
	"bytes"
	"context"
	"crypto/rand"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-sync/commonfile/fileservice"
	"github.com/ipfs/go-cid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/files/carfile"
	"github.com/anyproto/any-sync-sdk/internal/files/crypt"
	"github.com/anyproto/any-sync-sdk/internal/files/gc"
	filestore "github.com/anyproto/any-sync-sdk/internal/files/store"
	"github.com/anyproto/any-sync-sdk/internal/techspace"
	"github.com/anyproto/any-sync-sdk/space"
)

// buildAvatarObject returns the published object of an avatar, its root and key.
func buildAvatarObject(t *testing.T, ctx context.Context, spaceId string, plain []byte) (car []byte, root cid.Cid, key []byte) {
	t.Helper()
	dir := t.TempDir()
	db, err := anystore.Open(ctx, filepath.Join(dir, "meta.db"), nil)
	require.NoError(t, err)
	defer func() { _ = db.Close() }()
	st, err := filestore.New(ctx, filepath.Join(dir, "files"), db)
	require.NoError(t, err)
	key = make([]byte, 32)
	_, _ = rand.Read(key)
	b, err := st.NewBuild(ctx, spaceId)
	require.NoError(t, err)
	ct, err := crypt.NewEncryptReader(key, bytes.NewReader(plain))
	require.NoError(t, err)
	node, err := fileservice.NewFileHandler(b.Blockstore()).AddFile(ctx, ct)
	require.NoError(t, err)
	info, err := b.Finalize(ctx, node.Cid())
	require.NoError(t, err)
	h, err := st.Open(ctx, spaceId, info.Root)
	require.NoError(t, err)
	defer func() { _ = h.Close() }()
	car, err = io.ReadAll(io.NewSectionReader(h, 0, info.Size))
	require.NoError(t, err)
	return car, info.Root, key
}

// FreeUpFileCache drops a contact's cached avatar, and the next open downloads it again.
func TestSDK_FreeUpFileCacheDropsContactAvatar(t *testing.T) {
	const (
		contact      = "contact-1"
		contactSpace = "bafyreibls6gvs7tnqnbci2hvum3apmggkuqicuidkg2iwmivk47kqxride.1ufw88v1uozle"
	)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	icon := make([]byte, 80<<10)
	_, _ = rand.Read(icon)
	car, root, key := buildAvatarObject(t, ctx, contactSpace, icon)
	var requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/blob/"+contactSpace+"/"+root.String() {
			http.NotFound(w, r)
			return
		}
		requests.Add(1)
		http.ServeContent(w, r, "", time.Unix(0, 0), bytes.NewReader(car))
	}))
	defer srv.Close()

	dataDir := t.TempDir()
	cfg := offlineConfig(t, dataDir)
	cfg.Files.PublicReadBaseUrl = srv.URL
	sdk, err := Open(ctx, cfg, wmProvider(t, dataDir))
	require.NoError(t, err)
	defer func() { _ = sdk.Close() }()
	require.NoError(t, sdk.tsp.SetIdentityProfile(ctx, contact, techspace.IdentityProfile{
		Name: "Contact", IconCID: root.String(), IconSpaceId: contactSpace, IconKey: space.EncodeIconKey(key),
	}))
	readIcon := func() []byte {
		rd, err := sdk.Identities().OpenIcon(ctx, contact)
		require.NoError(t, err)
		defer func() { _ = rd.Close() }()
		got, err := io.ReadAll(rd)
		require.NoError(t, err)
		return got
	}

	require.Equal(t, icon, readIcon())
	size, err := sdk.FileCacheSize(ctx)
	require.NoError(t, err)
	require.Positive(t, size)

	freed, err := sdk.FreeUpFileCache(ctx, 1<<30)
	require.NoError(t, err)
	assert.Equal(t, size, freed)
	left, err := sdk.FileCacheSize(ctx)
	require.NoError(t, err)
	assert.Zero(t, left)

	before := requests.Load()
	assert.Equal(t, icon, readIcon())
	assert.Greater(t, requests.Load(), before, "the freed avatar downloads again")
	size, err = sdk.FileCacheSize(ctx)
	require.NoError(t, err)
	assert.Equal(t, freed, size)
}

// Only a space the account neither lists nor stores is foreign: an avatar cached
// under a listed space without a store is kept and reported.
func TestSDK_ListedSpaceIsNotForeign(t *testing.T) {
	const (
		listed  = "bafyreibls6gvs7tnqnbci2hvum3apmggkuqicuidkg2iwmivk47kqxride.1ufw88v1uozle"
		foreign = "bafyreibls6gvs7tnqnbci2hvum3apmggkuqicuidkg2iwmivk47kqxride.2ufw88v1uozle"
	)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	dataDir := t.TempDir()
	sdk, err := Open(ctx, offlineConfig(t, dataDir), wmProvider(t, dataDir))
	require.NoError(t, err)
	closed := false
	defer func() {
		if !closed {
			_ = sdk.Close()
		}
	}()
	_, err = sdk.tsp.Add(ctx, techspace.SpaceIndexRecord{
		Id: listed, Type: space.SpaceTypeAny, SpaceType: space.SpaceTypeAny, RemoteStatus: techspace.StatusActive,
	})
	require.NoError(t, err)

	car, _, _ := buildAvatarObject(t, ctx, listed, bytes.Repeat([]byte("a"), 80<<10))
	hdr, err := carfile.ParseHeader(car[:4096])
	require.NoError(t, err)
	st, ok := sdk.account.limitsKV.(*filestore.Store)
	require.True(t, ok)
	_, err = st.CreateSparse(ctx, listed, car[:hdr.IndexOffset], car[hdr.IndexOffset:], "identity/contact")
	require.NoError(t, err)
	size, err := sdk.FileCacheSize(ctx)
	require.NoError(t, err)
	require.Positive(t, size)

	_, err = sdk.spaces.SpaceFiles(ctx, foreign)
	require.ErrorIs(t, err, gc.ErrForeignSpace)
	freed, err := sdk.FreeUpFileCache(ctx, 1<<30)
	var blocked *FileCacheBlockedError
	require.ErrorAs(t, err, &blocked)
	assert.Equal(t, []string{listed}, blocked.SpaceIds)
	assert.Zero(t, freed)
	left, err := sdk.FileCacheSize(ctx)
	require.NoError(t, err)
	assert.Equal(t, size, left)

	// A lookup that fails says nothing about the space.
	closed = true
	require.NoError(t, sdk.Close())
	_, err = sdk.spaces.SpaceFiles(ctx, foreign)
	require.Error(t, err)
	assert.NotErrorIs(t, err, gc.ErrForeignSpace)
}
