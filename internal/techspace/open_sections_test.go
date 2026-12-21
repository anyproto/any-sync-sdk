package techspace

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	anystorev1 "github.com/anyproto/any-store"
	"github.com/anyproto/any-sync/commonspace/spacepayloads"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Open builds the tech space's storage when the space has none, opens a
// stored space as it is, and builds the storage again over a file a
// killed first boot left without content, before the first session and
// after one.
func TestOpen_SeedsTheStorage(t *testing.T) {
	t.Run("missing", func(t *testing.T) {
		e := newOpenEnv(t)
		techId := e.techSpaceId(t)
		require.False(t, e.app.SpaceExists(techId))
		tsp := e.service(t)

		require.NoError(t, tsp.Open(e.ctx))
		assert.Equal(t, techId, tsp.SpaceId())
		assert.True(t, e.app.SpaceExists(techId))
		e.requireServes(t, tsp, "space-a")
	})

	t.Run("stored", func(t *testing.T) {
		dir := t.TempDir()
		first := newOpenEnvIn(t, dir)
		tsp := first.service(t)
		require.NoError(t, tsp.Open(first.ctx))
		first.requireServes(t, tsp, "space-a")
		heads := first.indexHeads(t, tsp)
		require.NoError(t, tsp.Close(first.ctx))
		first.close()

		second := newOpenEnvIn(t, dir)
		tsp = second.service(t)
		require.NoError(t, tsp.Open(second.ctx))
		assert.Equal(t, heads, second.indexHeads(t, tsp), "the stored index tree opens as it is")
		rec, ok, err := tsp.Lookup(second.ctx, "space-a")
		require.NoError(t, err)
		require.True(t, ok, "the row written in the first session")
		assert.Equal(t, "space-a", rec.Id)
	})

	t.Run("husk before the first session", func(t *testing.T) {
		dir := t.TempDir()
		e := newOpenEnvIn(t, dir)
		techId := e.techSpaceId(t)
		writeHusk(t, e.ctx, filepath.Join(dir, techId+".db"))
		require.True(t, e.app.SpaceExists(techId))
		tsp := e.service(t)

		require.NoError(t, tsp.Open(e.ctx))
		e.requireServes(t, tsp, "space-a")
	})

	t.Run("husk after a session", func(t *testing.T) {
		dir := t.TempDir()
		first := newOpenEnvIn(t, dir)
		tsp := first.service(t)
		require.NoError(t, tsp.Open(first.ctx))
		first.requireServes(t, tsp, "space-a")
		techId := tsp.SpaceId()
		require.NoError(t, tsp.Close(first.ctx))
		first.close()
		writeHusk(t, context.Background(), filepath.Join(dir, techId+".db"))

		second := newOpenEnvIn(t, dir)
		tsp = second.service(t)
		require.NoError(t, tsp.Open(second.ctx))
		second.requireServes(t, tsp, "space-b")
	})
}

// techSpaceId is the id of the tech space of the env's account.
func (e *openEnv) techSpaceId(t *testing.T) string {
	t.Helper()
	p, err := spacepayloads.StoragePayloadForSpaceDeriveV1(deriveCfg(e.app.AccountKeys().SignKey))
	require.NoError(t, err)
	return p.SpaceHeaderWithId.Id
}

// requireServes checks that tsp's tech space is loaded over its storage
// and writes and reads a row of spaceId.
func (e *openEnv) requireServes(t *testing.T, tsp *Service, spaceId string) {
	t.Helper()
	assert.True(t, e.loaded(tsp), "the tech space is loaded")
	assert.True(t, e.app.SpaceExists(tsp.SpaceId()), "the tech space is stored")
	_, err := tsp.Add(e.ctx, SpaceIndexRecord{Id: spaceId})
	require.NoError(t, err)
	rec, ok, err := tsp.Lookup(e.ctx, spaceId)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, spaceId, rec.Id)
}

// indexHeads reads the heads of the tech space's index tree.
func (e *openEnv) indexHeads(t *testing.T, tsp *Service) []string {
	t.Helper()
	h, err := e.app.GetSpace(e.ctx, tsp.SpaceId())
	require.NoError(t, err)
	entry, err := h.Inner().Storage().HeadStorage().GetEntry(e.ctx, tsp.IndexObjectId())
	require.NoError(t, err)
	return entry.Heads
}

// writeHusk replaces path with what a create killed before its commit
// leaves: an any-store file with content and no collection.
func writeHusk(t *testing.T, ctx context.Context, path string) {
	t.Helper()
	for _, suffix := range []string{"", "-wal", "-shm", ".lock"} {
		if err := os.Remove(path + suffix); !errors.Is(err, fs.ErrNotExist) {
			require.NoError(t, err)
		}
	}
	db, err := anystorev1.Open(ctx, path, nil)
	require.NoError(t, err)
	names, err := db.GetCollectionNames(ctx)
	require.NoError(t, err)
	require.Empty(t, names)
	require.NoError(t, db.Close())
	for _, suffix := range []string{"-wal", "-shm"} {
		if err := os.Remove(path + suffix); !errors.Is(err, fs.ErrNotExist) {
			require.NoError(t, err)
		}
	}
	fi, err := os.Stat(path)
	require.NoError(t, err)
	require.NotZero(t, fi.Size(), "a husk has content")
}
