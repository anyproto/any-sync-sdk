package anysyncsdk

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/space"
)

// A space whose local storage cannot be opened answers Get with
// ErrSpaceNotAvailable; the storage error stays in the chain.
func TestSDK_GetUnreadableStorageIsNotAvailable(t *testing.T) {
	dataDir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	sdk, err := Open(ctx, offlineConfig(t, dataDir), wmProvider(t, dataDir))
	require.NoError(t, err)
	sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "Broken"})
	require.NoError(t, err)
	spaceId := sp.Id()
	require.NoError(t, sdk.Close())

	var dbPath string
	require.NoError(t, filepath.WalkDir(dataDir, func(p string, d fs.DirEntry, err error) error {
		if err == nil && d.Name() == spaceId+".db" {
			dbPath = p
		}
		return err
	}))
	require.NotEmpty(t, dbPath, "the space's storage file")
	for _, suffix := range []string{"-wal", "-shm"} {
		_ = os.Remove(dbPath + suffix)
	}
	garbage := make([]byte, 8192)
	for i := range garbage {
		garbage[i] = 0xA5
	}
	require.NoError(t, os.WriteFile(dbPath, garbage, 0o600))

	sdk, err = Open(ctx, offlineConfig(t, dataDir), wmProvider(t, dataDir))
	require.NoError(t, err)
	defer func() { _ = sdk.Close() }()

	_, err = sdk.Spaces().Get(ctx, spaceId)
	require.ErrorIs(t, err, space.ErrSpaceNotAvailable)
	assert.NotErrorIs(t, err, space.ErrSpaceUnknown)
}
