//go:build unix

package auth

import (
	"context"
	"crypto/ed25519"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFileProvider_UpgradeDirectWriteProperties(t *testing.T) {
	ctx := context.Background()

	t.Run("upgrade_in_read_only_dir", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root ignores directory modes")
		}
		m, err := GenerateMnemonic()
		require.NoError(t, err)
		_, raw, err := DeriveAccount(m, DefaultAccountIndex)
		require.NoError(t, err)
		seed := raw[:ed25519.SeedSize]

		dir := t.TempDir()
		path := filepath.Join(dir, "wallet.key")
		p1, err := NewFileProvider(FileProviderConfig{Path: path, AccountSeed: seed})
		require.NoError(t, err)
		wantDev, err := p1.DeviceKey(ctx)
		require.NoError(t, err)

		require.NoError(t, os.Chmod(dir, 0o500))
		t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })

		p2, err := NewFileProvider(FileProviderConfig{Path: path, Mnemonic: m, Index: DefaultAccountIndex})
		require.NoError(t, err)
		assert.Equal(t, m, p2.Mnemonic())

		reloaded, err := NewFileProvider(FileProviderConfig{Path: path})
		require.NoError(t, err)
		assert.Equal(t, m, reloaded.Mnemonic())
		gotDev, err := reloaded.DeviceKey(ctx)
		require.NoError(t, err)
		assert.Equal(t, wantDev, gotDev)
	})

	t.Run("upgrade_through_symlink_preserves_link", func(t *testing.T) {
		m, err := GenerateMnemonic()
		require.NoError(t, err)
		_, raw, err := DeriveAccount(m, DefaultAccountIndex)
		require.NoError(t, err)
		seed := raw[:ed25519.SeedSize]

		dir := t.TempDir()
		target := filepath.Join(dir, "real", "wallet.key")
		link := filepath.Join(dir, "wallet.key")
		p1, err := NewFileProvider(FileProviderConfig{Path: target, AccountSeed: seed})
		require.NoError(t, err)
		wantDev, err := p1.DeviceKey(ctx)
		require.NoError(t, err)
		require.NoError(t, os.Symlink(target, link))

		_, err = NewFileProvider(FileProviderConfig{Path: link, Mnemonic: m, Index: DefaultAccountIndex})
		require.NoError(t, err)

		st, err := os.Lstat(link)
		require.NoError(t, err)
		assert.NotZero(t, st.Mode()&os.ModeSymlink, "direct write must preserve symlinks")

		pTarget, err := NewFileProvider(FileProviderConfig{Path: target})
		require.NoError(t, err)
		assert.Equal(t, m, pTarget.Mnemonic())
		gotDev, err := pTarget.DeviceKey(ctx)
		require.NoError(t, err)
		assert.Equal(t, wantDev, gotDev)
	})
}
