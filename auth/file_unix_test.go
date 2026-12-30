//go:build unix

package auth

import (
	"context"
	"crypto/ed25519"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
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

	t.Run("upgrade_tightens_wider_file_mode_to_0600", func(t *testing.T) {
		m, err := GenerateMnemonic()
		require.NoError(t, err)
		_, raw, err := DeriveAccount(m, DefaultAccountIndex)
		require.NoError(t, err)
		seed := raw[:ed25519.SeedSize]

		path := filepath.Join(t.TempDir(), "wallet.key")
		_, err = NewFileProvider(FileProviderConfig{Path: path, AccountSeed: seed})
		require.NoError(t, err)
		require.NoError(t, os.Chmod(path, 0o644))

		_, err = NewFileProvider(FileProviderConfig{Path: path, Mnemonic: m, Index: DefaultAccountIndex})
		require.NoError(t, err)
		info, err := os.Stat(path)
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	})

	t.Run("torn_first_creation_cleans_partial_file_so_retry_succeeds", func(t *testing.T) {
		m, err := GenerateMnemonic()
		require.NoError(t, err)
		_, raw, err := DeriveAccount(m, DefaultAccountIndex)
		require.NoError(t, err)
		seed := raw[:ed25519.SeedSize]

		for name, cfg := range map[string]FileProviderConfig{
			"fresh":  {Index: DefaultAccountIndex},
			"phrase": {Mnemonic: m, Index: DefaultAccountIndex},
			"seed":   {AccountSeed: seed},
		} {
			t.Run(name, func(t *testing.T) {
				cfg.Path = filepath.Join(t.TempDir(), "wallet.key")
				var createErr error
				withFSizeLimit(t, 40, func() {
					_, createErr = NewFileProvider(cfg)
				})
				require.Error(t, createErr)
				_, statErr := os.Stat(cfg.Path)
				assert.True(t, os.IsNotExist(statErr), "failed first creation must not leave partial file")

				_, retryErr := NewFileProvider(cfg)
				require.NoError(t, retryErr)
			})
		}
	})

	t.Run("torn_upgrade_returns_error_and_leaves_parse_error_until_removed", func(t *testing.T) {
		m, err := GenerateMnemonic()
		require.NoError(t, err)
		_, raw, err := DeriveAccount(m, DefaultAccountIndex)
		require.NoError(t, err)
		seed := raw[:ed25519.SeedSize]

		path := filepath.Join(t.TempDir(), "wallet.key")
		_, err = NewFileProvider(FileProviderConfig{Path: path, AccountSeed: seed})
		require.NoError(t, err)

		var upErr error
		withFSizeLimit(t, 40, func() {
			_, upErr = NewFileProvider(FileProviderConfig{Path: path, Mnemonic: m, Index: DefaultAccountIndex})
		})
		require.Error(t, upErr)

		_, nextErr := NewFileProvider(FileProviderConfig{Path: path})
		require.Error(t, nextErr)
		assert.Contains(t, nextErr.Error(), "parse wallet:")
		assert.NotErrorIs(t, nextErr, ErrInvalidMnemonic)
		assert.NotErrorIs(t, nextErr, ErrWrongPasskey)
	})
}

func withFSizeLimit(t *testing.T, limit uint64, fn func()) {
	t.Helper()
	signal.Ignore(syscall.SIGXFSZ)
	defer signal.Reset(syscall.SIGXFSZ)
	var old syscall.Rlimit
	require.NoError(t, syscall.Getrlimit(syscall.RLIMIT_FSIZE, &old))
	require.NoError(t, syscall.Setrlimit(syscall.RLIMIT_FSIZE, &syscall.Rlimit{Cur: limit, Max: old.Max}))
	defer func() { require.NoError(t, syscall.Setrlimit(syscall.RLIMIT_FSIZE, &old)) }()
	fn()
}
