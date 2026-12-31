//go:build unix

package auth

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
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
		if os.Geteuid() == 0 {
			t.Skip("root ignores file modes")
		}
		m, err := GenerateMnemonic()
		require.NoError(t, err)
		_, raw, err := DeriveAccount(m, DefaultAccountIndex)
		require.NoError(t, err)
		seed := raw[:ed25519.SeedSize]

		for _, viaLink := range []bool{false, true} {
			for _, mode := range []os.FileMode{0o644, 0o640, 0o666} {
				dir := t.TempDir()
				target := filepath.Join(dir, "target.key")
				_, err = NewFileProvider(FileProviderConfig{Path: target, AccountSeed: seed})
				require.NoError(t, err)
				require.NoError(t, os.Chmod(target, mode))

				path := target
				if viaLink {
					path = filepath.Join(dir, "wallet.key")
					require.NoError(t, os.Symlink(target, path))
				}

				_, err = NewFileProvider(FileProviderConfig{Path: path, Mnemonic: m, Index: DefaultAccountIndex})
				require.NoError(t, err, "viaLink=%v mode=%o", viaLink, mode)
				info, err := os.Stat(target)
				require.NoError(t, err)
				assert.Equal(t, os.FileMode(0o600), info.Mode().Perm(), "viaLink=%v mode=%o", viaLink, mode)
				if viaLink {
					linfo, err := os.Lstat(path)
					require.NoError(t, err)
					assert.NotZero(t, linfo.Mode()&os.ModeSymlink)
				}
			}

			// Write-only (0200) cannot be read and must remain untouched.
			dir := t.TempDir()
			target := filepath.Join(dir, "wo.key")
			_, err = NewFileProvider(FileProviderConfig{Path: target, AccountSeed: seed})
			require.NoError(t, err)
			before, err := os.ReadFile(target)
			require.NoError(t, err)
			require.NoError(t, os.Chmod(target, 0o200))
			t.Cleanup(func() { _ = os.Chmod(target, 0o600) })

			path := target
			if viaLink {
				path = filepath.Join(dir, "wallet.key")
				require.NoError(t, os.Symlink(target, path))
			}
			_, err = NewFileProvider(FileProviderConfig{Path: path, Mnemonic: m, Index: DefaultAccountIndex})
			require.Error(t, err)
			require.NoError(t, os.Chmod(target, 0o600))
			after, err := os.ReadFile(target)
			require.NoError(t, err)
			assert.Equal(t, before, after)
		}
	})

	t.Run("unmounted_volume_and_dangling_symlinks_never_removed", func(t *testing.T) {
		dir := t.TempDir()
		vol := filepath.Join(dir, "volume")
		link := filepath.Join(dir, "wallet.key")
		require.NoError(t, os.MkdirAll(vol, 0o700))
		p, err := NewFileProvider(FileProviderConfig{Path: filepath.Join(vol, "wallet.key"), Index: DefaultAccountIndex})
		require.NoError(t, err)
		require.NoError(t, os.Symlink(filepath.Join(vol, "wallet.key"), link))
		want := p.Mnemonic()

		require.NoError(t, os.Rename(vol, vol+".away"))
		_, err = NewFileProvider(FileProviderConfig{Path: link, Index: DefaultAccountIndex})
		require.ErrorIs(t, err, os.ErrExist)
		_, err = NewFileProvider(FileProviderConfig{Path: link, Index: DefaultAccountIndex})
		require.ErrorIs(t, err, os.ErrExist)
		li, err := os.Lstat(link)
		require.NoError(t, err)
		assert.NotZero(t, li.Mode()&os.ModeSymlink)

		require.NoError(t, os.Rename(vol+".away", vol))
		pBack, err := NewFileProvider(FileProviderConfig{Path: link, Index: DefaultAccountIndex})
		require.NoError(t, err)
		assert.Equal(t, want, pBack.Mnemonic())

		// Dangling symlink into an existing dir fails without creating the target or removing the link.
		d2 := t.TempDir()
		target := filepath.Join(d2, "missing.key")
		dlink := filepath.Join(d2, "dangling.key")
		require.NoError(t, os.Symlink(target, dlink))
		_, err = NewFileProvider(FileProviderConfig{Path: dlink, Index: DefaultAccountIndex})
		require.ErrorIs(t, err, os.ErrExist)
		_, statTarget := os.Lstat(target)
		assert.ErrorIs(t, statTarget, os.ErrNotExist)
		li2, err := os.Lstat(dlink)
		require.NoError(t, err)
		assert.NotZero(t, li2.Mode()&os.ModeSymlink)
	})

	t.Run("first_creation_enforces_0600_under_umask", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root ignores file modes")
		}
		m, err := GenerateMnemonic()
		require.NoError(t, err)
		_, raw, err := DeriveAccount(m, DefaultAccountIndex)
		require.NoError(t, err)
		seed := raw[:ed25519.SeedSize]

		origChmod := chmodWalletFile
		origWrite := writeWalletFile
		t.Cleanup(func() {
			chmodWalletFile = origChmod
			writeWalletFile = origWrite
		})

		for _, chmodRefused := range []bool{false, true} {
			for _, um := range []int{0o000, 0o022, 0o077, 0o777} {
				path := filepath.Join(t.TempDir(), "wallet.key")
				var atWrite os.FileMode
				writeWalletFile = func(f *os.File, b []byte) (int, error) {
					st, statErr := f.Stat()
					require.NoError(t, statErr)
					atWrite = st.Mode().Perm()
					return f.Write(b)
				}
				if chmodRefused {
					chmodWalletFile = func(f *os.File, _ os.FileMode) error {
						return &os.PathError{Op: "chmod", Path: f.Name(), Err: syscall.EPERM}
					}
				} else {
					chmodWalletFile = origChmod
				}

				old := syscall.Umask(um)
				_, createErr := NewFileProvider(FileProviderConfig{Path: path, AccountSeed: seed})
				syscall.Umask(old)
				writeWalletFile = origWrite
				chmodWalletFile = origChmod

				require.NoError(t, createErr, "chmodRefused=%v umask=%04o", chmodRefused, um)
				info, err := os.Stat(path)
				require.NoError(t, err)
				assert.Zero(t, atWrite&^0o600, "chmodRefused=%v umask=%04o atWrite=%04o", chmodRefused, um, atWrite)
				assert.Zero(t, info.Mode().Perm()&^0o600, "chmodRefused=%v umask=%04o mode=%04o", chmodRefused, um, info.Mode().Perm())
				if !chmodRefused {
					assert.Equal(t, os.FileMode(0o600), info.Mode().Perm(), "umask=%04o", um)
				}
				if info.Mode().Perm()&0o400 == 0 {
					require.NoError(t, os.Chmod(path, 0o600))
				}
				_, openErr := NewFileProvider(FileProviderConfig{Path: path, AccountSeed: seed})
				require.NoError(t, openErr, "chmodRefused=%v umask=%04o", chmodRefused, um)
			}
		}
	})

	t.Run("upgrade_chmod_refused_and_mode_tightened_before_write", func(t *testing.T) {
		m, err := GenerateMnemonic()
		require.NoError(t, err)
		_, raw, err := DeriveAccount(m, DefaultAccountIndex)
		require.NoError(t, err)
		seed := raw[:ed25519.SeedSize]

		path := filepath.Join(t.TempDir(), "wallet.key")
		_, err = NewFileProvider(FileProviderConfig{Path: path, AccountSeed: seed})
		require.NoError(t, err)
		require.NoError(t, os.Chmod(path, 0o644))
		link := filepath.Join(t.TempDir(), "wallet.link")
		require.NoError(t, os.Symlink(path, link))
		before, err := os.ReadFile(path)
		require.NoError(t, err)

		origChmod := chmodWalletFile
		chmodWalletFile = func(f *os.File, _ os.FileMode) error {
			return &os.PathError{Op: "chmod", Path: f.Name(), Err: syscall.EPERM}
		}
		for _, target := range []string{path, link} {
			_, upErr := NewFileProvider(FileProviderConfig{Path: target, Mnemonic: m, Index: DefaultAccountIndex})
			require.ErrorIs(t, upErr, syscall.EPERM)
			after, readErr := os.ReadFile(path)
			require.NoError(t, readErr)
			assert.Equal(t, before, after)
		}
		chmodWalletFile = origChmod

		upgraded, err := NewFileProvider(FileProviderConfig{Path: link, Mnemonic: m, Index: DefaultAccountIndex})
		require.NoError(t, err)
		assert.Equal(t, m, upgraded.Mnemonic())

		for _, mode := range []os.FileMode{0o600, 0o644, 0o640, 0o666, 0o777} {
			wPath := filepath.Join(t.TempDir(), "wallet.key")
			_, err = NewFileProvider(FileProviderConfig{Path: wPath, AccountSeed: seed})
			require.NoError(t, err)
			wBefore, err := os.ReadFile(wPath)
			require.NoError(t, err)
			require.NoError(t, os.Chmod(wPath, mode))

			origWrite := writeWalletFile
			writeWalletFile = func(f *os.File, b []byte) (int, error) {
				info, statErr := f.Stat()
				require.NoError(t, statErr)
				assert.Equal(t, os.FileMode(0o600), info.Mode().Perm(), "mode=%04o", mode)
				assert.Equal(t, int64(len(wBefore)), info.Size(), "mode=%04o", mode)
				assert.Contains(t, string(b), m)
				return f.Write(b)
			}
			_, err = NewFileProvider(FileProviderConfig{Path: wPath, Mnemonic: m, Index: DefaultAccountIndex})
			writeWalletFile = origWrite
			require.NoError(t, err, "mode=%04o", mode)
		}
	})

	t.Run("failed_creation_removal_error_is_joined", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root ignores directory modes")
		}
		dir := t.TempDir()
		path := filepath.Join(dir, "wallet.key")
		writeErr := errors.New("disk write failed")
		origWrite := writeWalletFile
		writeWalletFile = func(f *os.File, b []byte) (int, error) {
			_ = os.Chmod(dir, 0o500)
			return 0, writeErr
		}
		t.Cleanup(func() {
			writeWalletFile = origWrite
			_ = os.Chmod(dir, 0o700)
		})

		_, err := NewFileProvider(FileProviderConfig{Path: path, Index: DefaultAccountIndex})
		require.ErrorIs(t, err, writeErr)
		assert.ErrorIs(t, err, os.ErrPermission)
	})

	t.Run("failed_creation_close_error_removes_file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "wallet.key")
		origWrite := writeWalletFile
		writeWalletFile = func(f *os.File, b []byte) (int, error) {
			n, err := f.Write(b)
			_ = f.Close()
			return n, err
		}
		t.Cleanup(func() { writeWalletFile = origWrite })

		_, err := NewFileProvider(FileProviderConfig{Path: path, Index: DefaultAccountIndex})
		require.ErrorIs(t, err, os.ErrClosed)
		_, statErr := os.Lstat(path)
		assert.ErrorIs(t, statErr, os.ErrNotExist)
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

	t.Run("failed_upgrade_under_rlimit_restores_seed_wallet_in_place", func(t *testing.T) {
		m, err := GenerateMnemonic()
		require.NoError(t, err)
		_, raw, err := DeriveAccount(m, DefaultAccountIndex)
		require.NoError(t, err)
		seed := raw[:ed25519.SeedSize]

		forms := map[string]func([]byte) []byte{
			"sdk": func(b []byte) []byte { return b },
			"compact": func(b []byte) []byte {
				var out bytes.Buffer
				require.NoError(t, json.Compact(&out, b))
				return out.Bytes()
			},
			"crlf": func(b []byte) []byte { return bytes.ReplaceAll(b, []byte("\n"), []byte("\r\n")) },
		}

		for form, format := range forms {
			for _, pass := range []string{"", "pk"} {
				if pass != "" && form != "sdk" {
					continue
				}
				for _, link := range []string{"direct", "symlink", "hardlink"} {
					if pass != "" && link != "direct" {
						continue
					}
					t.Run(fmt.Sprintf("%s/pass=%v/%s", form, pass != "", link), func(t *testing.T) {
						dir := t.TempDir()
						path := filepath.Join(dir, "wallet.key")
						p0, err := NewFileProvider(FileProviderConfig{Path: path, Passkey: pass, AccountSeed: seed})
						require.NoError(t, err)
						dev0, err := p0.DeviceKey(ctx)
						require.NoError(t, err)
						orig, err := os.ReadFile(path)
						require.NoError(t, err)
						orig = format(orig)
						require.NoError(t, os.WriteFile(path, orig, 0o600))

						other := filepath.Join(t.TempDir(), "real.key")
						switch link {
						case "symlink":
							require.NoError(t, os.Rename(path, other))
							require.NoError(t, os.Symlink(other, path))
						case "hardlink":
							require.NoError(t, os.Link(path, other))
						}

						cutoffs := []uint64{0, 1, 40, 100, 200}
						if len(orig) > 1 {
							cutoffs = append(cutoffs, uint64(len(orig)-1), uint64(len(orig)), uint64(len(orig)+15))
						}
						for _, limit := range cutoffs {
							var upErr error
							withFSizeLimit(t, limit, func() {
								_, upErr = NewFileProvider(FileProviderConfig{
									Path:     path,
									Passkey:  pass,
									Mnemonic: m,
									Index:    DefaultAccountIndex,
								})
							})
							require.Error(t, upErr, "limit=%d", limit)
							after, readErr := os.ReadFile(path)
							require.NoError(t, readErr, "limit=%d", limit)
							assert.Equal(t, orig, after, "failed upgrade at limit=%d must restore prior wallet bytes", limit)
							reloaded, openErr := NewFileProvider(FileProviderConfig{Path: path, Passkey: pass})
							require.NoError(t, openErr, "limit=%d", limit)
							devAfter, devErr := reloaded.DeviceKey(ctx)
							require.NoError(t, devErr)
							assert.Equal(t, dev0, devAfter, "limit=%d", limit)
						}

						// Once the limit is lifted, upgrading succeeds with the original device key.
						upgraded, err := NewFileProvider(FileProviderConfig{
							Path:     path,
							Passkey:  pass,
							Mnemonic: m,
							Index:    DefaultAccountIndex,
						})
						require.NoError(t, err)
						assert.Equal(t, m, upgraded.Mnemonic())
						devUp, err := upgraded.DeviceKey(ctx)
						require.NoError(t, err)
						assert.Equal(t, dev0, devUp)
						if link == "symlink" {
							li, lerr := os.Lstat(path)
							require.NoError(t, lerr)
							assert.NotZero(t, li.Mode()&os.ModeSymlink)
						}
					})
				}
			}
		}
	})
}

// withFSizeLimit runs fn with wallet writes under RLIMIT_FSIZE; scoping the
// process-wide limit to writeWalletFile avoids tripping go test's testlog file.
func withFSizeLimit(t *testing.T, limit uint64, fn func()) {
	t.Helper()
	signal.Ignore(syscall.SIGXFSZ)
	defer signal.Reset(syscall.SIGXFSZ)
	var old syscall.Rlimit
	require.NoError(t, syscall.Getrlimit(syscall.RLIMIT_FSIZE, &old))
	orig := writeWalletFile
	defer func() { writeWalletFile = orig }()
	writeWalletFile = func(f *os.File, b []byte) (int, error) {
		require.NoError(t, syscall.Setrlimit(syscall.RLIMIT_FSIZE, &syscall.Rlimit{Cur: limit, Max: old.Max}))
		defer func() { require.NoError(t, syscall.Setrlimit(syscall.RLIMIT_FSIZE, &old)) }()
		return orig(f, b)
	}
	fn()
}
