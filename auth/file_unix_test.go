//go:build unix

package auth

import (
	"crypto/ed25519"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFileProvider_UpgradeFailedWritePreservesWallet(t *testing.T) {
	m, err := GenerateMnemonic()
	require.NoError(t, err)
	_, raw, err := DeriveAccount(m, DefaultAccountIndex)
	require.NoError(t, err)
	seed := raw[:ed25519.SeedSize]

	dir := t.TempDir()
	path := filepath.Join(dir, "wallet.key")
	_, err = NewFileProvider(FileProviderConfig{Path: path, AccountSeed: seed})
	require.NoError(t, err)
	before, err := os.ReadFile(path)
	require.NoError(t, err)

	signal.Ignore(syscall.SIGXFSZ)
	var old syscall.Rlimit
	require.NoError(t, syscall.Getrlimit(syscall.RLIMIT_FSIZE, &old))
	require.NoError(t, syscall.Setrlimit(syscall.RLIMIT_FSIZE, &syscall.Rlimit{Cur: 40, Max: old.Max}))
	_, upErr := NewFileProvider(FileProviderConfig{Path: path, Mnemonic: m, Index: DefaultAccountIndex})
	require.NoError(t, syscall.Setrlimit(syscall.RLIMIT_FSIZE, &old))
	signal.Reset(syscall.SIGXFSZ)
	require.Error(t, upErr)

	after, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, before, after)

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	assert.Len(t, entries, 1, "failed atomic write must not leave temp files")

	pPhrase, err := NewFileProvider(FileProviderConfig{Path: path, Mnemonic: m, Index: DefaultAccountIndex})
	require.NoError(t, err)
	assert.Equal(t, m, pPhrase.Mnemonic())

	pSeed, err := NewFileProvider(FileProviderConfig{Path: path, AccountSeed: seed})
	require.NoError(t, err)
	assert.Equal(t, m, pSeed.Mnemonic())
}
