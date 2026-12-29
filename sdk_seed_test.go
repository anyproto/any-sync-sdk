package anysyncsdk

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/auth"
	"github.com/anyproto/any-sync-sdk/space"
)

func TestSDK_OpenWithSeedOnlyWallet(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	m, err := auth.GenerateMnemonic()
	require.NoError(t, err)
	wantId, rawKey, err := auth.DeriveAccount(m, auth.DefaultAccountIndex)
	require.NoError(t, err)

	dir1 := t.TempDir()
	cfg1 := wmConfig(t, dir1)
	cfg1.Network.NodeConfYAML = bytes.ReplaceAll(cfg1.Network.NodeConfYAML, []byte("127.0.0.1:"), []byte("127.0.0.1:1"))
	p2pOff := false
	cfg1.P2P.Enabled = &p2pOff
	p1, err := auth.NewFileProvider(auth.FileProviderConfig{
		Path:     filepath.Join(dir1, "wallet.key"),
		Mnemonic: m,
		Index:    auth.DefaultAccountIndex,
	})
	require.NoError(t, err)

	sdk1, err := Open(ctx, cfg1, p1)
	require.NoError(t, err)
	defer func() { _ = sdk1.Close() }()

	req := space.DeriveRequest{Seed: []byte("test/space/seed-wallet/v1")}
	derived1, err := sdk1.Spaces().Derive(ctx, req)
	require.NoError(t, err)

	dir2 := t.TempDir()
	cfg2 := wmConfig(t, dir2)
	cfg2.Network.NodeConfYAML = bytes.ReplaceAll(cfg2.Network.NodeConfYAML, []byte("127.0.0.1:"), []byte("127.0.0.1:1"))
	cfg2.P2P.Enabled = &p2pOff
	p2, err := auth.NewFileProvider(auth.FileProviderConfig{
		Path:        filepath.Join(dir2, "wallet.key"),
		AccountSeed: rawKey[:ed25519.SeedSize],
	})
	require.NoError(t, err)
	assert.Empty(t, p2.Mnemonic())

	sdk2, err := Open(ctx, cfg2, p2)
	require.NoError(t, err)
	defer func() { _ = sdk2.Close() }()

	assert.Equal(t, wantId, sdk2.Account().Id())
	assert.NotEqual(t, sdk1.PeerId(), sdk2.PeerId())

	derived2, err := sdk2.Spaces().Derive(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, derived1.Id(), derived2.Id())
	wmWrite(t, ctx, derived2, 1)
}
