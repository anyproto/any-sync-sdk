package auth

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/pbkdf2"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync/util/crypto"
)

func TestFileProvider_PlainRoundtrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wallet.key")

	p1, err := NewFileProvider(FileProviderConfig{Path: path})
	if err != nil {
		t.Fatalf("first open: %v", err)
	}
	if !p1.Created() {
		t.Fatal("first open should have Created() = true")
	}
	mnemonic := p1.Mnemonic()
	acct1, err := p1.AccountKey(context.Background())
	if err != nil {
		t.Fatalf("account key: %v", err)
	}
	dev1, err := p1.DeviceKey(context.Background())
	if err != nil {
		t.Fatalf("device key: %v", err)
	}

	p2, err := NewFileProvider(FileProviderConfig{Path: path})
	if err != nil {
		t.Fatalf("second open: %v", err)
	}
	if p2.Created() {
		t.Fatal("second open should have Created() = false")
	}
	if p2.Mnemonic() != mnemonic {
		t.Fatal("mnemonic changed across loads")
	}
	acct2, _ := p2.AccountKey(context.Background())
	dev2, _ := p2.DeviceKey(context.Background())
	if string(acct1) != string(acct2) {
		t.Fatal("account key not stable across loads")
	}
	if string(dev1) != string(dev2) {
		t.Fatal("device key not stable across loads")
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("wallet file should be 0600, got %o", info.Mode().Perm())
	}
}

func TestFileProvider_EncryptedRoundtrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wallet.key")
	const passkey = "hunter2"

	p1, err := NewFileProvider(FileProviderConfig{Path: path, Passkey: passkey})
	if err != nil {
		t.Fatalf("first open: %v", err)
	}
	mnemonic := p1.Mnemonic()

	// Reopen with correct passkey.
	p2, err := NewFileProvider(FileProviderConfig{Path: path, Passkey: passkey})
	if err != nil {
		t.Fatalf("second open: %v", err)
	}
	if p2.Mnemonic() != mnemonic {
		t.Fatal("mnemonic changed")
	}

	// Wrong passkey fails cleanly.
	if _, err := NewFileProvider(FileProviderConfig{Path: path, Passkey: "wrong"}); err == nil {
		t.Fatal("expected error with wrong passkey")
	}

	// No passkey on an encrypted file fails cleanly.
	if _, err := NewFileProvider(FileProviderConfig{Path: path}); err == nil {
		t.Fatal("expected error with no passkey")
	}
}

func TestFileProvider_SeedFromMnemonic(t *testing.T) {
	dir := t.TempDir()

	// Reference wallet: freshly generated.
	ref, err := NewFileProvider(FileProviderConfig{Path: filepath.Join(dir, "ref.key")})
	if err != nil {
		t.Fatalf("generate reference: %v", err)
	}
	refAcct, _ := ref.AccountKey(context.Background())
	refDev, _ := ref.DeviceKey(context.Background())

	// Restore from the same mnemonic into a new wallet file.
	path := filepath.Join(dir, "restored.key")
	p, err := NewFileProvider(FileProviderConfig{Path: path, Mnemonic: ref.Mnemonic()})
	if err != nil {
		t.Fatalf("seed from mnemonic: %v", err)
	}
	if !p.Created() {
		t.Fatal("seeded open should have Created() = true")
	}
	if p.Mnemonic() != ref.Mnemonic() {
		t.Fatal("seeded wallet stored a different mnemonic")
	}
	acct, _ := p.AccountKey(context.Background())
	dev, _ := p.DeviceKey(context.Background())
	if string(acct) != string(refAcct) {
		t.Fatal("same mnemonic must derive the same account key")
	}
	if string(dev) == string(refDev) {
		t.Fatal("seeded wallet must generate a fresh device key")
	}

	// Reopen with the same mnemonic: fine, not created.
	p2, err := NewFileProvider(FileProviderConfig{Path: path, Mnemonic: ref.Mnemonic()})
	if err != nil {
		t.Fatalf("reopen with matching mnemonic: %v", err)
	}
	if p2.Created() {
		t.Fatal("reopen should have Created() = false")
	}

	// Reopen with a different mnemonic: mismatch.
	other, err := GenerateMnemonic()
	if err != nil {
		t.Fatalf("generate other mnemonic: %v", err)
	}
	if _, err := NewFileProvider(FileProviderConfig{Path: path, Mnemonic: other}); !errors.Is(err, ErrMnemonicMismatch) {
		t.Fatalf("expected ErrMnemonicMismatch, got %v", err)
	}

	// Invalid phrase rejected before touching disk.
	badPath := filepath.Join(dir, "bad.key")
	if _, err := NewFileProvider(FileProviderConfig{Path: badPath, Mnemonic: "not a valid phrase"}); !errors.Is(err, ErrInvalidMnemonic) {
		t.Fatalf("expected ErrInvalidMnemonic, got %v", err)
	}
	if _, err := os.Stat(badPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("invalid mnemonic must not create a wallet file")
	}
}

func TestAccountId(t *testing.T) {
	dir := t.TempDir()
	p, err := NewFileProvider(FileProviderConfig{Path: filepath.Join(dir, "wallet.key")})
	if err != nil {
		t.Fatalf("generate: %v", err)
	}

	id, err := AccountId(p.Mnemonic(), 0)
	if err != nil {
		t.Fatalf("AccountId: %v", err)
	}
	id2, err := AccountId(p.Mnemonic(), 0)
	if err != nil {
		t.Fatalf("AccountId again: %v", err)
	}
	if id == "" || id != id2 {
		t.Fatalf("AccountId not deterministic: %q vs %q", id, id2)
	}

	// Agrees with the provider-derived identity.
	raw, err := p.AccountKey(context.Background())
	if err != nil {
		t.Fatalf("account key: %v", err)
	}
	priv, err := crypto.UnmarshalEd25519PrivateKey(raw)
	if err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if want := priv.GetPublic().Account(); id != want {
		t.Fatalf("AccountId = %q, provider-derived = %q", id, want)
	}

	// Different index, different identity.
	id1, err := AccountId(p.Mnemonic(), 1)
	if err != nil {
		t.Fatalf("AccountId index 1: %v", err)
	}
	if id1 == id {
		t.Fatal("index 1 should derive a different identity")
	}

	if _, err := AccountId("not a valid phrase", 0); !errors.Is(err, ErrInvalidMnemonic) {
		t.Fatalf("expected ErrInvalidMnemonic, got %v", err)
	}
}

// A legacy wallet file — index-0, written before the `index` key
// existed (omitempty drops it) — must decode to index 0 and stay on
// the index-0 account. Also pins the restore-with-wrong-index error.
func TestFileProvider_LegacyWalletWithoutIndexKey(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wallet.key")
	ref, err := NewFileProvider(FileProviderConfig{Path: filepath.Join(dir, "ref.key")})
	if err != nil {
		t.Fatalf("generate reference: %v", err)
	}
	// Hand-write the legacy shape: payload without an `index` key.
	legacy := fmt.Sprintf(`{"version":1,"payload":{"mnemonic":%q,"deviceKey":%q}}`,
		ref.Mnemonic(), base64.StdEncoding.EncodeToString(ref.w.DeviceKey))
	if err := os.WriteFile(path, []byte(legacy), 0o600); err != nil {
		t.Fatal(err)
	}

	p, err := NewFileProvider(FileProviderConfig{Path: path})
	if err != nil {
		t.Fatalf("load legacy wallet: %v", err)
	}
	if got := p.AccountIndex(); got != 0 {
		t.Fatalf("legacy wallet AccountIndex = %d, want 0", got)
	}

	// Restoring over it with the same phrase at the new default index
	// must refuse rather than silently serve the index-0 account.
	if _, err := NewFileProvider(FileProviderConfig{Path: path, Mnemonic: ref.Mnemonic(), Index: DefaultAccountIndex}); !errors.Is(err, ErrMnemonicMismatch) {
		t.Fatalf("expected ErrMnemonicMismatch on index mismatch, got %v", err)
	}
	// Matching index (explicit 0) loads fine.
	if _, err := NewFileProvider(FileProviderConfig{Path: path, Mnemonic: ref.Mnemonic(), Index: 0}); err != nil {
		t.Fatalf("matching index restore: %v", err)
	}
}

// Fresh generation honors cfg.Index: the wallet pins it, reload derives
// the same non-zero-index account, and AccountIndex reports it.
func TestFileProvider_FreshGenerationHonorsIndex(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wallet.key")
	p, err := NewFileProvider(FileProviderConfig{Path: path, Index: DefaultAccountIndex})
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	if got := p.AccountIndex(); got != DefaultAccountIndex {
		t.Fatalf("AccountIndex = %d, want %d", got, DefaultAccountIndex)
	}

	wantId, err := AccountId(p.Mnemonic(), DefaultAccountIndex)
	if err != nil {
		t.Fatalf("AccountId: %v", err)
	}
	id0, err := AccountId(p.Mnemonic(), 0)
	if err != nil {
		t.Fatalf("AccountId index 0: %v", err)
	}
	if wantId == id0 {
		t.Fatal("index 1 must derive a different identity than index 0")
	}

	providerId := func(p *FileProvider) string {
		raw, err := p.AccountKey(context.Background())
		if err != nil {
			t.Fatalf("account key: %v", err)
		}
		priv, err := crypto.UnmarshalEd25519PrivateKey(raw)
		if err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		return priv.GetPublic().Account()
	}
	if got := providerId(p); got != wantId {
		t.Fatalf("fresh wallet derives %q, want index-%d account %q", got, DefaultAccountIndex, wantId)
	}

	// Reload: the stored index wins; cfg.Index is ignored on existing files.
	p2, err := NewFileProvider(FileProviderConfig{Path: path})
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	if got := p2.AccountIndex(); got != DefaultAccountIndex {
		t.Fatalf("reloaded AccountIndex = %d, want %d", got, DefaultAccountIndex)
	}
	if got := providerId(p2); got != wantId {
		t.Fatalf("reloaded wallet derives %q, want %q", got, wantId)
	}
}

func TestFileProvider_RejectsPasskeyOnPlainFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wallet.key")

	if _, err := NewFileProvider(FileProviderConfig{Path: path}); err != nil {
		t.Fatalf("generate plain: %v", err)
	}
	if _, err := NewFileProvider(FileProviderConfig{Path: path, Passkey: "x"}); err == nil {
		t.Fatal("expected error when providing passkey for plain wallet")
	}
}

func TestFileProvider_AccountSeedMatrix(t *testing.T) {
	for _, passkey := range []string{"", "hunter2"} {
		name := "plain"
		if passkey != "" {
			name = "encrypted"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()

			m1, err := GenerateMnemonic()
			require.NoError(t, err)
			_, key1, err := DeriveAccount(m1, DefaultAccountIndex)
			require.NoError(t, err)
			seed1 := key1[:ed25519.SeedSize]

			m2, err := GenerateMnemonic()
			require.NoError(t, err)
			_, key2, err := DeriveAccount(m2, DefaultAccountIndex)
			require.NoError(t, err)
			seed2 := key2[:ed25519.SeedSize]

			// Create seed-only wallet.
			seedPath := filepath.Join(dir, "seed.key")
			p, err := NewFileProvider(FileProviderConfig{Path: seedPath, Passkey: passkey, AccountSeed: seed1})
			require.NoError(t, err)
			assert.True(t, p.Created())
			assert.Empty(t, p.Mnemonic())
			assert.Equal(t, uint32(0), p.AccountIndex())

			gotAcc, err := p.AccountKey(ctx)
			require.NoError(t, err)
			assert.Equal(t, key1, gotAcc)
			devOrig, err := p.DeviceKey(ctx)
			require.NoError(t, err)

			// Reload without credential.
			pReload, err := NewFileProvider(FileProviderConfig{Path: seedPath, Passkey: passkey})
			require.NoError(t, err)
			assert.False(t, pReload.Created())
			assert.Empty(t, pReload.Mnemonic())
			gotReloadAcc, err := pReload.AccountKey(ctx)
			require.NoError(t, err)
			assert.Equal(t, key1, gotReloadAcc)

			// Reopen with matching seed -> OK.
			pSame, err := NewFileProvider(FileProviderConfig{Path: seedPath, Passkey: passkey, AccountSeed: seed1})
			require.NoError(t, err)
			assert.False(t, pSame.Created())

			// Reopen with another account's seed -> ErrAccountSeedMismatch.
			_, err = NewFileProvider(FileProviderConfig{Path: seedPath, Passkey: passkey, AccountSeed: seed2})
			require.ErrorIs(t, err, ErrAccountSeedMismatch)

			// Reopen with another account's phrase -> ErrMnemonicMismatch.
			_, err = NewFileProvider(FileProviderConfig{Path: seedPath, Passkey: passkey, Mnemonic: m2, Index: DefaultAccountIndex})
			require.ErrorIs(t, err, ErrMnemonicMismatch)

			// Reopen with same phrase at wrong index -> ErrMnemonicMismatch.
			_, err = NewFileProvider(FileProviderConfig{Path: seedPath, Passkey: passkey, Mnemonic: m1, Index: 0})
			require.ErrorIs(t, err, ErrMnemonicMismatch)

			// Phrase login for same account upgrades seed-only wallet in place, keeping DeviceKey and Passkey.
			pUp, err := NewFileProvider(FileProviderConfig{Path: seedPath, Passkey: passkey, Mnemonic: m1, Index: DefaultAccountIndex})
			require.NoError(t, err)
			assert.False(t, pUp.Created())
			assert.Equal(t, m1, pUp.Mnemonic())
			assert.Equal(t, DefaultAccountIndex, pUp.AccountIndex())
			devAfter, err := pUp.DeviceKey(ctx)
			require.NoError(t, err)
			assert.Equal(t, devOrig, devAfter)

			// Reload confirms upgrade and device key persisted on disk.
			pAfter, err := NewFileProvider(FileProviderConfig{Path: seedPath, Passkey: passkey})
			require.NoError(t, err)
			assert.Equal(t, m1, pAfter.Mnemonic())
			assert.Equal(t, DefaultAccountIndex, pAfter.AccountIndex())
			devReload, err := pAfter.DeviceKey(ctx)
			require.NoError(t, err)
			assert.Equal(t, devOrig, devReload)

			// Seed login over a phrase wallet for the same account succeeds and preserves the phrase.
			pSeedOverPhrase, err := NewFileProvider(FileProviderConfig{Path: seedPath, Passkey: passkey, AccountSeed: seed1})
			require.NoError(t, err)
			assert.False(t, pSeedOverPhrase.Created())
			assert.Equal(t, m1, pSeedOverPhrase.Mnemonic())

			// Seed login over a phrase wallet for another account fails.
			_, err = NewFileProvider(FileProviderConfig{Path: seedPath, Passkey: passkey, AccountSeed: seed2})
			require.ErrorIs(t, err, ErrAccountSeedMismatch)
		})
	}
}

func TestFileProvider_AccountSeedValidationAndCorruptFiles(t *testing.T) {
	dir := t.TempDir()
	m, err := GenerateMnemonic()
	require.NoError(t, err)
	_, key, err := DeriveAccount(m, DefaultAccountIndex)
	require.NoError(t, err)
	seed := key[:ed25519.SeedSize]
	dev, err := GenerateDeviceKey(context.Background())
	require.NoError(t, err)

	// Invalid seed length.
	_, err = NewFileProvider(FileProviderConfig{Path: filepath.Join(dir, "badlen.key"), AccountSeed: seed[:16]})
	require.ErrorIs(t, err, ErrInvalidAccountSeed)

	// Conflicting config combinations.
	_, err = NewFileProvider(FileProviderConfig{Path: filepath.Join(dir, "both.key"), Mnemonic: m, AccountSeed: seed})
	require.Error(t, err)
	_, err = NewFileProvider(FileProviderConfig{Path: filepath.Join(dir, "idx.key"), AccountSeed: seed, Index: 1})
	require.Error(t, err)

	// Corrupt files: neither mnemonic nor seed, both set, wrong seed length.
	devB64 := base64.StdEncoding.EncodeToString(dev)
	seedB64 := base64.StdEncoding.EncodeToString(seed)
	shortB64 := base64.StdEncoding.EncodeToString(seed[:10])
	for name, body := range map[string]string{
		"neither.key":    fmt.Sprintf(`{"version":1,"payload":{"deviceKey":%q}}`, devB64),
		"both.key":       fmt.Sprintf(`{"version":1,"payload":{"mnemonic":%q,"accountSeed":%q,"deviceKey":%q}}`, m, seedB64, devB64),
		"short_seed.key": fmt.Sprintf(`{"version":1,"payload":{"accountSeed":%q,"deviceKey":%q}}`, shortB64, devB64),
		"seed_idx.key":   fmt.Sprintf(`{"version":1,"payload":{"accountSeed":%q,"deviceKey":%q,"index":1}}`, seedB64, devB64),
	} {
		p := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(p, []byte(body), 0o600))
		_, err := NewFileProvider(FileProviderConfig{Path: p})
		require.Error(t, err, name)
		assert.NotErrorIs(t, err, ErrInvalidAccountSeed, name)
	}
}

func TestFileProvider_CorruptStoredCredentialsDoNotUseCallerSentinels(t *testing.T) {
	m, err := GenerateMnemonic()
	require.NoError(t, err)
	_, raw, err := DeriveAccount(m, DefaultAccountIndex)
	require.NoError(t, err)
	seed := raw[:ed25519.SeedSize]
	dev, err := GenerateDeviceKey(context.Background())
	require.NoError(t, err)
	devB64 := base64.StdEncoding.EncodeToString(dev)

	t.Run("damaged_stored_phrase", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "wallet.key")
		body := fmt.Sprintf(`{"version":1,"payload":{"mnemonic":"damaged phrase","deviceKey":%q,"index":1}}`, devB64)
		require.NoError(t, os.WriteFile(path, []byte(body), 0o600))

		for name, cfg := range map[string]FileProviderConfig{
			"no credential":  {Path: path},
			"valid mnemonic": {Path: path, Mnemonic: m, Index: DefaultAccountIndex},
			"valid seed":     {Path: path, AccountSeed: seed},
		} {
			_, err := NewFileProvider(cfg)
			require.Error(t, err, name)
			assert.NotErrorIs(t, err, ErrInvalidMnemonic, name)
			assert.NotErrorIs(t, err, ErrMnemonicMismatch, name)
		}
	})

	t.Run("corrupt_stored_seed", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "wallet.key")
		body := fmt.Sprintf(`{"version":1,"payload":{"accountSeed":%q,"deviceKey":%q}}`,
			base64.StdEncoding.EncodeToString(seed[:10]), devB64)
		require.NoError(t, os.WriteFile(path, []byte(body), 0o600))

		for name, cfg := range map[string]FileProviderConfig{
			"no credential": {Path: path},
			"valid seed":    {Path: path, AccountSeed: seed},
		} {
			_, err := NewFileProvider(cfg)
			require.Error(t, err, name)
			assert.NotErrorIs(t, err, ErrInvalidAccountSeed, name)
		}
	})

	t.Run("corrupt_encrypted_fields_return_wrong_passkey", func(t *testing.T) {
		for name, damage := range map[string]func(*walletCrypt){
			"salt not base64":       func(c *walletCrypt) { c.Salt = "!" },
			"nonce not base64":      func(c *walletCrypt) { c.Nonce = "!" },
			"nonce empty":           func(c *walletCrypt) { c.Nonce = "" },
			"nonce 11 bytes":        func(c *walletCrypt) { c.Nonce = base64.StdEncoding.EncodeToString(make([]byte, 11)) },
			"ciphertext not base64": func(c *walletCrypt) { c.Ciphertext = "!" },
			"ciphertext empty":      func(c *walletCrypt) { c.Ciphertext = "" },
		} {
			t.Run(name, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "wallet.key")
				crypt := sealWalletBodyForTest(t, `{}`, "pk")
				damage(crypt)
				rawEnv, err := json.Marshal(walletEnvelope{Version: 1, Crypt: crypt})
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(path, rawEnv, 0o600))

				assert.NotPanics(t, func() {
					_, err = NewFileProvider(FileProviderConfig{Path: path, Passkey: "pk"})
					assert.ErrorIs(t, err, ErrWrongPasskey)
				})
			})
		}
	})
}

func TestFileProvider_OnDiskInvariantsAndDamagedFiles(t *testing.T) {
	ctx := context.Background()
	for _, index := range []uint32{0, DefaultAccountIndex, 7} {
		t.Run(fmt.Sprintf("plain/index=%d", index), func(t *testing.T) {
			mA, err := GenerateMnemonic()
			require.NoError(t, err)
			_, keyA, err := DeriveAccount(mA, index)
			require.NoError(t, err)
			seedA := keyA[:ed25519.SeedSize]

			mB, err := GenerateMnemonic()
			require.NoError(t, err)
			_, keyB, err := DeriveAccount(mB, index)
			require.NoError(t, err)
			seedB := keyB[:ed25519.SeedSize]

			dir := t.TempDir()
			seedPath := filepath.Join(dir, "seed.key")
			phrasePath := filepath.Join(dir, "sub", "phrase.key")

			ps, err := NewFileProvider(FileProviderConfig{Path: seedPath, AccountSeed: seedA})
			require.NoError(t, err)
			pp, err := NewFileProvider(FileProviderConfig{Path: phrasePath, Mnemonic: mA, Index: index})
			require.NoError(t, err)
			devS, err := ps.DeviceKey(ctx)
			require.NoError(t, err)
			devP, err := pp.DeviceKey(ctx)
			require.NoError(t, err)

			for _, tc := range []struct {
				name string
				path string
				cfg  FileProviderConfig
				want error
			}{
				{"seed/none", seedPath, FileProviderConfig{}, nil},
				{"seed/none with index", seedPath, FileProviderConfig{Index: 5}, nil},
				{"seed/same seed", seedPath, FileProviderConfig{AccountSeed: seedA}, nil},
				{"seed/other seed", seedPath, FileProviderConfig{AccountSeed: seedB}, ErrAccountSeedMismatch},
				{"seed/other phrase", seedPath, FileProviderConfig{Mnemonic: mB, Index: index}, ErrMnemonicMismatch},
				{"seed/other index", seedPath, FileProviderConfig{Mnemonic: mA, Index: index + 1}, ErrMnemonicMismatch},
				{"phrase/none", phrasePath, FileProviderConfig{}, nil},
				{"phrase/same phrase", phrasePath, FileProviderConfig{Mnemonic: mA, Index: index}, nil},
				{"phrase/same seed", phrasePath, FileProviderConfig{AccountSeed: seedA}, nil},
				{"phrase/other seed", phrasePath, FileProviderConfig{AccountSeed: seedB}, ErrAccountSeedMismatch},
				{"phrase/other phrase", phrasePath, FileProviderConfig{Mnemonic: mB, Index: index}, ErrMnemonicMismatch},
				{"phrase/other index", phrasePath, FileProviderConfig{Mnemonic: mA, Index: index + 1}, ErrMnemonicMismatch},
			} {
				before, err := os.ReadFile(tc.path)
				require.NoError(t, err)
				tc.cfg.Path = tc.path
				p, err := NewFileProvider(tc.cfg)
				assert.ErrorIs(t, err, tc.want, tc.name)
				after, readErr := os.ReadFile(tc.path)
				require.NoError(t, readErr)
				assert.Equal(t, before, after, "%s must not rewrite the file", tc.name)
				if tc.want != nil {
					continue
				}
				require.NoError(t, err, tc.name)
				dev, err := p.DeviceKey(ctx)
				require.NoError(t, err)
				if tc.path == seedPath {
					assert.Equal(t, devS, dev, tc.name)
				} else {
					assert.Equal(t, devP, dev, tc.name)
				}
			}

			// Superfluous passkey on plain wallets must fail without modifying disk.
			for _, path := range []string{seedPath, phrasePath} {
				before, err := os.ReadFile(path)
				require.NoError(t, err)
				_, err = NewFileProvider(FileProviderConfig{Path: path, Passkey: "wrong"})
				require.Error(t, err)
				after, err := os.ReadFile(path)
				require.NoError(t, err)
				assert.Equal(t, before, after)
			}

			// Upgrade persists device key and permissions without leaving temp files.
			up, err := NewFileProvider(FileProviderConfig{Path: seedPath, Mnemonic: mA, Index: index})
			require.NoError(t, err)
			devUp, err := up.DeviceKey(ctx)
			require.NoError(t, err)
			assert.Equal(t, devS, devUp)

			reloaded, err := NewFileProvider(FileProviderConfig{Path: seedPath})
			require.NoError(t, err)
			devReload, err := reloaded.DeviceKey(ctx)
			require.NoError(t, err)
			assert.Equal(t, devS, devReload)

			ents, err := os.ReadDir(dir)
			require.NoError(t, err)
			assert.Len(t, ents, 2)
			st, err := os.Stat(seedPath)
			require.NoError(t, err)
			assert.Equal(t, os.FileMode(0o600), st.Mode().Perm())
		})
	}

	t.Run("encrypted/invariants_and_upgrade", func(t *testing.T) {
		mA, err := GenerateMnemonic()
		require.NoError(t, err)
		_, keyA, err := DeriveAccount(mA, DefaultAccountIndex)
		require.NoError(t, err)
		seedA := keyA[:ed25519.SeedSize]

		dir := t.TempDir()
		seedPath := filepath.Join(dir, "seed.key")
		ps, err := NewFileProvider(FileProviderConfig{Path: seedPath, Passkey: "pk", AccountSeed: seedA})
		require.NoError(t, err)
		devS, err := ps.DeviceKey(ctx)
		require.NoError(t, err)

		seedRaw, err := os.ReadFile(seedPath)
		require.NoError(t, err)
		for _, secret := range []string{"accountSeed", "mnemonic", "deviceKey", base64.StdEncoding.EncodeToString(seedA)} {
			assert.NotContains(t, string(seedRaw), secret)
		}

		// Missing and wrong passkey fail with expected sentinels without modifying disk.
		_, err = NewFileProvider(FileProviderConfig{Path: seedPath})
		require.ErrorIs(t, err, ErrPasskeyRequired)
		_, err = NewFileProvider(FileProviderConfig{Path: seedPath, Passkey: "wrong"})
		require.ErrorIs(t, err, ErrWrongPasskey)
		after, err := os.ReadFile(seedPath)
		require.NoError(t, err)
		assert.Equal(t, seedRaw, after)

		// Encrypted upgrade preserves encryption, device key, and permissions.
		_, err = NewFileProvider(FileProviderConfig{Path: seedPath, Passkey: "pk", Mnemonic: mA, Index: DefaultAccountIndex})
		require.NoError(t, err)
		upRaw, err := os.ReadFile(seedPath)
		require.NoError(t, err)
		for _, secret := range []string{"mnemonic", "deviceKey", mA} {
			assert.NotContains(t, string(upRaw), secret)
		}
		reloaded, err := NewFileProvider(FileProviderConfig{Path: seedPath, Passkey: "pk"})
		require.NoError(t, err)
		assert.Equal(t, mA, reloaded.Mnemonic())
		devReload, err := reloaded.DeviceKey(ctx)
		require.NoError(t, err)
		assert.Equal(t, devS, devReload)
	})

	t.Run("damaged_files_no_panic_or_secret_leak", func(t *testing.T) {
		// Use a deterministic BIP-39 phrase whose words cannot collide with error prose.
		const m = "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon about"
		_, raw, err := DeriveAccount(m, DefaultAccountIndex)
		require.NoError(t, err)
		seed := raw[:ed25519.SeedSize]
		dev, err := GenerateDeviceKey(ctx)
		require.NoError(t, err)
		d := base64.StdEncoding.EncodeToString(dev)
		s := base64.StdEncoding.EncodeToString(seed)
		payloads := map[string]string{
			"not base64":    fmt.Sprintf(`{"accountSeed":"!!!%s","deviceKey":%q}`, s, d),
			"31 bytes":      fmt.Sprintf(`{"accountSeed":%q,"deviceKey":%q}`, base64.StdEncoding.EncodeToString(seed[:31]), d),
			"64 bytes":      fmt.Sprintf(`{"accountSeed":%q,"deviceKey":%q}`, base64.StdEncoding.EncodeToString(raw), d),
			"newlines only": fmt.Sprintf(`{"accountSeed":"\n","deviceKey":%q}`, d),
			"short device":  fmt.Sprintf(`{"accountSeed":%q,"deviceKey":%q}`, s, base64.StdEncoding.EncodeToString(dev[:32])),
			"no device":     fmt.Sprintf(`{"accountSeed":%q}`, s),
			"empty":         `{}`,
			"null":          `null`,
			"both":          fmt.Sprintf(`{"mnemonic":%q,"accountSeed":%q,"deviceKey":%q}`, m, s, d),
		}
		checkDamaged := func(t *testing.T, body, passkey string) {
			t.Helper()
			path := filepath.Join(t.TempDir(), "w")
			env := walletEnvelope{Version: 1, Payload: json.RawMessage(body)}
			if passkey != "" {
				env = walletEnvelope{Version: 1, Crypt: sealWalletBodyForTest(t, body, passkey)}
			}
			rawEnv, err := json.Marshal(env)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(path, rawEnv, 0o600))
			for _, cfg := range []FileProviderConfig{{}, {AccountSeed: seed}, {Mnemonic: m, Index: DefaultAccountIndex}} {
				cfg.Path, cfg.Passkey = path, passkey
				require.NotPanics(t, func() { _, err = NewFileProvider(cfg) })
				require.Error(t, err)
				for _, secret := range append(strings.Fields(m), s, d) {
					if len(secret) > 6 {
						assert.NotContains(t, err.Error(), secret)
					}
				}
				after, readErr := os.ReadFile(path)
				require.NoError(t, readErr)
				assert.Equal(t, rawEnv, after)
			}
		}
		for name, body := range payloads {
			t.Run("plain/"+name, func(t *testing.T) { checkDamaged(t, body, "") })
		}
		t.Run("encrypted/both", func(t *testing.T) { checkDamaged(t, payloads["both"], "pk") })
	})
}

func sealWalletBodyForTest(t *testing.T, body, passkey string) *walletCrypt {
	t.Helper()
	salt := make([]byte, saltLen)
	key, err := pbkdf2.Key(sha256.New, passkey, salt, pbkdf2Iterations, pbkdf2KeyLen)
	require.NoError(t, err)
	gcm, err := newGCM(key)
	require.NoError(t, err)
	nonce := make([]byte, gcm.NonceSize())
	return &walletCrypt{
		KDF:        fmt.Sprintf("pbkdf2-sha256/%d", pbkdf2Iterations),
		Salt:       base64.StdEncoding.EncodeToString(salt),
		Nonce:      base64.StdEncoding.EncodeToString(nonce),
		Ciphertext: base64.StdEncoding.EncodeToString(gcm.Seal(nil, nonce, []byte(body), nil)),
	}
}

func TestFileProvider_WriteFailuresKDFIndexAndMode(t *testing.T) {
	m, err := GenerateMnemonic()
	require.NoError(t, err)
	_, raw, err := DeriveAccount(m, DefaultAccountIndex)
	require.NoError(t, err)
	seed := raw[:ed25519.SeedSize]

	t.Run("create_write_failure_cleans_partial_file_and_retry_succeeds", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "wallet.key")
		writeErr := errors.New("injected write error")
		origWrite := writeWalletFile
		writeWalletFile = func(f *os.File, b []byte) (int, error) {
			n, _ := f.Write(b[:min(10, len(b))])
			return n, writeErr
		}
		t.Cleanup(func() { writeWalletFile = origWrite })

		_, err := NewFileProvider(FileProviderConfig{Path: path, AccountSeed: seed})
		require.ErrorIs(t, err, writeErr)
		_, statErr := os.Stat(path)
		assert.ErrorIs(t, statErr, os.ErrNotExist)

		writeWalletFile = origWrite
		p, err := NewFileProvider(FileProviderConfig{Path: path, AccountSeed: seed})
		require.NoError(t, err)
		assert.True(t, p.Created())
	})

	t.Run("existing_directory_at_path_preserved", func(t *testing.T) {
		dirPath := filepath.Join(t.TempDir(), "blocked")
		require.NoError(t, os.MkdirAll(dirPath, 0o700))
		_, err := NewFileProvider(FileProviderConfig{Path: dirPath, AccountSeed: seed})
		require.Error(t, err)
		info, statErr := os.Lstat(dirPath)
		require.NoError(t, statErr)
		assert.True(t, info.IsDir())
	})

	t.Run("creation_succeeds_when_chmod_refused", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "wallet.key")
		chmodErr := errors.New("injected chmod eperm")
		origChmod := chmodWalletFile
		chmodWalletFile = func(*os.File, os.FileMode) error { return chmodErr }
		t.Cleanup(func() { chmodWalletFile = origChmod })

		p, err := NewFileProvider(FileProviderConfig{Path: path, AccountSeed: seed})
		require.NoError(t, err)
		assert.True(t, p.Created())

		chmodWalletFile = origChmod
		reloaded, err := NewFileProvider(FileProviderConfig{Path: path, AccountSeed: seed})
		require.NoError(t, err)
		assert.False(t, reloaded.Created())
	})

	t.Run("upgrade_chmod_failure_returns_error_and_preserves_seed_wallet", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "wallet.key")
		_, err := NewFileProvider(FileProviderConfig{Path: path, AccountSeed: seed})
		require.NoError(t, err)
		before, err := os.ReadFile(path)
		require.NoError(t, err)

		chmodErr := errors.New("injected chmod eperm")
		origChmod := chmodWalletFile
		chmodWalletFile = func(*os.File, os.FileMode) error { return chmodErr }
		t.Cleanup(func() { chmodWalletFile = origChmod })

		_, err = NewFileProvider(FileProviderConfig{Path: path, Mnemonic: m, Index: DefaultAccountIndex})
		require.ErrorIs(t, err, chmodErr)

		chmodWalletFile = origChmod
		after, err := os.ReadFile(path)
		require.NoError(t, err)
		assert.Equal(t, before, after, "failed chmod must not truncate or rewrite seed wallet")

		reloaded, err := NewFileProvider(FileProviderConfig{Path: path})
		require.NoError(t, err)
		assert.Empty(t, reloaded.Mnemonic())
	})

	t.Run("upgrade_write_failure_restores_seed_wallet_in_place", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			writeLen func(origLen int) int
		}{
			{"shorter_than_orig", func(int) int { return 12 }},
			{"longer_than_orig", func(origLen int) int { return origLen + 10 }},
		} {
			t.Run(tc.name, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "wallet.key")
				p0, err := NewFileProvider(FileProviderConfig{Path: path, AccountSeed: seed})
				require.NoError(t, err)
				dev0, err := p0.DeviceKey(context.Background())
				require.NoError(t, err)
				before, err := os.ReadFile(path)
				require.NoError(t, err)

				writeErr := errors.New("injected upgrade write error")
				origWrite := writeWalletFile
				writeWalletFile = func(f *os.File, b []byte) (int, error) {
					cut := min(tc.writeLen(len(before)), len(b))
					n, _ := f.Write(b[:cut])
					return n, writeErr
				}
				t.Cleanup(func() { writeWalletFile = origWrite })

				_, err = NewFileProvider(FileProviderConfig{Path: path, Mnemonic: m, Index: DefaultAccountIndex})
				require.ErrorIs(t, err, writeErr)

				writeWalletFile = origWrite
				after, err := os.ReadFile(path)
				require.NoError(t, err)
				assert.Equal(t, before, after)

				reloaded, err := NewFileProvider(FileProviderConfig{Path: path})
				require.NoError(t, err)
				dev1, err := reloaded.DeviceKey(context.Background())
				require.NoError(t, err)
				assert.Equal(t, dev0, dev1)
			})
		}
	})

	t.Run("upgrade_shrinks_wider_seed_wallet_and_restores_cuts", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			indent string
			shrink bool
		}{
			{"sdk", "  ", false},
			{"wide", strings.Repeat(" ", 48), true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "wallet.key")
				p0, err := NewFileProvider(FileProviderConfig{Path: path, AccountSeed: seed})
				require.NoError(t, err)
				dev0, err := p0.DeviceKey(context.Background())
				require.NoError(t, err)

				raw, err := os.ReadFile(path)
				require.NoError(t, err)
				var compact, formatted bytes.Buffer
				require.NoError(t, json.Compact(&compact, raw))
				require.NoError(t, json.Indent(&formatted, compact.Bytes(), "", tc.indent))
				old := formatted.Bytes()
				require.NoError(t, os.WriteFile(path, old, 0o600))

				origWrite := writeWalletFile
				t.Cleanup(func() { writeWalletFile = origWrite })
				cutErr := errors.New("injected cut write error")
				size := 1
				for k := 0; k <= size; k++ {
					writeWalletFile = func(f *os.File, b []byte) (int, error) {
						size = len(b)
						n, _ := f.Write(b[:k])
						return n, cutErr
					}
					_, err := NewFileProvider(FileProviderConfig{Path: path, Mnemonic: m, Index: DefaultAccountIndex})
					require.ErrorIs(t, err, cutErr)
					after, readErr := os.ReadFile(path)
					require.NoError(t, readErr)
					require.Equal(t, old, after, "cut=%d must restore prior bytes", k)
				}

				writeWalletFile = origWrite
				if tc.shrink {
					origTrunc := truncWalletFile
					t.Cleanup(func() { truncWalletFile = origTrunc })
					truncErr := errors.New("injected shrink truncate error")
					for _, applyFirst := range []bool{false, true} {
						truncWalletFile = func(f *os.File, size int64) error {
							if applyFirst {
								_ = origTrunc(f, size)
							}
							return truncErr
						}
						_, err = NewFileProvider(FileProviderConfig{Path: path, Mnemonic: m, Index: DefaultAccountIndex})
						require.ErrorIs(t, err, truncErr, "applyFirst=%v", applyFirst)
						after, readErr := os.ReadFile(path)
						require.NoError(t, readErr)
						require.Equal(t, old, after, "failed shrink (applyFirst=%v) must restore full prior bytes", applyFirst)
					}
					truncWalletFile = origTrunc
				}
				_, err = NewFileProvider(FileProviderConfig{Path: path, Mnemonic: m, Index: DefaultAccountIndex})
				require.NoError(t, err)
				after, err := os.ReadFile(path)
				require.NoError(t, err)
				assert.Len(t, after, size)
				if tc.shrink {
					assert.Less(t, len(after), len(old))
				}

				reloaded, err := NewFileProvider(FileProviderConfig{Path: path})
				require.NoError(t, err)
				assert.Equal(t, m, reloaded.Mnemonic())
				dev1, err := reloaded.DeviceKey(context.Background())
				require.NoError(t, err)
				assert.Equal(t, dev0, dev1)
			})
		}
	})

	t.Run("index_range_validated_at_creation", func(t *testing.T) {
		for _, badIdx := range []uint32{1 << 31, 1<<32 - 1} {
			for name, cfg := range map[string]FileProviderConfig{
				"fresh":  {Index: badIdx},
				"phrase": {Mnemonic: m, Index: badIdx},
			} {
				parent := filepath.Join(t.TempDir(), "sub")
				cfg.Path = filepath.Join(parent, "wallet.key")
				_, err := NewFileProvider(cfg)
				require.Error(t, err, "%s index=%d", name, badIdx)
				_, statErr := os.Stat(parent)
				assert.ErrorIs(t, statErr, os.ErrNotExist, "%s index=%d must not create parent dir", name, badIdx)
			}
		}

		maxPath := filepath.Join(t.TempDir(), "max.key")
		p1, err := NewFileProvider(FileProviderConfig{Path: maxPath, Mnemonic: m, Index: maxAccountIndex})
		require.NoError(t, err)
		assert.True(t, p1.Created())
		assert.Equal(t, uint32(maxAccountIndex), p1.AccountIndex())
		k1, err := p1.AccountKey(context.Background())
		require.NoError(t, err)

		p2, err := NewFileProvider(FileProviderConfig{Path: maxPath})
		require.NoError(t, err)
		assert.Equal(t, uint32(maxAccountIndex), p2.AccountIndex())
		k2, err := p2.AccountKey(context.Background())
		require.NoError(t, err)
		assert.Equal(t, k1, k2)

		_, err = NewFileProvider(FileProviderConfig{Path: maxPath, Index: 1 << 31})
		require.Error(t, err, "out-of-range index must be rejected even on existing wallet")
	})

	t.Run("upgrade_read_only_file_returns_error_and_preserves_bytes", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root ignores file modes")
		}
		path := filepath.Join(t.TempDir(), "wallet.key")
		_, err := NewFileProvider(FileProviderConfig{Path: path, AccountSeed: seed})
		require.NoError(t, err)
		before, err := os.ReadFile(path)
		require.NoError(t, err)
		require.NoError(t, os.Chmod(path, 0o400))
		t.Cleanup(func() { _ = os.Chmod(path, 0o600) })

		_, err = NewFileProvider(FileProviderConfig{Path: path, Mnemonic: m, Index: DefaultAccountIndex})
		require.Error(t, err)
		after, err := os.ReadFile(path)
		require.NoError(t, err)
		assert.Equal(t, before, after)
	})

	t.Run("unsupported_kdf_and_out_of_range_index_rejected_at_open", func(t *testing.T) {
		dev, err := GenerateDeviceKey(context.Background())
		require.NoError(t, err)
		body := fmt.Sprintf(`{"mnemonic":%q,"deviceKey":%q,"index":1}`, m, base64.StdEncoding.EncodeToString(dev))

		c := sealWalletBodyForTest(t, body, "pk")
		c.KDF = "argon2id/3"
		rawKDF, err := json.Marshal(walletEnvelope{Version: 1, Crypt: c})
		require.NoError(t, err)
		kdfPath := filepath.Join(t.TempDir(), "kdf.key")
		require.NoError(t, os.WriteFile(kdfPath, rawKDF, 0o600))
		_, err = NewFileProvider(FileProviderConfig{Path: kdfPath, Passkey: "pk"})
		require.Error(t, err)
		assert.NotErrorIs(t, err, ErrWrongPasskey)
		assert.Contains(t, err.Error(), "unsupported kdf")

		badIdx := fmt.Sprintf(`{"mnemonic":%q,"deviceKey":%q,"index":2147483648}`, m, base64.StdEncoding.EncodeToString(dev))
		rawIdx, err := json.Marshal(walletEnvelope{Version: 1, Payload: json.RawMessage(badIdx)})
		require.NoError(t, err)
		idxPath := filepath.Join(t.TempDir(), "idx.key")
		require.NoError(t, os.WriteFile(idxPath, rawIdx, 0o600))
		_, err = NewFileProvider(FileProviderConfig{Path: idxPath})
		require.Error(t, err)
		assert.NotErrorIs(t, err, ErrInvalidMnemonic)

		corruptDev := append([]byte(nil), dev...)
		corruptDev[40] ^= 1
		badDev := fmt.Sprintf(`{"mnemonic":%q,"deviceKey":%q,"index":1}`, m, base64.StdEncoding.EncodeToString(corruptDev))
		rawDev, err := json.Marshal(walletEnvelope{Version: 1, Payload: json.RawMessage(badDev)})
		require.NoError(t, err)
		devPath := filepath.Join(t.TempDir(), "dev.key")
		require.NoError(t, os.WriteFile(devPath, rawDev, 0o600))
		_, err = NewFileProvider(FileProviderConfig{Path: devPath})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "public key does not match private seed")
	})
}
