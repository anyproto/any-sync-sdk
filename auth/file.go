package auth

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ed25519"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"

	"github.com/anyproto/any-sync/util/crypto"
)

// FileProviderConfig configures the default file-backed Provider.
type FileProviderConfig struct {
	// Path to the wallet file. Required.
	Path string

	// Passkey, when non-empty, encrypts the wallet at rest with
	// AES-256-GCM keyed by PBKDF2-HMAC-SHA256 (600k iterations,
	// 16-byte salt). Leave empty for a plain-text wallet.
	Passkey string

	// Mnemonic, when non-empty, seeds wallet creation with an existing
	// BIP-39 phrase instead of generating a fresh one — the restore /
	// second-device path (the device key is still freshly generated).
	// When the wallet file already exists as a phrase wallet, the stored
	// phrase and index must match, otherwise NewFileProvider returns
	// ErrMnemonicMismatch. When the wallet file is seed-only for the same
	// account, it is upgraded in place (permissions tightened to 0600,
	// prior bytes restored if the write fails, no fsync), preserving the
	// device key, passkey encryption, and symlinks. A disk error during
	// the upgrade or power loss shortly after creation or upgrade may
	// leave a damaged file whose next open returns a parse error (or
	// ErrWrongPasskey when encrypted); delete it and restore from the
	// recovery phrase. A concurrent open during first creation may also
	// observe a transient parse error, so callers should retry after a
	// short pause before removing a partial file and restoring or re-pairing.
	Mnemonic string

	// AccountSeed, when non-empty, seeds wallet creation with a 32-byte
	// Ed25519 account seed (paired device without a recovery phrase).
	// Mutually exclusive with Mnemonic and non-zero Index. When the
	// wallet file already exists, it must belong to the same account
	// (preserving an existing phrase); otherwise NewFileProvider returns
	// ErrAccountSeedMismatch.
	AccountSeed []byte

	// Index is the account derivation index applied when the wallet is
	// created — both for a supplied Mnemonic and for a freshly
	// generated one. Must be < 2^31 (SLIP-10 hardened derivation limit)
	// on every NewFileProvider call, even when loading an existing wallet;
	// any valid index < 2^31 is ignored when an existing phrase wallet is
	// loaded without Mnemonic (the stored index wins). Zero means index 0,
	// the anytype-compatible account; `any` accounts use DefaultAccountIndex.
	Index uint32
}

// ErrInvalidMnemonic wraps BIP-39 validation failures of a supplied
// mnemonic phrase.
var ErrInvalidMnemonic = errors.New("invalid mnemonic")

// ErrMnemonicMismatch is returned when FileProviderConfig.Mnemonic is
// set but an existing wallet file stores a different phrase, a different
// derivation index, or a seed for a different account.
var ErrMnemonicMismatch = errors.New("wallet exists with a different mnemonic")

// ErrAccountSeedMismatch is returned when FileProviderConfig.AccountSeed
// is set but an existing wallet file belongs to a different account.
var ErrAccountSeedMismatch = errors.New("wallet exists with a different account seed")

// ErrPasskeyRequired is returned when the wallet file is encrypted but
// no passkey was supplied.
var ErrPasskeyRequired = errors.New("wallet is encrypted but no passkey provided")

// ErrWrongPasskey is returned when the supplied passkey fails to
// decrypt the wallet (or the file is corrupted).
var ErrWrongPasskey = errors.New("decrypt wallet: wrong passkey or corrupted file")

// FileProvider is a Provider backed by a JSON wallet file on disk.
// Generated on first use, loaded on subsequent launches. Exposes
// Mnemonic so the caller can display it once on first generation for
// the user to back up.
type FileProvider struct {
	path       string
	passkey    string
	w          *wallet
	created    bool
	accountKey accountKeyOnce
}

// Path returns the resolved wallet-file path.
func (p *FileProvider) Path() string { return p.path }

// Created reports whether the wallet was freshly generated on this
// call to NewFileProvider. When Mnemonic() is non-empty, callers
// typically display the phrase once for the user to back up;
// seed-only wallets return an empty mnemonic.
func (p *FileProvider) Created() bool { return p.created }

// Mnemonic returns the BIP-39 phrase backing this wallet, or "" for a
// seed-only wallet. Sensitive — only surface to the user on first launch.
func (p *FileProvider) Mnemonic() string { return p.w.Mnemonic }

// AccountKey returns the 64-byte raw Ed25519 account private key.
func (p *FileProvider) AccountKey(_ context.Context) ([]byte, error) {
	if len(p.w.AccountSeed) == ed25519.SeedSize {
		return []byte(ed25519.NewKeyFromSeed(p.w.AccountSeed)), nil
	}
	return p.accountKey.get(p.w.Mnemonic, p.w.Index)
}

// DeviceKey returns the stored device private key (raw Ed25519).
func (p *FileProvider) DeviceKey(_ context.Context) ([]byte, error) {
	return slices.Clone(p.w.DeviceKey), nil
}

// AccountIndex returns the derivation index pinned in the wallet file.
// Returns 0 (unused) for a seed-only wallet where Mnemonic() is "".
func (p *FileProvider) AccountIndex() uint32 { return p.w.Index }

// NewFileProvider returns the default provider. On first use it
// generates a fresh mnemonic (or adopts cfg.Mnemonic / cfg.AccountSeed
// when set) plus a fresh device key, writes them to Path, and marks
// Created() true. On subsequent runs it loads the existing wallet;
// Created() returns false, and any supplied credential must match the
// wallet's account.
func NewFileProvider(cfg FileProviderConfig) (*FileProvider, error) {
	if err := validateFileProviderConfig(cfg); err != nil {
		return nil, err
	}

	w, err := loadWallet(cfg.Path, cfg.Passkey)
	created := false
	if errors.Is(err, os.ErrNotExist) {
		if len(cfg.AccountSeed) > 0 {
			w, err = generateSeedWallet(cfg.AccountSeed)
		} else {
			w, err = generateWallet(cfg.Mnemonic, cfg.Index)
		}
		if err != nil {
			return nil, err
		}
		if err := saveWallet(cfg.Path, cfg.Passkey, w, true); err != nil {
			return nil, fmt.Errorf("save wallet: %w", err)
		}
		created = true
	} else if err != nil {
		return nil, err
	} else if err := reconcileExistingWallet(cfg, w); err != nil {
		return nil, err
	}

	return &FileProvider{path: cfg.Path, passkey: cfg.Passkey, w: w, created: created}, nil
}

type wallet struct {
	Mnemonic    string
	AccountSeed []byte
	DeviceKey   []byte
	Index       uint32
}

// walletEnvelope is the on-disk JSON shape. When encrypted, Payload
// is nil and Crypt is populated; when plain, Crypt is nil and Payload
// carries the walletPayload directly.
type walletEnvelope struct {
	Version int             `json:"version"`
	Payload json.RawMessage `json:"payload,omitempty"`
	Crypt   *walletCrypt    `json:"crypt,omitempty"`
}

type walletCrypt struct {
	KDF        string `json:"kdf"` // "pbkdf2-sha256/600000"
	Salt       string `json:"salt"`
	Nonce      string `json:"nonce"`
	Ciphertext string `json:"ciphertext"`
}

type walletPayload struct {
	Mnemonic    string `json:"mnemonic,omitempty"`
	AccountSeed string `json:"accountSeed,omitempty"` // base64 32-byte seed
	DeviceKey   string `json:"deviceKey"`             // base64
	Index       uint32 `json:"index,omitempty"`
}

const (
	walletVersion    = 1
	pbkdf2Iterations = 600_000
	pbkdf2KeyLen     = 32
	saltLen          = 16
	maxAccountIndex  = 1<<31 - 1
)

var (
	chmodWalletFile = (*os.File).Chmod
	writeWalletFile = (*os.File).Write
	truncWalletFile = (*os.File).Truncate
)

func validateFileProviderConfig(cfg FileProviderConfig) error {
	if cfg.Path == "" {
		return errors.New("wallet path is required")
	}
	if len(cfg.AccountSeed) > 0 {
		if len(cfg.AccountSeed) != ed25519.SeedSize {
			return fmt.Errorf("%w: expected %d bytes, got %d", ErrInvalidAccountSeed, ed25519.SeedSize, len(cfg.AccountSeed))
		}
		if cfg.Mnemonic != "" || cfg.Index != 0 {
			return errors.New("account seed cannot be combined with mnemonic or index")
		}
	}
	if cfg.Index > maxAccountIndex {
		return fmt.Errorf("invalid account index %d: must be <= %d", cfg.Index, uint32(maxAccountIndex))
	}
	if cfg.Mnemonic != "" {
		if _, err := crypto.Mnemonic(cfg.Mnemonic).Bytes(); err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidMnemonic, err)
		}
	}
	return nil
}

func reconcileExistingWallet(cfg FileProviderConfig, w *wallet) error {
	if len(cfg.AccountSeed) == 0 && cfg.Mnemonic == "" {
		return nil
	}
	if cfg.Mnemonic != "" && w.Mnemonic != "" {
		if cfg.Mnemonic != w.Mnemonic {
			return ErrMnemonicMismatch
		}
		if cfg.Index != w.Index {
			return fmt.Errorf("%w: wallet is index %d, requested %d", ErrMnemonicMismatch, w.Index, cfg.Index)
		}
		return nil
	}
	fileSeed, err := walletSeedBytes(w)
	if err != nil {
		return err
	}
	if len(cfg.AccountSeed) > 0 {
		if subtle.ConstantTimeCompare(fileSeed, cfg.AccountSeed) != 1 {
			return ErrAccountSeedMismatch
		}
		return nil
	}
	// Existing wallet is seed-only: verify derived seed matches, then upgrade in place.
	_, raw, err := DeriveAccount(cfg.Mnemonic, cfg.Index)
	if err != nil {
		return err
	}
	defer clear(raw)
	if subtle.ConstantTimeCompare(fileSeed, raw[:ed25519.SeedSize]) != 1 {
		return ErrMnemonicMismatch
	}
	upgraded := &wallet{
		Mnemonic:  cfg.Mnemonic,
		DeviceKey: w.DeviceKey,
		Index:     cfg.Index,
	}
	if err := saveWallet(cfg.Path, cfg.Passkey, upgraded, false); err != nil {
		return fmt.Errorf("upgrade wallet: %w", err)
	}
	*w = *upgraded
	return nil
}

func walletSeedBytes(w *wallet) ([]byte, error) {
	if len(w.AccountSeed) == ed25519.SeedSize {
		return w.AccountSeed, nil
	}
	_, raw, err := DeriveAccount(w.Mnemonic, w.Index)
	if err != nil {
		return nil, errors.New("parse payload: invalid stored mnemonic")
	}
	seed := slices.Clone(raw[:ed25519.SeedSize])
	clear(raw)
	return seed, nil
}

// generateWallet builds a fresh phrase-backed wallet. An empty mnemonic
// means "generate one"; a supplied mnemonic is adopted as-is (already
// validated by the caller). The device key is always fresh.
func generateWallet(mnemonic string, index uint32) (*wallet, error) {
	if mnemonic == "" {
		m, err := crypto.NewMnemonicGenerator().WithWordCount(12)
		if err != nil {
			return nil, err
		}
		mnemonic = string(m)
	}
	devBytes, err := GenerateDeviceKey(context.Background())
	if err != nil {
		return nil, err
	}
	return &wallet{Mnemonic: mnemonic, DeviceKey: devBytes, Index: index}, nil
}

func generateSeedWallet(seed []byte) (*wallet, error) {
	devBytes, err := GenerateDeviceKey(context.Background())
	if err != nil {
		return nil, err
	}
	return &wallet{AccountSeed: slices.Clone(seed), DeviceKey: devBytes}, nil
}

func loadWallet(path, passkey string) (*wallet, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var env walletEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, fmt.Errorf("parse wallet: %w", err)
	}
	if env.Version != walletVersion {
		return nil, fmt.Errorf("unsupported wallet version %d", env.Version)
	}

	var p walletPayload
	if env.Crypt != nil {
		if passkey == "" {
			return nil, ErrPasskeyRequired
		}
		plain, err := decryptPayload(env.Crypt, passkey)
		if err != nil {
			return nil, err
		}
		p = plain
	} else {
		if passkey != "" {
			return nil, errors.New("wallet is plain but a passkey was provided")
		}
		if err := json.Unmarshal(env.Payload, &p); err != nil {
			return nil, fmt.Errorf("parse payload: %w", err)
		}
	}

	devKey, err := base64.StdEncoding.DecodeString(p.DeviceKey)
	if err != nil {
		return nil, fmt.Errorf("decode device key: %w", err)
	}
	if err := validateRawEd25519Key("device key", devKey, false); err != nil {
		return nil, fmt.Errorf("parse payload: %w", err)
	}
	if subtle.ConstantTimeCompare(ed25519.NewKeyFromSeed(devKey[:ed25519.SeedSize]), devKey[:ed25519.PrivateKeySize]) != 1 {
		return nil, errors.New("parse payload: invalid device key: public key does not match private seed")
	}
	hasMnemonic := p.Mnemonic != ""
	hasSeed := p.AccountSeed != ""
	if hasMnemonic == hasSeed {
		return nil, errors.New("parse payload: wallet must contain exactly one of mnemonic or accountSeed")
	}
	var seed []byte
	if hasSeed {
		if p.Index != 0 {
			return nil, errors.New("parse payload: seed-only wallet must not set index")
		}
		seed, err = base64.StdEncoding.DecodeString(p.AccountSeed)
		if err != nil {
			return nil, fmt.Errorf("decode account seed: %w", err)
		}
		if len(seed) != ed25519.SeedSize {
			return nil, fmt.Errorf("parse payload: invalid stored account seed length: expected %d bytes, got %d", ed25519.SeedSize, len(seed))
		}
	} else {
		if _, _, err := DeriveAccount(p.Mnemonic, p.Index); err != nil {
			return nil, errors.New("parse payload: invalid stored mnemonic or index")
		}
	}
	return &wallet{Mnemonic: p.Mnemonic, AccountSeed: seed, DeviceKey: devKey, Index: p.Index}, nil
}

func saveWallet(path, passkey string, w *wallet, create bool) (err error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}

	p := walletPayload{
		Mnemonic:  w.Mnemonic,
		DeviceKey: base64.StdEncoding.EncodeToString(w.DeviceKey),
		Index:     w.Index,
	}
	if len(w.AccountSeed) > 0 {
		p.AccountSeed = base64.StdEncoding.EncodeToString(w.AccountSeed)
	}

	env := walletEnvelope{Version: walletVersion}
	if passkey == "" {
		body, err := json.Marshal(p)
		if err != nil {
			return err
		}
		env.Payload = body
	} else {
		crypt, err := encryptPayload(p, passkey)
		if err != nil {
			return err
		}
		env.Crypt = crypt
	}

	body, err := json.MarshalIndent(env, "", "  ")
	if err != nil {
		return err
	}

	if create {
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			return err
		}
		_ = chmodWalletFile(f, 0o600)
		_, err = writeWalletFile(f, body)
		if err = errors.Join(err, f.Close()); err != nil {
			return errors.Join(err, os.Remove(path))
		}
		return nil
	}

	f, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	if err = chmodWalletFile(f, 0o600); err != nil {
		return errors.Join(err, f.Close())
	}
	old, err := io.ReadAll(io.NewSectionReader(f, 0, 1<<20))
	if err != nil {
		return errors.Join(err, f.Close())
	}
	defer clear(old)
	// Overwrite before resizing: the file is never emptied, so a failed write
	// can be undone in place.
	n, err := writeWalletFile(f, body)
	if err == nil && len(body) < len(old) {
		n = len(old)
		err = truncWalletFile(f, int64(len(body)))
	}
	if err != nil {
		restoreLen := min(max(n, 0), len(old))
		_, undoErr := f.WriteAt(old[:restoreLen], 0)
		var truncErr error
		if n > len(old) {
			truncErr = f.Truncate(int64(len(old)))
		}
		err = errors.Join(err, undoErr, truncErr)
	}
	return errors.Join(err, f.Close())
}

func encryptPayload(p walletPayload, passkey string) (*walletCrypt, error) {
	plaintext, err := json.Marshal(p)
	if err != nil {
		return nil, err
	}

	salt := make([]byte, saltLen)
	if _, err := rand.Read(salt); err != nil {
		return nil, err
	}
	key, err := pbkdf2.Key(sha256.New, passkey, salt, pbkdf2Iterations, pbkdf2KeyLen)
	if err != nil {
		return nil, err
	}

	gcm, err := newGCM(key)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, err
	}
	ct := gcm.Seal(nil, nonce, plaintext, nil)

	return &walletCrypt{
		KDF:        fmt.Sprintf("pbkdf2-sha256/%d", pbkdf2Iterations),
		Salt:       base64.StdEncoding.EncodeToString(salt),
		Nonce:      base64.StdEncoding.EncodeToString(nonce),
		Ciphertext: base64.StdEncoding.EncodeToString(ct),
	}, nil
}

func decryptPayload(c *walletCrypt, passkey string) (walletPayload, error) {
	wantKDF := fmt.Sprintf("pbkdf2-sha256/%d", pbkdf2Iterations)
	if c.KDF != wantKDF {
		return walletPayload{}, fmt.Errorf("parse wallet: unsupported kdf %q", c.KDF)
	}
	salt, err := base64.StdEncoding.DecodeString(c.Salt)
	if err != nil {
		return walletPayload{}, fmt.Errorf("%w: decode salt: %v", ErrWrongPasskey, err)
	}
	nonce, err := base64.StdEncoding.DecodeString(c.Nonce)
	if err != nil {
		return walletPayload{}, fmt.Errorf("%w: decode nonce: %v", ErrWrongPasskey, err)
	}
	ct, err := base64.StdEncoding.DecodeString(c.Ciphertext)
	if err != nil {
		return walletPayload{}, fmt.Errorf("%w: decode ciphertext: %v", ErrWrongPasskey, err)
	}

	key, err := pbkdf2.Key(sha256.New, passkey, salt, pbkdf2Iterations, pbkdf2KeyLen)
	if err != nil {
		return walletPayload{}, err
	}

	gcm, err := newGCM(key)
	if err != nil {
		return walletPayload{}, err
	}
	if len(nonce) != gcm.NonceSize() {
		return walletPayload{}, ErrWrongPasskey
	}
	pt, err := gcm.Open(nil, nonce, ct, nil)
	if err != nil {
		return walletPayload{}, ErrWrongPasskey
	}

	var p walletPayload
	if err := json.Unmarshal(pt, &p); err != nil {
		return walletPayload{}, err
	}
	return p, nil
}

func newGCM(key []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}
