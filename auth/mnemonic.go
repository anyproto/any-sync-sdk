package auth

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/anyproto/any-sync/util/crypto"
)

// ErrInvalidAccountSeed is returned when a supplied account seed is not
// a 32-byte Ed25519 seed.
var ErrInvalidAccountSeed = errors.New("invalid account seed")

// MnemonicConfig builds a Provider from a BIP-39 mnemonic using the
// SLIP-10 path m/44'/2046'/[Index]' for the account identity.
type MnemonicConfig struct {
	// Mnemonic is the BIP-39 phrase (typically 12 or 24 words).
	Mnemonic string
	// Index is the account index. Defaults to 0.
	Index uint32
	// DeviceKey is the persisted device private key in raw Ed25519
	// form (64 bytes). Callers own device-key lifecycle: generate on
	// first run with GenerateDeviceKey, store securely, pass back
	// every init.
	DeviceKey []byte
}

// NewMnemonicProvider validates the mnemonic and returns a Provider
// that derives the account key on first use.
func NewMnemonicProvider(cfg MnemonicConfig) (Provider, error) {
	m := crypto.Mnemonic(cfg.Mnemonic)
	if _, err := m.Bytes(); err != nil {
		return nil, fmt.Errorf("invalid mnemonic: %w", err)
	}
	if len(cfg.DeviceKey) == 0 {
		return nil, fmt.Errorf("device key is required")
	}
	return &mnemonicProvider{
		mnemonic:  m,
		index:     cfg.Index,
		deviceKey: cfg.DeviceKey,
	}, nil
}

// AccountId derives the StrKey-encoded account address ("A…") for a
// mnemonic + account index without touching disk or booting the SDK.
// It is the same string SDK.Account().Id() reports after opening with
// the matching wallet — callers use it to address per-account storage
// before a wallet file exists.
func AccountId(mnemonic string, index uint32) (string, error) {
	priv, err := deriveIdentity(mnemonic, index)
	if err != nil {
		return "", err
	}
	return priv.GetPublic().Account(), nil
}

// DeriveAccount derives a mnemonic + account index's account id and
// private key (raw Ed25519) in one derivation; the key is the one a
// Provider built from the same mnemonic returns from AccountKey. A host
// that needs the id before it can build a Provider derives once with
// this and serves the key through NewKeyProvider.
func DeriveAccount(mnemonic string, index uint32) (accountId string, accountKey []byte, err error) {
	priv, err := deriveIdentity(mnemonic, index)
	if err != nil {
		return "", nil, err
	}
	if accountKey, err = priv.Raw(); err != nil {
		return "", nil, err
	}
	return priv.GetPublic().Account(), accountKey, nil
}

// AccountFromSeed expands a 32-byte Ed25519 account seed into the
// StrKey account id and 64-byte raw Ed25519 private key that
// NewKeyProvider and the SDK expect.
func AccountFromSeed(seed []byte) (accountId string, accountKey []byte, err error) {
	if len(seed) != ed25519.SeedSize {
		return "", nil, fmt.Errorf("%w: expected %d bytes, got %d", ErrInvalidAccountSeed, ed25519.SeedSize, len(seed))
	}
	accountKey = []byte(ed25519.NewKeyFromSeed(seed))
	priv, err := crypto.UnmarshalEd25519PrivateKey(accountKey)
	if err != nil {
		return "", nil, fmt.Errorf("unmarshal account key: %w", err)
	}
	return priv.GetPublic().Account(), accountKey, nil
}

// deriveIdentity derives the account identity key at
// m/44'/2046'/[index]'/0'. crypto.Mnemonic.DeriveKeys also derives an
// Ethereum key, which no SDK caller reads.
func deriveIdentity(mnemonic string, index uint32) (crypto.PrivKey, error) {
	m := crypto.Mnemonic(mnemonic)
	if _, err := m.Bytes(); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidMnemonic, err)
	}
	node, err := m.DeriveMasterNode(index)
	if err != nil {
		return nil, fmt.Errorf("derive account key: %w", err)
	}
	res, err := crypto.DeriveKeysFromMasterNode(node)
	if err != nil {
		return nil, fmt.Errorf("derive account key: %w", err)
	}
	return res.Identity, nil
}

// accountKeyOnce derives a mnemonic's account key on first use and
// hands out copies after.
type accountKeyOnce struct {
	once sync.Once
	key  []byte
	err  error
}

func (o *accountKeyOnce) get(mnemonic string, index uint32) ([]byte, error) {
	o.once.Do(func() {
		var priv crypto.PrivKey
		if priv, o.err = deriveIdentity(mnemonic, index); o.err == nil {
			o.key, o.err = priv.Raw()
		}
	})
	if o.err != nil {
		return nil, o.err
	}
	return slices.Clone(o.key), nil
}

// GenerateMnemonic returns a fresh 12-word BIP-39 mnemonic.
func GenerateMnemonic() (string, error) {
	m, err := crypto.NewMnemonicGenerator().WithWordCount(12)
	if err != nil {
		return "", err
	}
	return string(m), nil
}

// GenerateDeviceKey returns a fresh Ed25519 device-key in raw form
// (64 bytes). Callers store the result in their secure storage and
// pass it back via MnemonicConfig.DeviceKey on every init.
func GenerateDeviceKey(_ context.Context) ([]byte, error) {
	priv, _, err := crypto.GenerateRandomEd25519KeyPair()
	if err != nil {
		return nil, err
	}
	return priv.Raw()
}

type mnemonicProvider struct {
	mnemonic   crypto.Mnemonic
	index      uint32
	deviceKey  []byte
	accountKey accountKeyOnce
}

func (p *mnemonicProvider) AccountKey(_ context.Context) ([]byte, error) {
	return p.accountKey.get(string(p.mnemonic), p.index)
}

func (p *mnemonicProvider) DeviceKey(_ context.Context) ([]byte, error) {
	return p.deviceKey, nil
}
