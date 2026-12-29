package auth

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"slices"
)

// rawEd25519ExtendedSize is the 96-byte Ed25519 private key encoding
// accepted alongside the standard 64-byte form by any-sync's
// UnmarshalEd25519PrivateKey.
const rawEd25519ExtendedSize = 96

// KeyConfig builds a Provider from keys the host already holds: an
// account key (from DeriveAccount or AccountFromSeed) and a stored
// device key, both raw Ed25519 private keys (64 or 96 bytes).
type KeyConfig struct {
	AccountKey []byte
	DeviceKey  []byte
}

// NewKeyProvider returns a Provider serving cfg's keys as given.
func NewKeyProvider(cfg KeyConfig) (Provider, error) {
	if err := validateRawEd25519Key("account key", cfg.AccountKey); err != nil {
		return nil, err
	}
	if err := validateRawEd25519Key("device key", cfg.DeviceKey); err != nil {
		return nil, err
	}
	return keyProvider{account: slices.Clone(cfg.AccountKey), device: slices.Clone(cfg.DeviceKey)}, nil
}

type keyProvider struct{ account, device []byte }

func (p keyProvider) AccountKey(context.Context) ([]byte, error) { return slices.Clone(p.account), nil }
func (p keyProvider) DeviceKey(context.Context) ([]byte, error)  { return slices.Clone(p.device), nil }

func validateRawEd25519Key(name string, raw []byte) error {
	if len(raw) == 0 {
		return errors.New(name + " is required")
	}
	if len(raw) != ed25519.PrivateKeySize && len(raw) != rawEd25519ExtendedSize {
		return fmt.Errorf("%s must be %d or %d bytes (raw Ed25519 private key), got %d; use AccountFromSeed for a 32-byte seed",
			name, ed25519.PrivateKeySize, rawEd25519ExtendedSize, len(raw))
	}
	return nil
}
