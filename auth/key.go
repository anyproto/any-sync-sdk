package auth

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"slices"

	"github.com/anyproto/any-sync/util/crypto"
)

// KeyConfig builds a Provider from keys the host already holds: an
// account key (from DeriveAccount or AccountFromSeed) and a stored
// device key, both raw Ed25519 private keys (64 bytes, or the 96-byte
// legacy any-sync form).
type KeyConfig struct {
	AccountKey []byte
	DeviceKey  []byte
}

type keyProvider struct{ account, device []byte }

func (p keyProvider) AccountKey(context.Context) ([]byte, error) { return slices.Clone(p.account), nil }
func (p keyProvider) DeviceKey(context.Context) ([]byte, error)  { return slices.Clone(p.device), nil }

// NewKeyProvider returns a Provider serving cfg's keys as given.
func NewKeyProvider(cfg KeyConfig) (Provider, error) {
	if err := validateRawEd25519Key("account key", cfg.AccountKey, true); err != nil {
		return nil, err
	}
	if err := validateRawEd25519Key("device key", cfg.DeviceKey, false); err != nil {
		return nil, err
	}
	return keyProvider{account: slices.Clone(cfg.AccountKey), device: slices.Clone(cfg.DeviceKey)}, nil
}

func validateRawEd25519Key(name string, raw []byte, isAccount bool) error {
	if len(raw) == 0 {
		return errors.New(name + " is required")
	}
	if _, err := crypto.UnmarshalEd25519PrivateKey(raw); err != nil {
		if isAccount && len(raw) == ed25519.SeedSize {
			return fmt.Errorf("%s must be a raw Ed25519 private key, got %d bytes; use AccountFromSeed for a 32-byte account seed", name, len(raw))
		}
		return fmt.Errorf("invalid %s (%d bytes): %w", name, len(raw), err)
	}
	return nil
}
