package auth

import "context"

// Provider yields the two private keys any-sync needs to operate: the
// account key (identity, signing, encryption) and the device key
// (per-installation peer identity). How the keys are obtained
// (mnemonic derivation, server-side auth, hardware token) is the
// implementation's concern. The SDK does not persist keys — callers
// are responsible for secure storage.
//
// Both keys are raw Ed25519 private keys in any-sync's PrivKey.Raw()
// form (64 bytes: 32-byte seed followed by the 32-byte public key, or
// the 96-byte form any-sync also accepts). Expand a 32-byte seed with
// AccountFromSeed before passing it to KeyConfig.
type Provider interface {
	AccountKey(ctx context.Context) ([]byte, error)
	DeviceKey(ctx context.Context) ([]byte, error)
}

// DefaultAccountIndex is the account derivation index for `any`
// accounts. Index 0 is anytype's, so one seed phrase yields a distinct
// account per product. Callers restoring an anytype-derived (or
// pre-index-1 `any`) account pass 0 explicitly.
const DefaultAccountIndex uint32 = 1
