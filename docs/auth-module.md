# Auth Module

Package `auth` supplies the two private keys any-sync runs on. It knows
nothing about spaces, trees or sync.

```go
type Provider interface {
    AccountKey(ctx context.Context) ([]byte, error)
    DeviceKey(ctx context.Context) ([]byte, error)
}
```

`sdk.Open(ctx, cfg, provider)` decodes both keys before starting
any-sync; a provider error or an undecodable key fails `Open`. Keys are
raw Ed25519 private keys in any-sync's `PrivKey.Raw()` form: 64 bytes
(`seed ‖ pub`), or the 96-byte legacy any-sync form (`seed ‖ pub ‖ pub`)
validated via `crypto.UnmarshalEd25519PrivateKey`. A bare 32-byte seed
must be expanded via `auth.AccountFromSeed` before passing it to
`NewKeyProvider`.

| Key | Identity it yields | Used for |
|-----|--------------------|----------|
| Account key | account id (`A…`) | signing changes, ACL identity, deriving the tech space |
| Device key | peer id | transport identity, one per installation |

Two devices of one account share the account key and have different
device keys, so they have different peer ids. Every other key any-sync
uses (space read keys, symmetric keys) is derived from these two or
encrypted to the account key.

How a provider obtains the keys is its own concern: mnemonic
derivation, server-side auth or a hardware token all work as long as
the result is an Ed25519 key.

## Mnemonic derivation

1. BIP-39 mnemonic (12 words when generated) → 512-bit seed.
2. SLIP-10 master node at `m/44'/2046'/[index]'`.
3. Account key at `m/44'/2046'/[index]'/0'`.

The index selects the account: index 0 is anytype's,
`auth.DefaultAccountIndex` (1) is the `any` product's, so one phrase
yields a distinct account per product. Restoring an anytype-derived
account means passing index 0 explicitly. The index changes only the
account identity; every space the SDK derives, the tech space included,
uses `any.*` types regardless.

## Built-in providers

### `FileProvider`

`auth.NewFileProvider(FileProviderConfig{Path, Passkey, Mnemonic, AccountSeed, Index})`
keeps a JSON wallet file holding the device key and either a BIP-39
mnemonic (with its account index) or a 32-byte Ed25519 `AccountSeed`
(for a device paired without transferring the recovery phrase).

- **No file at `Path`:** creates one exclusively (`O_CREATE|O_EXCL`,
  mode `0600`, best-effort `fchmod(0600)` for restrictive umasks so
  filesystems that reject `chmod` still succeed, no `fsync`). Existing
  files and dangling symlinks at `Path` are never overwritten or deleted
  (creation through a dangling symlink or losing a concurrent creation
  race fails with `os.ErrExist`; after a race, retrying loads the
  winner's wallet). When `AccountSeed` is set (mutually exclusive with
  `Mnemonic` and non-zero `Index`), writes a seed-only wallet where
  `Mnemonic()` returns `""` and `AccountIndex()` returns `0`. Otherwise
  uses `Mnemonic` when set or generates a fresh 12-word phrase, pinning
  `Index` (must be `< 2^31`, the SLIP-10 hardened derivation limit;
  values `>= 2^31` are rejected upfront on every `NewFileProvider` call,
  even when a wallet already exists). The device key is always fresh.
  `Created()` reports true so the caller can show `Mnemonic()` once for
  backup when phrase-backed. If writing or closing the newly created
  file fails, `NewFileProvider` removes the file it created (joining any
  removal error into the returned error) so a subsequent retry can
  succeed. A process crash during `NewFileProvider` (between creating
  the file and finishing the write) or a failed cleanup removal can
  leave a 0-byte or partial file whose later opens fail with a
  `parse wallet:` error (such as `unexpected end of JSON input`); once
  `NewFileProvider` returns, an ordinary process crash cannot truncate
  the written bytes, whereas power loss or an OS crash before kernel
  writeback (no `fsync`) can still leave a missing or truncated file.
  Remove any partial or truncated file before recreating it (restore
  from the backup phrase, or re-pair if it was a seed-only wallet). Note
  that a second process opening `Path` during the brief first-creation
  write window can also observe a transient `parse wallet:` error, so
  retry after a short pause before concluding a partial file needs removal.
- **File exists:** loads it and reconciles any supplied credential:
  - No `Mnemonic` or `AccountSeed`: loads as-is (the stored index wins
    for phrase wallets).
  - `AccountSeed` set: must match the wallet's account seed (preserving
    the existing mnemonic if the wallet is phrase-backed); otherwise
    returns `ErrAccountSeedMismatch`.
  - `Mnemonic` set on a phrase wallet: phrase and `Index` must match,
    otherwise returns `ErrMnemonicMismatch`.
  - `Mnemonic` set on a seed-only wallet: derives the seed for
    `(Mnemonic, Index)`; if it matches the stored seed, upgrades the
    wallet file in place by opening the existing file directly,
    tightening permissions to `0600` (`fchmod`), and overwriting in place
    (shrinking only when shorter and restoring the prior seed-only bytes in
    place if the write fails, no `fsync`), keeping the existing device key,
    passkey encryption, and symlinks. If tightening permissions fails, the
    error is returned and the seed-only wallet is left untouched. An abrupt
    process kill mid-write or power loss shortly after `NewFileProvider`
    returns can still leave a damaged file whose next open fails with a
    non-sentinel `parse wallet:` error; delete that file and restore from
    the recovery phrase (generating a fresh device key). A mismatch
    returns `ErrMnemonicMismatch`.
- **Passkey:** when set, the payload is encrypted with AES-256-GCM
  keyed by PBKDF2-HMAC-SHA256 (600k iterations, 16-byte salt). Opening
  an encrypted wallet without a passkey returns `ErrPasskeyRequired`;
  a wrong passkey or corrupted `crypt` salt, nonce, or ciphertext
  returns `ErrWrongPasskey`.
- Caller-supplied credential errors return `ErrInvalidMnemonic` (bad
  phrase) or `ErrInvalidAccountSeed` (seed length != 32); truncated
  JSON, unsupported `kdf`, or corrupt stored payload fields (including
  out-of-range derivation indices) return non-sentinel parse errors at
  open time rather than blaming the caller.

Restoring from a mnemonic or pairing from an `AccountSeed` on a new
installation produces a new device key, and therefore a new device of
the same account.

### `MnemonicProvider`

`auth.NewMnemonicProvider(MnemonicConfig{Mnemonic, Index, DeviceKey})`
derives the account key from the phrase on the first `AccountKey` call
and returns `DeviceKey` as given. The caller owns device-key storage: generate it once with
`auth.GenerateDeviceKey`, keep it in secure storage, pass it on every
start.

### `KeyProvider`

`auth.NewKeyProvider(KeyConfig{AccountKey, DeviceKey})` serves keys the
host already holds, both required: an account key (from
`auth.DeriveAccount` or `auth.AccountFromSeed`) and the device key from
the host's secure storage. Both keys are validated via
`crypto.UnmarshalEd25519PrivateKey`; passing a 32-byte seed or malformed
96-byte key fails immediately.

### Helpers

- `auth.GenerateMnemonic()` returns a fresh 12-word phrase.
- `auth.AccountId(mnemonic, index)` returns the `A…` account id without
  touching disk or starting the SDK; it equals `SDK.Account().Id()` for
  the same wallet. Callers use it to address per-account storage before
  a wallet exists.
- `auth.DeriveAccount(mnemonic, index)` returns the account id and the
  raw account key from one derivation; the key is the bytes a provider
  built from that phrase returns from `AccountKey`. A host that needs
  the account id before it can build a provider (to locate the
  account's device key, for one) derives once with it and serves the
  key through `NewKeyProvider`.
- `auth.AccountFromSeed(seed)` expands a 32-byte Ed25519 account seed
  into the `A…` account id and 64-byte raw Ed25519 private key expected
  by `NewKeyProvider` and the SDK. Returns `ErrInvalidAccountSeed` if
  `len(seed) != 32`.

## Key encoding (StrKey)

Base58 with a version byte and CRC-16 checksum:

| Prefix | Version byte | Meaning |
|--------|--------------|---------|
| `A…` | `0x5b` | account address |
| `S…` | `0xff` | account seed |
| `D…` | `0x7d` | device seed |
| `N…` | `0xd3` | network address |

## any-sync sources

- `util/crypto/mnemonic.go` — mnemonic generation and key derivation
- `util/crypto/key.go` — `PrivKey` / `PubKey` / `SymKey`
- `util/strkey/` — StrKey encoding
- `commonspace/object/accountdata/accountdata.go` — `AccountKeys`
