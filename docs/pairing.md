# Pairing Package

Package `pairing` transfers a 32-byte Ed25519 account seed from an
existing account holder (`HolderSession`) to a joining device
(`JoinerSession`) over an ephemeral, relay-only `go-iroh` QUIC tunnel
authenticated with CPace PAKE over `ristretto255`. The BIP-39 recovery
phrase is never transmitted.

Either side may display the QR/token (`ModeDisplay`) while the other
scans (`ModeScan`); the cryptographic and approval flow is identical
after connection establishment.

## Token Format (`ANYPAIR1…`)

The binary payload is:

```
version(1B = 0x01) ‖ displayerRole(1B: 0x01=joiner, 0x02=holder)
  ‖ displayerID(32B) ‖ secret(16B) ‖ relayLen(1B) ‖ relayURL(relayLen B)
```

- **Canonical string:** `"ANYPAIR1"` followed by RFC 4648 unpadded
  uppercase Base32 of the raw bytes (~136 characters, fits QR
  Alphanumeric mode without padding).
- **Parsing (`ParsePayload`):** trims whitespace, parses
  case-insensitively, rejects `'='`, rejects trailing bytes
  (`len(raw) == 51 + relayLen`), verifies `displayerID` is a valid
  Ed25519 point, and verifies `relayURL` is already canonical.
- **Role check:** when `ParseOptions.CallerRole` is set and matches
  `DisplayerRole`, `ParsePayload` returns `ErrWrongRole`.
- **Relay URL normalization (`NormalizeRelayURL`) & allowlist:**
  lowercases scheme and host, rejects userinfo/query/fragment, requires
  `https` (or `http` only when `AllowInsecure` is true), enforces UTF-8
  length `1..255`, and strips a single trailing `/` so `https://host`
  and `https://host/` compare equal. When `ParseOptions.AllowedRelays`
  is non-nil, the payload relay URL must match a normalized entry in the
  list (`ErrBadPayload` otherwise).

## Relay-Only Transport

Both endpoints use fresh ephemeral Ed25519 keys and bind with:

- `WithoutIPTransports()` (no UDP socket, no local IP advertisement)
- `WithoutNetReport()` (single pinned relay per bind)
- `WithProxy(iroh.ProxyFromEnvironment)`
- `WithTransportConfig(&iroh.QUICTransportConfig{MaxIncomingStreams: 1})`
- Displayer only: `WithALPNs("anysync-pair/1")` (scanner binds without
  ALPNs so it cannot accept inbound connections)

### Failover & Admission

- **Displayer failover:** tries `RelayURLs` sequentially with a 4s cap
  per URL, watching `HomeRelayStatus()`. While another candidate URL
  remains, an immediate relay error (`LastError != nil`) shuts down the
  attempt and advances to the next URL; on the final URL (and on the
  scanner), transient errors keep retrying until connected or timed out.
  Returns `ErrRelayUnreachable` if none connect (`ErrDisabled` if empty).
- **Pre-proof admission:** the displayer accepts incoming connections
  under an atomic cap of 8 concurrent pre-`init` handshakes and a 5s
  pre-`init` deadline (`in.Refuse()` above cap). Frame 1 (max 256 bytes,
  `uint16be` length-prefixed JSON) must be `init {mac}` where:
  - `authKey = HKDF-SHA256(secret, salt = displayerID ‖ scannerID, info = "anysync-pair/1/auth")`
  - `mac = HMAC-SHA256(authKey, "anysync-pair/1/init" ‖ SHA-256(payloadRaw))`
  - An invalid `init` closes only that connection without claiming the
    session slot. Once the first valid scanner claims the slot, any
    subsequent valid scanner receives `abort{"reason":"busy"}` (`ErrBusy`).
- **Graceful close:** on terminal frames (`done` / `abort`), the sender
  flushes the frame, half-closes the stream, and waits up to 2s for
  `conn.Context().Done()` before closing the connection and shutting down
  the endpoint. The receiver calls `conn.CloseWithError(0, ...)` and
  allows a brief flush window (50ms) for `CONNECTION_CLOSE` before
  shutting down its endpoint.

## CPace PAKE & Wire Flow

Post-`init` frames are `uint16be`-prefixed JSON capped at 4096 bytes.
`abort` reasons belong to a closed enum: `rejected`, `wrong_code`,
`busy`, `expired`, `protocol_error`. Plain-text metadata fields (`PeerInfo`,
`Offer`, `peerId`) are validated with `ValidatePlainText` (valid UTF-8,
rune caps, no control characters, line separators, or Unicode bidi
overrides).

1. **`hello` (Joiner → Holder):** carries `PeerInfo{Name, OS, Version}`.
   Both sides hash the exact wire `hello` bytes into the session
   transcript:
   `th = SHA-256("anysync-pair/1/transcript" ‖ payloadRaw ‖ scannerID ‖ uint16be(len(hello)) ‖ hello)`.
2. **`code_ready` (Holder → Joiner, on `HolderSession.Approve()`):**
   holder draws an unbiased 6-digit ASCII code (leading zeros
   preserved), derives generator `G = ristretto255.SetUniformBytes(HKDF-SHA256(code, salt=th, info="anysync-pair/1/cpace-gen", 64))`
   (non-identity), draws non-zero scalar `rh`, and sends `yh = (rh * G).Bytes()`.
3. **`code_proof` (Joiner → Holder, on `JoinerSession.SubmitCode(code)`):**
   joiner decodes canonical non-identity `Yh`, computes `G(th, code)`,
   draws non-zero scalar `rj`, sets `Yj = rj * G` and `Z = rj * Yh`
   (non-identity), derives `isk = HKDF-Extract(Z ‖ Yh ‖ Yj, th)` and
   32-byte keys `JConfirm` (`anysync-pair/1/cpace-j`), `HConfirm`
   (`anysync-pair/1/cpace-h`), and `GrantKey`
   (`anysync-pair/1/cpace-grant`), and sends `code_proof {yj, tj = HMAC(JConfirm, "joiner-confirm")}`.
   Holder verifies `tj` in **one attempt**: a mismatch invokes
   `HolderConfig.OnWrongCode`, sends `abort{"wrong_code"}`, and burns
   the session (`ErrWrongCode`).
4. **`offer` (Holder → Joiner):** builds
   `offerInput = "anysync-pair/1/offer\x00" ‖ th ‖ Yh ‖ Yj ‖ len32be(accountId)‖accountId ‖ len32be(accountName)‖accountName ‖ len32be(networkId)‖networkId`,
   signs `offerInput` with `HolderConfig.SignKey`, computes
   `thMac = HMAC(HConfirm, offerInput)`, and sends `offer`.
   Joiner verifies `thMac` first (`ErrWrongCode` on mismatch), checks
   `NetworkId` and optional `JoinerConfig.CheckOffer`
   (`ErrNetworkMismatch`), then verifies the Ed25519 account signature
   against `offer.AccountId` (`ErrBadOffer`).
5. **`accept` (Joiner → Holder, on `JoinerSession.ConfirmOffer()`):**
   requests the sealed seed.
6. **`grant` (Holder → Joiner):** holder enforces at-most-one grant,
   marks `HolderStateGranted` with `KeySent = true` **before** writing
   `grant {sealedSeed = AES-256-GCM(GrantKey, nonce=0^12, seed=SignKey.Raw()[:32], aad=offerInput)}`.
   Joiner decrypts `sealedSeed` and verifies `auth.AccountFromSeed(seed)`
   matches `offer.AccountId` (`ErrBadOffer` otherwise) before entering
   `JoinerStateGranted`.
7. **`done` (Joiner → Holder, on `JoinerSession.Complete(peerId)`):**
   joiner claims the seed once via `TakeSeed()`, boots the account, and
   sends its new `peerId`.

## Lifecycles, Deadlines & Secret Hygiene

- **Joiner states:** `waiting` → `connected` → `awaiting_code` →
  `offered` → `granted` → `completed` (or `failed`).
- **Holder states:** `waiting` → `awaiting_approval` → `awaiting_code`
  → `awaiting_accept` → `granted` → `completed` (or `failed`).
- **Deadlines (`Timeouts`):** default 2 minutes per interactive step and
  10 minutes maximum session lifetime. `Snapshot().ExpiresAt` advances
  on every non-terminal state transition, capped at the overall session
  deadline. Expiry sends `abort{"expired"}` and ends in `failed` with
  `ErrExpired` (or `ErrGrantUnconfirmed` on holder after `granted`).
- **Post-grant accounting:** once holder enters `granted` (`KeySent == true`),
  any subsequent disconnect, abort, cancellation, malformed `done`, or
  step expiry ends in `HolderStateFailed` with `KeySent == true` and
  `ErrGrantUnconfirmed`, signaling that the seed already left the holder.
- **Seed & key zeroing:** `JoinerSnapshot` never exposes the seed.
  `TakeSeed()` returns a copy once, zeroes the session's buffer
  immediately, and returns `ErrAlreadyClaimed` on repeat calls. `Cancel()`,
  `Complete()`, and failure paths zero any unconsumed seed and CPace key
  material.
