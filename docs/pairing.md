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
- **Parsing:** trims outer whitespace, requires strict printable ASCII
  (case-insensitive ASCII), rejects `'='` and non-canonical trailing
  Base32 bits, rejects trailing payload bytes (`len(raw) == 51 + relayLen`),
  verifies `displayerID` is a valid Ed25519 point, and verifies
  `relayURL` is already in normal form.
- **Role check:** if the token's `displayerRole` matches the caller's
  role (`StartJoiner` scanning a joiner token or `StartHolder` scanning
  a holder token), start fails with `ErrWrongRole`.
- **Relay URL normalization (`NormalizeRelayURL`) & allowlist:**
  lowercases scheme and ASCII host, strips trailing FQDN dots, omits
  empty and default ports (`:443` for `https`, `:80` for `http`),
  rejects userinfo/query/fragment, requires `https` (or `http` only when
  `AllowInsecure` is true), enforces UTF-8 length `1..255`, and strips
  trailing `/` characters into a single idempotent normal form. Both
  `ModeDisplay` and `ModeScan` require non-empty `RelayURLs`
  (`ErrDisabled` otherwise); `ModeScan` rejects any payload whose relay
  URL is not in the normalized `RelayURLs` allowlist (`ErrBadPayload`).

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
  Malformed entries in `RelayURLs` return a configuration error (not
  `ErrBadPayload`).
- **Pre-proof admission:** the displayer accepts incoming connections
  under an atomic cap of 8 concurrent pre-`init` handshakes and a 5s
  total deadline covering handshake, stream open, and reading the `init`
  frame (`in.Refuse()` above cap). Frame 1 (max 256 bytes,
  `uint16be` length-prefixed JSON) must be `init {mac}` where:
  - `authKey = HKDF-SHA256(secret, salt = displayerID ‖ scannerID, info = "anysync-pair/1/auth")`
  - `mac = HMAC-SHA256(authKey, "anysync-pair/1/init" ‖ SHA-256(payloadRaw))`
  - An invalid or timed-out `init` closes only that connection without
    claiming the session slot. The 8-slot cap bounds resource use rather
    than preventing starvation: a determined attacker that knows the
    displayer endpoint id can occupy all 8 pre-`init` slots while a
    token is displayed (even by reusing a single identity across
    concurrent connections). Connections arriving above the cap are
    refused immediately (`in.Refuse()`), and scanners retry transient
    cap refusals — both during `Start*` and if a refusal arrives right
    after the initial `init` write before any peer frame — within a 6s
    budget before returning `ErrBusy`; if the displayer vanishes without
    answering during redial, the scanner returns `ErrPeerDisconnected`
    rather than `ErrBusy`. Once the first valid scanner claims the slot,
    the displayer sends `ready` (`{"type":"ready"}`) before handing the
    stream to the session, dismisses idle pre-`init` connections
    immediately, and cuts remaining pre-claim handshakes after 1s;
    concurrent valid scanners that lose the slot race receive
    `abort{"reason":"busy"}` or `"busy"`, and post-claim dials that
    complete within the 1s handshake window are closed with `"busy"`
    (`ErrBusy`). Scanners await `ready` within a 5s admission bound so
    a dial racing displayer shutdown never idles out on the 30s QUIC
    idle timeout: if `ready` does not arrive within 5s (for example a
    link stall longer than 5s after `init`), the scanner closes the
    connection and fails with `ErrPeerDisconnected` (and on a downlink
    stall after the displayer already claimed the slot, the displayer's
    one-shot token is spent too).
- **Graceful close:** terminal state and secret zeroing are published
  before sending wire aborts. On terminal frames (`done` / `abort`), the
  sender writes the frame, half-closes the stream, and waits up to 2s
  for the peer's stream FIN or connection close before calling
  `CloseWithError`; the receiver half-closes its stream and closes the
  QUIC connection immediately after parsing the terminal frame so both
  unilateral and simultaneous endings settle in one RTT. When a
  displayer shuts down (unclaimed cancel/expiry, or after a claimed
  session ends), active peers and in-flight handshakes completing within
  the 1s shutdown handshake cap receive `"rejected"`, `"expired"`, or
  `"busy"` (`ErrRejected` / `ErrExpired` / `ErrBusy`), so a second
  scanner in mid-handshake when a claimed session ends still receives
  `"busy"` within 1 RTT; the accept loop stops, already-queued incoming
  connections are drained within a bounded 20ms window (refusing excess
  flood traffic above the 8-slot cap), the listener ALPN is cleared so
  dials arriving during the remaining ~50ms–1s drain/flush window fail
  TLS ALPN negotiation immediately (`ErrPeerDisconnected`), and queued
  close frames flush before endpoint shutdown (dials arriving after the
  endpoint has shut down time out after ~5s with `ErrPeerDisconnected`).
  `Cancel()` marks the session failed and zeroes secrets immediately,
  then waits for bounded peer notification and transport/endpoint
  teardown (up to ~2–4s when a peer or relay is unresponsive).

## CPace PAKE & Wire Flow

Post-`init` frames are `uint16be`-prefixed JSON capped at 4096 bytes
(oversize frames trigger `abort{"reason":"protocol_error"}`). `abort`
reasons belong to a closed enum: `rejected`, `wrong_code`, `busy`,
`expired`, `protocol_error`. Plain-text metadata fields (`PeerInfo`, `Offer`, `peerId`) are validated
with `ValidatePlainText` (valid UTF-8, rune caps, no control characters,
line separators, bidi overrides/isolates, disallowed Unicode format
characters, or invisible filler code points; safe joiners `ZWNJ`/`ZWJ`,
implicit directional marks `LRM`/`RLM`, and emoji subdivision-flag tags
are allowed). `PeerInfo.Name` and any non-empty `Offer.AccountName`
must contain visible graphic text (`ErrBadPeerInfo` / `ErrBadOffer`).
`HolderConfig.AccountName` is sanitized before advertising so accounts
with unusual profile names can still pair. Because `RLM` (`U+200F`) and
flag tag characters are permitted, client UIs should isolate `Peer.Name`
and `Offer.AccountName` (for example with Unicode `FSI`..`PDI`,
`U+2068`..`U+2069`) so directional marks cannot reorder surrounding
approval-prompt text or digits.

0. **`ready` (Displayer → Scanner):** sent once immediately after `init`
   claims the slot. Scanners reject any non-`abort` frame arriving before
   `ready` or a duplicate `ready` with `abort{"protocol_error"}`
   (`ErrProtocolError`); displayers reject any `ready` frame with
   `ErrProtocolError`.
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
   signs `offerInput` with `HolderConfig.SignKey` (a `SignKey.Sign` error
   sends `abort{"rejected"}` and fails the holder with `ErrRejected` and
   `KeySent = false`), computes
   `thMac = HMAC(HConfirm, offerInput)`, and sends `offer`.
   Joiner validates the offer strictly in order:
   1. `Offer.Validate()` (`ErrBadOffer`, `abort{"protocol_error"}`)
   2. `thMac` verification (`ErrWrongCode`, `abort{"wrong_code"}`)
   3. Ed25519 signature verification against decoded `offer.AccountId`
      (`ErrBadOffer`, `abort{"protocol_error"}`)
   4. `offer.NetworkId == JoinerConfig.NetworkId` (`ErrNetworkMismatch`,
      `abort{"rejected"}`) — `JoinerConfig.NetworkId` is required
   5. Optional `JoinerConfig.CheckOffer(offer)` (receives only a
      signature-verified `AccountId`; any returned error is stored as
      given and sends `abort{"rejected"}`).
5. **`accept` (Joiner → Holder, on `JoinerSession.ConfirmOffer()`):**
   requests the sealed seed.
6. **`grant` (Holder → Joiner):** holder reads `SignKey.Raw()[:32]` and
   seals the seed (a `SignKey.Raw` error sends `abort{"rejected"}` and
   fails the holder with `ErrRejected` and `KeySent = false`; `Cancel`
   and step expiry wait for an in-flight synchronous `SignKey` call to
   return), then checks cancellation and step deadline atomically before
   marking `HolderStateGranted` with `KeySent = true` and transmitting
   `grant {sealedSeed = AES-256-GCM(GrantKey, nonce=0^12, seed=SignKey.Raw()[:32], aad=offerInput)}`.
   Joiner decrypts `sealedSeed` and verifies `auth.AccountFromSeed(seed)`
   matches `offer.AccountId` (`ErrBadOffer` otherwise) before entering
   `JoinerStateGranted`.
7. **`done` (Joiner → Holder, on `JoinerSession.Complete(peerId)`):**
   joiner claims the seed once via `TakeSeed()`, boots the account, and
   calls `Complete(peerId)` (`ErrInvalidState` if `TakeSeed` was not
   called) or `Fail(err)` if local boot fails (recording `err` on the
   joiner snapshot and aborting the holder with `ErrGrantUnconfirmed`).
   `Complete` marks completion in progress under the session mutex
   before writing `done` (so a concurrent `Cancel` or `Fail` waits for
   the write rather than flipping the joiner to `failed`), then commits
   `JoinerStateCompleted` once the write succeeds; if writing `done`
   fails, `Complete` returns the error and transitions the joiner to
   `JoinerStateFailed`.

## Lifecycles, Callbacks, Deadlines & Secret Hygiene

- **Joiner states:** `waiting` → `connected` → `awaiting_code` →
  `offered` → `granted` → `completed` (or `failed`).
- **Holder states:** `waiting` → `awaiting_approval` → `awaiting_code`
  → `awaiting_accept` → `granted` → `completed` (or `failed`).
- **Callbacks:** `OnChange` runs asynchronously on a per-session
  serialized goroutine so callers may safely invoke any session method
  (including `Cancel`, `Approve`, `SubmitCode`, `ConfirmOffer`,
  `Complete`, `Fail`, and `Snapshot`) from `OnChange` without
  deadlocking or stalling timers. Signals are coalesced (always read
  `Snapshot()`), a callback already queued may run briefly after
  `Cancel()` returns, and closures referencing the variable assigned by
  `Start*` must synchronize access (e.g. `atomic.Pointer`). `OnGranted`
  (`func() error`) runs once synchronously on the session loop right
  after entering `JoinerStateGranted` (outside the session mutex,
  before reading any later frame or EOF); return a non-nil error to
  zero any unconsumed seed immediately, fail, and abort the session with
  that error. `CheckOffer` and `OnWrongCode` also run synchronously on
  the session loop. Keep synchronous hooks fast (step expiry and
  external `Cancel` wait until they return); a concurrent external
  `Cancel` may still transition the session to `failed` before
  `OnGranted` calls `TakeSeed`, so always check `TakeSeed`'s error.
  Never call mutating session methods (`Cancel`, `Fail`, `Complete`,
  `ConfirmOffer`, `SubmitCode`, `Approve`) from any synchronous hook:
  doing so permanently deadlocks the session goroutine and causes every
  subsequent `Cancel()` call to hang forever. `TakeSeed` and `Snapshot`
  are safe in `OnGranted`.
- **Deadlines (`Timeouts`):** default 2 minutes per interactive step and
  10 minutes maximum session lifetime. `Snapshot().ExpiresAt` advances
  on every non-terminal state transition, capped at the overall session
  deadline. Expiry immediately marks the session failed, clears secrets,
  and sends `abort{"expired"}` (`ErrExpired`, or `ErrGrantUnconfirmed`
  on holder after `granted`). Session commands (`Approve`, `SubmitCode`,
  `ConfirmOffer`, `TakeSeed`, `Complete`) invoked after a step or
  lifetime deadline has elapsed return `ErrInvalidState`.
- **Post-grant accounting:** once holder enters `granted` (`KeySent == true`,
  set immediately before writing `grant`),
  any subsequent write failure, disconnect, abort, cancellation,
  malformed `done`, or step expiry ends in `HolderStateFailed` with
  `KeySent == true` and `ErrGrantUnconfirmed`, signaling that the seed
  may have left the holder.
  If the holder cancels or the link drops while `done` is in flight, the
  joiner can honestly end in `JoinerStateCompleted` while the holder
  ends in `HolderStateFailed` (`ErrGrantUnconfirmed`, `KeySent == true`).
- **Seed & key zeroing:** `JoinerSnapshot` never exposes the seed.
  `TakeSeed()` returns a copy once, zeroes the session's buffer
  immediately, refuses expired/terminal sessions, and returns
  `ErrAlreadyClaimed` on repeat calls. Reaching a terminal state clears
  `Snapshot().Payload` and `HolderSnapshot.Code`, and zeroes any
  unconsumed seed, payload secret, CPace scalars, and derived keys.
