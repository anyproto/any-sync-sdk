package pairing

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tmc/go-iroh/relayserver"
)

func TestPayload_ScanWithoutConfiguredRelaysFailsClosed(t *testing.T) {
	var hits atomic.Int32
	attacker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		http.Error(w, "nope", http.StatusServiceUnavailable)
	}))
	defer attacker.Close()

	token, _, err := encodePayload(payload{
		displayerRole: roleHolder,
		displayerID:   testEndpointID(t),
		secret:        [16]byte{1},
		relayURL:      attacker.URL,
	}, true)
	require.NoError(t, err)

	for _, allowed := range [][]string{nil, {}} {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err = StartJoiner(ctx, JoinerConfig{
			Mode:          ModeScan,
			Payload:       token,
			RelayURLs:     allowed,
			AllowInsecure: true,
			Peer:          PeerInfo{Name: "Dev"},
			NetworkId:     "net-1",
		})
		cancel()
		require.ErrorIs(t, err, ErrDisabled)
		assert.Zero(t, hits.Load(), "attacker-named relay must not be contacted")

		priv, acc, _ := testAccountKey(t)
		jTok, _, err := encodePayload(payload{
			displayerRole: roleJoiner,
			displayerID:   testEndpointID(t),
			secret:        [16]byte{2},
			relayURL:      attacker.URL,
		}, true)
		require.NoError(t, err)
		ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
		_, err = StartHolder(ctx2, HolderConfig{
			Mode:          ModeScan,
			Payload:       jTok,
			RelayURLs:     allowed,
			AllowInsecure: true,
			SignKey:       priv,
			AccountId:     acc,
			NetworkId:     "net-1",
		})
		cancel2()
		require.ErrorIs(t, err, ErrDisabled)
		assert.Zero(t, hits.Load())
	}
}

func TestPayload_RelayURLCanonicalFormsAndAllowlistBypasses(t *testing.T) {
	id := testEndpointID(t)

	// Every token a displayer produces must parse with the same relay configured.
	for _, u := range []string{
		"https://relay.any.org//",
		"https://relay.any.org/a//",
		"https://relay.any.org/a%2F",
		"https://relay.any.org/a%20b",
		"https://relay.any.org:443",
		"https://relay.any.org:",
		"https://relay.any.org.",
	} {
		tok, out, err := encodePayload(payload{displayerRole: roleHolder, displayerID: id, relayURL: u}, false)
		require.NoError(t, err, "%q", u)
		_, err = parsePayload(tok, parseOptions{callerRole: roleJoiner, allowedRelays: []string{u}, enforceAllowlist: true})
		assert.NoError(t, err, "configured %q, encoded %q", u, out.relayURL)
	}

	// Equivalent relay URLs normalize to one canonical form.
	want, err := NormalizeRelayURL("https://relay.any.org", false)
	require.NoError(t, err)
	for _, u := range []string{
		"https://relay.any.org/",
		"https://relay.any.org//",
		"https://RELAY.any.org",
		"https://relay.any.org:443",
		"https://relay.any.org:443/",
		"https://relay.any.org:",
		"https://relay.any.org.",
		"https://relay.any.org#",
	} {
		got, err := NormalizeRelayURL(u, false)
		require.NoError(t, err, "%q", u)
		assert.Equal(t, want, got, "%q", u)
	}

	// HTTP default port :80 and IPv6 literals normalize idempotently.
	gotIPv6, err := NormalizeRelayURL("http://[::1]:80/a//", true)
	require.NoError(t, err)
	assert.Equal(t, "http://[::1]/a", gotIPv6)
	gotIPv6Again, err := NormalizeRelayURL(gotIPv6, true)
	require.NoError(t, err)
	assert.Equal(t, gotIPv6, gotIPv6Again)

	// Allowlist bypass attempts must fail.
	for _, u := range []string{
		"https://relay.any.org@evil.org",
		"https://evil.org/relay.any.org",
		"https://relay.any.org.evil.org",
		"https://evil.org#relay.any.org",
		"https://evil.org?x=relay.any.org",
		"http://relay.any.org",
		"https://relay.any.org/x",
		"https://relay.any.org\\.evil.org",
		"https://relay.any.org%2eevil.org",
		"HTTPS://relay.any.org",
		"https://relay.any.org/",
		"//relay.any.org",
		"https:relay.any.org",
	} {
		raw := append([]byte{1, 2}, id[:]...)
		raw = append(raw, make([]byte, 16)...)
		raw = append(raw, byte(len(u)))
		raw = append(raw, u...)
		_, err := parsePayload(PayloadPrefix+base32NoPad.EncodeToString(raw), parseOptions{
			callerRole:       roleJoiner,
			allowedRelays:    []string{"https://relay.any.org"},
			enforceAllowlist: true,
		})
		assert.Error(t, err, "%q", u)
	}

	// Non-canonical token text (embedded CRLF, non-zero trailing base32 bits, non-ASCII dotless-i) rejected.
	tok, _, err := encodePayload(payload{displayerRole: roleHolder, displayerID: id, relayURL: "https://relay.any.org"}, false)
	require.NoError(t, err)
	_, err = parsePayload(tok[:40]+"\r\n"+tok[40:], parseOptions{callerRole: roleJoiner})
	assert.ErrorIs(t, err, ErrBadPayload)

	const b32 = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567"
	last := strings.IndexByte(b32, tok[len(tok)-1])
	alt := tok[:len(tok)-1] + string(b32[last^1])
	_, err = parsePayload(alt, parseOptions{callerRole: roleJoiner})
	assert.ErrorIs(t, err, ErrBadPayload)

	if strings.Contains(tok, "I") {
		_, err = parsePayload(strings.ReplaceAll(tok, "I", "ı"), parseOptions{callerRole: roleJoiner})
		assert.ErrorIs(t, err, ErrBadPayload)
	}
}

func TestSession_OfferChecksOrderNetworkIdAndAccountNameSanitization(t *testing.T) {
	t.Run("check_offer_never_sees_unsigned_or_undecodable_account_id", func(t *testing.T) {
		f := testPipePair(t)
		seen := make(chan string, 1)
		j, err := startJoinerOnPipe(JoinerConfig{
			Peer:      PeerInfo{Name: "Dev"},
			NetworkId: "net-1",
			CheckOffer: func(o Offer) error {
				seen <- o.AccountId
				return nil
			},
		}, f.jConn, f.p, f.scannerID)
		require.NoError(t, err)
		defer j.Cancel()

		hello, err := readFramed(f.hConn, maxFrame)
		require.NoError(t, err)
		th := transcriptHash(f.p.raw, f.scannerID, hello)
		ch, err := newCPaceHolder(th, "111222")
		require.NoError(t, err)
		body, _ := json.Marshal(codeReadyMsg{Type: "code_ready", Yh: ch.yh})
		require.NoError(t, writeFramed(f.hConn, body))
		waitJoinerState(t, j, JoinerStateAwaitingCode, 2*time.Second)
		go func() { _ = j.SubmitCode("111222") }()
		frame, err := readFramed(f.hConn, maxFrame)
		require.NoError(t, err)
		var proof codeProofMsg
		require.NoError(t, json.Unmarshal(frame, &proof))
		keys, err := ch.finish(proof.Yj)
		require.NoError(t, err)

		offer := Offer{AccountId: "../../../../etc/cron.d", NetworkId: "net-1"}
		in := buildOfferInput(th, ch.yh, proof.Yj, offer)
		mac := computeHolderOfferMAC(keys.hConfirm, in)
		body, _ = json.Marshal(offerMsg{
			Type:      "offer",
			AccountId: offer.AccountId,
			NetworkId: offer.NetworkId,
			Sig:       nil,
			ThMac:     mac[:],
		})
		require.NoError(t, writeFramed(f.hConn, body))
		go drainConn(f.hConn)

		jFail := waitJoinerState(t, j, JoinerStateFailed, 3*time.Second)
		require.ErrorIs(t, jFail.Error, ErrBadOffer)
		select {
		case id := <-seen:
			require.Failf(t, "CheckOffer ran on unsigned accountId", "%q", id)
		default:
		}
	})

	t.Run("empty_joiner_network_id_rejected", func(t *testing.T) {
		f := testPipePair(t)
		_, err := startJoinerOnPipe(JoinerConfig{Peer: PeerInfo{Name: "Dev"}}, f.jConn, f.p, f.scannerID)
		require.Error(t, err)
	})

	t.Run("holder_sanitizes_unusual_account_name", func(t *testing.T) {
		priv, acc, _ := testAccountKey(t)
		f := testPipePair(t)
		trickyName := "Alice\u202e " + strings.Repeat("x", 150)
		h, err := startHolderOnPipe(HolderConfig{
			SignKey:     priv,
			AccountId:   acc,
			AccountName: trickyName,
			NetworkId:   "net-1",
		}, f.hConn, f.p, f.scannerID)
		require.NoError(t, err)
		defer h.Cancel()
		assert.NoError(t, ValidatePlainText(h.cfg.AccountName, MaxAccountNameRunes))
		assert.NotContains(t, h.cfg.AccountName, "\u202e")
	})
}

func TestSession_NoGrantAfterCancelOrDeadline(t *testing.T) {
	pipelinedJoiner := func(t *testing.T, conn net.Conn, p payload, scannerID [32]byte, approve func() string) bool {
		t.Helper()
		hello := []byte(`{"type":"hello","name":"Dev"}`)
		require.NoError(t, writeFramed(conn, hello))
		th := transcriptHash(p.raw, scannerID, hello)
		codeCh := make(chan string, 1)
		go func() { codeCh <- approve() }()
		frame, err := readFramed(conn, maxFrame)
		require.NoError(t, err)
		var ready codeReadyMsg
		require.NoError(t, json.Unmarshal(frame, &ready))
		res, err := cpaceJoinerExchange(th, <-codeCh, ready.Yh)
		require.NoError(t, err)
		proof, _ := json.Marshal(codeProofMsg{Type: "code_proof", Yj: res.yj, Tj: res.tj[:]})
		go func() {
			_ = writeFramed(conn, proof)
			_ = writeFramed(conn, []byte(`{"type":"accept"}`))
		}()
		for {
			frame, err := readFramed(conn, maxFrame)
			if err != nil {
				return false
			}
			if typ, _ := parseEnvelope(frame); typ == "grant" {
				return true
			}
		}
	}

	t.Run("concurrent_cancel_race", func(t *testing.T) {
		const rounds = 150
		after := 0
		for range rounds {
			priv, acc, _ := testAccountKey(t)
			f := testPipePair(t)
			h, err := startHolderOnPipe(HolderConfig{SignKey: priv, AccountId: acc, NetworkId: "net-1"}, f.hConn, f.p, f.scannerID)
			require.NoError(t, err)
			var keySentAtCancel atomic.Bool
			done := make(chan struct{})
			granted := pipelinedJoiner(t, f.jConn, f.p, f.scannerID, func() string {
				for h.Snapshot().State != HolderStateAwaitingApproval {
					time.Sleep(50 * time.Microsecond)
				}
				code, _ := h.Approve()
				go func() {
					defer close(done)
					for h.Snapshot().State == HolderStateAwaitingCode {
						runtime.Gosched()
					}
					h.finishFailed(ErrRejected)
					h.cancelOnce.Do(func() { close(h.cancelCh) })
					keySentAtCancel.Store(h.Snapshot().KeySent)
				}()
				return code
			})
			go drainConn(f.jConn)
			<-done
			h.Cancel()
			if !keySentAtCancel.Load() && (h.Snapshot().KeySent || granted) {
				after++
			}
			_ = f.jConn.Close()
		}
		assert.Zero(t, after, "sealed seed must never be sent after Cancel")
	})

	t.Run("tryMarkGranted_rejects_expired_and_cancelled", func(t *testing.T) {
		priv, acc, _ := testAccountKey(t)
		h := newHolderSession(HolderConfig{SignKey: priv, AccountId: acc, NetworkId: "net-1"}, time.Minute, time.Now().Add(time.Minute))
		h.state = HolderStateAwaitingAccept
		h.expiresAt = time.Now().Add(-time.Millisecond)
		assert.ErrorIs(t, h.tryMarkGranted(), ErrExpired)
		assert.False(t, h.Snapshot().KeySent)

		h.expiresAt = time.Now().Add(time.Minute)
		close(h.cancelCh)
		assert.ErrorIs(t, h.tryMarkGranted(), ErrRejected)
		assert.False(t, h.Snapshot().KeySent)
	})
}

func TestSession_LiveBridgedSessionsAndStateMachine(t *testing.T) {
	t.Run("live_mitm_bridge_fails", func(t *testing.T) {
		priv, acc, _ := testAccountKey(t)
		fA := testPipePair(t)
		fB := testPipePair(t)
		var wrong atomic.Int32
		h, err := startHolderOnPipe(HolderConfig{SignKey: priv, AccountId: acc, NetworkId: "net-1", OnWrongCode: func() { wrong.Add(1) }}, fA.hConn, fA.p, fA.scannerID)
		require.NoError(t, err)
		defer h.Cancel()
		j, err := startJoinerOnPipe(JoinerConfig{Peer: PeerInfo{Name: "Dev"}, NetworkId: "net-1"}, fB.jConn, fB.p, fB.scannerID)
		require.NoError(t, err)
		defer j.Cancel()

		bridge := func(from, to net.Conn) {
			for {
				frame, err := readFramed(from, maxFrame)
				if err != nil || writeFramed(to, frame) != nil {
					_ = to.Close()
					return
				}
			}
		}
		go bridge(fB.hConn, fA.jConn)
		go bridge(fA.jConn, fB.hConn)

		waitHolderState(t, h, HolderStateAwaitingApproval, 2*time.Second)
		code, err := h.Approve()
		require.NoError(t, err)
		waitJoinerState(t, j, JoinerStateAwaitingCode, 2*time.Second)
		require.NoError(t, j.SubmitCode(code))

		hs := waitHolderState(t, h, HolderStateFailed, 2*time.Second)
		require.ErrorIs(t, hs.Error, ErrWrongCode)
		assert.False(t, hs.KeySent)
		assert.Equal(t, int32(1), wrong.Load())

		js := waitJoinerState(t, j, JoinerStateFailed, 2*time.Second)
		require.ErrorIs(t, js.Error, ErrWrongCode)
	})

	t.Run("bad_cpace_shares", func(t *testing.T) {
		id := make([]byte, 32)
		nonCanon := slices.Repeat([]byte{0xff}, 32)
		for name, mk := range map[string]func([]byte) []byte{
			"identity":     func([]byte) []byte { return id },
			"noncanonical": func([]byte) []byte { return nonCanon },
			"short":        func(y []byte) []byte { return y[:31] },
			"long":         func(y []byte) []byte { return append(slices.Clone(y), 0) },
			"null":         func([]byte) []byte { return nil },
			"reflected":    func(y []byte) []byte { return y },
		} {
			t.Run(name, func(t *testing.T) {
				priv, acc, _ := testAccountKey(t)
				f := testPipePair(t)
				var wrong atomic.Int32
				h, err := startHolderOnPipe(HolderConfig{SignKey: priv, AccountId: acc, NetworkId: "net-1", OnWrongCode: func() { wrong.Add(1) }}, f.hConn, f.p, f.scannerID)
				require.NoError(t, err)
				defer h.Cancel()

				require.NoError(t, writeFramed(f.jConn, []byte(`{"type":"hello","name":"Dev"}`)))
				waitHolderState(t, h, HolderStateAwaitingApproval, time.Second)
				codeCh := make(chan error, 1)
				go func() { _, err := h.Approve(); codeCh <- err }()
				frame, err := readFramed(f.jConn, maxFrame)
				require.NoError(t, err)
				require.NoError(t, <-codeCh)
				var ready codeReadyMsg
				require.NoError(t, json.Unmarshal(frame, &ready))

				b, _ := json.Marshal(codeProofMsg{Type: "code_proof", Yj: mk(ready.Yh), Tj: make([]byte, 32)})
				require.NoError(t, writeFramed(f.jConn, b))
				go drainConn(f.jConn)

				s := waitHolderState(t, h, HolderStateFailed, 3*time.Second)
				if name == "reflected" {
					require.ErrorIs(t, s.Error, ErrWrongCode)
					assert.Equal(t, int32(1), wrong.Load())
				} else {
					require.ErrorIs(t, s.Error, ErrProtocolError)
					assert.Zero(t, wrong.Load())
				}
			})
		}
	})

	t.Run("random_peer_frame_ordering", func(t *testing.T) {
		rng := rand.New(rand.NewPCG(1, 2))
		grants := 0
		for range 120 {
			knowsCode := rng.IntN(2) == 0
			priv, acc, _ := testAccountKey(t)
			f := testPipePair(t)
			var wrong atomic.Int32
			h, err := startHolderOnPipe(HolderConfig{SignKey: priv, AccountId: acc, NetworkId: "net-1", OnWrongCode: func() { wrong.Add(1) }}, f.hConn, f.p, f.scannerID)
			require.NoError(t, err)

			inCh := make(chan []byte, 16)
			var (
				outTypes []string
				sawGrant atomic.Bool
			)
			collectDone := make(chan struct{})
			go func() {
				defer close(collectDone)
				defer close(inCh)
				for {
					fr, err := readFramed(f.jConn, maxFrame)
					if err != nil {
						return
					}
					typ, _ := parseEnvelope(fr)
					outTypes = append(outTypes, typ)
					if typ == "grant" {
						sawGrant.Store(true)
					}
					inCh <- fr
				}
			}()

			hello := []byte(`{"type":"hello","name":"Dev"}`)
			th := transcriptHash(f.p.raw, f.scannerID, hello)
			require.NoError(t, writeFramed(f.jConn, hello))

			var sent []string
			send := func(typ string, body []byte) bool {
				_ = f.jConn.SetWriteDeadline(time.Now().Add(200 * time.Millisecond))
				if writeFramed(f.jConn, body) != nil {
					return false
				}
				sent = append(sent, typ)
				return true
			}

			preApprove := rng.IntN(4) == 0
			var ready codeReadyMsg
			code := ""
			if !preApprove {
				waitHolderState(t, h, HolderStateAwaitingApproval, time.Second)
				code, err = h.Approve()
				require.NoError(t, err)
				require.NoError(t, json.Unmarshal(<-inCh, &ready))
			}

			makeProof := func(good bool) []byte {
				c := code
				if !good || c == "" {
					c = "123456"
					if code == c {
						c = "123457"
					}
				}
				yh := ready.Yh
				if yh == nil {
					ch, _ := newCPaceHolder(th, c)
					yh = ch.yh
				}
				res, err := cpaceJoinerExchange(th, c, yh)
				require.NoError(t, err)
				b, _ := json.Marshal(codeProofMsg{Type: "code_proof", Yj: res.yj, Tj: res.tj[:]})
				return b
			}

			goodProof := false
			for range 1 + rng.IntN(5) {
				ok := true
				switch rng.IntN(9) {
				case 0, 1, 2:
					if len(sent) == 0 && knowsCode && code != "" {
						goodProof = true
					}
					ok = send("code_proof", makeProof(knowsCode))
				case 3, 4, 5:
					ok = send("accept", []byte(`{"type":"accept"}`))
				case 6:
					ok = send("done", []byte(`{"type":"done","peerId":"x"}`))
				case 7:
					ok = send("hello", hello)
				case 8:
					typ := []string{"init", "grant", "offer", "code_ready", "nope"}[rng.IntN(5)]
					ok = send(typ, []byte(`{"type":"`+typ+`"}`))
				}
				if !ok {
					break
				}
			}
			legal := goodProof && len(sent) >= 2 && sent[0] == "code_proof" && sent[1] == "accept"
			if legal {
				deadline := time.Now().Add(500 * time.Millisecond)
				for time.Now().Before(deadline) {
					if sawGrant.Load() || h.Snapshot().State.Terminal() {
						break
					}
					time.Sleep(time.Millisecond)
				}
			}
			_ = f.jConn.Close()
			h.Cancel()
			<-collectDone

			grantCount := 0
			for _, typ := range outTypes {
				if typ == "grant" {
					grantCount++
				}
			}
			if grantCount > 0 {
				grants++
				require.True(t, legal, "illegal grant: sent=%v", sent)
				require.Equal(t, 1, grantCount)
				require.True(t, h.Snapshot().KeySent)
			}
			if !goodProof {
				require.NotContains(t, outTypes, "offer")
			}
			assert.LessOrEqual(t, wrong.Load(), int32(1))
			assert.False(t, wrong.Load() == 1 && (preApprove || goodProof))
		}
		assert.Positive(t, grants)
	})
}

func TestTransport_ImmediateTerminalTakeSeedAndCallbackReentrancy(t *testing.T) {
	srv := startTestRelay(t)

	t.Run("take_seed_fails_immediately_after_cancel_with_frozen_peer", func(t *testing.T) {
		origCloseWait := gracefulCloseWait
		gracefulCloseWait = 400 * time.Millisecond
		t.Cleanup(func() { gracefulCloseWait = origCloseWait })

		px := startProxy(t, srv.URL, 0)
		r := startRig(t, px.url(), false, Timeouts{})
		r.advance(t, "granted")
		px.freeze(0)

		go r.j.Cancel()
		time.Sleep(80 * time.Millisecond)
		snap := r.j.Snapshot()
		assert.Equal(t, JoinerStateFailed, snap.State)
		assert.Empty(t, snap.Payload)
		_, seed, err := r.j.TakeSeed()
		assert.Error(t, err)
		assert.Empty(t, seed)
		r.j.Cancel()
		r.h.Cancel()
	})

	t.Run("take_seed_fails_immediately_after_expiry_with_frozen_peer", func(t *testing.T) {
		origCloseWait := gracefulCloseWait
		gracefulCloseWait = 400 * time.Millisecond
		t.Cleanup(func() { gracefulCloseWait = origCloseWait })

		px := startProxy(t, srv.URL, 0)
		r := startRig(t, px.url(), false, Timeouts{StepTTL: 300 * time.Millisecond, MaxLifetime: time.Minute})
		r.advance(t, "granted")
		px.freeze(0)

		time.Sleep(time.Until(r.j.Snapshot().ExpiresAt) + 80*time.Millisecond)
		snap := r.j.Snapshot()
		assert.Equal(t, JoinerStateFailed, snap.State)
		_, seed, err := r.j.TakeSeed()
		assert.Error(t, err)
		assert.Empty(t, seed)
		r.j.Cancel()
		r.h.Cancel()
	})

	t.Run("simultaneous_cancel_and_expiry_fast_fin", func(t *testing.T) {
		r := startRig(t, srv.URL, false, Timeouts{})
		r.advance(t, "awaiting_code")
		start := time.Now()
		var wg sync.WaitGroup
		wg.Go(r.h.Cancel)
		wg.Go(r.j.Cancel)
		wg.Wait()
		assert.Less(t, time.Since(start), 1200*time.Millisecond)

		r2 := startRig(t, srv.URL, false, Timeouts{StepTTL: 300 * time.Millisecond, MaxLifetime: 5 * time.Second})
		r2.advance(t, "awaiting_code")
		exp := r2.h.Snapshot().ExpiresAt
		<-r2.h.doneCh
		<-r2.j.doneCh
		assert.Less(t, time.Since(exp), 1200*time.Millisecond)
		assert.ErrorIs(t, r2.h.Snapshot().Error, ErrExpired)
		assert.ErrorIs(t, r2.j.Snapshot().Error, ErrExpired)
	})

	t.Run("reentrant_callbacks_never_deadlock", func(t *testing.T) {
		for _, call := range []string{"Cancel", "Approve", "Snapshot"} {
			t.Run(call, func(t *testing.T) {
				priv, acc, _ := testAccountKey(t)
				ctx := context.Background()
				var hp atomic.Pointer[HolderSession]
				returned := make(chan struct{})
				var once sync.Once
				cfg := HolderConfig{
					Mode:          ModeDisplay,
					RelayURLs:     []string{srv.URL},
					AllowInsecure: true,
					SignKey:       priv,
					AccountId:     acc,
					NetworkId:     "n",
					OnChange: func() {
						s := hp.Load()
						if s == nil || s.Snapshot().State != HolderStateAwaitingApproval {
							return
						}
						once.Do(func() {
							switch call {
							case "Cancel":
								s.Cancel()
							case "Approve":
								_, _ = s.Approve()
							}
							close(returned)
						})
					},
				}
				hs, err := StartHolder(ctx, cfg)
				require.NoError(t, err)
				hp.Store(hs)
				defer hs.Cancel()

				j, err := StartJoiner(ctx, JoinerConfig{
					Mode:          ModeScan,
					Payload:       hs.Snapshot().Payload,
					RelayURLs:     []string{srv.URL},
					AllowInsecure: true,
					Peer:          PeerInfo{Name: "x"},
					NetworkId:     "n",
				})
				require.NoError(t, err)
				defer j.Cancel()

				select {
				case <-returned:
				case <-time.After(4 * time.Second):
					require.Failf(t, "callback deadlocked", "%s from OnChange", call)
				}
			})
		}
	})
}

func TestTransport_AdmissionCancelRaceOversizeAndDialErrors(t *testing.T) {
	srv := startTestRelay(t)

	t.Run("buffered_winner_notified_fast_on_displayer_cancel", func(t *testing.T) {
		ctx := context.Background()
		db, err := bindDisplayer(ctx, roleHolder, []string{srv.URL}, true)
		require.NoError(t, err)
		d, err := dialDisplayer(ctx, db.payload, true)
		require.NoError(t, err)
		defer d.tr.abortNow()

		require.Eventually(t, func() bool { return len(db.winnerCh) == 1 }, 3*time.Second, time.Millisecond)
		start := time.Now()
		db.shutdown(abortRejected)
		select {
		case <-d.tr.(*irohTransport).conn.Context().Done():
		case <-time.After(5 * time.Second):
			require.FailNow(t, "buffered winner never notified")
		}
		assert.Less(t, time.Since(start), 2*time.Second)
	})

	t.Run("displayer_cancel_during_scan_reaches_scanner_fast", func(t *testing.T) {
		const delay = 15 * time.Millisecond
		pxURL := startProxy(t, srv.URL, delay).url()
		var (
			mu    sync.Mutex
			wg    sync.WaitGroup
			slow  int
			wrong int
		)
		for range 12 {
			wg.Go(func() {
				priv, acc, _ := testAccountKey(t)
				ctx := context.Background()
				h, err := StartHolder(ctx, HolderConfig{
					Mode:          ModeDisplay,
					RelayURLs:     []string{pxURL},
					AllowInsecure: true,
					SignKey:       priv,
					AccountId:     acc,
					NetworkId:     "n",
				})
				if err != nil {
					return
				}
				payload := h.Snapshot().Payload
				go func() {
					time.Sleep(5*delay + time.Duration(rand.Int64N(int64(10*delay))))
					h.Cancel()
				}()
				j, err := StartJoiner(ctx, JoinerConfig{
					Mode:          ModeScan,
					Payload:       payload,
					RelayURLs:     []string{pxURL},
					AllowInsecure: true,
					Peer:          PeerInfo{Name: "x"},
					NetworkId:     "n",
				})
				<-h.doneCh
				if err != nil {
					if err == ErrBusy {
						mu.Lock()
						wrong++
						mu.Unlock()
					}
					return
				}
				start := time.Now()
				<-j.doneCh
				if time.Since(start) > 3*time.Second {
					mu.Lock()
					slow++
					mu.Unlock()
				}
				if j.Snapshot().Error == ErrBusy {
					mu.Lock()
					wrong++
					mu.Unlock()
				}
			})
		}
		wg.Wait()
		assert.Zero(t, slow)
		assert.Zero(t, wrong, "cancelled displayer must never report ErrBusy")
	})

	t.Run("oversize_frame_sends_abort_protocol_error", func(t *testing.T) {
		priv, acc, _ := testAccountKey(t)
		ctx := context.Background()
		h, err := StartHolder(ctx, HolderConfig{
			Mode:          ModeDisplay,
			RelayURLs:     []string{srv.URL},
			AllowInsecure: true,
			SignKey:       priv,
			AccountId:     acc,
			NetworkId:     "n",
		})
		require.NoError(t, err)
		defer h.Cancel()

		p, err := parsePayload(h.Snapshot().Payload, parseOptions{allowInsecure: true})
		require.NoError(t, err)
		d, err := dialDisplayer(ctx, p, true)
		require.NoError(t, err)
		defer d.tr.abortNow()

		tr := d.tr.(*irohTransport)
		_, err = tr.stream.Write([]byte{0xff, 0xff, '{'})
		require.NoError(t, err)
		f, err := tr.readFrame(maxFrame)
		require.NoError(t, err)
		assert.Equal(t, string(marshalAbort(abortProtocolError)), string(f))
		waitHolderState(t, h, HolderStateFailed, 2*time.Second)
		assert.ErrorIs(t, h.Snapshot().Error, ErrProtocolError)
	})

	t.Run("dial_after_slot_claimed_refused_immediately", func(t *testing.T) {
		ctx := context.Background()
		db, err := bindDisplayer(ctx, roleHolder, []string{srv.URL}, true)
		require.NoError(t, err)
		defer db.shutdown(abortRejected)

		d, err := dialDisplayer(ctx, db.payload, true)
		require.NoError(t, err)
		defer d.tr.abortNow()
		w := <-db.winnerCh
		defer w.tr.abortNow()

		ep, addr := rawScanner(t, ctx, db.payload)
		defer shutdownEndpoint(ep)
		start := time.Now()
		c, err := ep.Connect(ctx, addr, ALPN)
		if err == nil {
			select {
			case <-c.Context().Done():
			case <-time.After(3 * time.Second):
				require.FailNow(t, "stranger connection after claim was not refused")
			}
		}
		assert.Less(t, time.Since(start), time.Second)
	})

	t.Run("scanner_retries_cap_full_and_reports_busy_when_sustained", func(t *testing.T) {
		origPreInit := preInitTimeout
		origPostInit := postHandshakeInitTimeout
		origBudget := admissionRetryBudget
		origDelay := admissionRetryDelay
		preInitTimeout = 500 * time.Millisecond
		postHandshakeInitTimeout = 500 * time.Millisecond
		admissionRetryBudget = 1500 * time.Millisecond
		admissionRetryDelay = 50 * time.Millisecond
		t.Cleanup(func() {
			preInitTimeout = origPreInit
			postHandshakeInitTimeout = origPostInit
			admissionRetryBudget = origBudget
			admissionRetryDelay = origDelay
		})

		priv, acc, _ := testAccountKey(t)
		ctx := context.Background()
		h, err := StartHolder(ctx, HolderConfig{
			Mode:          ModeDisplay,
			RelayURLs:     []string{srv.URL},
			AllowInsecure: true,
			SignKey:       priv,
			AccountId:     acc,
			NetworkId:     "n",
		})
		require.NoError(t, err)
		defer h.Cancel()

		p, err := parsePayload(h.Snapshot().Payload, parseOptions{allowInsecure: true})
		require.NoError(t, err)
		for range maxPreProofInFlight {
			ep, addr := rawScanner(t, ctx, p)
			defer shutdownEndpoint(ep)
			_, err := ep.Connect(ctx, addr, ALPN)
			require.NoError(t, err)
		}

		// Non-renewing stalled strangers time out at preInitTimeout; retry gets in.
		j, err := StartJoiner(ctx, JoinerConfig{
			Mode:          ModeScan,
			Payload:       h.Snapshot().Payload,
			RelayURLs:     []string{srv.URL},
			AllowInsecure: true,
			Peer:          PeerInfo{Name: "Legit"},
			NetworkId:     "n",
		})
		require.NoError(t, err)
		defer j.Cancel()
		waitHolderState(t, h, HolderStateAwaitingApproval, 3*time.Second)

		// Once claimed, another scanner gets ErrBusy immediately without retrying.
		start := time.Now()
		j2, err := StartJoiner(ctx, JoinerConfig{
			Mode:          ModeScan,
			Payload:       h.Snapshot().Payload,
			RelayURLs:     []string{srv.URL},
			AllowInsecure: true,
			Peer:          PeerInfo{Name: "Second"},
			NetworkId:     "n",
		})
		if err != nil {
			assert.ErrorIs(t, err, ErrBusy)
		} else {
			defer j2.Cancel()
			<-j2.doneCh
			assert.ErrorIs(t, j2.Snapshot().Error, ErrBusy)
		}
		assert.Less(t, time.Since(start), time.Second)

		// Sustained cap full longer than admissionRetryBudget returns ErrBusy.
		preInitTimeout = 2 * time.Second
		postHandshakeInitTimeout = 2 * time.Second
		admissionRetryBudget = 350 * time.Millisecond
		h3, err := StartHolder(ctx, HolderConfig{
			Mode:          ModeDisplay,
			RelayURLs:     []string{srv.URL},
			AllowInsecure: true,
			SignKey:       priv,
			AccountId:     acc,
			NetworkId:     "n",
		})
		require.NoError(t, err)
		defer h3.Cancel()
		p3, err := parsePayload(h3.Snapshot().Payload, parseOptions{allowInsecure: true})
		require.NoError(t, err)
		for range maxPreProofInFlight {
			ep, addr := rawScanner(t, ctx, p3)
			defer shutdownEndpoint(ep)
			_, err := ep.Connect(ctx, addr, ALPN)
			require.NoError(t, err)
		}
		j3, err := StartJoiner(ctx, JoinerConfig{
			Mode:          ModeScan,
			Payload:       h3.Snapshot().Payload,
			RelayURLs:     []string{srv.URL},
			AllowInsecure: true,
			Peer:          PeerInfo{Name: "Starved"},
			NetworkId:     "n",
		})
		if err != nil {
			assert.ErrorIs(t, err, ErrBusy)
		} else {
			defer j3.Cancel()
			<-j3.doneCh
			assert.ErrorIs(t, j3.Snapshot().Error, ErrBusy)
		}
	})

	t.Run("stale_token_returns_peer_disconnected_without_leaking_endpoint_id", func(t *testing.T) {
		ctx := context.Background()
		db, err := bindDisplayer(ctx, roleHolder, []string{srv.URL}, true)
		require.NoError(t, err)
		epHex := hex.EncodeToString(db.payload.displayerID[:])
		tok := db.encoded
		db.shutdown(abortRejected)

		dialCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		_, err = StartJoiner(dialCtx, JoinerConfig{
			Mode:          ModeScan,
			Payload:       tok,
			RelayURLs:     []string{srv.URL},
			AllowInsecure: true,
			Peer:          PeerInfo{Name: "Dev"},
			NetworkId:     "n",
		})
		require.ErrorIs(t, err, ErrPeerDisconnected)
		assert.NotContains(t, err.Error(), epHex)
	})

	t.Run("pre_init_deadline_is_total", func(t *testing.T) {
		origPreInit := preInitTimeout
		preInitTimeout = 600 * time.Millisecond
		t.Cleanup(func() { preInitTimeout = origPreInit })

		ctx := context.Background()
		db, err := bindDisplayer(ctx, roleHolder, []string{srv.URL}, true)
		require.NoError(t, err)
		defer db.shutdown(abortRejected)

		ep, addr := rawScanner(t, ctx, db.payload)
		defer shutdownEndpoint(ep)
		start := time.Now()
		conn, err := ep.Connect(ctx, addr, ALPN)
		require.NoError(t, err)
		time.Sleep(450 * time.Millisecond)
		st, err := conn.OpenStreamSync(ctx)
		if err == nil {
			_, _ = st.Write([]byte{0})
		}
		select {
		case <-conn.Context().Done():
		case <-time.After(2 * time.Second):
			require.FailNow(t, "pre-init connection exceeded total deadline")
		}
		assert.Less(t, time.Since(start), 1200*time.Millisecond)
	})

	t.Run("last_relay_recovers_from_transient_503", func(t *testing.T) {
		realRelay := relayserver.New()
		var hits atomic.Int32
		flaky := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if hits.Add(1) <= 2 {
				http.Error(w, "warming up", http.StatusServiceUnavailable)
				return
			}
			realRelay.ServeHTTP(w, r)
		}))
		defer flaky.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		j, err := StartJoiner(ctx, JoinerConfig{
			Mode:          ModeDisplay,
			RelayURLs:     []string{flaky.URL},
			AllowInsecure: true,
			Peer:          PeerInfo{Name: "Dev"},
			NetworkId:     "n",
		})
		require.NoError(t, err)
		j.Cancel()
		assert.GreaterOrEqual(t, hits.Load(), int32(3))
	})

	t.Run("no_goroutine_leaks_on_complete_and_cancel", func(t *testing.T) {
		runOnce := func() {
			r := startRig(t, srv.URL, false, Timeouts{})
			r.advance(t, "granted")
			_, _, err := r.j.TakeSeed()
			require.NoError(t, err)
			require.NoError(t, r.j.Complete("peer-1"))
			<-r.h.doneCh
		}
		runOnce() // warm up
		settleGoroutines(0, 200*time.Millisecond)
		http.DefaultClient.CloseIdleConnections()
		base := runtime.NumGoroutine()
		for range 3 {
			runOnce()
		}
		assert.LessOrEqual(t, settleGoroutines(base, 5*time.Second), 0)
	})
}

func TestSession_OutOfOrderGuardsCompleteApproveAndOnGranted(t *testing.T) {
	readWithDeadline := func(t *testing.T, c net.Conn) []byte {
		t.Helper()
		require.NoError(t, c.SetReadDeadline(time.Now().Add(2*time.Second)))
		defer func() { _ = c.SetReadDeadline(time.Time{}) }()
		f, err := readFramed(c, maxFrame)
		require.NoError(t, err)
		return f
	}

	t.Run("offer_before_code_and_grant_before_accept_refused", func(t *testing.T) {
		for _, early := range []string{"offer", "grant"} {
			t.Run(early, func(t *testing.T) {
				priv, acc, seed := testAccountKey(t)
				f := testPipePair(t)
				j, err := startJoinerOnPipe(JoinerConfig{Peer: PeerInfo{Name: "Dev"}, NetworkId: "n"}, f.jConn, f.p, f.scannerID)
				require.NoError(t, err)
				defer j.Cancel()

				hello := readWithDeadline(t, f.hConn)
				th := transcriptHash(f.p.raw, f.scannerID, hello)
				ch, err := newCPaceHolder(th, "111222")
				require.NoError(t, err)
				b, _ := json.Marshal(codeReadyMsg{Type: "code_ready", Yh: ch.yh})
				require.NoError(t, writeFramed(f.hConn, b))
				waitJoinerState(t, j, JoinerStateAwaitingCode, time.Second)

				var (
					yj   []byte
					keys cpaceKeys
				)
				if early == "grant" {
					go func() { _ = j.SubmitCode("111222") }()
					proofFrame := readWithDeadline(t, f.hConn)
					var proof codeProofMsg
					require.NoError(t, json.Unmarshal(proofFrame, &proof))
					yj = proof.Yj
					keys, err = ch.finish(proof.Yj)
					require.NoError(t, err)
					// Repeat SubmitCode must fail with ErrInvalidState.
					assert.ErrorIs(t, j.SubmitCode("333444"), ErrInvalidState)
				}

				offer := Offer{AccountId: acc, NetworkId: "n"}
				in := buildOfferInput(th, ch.yh, yj, offer)
				sig, err := signOffer(priv, in)
				require.NoError(t, err)
				mac := computeHolderOfferMAC(keys.hConfirm, in)
				ob, _ := json.Marshal(offerMsg{Type: "offer", AccountId: acc, NetworkId: "n", Sig: sig, ThMac: mac[:]})
				require.NoError(t, writeFramed(f.hConn, ob))

				if early == "grant" {
					waitJoinerState(t, j, JoinerStateOffered, time.Second)
					sealed, err := sealSeed(keys.grantKey, seed, in)
					require.NoError(t, err)
					gb, _ := json.Marshal(grantMsg{Type: "grant", SealedSeed: sealed})
					require.NoError(t, writeFramed(f.hConn, gb))
				}

				go drainConn(f.hConn)
				assert.ErrorIs(t, waitJoinerState(t, j, JoinerStateFailed, 2*time.Second).Error, ErrProtocolError)
			})
		}
	})

	t.Run("holder_out_of_state_and_double_approve", func(t *testing.T) {
		priv, acc, _ := testAccountKey(t)
		f := testPipePair(t)
		h, err := startHolderOnPipe(HolderConfig{SignKey: priv, AccountId: acc, NetworkId: "n"}, f.hConn, f.p, f.scannerID)
		require.NoError(t, err)
		defer h.Cancel()

		require.NoError(t, writeFramed(f.jConn, []byte(`{"type":"hello","name":"Dev"}`)))
		waitHolderState(t, h, HolderStateAwaitingApproval, time.Second)
		go drainConn(f.jConn)
		code, err := h.Approve()
		require.NoError(t, err)
		_, err = h.Approve()
		require.ErrorIs(t, err, ErrInvalidState)
		assert.Equal(t, code, h.Snapshot().Code)
	})

	t.Run("complete_and_approve_agree_across_both_ends_on_concurrent_cancel", func(t *testing.T) {
		priv, acc, _ := testAccountKey(t)
		for range 30 {
			f := testPipePair(t)
			h, err := startHolderOnPipe(HolderConfig{SignKey: priv, AccountId: acc, NetworkId: "n"}, f.hConn, f.p, f.scannerID)
			require.NoError(t, err)
			j, err := startJoinerOnPipe(JoinerConfig{Peer: PeerInfo{Name: "Dev"}, NetworkId: "n"}, f.jConn, f.p, f.scannerID)
			require.NoError(t, err)

			waitHolderState(t, h, HolderStateAwaitingApproval, 2*time.Second)
			code, err := h.Approve()
			require.NoError(t, err)
			waitJoinerState(t, j, JoinerStateAwaitingCode, 2*time.Second)
			require.NoError(t, j.SubmitCode(code))
			waitJoinerState(t, j, JoinerStateOffered, 2*time.Second)
			require.NoError(t, j.ConfirmOffer())
			waitJoinerState(t, j, JoinerStateGranted, 2*time.Second)
			_, _, err = j.TakeSeed()
			require.NoError(t, err)

			var wg sync.WaitGroup
			var compErr error
			wg.Go(func() { compErr = j.Complete("peer-1") })
			wg.Go(func() { j.Cancel() })
			wg.Wait()
			<-h.doneCh
			js, hs := j.Snapshot(), h.Snapshot()
			assert.Equal(t, compErr == nil, js.State == JoinerStateCompleted)
			assert.Equal(t, js.State == JoinerStateCompleted, hs.State == HolderStateCompleted)
			h.Cancel()
		}

		// Approve concurrent with Cancel never returns a code with nil error.
		f2 := testPipePair(t)
		h, err := startHolderOnPipe(HolderConfig{SignKey: priv, AccountId: acc, NetworkId: "n"}, f2.hConn, f2.p, f2.scannerID)
		require.NoError(t, err)
		require.NoError(t, writeFramed(f2.jConn, []byte(`{"type":"hello","name":"Dev"}`)))
		waitHolderState(t, h, HolderStateAwaitingApproval, time.Second)
		appRes := make(chan holderApproveReply, 1)
		go func() {
			code, err := h.Approve()
			appRes <- holderApproveReply{code: code, err: err}
		}()
		time.Sleep(15 * time.Millisecond)
		go h.Cancel()
		waitHolderState(t, h, HolderStateFailed, time.Second)
		go drainConn(f2.jConn)
		res := <-appRes
		assert.Equal(t, res.err != nil, res.code == "")
	})

	t.Run("check_offer_past_step_deadline_expires_immediately", func(t *testing.T) {
		priv, acc, _ := testAccountKey(t)
		f := testPipePair(t)
		var sawOffered atomic.Bool
		var jp atomic.Pointer[JoinerSession]
		hookDone := make(chan time.Time, 1)
		j, err := startJoinerOnPipe(JoinerConfig{
			Peer:      PeerInfo{Name: "Dev"},
			NetworkId: "n",
			Timeouts:  Timeouts{StepTTL: 120 * time.Millisecond, MaxLifetime: time.Minute},
			OnChange: func() {
				if s := jp.Load(); s != nil && s.Snapshot().State == JoinerStateOffered {
					sawOffered.Store(true)
				}
			},
			CheckOffer: func(Offer) error {
				time.Sleep(240 * time.Millisecond)
				hookDone <- time.Now()
				return nil
			},
		}, f.jConn, f.p, f.scannerID)
		require.NoError(t, err)
		jp.Store(j)
		defer j.Cancel()

		hello := readWithDeadline(t, f.hConn)
		th := transcriptHash(f.p.raw, f.scannerID, hello)
		ch, err := newCPaceHolder(th, "111222")
		require.NoError(t, err)
		b, _ := json.Marshal(codeReadyMsg{Type: "code_ready", Yh: ch.yh})
		require.NoError(t, writeFramed(f.hConn, b))
		waitJoinerState(t, j, JoinerStateAwaitingCode, time.Second)
		go func() { _ = j.SubmitCode("111222") }()
		pf := readWithDeadline(t, f.hConn)
		var proof codeProofMsg
		require.NoError(t, json.Unmarshal(pf, &proof))
		keys, err := ch.finish(proof.Yj)
		require.NoError(t, err)
		in := buildOfferInput(th, ch.yh, proof.Yj, Offer{AccountId: acc, NetworkId: "n"})
		sig, _ := signOffer(priv, in)
		mac := computeHolderOfferMAC(keys.hConfirm, in)
		ob, _ := json.Marshal(offerMsg{Type: "offer", AccountId: acc, NetworkId: "n", Sig: sig, ThMac: mac[:]})
		require.NoError(t, writeFramed(f.hConn, ob))
		go drainConn(f.hConn)
		returnedAt := <-hookDone
		failSnap := waitJoinerState(t, j, JoinerStateFailed, 80*time.Millisecond)
		assert.Less(t, time.Since(returnedAt), 80*time.Millisecond)
		assert.ErrorIs(t, failSnap.Error, ErrExpired)
		assert.False(t, sawOffered.Load(), "must not enter Offered after deadline elapsed in CheckOffer")
	})

	t.Run("on_granted_reentrant_calls_never_deadlock", func(t *testing.T) {
		for _, call := range []string{"Fail", "Cancel", "Complete", "ConfirmOffer", "SubmitCode"} {
			t.Run(call, func(t *testing.T) {
				priv, acc, seed := testAccountKey(t)
				f := testPipePair(t)
				var jp atomic.Pointer[JoinerSession]
				doneHook := make(chan error, 1)
				j, err := startJoinerOnPipe(JoinerConfig{
					Peer:      PeerInfo{Name: "Dev"},
					NetworkId: "n",
					OnGranted: func() {
						s := jp.Load()
						switch call {
						case "Fail":
							doneHook <- s.Fail(ErrNetworkMismatch)
						case "Cancel":
							s.Cancel()
							doneHook <- nil
						case "Complete":
							_, _, _ = s.TakeSeed()
							doneHook <- s.Complete("peer-1")
						case "ConfirmOffer":
							doneHook <- s.ConfirmOffer()
						case "SubmitCode":
							doneHook <- s.SubmitCode("111222")
						}
					},
				}, f.jConn, f.p, f.scannerID)
				require.NoError(t, err)
				jp.Store(j)
				defer j.Cancel()

				hello := readWithDeadline(t, f.hConn)
				th := transcriptHash(f.p.raw, f.scannerID, hello)
				ch, err := newCPaceHolder(th, "111222")
				require.NoError(t, err)
				b, _ := json.Marshal(codeReadyMsg{Type: "code_ready", Yh: ch.yh})
				require.NoError(t, writeFramed(f.hConn, b))
				waitJoinerState(t, j, JoinerStateAwaitingCode, time.Second)
				go func() { _ = j.SubmitCode("111222") }()
				pf := readWithDeadline(t, f.hConn)
				var proof codeProofMsg
				require.NoError(t, json.Unmarshal(pf, &proof))
				keys, err := ch.finish(proof.Yj)
				require.NoError(t, err)
				in := buildOfferInput(th, ch.yh, proof.Yj, Offer{AccountId: acc, NetworkId: "n"})
				sig, _ := signOffer(priv, in)
				mac := computeHolderOfferMAC(keys.hConfirm, in)
				ob, _ := json.Marshal(offerMsg{Type: "offer", AccountId: acc, NetworkId: "n", Sig: sig, ThMac: mac[:]})
				require.NoError(t, writeFramed(f.hConn, ob))
				waitJoinerState(t, j, JoinerStateOffered, time.Second)
				go func() { _ = j.ConfirmOffer() }()
				_ = readWithDeadline(t, f.hConn)
				sealed, _ := sealSeed(keys.grantKey, seed, in)
				gb, _ := json.Marshal(grantMsg{Type: "grant", SealedSeed: sealed})
				go drainConn(f.hConn)
				require.NoError(t, writeFramed(f.hConn, gb))

				select {
				case hookErr := <-doneHook:
					switch call {
					case "Fail":
						assert.NoError(t, hookErr)
						assert.ErrorIs(t, waitJoinerState(t, j, JoinerStateFailed, 2*time.Second).Error, ErrNetworkMismatch)
					case "Cancel":
						assert.ErrorIs(t, waitJoinerState(t, j, JoinerStateFailed, 2*time.Second).Error, ErrRejected)
					default:
						assert.ErrorIs(t, hookErr, ErrInvalidState)
					}
				case <-time.After(2 * time.Second):
					require.FailNowf(t, "reentrant hook hung", "call=%s", call)
				}
			})
		}
	})

	t.Run("on_granted_claims_seed_before_immediate_holder_disconnect", func(t *testing.T) {
		priv, acc, wantSeed := testAccountKey(t)
		f := testPipePair(t)
		var jp atomic.Pointer[JoinerSession]
		claimed := make(chan []byte, 1)
		j, err := startJoinerOnPipe(JoinerConfig{
			Peer:      PeerInfo{Name: "Dev"},
			NetworkId: "n",
			OnGranted: func() {
				if s := jp.Load(); s != nil {
					if _, seed, err := s.TakeSeed(); err == nil {
						claimed <- seed
					}
				}
			},
		}, f.jConn, f.p, f.scannerID)
		require.NoError(t, err)
		jp.Store(j)
		defer j.Cancel()

		hello := readWithDeadline(t, f.hConn)
		th := transcriptHash(f.p.raw, f.scannerID, hello)
		ch, err := newCPaceHolder(th, "111222")
		require.NoError(t, err)
		b, _ := json.Marshal(codeReadyMsg{Type: "code_ready", Yh: ch.yh})
		require.NoError(t, writeFramed(f.hConn, b))
		waitJoinerState(t, j, JoinerStateAwaitingCode, time.Second)
		go func() { _ = j.SubmitCode("111222") }()
		pf := readWithDeadline(t, f.hConn)
		var proof codeProofMsg
		require.NoError(t, json.Unmarshal(pf, &proof))
		keys, err := ch.finish(proof.Yj)
		require.NoError(t, err)
		in := buildOfferInput(th, ch.yh, proof.Yj, Offer{AccountId: acc, NetworkId: "n"})
		sig, _ := signOffer(priv, in)
		mac := computeHolderOfferMAC(keys.hConfirm, in)
		ob, _ := json.Marshal(offerMsg{Type: "offer", AccountId: acc, NetworkId: "n", Sig: sig, ThMac: mac[:]})
		require.NoError(t, writeFramed(f.hConn, ob))
		waitJoinerState(t, j, JoinerStateOffered, time.Second)
		go func() { _ = j.ConfirmOffer() }()
		_ = readWithDeadline(t, f.hConn)
		sealed, _ := sealSeed(keys.grantKey, wantSeed, in)
		gb, _ := json.Marshal(grantMsg{Type: "grant", SealedSeed: sealed})
		require.NoError(t, writeFramed(f.hConn, gb))
		// Immediately sever connection right after writing grant.
		_ = f.hConn.Close()

		select {
		case got := <-claimed:
			assert.Equal(t, wantSeed, got)
		case <-time.After(2 * time.Second):
			require.FailNow(t, "OnGranted did not claim seed before disconnect")
		}
	})

	t.Run("terminal_onchange_always_delivered", func(t *testing.T) {
		var lost atomic.Int32
		var wg sync.WaitGroup
		sem := make(chan struct{}, 16)
		for range 500 {
			sem <- struct{}{}
			wg.Go(func() {
				defer func() { <-sem }()
				priv, acc, _ := testAccountKey(t)
				f := testPipePair(t)
				var hp atomic.Pointer[HolderSession]
				var sawTerminal atomic.Bool
				h, err := startHolderOnPipe(HolderConfig{
					SignKey:   priv,
					AccountId: acc,
					NetworkId: "n",
					OnChange: func() {
						if s := hp.Load(); s != nil && s.Snapshot().State.Terminal() {
							sawTerminal.Store(true)
						}
					},
				}, f.hConn, f.p, f.scannerID)
				require.NoError(t, err)
				hp.Store(h)
				go func() { _ = writeFramed(f.jConn, []byte(`{"type":"hello","name":"Dev"}`)); drainConn(f.jConn) }()
				runtime.Gosched()
				h.Cancel()
				_ = f.jConn.Close()
				for range 200 {
					if sawTerminal.Load() {
						return
					}
					time.Sleep(time.Millisecond)
				}
				lost.Add(1)
			})
		}
		wg.Wait()
		assert.Zero(t, lost.Load())
	})
}

func TestStart_ScanAllowlistAndRoleWiring(t *testing.T) {
	var hits atomic.Int32
	foreign := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		http.Error(w, "no", http.StatusServiceUnavailable)
	}))
	defer foreign.Close()

	priv, acc, _ := testAccountKey(t)
	token := func(r role) string {
		tok, _, err := encodePayload(payload{
			displayerRole: r,
			displayerID:   testEndpointID(t),
			secret:        [16]byte{1},
			relayURL:      foreign.URL,
		}, true)
		require.NoError(t, err)
		return tok
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	_, err := StartJoiner(ctx, JoinerConfig{Mode: ModeScan, Payload: token(roleHolder), RelayURLs: []string{"https://relay.any.org"}, AllowInsecure: true, Peer: PeerInfo{Name: "Dev"}, NetworkId: "n"})
	assert.ErrorIs(t, err, ErrBadPayload)
	_, err = StartHolder(ctx, HolderConfig{Mode: ModeScan, Payload: token(roleJoiner), RelayURLs: []string{"https://relay.any.org"}, AllowInsecure: true, SignKey: priv, AccountId: acc, NetworkId: "n"})
	assert.ErrorIs(t, err, ErrBadPayload)
	_, err = StartJoiner(ctx, JoinerConfig{Mode: ModeScan, Payload: token(roleJoiner), RelayURLs: []string{foreign.URL}, AllowInsecure: true, Peer: PeerInfo{Name: "Dev"}, NetworkId: "n"})
	assert.ErrorIs(t, err, ErrWrongRole)
	_, err = StartHolder(ctx, HolderConfig{Mode: ModeScan, Payload: token(roleHolder), RelayURLs: []string{foreign.URL}, AllowInsecure: true, SignKey: priv, AccountId: acc, NetworkId: "n"})
	assert.ErrorIs(t, err, ErrWrongRole)
	assert.Zero(t, hits.Load(), "unlisted or wrong-role relay must never be contacted")

	_, otherAcc, _ := testAccountKey(t)
	_, err = StartHolder(ctx, HolderConfig{Mode: ModeDisplay, RelayURLs: []string{foreign.URL}, AllowInsecure: true, SignKey: priv, AccountId: otherAcc, NetworkId: "n"})
	assert.ErrorIs(t, err, ErrBadOffer)
}

func TestTransport_ShutdownWaitGroupAndInFlightClose(t *testing.T) {
	srv := startTestRelay(t)

	t.Run("shutdown_race_with_connecting_peer", func(t *testing.T) {
		ctx := context.Background()
		for range 10 {
			db, err := bindDisplayer(ctx, roleHolder, []string{srv.URL}, true)
			require.NoError(t, err)
			ep, addr := rawScanner(t, ctx, db.payload)
			done := make(chan struct{})
			go func() {
				defer close(done)
				if c, err := ep.Connect(ctx, addr, ALPN); err == nil {
					<-c.Context().Done()
				}
			}()
			for db.inFlight.Load() == 0 {
				runtime.Gosched()
			}
			db.shutdown(abortRejected)
			<-done
			shutdownEndpoint(ep)
		}
	})

	t.Run("second_pre_claim_peer_closed_fast_when_session_ends", func(t *testing.T) {
		priv, acc, _ := testAccountKey(t)
		ctx := context.Background()
		h, err := StartHolder(ctx, HolderConfig{Mode: ModeDisplay, RelayURLs: []string{srv.URL}, AllowInsecure: true, SignKey: priv, AccountId: acc, NetworkId: "n"})
		require.NoError(t, err)
		tok := h.Snapshot().Payload
		p, err := parsePayload(tok, parseOptions{allowInsecure: true})
		require.NoError(t, err)

		ep, addr := rawScanner(t, ctx, p)
		defer shutdownEndpoint(ep)
		bConn, err := ep.Connect(ctx, addr, ALPN)
		require.NoError(t, err)
		time.Sleep(20 * time.Millisecond)

		a, err := StartJoiner(ctx, JoinerConfig{Mode: ModeScan, Payload: tok, RelayURLs: []string{srv.URL}, AllowInsecure: true, Peer: PeerInfo{Name: "A"}, NetworkId: "n"})
		require.NoError(t, err)
		defer a.Cancel()
		waitHolderState(t, h, HolderStateAwaitingApproval, 3*time.Second)

		start := time.Now()
		h.Cancel()
		select {
		case <-bConn.Context().Done():
		case <-time.After(3 * time.Second):
			require.FailNow(t, "pre-claim peer did not observe close after slot claim")
		}
		assert.Less(t, time.Since(start), 2*time.Second)
	})

	t.Run("max_lifetime_caps_step_deadline", func(t *testing.T) {
		priv, acc, _ := testAccountKey(t)
		f := testPipePair(t)
		h, err := startHolderOnPipe(HolderConfig{
			SignKey:   priv,
			AccountId: acc,
			NetworkId: "n",
			Timeouts:  Timeouts{StepTTL: 5 * time.Second, MaxLifetime: 120 * time.Millisecond},
		}, f.hConn, f.p, f.scannerID)
		require.NoError(t, err)
		defer h.Cancel()
		go drainConn(f.jConn)

		require.NoError(t, writeFramed(f.jConn, []byte(`{"type":"hello","name":"Dev"}`)))
		waitHolderState(t, h, HolderStateAwaitingApproval, time.Second)
		failSnap := waitHolderState(t, h, HolderStateFailed, time.Second)
		assert.ErrorIs(t, failSnap.Error, ErrExpired)
	})

	t.Run("raw_wire_invalid_hello_and_offer_rejected", func(t *testing.T) {
		priv, acc, _ := testAccountKey(t)
		f := testPipePair(t)
		h, err := startHolderOnPipe(HolderConfig{
			SignKey:   priv,
			AccountId: acc,
			NetworkId: "n",
		}, f.hConn, f.p, f.scannerID)
		require.NoError(t, err)
		defer h.Cancel()
		go drainConn(f.jConn)

		require.NoError(t, writeFramed(f.jConn, []byte(`{"type":"hello","name":"\u200d\u200c"}`)))
		assert.ErrorIs(t, waitHolderState(t, h, HolderStateFailed, time.Second).Error, ErrProtocolError)

		f2 := testPipePair(t)
		j, err := startJoinerOnPipe(JoinerConfig{
			Peer:      PeerInfo{Name: "Dev"},
			NetworkId: "n",
		}, f2.jConn, f2.p, f2.scannerID)
		require.NoError(t, err)
		defer j.Cancel()

		require.NoError(t, f2.hConn.SetReadDeadline(time.Now().Add(2*time.Second)))
		hello, err := readFramed(f2.hConn, maxFrame)
		require.NoError(t, err)
		th := transcriptHash(f2.p.raw, f2.scannerID, hello)
		ch, err := newCPaceHolder(th, "111222")
		require.NoError(t, err)
		b, _ := json.Marshal(codeReadyMsg{Type: "code_ready", Yh: ch.yh})
		require.NoError(t, writeFramed(f2.hConn, b))
		waitJoinerState(t, j, JoinerStateAwaitingCode, time.Second)
		go func() { _ = j.SubmitCode("111222") }()
		proofFrame, err := readFramed(f2.hConn, maxFrame)
		require.NoError(t, err)
		var proof codeProofMsg
		require.NoError(t, json.Unmarshal(proofFrame, &proof))
		keys, err := ch.finish(proof.Yj)
		require.NoError(t, err)

		badOffer := Offer{AccountId: acc, AccountName: "bad\u202ename", NetworkId: "n"}
		in := buildOfferInput(th, ch.yh, proof.Yj, badOffer)
		sig, err := signOffer(priv, in)
		require.NoError(t, err)
		mac := computeHolderOfferMAC(keys.hConfirm, in)
		ob, _ := json.Marshal(offerMsg{
			Type:        "offer",
			AccountId:   badOffer.AccountId,
			AccountName: badOffer.AccountName,
			NetworkId:   badOffer.NetworkId,
			Sig:         sig,
			ThMac:       mac[:],
		})
		require.NoError(t, writeFramed(f2.hConn, ob))
		abortFrame, err := readFramed(f2.hConn, maxFrame)
		require.NoError(t, err)
		assert.ErrorIs(t, parseAbortError(abortFrame), ErrProtocolError)
		assert.ErrorIs(t, waitJoinerState(t, j, JoinerStateFailed, time.Second).Error, ErrBadOffer)
	})

	t.Run("relay_list_binds_in_forward_order", func(t *testing.T) {
		srv1 := startTestRelay(t)
		srv2 := startTestRelay(t)
		ctx := context.Background()
		db, err := bindDisplayer(ctx, roleHolder, []string{srv1.URL, srv2.URL}, true)
		require.NoError(t, err)
		defer db.shutdown(abortRejected)
		assert.Equal(t, srv1.URL, db.payload.relayURL)
	})

	t.Run("permanent_close_reasons_are_not_retried", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			reason abortReason
			want   error
		}{
			{name: "rejected", reason: abortRejected, want: ErrRejected},
			{name: "expired", reason: abortExpired, want: ErrExpired},
			{name: "busy", reason: abortBusy, want: ErrBusy},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx := context.Background()
				db, err := bindDisplayer(ctx, roleHolder, []string{srv.URL}, true)
				require.NoError(t, err)
				tok := db.encoded
				p, err := parsePayload(tok, parseOptions{allowInsecure: true})
				require.NoError(t, err)

				// Stop default acceptLoop and install a single-accept counter that
				// closes every connection with the permanent 1-RTT reason.
				db.acceptStop()
				<-db.acceptDone
				var dials atomic.Int32
				loopCtx, loopCancel := context.WithCancel(ctx)
				done := make(chan struct{})
				go func() {
					defer close(done)
					for {
						in, aerr := db.ep.AcceptIncoming(loopCtx)
						if aerr != nil {
							return
						}
						dials.Add(1)
						acc, aerr := in.Accept()
						if aerr != nil {
							continue
						}
						c, aerr := acc.Connection(loopCtx)
						if aerr != nil {
							continue
						}
						_ = c.CloseWithError(0, string(tc.reason))
					}
				}()
				defer func() {
					loopCancel()
					<-done
					shutdownEndpoint(db.ep)
				}()

				start := time.Now()
				peer, err := dialDisplayer(ctx, p, true)
				if err == nil {
					_, rerr := peer.tr.readFrame(maxFrame)
					err = peer.tr.peerCloseError(rerr)
					peer.tr.abortNow()
				}
				assert.ErrorIs(t, err, tc.want)
				assert.Equal(t, int32(1), dials.Load(), "permanent close reason must not trigger redial")
				assert.Less(t, time.Since(start), time.Second)
			})
		}
	})
}
