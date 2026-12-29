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
		trickyName := "Alice\u200f " + strings.Repeat("x", 150)
		h, err := startHolderOnPipe(HolderConfig{
			SignKey:     priv,
			AccountId:   acc,
			AccountName: trickyName,
			NetworkId:   "net-1",
		}, f.hConn, f.p, f.scannerID)
		require.NoError(t, err)
		defer h.Cancel()
		assert.NoError(t, ValidatePlainText(h.cfg.AccountName, MaxAccountNameRunes))
		assert.NotContains(t, h.cfg.AccountName, "\u200f")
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
			var outTypes []string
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
			_ = f.jConn.Close()
			h.Cancel()
			<-collectDone

			grantCount := 0
			for _, typ := range outTypes {
				if typ == "grant" {
					grantCount++
				}
			}
			legal := goodProof && len(sent) >= 2 && sent[0] == "code_proof" && sent[1] == "accept"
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
		px := startProxy(t, srv.URL, 0)
		r := startRig(t, px.url(), false, Timeouts{})
		r.advance(t, "granted")
		px.freeze(0)

		go r.j.Cancel()
		time.Sleep(100 * time.Millisecond)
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
		px := startProxy(t, srv.URL, 0)
		r := startRig(t, px.url(), false, Timeouts{StepTTL: 400 * time.Millisecond, MaxLifetime: time.Minute})
		r.advance(t, "granted")
		px.freeze(0)

		time.Sleep(time.Until(r.j.Snapshot().ExpiresAt) + 100*time.Millisecond)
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
		db.shutdownUnused(abortRejected)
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
			mu   sync.Mutex
			wg   sync.WaitGroup
			slow int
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
				go func() {
					time.Sleep(5*delay + time.Duration(rand.Int64N(int64(12*delay))))
					h.Cancel()
				}()
				j, err := StartJoiner(ctx, JoinerConfig{
					Mode:          ModeScan,
					Payload:       h.Snapshot().Payload,
					RelayURLs:     []string{pxURL},
					AllowInsecure: true,
					Peer:          PeerInfo{Name: "x"},
					NetworkId:     "n",
				})
				if err != nil {
					return
				}
				<-h.doneCh
				start := time.Now()
				<-j.doneCh
				if time.Since(start) > 4*time.Second {
					mu.Lock()
					slow++
					mu.Unlock()
				}
			})
		}
		wg.Wait()
		assert.Zero(t, slow)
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
		defer db.shutdownUnused(abortRejected)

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

	t.Run("scanner_when_cap_full_gets_busy", func(t *testing.T) {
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
		for range 3 {
			j, err := StartJoiner(ctx, JoinerConfig{
				Mode:          ModeScan,
				Payload:       h.Snapshot().Payload,
				RelayURLs:     []string{srv.URL},
				AllowInsecure: true,
				Peer:          PeerInfo{Name: "Legit"},
				NetworkId:     "n",
			})
			if err != nil {
				assert.ErrorIs(t, err, ErrBusy)
				continue
			}
			<-j.doneCh
			assert.ErrorIs(t, j.Snapshot().Error, ErrBusy)
		}
	})

	t.Run("stale_token_returns_peer_disconnected_without_endpoint_id", func(t *testing.T) {
		ctx := context.Background()
		db, err := bindDisplayer(ctx, roleHolder, []string{srv.URL}, true)
		require.NoError(t, err)
		epHex := hex.EncodeToString(db.payload.displayerID[:])
		tok := db.encoded
		db.shutdownUnused(abortRejected)

		dialCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		_, err = StartJoiner(dialCtx, JoinerConfig{
			Mode:          ModeScan,
			Payload:       tok,
			RelayURLs:     []string{srv.URL},
			AllowInsecure: true,
			Peer:          PeerInfo{Name: "Dev"},
			NetworkId:     "n",
		})
		require.Error(t, err)
		assert.NotErrorIs(t, err, ErrRelayUnreachable)
		assert.NotContains(t, err.Error(), epHex)
	})

	t.Run("pre_init_deadline_is_total_5s", func(t *testing.T) {
		ctx := context.Background()
		db, err := bindDisplayer(ctx, roleHolder, []string{srv.URL}, true)
		require.NoError(t, err)
		defer db.shutdownUnused(abortRejected)

		ep, addr := rawScanner(t, ctx, db.payload)
		defer shutdownEndpoint(ep)
		start := time.Now()
		conn, err := ep.Connect(ctx, addr, ALPN)
		require.NoError(t, err)
		time.Sleep(4200 * time.Millisecond)
		st, err := conn.OpenStreamSync(ctx)
		if err == nil {
			_, _ = st.Write([]byte{0})
		}
		select {
		case <-conn.Context().Done():
		case <-time.After(4 * time.Second):
			require.FailNow(t, "pre-init connection exceeded total 5s deadline")
		}
		assert.Less(t, time.Since(start), 6*time.Second)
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
