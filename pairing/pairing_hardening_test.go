package pairing

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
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

	"github.com/anyproto/any-sync/util/crypto"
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

	t.Run("tryMarkGranted_rejects_expired_cancelled_and_wrong_state", func(t *testing.T) {
		priv, acc, _ := testAccountKey(t)
		h := newHolderSession(HolderConfig{SignKey: priv, AccountId: acc, NetworkId: "net-1"}, time.Minute, time.Now().Add(time.Minute))
		h.state = HolderStateAwaitingCode
		assert.ErrorIs(t, h.tryMarkGranted(), ErrRejected)
		assert.False(t, h.Snapshot().KeySent)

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
		for i := range 120 {
			knowsCode := i == 0 || rng.IntN(2) == 0
			scanMode := i%2 == 1
			priv, acc, _ := testAccountKey(t)
			f := testPipePair(t)
			var wrong atomic.Int32
			hc := HolderConfig{SignKey: priv, AccountId: acc, NetworkId: "net-1", OnWrongCode: func() { wrong.Add(1) }}
			var h *HolderSession
			var err error
			if scanMode {
				stepTTL, maxLife := hc.Timeouts.resolve()
				h = newHolderSession(hc, stepTTL, time.Now().Add(maxLife))
				pCopy := f.p
				pCopy.raw = slices.Clone(f.p.raw)
				go h.runConnectedWithDialer(&pipeTransport{conn: f.hConn}, pCopy, f.scannerID, &scannerDialer{initBody: []byte("init")})
			} else {
				h, err = startHolderOnPipe(hc, f.hConn, f.p, f.scannerID)
				require.NoError(t, err)
			}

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

			if scanMode {
				require.NoError(t, writeFramed(f.jConn, marshalReady()))
			}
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

			preApprove := i != 0 && rng.IntN(4) == 0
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
			if i == 0 {
				goodProof = true
				if send("code_proof", makeProof(true)) {
					send("accept", []byte(`{"type":"accept"}`))
				}
			} else {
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
						typ := []string{"init", "ready", "grant", "offer", "code_ready", "nope"}[rng.IntN(6)]
						ok = send(typ, []byte(`{"type":"`+typ+`"}`))
					}
					if !ok {
						break
					}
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
				if time.Since(start) > 7*time.Second {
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
		readyFrame, err := tr.readFrame(maxPreInitFrame)
		require.NoError(t, err)
		assert.Equal(t, string(marshalReady()), string(readyFrame))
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
		origBudget := admissionRetryBudget
		origDelay := admissionRetryDelay
		preInitTimeout = 500 * time.Millisecond
		admissionRetryBudget = 1500 * time.Millisecond
		admissionRetryDelay = 50 * time.Millisecond
		t.Cleanup(func() {
			preInitTimeout = origPreInit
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

	t.Run("on_granted_take_seed_and_error_abort", func(t *testing.T) {
		bootErr := errors.New("account boot failed")
		for _, hookErr := range []error{nil, bootErr} {
			name := "ok"
			if hookErr != nil {
				name = "error_aborts"
			}
			t.Run(name, func(t *testing.T) {
				priv, acc, wantSeed := testAccountKey(t)
				f := testPipePair(t)
				var jp atomic.Pointer[JoinerSession]
				seedCh := make(chan []byte, 1)
				h, err := startHolderOnPipe(HolderConfig{
					SignKey:   priv,
					AccountId: acc,
					NetworkId: "n",
				}, f.hConn, f.p, f.scannerID)
				require.NoError(t, err)
				defer h.Cancel()

				j, err := startJoinerOnPipe(JoinerConfig{
					Peer:      PeerInfo{Name: "Dev"},
					NetworkId: "n",
					OnGranted: func() error {
						s := jp.Load()
						require.NotNil(t, s)
						assert.Equal(t, JoinerStateGranted, s.Snapshot().State)
						_, seed, err := s.TakeSeed()
						require.NoError(t, err)
						seedCh <- seed
						return hookErr
					},
				}, f.jConn, f.p, f.scannerID)
				require.NoError(t, err)
				jp.Store(j)
				defer j.Cancel()

				waitHolderState(t, h, HolderStateAwaitingApproval, 2*time.Second)
				code, err := h.Approve()
				require.NoError(t, err)
				waitJoinerState(t, j, JoinerStateAwaitingCode, 2*time.Second)
				require.NoError(t, j.SubmitCode(code))
				waitJoinerState(t, j, JoinerStateOffered, 2*time.Second)
				require.NoError(t, j.ConfirmOffer())

				if hookErr == nil {
					waitJoinerState(t, j, JoinerStateGranted, 2*time.Second)
					assert.Equal(t, wantSeed, <-seedCh)
					require.NoError(t, j.Complete("peer-1"))
					waitHolderState(t, h, HolderStateCompleted, 2*time.Second)
				} else {
					jFail := waitJoinerState(t, j, JoinerStateFailed, 2*time.Second)
					assert.ErrorIs(t, jFail.Error, bootErr)
					assert.Equal(t, wantSeed, <-seedCh)
					assert.ErrorIs(t, j.Complete("peer-1"), ErrInvalidState)
					hFail := waitHolderState(t, h, HolderStateFailed, 2*time.Second)
					assert.True(t, hFail.KeySent)
					assert.ErrorIs(t, hFail.Error, ErrGrantUnconfirmed)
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
			OnGranted: func() error {
				if s := jp.Load(); s != nil {
					if _, seed, err := s.TakeSeed(); err == nil {
						claimed <- seed
					}
				}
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
			Timeouts:  Timeouts{StepTTL: 5 * time.Second, MaxLifetime: 10 * time.Second},
		}, f.hConn, f.p, f.scannerID)
		require.NoError(t, err)
		defer h.Cancel()
		go drainConn(f.jConn)

		// Pin maxDead shortly ahead so advancing into AwaitingApproval must cap
		// ExpiresAt at maxDead rather than granting a full 5s StepTTL.
		capDead := time.Now().UTC().Add(300 * time.Millisecond)
		h.mu.Lock()
		h.maxDead = capDead
		h.mu.Unlock()

		require.NoError(t, writeFramed(f.jConn, []byte(`{"type":"hello","name":"Dev"}`)))
		awaitSnap := waitHolderState(t, h, HolderStateAwaitingApproval, 2*time.Second)
		assert.True(t, awaitSnap.ExpiresAt.Equal(capDead),
			"ExpiresAt %v must equal maxDead (%v)", awaitSnap.ExpiresAt, capDead)

		failSnap := waitHolderState(t, h, HolderStateFailed, 2*time.Second)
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

func TestSession_CompleteWriteRacesDeadlinesAndZeroing(t *testing.T) {
	t.Run("complete_paused_in_done_write_wins_over_cancel_and_fail", func(t *testing.T) {
		for _, how := range []string{"cancel", "fail"} {
			t.Run(how, func(t *testing.T) {
				priv, acc, _ := testAccountKey(t)
				f := testPipePair(t)
				inDone := make(chan struct{})
				releaseDone := make(chan struct{})
				jTr := &hookPipeTransport{
					pipeTransport: &pipeTransport{conn: f.jConn},
					onWrite: func(typ string) error {
						if typ == "done" {
							close(inDone)
							<-releaseDone
						}
						return nil
					},
				}
				h, err := startHolderOnPipe(HolderConfig{SignKey: priv, AccountId: acc, NetworkId: "n"}, f.hConn, f.p, f.scannerID)
				require.NoError(t, err)
				defer h.Cancel()

				jc := JoinerConfig{Peer: PeerInfo{Name: "Dev"}, NetworkId: "n"}
				stepTTL, maxLife := jc.Timeouts.resolve()
				j := newJoinerSession(jc, stepTTL, time.Now().Add(maxLife), JoinerStateConnected)
				pCopy := f.p
				pCopy.raw = slices.Clone(f.p.raw)
				go j.runConnected(jTr, pCopy, f.scannerID)
				defer j.Cancel()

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

				compRes := make(chan error, 1)
				go func() { compRes <- j.Complete("peer-1") }()
				<-inDone
				require.True(t, j.isCompleting())

				rivalDone := make(chan error, 1)
				go func() {
					if how == "cancel" {
						j.Cancel()
						rivalDone <- nil
					} else {
						rivalDone <- j.Fail(errors.New("boot"))
					}
				}()
				time.Sleep(20 * time.Millisecond)
				close(releaseDone)

				require.NoError(t, <-compRes)
				rivalErr := <-rivalDone
				if how == "fail" {
					assert.ErrorIs(t, rivalErr, ErrInvalidState)
				}
				assert.Equal(t, JoinerStateCompleted, j.Snapshot().State)
				waitHolderState(t, h, HolderStateCompleted, 2*time.Second)
			})
		}
	})

	t.Run("complete_failed_done_write_fails_joiner_and_leaves_holder_unconfirmed", func(t *testing.T) {
		priv, acc, _ := testAccountKey(t)
		f := testPipePair(t)
		jTr := &hookPipeTransport{
			pipeTransport: &pipeTransport{conn: f.jConn},
			onWrite: func(typ string) error {
				if typ == "done" {
					return errors.New("injected done write failure")
				}
				return nil
			},
		}
		h, err := startHolderOnPipe(HolderConfig{SignKey: priv, AccountId: acc, NetworkId: "n"}, f.hConn, f.p, f.scannerID)
		require.NoError(t, err)
		defer h.Cancel()

		jc := JoinerConfig{Peer: PeerInfo{Name: "Dev"}, NetworkId: "n"}
		stepTTL, maxLife := jc.Timeouts.resolve()
		j := newJoinerSession(jc, stepTTL, time.Now().Add(maxLife), JoinerStateConnected)
		pCopy := f.p
		pCopy.raw = slices.Clone(f.p.raw)
		go j.runConnected(jTr, pCopy, f.scannerID)
		defer j.Cancel()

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

		compErr := j.Complete("peer-1")
		require.ErrorIs(t, compErr, ErrPeerDisconnected)
		<-j.doneCh
		assert.Equal(t, JoinerStateFailed, j.Snapshot().State)
		assert.ErrorIs(t, j.Snapshot().Error, ErrPeerDisconnected)
		hFail := waitHolderState(t, h, HolderStateFailed, 2*time.Second)
		assert.True(t, hFail.KeySent)
		assert.ErrorIs(t, hFail.Error, ErrGrantUnconfirmed)
	})

	t.Run("every_command_past_deadline_returns_invalid_state_and_expires_session", func(t *testing.T) {
		for _, kind := range []string{"step", "lifetime"} {
			for _, cmd := range []string{"Approve", "SubmitCode", "ConfirmOffer", "TakeSeed", "Complete"} {
				t.Run(kind+"/"+cmd, func(t *testing.T) {
					priv, acc, _ := testAccountKey(t)
					f := testPipePair(t)

					var sawTerminal atomic.Bool
					var jp atomic.Pointer[JoinerSession]
					var hp atomic.Pointer[HolderSession]
					jc := JoinerConfig{Peer: PeerInfo{Name: "Dev"}, NetworkId: "n"}
					hc := HolderConfig{SignKey: priv, AccountId: acc, NetworkId: "n"}
					if cmd == "Approve" {
						hc.OnChange = func() {
							if s := hp.Load(); s != nil && s.Snapshot().State.Terminal() {
								sawTerminal.Store(true)
							}
						}
					} else {
						jc.OnChange = func() {
							if s := jp.Load(); s != nil && s.Snapshot().State.Terminal() {
								sawTerminal.Store(true)
							}
						}
					}

					h, err := startHolderOnPipe(hc, f.hConn, f.p, f.scannerID)
					require.NoError(t, err)
					hp.Store(h)
					defer h.Cancel()
					j, err := startJoinerOnPipe(jc, f.jConn, f.p, f.scannerID)
					require.NoError(t, err)
					jp.Store(j)
					defer j.Cancel()

					waitHolderState(t, h, HolderStateAwaitingApproval, 2*time.Second)
					var code string
					if cmd != "Approve" {
						code, err = h.Approve()
						require.NoError(t, err)
						waitJoinerState(t, j, JoinerStateAwaitingCode, 2*time.Second)
						if cmd == "ConfirmOffer" || cmd == "TakeSeed" || cmd == "Complete" {
							require.NoError(t, j.SubmitCode(code))
							waitJoinerState(t, j, JoinerStateOffered, 2*time.Second)
						}
						if cmd == "TakeSeed" || cmd == "Complete" {
							require.NoError(t, j.ConfirmOffer())
							waitJoinerState(t, j, JoinerStateGranted, 2*time.Second)
						}
						if cmd == "Complete" {
							_, _, err = j.TakeSeed()
							require.NoError(t, err)
						}
					}

					// Move the deadline into the past while the loop timer is still
					// minutes away so the command path itself must detect expiry.
					past := time.Now().UTC().Add(-time.Millisecond)
					if cmd == "Approve" {
						h.mu.Lock()
						h.expiresAt = past
						if kind == "lifetime" {
							h.maxDead = past
						}
						h.mu.Unlock()
					} else {
						j.mu.Lock()
						j.expiresAt = past
						if kind == "lifetime" {
							j.maxDead = past
						}
						j.mu.Unlock()
					}

					var cmdErr error
					switch cmd {
					case "Approve":
						_, cmdErr = h.Approve()
					case "SubmitCode":
						cmdErr = j.SubmitCode(code)
					case "ConfirmOffer":
						cmdErr = j.ConfirmOffer()
					case "TakeSeed":
						var seed []byte
						_, seed, cmdErr = j.TakeSeed()
						assert.Nil(t, seed)
					case "Complete":
						cmdErr = j.Complete("peer-1")
					}
					assert.ErrorIs(t, cmdErr, ErrInvalidState)

					if cmd == "TakeSeed" {
						assert.ErrorIs(t, j.Complete("peer-1"), ErrInvalidState)
						jFail := waitJoinerState(t, j, JoinerStateFailed, 2*time.Second)
						assert.ErrorIs(t, jFail.Error, ErrExpired)
						hFail := waitHolderState(t, h, HolderStateFailed, 2*time.Second)
						assert.ErrorIs(t, hFail.Error, ErrGrantUnconfirmed)
						require.Eventually(t, sawTerminal.Load, 2*time.Second, 2*time.Millisecond)
						return
					}
					if cmd == "Approve" {
						hFail := waitHolderState(t, h, HolderStateFailed, 2*time.Second)
						assert.ErrorIs(t, hFail.Error, ErrExpired)
						jFail := waitJoinerState(t, j, JoinerStateFailed, 2*time.Second)
						assert.ErrorIs(t, jFail.Error, ErrExpired)
					} else {
						jFail := waitJoinerState(t, j, JoinerStateFailed, 2*time.Second)
						assert.ErrorIs(t, jFail.Error, ErrExpired)
						hFail := waitHolderState(t, h, HolderStateFailed, 2*time.Second)
						if cmd == "Complete" {
							assert.ErrorIs(t, hFail.Error, ErrGrantUnconfirmed)
						} else {
							assert.ErrorIs(t, hFail.Error, ErrExpired)
						}
					}
					require.Eventually(t, sawTerminal.Load, 2*time.Second, 2*time.Millisecond)
				})
			}
		}
	})

	t.Run("direct_deadline_cancel_and_write_guards", func(t *testing.T) {
		past := func() time.Time { return time.Now().Add(-time.Millisecond) }
		makeJoiner := func(state JoinerState) *JoinerSession {
			j := newJoinerSession(JoinerConfig{NetworkId: "n"}, time.Minute, time.Now().Add(time.Minute), state)
			j.offer = &Offer{AccountId: "a", NetworkId: "n"}
			return j
		}
		makeHolder := func(state HolderState) *HolderSession {
			priv, acc, _ := testAccountKey(t)
			h := newHolderSession(HolderConfig{SignKey: priv, AccountId: acc, NetworkId: "n"}, time.Minute, time.Now().Add(time.Minute))
			h.state = state
			return h
		}

		j := makeJoiner(JoinerStateGranted)
		j.seedClaimed, j.expiresAt = true, past()
		reason, fatal, err := j.beginComplete()
		assert.Equal(t, abortExpired, reason)
		assert.True(t, fatal)
		assert.ErrorIs(t, err, ErrInvalidState)
		assert.Equal(t, JoinerStateFailed, j.Snapshot().State)
		assert.ErrorIs(t, j.Snapshot().Error, ErrExpired)

		j = makeJoiner(JoinerStateGranted)
		j.seedClaimed = true
		close(j.cancelCh)
		_, fatal, err = j.beginComplete()
		assert.True(t, fatal)
		assert.ErrorIs(t, err, ErrInvalidState)
		assert.Equal(t, JoinerStateFailed, j.Snapshot().State)

		j = makeJoiner(JoinerStateOffered)
		j.expiresAt = past()
		_, ok, err := j.setSeedAndAdvance(make([]byte, 32))
		assert.False(t, ok)
		assert.ErrorIs(t, err, ErrExpired)

		h := makeHolder(HolderStateAwaitingApproval)
		require.True(t, h.canApprove())
		h.expiresAt = past()
		assert.False(t, h.canApprove())
		h = makeHolder(HolderStateAwaitingApproval)
		close(h.cancelCh)
		assert.False(t, h.canApprove())

		h = makeHolder(HolderStateAwaitingApproval)
		h.expiresAt = past()
		reason, err = h.tryAdvanceToAwaitingCode("123456")
		assert.Equal(t, abortExpired, reason)
		assert.ErrorIs(t, err, ErrInvalidState)
		assert.Equal(t, HolderStateFailed, h.Snapshot().State)
		assert.ErrorIs(t, h.Snapshot().Error, ErrExpired)
		assert.Empty(t, h.Snapshot().Code)

		h = makeHolder(HolderStateAwaitingApproval)
		close(h.cancelCh)
		_, err = h.tryAdvanceToAwaitingCode("123456")
		assert.ErrorIs(t, err, ErrInvalidState)
		assert.Equal(t, HolderStateFailed, h.Snapshot().State)

		h = makeHolder(HolderStateAwaitingAccept)
		_, err = h.tryAdvanceToAwaitingCode("123456")
		assert.ErrorIs(t, err, ErrInvalidState)
		assert.Empty(t, h.Snapshot().Code)

		timer := time.NewTimer(time.Hour)
		defer timer.Stop()
		reason, stopped, err := checkSessionStopped(make(chan struct{}), false, timer, past())
		assert.True(t, stopped)
		assert.Equal(t, abortExpired, reason)
		assert.ErrorIs(t, err, ErrExpired)

		// Approve expiring while writing code_ready returns ErrInvalidState and ends terminal on both sides.
		priv, acc, _ := testAccountKey(t)
		f := testPipePair(t)
		var hw *HolderSession
		hTr := &hookPipeTransport{
			pipeTransport: &pipeTransport{conn: f.hConn},
			onWrite: func(typ string) error {
				if typ == "code_ready" {
					hw.mu.Lock()
					hw.expiresAt = time.Now()
					hw.mu.Unlock()
				}
				return nil
			},
		}
		hw = newHolderSession(HolderConfig{SignKey: priv, AccountId: acc, NetworkId: "n"}, time.Minute, time.Now().Add(time.Minute))
		go hw.runConnected(hTr, f.p, f.scannerID)
		jw, err := startJoinerOnPipe(JoinerConfig{Peer: PeerInfo{Name: "Dev"}, NetworkId: "n"}, f.jConn, f.p, f.scannerID)
		require.NoError(t, err)
		defer jw.Cancel()
		waitHolderState(t, hw, HolderStateAwaitingApproval, 5*time.Second)
		code, err := hw.Approve()
		assert.Empty(t, code)
		assert.ErrorIs(t, err, ErrInvalidState)
		assert.ErrorIs(t, waitHolderState(t, hw, HolderStateFailed, 5*time.Second).Error, ErrExpired)
		assert.ErrorIs(t, waitJoinerState(t, jw, JoinerStateFailed, 5*time.Second).Error, ErrExpired)

		// SignKey.Raw() returning context.Canceled during seal sends abortRejected without setting KeySent.
		priv2, acc2, _ := testAccountKey(t)
		f2 := testPipePair(t)
		keyWrap := &cancelRawKey{PrivKey: priv2}
		h2, err := startHolderOnPipe(HolderConfig{SignKey: keyWrap, AccountId: acc2, NetworkId: "n"}, f2.hConn, f2.p, f2.scannerID)
		require.NoError(t, err)
		defer h2.Cancel()
		j2, err := startJoinerOnPipe(JoinerConfig{Peer: PeerInfo{Name: "Dev"}, NetworkId: "n"}, f2.jConn, f2.p, f2.scannerID)
		require.NoError(t, err)
		defer j2.Cancel()
		waitHolderState(t, h2, HolderStateAwaitingApproval, 5*time.Second)
		code2, err := h2.Approve()
		require.NoError(t, err)
		waitJoinerState(t, j2, JoinerStateAwaitingCode, 5*time.Second)
		require.NoError(t, j2.SubmitCode(code2))
		waitJoinerState(t, j2, JoinerStateOffered, 5*time.Second)
		keyWrap.failRaw.Store(true)
		require.NoError(t, j2.ConfirmOffer())
		h2Fail := waitHolderState(t, h2, HolderStateFailed, 5*time.Second)
		assert.False(t, h2Fail.KeySent)
		assert.ErrorIs(t, h2Fail.Error, ErrRejected)
		j2Fail := waitJoinerState(t, j2, JoinerStateFailed, 5*time.Second)
		assert.ErrorIs(t, j2Fail.Error, ErrRejected)

		// SignKey.Sign() returning context.Canceled at offer sends abortRejected without setting KeySent.
		priv3, acc3, _ := testAccountKey(t)
		f3 := testPipePair(t)
		signWrap := &cancelRawKey{PrivKey: priv3}
		signWrap.failSign.Store(true)
		h3, err := startHolderOnPipe(HolderConfig{SignKey: signWrap, AccountId: acc3, NetworkId: "n"}, f3.hConn, f3.p, f3.scannerID)
		require.NoError(t, err)
		defer h3.Cancel()
		j3, err := startJoinerOnPipe(JoinerConfig{Peer: PeerInfo{Name: "Dev"}, NetworkId: "n"}, f3.jConn, f3.p, f3.scannerID)
		require.NoError(t, err)
		defer j3.Cancel()
		waitHolderState(t, h3, HolderStateAwaitingApproval, 5*time.Second)
		code3, err := h3.Approve()
		require.NoError(t, err)
		waitJoinerState(t, j3, JoinerStateAwaitingCode, 5*time.Second)
		require.NoError(t, j3.SubmitCode(code3))
		h3Fail := waitHolderState(t, h3, HolderStateFailed, 5*time.Second)
		assert.False(t, h3Fail.KeySent)
		assert.ErrorIs(t, h3Fail.Error, ErrRejected)
		j3Fail := waitJoinerState(t, j3, JoinerStateFailed, 5*time.Second)
		assert.ErrorIs(t, j3Fail.Error, ErrRejected)

		// Wrong frame type or empty peerId in HolderStateGranted fails with ErrGrantUnconfirmed and aborts peer.
		for _, tc := range []struct {
			name  string
			frame string
		}{
			{"wrong_type", `{"type":"accept","peerId":"p"}`},
			{"empty_peer_id", `{"type":"done","peerId":""}`},
		} {
			priv4, acc4, _ := testAccountKey(t)
			f4 := testPipePair(t)
			h4, err := startHolderOnPipe(HolderConfig{SignKey: priv4, AccountId: acc4, NetworkId: "n"}, f4.hConn, f4.p, f4.scannerID)
			require.NoError(t, err)
			defer h4.Cancel()
			j4, err := startJoinerOnPipe(JoinerConfig{Peer: PeerInfo{Name: "Dev"}, NetworkId: "n"}, f4.jConn, f4.p, f4.scannerID)
			require.NoError(t, err)
			defer j4.Cancel()
			waitHolderState(t, h4, HolderStateAwaitingApproval, 5*time.Second)
			code4, err := h4.Approve()
			require.NoError(t, err)
			waitJoinerState(t, j4, JoinerStateAwaitingCode, 5*time.Second)
			require.NoError(t, j4.SubmitCode(code4))
			waitJoinerState(t, j4, JoinerStateOffered, 5*time.Second)
			require.NoError(t, j4.ConfirmOffer())
			waitHolderState(t, h4, HolderStateGranted, 5*time.Second)
			waitJoinerState(t, j4, JoinerStateGranted, 5*time.Second)
			require.NoError(t, writeFramed(f4.jConn, []byte(tc.frame)))
			h4Fail := waitHolderState(t, h4, HolderStateFailed, 5*time.Second)
			assert.True(t, h4Fail.KeySent, tc.name)
			assert.ErrorIs(t, h4Fail.Error, ErrGrantUnconfirmed, tc.name)
			j4Fail := waitJoinerState(t, j4, JoinerStateFailed, 5*time.Second)
			assert.ErrorIs(t, j4Fail.Error, ErrProtocolError, tc.name)
		}

		// Failed grant frame write transitions holder to HolderStateFailed with ErrGrantUnconfirmed and KeySent=true.
		priv5, acc5, _ := testAccountKey(t)
		f5 := testPipePair(t)
		hTr5 := &hookPipeTransport{
			pipeTransport: &pipeTransport{conn: f5.hConn},
			onWrite: func(typ string) error {
				if typ == "grant" {
					return errors.New("injected grant write failure")
				}
				return nil
			},
		}
		h5 := newHolderSession(HolderConfig{SignKey: priv5, AccountId: acc5, NetworkId: "n"}, time.Minute, time.Now().Add(time.Minute))
		go h5.runConnected(hTr5, f5.p, f5.scannerID)
		defer h5.Cancel()
		j5, err := startJoinerOnPipe(JoinerConfig{Peer: PeerInfo{Name: "Dev"}, NetworkId: "n"}, f5.jConn, f5.p, f5.scannerID)
		require.NoError(t, err)
		defer j5.Cancel()
		waitHolderState(t, h5, HolderStateAwaitingApproval, 5*time.Second)
		code5, err := h5.Approve()
		require.NoError(t, err)
		waitJoinerState(t, j5, JoinerStateAwaitingCode, 5*time.Second)
		require.NoError(t, j5.SubmitCode(code5))
		waitJoinerState(t, j5, JoinerStateOffered, 5*time.Second)
		require.NoError(t, j5.ConfirmOffer())
		h5Fail := waitHolderState(t, h5, HolderStateFailed, 5*time.Second)
		assert.True(t, h5Fail.KeySent)
		assert.ErrorIs(t, h5Fail.Error, ErrGrantUnconfirmed)
	})

	t.Run("secrets_are_zeroed_on_cleanup_and_take_seed", func(t *testing.T) {
		p := payload{raw: []byte{1, 2, 3, 4}, secret: [16]byte{5, 6, 7, 8}}
		rawRef := p.raw
		p.zero()
		assert.Equal(t, make([]byte, 4), rawRef)
		assert.Equal(t, [16]byte{}, p.secret)
		assert.Nil(t, p.raw)

		var keys cpaceKeys
		keys.jConfirm[0], keys.hConfirm[0], keys.grantKey[0] = 1, 2, 3
		keys.zero()
		assert.Equal(t, cpaceKeys{}, keys)

		ch, err := newCPaceHolder([32]byte{9}, "123456")
		require.NoError(t, err)
		yhRef := ch.yh
		ch.zero()
		assert.Equal(t, make([]byte, len(yhRef)), yhRef)
		assert.Nil(t, ch.rh)

		d := &scannerDialer{initBody: []byte{1, 2, 3}}
		initRef := d.initBody
		d.zero()
		assert.Equal(t, make([]byte, 3), initRef)
		assert.Nil(t, d.initBody)

		jTake := newJoinerSession(JoinerConfig{NetworkId: "n"}, time.Minute, time.Now().Add(time.Minute), JoinerStateGranted)
		takeBuf := bytes.Repeat([]byte{7}, 32)
		jTake.seed, jTake.offer = takeBuf, &Offer{AccountId: "a", NetworkId: "n"}
		gotAcc, gotSeed, takeErr := jTake.TakeSeed()
		require.NoError(t, takeErr)
		assert.Equal(t, "a", gotAcc)
		assert.Equal(t, bytes.Repeat([]byte{7}, 32), gotSeed)
		assert.Equal(t, make([]byte, 32), takeBuf, "TakeSeed must zero session seed backing buffer")

		jZero := newJoinerSession(JoinerConfig{NetworkId: "n"}, time.Minute, time.Now().Add(time.Minute), JoinerStateGranted)
		zeroBuf := bytes.Repeat([]byte{9}, 32)
		jZero.seed = zeroBuf
		jZero.zeroSeed()
		assert.Equal(t, make([]byte, 32), zeroBuf, "zeroSeed must zero session seed backing buffer")
		assert.Nil(t, jZero.seed)

		// Verify call-site seed zeroing when OnGranted returns an error without calling TakeSeed.
		priv, acc, _ := testAccountKey(t)
		f := testPipePair(t)
		var jp atomic.Pointer[JoinerSession]
		backingCh := make(chan []byte, 1)
		h, err := startHolderOnPipe(HolderConfig{SignKey: priv, AccountId: acc, NetworkId: "n"}, f.hConn, f.p, f.scannerID)
		require.NoError(t, err)
		defer h.Cancel()
		j, err := startJoinerOnPipe(JoinerConfig{
			Peer:      PeerInfo{Name: "Dev"},
			NetworkId: "n",
			OnGranted: func() error {
				s := jp.Load()
				s.mu.Lock()
				backingCh <- s.seed
				s.mu.Unlock()
				return errors.New("boot failed")
			},
		}, f.jConn, f.p, f.scannerID)
		require.NoError(t, err)
		jp.Store(j)
		defer j.Cancel()
		waitHolderState(t, h, HolderStateAwaitingApproval, 5*time.Second)
		code, err := h.Approve()
		require.NoError(t, err)
		waitJoinerState(t, j, JoinerStateAwaitingCode, 5*time.Second)
		require.NoError(t, j.SubmitCode(code))
		waitJoinerState(t, j, JoinerStateOffered, 5*time.Second)
		require.NoError(t, j.ConfirmOffer())
		backing := <-backingCh
		waitJoinerState(t, j, JoinerStateFailed, 5*time.Second)
		assert.Equal(t, make([]byte, 32), backing, "failed OnGranted must zero untaken seed backing array")
		_, lateSeed, takeErr := j.TakeSeed()
		assert.ErrorIs(t, takeErr, ErrInvalidState)
		assert.Nil(t, lateSeed)
	})
}

func TestTransport_ShutdownAndRedialGuards(t *testing.T) {
	srv := startTestRelay(t)

	startRefusingDisplayer := func(t *testing.T, r role, n int, afterClose func(db *displayerBind)) (*displayerBind, *atomic.Int32) {
		t.Helper()
		ctx := context.Background()
		db, err := bindDisplayer(ctx, r, []string{srv.URL}, true)
		require.NoError(t, err)
		db.acceptStop()
		<-db.acceptDone
		loopCtx, loopCancel := context.WithCancel(context.Background())
		db.acceptStop = loopCancel
		db.acceptDone = make(chan struct{})
		dials := &atomic.Int32{}
		go func() {
			defer close(db.acceptDone)
			for {
				in, err := db.ep.AcceptIncoming(loopCtx)
				if err != nil {
					return
				}
				k := int(dials.Add(1))
				if k > n {
					db.inFlight.Add(1)
					db.inFlightWG.Add(1)
					go db.handleIncoming(in)
					continue
				}
				db.inFlightWG.Add(1)
				go func() {
					defer db.inFlightWG.Done()
					acc, err := in.Accept()
					if err != nil {
						return
					}
					c, err := acc.Connection(loopCtx)
					if err != nil {
						return
					}
					if st, err := c.AcceptStream(loopCtx); err == nil {
						_, _ = readFramed(st, maxFrame)
					}
					_ = c.CloseWithError(0, "refused")
					if afterClose != nil && k == n {
						afterClose(db)
					}
				}()
			}
		}()
		return db, dials
	}

	t.Run("cancel_mid_handshake_at_slow_rtt_never_reports_busy", func(t *testing.T) {
		slowURL := startProxy(t, srv.URL, 120*time.Millisecond).url() // 240ms RTT
		priv, acc, _ := testAccountKey(t)
		db, err := bindDisplayer(context.Background(), roleHolder, []string{srv.URL}, true)
		require.NoError(t, err)
		cfg, err := validateAndSanitizeHolderConfig(HolderConfig{Mode: ModeDisplay, SignKey: priv, AccountId: acc, NetworkId: "n"})
		require.NoError(t, err)
		h := newHolderSession(cfg, time.Minute, time.Now().Add(time.Minute))
		h.payloadStr = db.encoded
		go h.runDisplay(db)

		p := copyDisplayPayload(db)
		p.relayURL = slowURL
		cancelDone := make(chan struct{})
		go func() {
			defer close(cancelDone)
			for db.inFlight.Load() == 0 {
				time.Sleep(time.Millisecond)
			}
			h.Cancel()
		}()

		start := time.Now()
		d, err := dialDisplayer(context.Background(), p, true)
		if err == nil {
			j := newJoinerSession(JoinerConfig{Peer: PeerInfo{Name: "Dev"}, NetworkId: "n"}, time.Minute, time.Now().Add(time.Minute), JoinerStateConnected)
			go j.runConnectedWithDialer(d.tr, p, d.scannerID, d.dialer)
			select {
			case <-j.doneCh:
			case <-time.After(5 * time.Second):
				go j.Cancel()
				require.FailNow(t, "joiner did not end on cancelled displayer")
			}
			err = j.Snapshot().Error
		}
		<-cancelDone
		assert.NotErrorIs(t, err, ErrBusy, "cancelled displayer must never report ErrBusy")
		assert.True(t, errors.Is(err, ErrRejected) || errors.Is(err, ErrPeerDisconnected), "unexpected err: %v", err)
		assert.Less(t, time.Since(start), 5*time.Second)
	})

	t.Run("second_scanner_into_claimed_session_at_slow_rtt_fast_busy", func(t *testing.T) {
		slowURL := startProxy(t, srv.URL, 80*time.Millisecond).url() // 160ms RTT
		r := startRig(t, srv.URL, false, Timeouts{})
		defer r.h.Cancel()
		defer r.j.Cancel()
		r.advance(t, "awaiting_approval")

		p, err := parsePayload(r.h.Snapshot().Payload, parseOptions{allowInsecure: true})
		require.NoError(t, err)
		p.relayURL = slowURL

		start := time.Now()
		d, err := dialDisplayer(context.Background(), p, true)
		if err == nil {
			j := newJoinerSession(JoinerConfig{Peer: PeerInfo{Name: "Second"}, NetworkId: "n"}, time.Minute, time.Now().Add(time.Minute), JoinerStateConnected)
			go j.runConnectedWithDialer(d.tr, p, d.scannerID, d.dialer)
			select {
			case <-j.doneCh:
			case <-time.After(5 * time.Second):
				go j.Cancel()
				require.FailNow(t, "second scanner did not end on claimed session")
			}
			err = j.Snapshot().Error
		}
		assert.ErrorIs(t, err, ErrBusy)
		assert.Less(t, time.Since(start), 5*time.Second)
	})

	t.Run("displayer_vanished_during_redial_returns_peer_disconnected_not_busy", func(t *testing.T) {
		origDelay := admissionRetryDelay
		admissionRetryDelay = 30 * time.Millisecond
		t.Cleanup(func() { admissionRetryDelay = origDelay })

		db, _ := startRefusingDisplayer(t, roleHolder, 1, func(db *displayerBind) {
			go func() {
				db.acceptStop()
				<-db.acceptDone
				shutdownEndpoint(db.ep)
			}()
		})
		defer db.shutdown(abortRejected)

		j, err := StartJoiner(context.Background(), JoinerConfig{
			Mode:          ModeScan,
			Payload:       db.encoded,
			RelayURLs:     []string{srv.URL},
			AllowInsecure: true,
			Peer:          PeerInfo{Name: "Dev"},
			NetworkId:     "n",
		})
		if err == nil {
			<-j.doneCh
			err = j.Snapshot().Error
		}
		assert.ErrorIs(t, err, ErrPeerDisconnected)
		assert.NotErrorIs(t, err, ErrBusy)
	})

	t.Run("redial_joiner_and_holder_scan_cancel_fast_and_approve_nonblocking", func(t *testing.T) {
		origDelay := admissionRetryDelay
		admissionRetryDelay = 30 * time.Millisecond
		t.Cleanup(func() { admissionRetryDelay = origDelay })

		// Joiner scan cancels fast while redialing against endless refusals.
		dbEndless, _ := startRefusingDisplayer(t, roleHolder, 1<<30, nil)
		defer dbEndless.shutdown(abortRejected)
		jCancel, err := StartJoiner(context.Background(), JoinerConfig{
			Mode:          ModeScan,
			Payload:       dbEndless.encoded,
			RelayURLs:     []string{srv.URL},
			AllowInsecure: true,
			Peer:          PeerInfo{Name: "Dev"},
			NetworkId:     "n",
		})
		require.NoError(t, err)
		time.Sleep(50 * time.Millisecond)
		c0 := time.Now()
		jCancel.Cancel()
		assert.Less(t, time.Since(c0), 2*time.Second)
		assert.ErrorIs(t, jCancel.Snapshot().Error, ErrRejected)

		// Holder scan redials after 2 refusals, Approve returns immediately during redial,
		// and session still connects cleanly once refusals stop.
		dbHolderScan, dialsH := startRefusingDisplayer(t, roleJoiner, 2, nil)
		defer dbHolderScan.shutdown(abortRejected)
		jDisp := newJoinerSession(JoinerConfig{Peer: PeerInfo{Name: "Dev"}, NetworkId: "n"}, time.Minute, time.Now().Add(time.Minute), JoinerStateWaiting)
		jDisp.payloadStr = dbHolderScan.encoded
		go jDisp.runDisplay(dbHolderScan)
		defer jDisp.Cancel()

		priv, acc, _ := testAccountKey(t)
		hScan, err := StartHolder(context.Background(), HolderConfig{
			Mode:          ModeScan,
			Payload:       dbHolderScan.encoded,
			RelayURLs:     []string{srv.URL},
			AllowInsecure: true,
			SignKey:       priv,
			AccountId:     acc,
			NetworkId:     "n",
		})
		require.NoError(t, err)
		defer hScan.Cancel()

		a0 := time.Now()
		_, appErr := hScan.Approve()
		assert.ErrorIs(t, appErr, ErrInvalidState)
		assert.Less(t, time.Since(a0), 500*time.Millisecond, "Approve must not block while redialing")

		waitHolderState(t, hScan, HolderStateAwaitingApproval, 3*time.Second)
		assert.GreaterOrEqual(t, dialsH.Load(), int32(3))
	})

	t.Run("no_redial_after_first_peer_frame", func(t *testing.T) {
		ctx := context.Background()
		t.Run("joiner_scan", func(t *testing.T) {
			db, err := bindDisplayer(ctx, roleHolder, []string{srv.URL}, true)
			require.NoError(t, err)
			defer db.shutdown(abortRejected)
			db.acceptStop()
			<-db.acceptDone
			loopCtx, loopCancel := context.WithCancel(ctx)
			db.acceptStop = loopCancel
			db.acceptDone = make(chan struct{})

			closeNow := make(chan struct{})
			var dials atomic.Int32
			go func() {
				defer close(db.acceptDone)
				for {
					in, err := db.ep.AcceptIncoming(loopCtx)
					if err != nil {
						return
					}
					dials.Add(1)
					acc, err := in.Accept()
					if err != nil {
						continue
					}
					c, err := acc.Connection(loopCtx)
					if err != nil {
						continue
					}
					st, err := c.AcceptStream(loopCtx)
					if err != nil {
						continue
					}
					_, _ = readFramed(st, maxFrame) // init
					hello, err := readFramed(st, maxFrame)
					if err != nil {
						continue
					}
					ch, err := newCPaceHolder(transcriptHash(db.payload.raw, c.RemoteID().Bytes(), hello), "123456")
					if err != nil {
						continue
					}
					_ = writeFramed(st, marshalReady())
					body, _ := json.Marshal(codeReadyMsg{Type: "code_ready", Yh: ch.yh})
					_ = writeFramed(st, body)
					select {
					case <-closeNow:
					case <-loopCtx.Done():
					}
					_ = c.CloseWithError(0, "refused")
				}
			}()

			j, err := StartJoiner(ctx, JoinerConfig{
				Mode:          ModeScan,
				Payload:       db.encoded,
				RelayURLs:     []string{srv.URL},
				AllowInsecure: true,
				Peer:          PeerInfo{Name: "Dev"},
				NetworkId:     "n",
			})
			require.NoError(t, err)
			waitJoinerState(t, j, JoinerStateAwaitingCode, 3*time.Second)
			close(closeNow)
			<-j.doneCh
			assert.Equal(t, int32(1), dials.Load(), "joiner must not redial after receiving first peer frame")
			assert.ErrorIs(t, j.Snapshot().Error, ErrBusy)
		})

		t.Run("holder_scan", func(t *testing.T) {
			db, err := bindDisplayer(ctx, roleJoiner, []string{srv.URL}, true)
			require.NoError(t, err)
			defer db.shutdown(abortRejected)
			db.acceptStop()
			<-db.acceptDone
			loopCtx, loopCancel := context.WithCancel(ctx)
			db.acceptStop = loopCancel
			db.acceptDone = make(chan struct{})

			closeNow := make(chan struct{})
			var dials atomic.Int32
			go func() {
				defer close(db.acceptDone)
				for {
					in, err := db.ep.AcceptIncoming(loopCtx)
					if err != nil {
						return
					}
					dials.Add(1)
					acc, err := in.Accept()
					if err != nil {
						continue
					}
					c, err := acc.Connection(loopCtx)
					if err != nil {
						continue
					}
					st, err := c.AcceptStream(loopCtx)
					if err != nil {
						continue
					}
					_, _ = readFramed(st, maxFrame) // init
					_ = writeFramed(st, marshalReady())
					hello, _ := json.Marshal(helloMsg{Type: "hello", Name: "Dev"})
					_ = writeFramed(st, hello)
					select {
					case <-closeNow:
					case <-loopCtx.Done():
					}
					_ = c.CloseWithError(0, "refused")
				}
			}()

			priv, acc, _ := testAccountKey(t)
			h, err := StartHolder(ctx, HolderConfig{
				Mode:          ModeScan,
				Payload:       db.encoded,
				RelayURLs:     []string{srv.URL},
				AllowInsecure: true,
				SignKey:       priv,
				AccountId:     acc,
				NetworkId:     "n",
			})
			require.NoError(t, err)
			waitHolderState(t, h, HolderStateAwaitingApproval, 3*time.Second)
			close(closeNow)
			<-h.doneCh
			assert.Equal(t, int32(1), dials.Load(), "holder must not redial after receiving first peer frame")
			assert.ErrorIs(t, h.Snapshot().Error, ErrBusy)
		})
	})

	t.Run("shutdown_drains_queued_clears_alpns_and_claim_dismisses_idle_peer_fast", func(t *testing.T) {
		ctx := context.Background()
		db, err := bindDisplayer(ctx, roleHolder, []string{srv.URL}, true)
		require.NoError(t, err)
		payloadCopy := copyDisplayPayload(db)
		rawRef := db.payload.raw

		// Pause acceptLoop so a fresh dial sits in the listener queue, and hold
		// inFlightWG briefly so SetALPNs completes before shutdownEndpoint runs.
		db.acceptStop()
		<-db.acceptDone
		queuedEP, addr := rawScanner(t, ctx, payloadCopy)
		defer shutdownEndpoint(queuedEP)
		queuedConn, err := queuedEP.Connect(ctx, addr, ALPN)
		require.NoError(t, err)

		db.inFlightWG.Add(1)
		shutdownDone := make(chan struct{})
		go func() {
			defer close(shutdownDone)
			db.shutdown(abortRejected)
		}()

		select {
		case <-queuedConn.Context().Done():
		case <-time.After(2 * time.Second):
			db.inFlightWG.Done()
			require.FailNow(t, "queued incoming connection was not drained during shutdown")
		}
		assert.ErrorIs(t, classifyPeerCloseError(context.Cause(queuedConn.Context())), ErrRejected)

		// After receiverCloseFlush + drainQueuedIncoming, SetALPNs([]string{})
		// must actively reject late dials before shutdownEndpoint runs.
		time.Sleep(receiverCloseFlush + drainIncomingBudget + 30*time.Millisecond)
		lateEP, lateAddr := rawScanner(t, ctx, payloadCopy)
		defer shutdownEndpoint(lateEP)
		dialCtx, dialCancel := context.WithTimeout(ctx, 500*time.Millisecond)
		_, lateErr := lateEP.Connect(dialCtx, lateAddr, ALPN)
		dialCancel()
		assert.Error(t, lateErr, "late dial after SetALPNs must fail fast")

		db.inFlightWG.Done()
		<-shutdownDone
		assert.Equal(t, make([]byte, len(rawRef)), rawRef, "shutdown must zero displayer payload bytes")

		priv, acc, _ := testAccountKey(t)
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
		idleEP, addr2 := rawScanner(t, ctx, p)
		defer shutdownEndpoint(idleEP)
		idleConn, err := idleEP.Connect(ctx, addr2, ALPN)
		require.NoError(t, err)
		time.Sleep(20 * time.Millisecond)

		start := time.Now()
		j, err := StartJoiner(ctx, JoinerConfig{
			Mode:          ModeScan,
			Payload:       h.Snapshot().Payload,
			RelayURLs:     []string{srv.URL},
			AllowInsecure: true,
			Peer:          PeerInfo{Name: "Claimer"},
			NetworkId:     "n",
		})
		require.NoError(t, err)
		defer j.Cancel()
		waitHolderState(t, h, HolderStateAwaitingApproval, 3*time.Second)

		// Without cancelling holder, slot claim itself must dismiss the idle pre-claim peer quickly.
		select {
		case <-idleConn.Context().Done():
		case <-time.After(1500 * time.Millisecond):
			require.FailNow(t, "idle pre-claim peer was not dismissed on slot claim")
		}
		assert.Less(t, time.Since(start), 1500*time.Millisecond)
	})

	t.Run("relay_only_on_both_ends", func(t *testing.T) {
		ctx := context.Background()
		db, err := bindDisplayer(ctx, roleHolder, []string{srv.URL}, true)
		require.NoError(t, err)
		defer db.shutdown(abortRejected)
		assert.False(t, db.ep.LocalAddr().IsValid())
		assert.Empty(t, db.ep.Addr().IPAddrs())

		d, err := dialDisplayer(ctx, db.payload, true)
		require.NoError(t, err)
		defer d.tr.abortNow()
		ep := d.tr.(*irohTransport).ep
		assert.False(t, ep.LocalAddr().IsValid())
		assert.Empty(t, ep.Addr().IPAddrs())
	})

	t.Run("redial_to_gone_displayer_cancel_and_expiry", func(t *testing.T) {
		ctx := context.Background()
		for _, tc := range []struct {
			name        string
			cancelAfter time.Duration
			expired     bool
			wantErr     error
		}{
			{name: "gone", wantErr: ErrPeerDisconnected},
			{name: "cancelled", cancelAfter: 250 * time.Millisecond, wantErr: ErrRejected},
			{name: "expired", expired: true, wantErr: ErrExpired},
		} {
			t.Run(tc.name, func(t *testing.T) {
				db, err := bindDisplayer(ctx, roleHolder, []string{srv.URL}, true)
				require.NoError(t, err)
				p := copyDisplayPayload(db)
				db.shutdown(abortRejected)

				ep, addr := rawScanner(t, ctx, p)
				dl := &scannerDialer{
					ep:            ep,
					addr:          addr,
					initBody:      []byte("x"),
					retryDeadline: time.Now().Add(time.Second),
				}
				cancelCh := make(chan struct{})
				if tc.cancelAfter > 0 {
					time.AfterFunc(tc.cancelAfter, func() { close(cancelCh) })
				}
				exp := time.Now().Add(time.Minute)
				if tc.expired {
					exp = time.Now().Add(-time.Millisecond)
				}
				s := time.Now()
				_, err = dl.redial(cancelCh, exp)
				assert.ErrorIs(t, err, tc.wantErr)
				if tc.cancelAfter > 0 {
					assert.Less(t, time.Since(s), tc.cancelAfter+time.Second)
				}
			})
		}
	})

	t.Run("scanner_admission_timeout_bounds_silent_peer", func(t *testing.T) {
		origAck := admissionAckTimeout
		admissionAckTimeout = 250 * time.Millisecond
		t.Cleanup(func() { admissionAckTimeout = origAck })

		ctx := context.Background()
		db, err := bindDisplayer(ctx, roleHolder, []string{srv.URL}, true)
		require.NoError(t, err)
		defer db.shutdown(abortRejected)
		db.acceptStop()
		<-db.acceptDone
		loopCtx, loopCancel := context.WithCancel(ctx)
		db.acceptStop = loopCancel
		db.acceptDone = make(chan struct{})
		go func() {
			defer close(db.acceptDone)
			in, err := db.ep.AcceptIncoming(loopCtx)
			if err != nil {
				return
			}
			acc, err := in.Accept()
			if err != nil {
				return
			}
			c, err := acc.Connection(loopCtx)
			if err != nil {
				return
			}
			// Never send ready: simulates a connection orphaned on a closed listener.
			<-loopCtx.Done()
			_ = c.CloseWithError(0, "done")
		}()

		s := time.Now()
		j, err := StartJoiner(ctx, JoinerConfig{
			Mode:          ModeScan,
			Payload:       db.encoded,
			RelayURLs:     []string{srv.URL},
			AllowInsecure: true,
			Peer:          PeerInfo{Name: "Dev"},
			NetworkId:     "n",
		})
		require.NoError(t, err)
		select {
		case <-j.doneCh:
		case <-time.After(5 * time.Second):
			go j.Cancel()
			require.FailNow(t, "joiner did not end on admission bound")
		}
		assert.ErrorIs(t, j.Snapshot().Error, ErrPeerDisconnected)
		assert.Less(t, time.Since(s), 2*time.Second)
	})

	t.Run("ready_strictness_and_admission_timer_both_roles", func(t *testing.T) {
		origAck := admissionAckTimeout
		admissionAckTimeout = 200 * time.Millisecond
		t.Cleanup(func() { admissionAckTimeout = origAck })

		ch, err := newCPaceHolder([32]byte{}, "123456")
		require.NoError(t, err)
		codeReadyBytes, err := json.Marshal(codeReadyMsg{Type: "code_ready", Yh: ch.yh})
		require.NoError(t, err)
		const readyFrame = `{"type":"ready"}`
		const helloFrame = `{"type":"hello","name":"Dev"}`

		nextByRole := map[string]string{
			"joiner": string(codeReadyBytes),
			"holder": helloFrame,
		}

		for _, roleName := range []string{"joiner", "holder"} {
			nextFrame := nextByRole[roleName]
			for _, tc := range []struct {
				name   string
				scan   bool
				frames []string
				want   error // nil: session stays alive past admissionAckTimeout after ready
			}{
				{"ready_stops_admission_timer", true, []string{readyFrame}, nil},
				{"ready_then_next", true, []string{readyFrame, nextFrame}, nil},
				{"next_without_ready", true, []string{nextFrame}, ErrProtocolError},
				{"ready_twice", true, []string{readyFrame, readyFrame}, ErrProtocolError},
				{"abort_busy_first", true, []string{`{"type":"abort","reason":"busy"}`}, ErrBusy},
				{"displayer_rejects_ready", false, []string{readyFrame}, ErrProtocolError},
				{"silent_peer_hits_admission_bound", true, nil, ErrPeerDisconnected},
			} {
				t.Run(roleName+"/"+tc.name, func(t *testing.T) {
					f := testPipePair(t)
					var dialer *scannerDialer
					if tc.scan {
						dialer = &scannerDialer{initBody: []byte("init")}
					}
					pCopy := f.p
					pCopy.raw = slices.Clone(f.p.raw)

					var (
						doneCh <-chan struct{}
						getErr func() error
						cancel func()
						raw    net.Conn
					)
					if roleName == "joiner" {
						j := newJoinerSession(JoinerConfig{Peer: PeerInfo{Name: "Dev"}, NetworkId: "n"}, time.Minute, time.Now().Add(time.Minute), JoinerStateConnected)
						go j.runConnectedWithDialer(&pipeTransport{conn: f.jConn}, pCopy, f.scannerID, dialer)
						doneCh = j.doneCh
						getErr = func() error { return j.Snapshot().Error }
						cancel = j.Cancel
						raw = f.hConn
					} else {
						priv, acc, _ := testAccountKey(t)
						h := newHolderSession(HolderConfig{SignKey: priv, AccountId: acc, NetworkId: "n"}, time.Minute, time.Now().Add(time.Minute))
						go h.runConnectedWithDialer(&pipeTransport{conn: f.hConn}, pCopy, f.scannerID, dialer)
						doneCh = h.doneCh
						getErr = func() error { return h.Snapshot().Error }
						cancel = h.Cancel
						raw = f.jConn
					}
					go drainConn(raw)
					defer func() { _ = raw.Close() }()

					start := time.Now()
					for _, fr := range tc.frames {
						_ = raw.SetWriteDeadline(time.Now().Add(500 * time.Millisecond))
						if writeFramed(raw, []byte(fr)) != nil {
							break
						}
					}

					if tc.want == nil {
						time.Sleep(admissionAckTimeout + 120*time.Millisecond)
						assert.NoError(t, getErr(), "admitted session must not trip admission timer")
						cancel()
						<-doneCh
						return
					}
					select {
					case <-doneCh:
					case <-time.After(3 * time.Second):
						go cancel()
						require.FailNow(t, "session did not end")
					}
					assert.ErrorIs(t, getErr(), tc.want)
					if tc.name == "silent_peer_hits_admission_bound" {
						assert.Less(t, time.Since(start), 2*time.Second)
					}
				})
			}
		}
	})

	t.Run("redial_restarts_admission_bound_both_roles", func(t *testing.T) {
		origAck := admissionAckTimeout
		origDelay := admissionRetryDelay
		admissionAckTimeout = time.Second
		admissionRetryDelay = 20 * time.Millisecond
		t.Cleanup(func() {
			admissionAckTimeout = origAck
			admissionRetryDelay = origDelay
		})

		ctx := context.Background()
		for _, dispRole := range []role{roleHolder, roleJoiner} {
			t.Run(fmt.Sprintf("displayer=%d", dispRole), func(t *testing.T) {
				db, err := bindDisplayer(ctx, dispRole, []string{srv.URL}, true)
				require.NoError(t, err)
				defer db.shutdown(abortRejected)
				db.acceptStop()
				<-db.acceptDone
				loopCtx, loopStop := context.WithCancel(ctx)
				db.acceptStop, db.acceptDone = loopStop, make(chan struct{})

				lastInit := make(chan time.Time, 1)
				go func() {
					defer close(db.acceptDone)
					for i := 0; ; i++ {
						in, err := db.ep.AcceptIncoming(loopCtx)
						if err != nil {
							return
						}
						acc, err := in.Accept()
						if err != nil {
							continue
						}
						c, err := acc.Connection(loopCtx)
						if err != nil {
							continue
						}
						st, err := c.AcceptStream(loopCtx)
						if err != nil {
							continue
						}
						_, _ = readFramed(st, maxFrame)
						if i < 2 {
							time.Sleep(600 * time.Millisecond)
							_ = c.CloseWithError(0, "refused")
							continue
						}
						lastInit <- time.Now()
					}
				}()

				var endErr error
				if dispRole == roleHolder {
					j, err := StartJoiner(ctx, JoinerConfig{
						Mode:          ModeScan,
						Payload:       db.encoded,
						RelayURLs:     []string{srv.URL},
						AllowInsecure: true,
						Peer:          PeerInfo{Name: "Dev"},
						NetworkId:     "n",
					})
					require.NoError(t, err)
					select {
					case <-j.doneCh:
					case <-time.After(5 * time.Second):
						go j.Cancel()
						require.FailNow(t, "joiner did not end after redial")
					}
					endErr = j.Snapshot().Error
				} else {
					priv, acc, _ := testAccountKey(t)
					h, err := StartHolder(ctx, HolderConfig{
						Mode:          ModeScan,
						Payload:       db.encoded,
						RelayURLs:     []string{srv.URL},
						AllowInsecure: true,
						SignKey:       priv,
						AccountId:     acc,
						NetworkId:     "n",
					})
					require.NoError(t, err)
					select {
					case <-h.doneCh:
					case <-time.After(5 * time.Second):
						go h.Cancel()
						require.FailNow(t, "holder did not end after redial")
					}
					endErr = h.Snapshot().Error
				}

				var at time.Time
				select {
				case at = <-lastInit:
				case <-time.After(3 * time.Second):
					require.FailNow(t, "scanner did not reach third redial init")
				}
				waited := time.Since(at)
				assert.ErrorIs(t, endErr, ErrPeerDisconnected)
				assert.GreaterOrEqual(t, waited, admissionAckTimeout/2, "redial must get a fresh admission bound")
			})
		}
	})

	t.Run("claimed_end_reaches_mid_handshake_second_scanner", func(t *testing.T) {
		slowURL := startProxy(t, srv.URL, 160*time.Millisecond).url() // 320ms RTT
		priv, acc, _ := testAccountKey(t)
		db, err := bindDisplayer(context.Background(), roleHolder, []string{srv.URL}, true)
		require.NoError(t, err)
		cfg, err := validateAndSanitizeHolderConfig(HolderConfig{Mode: ModeDisplay, SignKey: priv, AccountId: acc, NetworkId: "n"})
		require.NoError(t, err)
		h := newHolderSession(cfg, time.Minute, time.Now().Add(time.Minute))
		h.payloadStr = db.encoded
		go h.runDisplay(db)

		p := copyDisplayPayload(db)
		d, err := dialDisplayer(context.Background(), p, true)
		require.NoError(t, err)
		j := newJoinerSession(JoinerConfig{Peer: PeerInfo{Name: "First"}, NetworkId: "n"}, time.Minute, time.Now().Add(time.Minute), JoinerStateConnected)
		go j.runConnectedWithDialer(d.tr, p, d.scannerID, d.dialer)
		defer j.Cancel()
		waitHolderState(t, h, HolderStateAwaitingApproval, 5*time.Second)

		cancelDone := make(chan struct{})
		go func() {
			defer close(cancelDone)
			for db.inFlight.Load() == 0 {
				time.Sleep(100 * time.Microsecond)
			}
			h.Cancel()
		}()

		p2 := copyDisplayPayload(db)
		p2.relayURL = slowURL
		start := time.Now()
		d2, err := dialDisplayer(context.Background(), p2, true)
		if err == nil {
			j2 := newJoinerSession(JoinerConfig{Peer: PeerInfo{Name: "Second"}, NetworkId: "n"}, time.Minute, time.Now().Add(time.Minute), JoinerStateConnected)
			go j2.runConnectedWithDialer(d2.tr, p2, d2.scannerID, d2.dialer)
			select {
			case <-j2.doneCh:
			case <-time.After(5 * time.Second):
				go j2.Cancel()
				require.FailNow(t, "mid-handshake second scanner did not end")
			}
			err = j2.Snapshot().Error
		}
		<-cancelDone
		assert.Less(t, time.Since(start), 3*time.Second, "mid-handshake second scanner must finish promptly (err=%v)", err)
		assert.True(t, errors.Is(err, ErrBusy) || errors.Is(err, ErrRejected), "expected busy/rejected, got %v", err)
	})
}

type cancelRawKey struct {
	crypto.PrivKey
	failRaw  atomic.Bool
	failSign atomic.Bool
}

func (k *cancelRawKey) Raw() ([]byte, error) {
	if k.failRaw.Load() {
		return nil, context.Canceled
	}
	return k.PrivKey.Raw()
}

func (k *cancelRawKey) Sign(data []byte) ([]byte, error) {
	if k.failSign.Load() {
		return nil, context.Canceled
	}
	return k.PrivKey.Sign(data)
}

func TestPairing_DefaultAdmissionBoundWindow(t *testing.T) {
	t.Run("admits_ready_after_4200ms_stall", func(t *testing.T) {
		f := testPipePair(t)
		pCopy := f.p
		pCopy.raw = slices.Clone(f.p.raw)
		j := newJoinerSession(JoinerConfig{Peer: PeerInfo{Name: "Dev"}, NetworkId: "n"}, time.Minute, time.Now().Add(time.Minute), JoinerStateConnected)
		go j.runConnectedWithDialer(&pipeTransport{conn: f.jConn}, pCopy, f.scannerID, &scannerDialer{initBody: []byte("init")})
		go drainConn(f.hConn)
		defer func() { _ = f.hConn.Close() }()

		time.Sleep(4200 * time.Millisecond)
		_ = f.hConn.SetWriteDeadline(time.Now().Add(500 * time.Millisecond))
		require.NoError(t, writeFramed(f.hConn, []byte(`{"type":"ready"}`)))
		time.Sleep(1100 * time.Millisecond)
		assert.NoError(t, j.Snapshot().Error, "default admission bound must tolerate a 4.2s stall before ready")
		j.Cancel()
		<-j.doneCh
	})

	t.Run("silent_peer_fails_between_4500ms_and_7s", func(t *testing.T) {
		f := testPipePair(t)
		pCopy := f.p
		pCopy.raw = slices.Clone(f.p.raw)
		start := time.Now()
		j := newJoinerSession(JoinerConfig{Peer: PeerInfo{Name: "Dev"}, NetworkId: "n"}, time.Minute, time.Now().Add(time.Minute), JoinerStateConnected)
		go j.runConnectedWithDialer(&pipeTransport{conn: f.jConn}, pCopy, f.scannerID, &scannerDialer{initBody: []byte("init")})
		go drainConn(f.hConn)
		defer func() { _ = f.hConn.Close() }()

		select {
		case <-j.doneCh:
		case <-time.After(7 * time.Second):
			j.Cancel()
			require.FailNow(t, "silent peer exceeded 7s admission bound")
		}
		elapsed := time.Since(start)
		assert.ErrorIs(t, j.Snapshot().Error, ErrPeerDisconnected)
		assert.GreaterOrEqual(t, elapsed, 4500*time.Millisecond)
		assert.Less(t, elapsed, 7*time.Second)
	})
}

func TestPairing_TerminalAndLiveStateFrameGuards(t *testing.T) {
	frame := readEvent{frame: []byte(`{"type":"hello","name":"x"}`)}

	for _, tc := range []struct {
		state  HolderState
		reason abortReason
		err    error
	}{
		{HolderStateFailed, abortRejected, ErrRejected},
		{HolderStateCompleted, abortRejected, ErrRejected},
		{HolderStateAwaitingApproval, abortProtocolError, ErrProtocolError},
		{HolderStateAwaitingCode, abortProtocolError, ErrProtocolError},
		{HolderStateAwaitingAccept, abortProtocolError, ErrProtocolError},
	} {
		var reason abortReason
		var got error
		h := newHolderSession(HolderConfig{}, time.Minute, time.Now().Add(time.Minute))
		h.state = tc.state
		done := h.handleFrame(&holderLoopState{failAbort: func(r abortReason, err error) { reason, got = r, err }}, frame)
		assert.True(t, done, tc.state)
		assert.Equal(t, tc.reason, reason, tc.state)
		assert.ErrorIs(t, got, tc.err, tc.state)
	}

	for _, tc := range []struct {
		state  JoinerState
		reason abortReason
		err    error
	}{
		{JoinerStateFailed, abortRejected, ErrRejected},
		{JoinerStateCompleted, abortRejected, ErrRejected},
		{JoinerStateConnected, abortProtocolError, ErrProtocolError},
		{JoinerStateAwaitingCode, abortProtocolError, ErrProtocolError},
		{JoinerStateOffered, abortProtocolError, ErrProtocolError},
		{JoinerStateGranted, abortProtocolError, ErrProtocolError},
	} {
		var reason abortReason
		var got error
		j := newJoinerSession(JoinerConfig{}, time.Minute, time.Now().Add(time.Minute), tc.state)
		done := j.handleFrame(&joinerLoopState{failAbort: func(r abortReason, err error) { reason, got = r, err }}, frame)
		assert.True(t, done, tc.state)
		assert.Equal(t, tc.reason, reason, tc.state)
		assert.ErrorIs(t, got, tc.err, tc.state)
	}

	for _, typ := range []string{"accept", "hello", "ready", "grant"} {
		h := newHolderSession(HolderConfig{}, time.Minute, time.Now().Add(time.Minute))
		h.state, h.keySent = HolderStateGranted, true
		var got error
		raw := []byte(`{"type":"` + typ + `","peerId":"peer-1"}`)
		require.True(t, h.handleFrame(&holderLoopState{failAbort: func(_ abortReason, err error) { got = err }}, readEvent{frame: raw}))
		assert.ErrorIs(t, got, ErrGrantUnconfirmed, typ)
		assert.NotEqual(t, HolderStateCompleted, h.getState(), typ)
	}
}
