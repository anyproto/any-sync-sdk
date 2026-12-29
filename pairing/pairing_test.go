package pairing

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tmc/go-iroh/iroh"
	"github.com/tmc/go-iroh/key"
	"github.com/tmc/go-iroh/netaddr"
	"github.com/tmc/go-iroh/relay"
	"github.com/tmc/go-iroh/relayserver"
)

func testEndpointID(t *testing.T) [32]byte {
	t.Helper()
	sk, err := key.GenerateSecretKey()
	require.NoError(t, err)
	return sk.Public().EndpointID().Bytes()
}

func testAccountKey(t *testing.T) (priv crypto.PrivKey, accountId string, seed []byte) {
	t.Helper()
	priv, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	raw, err := priv.Raw()
	require.NoError(t, err)
	return priv, priv.GetPublic().Account(), append([]byte(nil), raw[:ed25519.SeedSize]...)
}

func waitJoinerState(t *testing.T, s *JoinerSession, want JoinerState, timeout time.Duration) JoinerSnapshot {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		snap := s.Snapshot()
		if snap.State == want || (snap.State.Terminal() && snap.State != want) {
			require.Equal(t, want, snap.State, "unexpected terminal error: %v", snap.Error)
			return snap
		}
		time.Sleep(10 * time.Millisecond)
	}
	snap := s.Snapshot()
	require.Equal(t, want, snap.State, "timed out waiting for joiner state %s (got %s, err=%v)", want, snap.State, snap.Error)
	return snap
}

func waitHolderState(t *testing.T, s *HolderSession, want HolderState, timeout time.Duration) HolderSnapshot {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		snap := s.Snapshot()
		if snap.State == want || (snap.State.Terminal() && snap.State != want) {
			require.Equal(t, want, snap.State, "unexpected terminal error: %v", snap.Error)
			return snap
		}
		time.Sleep(10 * time.Millisecond)
	}
	snap := s.Snapshot()
	require.Equal(t, want, snap.State, "timed out waiting for holder state %s (got %s, err=%v)", want, snap.State, snap.Error)
	return snap
}

func TestPayload_EncodeParseAndValidation(t *testing.T) {
	displayerID := testEndpointID(t)
	var secret [16]byte
	for i := range secret {
		secret[i] = byte(i + 1)
	}

	encoded, out, err := EncodePayload(Payload{
		DisplayerRole: RoleJoiner,
		DisplayerID:   displayerID,
		Secret:        secret,
		RelayURL:      "HTTPS://Relay-1.Any.Org/",
	}, false)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(encoded, PayloadPrefix))
	assert.Equal(t, strings.ToUpper(encoded), encoded)
	assert.NotContains(t, encoded, "=")
	assert.Equal(t, "https://relay-1.any.org", out.RelayURL)

	// Case-insensitive parse and trailing-slash allowlist normalization.
	parsed, err := ParsePayload("  "+strings.ToLower(encoded)+"\n", ParseOptions{
		CallerRole:    RoleHolder,
		AllowedRelays: []string{"https://RELAY-1.any.org/"},
	})
	require.NoError(t, err)
	assert.Equal(t, out.Raw, parsed.Raw)
	assert.Equal(t, out.DisplayerID, parsed.DisplayerID)
	assert.Equal(t, out.Secret, parsed.Secret)
	assert.Equal(t, out.RelayURL, parsed.RelayURL)
	assert.Equal(t, RoleJoiner, parsed.DisplayerRole)

	// Wrong role rejected.
	_, err = ParsePayload(encoded, ParseOptions{CallerRole: RoleJoiner})
	require.ErrorIs(t, err, ErrWrongRole)

	// Unlisted relay rejected when allowlist is set.
	_, err = ParsePayload(encoded, ParseOptions{
		CallerRole:    RoleHolder,
		AllowedRelays: []string{"https://relay-2.any.org"},
	})
	require.ErrorIs(t, err, ErrBadPayload)

	// Trailing bytes rejected.
	withTrailing := append(append([]byte(nil), out.Raw...), 0x00)
	trailingToken := PayloadPrefix + base32NoPad.EncodeToString(withTrailing)
	_, err = ParsePayload(trailingToken, ParseOptions{CallerRole: RoleHolder})
	require.ErrorIs(t, err, ErrBadPayload)

	// Truncated payload rejected.
	truncatedToken := PayloadPrefix + base32NoPad.EncodeToString(out.Raw[:len(out.Raw)-1])
	_, err = ParsePayload(truncatedToken, ParseOptions{CallerRole: RoleHolder})
	require.ErrorIs(t, err, ErrBadPayload)

	// Wrong version rejected.
	badVer := append([]byte(nil), out.Raw...)
	badVer[0] = 0x02
	_, err = ParsePayload(PayloadPrefix+base32NoPad.EncodeToString(badVer), ParseOptions{})
	require.ErrorIs(t, err, ErrBadPayload)

	// Plaintext http rejected unless AllowInsecure is true.
	_, _, err = EncodePayload(Payload{
		DisplayerRole: RoleHolder,
		DisplayerID:   displayerID,
		Secret:        secret,
		RelayURL:      "http://127.0.0.1:8080/",
	}, false)
	require.ErrorIs(t, err, ErrBadPayload)

	httpEncoded, httpOut, err := EncodePayload(Payload{
		DisplayerRole: RoleHolder,
		DisplayerID:   displayerID,
		Secret:        secret,
		RelayURL:      "http://127.0.0.1:8080/",
	}, true)
	require.NoError(t, err)
	assert.Equal(t, "http://127.0.0.1:8080", httpOut.RelayURL)

	_, err = ParsePayload(httpEncoded, ParseOptions{AllowInsecure: false})
	require.ErrorIs(t, err, ErrBadPayload)

	parsedHTTP, err := ParsePayload(httpEncoded, ParseOptions{
		CallerRole:    RoleJoiner,
		AllowedRelays: []string{"http://127.0.0.1:8080/"},
		AllowInsecure: true,
	})
	require.NoError(t, err)
	assert.Equal(t, "http://127.0.0.1:8080", parsedHTTP.RelayURL)

	// Reject userinfo, query, fragment, missing host.
	for _, bad := range []string{
		"",
		"ftp://relay.any.org",
		"https://",
		"https://user:pass@relay.any.org",
		"https://relay.any.org?foo=bar",
		"https://relay.any.org#frag",
		" https://relay.any.org",
	} {
		_, err := NormalizeRelayURL(bad, true)
		require.Error(t, err, "expected error for %q", bad)
	}
}

func TestValidatePlainText(t *testing.T) {
	require.NoError(t, ValidatePlainText("", 10))
	require.NoError(t, ValidatePlainText("Alice's MacBook Pro 🖥️", 32))

	for _, bad := range []string{
		"line1\nline2",
		"tab\there",
		"null\x00byte",
		"esc\x1b[31mred",
		"bidi\u202eoverride",
		"lri\u2066isolate",
		"rlm\u200fmark",
		"sep\u2028line",
		string([]byte{0xff, 0xfe}),
		"123456",
	} {
		require.Error(t, ValidatePlainText(bad, 5), "expected rejection for %q", bad)
	}
}

func TestCPace_FixedScalarVectorAndLeadingZeroCode(t *testing.T) {
	var (
		th        [32]byte
		rhUniform [64]byte
		rjUniform [64]byte
	)
	for i := range th {
		th[i] = byte(0xa0 + i)
	}
	for i := range rhUniform {
		rhUniform[i] = byte(0x10 + i)
		rjUniform[i] = byte(0x60 + i)
	}

	const code = "004207"
	require.NoError(t, ValidateCode(code))

	holder1, err := newCPaceHolderFromUniform(th, code, rhUniform[:])
	require.NoError(t, err)
	joiner1, err := cpaceJoinerExchangeFromUniform(th, code, holder1.yh, rjUniform[:])
	require.NoError(t, err)
	holderKeys1, err := holder1.finish(joiner1.yj)
	require.NoError(t, err)

	assert.Equal(t, joiner1.keys.jConfirm, holderKeys1.jConfirm)
	assert.Equal(t, joiner1.keys.hConfirm, holderKeys1.hConfirm)
	assert.Equal(t, joiner1.keys.grantKey, holderKeys1.grantKey)
	assert.Equal(t, joiner1.tj, computeJoinerConfirm(holderKeys1.jConfirm))

	// Deterministic replay matches bit-for-bit.
	holder2, err := newCPaceHolderFromUniform(th, code, rhUniform[:])
	require.NoError(t, err)
	joiner2, err := cpaceJoinerExchangeFromUniform(th, code, holder2.yh, rjUniform[:])
	require.NoError(t, err)
	holderKeys2, err := holder2.finish(joiner2.yj)
	require.NoError(t, err)
	assert.Equal(t, hex.EncodeToString(holder1.yh), hex.EncodeToString(holder2.yh))
	assert.Equal(t, hex.EncodeToString(joiner1.yj), hex.EncodeToString(joiner2.yj))
	assert.Equal(t, holderKeys1.grantKey, holderKeys2.grantKey)

	// Wrong code yields different keys and fails confirmation MAC.
	wrongJoiner, err := cpaceJoinerExchangeFromUniform(th, "004208", holder1.yh, rjUniform[:])
	require.NoError(t, err)
	wrongHolderKeys, err := holder1.finish(wrongJoiner.yj)
	require.NoError(t, err)
	assert.NotEqual(t, wrongJoiner.tj, computeJoinerConfirm(wrongHolderKeys.jConfirm))
	assert.NotEqual(t, wrongJoiner.keys.hConfirm, wrongHolderKeys.hConfirm)
	assert.NotEqual(t, wrongJoiner.keys.grantKey, wrongHolderKeys.grantKey)

	// Reject identity point and zero scalar.
	var zeros [64]byte
	_, err = newCPaceHolderFromUniform(th, code, zeros[:])
	require.ErrorIs(t, err, ErrProtocolError)
	_, err = decodeNonIdentityElement(zeros[:32])
	require.ErrorIs(t, err, ErrProtocolError)

	// ValidateCode rejects malformed inputs; DrawCode produces valid 6-digit strings.
	for _, bad := range []string{"", "12345", "1234567", "12345a", " 12345"} {
		require.ErrorIs(t, ValidateCode(bad), ErrBadCode)
	}
	for range 10 {
		drawn, err := DrawCode()
		require.NoError(t, err)
		require.NoError(t, ValidateCode(drawn))
	}
}

func TestCPace_BridgedLegsPayloadSwapMITMFails(t *testing.T) {
	// MITM bridges two independent sessions with distinct transcripts thA != thB,
	// forwarding Holder's Yh and Joiner's Yj verbatim across legs under the same code.
	holderID := testEndpointID(t)
	mitmScanID := testEndpointID(t)
	mitmDispID := testEndpointID(t)
	joinerID := testEndpointID(t)

	var secretA, secretB [16]byte
	secretA[0] = 1
	secretB[0] = 2

	_, pA, err := EncodePayload(Payload{
		DisplayerRole: RoleHolder,
		DisplayerID:   holderID,
		Secret:        secretA,
		RelayURL:      "https://relay.any.org",
	}, false)
	require.NoError(t, err)
	_, pB, err := EncodePayload(Payload{
		DisplayerRole: RoleHolder,
		DisplayerID:   mitmDispID,
		Secret:        secretB,
		RelayURL:      "https://relay.any.org",
	}, false)
	require.NoError(t, err)

	hello := []byte(`{"type":"hello","name":"Laptop"}`)
	thA := TranscriptHash(pA.Raw, mitmScanID, hello)
	thB := TranscriptHash(pB.Raw, joinerID, hello)
	require.NotEqual(t, thA, thB)

	const code = "004207"
	holder, err := newCPaceHolder(thA, code)
	require.NoError(t, err)

	// MITM forwards holder.yh into leg B; joiner uses thB.
	joinerRes, err := cpaceJoinerExchange(thB, code, holder.yh)
	require.NoError(t, err)

	// MITM forwards joinerRes.yj back into leg A; holder uses thA.
	holderKeys, err := holder.finish(joinerRes.yj)
	require.NoError(t, err)

	assert.NotEqual(t, joinerRes.tj, computeJoinerConfirm(holderKeys.jConfirm))
	assert.NotEqual(t, joinerRes.keys.hConfirm, holderKeys.hConfirm)
	assert.NotEqual(t, joinerRes.keys.grantKey, holderKeys.grantKey)
}

func TestOfferAndSeedCrypto(t *testing.T) {
	priv, accountId, seed := testAccountKey(t)
	var th [32]byte
	yh := bytes.Repeat([]byte{0x11}, 32)
	yj := bytes.Repeat([]byte{0x22}, 32)
	offer := Offer{AccountId: accountId, AccountName: "Alice", NetworkId: "net-1"}
	input := OfferInput(th, yh, yj, offer)

	sig, err := SignOffer(priv, input)
	require.NoError(t, err)
	require.NoError(t, VerifyOfferSig(accountId, input, sig))

	tampered := OfferInput(th, yh, yj, Offer{AccountId: accountId, AccountName: "Mallory", NetworkId: "net-1"})
	require.ErrorIs(t, VerifyOfferSig(accountId, tampered, sig), ErrBadOffer)

	var grantKey [32]byte
	grantKey[0] = 0x55
	sealed, err := SealSeed(grantKey, seed, input)
	require.NoError(t, err)

	opened, err := OpenSeed(grantKey, sealed, input)
	require.NoError(t, err)
	assert.Equal(t, seed, opened)

	_, err = OpenSeed(grantKey, sealed, tampered)
	require.ErrorIs(t, err, ErrBadOffer)
}

func testPipePair(t *testing.T) (net.Conn, net.Conn, Payload, [32]byte) {
	t.Helper()
	c1, c2 := net.Pipe()
	t.Cleanup(func() {
		_ = c1.Close()
		_ = c2.Close()
	})
	_, p, err := EncodePayload(Payload{
		DisplayerRole: RoleHolder,
		DisplayerID:   testEndpointID(t),
		Secret:        [16]byte{1, 2, 3, 4},
		RelayURL:      "https://relay.any.org",
	}, false)
	require.NoError(t, err)
	return c1, c2, p, testEndpointID(t)
}

func TestSessionPipe_HappyPathExpiresRefreshAndTakeSeed(t *testing.T) {
	priv, accountId, wantSeed := testAccountKey(t)
	jConn, hConn, p, scannerID := testPipePair(t)

	timeouts := Timeouts{StepTTL: 5 * time.Second, MaxLifetime: 30 * time.Second}
	holder, err := startHolderOnPipe(HolderConfig{
		SignKey:     priv,
		AccountId:   accountId,
		AccountName: "Alice",
		NetworkId:   "net-main",
		Timeouts:    timeouts,
	}, hConn, p, scannerID)
	require.NoError(t, err)
	defer holder.Cancel()

	joiner, err := startJoinerOnPipe(JoinerConfig{
		Peer:      PeerInfo{Name: "Linux CLI", OS: "linux", Version: "1.0.0"},
		NetworkId: "net-main",
		Timeouts:  timeouts,
	}, jConn, p, scannerID)
	require.NoError(t, err)
	defer joiner.Cancel()

	hSnap1 := waitHolderState(t, holder, HolderStateAwaitingApproval, 2*time.Second)
	require.NotNil(t, hSnap1.Peer)
	assert.Equal(t, "Linux CLI", hSnap1.Peer.Name)

	time.Sleep(25 * time.Millisecond)
	code, err := holder.Approve()
	require.NoError(t, err)
	require.NoError(t, ValidateCode(code))

	hSnap2 := waitHolderState(t, holder, HolderStateAwaitingCode, 2*time.Second)
	assert.True(t, hSnap2.ExpiresAt.After(hSnap1.ExpiresAt), "ExpiresAt must advance on step transition")
	assert.Equal(t, code, hSnap2.Code)

	jSnap1 := waitJoinerState(t, joiner, JoinerStateAwaitingCode, 2*time.Second)
	time.Sleep(25 * time.Millisecond)
	require.NoError(t, joiner.SubmitCode(code))

	jSnap2 := waitJoinerState(t, joiner, JoinerStateOffered, 2*time.Second)
	assert.True(t, jSnap2.ExpiresAt.After(jSnap1.ExpiresAt), "Joiner ExpiresAt must advance on step transition")
	require.NotNil(t, jSnap2.Offer)
	assert.Equal(t, accountId, jSnap2.Offer.AccountId)
	assert.Equal(t, "Alice", jSnap2.Offer.AccountName)
	assert.Equal(t, "net-main", jSnap2.Offer.NetworkId)

	waitHolderState(t, holder, HolderStateAwaitingAccept, 2*time.Second)
	require.NoError(t, joiner.ConfirmOffer())

	waitJoinerState(t, joiner, JoinerStateGranted, 2*time.Second)
	hGranted := waitHolderState(t, holder, HolderStateGranted, 2*time.Second)
	assert.True(t, hGranted.KeySent)

	gotAcc, gotSeed, err := joiner.TakeSeed()
	require.NoError(t, err)
	assert.Equal(t, accountId, gotAcc)
	assert.Equal(t, wantSeed, gotSeed)

	// Second TakeSeed returns ErrAlreadyClaimed.
	_, _, err = joiner.TakeSeed()
	require.ErrorIs(t, err, ErrAlreadyClaimed)

	require.NoError(t, joiner.Complete("12D3KooWJoinedDevice"))
	jDone := waitJoinerState(t, joiner, JoinerStateCompleted, 2*time.Second)
	assert.Equal(t, "12D3KooWJoinedDevice", jDone.PeerId)

	hDone := waitHolderState(t, holder, HolderStateCompleted, 2*time.Second)
	assert.Equal(t, "12D3KooWJoinedDevice", hDone.PeerId)
	assert.True(t, hDone.KeySent)
}

func TestSessionPipe_WrongCodeBurnsAndFiresCallbackOnce(t *testing.T) {
	priv, accountId, _ := testAccountKey(t)
	jConn, hConn, p, scannerID := testPipePair(t)

	var wrongCount atomic.Int32
	holder, err := startHolderOnPipe(HolderConfig{
		SignKey:     priv,
		AccountId:   accountId,
		NetworkId:   "net-1",
		OnWrongCode: func() { wrongCount.Add(1) },
	}, hConn, p, scannerID)
	require.NoError(t, err)
	defer holder.Cancel()

	joiner, err := startJoinerOnPipe(JoinerConfig{
		Peer:      PeerInfo{Name: "Device"},
		NetworkId: "net-1",
	}, jConn, p, scannerID)
	require.NoError(t, err)
	defer joiner.Cancel()

	waitHolderState(t, holder, HolderStateAwaitingApproval, 2*time.Second)
	code, err := holder.Approve()
	require.NoError(t, err)
	waitJoinerState(t, joiner, JoinerStateAwaitingCode, 2*time.Second)

	badCode := "000000"
	if code == badCode {
		badCode = "000001"
	}
	require.NoError(t, joiner.SubmitCode(badCode))

	hFail := waitHolderState(t, holder, HolderStateFailed, 2*time.Second)
	require.ErrorIs(t, hFail.Error, ErrWrongCode)
	assert.False(t, hFail.KeySent)
	assert.Equal(t, int32(1), wrongCount.Load())

	jFail := waitJoinerState(t, joiner, JoinerStateFailed, 2*time.Second)
	require.ErrorIs(t, jFail.Error, ErrWrongCode)

	require.ErrorIs(t, joiner.SubmitCode(code), ErrInvalidState)
}

func TestSessionPipe_CheckOfferAndNetworkMismatch(t *testing.T) {
	for _, tc := range []struct {
		name      string
		networkId string
		checkHook func(Offer) error
	}{
		{name: "network_id_mismatch", networkId: "net-other"},
		{name: "check_offer_hook", networkId: "net-1", checkHook: func(Offer) error { return ErrNetworkMismatch }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			priv, accountId, _ := testAccountKey(t)
			jConn, hConn, p, scannerID := testPipePair(t)

			holder, err := startHolderOnPipe(HolderConfig{
				SignKey:   priv,
				AccountId: accountId,
				NetworkId: "net-1",
			}, hConn, p, scannerID)
			require.NoError(t, err)
			defer holder.Cancel()

			joiner, err := startJoinerOnPipe(JoinerConfig{
				Peer:       PeerInfo{Name: "Device"},
				NetworkId:  tc.networkId,
				CheckOffer: tc.checkHook,
			}, jConn, p, scannerID)
			require.NoError(t, err)
			defer joiner.Cancel()

			waitHolderState(t, holder, HolderStateAwaitingApproval, 2*time.Second)
			code, err := holder.Approve()
			require.NoError(t, err)
			waitJoinerState(t, joiner, JoinerStateAwaitingCode, 2*time.Second)
			require.NoError(t, joiner.SubmitCode(code))

			jFail := waitJoinerState(t, joiner, JoinerStateFailed, 2*time.Second)
			require.ErrorIs(t, jFail.Error, ErrNetworkMismatch)
			hFail := waitHolderState(t, holder, HolderStateFailed, 2*time.Second)
			require.ErrorIs(t, hFail.Error, ErrRejected)
			assert.False(t, hFail.KeySent)
		})
	}
}

func TestSessionPipe_FakeHolderAndMismatchedSeedRejected(t *testing.T) {
	t.Run("fake_holder_bad_thmac_returns_wrong_code", func(t *testing.T) {
		jConn, rawH, p, scannerID := testPipePair(t)
		joiner, err := startJoinerOnPipe(JoinerConfig{Peer: PeerInfo{Name: "Dev"}, NetworkId: "net-1"}, jConn, p, scannerID)
		require.NoError(t, err)
		defer joiner.Cancel()

		hello, err := readFramed(rawH, maxFrame)
		require.NoError(t, err)
		th := TranscriptHash(p.Raw, scannerID, hello)

		ch, err := newCPaceHolder(th, "123456")
		require.NoError(t, err)
		body, _ := json.Marshal(codeReadyMsg{Type: "code_ready", Yh: ch.yh})
		require.NoError(t, writeFramed(rawH, body))

		waitJoinerState(t, joiner, JoinerStateAwaitingCode, 2*time.Second)
		submitErrCh := make(chan error, 1)
		go func() { submitErrCh <- joiner.SubmitCode("123456") }()

		proofBytes, err := readFramed(rawH, maxFrame)
		require.NoError(t, err)
		require.NoError(t, <-submitErrCh)
		var proof codeProofMsg
		require.NoError(t, json.Unmarshal(proofBytes, &proof))

		priv, accountId, _ := testAccountKey(t)
		offer := Offer{AccountId: accountId, NetworkId: "net-1"}
		in := OfferInput(th, ch.yh, proof.Yj, offer)
		sig, err := SignOffer(priv, in)
		require.NoError(t, err)

		offerBody, _ := json.Marshal(offerMsg{
			Type:      "offer",
			AccountId: accountId,
			NetworkId: "net-1",
			Sig:       sig,
			ThMac:     bytes.Repeat([]byte{0xde}, 32),
		})
		require.NoError(t, writeFramed(rawH, offerBody))

		abortFrame, err := readFramed(rawH, maxFrame)
		require.NoError(t, err)
		require.ErrorIs(t, parseAbortError(abortFrame), ErrWrongCode)

		jFail := waitJoinerState(t, joiner, JoinerStateFailed, 2*time.Second)
		require.ErrorIs(t, jFail.Error, ErrWrongCode)
	})

	t.Run("tampered_offer_sig_returns_bad_offer", func(t *testing.T) {
		jConn, rawH, p, scannerID := testPipePair(t)
		joiner, err := startJoinerOnPipe(JoinerConfig{Peer: PeerInfo{Name: "Dev"}, NetworkId: "net-1"}, jConn, p, scannerID)
		require.NoError(t, err)
		defer joiner.Cancel()

		hello, err := readFramed(rawH, maxFrame)
		require.NoError(t, err)
		th := TranscriptHash(p.Raw, scannerID, hello)

		ch, err := newCPaceHolder(th, "111222")
		require.NoError(t, err)
		body, _ := json.Marshal(codeReadyMsg{Type: "code_ready", Yh: ch.yh})
		require.NoError(t, writeFramed(rawH, body))

		waitJoinerState(t, joiner, JoinerStateAwaitingCode, 2*time.Second)
		submitErrCh := make(chan error, 1)
		go func() { submitErrCh <- joiner.SubmitCode("111222") }()

		proofBytes, err := readFramed(rawH, maxFrame)
		require.NoError(t, err)
		require.NoError(t, <-submitErrCh)
		var proof codeProofMsg
		require.NoError(t, json.Unmarshal(proofBytes, &proof))

		keys, err := ch.finish(proof.Yj)
		require.NoError(t, err)
		priv, accountId, _ := testAccountKey(t)
		offer := Offer{AccountId: accountId, NetworkId: "net-1"}
		in := OfferInput(th, ch.yh, proof.Yj, offer)
		sig, err := SignOffer(priv, in)
		require.NoError(t, err)
		sig[0] ^= 0xff
		thMac := computeHolderOfferMAC(keys.hConfirm, in)

		offerBody, _ := json.Marshal(offerMsg{
			Type:      "offer",
			AccountId: accountId,
			NetworkId: "net-1",
			Sig:       sig,
			ThMac:     thMac[:],
		})
		require.NoError(t, writeFramed(rawH, offerBody))

		abortFrame, err := readFramed(rawH, maxFrame)
		require.NoError(t, err)
		require.ErrorIs(t, parseAbortError(abortFrame), ErrProtocolError)

		jFail := waitJoinerState(t, joiner, JoinerStateFailed, 2*time.Second)
		require.ErrorIs(t, jFail.Error, ErrBadOffer)
	})

	t.Run("mismatched_seed_for_offer_returns_bad_offer", func(t *testing.T) {
		jConn, rawH, p, scannerID := testPipePair(t)
		joiner, err := startJoinerOnPipe(JoinerConfig{Peer: PeerInfo{Name: "Dev"}, NetworkId: "net-1"}, jConn, p, scannerID)
		require.NoError(t, err)
		defer joiner.Cancel()

		hello, err := readFramed(rawH, maxFrame)
		require.NoError(t, err)
		th := TranscriptHash(p.Raw, scannerID, hello)

		ch, err := newCPaceHolder(th, "654321")
		require.NoError(t, err)
		body, _ := json.Marshal(codeReadyMsg{Type: "code_ready", Yh: ch.yh})
		require.NoError(t, writeFramed(rawH, body))

		waitJoinerState(t, joiner, JoinerStateAwaitingCode, 2*time.Second)
		submitErrCh := make(chan error, 1)
		go func() { submitErrCh <- joiner.SubmitCode("654321") }()

		proofBytes, err := readFramed(rawH, maxFrame)
		require.NoError(t, err)
		require.NoError(t, <-submitErrCh)
		var proof codeProofMsg
		require.NoError(t, json.Unmarshal(proofBytes, &proof))

		keys, err := ch.finish(proof.Yj)
		require.NoError(t, err)
		priv, accountId, _ := testAccountKey(t)
		_, _, otherSeed := testAccountKey(t)

		offer := Offer{AccountId: accountId, NetworkId: "net-1"}
		in := OfferInput(th, ch.yh, proof.Yj, offer)
		sig, err := SignOffer(priv, in)
		require.NoError(t, err)
		thMac := computeHolderOfferMAC(keys.hConfirm, in)

		offerBody, _ := json.Marshal(offerMsg{
			Type:      "offer",
			AccountId: accountId,
			NetworkId: "net-1",
			Sig:       sig,
			ThMac:     thMac[:],
		})
		require.NoError(t, writeFramed(rawH, offerBody))
		waitJoinerState(t, joiner, JoinerStateOffered, 2*time.Second)

		confirmErrCh := make(chan error, 1)
		go func() { confirmErrCh <- joiner.ConfirmOffer() }()
		_, err = readFramed(rawH, maxFrame)
		require.NoError(t, err)
		require.NoError(t, <-confirmErrCh)

		// Seal a DIFFERENT account's seed under valid grantKey + offerInput AAD.
		sealed, err := SealSeed(keys.grantKey, otherSeed, in)
		require.NoError(t, err)
		grantBody, _ := json.Marshal(grantMsg{Type: "grant", SealedSeed: sealed})
		require.NoError(t, writeFramed(rawH, grantBody))

		abortFrame, err := readFramed(rawH, maxFrame)
		require.NoError(t, err)
		require.ErrorIs(t, parseAbortError(abortFrame), ErrProtocolError)

		jFail := waitJoinerState(t, joiner, JoinerStateFailed, 2*time.Second)
		require.ErrorIs(t, jFail.Error, ErrBadOffer)
	})
}

func TestSessionPipe_PostGrantFailuresReportGrantUnconfirmed(t *testing.T) {
	for _, mode := range []string{"disconnect", "abort", "expiry"} {
		t.Run(mode, func(t *testing.T) {
			priv, accountId, _ := testAccountKey(t)
			jConn, hConn, p, scannerID := testPipePair(t)

			timeouts := Timeouts{StepTTL: 5 * time.Second, MaxLifetime: 30 * time.Second}
			if mode == "expiry" {
				timeouts = Timeouts{StepTTL: 150 * time.Millisecond, MaxLifetime: 5 * time.Second}
			}

			holder, err := startHolderOnPipe(HolderConfig{
				SignKey:   priv,
				AccountId: accountId,
				NetworkId: "net-1",
				Timeouts:  timeouts,
			}, hConn, p, scannerID)
			require.NoError(t, err)
			defer holder.Cancel()

			joiner, err := startJoinerOnPipe(JoinerConfig{
				Peer:      PeerInfo{Name: "Dev"},
				NetworkId: "net-1",
				Timeouts:  Timeouts{StepTTL: 5 * time.Second, MaxLifetime: 30 * time.Second},
			}, jConn, p, scannerID)
			require.NoError(t, err)
			defer joiner.Cancel()

			waitHolderState(t, holder, HolderStateAwaitingApproval, 2*time.Second)
			code, err := holder.Approve()
			require.NoError(t, err)
			waitJoinerState(t, joiner, JoinerStateAwaitingCode, 2*time.Second)
			require.NoError(t, joiner.SubmitCode(code))
			waitJoinerState(t, joiner, JoinerStateOffered, 2*time.Second)
			require.NoError(t, joiner.ConfirmOffer())
			waitJoinerState(t, joiner, JoinerStateGranted, 2*time.Second)
			waitHolderState(t, holder, HolderStateGranted, 2*time.Second)

			switch mode {
			case "disconnect":
				_ = jConn.Close()
			case "abort":
				joiner.Cancel()
			case "expiry":
				// Let holder's 150ms post-grant step timer fire.
			}

			hFail := waitHolderState(t, holder, HolderStateFailed, 2*time.Second)
			assert.True(t, hFail.KeySent)
			require.ErrorIs(t, hFail.Error, ErrGrantUnconfirmed)
		})
	}
}

func TestSessionPipe_StepExpiry(t *testing.T) {
	priv, accountId, _ := testAccountKey(t)
	jConn, hConn, p, scannerID := testPipePair(t)

	holder, err := startHolderOnPipe(HolderConfig{
		SignKey:   priv,
		AccountId: accountId,
		NetworkId: "net-1",
		Timeouts:  Timeouts{StepTTL: 80 * time.Millisecond, MaxLifetime: time.Second},
	}, hConn, p, scannerID)
	require.NoError(t, err)
	defer holder.Cancel()

	joiner, err := startJoinerOnPipe(JoinerConfig{
		Peer:      PeerInfo{Name: "Dev"},
		NetworkId: "net-1",
		Timeouts:  Timeouts{StepTTL: 5 * time.Second, MaxLifetime: 10 * time.Second},
	}, jConn, p, scannerID)
	require.NoError(t, err)
	defer joiner.Cancel()

	hFail := waitHolderState(t, holder, HolderStateFailed, 2*time.Second)
	require.ErrorIs(t, hFail.Error, ErrExpired)
	jFail := waitJoinerState(t, joiner, JoinerStateFailed, 2*time.Second)
	require.ErrorIs(t, jFail.Error, ErrExpired)
}

func startTestRelay(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(relayserver.New())
	t.Cleanup(srv.Close)
	return srv
}

func TestRelayIntegration_BothDisplayDirections(t *testing.T) {
	srv := startTestRelay(t)
	relays := []string{srv.URL}

	for _, joinerDisplays := range []bool{true, false} {
		name := "holder_displays_joiner_scans"
		if joinerDisplays {
			name = "joiner_displays_holder_scans"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()

			priv, accountId, wantSeed := testAccountKey(t)
			var (
				joiner *JoinerSession
				holder *HolderSession
				err    error
			)

			if joinerDisplays {
				joiner, err = StartJoiner(ctx, JoinerConfig{
					Mode:          ModeDisplay,
					RelayURLs:     relays,
					AllowInsecure: true,
					Peer:          PeerInfo{Name: "Remote SSH", OS: "linux", Version: "0.2.0"},
					NetworkId:     "net-local",
				})
				require.NoError(t, err)
				defer joiner.Cancel()

				token := joiner.Snapshot().Payload
				require.True(t, strings.HasPrefix(token, PayloadPrefix))

				holder, err = StartHolder(ctx, HolderConfig{
					Mode:          ModeScan,
					Payload:       token,
					RelayURLs:     relays,
					AllowInsecure: true,
					SignKey:       priv,
					AccountId:     accountId,
					AccountName:   "Alice",
					NetworkId:     "net-local",
				})
				require.NoError(t, err)
				defer holder.Cancel()
			} else {
				holder, err = StartHolder(ctx, HolderConfig{
					Mode:          ModeDisplay,
					RelayURLs:     relays,
					AllowInsecure: true,
					SignKey:       priv,
					AccountId:     accountId,
					AccountName:   "Alice",
					NetworkId:     "net-local",
				})
				require.NoError(t, err)
				defer holder.Cancel()

				token := holder.Snapshot().Payload
				require.True(t, strings.HasPrefix(token, PayloadPrefix))

				joiner, err = StartJoiner(ctx, JoinerConfig{
					Mode:          ModeScan,
					Payload:       token,
					RelayURLs:     relays,
					AllowInsecure: true,
					Peer:          PeerInfo{Name: "Mobile Phone", OS: "ios", Version: "1.0.0"},
					NetworkId:     "net-local",
				})
				require.NoError(t, err)
				defer joiner.Cancel()
			}

			waitHolderState(t, holder, HolderStateAwaitingApproval, 5*time.Second)
			code, err := holder.Approve()
			require.NoError(t, err)

			waitJoinerState(t, joiner, JoinerStateAwaitingCode, 5*time.Second)
			require.NoError(t, joiner.SubmitCode(code))

			waitJoinerState(t, joiner, JoinerStateOffered, 5*time.Second)
			require.NoError(t, joiner.ConfirmOffer())

			waitJoinerState(t, joiner, JoinerStateGranted, 5*time.Second)
			gotAcc, gotSeed, err := joiner.TakeSeed()
			require.NoError(t, err)
			assert.Equal(t, accountId, gotAcc)
			assert.Equal(t, wantSeed, gotSeed)

			require.NoError(t, joiner.Complete("12D3KooWRelayPeer"))
			hDone := waitHolderState(t, holder, HolderStateCompleted, 5*time.Second)
			assert.Equal(t, "12D3KooWRelayPeer", hDone.PeerId)
			assert.True(t, hDone.KeySent)
		})
	}
}

func TestRelayIntegration_BadInitIgnoredAndSecondValidScannerGetsBusy(t *testing.T) {
	srv := startTestRelay(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	priv, accountId, _ := testAccountKey(t)
	holder, err := StartHolder(ctx, HolderConfig{
		Mode:          ModeDisplay,
		RelayURLs:     []string{srv.URL},
		AllowInsecure: true,
		SignKey:       priv,
		AccountId:     accountId,
		NetworkId:     "net-1",
	})
	require.NoError(t, err)
	defer holder.Cancel()

	token := holder.Snapshot().Payload
	p, err := ParsePayload(token, ParseOptions{CallerRole: RoleJoiner, AllowInsecure: true})
	require.NoError(t, err)

	// Send an invalid init MAC from an attacker endpoint; slot must remain open.
	rURL, err := netaddr.ParseRelayURL(p.RelayURL)
	require.NoError(t, err)
	rogueSK, err := key.GenerateSecretKey()
	require.NoError(t, err)
	rogueEP, err := iroh.Bind(ctx,
		iroh.WithSecretKey(rogueSK),
		iroh.WithoutIPTransports(),
		iroh.WithoutNetReport(),
		iroh.WithRelayMode(relay.ModeCustomURLs(rURL)),
	)
	require.NoError(t, err)
	defer shutdownEndpoint(rogueEP)
	require.NoError(t, waitRelayConnected(ctx, rogueEP, false))

	dispID, err := key.NewEndpointID(p.DisplayerID)
	require.NoError(t, err)
	rogueConn, err := rogueEP.Connect(ctx, netaddr.NewEndpointAddr(dispID).WithRelayURL(rURL), ALPN)
	require.NoError(t, err)
	rogueStream, err := rogueConn.OpenStreamSync(ctx)
	require.NoError(t, err)
	badInit, _ := json.Marshal(initMsg{Type: "init", MAC: bytes.Repeat([]byte{0x99}, 32)})
	require.NoError(t, writeFramed(rogueStream, badInit))

	select {
	case <-rogueConn.Context().Done():
	case <-time.After(3 * time.Second):
		t.Fatal("expected displayer to close bad-init connection")
	}
	assert.Equal(t, HolderStateWaiting, holder.Snapshot().State)

	// Legitimate joiner #1 claims the slot.
	joiner1, err := StartJoiner(ctx, JoinerConfig{
		Mode:          ModeScan,
		Payload:       token,
		RelayURLs:     []string{srv.URL},
		AllowInsecure: true,
		Peer:          PeerInfo{Name: "Joiner 1"},
		NetworkId:     "net-1",
	})
	require.NoError(t, err)
	defer joiner1.Cancel()
	waitHolderState(t, holder, HolderStateAwaitingApproval, 5*time.Second)

	// Legitimate joiner #2 scanning the same payload receives ErrBusy.
	joiner2, err := StartJoiner(ctx, JoinerConfig{
		Mode:          ModeScan,
		Payload:       token,
		RelayURLs:     []string{srv.URL},
		AllowInsecure: true,
		Peer:          PeerInfo{Name: "Joiner 2"},
		NetworkId:     "net-1",
	})
	require.NoError(t, err)
	defer joiner2.Cancel()
	j2Fail := waitJoinerState(t, joiner2, JoinerStateFailed, 5*time.Second)
	require.ErrorIs(t, j2Fail.Error, ErrBusy)

	// Joiner #1 still completes cleanly.
	code, err := holder.Approve()
	require.NoError(t, err)
	waitJoinerState(t, joiner1, JoinerStateAwaitingCode, 5*time.Second)
	require.NoError(t, joiner1.SubmitCode(code))
	waitJoinerState(t, joiner1, JoinerStateOffered, 5*time.Second)
	require.NoError(t, joiner1.ConfirmOffer())
	waitJoinerState(t, joiner1, JoinerStateGranted, 5*time.Second)
	require.NoError(t, joiner1.Complete("12D3KooWJoiner1"))
	waitHolderState(t, holder, HolderStateCompleted, 5*time.Second)
}

func TestRelayIntegration_UnilateralCancelFastDelivery(t *testing.T) {
	srv := startTestRelay(t)

	t.Run("holder_cancels_delivers_rejected_fast", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		priv, accountId, _ := testAccountKey(t)
		holder, err := StartHolder(ctx, HolderConfig{
			Mode:          ModeDisplay,
			RelayURLs:     []string{srv.URL},
			AllowInsecure: true,
			SignKey:       priv,
			AccountId:     accountId,
			NetworkId:     "net-1",
		})
		require.NoError(t, err)

		joiner, err := StartJoiner(ctx, JoinerConfig{
			Mode:          ModeScan,
			Payload:       holder.Snapshot().Payload,
			RelayURLs:     []string{srv.URL},
			AllowInsecure: true,
			Peer:          PeerInfo{Name: "Dev"},
			NetworkId:     "net-1",
		})
		require.NoError(t, err)
		defer joiner.Cancel()

		waitHolderState(t, holder, HolderStateAwaitingApproval, 5*time.Second)
		_, err = holder.Approve()
		require.NoError(t, err)
		waitJoinerState(t, joiner, JoinerStateAwaitingCode, 5*time.Second)

		start := time.Now()
		holder.Cancel()
		jFail := waitJoinerState(t, joiner, JoinerStateFailed, 2*time.Second)
		require.ErrorIs(t, jFail.Error, ErrRejected)
		assert.Less(t, time.Since(start), 2*time.Second)
	})

	t.Run("joiner_cancels_delivers_rejected_fast", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		priv, accountId, _ := testAccountKey(t)
		holder, err := StartHolder(ctx, HolderConfig{
			Mode:          ModeDisplay,
			RelayURLs:     []string{srv.URL},
			AllowInsecure: true,
			SignKey:       priv,
			AccountId:     accountId,
			NetworkId:     "net-1",
		})
		require.NoError(t, err)
		defer holder.Cancel()

		joiner, err := StartJoiner(ctx, JoinerConfig{
			Mode:          ModeScan,
			Payload:       holder.Snapshot().Payload,
			RelayURLs:     []string{srv.URL},
			AllowInsecure: true,
			Peer:          PeerInfo{Name: "Dev"},
			NetworkId:     "net-1",
		})
		require.NoError(t, err)

		waitHolderState(t, holder, HolderStateAwaitingApproval, 5*time.Second)

		start := time.Now()
		joiner.Cancel()
		hFail := waitHolderState(t, holder, HolderStateFailed, 2*time.Second)
		require.ErrorIs(t, hFail.Error, ErrRejected)
		assert.Less(t, time.Since(start), 2*time.Second)
	})
}

func TestRelayIntegration_MultiRelayFailover(t *testing.T) {
	deadRelay := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "service unavailable", http.StatusServiceUnavailable)
	}))
	defer deadRelay.Close()

	liveRelay := startTestRelay(t)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	start := time.Now()
	joiner, err := StartJoiner(ctx, JoinerConfig{
		Mode:          ModeDisplay,
		RelayURLs:     []string{deadRelay.URL, liveRelay.URL},
		AllowInsecure: true,
		Peer:          PeerInfo{Name: "Failover Box"},
		NetworkId:     "net-1",
	})
	require.NoError(t, err)
	defer joiner.Cancel()

	// Fast-fail on dead first URL avoids burning the full 4s timeout.
	assert.Less(t, time.Since(start), 3*time.Second)
	assert.Equal(t, liveRelay.URL, joiner.Snapshot().RelayURL)

	priv, accountId, _ := testAccountKey(t)
	holder, err := StartHolder(ctx, HolderConfig{
		Mode:          ModeScan,
		Payload:       joiner.Snapshot().Payload,
		RelayURLs:     []string{deadRelay.URL, liveRelay.URL},
		AllowInsecure: true,
		SignKey:       priv,
		AccountId:     accountId,
		NetworkId:     "net-1",
	})
	require.NoError(t, err)
	defer holder.Cancel()

	waitHolderState(t, holder, HolderStateAwaitingApproval, 5*time.Second)
	code, err := holder.Approve()
	require.NoError(t, err)
	waitJoinerState(t, joiner, JoinerStateAwaitingCode, 5*time.Second)
	require.NoError(t, joiner.SubmitCode(code))
	waitJoinerState(t, joiner, JoinerStateOffered, 5*time.Second)
	require.NoError(t, joiner.ConfirmOffer())
	waitJoinerState(t, joiner, JoinerStateGranted, 5*time.Second)
	require.NoError(t, joiner.Complete("12D3KooWFailover"))
	waitHolderState(t, holder, HolderStateCompleted, 5*time.Second)

	// Single dead relay returns ErrRelayUnreachable.
	deadCtx, deadCancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer deadCancel()
	_, err = StartJoiner(deadCtx, JoinerConfig{
		Mode:          ModeDisplay,
		RelayURLs:     []string{deadRelay.URL},
		AllowInsecure: true,
		Peer:          PeerInfo{Name: "Dead Only"},
	})
	require.ErrorIs(t, err, ErrRelayUnreachable)
}

func TestRelayIntegration_PreProofInFlightCap(t *testing.T) {
	srv := startTestRelay(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	db, err := bindDisplayer(ctx, RoleHolder, []string{srv.URL}, true)
	require.NoError(t, err)
	defer db.shutdownUnused()

	rURL, err := netaddr.ParseRelayURL(db.payload.RelayURL)
	require.NoError(t, err)
	dispID, err := key.NewEndpointID(db.payload.DisplayerID)
	require.NoError(t, err)
	addr := netaddr.NewEndpointAddr(dispID).WithRelayURL(rURL)

	// Open 8 stalling peers that complete QUIC handshake + stream open without sending init.
	type stallPeer struct {
		ep   *iroh.Endpoint
		conn *iroh.Conn
	}
	stalls := make([]stallPeer, 0, maxPreProofInFlight)
	for range maxPreProofInFlight {
		sk, err := key.GenerateSecretKey()
		require.NoError(t, err)
		ep, err := iroh.Bind(ctx,
			iroh.WithSecretKey(sk),
			iroh.WithoutIPTransports(),
			iroh.WithoutNetReport(),
			iroh.WithRelayMode(relay.ModeCustomURLs(rURL)),
		)
		require.NoError(t, err)
		require.NoError(t, waitRelayConnected(ctx, ep, false))
		conn, err := ep.Connect(ctx, addr, ALPN)
		require.NoError(t, err)
		_, err = conn.OpenStreamSync(ctx)
		require.NoError(t, err)
		stalls = append(stalls, stallPeer{ep: ep, conn: conn})
	}
	defer func() {
		for _, sp := range stalls {
			_ = sp.conn.CloseWithError(0, "cleanup")
			shutdownEndpoint(sp.ep)
		}
	}()

	// Wait until all 8 connections occupy the pre-proof inFlight cap.
	require.Eventually(t, func() bool {
		return db.inFlight.Load() == maxPreProofInFlight
	}, 3*time.Second, 20*time.Millisecond)

	// 9th concurrent unauthenticated peer is refused immediately by in.Refuse().
	ninthSK, err := key.GenerateSecretKey()
	require.NoError(t, err)
	ninthEP, err := iroh.Bind(ctx,
		iroh.WithSecretKey(ninthSK),
		iroh.WithoutIPTransports(),
		iroh.WithoutNetReport(),
		iroh.WithRelayMode(relay.ModeCustomURLs(rURL)),
	)
	require.NoError(t, err)
	defer shutdownEndpoint(ninthEP)
	require.NoError(t, waitRelayConnected(ctx, ninthEP, false))

	ninthCtx, ninthCancel := context.WithTimeout(ctx, 2*time.Second)
	defer ninthCancel()
	ninthConn, ninthErr := ninthEP.Connect(ninthCtx, addr, ALPN)
	if ninthErr == nil {
		select {
		case <-ninthConn.Context().Done():
		case <-time.After(2 * time.Second):
			t.Fatal("expected 9th connection to be refused")
		}
	}

	// Release stalled peers and verify a legitimate scanner claims the slot cleanly.
	for _, sp := range stalls {
		_ = sp.conn.CloseWithError(0, "done")
	}
	require.Eventually(t, func() bool {
		return db.inFlight.Load() == 0
	}, 3*time.Second, 20*time.Millisecond)

	dialed, err := dialDisplayer(ctx, db.payload, true)
	require.NoError(t, err)
	defer dialed.tr.abortNow()

	select {
	case winner := <-db.winnerCh:
		assert.Equal(t, dialed.scannerID, winner.scannerID)
		winner.tr.abortNow()
	case <-time.After(3 * time.Second):
		t.Fatal("expected legitimate scanner to win after stalled peers cleared")
	}
}
