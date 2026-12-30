package pairing

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tmc/go-iroh/iroh"
	"github.com/tmc/go-iroh/key"
	"github.com/tmc/go-iroh/netaddr"
	"github.com/tmc/go-iroh/relay"
)

func TestPayload_EncodeParseAndValidation(t *testing.T) {
	displayerID := testEndpointID(t)
	var secret [16]byte
	for i := range secret {
		secret[i] = byte(i + 1)
	}

	encoded, out, err := encodePayload(payload{
		displayerRole: roleJoiner,
		displayerID:   displayerID,
		secret:        secret,
		relayURL:      "HTTPS://Relay-1.Any.Org:443/",
	}, false)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(encoded, PayloadPrefix))
	assert.Equal(t, strings.ToUpper(encoded), encoded)
	assert.NotContains(t, encoded, "=")
	assert.Equal(t, "https://relay-1.any.org", out.relayURL)

	// Case-insensitive parse and normalized allowlist matching.
	parsed, err := parsePayload("  "+strings.ToLower(encoded)+"\n", parseOptions{
		callerRole:       roleHolder,
		allowedRelays:    []string{"https://RELAY-1.any.org./"},
		enforceAllowlist: true,
	})
	require.NoError(t, err)
	assert.Equal(t, out.raw, parsed.raw)
	assert.Equal(t, out.displayerID, parsed.displayerID)
	assert.Equal(t, out.secret, parsed.secret)
	assert.Equal(t, out.relayURL, parsed.relayURL)
	assert.Equal(t, roleJoiner, parsed.displayerRole)

	// Wrong role rejected.
	_, err = parsePayload(encoded, parseOptions{callerRole: roleJoiner})
	require.ErrorIs(t, err, ErrWrongRole)

	// Unlisted relay rejected when allowlist is enforced.
	_, err = parsePayload(encoded, parseOptions{
		callerRole:       roleHolder,
		allowedRelays:    []string{"https://relay-2.any.org"},
		enforceAllowlist: true,
	})
	require.ErrorIs(t, err, ErrBadPayload)

	// Trailing bytes rejected.
	withTrailing := append(slices.Clone(out.raw), 0x00)
	trailingToken := PayloadPrefix + base32NoPad.EncodeToString(withTrailing)
	_, err = parsePayload(trailingToken, parseOptions{callerRole: roleHolder})
	require.ErrorIs(t, err, ErrBadPayload)

	// Truncated payload rejected.
	truncatedToken := PayloadPrefix + base32NoPad.EncodeToString(out.raw[:len(out.raw)-1])
	_, err = parsePayload(truncatedToken, parseOptions{callerRole: roleHolder})
	require.ErrorIs(t, err, ErrBadPayload)

	// Wrong version rejected.
	badVer := slices.Clone(out.raw)
	badVer[0] = 0x02
	_, err = parsePayload(PayloadPrefix+base32NoPad.EncodeToString(badVer), parseOptions{})
	require.ErrorIs(t, err, ErrBadPayload)

	// Plaintext http rejected unless allowInsecure is true.
	_, _, err = encodePayload(payload{
		displayerRole: roleHolder,
		displayerID:   displayerID,
		secret:        secret,
		relayURL:      "http://127.0.0.1:8080/",
	}, false)
	require.ErrorIs(t, err, ErrBadPayload)

	httpEncoded, httpOut, err := encodePayload(payload{
		displayerRole: roleHolder,
		displayerID:   displayerID,
		secret:        secret,
		relayURL:      "http://127.0.0.1:8080/",
	}, true)
	require.NoError(t, err)
	assert.Equal(t, "http://127.0.0.1:8080", httpOut.relayURL)

	_, err = parsePayload(httpEncoded, parseOptions{allowInsecure: false})
	require.ErrorIs(t, err, ErrBadPayload)

	parsedHTTP, err := parsePayload(httpEncoded, parseOptions{
		callerRole:       roleJoiner,
		allowedRelays:    []string{"http://127.0.0.1:8080/"},
		enforceAllowlist: true,
		allowInsecure:    true,
	})
	require.NoError(t, err)
	assert.Equal(t, "http://127.0.0.1:8080", parsedHTTP.relayURL)

	// Reject userinfo, query, fragment, missing host, non-ASCII host.
	for _, bad := range []string{
		"",
		"ftp://relay.any.org",
		"https://",
		"https://.",
		"https://user:pass@relay.any.org",
		"https://relay.any.org?foo=bar",
		"https://relay.any.org#frag",
		" https://relay.any.org",
		"https://рф.example",
	} {
		_, err := NormalizeRelayURL(bad, true)
		require.Error(t, err, "expected error for %q", bad)
	}
}

func TestValidatePlainTextAndPeerInfo(t *testing.T) {
	require.NoError(t, ValidatePlainText("", 10))
	require.NoError(t, ValidatePlainText("Alice's MacBook Pro 🖥️", 32))
	require.NoError(t, PeerInfo{Name: "Alice's MacBook Pro 🖥️", OS: "darwin", Version: "1.0"}.Validate())

	for label, name := range map[string]string{
		"latin":               "José's MacBook Pro",
		"cjk":                 "小明的手机",
		"combining marks":     "Zoe\u0308 Laptop",
		"zwj technologist":    "👩\u200d💻 laptop",
		"zwj family":          "👨\u200d👩\u200d👧 iPad",
		"rainbow flag":        "🏳\ufe0f\u200d🌈 Mac",
		"england flag (tags)": "🏴\U000e0067\U000e0062\U000e0065\U000e006e\U000e0067\U000e007f Mac",
		"persian zwnj":        "گوشی\u200cهای من",
		"sinhala zwj":         "ශ්\u200dරී phone",
		"malayalam zwnj":      "ഫോണ്\u200c",
		"hebrew + rlm":        "PC של דנה\u200f",
		"arabic + lrm":        "هاتف\u200e S24",
		"non-breaking space":  "Alice’s\u00a0iPhone",
	} {
		require.NoError(t, PeerInfo{Name: name}.Validate(), "legitimate name %s (%+q)", label, name)
	}

	for _, bad := range []string{
		"line1\nline2",
		"tab\there",
		"null\x00byte",
		"esc\x1b[31mred",
		"bidi\u202eoverride",
		"lri\u2066isolate",
		"sep\u2028line",
		"zwsp\u200bmark",
		"bom\ufeffmark",
		"wj\u2060mark",
		"shy\u00admark",
		"hangul\u3164fill",
		"tag\U000e0041mark",
		"ann\ufff9mark",
		"nel\u0085mark",
		"swap\u206amark",
		"alm\u061cmark",
		"ltag\U000e0001mark",
		"tspace\U000e0020mark",
		"tpunct\U000e002dmark",
		string([]byte{0xff, 0xfe}),
	} {
		require.Error(t, ValidatePlainText(bad, MaxNameRunes), "expected rejection for %q", bad)
	}
	require.Error(t, ValidatePlainText("123456", 5), "expected rune-cap rejection")

	// PeerInfo.Validate and non-empty Offer.AccountName reject blank, invisible,
	// format-only, and combining-only strings.
	for _, invisible := range []string{
		"", " ", "   ", "\u00a0", "\u200b", "\u200c", "\u200d", "\u200e", "\u200f",
		"\ufeff", "\u2060", "\u3164", "\u00ad", "\u0301", "\ufe0f", "\u034f", "\u17b4", "\u180b", "\u2800",
	} {
		err := PeerInfo{Name: invisible}.Validate()
		require.ErrorIs(t, err, ErrBadPeerInfo, "expected PeerInfo rejection for %+q", invisible)
		if invisible != "" {
			err = Offer{AccountId: "A1", AccountName: invisible, NetworkId: "net-1"}.Validate()
			require.ErrorIs(t, err, ErrBadOffer, "expected Offer rejection for %+q", invisible)
		}
	}
}

// Expected values come from an independent RFC 9496 / RFC 5869 derivation of the
// written protocol specification, pinning every label and key-schedule step.
func TestCPace_IndependentKeyScheduleVector(t *testing.T) {
	unhex := func(s string) []byte {
		b, err := hex.DecodeString(s)
		require.NoError(t, err)
		return b
	}
	seq := func(from, n int) []byte {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte(from + i)
		}
		return b
	}
	disp := [32]byte(append([]byte{0x58}, bytes.Repeat([]byte{0x66}, 31)...))
	scan := [32]byte(unhex("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a"))
	secret := [16]byte(seq(1, 16))
	hello := []byte(`{"type":"hello","name":"Laptop","os":"linux","version":"1.0"}`)

	_, p, err := encodePayload(payload{displayerRole: roleHolder, displayerID: disp, secret: secret, relayURL: "https://relay.any.org/"}, false)
	require.NoError(t, err)
	assert.Equal(t, "010258666666666666666666666666666666666666666666666666666666666666660102030405060708090a0b0c0d0e0f101568747470733a2f2f72656c61792e616e792e6f7267", hex.EncodeToString(p.raw))

	mac, err := initMAC(secret, disp, scan, p.raw)
	require.NoError(t, err)
	assert.Equal(t, "127b7df41c8a6fa3d231629802e310d7b3130a6ebb7a2a74cf74dda0dcbd37b5", hex.EncodeToString(mac[:]))

	th := transcriptHash(p.raw, scan, hello)
	assert.Equal(t, "c56ac4f0c3c84904192c82ff75197471cec49d206134fc6a9ab2eff29a24f124", hex.EncodeToString(th[:]))

	h, err := newCPaceHolderFromUniform(th, "004207", seq(0x10, 64))
	require.NoError(t, err)
	assert.Equal(t, "363b5ffdf712972957f8b2c3b9c926d892445ddac0375ffbe0c9856c0793c91c", hex.EncodeToString(h.yh))
	j, err := cpaceJoinerExchangeFromUniform(th, "004207", h.yh, seq(0x60, 64))
	require.NoError(t, err)
	assert.Equal(t, "18aa80a07820263c561bcd5fafe075ae93af6dc9006fff3ceaaf8beeb1ad421b", hex.EncodeToString(j.yj))
	k, err := h.finish(j.yj)
	require.NoError(t, err)
	assert.Equal(t, j.keys, k)
	assert.Equal(t, "bff3f47702bb2d45e797b65ec81df13a22797f2849cfe20186c0e1c0f92c32de", hex.EncodeToString(k.jConfirm[:]))
	assert.Equal(t, "b6fbb7da5430fa063a6435dfd91e5031c6311e5497a6ec93e144af1458a83e40", hex.EncodeToString(k.hConfirm[:]))
	assert.Equal(t, "5205429f3d8bf13d8b837ad8a612f0f507c193837524f47211b2633c04993905", hex.EncodeToString(k.grantKey[:]))
	assert.Equal(t, "d513b5b59dcae16f45663c6e5d450427c29324c6e05adb467445aeb44d123f08", hex.EncodeToString(j.tj[:]))

	in := buildOfferInput(th, h.yh, j.yj, Offer{AccountId: "ACCOUNT-ID", AccountName: "Alice é", NetworkId: "net-1"})
	assert.Equal(t, "616e7973796e632d706169722f312f6f6666657200c56ac4f0c3c84904192c82ff75197471cec49d206134fc6a9ab2eff29a24f124363b5ffdf712972957f8b2c3b9c926d892445ddac0375ffbe0c9856c0793c91c18aa80a07820263c561bcd5fafe075ae93af6dc9006fff3ceaaf8beeb1ad421b0000000a4143434f554e542d494400000008416c69636520c3a9000000056e65742d31", hex.EncodeToString(in))
	thMac := computeHolderOfferMAC(k.hConfirm, in)
	assert.Equal(t, "188e3202ef5715076d11cc26eca80c8943fea747f72fffb183eb9915a88e08fa", hex.EncodeToString(thMac[:]))
	sealed, err := sealSeed(k.grantKey, seq(0, 32), in)
	require.NoError(t, err)
	assert.Equal(t, "8a17ec6ba4c2f42ba2b89756a9ba8abce45e244595a9eb02d42587225060a7120b469132f0952161ad1b298ce100aae9", hex.EncodeToString(sealed))

	// Wrong code yields different keys and fails confirmation MAC.
	wrongJoiner, err := cpaceJoinerExchangeFromUniform(th, "004208", h.yh, seq(0x60, 64))
	require.NoError(t, err)
	wrongHolderKeys, err := h.finish(wrongJoiner.yj)
	require.NoError(t, err)
	assert.NotEqual(t, wrongJoiner.tj, computeJoinerConfirm(wrongHolderKeys.jConfirm))
	assert.NotEqual(t, wrongJoiner.keys.hConfirm, wrongHolderKeys.hConfirm)
	assert.NotEqual(t, wrongJoiner.keys.grantKey, wrongHolderKeys.grantKey)

	// Zeroing clears holder scalar and yh bytes.
	h.zero()
	assert.Nil(t, h.rh)

	// Reject identity point and zero scalar.
	var zeros [64]byte
	_, err = newCPaceHolderFromUniform(th, "004207", zeros[:])
	require.ErrorIs(t, err, ErrProtocolError)
	_, err = decodeNonIdentityElement(zeros[:32])
	require.ErrorIs(t, err, ErrProtocolError)

	// ValidateCode rejects malformed inputs; drawCode produces valid 6-digit strings.
	for _, bad := range []string{"", "12345", "1234567", "12345a", " 12345"} {
		require.ErrorIs(t, ValidateCode(bad), ErrBadCode)
	}
	for range 10 {
		drawn, err := drawCode()
		require.NoError(t, err)
		require.NoError(t, ValidateCode(drawn))
	}
}

func TestOfferAndSeedCrypto(t *testing.T) {
	priv, accountId, seed := testAccountKey(t)
	var th [32]byte
	yh := bytes.Repeat([]byte{0x11}, 32)
	yj := bytes.Repeat([]byte{0x22}, 32)
	offer := Offer{AccountId: accountId, AccountName: "Alice", NetworkId: "net-1"}
	input := buildOfferInput(th, yh, yj, offer)

	sig, err := signOffer(priv, input)
	require.NoError(t, err)
	require.NoError(t, verifyOfferSig(accountId, input, sig))

	tampered := buildOfferInput(th, yh, yj, Offer{AccountId: accountId, AccountName: "Mallory", NetworkId: "net-1"})
	require.ErrorIs(t, verifyOfferSig(accountId, tampered, sig), ErrBadOffer)

	var grantKey [32]byte
	grantKey[0] = 0x55
	sealed, err := sealSeed(grantKey, seed, input)
	require.NoError(t, err)

	opened, err := openSeed(grantKey, sealed, input)
	require.NoError(t, err)
	assert.Equal(t, seed, opened)

	_, err = openSeed(grantKey, sealed, tampered)
	require.ErrorIs(t, err, ErrBadOffer)
}

func TestSessionPipe_HappyPathExpiresRefreshAndTakeSeed(t *testing.T) {
	priv, accountId, wantSeed := testAccountKey(t)
	f := testPipePair(t)

	timeouts := Timeouts{StepTTL: 5 * time.Second, MaxLifetime: 30 * time.Second}
	holder, err := startHolderOnPipe(HolderConfig{
		SignKey:     priv,
		AccountId:   accountId,
		AccountName: "Alice",
		NetworkId:   "net-main",
		Timeouts:    timeouts,
	}, f.hConn, f.p, f.scannerID)
	require.NoError(t, err)
	defer holder.Cancel()

	joiner, err := startJoinerOnPipe(JoinerConfig{
		Peer:      PeerInfo{Name: "Linux CLI", OS: "linux", Version: "1.0.0"},
		NetworkId: "net-main",
		Timeouts:  timeouts,
	}, f.jConn, f.p, f.scannerID)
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

	// Complete before TakeSeed must fail with ErrInvalidState.
	require.ErrorIs(t, joiner.Complete("12D3KooWJoinedDevice"), ErrInvalidState)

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
	assert.Empty(t, jDone.Payload)

	hDone := waitHolderState(t, holder, HolderStateCompleted, 2*time.Second)
	assert.Equal(t, "12D3KooWJoinedDevice", hDone.PeerId)
	assert.True(t, hDone.KeySent)
	assert.Empty(t, hDone.Code)
	assert.Empty(t, hDone.Payload)
}

func TestSessionPipe_WrongCodeBurnsAndFiresCallbackOnce(t *testing.T) {
	priv, accountId, _ := testAccountKey(t)
	f := testPipePair(t)

	var wrongCount atomic.Int32
	holder, err := startHolderOnPipe(HolderConfig{
		SignKey:     priv,
		AccountId:   accountId,
		NetworkId:   "net-1",
		OnWrongCode: func() { wrongCount.Add(1) },
	}, f.hConn, f.p, f.scannerID)
	require.NoError(t, err)
	defer holder.Cancel()

	joiner, err := startJoinerOnPipe(JoinerConfig{
		Peer:      PeerInfo{Name: "Device"},
		NetworkId: "net-1",
	}, f.jConn, f.p, f.scannerID)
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
			f := testPipePair(t)

			holder, err := startHolderOnPipe(HolderConfig{
				SignKey:   priv,
				AccountId: accountId,
				NetworkId: "net-1",
			}, f.hConn, f.p, f.scannerID)
			require.NoError(t, err)
			defer holder.Cancel()

			joiner, err := startJoinerOnPipe(JoinerConfig{
				Peer:       PeerInfo{Name: "Device"},
				NetworkId:  tc.networkId,
				CheckOffer: tc.checkHook,
			}, f.jConn, f.p, f.scannerID)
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
		f := testPipePair(t)
		joiner, err := startJoinerOnPipe(JoinerConfig{Peer: PeerInfo{Name: "Dev"}, NetworkId: "net-1"}, f.jConn, f.p, f.scannerID)
		require.NoError(t, err)
		defer joiner.Cancel()

		hello, err := readFramed(f.hConn, maxFrame)
		require.NoError(t, err)
		th := transcriptHash(f.p.raw, f.scannerID, hello)

		ch, err := newCPaceHolder(th, "123456")
		require.NoError(t, err)
		body, _ := json.Marshal(codeReadyMsg{Type: "code_ready", Yh: ch.yh})
		require.NoError(t, writeFramed(f.hConn, body))

		waitJoinerState(t, joiner, JoinerStateAwaitingCode, 2*time.Second)
		submitErrCh := make(chan error, 1)
		go func() { submitErrCh <- joiner.SubmitCode("123456") }()

		proofBytes, err := readFramed(f.hConn, maxFrame)
		require.NoError(t, err)
		require.NoError(t, <-submitErrCh)
		var proof codeProofMsg
		require.NoError(t, json.Unmarshal(proofBytes, &proof))

		priv, accountId, _ := testAccountKey(t)
		offer := Offer{AccountId: accountId, NetworkId: "net-1"}
		in := buildOfferInput(th, ch.yh, proof.Yj, offer)
		sig, err := signOffer(priv, in)
		require.NoError(t, err)

		offerBody, _ := json.Marshal(offerMsg{
			Type:      "offer",
			AccountId: accountId,
			NetworkId: "net-1",
			Sig:       sig,
			ThMac:     bytes.Repeat([]byte{0xde}, 32),
		})
		require.NoError(t, writeFramed(f.hConn, offerBody))

		abortFrame, err := readFramed(f.hConn, maxFrame)
		require.NoError(t, err)
		require.ErrorIs(t, parseAbortError(abortFrame), ErrWrongCode)

		jFail := waitJoinerState(t, joiner, JoinerStateFailed, 2*time.Second)
		require.ErrorIs(t, jFail.Error, ErrWrongCode)
	})

	t.Run("tampered_offer_sig_returns_bad_offer", func(t *testing.T) {
		f := testPipePair(t)
		joiner, err := startJoinerOnPipe(JoinerConfig{Peer: PeerInfo{Name: "Dev"}, NetworkId: "net-1"}, f.jConn, f.p, f.scannerID)
		require.NoError(t, err)
		defer joiner.Cancel()

		hello, err := readFramed(f.hConn, maxFrame)
		require.NoError(t, err)
		th := transcriptHash(f.p.raw, f.scannerID, hello)

		ch, err := newCPaceHolder(th, "111222")
		require.NoError(t, err)
		body, _ := json.Marshal(codeReadyMsg{Type: "code_ready", Yh: ch.yh})
		require.NoError(t, writeFramed(f.hConn, body))

		waitJoinerState(t, joiner, JoinerStateAwaitingCode, 2*time.Second)
		submitErrCh := make(chan error, 1)
		go func() { submitErrCh <- joiner.SubmitCode("111222") }()

		proofBytes, err := readFramed(f.hConn, maxFrame)
		require.NoError(t, err)
		require.NoError(t, <-submitErrCh)
		var proof codeProofMsg
		require.NoError(t, json.Unmarshal(proofBytes, &proof))

		keys, err := ch.finish(proof.Yj)
		require.NoError(t, err)
		priv, accountId, _ := testAccountKey(t)
		offer := Offer{AccountId: accountId, NetworkId: "net-1"}
		in := buildOfferInput(th, ch.yh, proof.Yj, offer)
		sig, err := signOffer(priv, in)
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
		require.NoError(t, writeFramed(f.hConn, offerBody))

		abortFrame, err := readFramed(f.hConn, maxFrame)
		require.NoError(t, err)
		require.ErrorIs(t, parseAbortError(abortFrame), ErrProtocolError)

		jFail := waitJoinerState(t, joiner, JoinerStateFailed, 2*time.Second)
		require.ErrorIs(t, jFail.Error, ErrBadOffer)
	})

	t.Run("mismatched_seed_for_offer_returns_bad_offer", func(t *testing.T) {
		f := testPipePair(t)
		joiner, err := startJoinerOnPipe(JoinerConfig{Peer: PeerInfo{Name: "Dev"}, NetworkId: "net-1"}, f.jConn, f.p, f.scannerID)
		require.NoError(t, err)
		defer joiner.Cancel()

		hello, err := readFramed(f.hConn, maxFrame)
		require.NoError(t, err)
		th := transcriptHash(f.p.raw, f.scannerID, hello)

		ch, err := newCPaceHolder(th, "654321")
		require.NoError(t, err)
		body, _ := json.Marshal(codeReadyMsg{Type: "code_ready", Yh: ch.yh})
		require.NoError(t, writeFramed(f.hConn, body))

		waitJoinerState(t, joiner, JoinerStateAwaitingCode, 2*time.Second)
		submitErrCh := make(chan error, 1)
		go func() { submitErrCh <- joiner.SubmitCode("654321") }()

		proofBytes, err := readFramed(f.hConn, maxFrame)
		require.NoError(t, err)
		require.NoError(t, <-submitErrCh)
		var proof codeProofMsg
		require.NoError(t, json.Unmarshal(proofBytes, &proof))

		keys, err := ch.finish(proof.Yj)
		require.NoError(t, err)
		priv, accountId, _ := testAccountKey(t)
		_, _, otherSeed := testAccountKey(t)

		offer := Offer{AccountId: accountId, NetworkId: "net-1"}
		in := buildOfferInput(th, ch.yh, proof.Yj, offer)
		sig, err := signOffer(priv, in)
		require.NoError(t, err)
		thMac := computeHolderOfferMAC(keys.hConfirm, in)

		offerBody, _ := json.Marshal(offerMsg{
			Type:      "offer",
			AccountId: accountId,
			NetworkId: "net-1",
			Sig:       sig,
			ThMac:     thMac[:],
		})
		require.NoError(t, writeFramed(f.hConn, offerBody))
		waitJoinerState(t, joiner, JoinerStateOffered, 2*time.Second)

		confirmErrCh := make(chan error, 1)
		go func() { confirmErrCh <- joiner.ConfirmOffer() }()
		_, err = readFramed(f.hConn, maxFrame)
		require.NoError(t, err)
		require.NoError(t, <-confirmErrCh)

		// Seal a DIFFERENT account's seed under valid grantKey + offerInput AAD.
		sealed, err := sealSeed(keys.grantKey, otherSeed, in)
		require.NoError(t, err)
		grantBody, _ := json.Marshal(grantMsg{Type: "grant", SealedSeed: sealed})
		require.NoError(t, writeFramed(f.hConn, grantBody))

		abortFrame, err := readFramed(f.hConn, maxFrame)
		require.NoError(t, err)
		require.ErrorIs(t, parseAbortError(abortFrame), ErrProtocolError)

		jFail := waitJoinerState(t, joiner, JoinerStateFailed, 2*time.Second)
		require.ErrorIs(t, jFail.Error, ErrBadOffer)
	})
}

func TestSessionPipe_PostGrantFailuresReportGrantUnconfirmed(t *testing.T) {
	for _, mode := range []string{"disconnect", "abort", "fail", "expiry"} {
		t.Run(mode, func(t *testing.T) {
			priv, accountId, _ := testAccountKey(t)
			f := testPipePair(t)

			timeouts := Timeouts{StepTTL: 5 * time.Second, MaxLifetime: 30 * time.Second}
			if mode == "expiry" {
				timeouts = Timeouts{StepTTL: 150 * time.Millisecond, MaxLifetime: 5 * time.Second}
			}

			holder, err := startHolderOnPipe(HolderConfig{
				SignKey:   priv,
				AccountId: accountId,
				NetworkId: "net-1",
				Timeouts:  timeouts,
			}, f.hConn, f.p, f.scannerID)
			require.NoError(t, err)
			defer holder.Cancel()

			joiner, err := startJoinerOnPipe(JoinerConfig{
				Peer:      PeerInfo{Name: "Dev"},
				NetworkId: "net-1",
				Timeouts:  Timeouts{StepTTL: 5 * time.Second, MaxLifetime: 30 * time.Second},
			}, f.jConn, f.p, f.scannerID)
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

			bootErr := ErrNetworkMismatch
			switch mode {
			case "disconnect":
				_ = f.jConn.Close()
			case "abort":
				joiner.Cancel()
			case "fail":
				require.NoError(t, joiner.Fail(bootErr))
				require.ErrorIs(t, joiner.Snapshot().Error, bootErr)
				require.ErrorIs(t, joiner.Fail(ErrRejected), ErrInvalidState)
			case "expiry":
				// Let holder's 150ms post-grant step timer fire.
			}

			hFail := waitHolderState(t, holder, HolderStateFailed, 2*time.Second)
			assert.True(t, hFail.KeySent)
			require.ErrorIs(t, hFail.Error, ErrGrantUnconfirmed)
		})
	}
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
			assert.Empty(t, hDone.Payload)
			assert.Empty(t, joiner.Snapshot().Payload)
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
	p, err := parsePayload(token, parseOptions{callerRole: roleJoiner, allowInsecure: true})
	require.NoError(t, err)

	// Send an invalid init MAC from an attacker endpoint; slot must remain open.
	rogueEP, addr := rawScanner(t, ctx, p)
	defer shutdownEndpoint(rogueEP)

	rogueConn, err := rogueEP.Connect(ctx, addr, ALPN)
	require.NoError(t, err)
	rogueStream, err := rogueConn.OpenStreamSync(ctx)
	require.NoError(t, err)
	badInit, _ := json.Marshal(initMsg{Type: "init", MAC: bytes.Repeat([]byte{0x99}, 32)})
	require.NoError(t, writeFramed(rogueStream, badInit))

	select {
	case <-rogueConn.Context().Done():
	case <-time.After(3 * time.Second):
		require.FailNow(t, "expected displayer to close bad-init connection")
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

	// Legitimate joiner #2 scanning the same payload receives ErrBusy (either on dial refuse or abort).
	joiner2, err := StartJoiner(ctx, JoinerConfig{
		Mode:          ModeScan,
		Payload:       token,
		RelayURLs:     []string{srv.URL},
		AllowInsecure: true,
		Peer:          PeerInfo{Name: "Joiner 2"},
		NetworkId:     "net-1",
	})
	if err != nil {
		require.ErrorIs(t, err, ErrBusy)
	} else {
		defer joiner2.Cancel()
		j2Fail := waitJoinerState(t, joiner2, JoinerStateFailed, 5*time.Second)
		require.ErrorIs(t, j2Fail.Error, ErrBusy)
	}

	// Joiner #1 still completes cleanly.
	code, err := holder.Approve()
	require.NoError(t, err)
	waitJoinerState(t, joiner1, JoinerStateAwaitingCode, 5*time.Second)
	require.NoError(t, joiner1.SubmitCode(code))
	waitJoinerState(t, joiner1, JoinerStateOffered, 5*time.Second)
	require.NoError(t, joiner1.ConfirmOffer())
	waitJoinerState(t, joiner1, JoinerStateGranted, 5*time.Second)
	_, _, err = joiner1.TakeSeed()
	require.NoError(t, err)
	require.NoError(t, joiner1.Complete("12D3KooWJoiner1"))
	waitHolderState(t, holder, HolderStateCompleted, 5*time.Second)
}

func TestRelayIntegration_UnilateralCancelFastDelivery(t *testing.T) {
	srv := startTestRelay(t)

	t.Run("holder_cancels_delivers_rejected_fast", func(t *testing.T) {
		r := startRig(t, srv.URL, false, Timeouts{})
		r.advance(t, "awaiting_code")

		start := time.Now()
		r.h.Cancel()
		jFail := waitJoinerState(t, r.j, JoinerStateFailed, 2*time.Second)
		require.ErrorIs(t, jFail.Error, ErrRejected)
		assert.Less(t, time.Since(start), 2*time.Second)
		r.j.Cancel()
	})

	t.Run("joiner_cancels_delivers_rejected_fast", func(t *testing.T) {
		r := startRig(t, srv.URL, false, Timeouts{})
		r.advance(t, "awaiting_approval")

		start := time.Now()
		r.j.Cancel()
		hFail := waitHolderState(t, r.h, HolderStateFailed, 2*time.Second)
		require.ErrorIs(t, hFail.Error, ErrRejected)
		assert.Less(t, time.Since(start), 2*time.Second)
		r.h.Cancel()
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
	_, _, err = joiner.TakeSeed()
	require.NoError(t, err)
	require.NoError(t, joiner.Complete("12D3KooWFailover"))
	waitHolderState(t, holder, HolderStateCompleted, 5*time.Second)

	// Single dead relay returns ErrRelayUnreachable.
	origRelayTimeout := relayConnectTimeout
	relayConnectTimeout = 400 * time.Millisecond
	t.Cleanup(func() { relayConnectTimeout = origRelayTimeout })

	deadCtx, deadCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer deadCancel()
	_, err = StartJoiner(deadCtx, JoinerConfig{
		Mode:          ModeDisplay,
		RelayURLs:     []string{deadRelay.URL},
		AllowInsecure: true,
		Peer:          PeerInfo{Name: "Dead Only"},
		NetworkId:     "net-1",
	})
	require.ErrorIs(t, err, ErrRelayUnreachable)

	// Invalid configured relay URL must not masquerade as ErrBadPayload.
	_, err = StartJoiner(ctx, JoinerConfig{
		Mode:      ModeDisplay,
		RelayURLs: []string{"ftp://bad.relay"},
		Peer:      PeerInfo{Name: "Bad Config"},
		NetworkId: "net-1",
	})
	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrBadPayload)
}

func TestRelayIntegration_PreProofInFlightCap(t *testing.T) {
	srv := startTestRelay(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	db, err := bindDisplayer(ctx, roleHolder, []string{srv.URL}, true)
	require.NoError(t, err)
	defer db.shutdown(abortRejected)

	rURL, err := netaddr.ParseRelayURL(db.payload.relayURL)
	require.NoError(t, err)
	dispID, err := key.NewEndpointID(db.payload.displayerID)
	require.NoError(t, err)
	addr := netaddr.NewEndpointAddr(dispID).WithRelayURL(rURL)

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

	require.Eventually(t, func() bool {
		return db.inFlight.Load() == maxPreProofInFlight
	}, 3*time.Second, 20*time.Millisecond)

	// 9th concurrent unauthenticated peer is refused immediately by in.Refuse().
	ninthEP, _ := rawScanner(t, ctx, db.payload)
	defer shutdownEndpoint(ninthEP)

	ninthCtx, ninthCancel := context.WithTimeout(ctx, 2*time.Second)
	defer ninthCancel()
	ninthConn, ninthErr := ninthEP.Connect(ninthCtx, addr, ALPN)
	if ninthErr == nil {
		select {
		case <-ninthConn.Context().Done():
		case <-time.After(2 * time.Second):
			require.FailNow(t, "expected 9th connection to be refused")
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
		require.FailNow(t, "expected legitimate scanner to win after stalled peers cleared")
	}
}
