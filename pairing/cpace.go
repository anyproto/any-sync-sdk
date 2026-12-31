package pairing

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/ed25519"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/big"
	"slices"

	"github.com/anyproto/any-sync/util/crypto"
	"github.com/gtank/ristretto255"
)

const (
	hkdfInfoAuth       = "anysync-pair/1/auth"
	hmacPrefixInit     = "anysync-pair/1/init"
	transcriptPrefix   = "anysync-pair/1/transcript"
	hkdfInfoCPaceGen   = "anysync-pair/1/cpace-gen"
	hkdfInfoCPaceJ     = "anysync-pair/1/cpace-j"
	hkdfInfoCPaceH     = "anysync-pair/1/cpace-h"
	hkdfInfoCPaceGrant = "anysync-pair/1/cpace-grant"
	joinerConfirmLabel = "joiner-confirm"
	offerInputPrefix   = "anysync-pair/1/offer\x00"

	cpaceCodeBound = 1_000_000
	cpaceCodeLen   = 6
)

var cpaceCodeMax = big.NewInt(cpaceCodeBound)

type cpaceKeys struct {
	jConfirm [32]byte
	hConfirm [32]byte
	grantKey [32]byte
}

func (k *cpaceKeys) zero() {
	clear(k.jConfirm[:])
	clear(k.hConfirm[:])
	clear(k.grantKey[:])
}

type cpaceHolder struct {
	rh *ristretto255.Scalar
	yh []byte
	th [32]byte
}

func (h *cpaceHolder) finish(yjBytes []byte) (cpaceKeys, error) {
	yjElem, err := decodeNonIdentityElement(yjBytes)
	if err != nil {
		return cpaceKeys{}, err
	}
	shared := ristretto255.NewIdentityElement().ScalarMult(h.rh, yjElem)
	defer func() { *shared = *ristretto255.NewIdentityElement() }()
	if shared.Equal(ristretto255.NewIdentityElement()) == 1 {
		return cpaceKeys{}, fmt.Errorf("%w: cpace identity shared point", ErrProtocolError)
	}
	sharedBytes := shared.Bytes()
	defer clear(sharedBytes)
	return deriveCPaceKeys(h.th, sharedBytes, h.yh, yjBytes)
}

func (h *cpaceHolder) zero() {
	if h == nil {
		return
	}
	if h.rh != nil {
		*h.rh = *ristretto255.NewScalar()
		h.rh = nil
	}
	clear(h.yh)
	clear(h.th[:])
}

type cpaceJoinerResult struct {
	yj   []byte
	tj   [32]byte
	keys cpaceKeys
}

// ValidateCode verifies that code consists of exactly 6 ASCII digits.
func ValidateCode(code string) error {
	if len(code) != cpaceCodeLen {
		return ErrBadCode
	}
	for i := range len(code) {
		if code[i] < '0' || code[i] > '9' {
			return ErrBadCode
		}
	}
	return nil
}

func drawCode() (string, error) {
	n, err := rand.Int(rand.Reader, cpaceCodeMax)
	if err != nil {
		return "", fmt.Errorf("draw code: %w", err)
	}
	return fmt.Sprintf("%06d", n.Int64()), nil
}

func initMAC(secret [16]byte, displayerID, scannerID [32]byte, payloadRaw []byte) ([32]byte, error) {
	var out [32]byte
	salt := slices.Concat(displayerID[:], scannerID[:])
	authKey, err := hkdf.Key(sha256.New, secret[:], salt, hkdfInfoAuth, 32)
	if err != nil {
		return out, fmt.Errorf("derive auth key: %w", err)
	}
	defer clear(authKey)

	payloadHash := sha256.Sum256(payloadRaw)
	mac := hmac.New(sha256.New, authKey)
	mac.Write([]byte(hmacPrefixInit))
	mac.Write(payloadHash[:])
	copy(out[:], mac.Sum(nil))
	return out, nil
}

func transcriptHash(payloadRaw []byte, scannerID [32]byte, helloFrame []byte) [32]byte {
	h := sha256.New()
	h.Write([]byte(transcriptPrefix))
	h.Write(payloadRaw)
	h.Write(scannerID[:])
	var lenBuf [2]byte
	binary.BigEndian.PutUint16(lenBuf[:], uint16(len(helloFrame)))
	h.Write(lenBuf[:])
	h.Write(helloFrame)
	var out [32]byte
	h.Sum(out[:0])
	return out
}

func buildOfferInput(th [32]byte, yh, yj []byte, offer Offer) []byte {
	size := len(offerInputPrefix) + len(th) + len(yh) + len(yj) +
		4 + len(offer.AccountId) +
		4 + len(offer.AccountName) +
		4 + len(offer.NetworkId)
	buf := make([]byte, 0, size)
	buf = append(buf, offerInputPrefix...)
	buf = append(buf, th[:]...)
	buf = append(buf, yh...)
	buf = append(buf, yj...)
	buf = appendLen32String(buf, offer.AccountId)
	buf = appendLen32String(buf, offer.AccountName)
	buf = appendLen32String(buf, offer.NetworkId)
	return buf
}

func signOffer(priv crypto.PrivKey, offerInput []byte) ([]byte, error) {
	if priv == nil {
		return nil, errors.New("pairing: signing key is nil")
	}
	return priv.Sign(offerInput)
}

func verifyOfferSig(accountId string, offerInput, sig []byte) error {
	pub, err := crypto.DecodeAccountAddress(accountId)
	if err != nil {
		return fmt.Errorf("%w: decode accountId: %v", ErrBadOffer, err)
	}
	ok, err := pub.Verify(offerInput, sig)
	if err != nil || !ok {
		return fmt.Errorf("%w: signature verification failed", ErrBadOffer)
	}
	return nil
}

func sealSeed(grantKey [32]byte, seed, aad []byte) ([]byte, error) {
	if len(seed) != ed25519.SeedSize {
		return nil, fmt.Errorf("pairing: seed must be %d bytes, got %d", ed25519.SeedSize, len(seed))
	}
	block, err := aes.NewCipher(grantKey[:])
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	var nonce [12]byte
	return gcm.Seal(nil, nonce[:], seed, aad), nil
}

func openSeed(grantKey [32]byte, sealed, aad []byte) ([]byte, error) {
	block, err := aes.NewCipher(grantKey[:])
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	var nonce [12]byte
	plain, err := gcm.Open(nil, nonce[:], sealed, aad)
	if err != nil {
		return nil, fmt.Errorf("%w: decrypt seed failed", ErrBadOffer)
	}
	if len(plain) != ed25519.SeedSize {
		clear(plain)
		return nil, fmt.Errorf("%w: invalid seed length %d", ErrBadOffer, len(plain))
	}
	return plain, nil
}

func newCPaceHolder(th [32]byte, code string) (*cpaceHolder, error) {
	rh, err := randomNonZeroScalar()
	if err != nil {
		return nil, err
	}
	return newCPaceHolderWithScalar(th, code, rh)
}

func newCPaceHolderWithScalar(th [32]byte, code string, rh *ristretto255.Scalar) (*cpaceHolder, error) {
	gen, err := cpaceGenerator(th, code)
	if err != nil {
		return nil, err
	}
	defer func() { *gen = *ristretto255.NewIdentityElement() }()
	yhElem := ristretto255.NewIdentityElement().ScalarMult(rh, gen)
	if yhElem.Equal(ristretto255.NewIdentityElement()) == 1 {
		return nil, fmt.Errorf("%w: cpace identity point", ErrProtocolError)
	}
	return &cpaceHolder{
		rh: rh,
		yh: yhElem.Bytes(),
		th: th,
	}, nil
}

func cpaceJoinerExchange(th [32]byte, code string, yhBytes []byte) (cpaceJoinerResult, error) {
	rj, err := randomNonZeroScalar()
	if err != nil {
		return cpaceJoinerResult{}, err
	}
	defer func() { *rj = *ristretto255.NewScalar() }()
	return cpaceJoinerExchangeWithScalar(th, code, yhBytes, rj)
}

func cpaceJoinerExchangeWithScalar(th [32]byte, code string, yhBytes []byte, rj *ristretto255.Scalar) (cpaceJoinerResult, error) {
	yhElem, err := decodeNonIdentityElement(yhBytes)
	if err != nil {
		return cpaceJoinerResult{}, err
	}
	gen, err := cpaceGenerator(th, code)
	if err != nil {
		return cpaceJoinerResult{}, err
	}
	defer func() { *gen = *ristretto255.NewIdentityElement() }()
	yjElem := ristretto255.NewIdentityElement().ScalarMult(rj, gen)
	if yjElem.Equal(ristretto255.NewIdentityElement()) == 1 {
		return cpaceJoinerResult{}, fmt.Errorf("%w: cpace identity point", ErrProtocolError)
	}
	shared := ristretto255.NewIdentityElement().ScalarMult(rj, yhElem)
	defer func() { *shared = *ristretto255.NewIdentityElement() }()
	if shared.Equal(ristretto255.NewIdentityElement()) == 1 {
		return cpaceJoinerResult{}, fmt.Errorf("%w: cpace identity shared point", ErrProtocolError)
	}
	yjBytes := yjElem.Bytes()
	sharedBytes := shared.Bytes()
	defer clear(sharedBytes)
	keys, err := deriveCPaceKeys(th, sharedBytes, yhBytes, yjBytes)
	if err != nil {
		return cpaceJoinerResult{}, err
	}
	return cpaceJoinerResult{
		yj:   yjBytes,
		tj:   computeJoinerConfirm(keys.jConfirm),
		keys: keys,
	}, nil
}

func cpaceGenerator(th [32]byte, code string) (*ristretto255.Element, error) {
	if err := ValidateCode(code); err != nil {
		return nil, err
	}
	uniform, err := hkdf.Key(sha256.New, []byte(code), th[:], hkdfInfoCPaceGen, 64)
	if err != nil {
		return nil, err
	}
	defer clear(uniform)
	gen, err := ristretto255.NewIdentityElement().SetUniformBytes(uniform)
	if err != nil {
		return nil, err
	}
	if gen.Equal(ristretto255.NewIdentityElement()) == 1 {
		return nil, fmt.Errorf("%w: cpace generator is identity", ErrProtocolError)
	}
	return gen, nil
}

func randomNonZeroScalar() (*ristretto255.Scalar, error) {
	var buf [64]byte
	defer clear(buf[:])
	zero := ristretto255.NewScalar()
	for range 8 {
		if _, err := io.ReadFull(rand.Reader, buf[:]); err != nil {
			return nil, err
		}
		s, err := ristretto255.NewScalar().SetUniformBytes(buf[:])
		if err != nil {
			return nil, err
		}
		if s.Equal(zero) == 0 {
			return s, nil
		}
	}
	return nil, errors.New("pairing: failed to sample non-zero scalar")
}

func decodeNonIdentityElement(b []byte) (*ristretto255.Element, error) {
	elem, err := ristretto255.NewIdentityElement().SetCanonicalBytes(b)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid ristretto255 element", ErrProtocolError)
	}
	if elem.Equal(ristretto255.NewIdentityElement()) == 1 {
		return nil, fmt.Errorf("%w: identity ristretto255 element", ErrProtocolError)
	}
	return elem, nil
}

func deriveCPaceKeys(th [32]byte, sharedBytes, yhBytes, yjBytes []byte) (cpaceKeys, error) {
	var out cpaceKeys
	ikm := slices.Concat(sharedBytes, yhBytes, yjBytes)
	defer clear(ikm)

	isk, err := hkdf.Extract(sha256.New, ikm, th[:])
	if err != nil {
		return out, err
	}
	defer clear(isk)

	jBytes, err := hkdf.Expand(sha256.New, isk, hkdfInfoCPaceJ, 32)
	if err != nil {
		return out, err
	}
	hBytes, err := hkdf.Expand(sha256.New, isk, hkdfInfoCPaceH, 32)
	if err != nil {
		clear(jBytes)
		return out, err
	}
	gBytes, err := hkdf.Expand(sha256.New, isk, hkdfInfoCPaceGrant, 32)
	if err != nil {
		clear(jBytes)
		clear(hBytes)
		return out, err
	}
	copy(out.jConfirm[:], jBytes)
	copy(out.hConfirm[:], hBytes)
	copy(out.grantKey[:], gBytes)
	clear(jBytes)
	clear(hBytes)
	clear(gBytes)
	return out, nil
}

func computeJoinerConfirm(jConfirm [32]byte) [32]byte {
	var out [32]byte
	mac := hmac.New(sha256.New, jConfirm[:])
	mac.Write([]byte(joinerConfirmLabel))
	copy(out[:], mac.Sum(nil))
	return out
}

func computeHolderOfferMAC(hConfirm [32]byte, offerInput []byte) [32]byte {
	var out [32]byte
	mac := hmac.New(sha256.New, hConfirm[:])
	mac.Write(offerInput)
	copy(out[:], mac.Sum(nil))
	return out
}

func appendLen32String(dst []byte, s string) []byte {
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(s)))
	return append(dst, s...)
}
