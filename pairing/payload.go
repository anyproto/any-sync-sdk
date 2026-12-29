// Package pairing implements relay-only iroh device pairing using CPace PAKE
// over ristretto255 to transfer a 32-byte Ed25519 account seed between devices.
package pairing

import (
	"encoding/base32"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/tmc/go-iroh/key"
	"github.com/tmc/go-iroh/netaddr"
)

const (
	// ALPN is the QUIC application-layer protocol identifier for pairing.
	ALPN = "anysync-pair/1"

	// PayloadPrefix prefixes the canonical uppercase pairing token string.
	PayloadPrefix = "ANYPAIR1"

	// PayloadVersion is the binary payload format version byte.
	PayloadVersion byte = 0x01

	// MaxRelayURLLen is the maximum UTF-8 byte length of an encoded relay URL.
	MaxRelayURLLen = 255

	// MaxNameRunes bounds PeerInfo.Name length in Unicode code points.
	MaxNameRunes = 100
	// MaxOSRunes bounds PeerInfo.OS length in Unicode code points.
	MaxOSRunes = 32
	// MaxVersionRunes bounds PeerInfo.Version length in Unicode code points.
	MaxVersionRunes = 64
	// MaxAccountNameRunes bounds Offer.AccountName length in Unicode code points.
	MaxAccountNameRunes = 100
	// MaxPeerIDRunes bounds peer identifiers carried in done frames.
	MaxPeerIDRunes = 128

	payloadHeaderLen = 1 + 1 + 32 + 16 + 1
)

var base32NoPad = base32.StdEncoding.WithPadding(base32.NoPadding)

// Exported sentinel errors describing pairing failure modes.
var (
	ErrBadPayload       = errors.New("pairing: invalid payload")
	ErrWrongRole        = errors.New("pairing: payload role matches caller")
	ErrBadCode          = errors.New("pairing: verification code must be 6 digits")
	ErrDisabled         = errors.New("pairing: no relay URLs configured")
	ErrRelayUnreachable = errors.New("pairing: relay unreachable")
	ErrBusy             = errors.New("pairing: peer session already claimed")
	ErrExpired          = errors.New("pairing: session expired")
	ErrRejected         = errors.New("pairing: session rejected")
	ErrWrongCode        = errors.New("pairing: wrong verification code")
	ErrNetworkMismatch  = errors.New("pairing: network mismatch")
	ErrBadOffer         = errors.New("pairing: invalid account offer")
	ErrPeerDisconnected = errors.New("pairing: peer disconnected")
	ErrProtocolError    = errors.New("pairing: protocol error")
	ErrGrantUnconfirmed = errors.New("pairing: grant sent before confirmation failed")
	ErrInvalidState     = errors.New("pairing: invalid session state")
	ErrAlreadyClaimed   = errors.New("pairing: account seed already claimed")
)

// Role identifies which side of a pairing session displayed the QR/token.
type Role uint8

const (
	// RoleJoiner identifies the device joining an existing account.
	RoleJoiner Role = 0x01
	// RoleHolder identifies the device holding the account key.
	RoleHolder Role = 0x02
)

// String returns the human-readable role name.
func (r Role) String() string {
	switch r {
	case RoleJoiner:
		return "joiner"
	case RoleHolder:
		return "holder"
	default:
		return "unknown"
	}
}

func (r Role) valid() bool {
	return r == RoleJoiner || r == RoleHolder
}

// Mode selects whether a session displays a pairing token or scans one.
type Mode string

const (
	// ModeDisplay binds a relay-only listener and generates an ANYPAIR1 token.
	ModeDisplay Mode = "display"
	// ModeScan parses an ANYPAIR1 token and dials the displaying peer.
	ModeScan Mode = "scan"
)

// PeerInfo describes the joining device shown to the holder during approval.
type PeerInfo struct {
	Name    string `json:"name"`
	OS      string `json:"os,omitempty"`
	Version string `json:"version,omitempty"`
}

// Validate checks every PeerInfo field against plain-text and length limits.
func (p PeerInfo) Validate() error {
	if err := ValidatePlainText(p.Name, MaxNameRunes); err != nil {
		return fmt.Errorf("peer name: %w", err)
	}
	if err := ValidatePlainText(p.OS, MaxOSRunes); err != nil {
		return fmt.Errorf("peer os: %w", err)
	}
	if err := ValidatePlainText(p.Version, MaxVersionRunes); err != nil {
		return fmt.Errorf("peer version: %w", err)
	}
	return nil
}

// Offer describes the account presented by the holder before granting its seed.
type Offer struct {
	AccountId   string `json:"accountId"`
	AccountName string `json:"accountName,omitempty"`
	NetworkId   string `json:"networkId"`
}

// Validate checks Offer fields against plain-text and length limits.
func (o Offer) Validate() error {
	if o.AccountId == "" {
		return fmt.Errorf("%w: empty accountId", ErrBadOffer)
	}
	if err := ValidatePlainText(o.AccountId, MaxPeerIDRunes); err != nil {
		return fmt.Errorf("%w: accountId: %v", ErrBadOffer, err)
	}
	if err := ValidatePlainText(o.AccountName, MaxAccountNameRunes); err != nil {
		return fmt.Errorf("%w: accountName: %v", ErrBadOffer, err)
	}
	if o.NetworkId == "" {
		return fmt.Errorf("%w: empty networkId", ErrBadOffer)
	}
	if err := ValidatePlainText(o.NetworkId, MaxPeerIDRunes); err != nil {
		return fmt.Errorf("%w: networkId: %v", ErrBadOffer, err)
	}
	return nil
}

// Payload is the decoded form of an ANYPAIR1 pairing token.
type Payload struct {
	Raw           []byte
	RelayURL      string
	DisplayerID   [32]byte
	Secret        [16]byte
	Version       byte
	DisplayerRole Role
}

// ParseOptions configures ParsePayload validation.
type ParseOptions struct {
	AllowedRelays []string
	CallerRole    Role
	AllowInsecure bool
}

// EncodePayload validates p, normalizes its relay URL, builds its canonical
// binary representation, and returns the uppercase ANYPAIR1 token.
func EncodePayload(p Payload, allowInsecure bool) (encoded string, out Payload, err error) {
	if !p.DisplayerRole.valid() {
		return "", Payload{}, fmt.Errorf("%w: invalid displayer role %d", ErrBadPayload, p.DisplayerRole)
	}
	if _, err := key.NewEndpointID(p.DisplayerID); err != nil {
		return "", Payload{}, fmt.Errorf("%w: invalid displayer id: %v", ErrBadPayload, err)
	}
	normURL, err := NormalizeRelayURL(p.RelayURL, allowInsecure)
	if err != nil {
		return "", Payload{}, fmt.Errorf("%w: %v", ErrBadPayload, err)
	}

	raw := make([]byte, payloadHeaderLen+len(normURL))
	raw[0] = PayloadVersion
	raw[1] = byte(p.DisplayerRole)
	copy(raw[2:34], p.DisplayerID[:])
	copy(raw[34:50], p.Secret[:])
	raw[50] = byte(len(normURL))
	copy(raw[51:], normURL)

	out = Payload{
		Raw:           raw,
		RelayURL:      normURL,
		DisplayerID:   p.DisplayerID,
		Secret:        p.Secret,
		Version:       PayloadVersion,
		DisplayerRole: p.DisplayerRole,
	}
	encoded = PayloadPrefix + base32NoPad.EncodeToString(raw)
	return encoded, out, nil
}

// ParsePayload decodes and validates an ANYPAIR1 pairing token.
func ParsePayload(token string, opts ParseOptions) (Payload, error) {
	s := strings.TrimSpace(token)
	upper := strings.ToUpper(s)
	if !strings.HasPrefix(upper, PayloadPrefix) {
		return Payload{}, fmt.Errorf("%w: missing %s prefix", ErrBadPayload, PayloadPrefix)
	}
	body := upper[len(PayloadPrefix):]
	if body == "" || strings.ContainsRune(body, '=') {
		return Payload{}, fmt.Errorf("%w: invalid base32 body", ErrBadPayload)
	}

	raw, err := base32NoPad.DecodeString(body)
	if err != nil {
		return Payload{}, fmt.Errorf("%w: %v", ErrBadPayload, err)
	}
	if len(raw) < payloadHeaderLen {
		return Payload{}, fmt.Errorf("%w: truncated payload", ErrBadPayload)
	}
	if raw[0] != PayloadVersion {
		return Payload{}, fmt.Errorf("%w: unsupported version %d", ErrBadPayload, raw[0])
	}
	role := Role(raw[1])
	if !role.valid() {
		return Payload{}, fmt.Errorf("%w: invalid role %d", ErrBadPayload, role)
	}

	var displayerID [32]byte
	copy(displayerID[:], raw[2:34])
	if _, err := key.NewEndpointID(displayerID); err != nil {
		return Payload{}, fmt.Errorf("%w: invalid displayer id", ErrBadPayload)
	}

	var secret [16]byte
	copy(secret[:], raw[34:50])

	urlLen := int(raw[50])
	if urlLen == 0 || len(raw) != payloadHeaderLen+urlLen {
		return Payload{}, fmt.Errorf("%w: invalid relay length", ErrBadPayload)
	}
	rawURL := string(raw[payloadHeaderLen:])
	normURL, err := NormalizeRelayURL(rawURL, opts.AllowInsecure)
	if err != nil {
		return Payload{}, fmt.Errorf("%w: %v", ErrBadPayload, err)
	}
	if normURL != rawURL {
		return Payload{}, fmt.Errorf("%w: non-canonical relay url", ErrBadPayload)
	}

	if opts.CallerRole != 0 && role == opts.CallerRole {
		return Payload{}, ErrWrongRole
	}
	if opts.AllowedRelays != nil {
		allowed := normalizeRelayAllowlist(opts.AllowedRelays, opts.AllowInsecure)
		if !slices.Contains(allowed, normURL) {
			return Payload{}, fmt.Errorf("%w: relay not in allowlist", ErrBadPayload)
		}
	}

	return Payload{
		Raw:           slices.Clone(raw),
		RelayURL:      normURL,
		DisplayerID:   displayerID,
		Secret:        secret,
		Version:       raw[0],
		DisplayerRole: role,
	}, nil
}

// NormalizeRelayURL validates and canonicalizes a relay URL for payload encoding
// and allowlist matching. Scheme and host are lowercased, userinfo/query/fragment
// are rejected, https is required unless allowInsecure is true, and a single
// trailing slash is stripped so "https://host" and "https://host/" match.
func NormalizeRelayURL(raw string, allowInsecure bool) (string, error) {
	if raw == "" || strings.TrimSpace(raw) != raw {
		return "", errors.New("empty or padded relay url")
	}
	if err := ValidatePlainText(raw, MaxRelayURLLen); err != nil {
		return "", fmt.Errorf("relay url: %w", err)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("parse relay url: %w", err)
	}
	if u.Opaque != "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return "", errors.New("relay url must not contain userinfo, query, or fragment")
	}

	scheme := strings.ToLower(u.Scheme)
	switch scheme {
	case "https":
	case "http":
		if !allowInsecure {
			return "", errors.New("relay url must use https")
		}
	default:
		return "", fmt.Errorf("unsupported relay url scheme %q", u.Scheme)
	}

	if u.Hostname() == "" {
		return "", errors.New("relay url missing host")
	}
	if portStr := u.Port(); portStr != "" {
		port, err := strconv.ParseUint(portStr, 10, 16)
		if err != nil || port == 0 {
			return "", fmt.Errorf("invalid relay port %q", portStr)
		}
	}

	path := strings.TrimSuffix(u.Path, "/")
	norm := &url.URL{
		Scheme: scheme,
		Host:   strings.ToLower(u.Host),
		Path:   path,
	}
	out := norm.String()
	if len(out) == 0 || len(out) > MaxRelayURLLen {
		return "", fmt.Errorf("relay url length %d exceeds limit %d", len(out), MaxRelayURLLen)
	}
	if _, err := netaddr.ParseRelayURL(out); err != nil {
		return "", fmt.Errorf("relay url rejected by transport: %w", err)
	}
	return out, nil
}

// ValidatePlainText checks that s is valid UTF-8, has at most maxRunes runes,
// and contains no control characters, line separators, or Unicode bidirectional
// formatting/override characters.
func ValidatePlainText(s string, maxRunes int) error {
	if !utf8.ValidString(s) {
		return errors.New("invalid utf-8")
	}
	if utf8.RuneCountInString(s) > maxRunes {
		return fmt.Errorf("exceeds %d runes", maxRunes)
	}
	for _, r := range s {
		if unicode.IsControl(r) || r == '\u2028' || r == '\u2029' || isBidiControl(r) {
			return fmt.Errorf("disallowed character U+%04X", r)
		}
	}
	return nil
}

func isBidiControl(r rune) bool {
	switch {
	case r == '\u061c', r == '\u200e', r == '\u200f':
		return true
	case r >= '\u202a' && r <= '\u202e':
		return true
	case r >= '\u2066' && r <= '\u2069':
		return true
	default:
		return false
	}
}

func normalizeRelayAllowlist(urls []string, allowInsecure bool) []string {
	out := make([]string, 0, len(urls))
	for _, raw := range urls {
		if norm, err := NormalizeRelayURL(raw, allowInsecure); err == nil {
			out = append(out, norm)
		}
	}
	return out
}
