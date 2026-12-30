// Package pairing implements relay-only iroh device pairing using CPace PAKE
// over ristretto255 to transfer a 32-byte Ed25519 account seed between devices.
package pairing

import (
	"encoding/base32"
	"errors"
	"fmt"
	"net"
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

	payloadVersion   byte = 0x01
	payloadHeaderLen      = 1 + 1 + 32 + 16 + 1
)

var base32NoPad = base32.StdEncoding.WithPadding(base32.NoPadding)

// Exported sentinel errors describing pairing failure modes.
var (
	ErrBadPayload       = errors.New("pairing: invalid payload")
	ErrWrongRole        = errors.New("pairing: payload role matches caller")
	ErrBadCode          = errors.New("pairing: verification code must be 6 digits")
	ErrBadPeerInfo      = errors.New("pairing: invalid peer info")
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

// Validate checks every PeerInfo field against plain-text, visibility, and
// length limits.
func (p PeerInfo) Validate() error {
	if err := ValidatePlainText(p.Name, MaxNameRunes); err != nil {
		return fmt.Errorf("%w: name: %v", ErrBadPeerInfo, err)
	}
	if !hasVisibleGraphic(p.Name) {
		return fmt.Errorf("%w: name must contain visible text", ErrBadPeerInfo)
	}
	if err := ValidatePlainText(p.OS, MaxOSRunes); err != nil {
		return fmt.Errorf("%w: os: %v", ErrBadPeerInfo, err)
	}
	if err := ValidatePlainText(p.Version, MaxVersionRunes); err != nil {
		return fmt.Errorf("%w: version: %v", ErrBadPeerInfo, err)
	}
	return nil
}

// Offer describes the account presented by the holder before granting its seed.
type Offer struct {
	AccountId   string `json:"accountId"`
	AccountName string `json:"accountName,omitempty"`
	NetworkId   string `json:"networkId"`
}

// Validate checks Offer fields against plain-text, visibility, and length limits.
func (o Offer) Validate() error {
	if o.AccountId == "" {
		return fmt.Errorf("%w: empty accountId", ErrBadOffer)
	}
	if err := ValidatePlainText(o.AccountId, MaxPeerIDRunes); err != nil {
		return fmt.Errorf("%w: accountId: %v", ErrBadOffer, err)
	}
	if o.AccountName != "" {
		if err := ValidatePlainText(o.AccountName, MaxAccountNameRunes); err != nil {
			return fmt.Errorf("%w: accountName: %v", ErrBadOffer, err)
		}
		if !hasVisibleGraphic(o.AccountName) {
			return fmt.Errorf("%w: accountName must contain visible text", ErrBadOffer)
		}
	}
	if o.NetworkId == "" {
		return fmt.Errorf("%w: empty networkId", ErrBadOffer)
	}
	if err := ValidatePlainText(o.NetworkId, MaxPeerIDRunes); err != nil {
		return fmt.Errorf("%w: networkId: %v", ErrBadOffer, err)
	}
	return nil
}

type role uint8

const (
	roleJoiner role = 0x01
	roleHolder role = 0x02
)

func (r role) String() string {
	switch r {
	case roleJoiner:
		return "joiner"
	case roleHolder:
		return "holder"
	default:
		return "unknown"
	}
}

func (r role) valid() bool {
	return r == roleJoiner || r == roleHolder
}

type payload struct {
	raw           []byte
	relayURL      string
	displayerID   [32]byte
	secret        [16]byte
	version       byte
	displayerRole role
}

func (p *payload) zero() {
	if p == nil {
		return
	}
	clear(p.secret[:])
	clear(p.raw)
	p.raw = nil
}

type parseOptions struct {
	allowedRelays    []string
	callerRole       role
	enforceAllowlist bool
	allowInsecure    bool
}

// NormalizeRelayURL validates and canonicalizes a relay URL into a single
// normal form for payload encoding and allowlist matching. Scheme and host are
// lowercased, trailing FQDN dots and default/empty ports (:443 for https, :80
// for http) are stripped, userinfo/query/fragment are rejected, https is
// required unless allowInsecure is true, and trailing slashes are stripped.
func NormalizeRelayURL(raw string, allowInsecure bool) (normalized string, err error) {
	if raw == "" || strings.TrimSpace(raw) != raw {
		return "", errors.New("empty or padded relay url")
	}
	if err := ValidatePlainText(raw, MaxRelayURLLen); err != nil {
		return "", fmt.Errorf("relay url: %w", err)
	}
	for _, r := range raw {
		if unicode.Is(unicode.Cf, r) {
			return "", fmt.Errorf("relay url: disallowed format character U+%04X", r)
		}
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("parse relay url: %w", err)
	}
	if u.Opaque != "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return "", errors.New("relay url must not contain userinfo, query, or fragment")
	}

	scheme := strings.ToLower(u.Scheme)
	var defaultPort uint64
	switch scheme {
	case "https":
		defaultPort = 443
	case "http":
		if !allowInsecure {
			return "", errors.New("relay url must use https")
		}
		defaultPort = 80
	default:
		return "", fmt.Errorf("unsupported relay url scheme %q", u.Scheme)
	}

	hostName := strings.TrimRight(strings.ToLower(u.Hostname()), ".")
	if hostName == "" {
		return "", errors.New("relay url missing host")
	}
	if !isASCIIHost(hostName) {
		return "", errors.New("relay url host must be ascii")
	}

	host := hostName
	if strings.Contains(hostName, ":") {
		host = "[" + hostName + "]"
	}
	if portStr := u.Port(); portStr != "" {
		port, err := strconv.ParseUint(portStr, 10, 16)
		if err != nil || port == 0 {
			return "", fmt.Errorf("invalid relay port %q", portStr)
		}
		if port != defaultPort {
			host = net.JoinHostPort(hostName, strconv.FormatUint(port, 10))
		}
	}

	path := strings.TrimRight(u.Path, "/")
	norm := &url.URL{
		Scheme: scheme,
		Host:   host,
		Path:   path,
	}
	normalized = norm.String()
	if len(normalized) == 0 || len(normalized) > MaxRelayURLLen {
		return "", fmt.Errorf("relay url length %d exceeds limit %d", len(normalized), MaxRelayURLLen)
	}
	if _, err := netaddr.ParseRelayURL(normalized); err != nil {
		return "", fmt.Errorf("relay url rejected by transport: %w", err)
	}
	return normalized, nil
}

// ValidatePlainText checks that s is valid UTF-8, has at most maxRunes runes,
// and contains no control characters, line separators, bidi overrides/isolates,
// disallowed Unicode format characters, or invisible filler code points. Safe
// script/emoji joiners (ZWNJ/ZWJ), implicit directional marks (LRM/RLM), and
// emoji subdivision-flag tags are permitted.
func ValidatePlainText(s string, maxRunes int) error {
	if !utf8.ValidString(s) {
		return errors.New("invalid utf-8")
	}
	if utf8.RuneCountInString(s) > maxRunes {
		return fmt.Errorf("exceeds %d runes", maxRunes)
	}
	for _, r := range s {
		if isDisallowedPlainTextRune(r) {
			return fmt.Errorf("disallowed character U+%04X", r)
		}
	}
	return nil
}

func encodePayload(p payload, allowInsecure bool) (encoded string, out payload, err error) {
	if !p.displayerRole.valid() {
		return "", payload{}, fmt.Errorf("%w: invalid displayer role %d", ErrBadPayload, p.displayerRole)
	}
	if _, err := key.NewEndpointID(p.displayerID); err != nil {
		return "", payload{}, fmt.Errorf("%w: invalid displayer id: %v", ErrBadPayload, err)
	}
	normURL, err := NormalizeRelayURL(p.relayURL, allowInsecure)
	if err != nil {
		return "", payload{}, fmt.Errorf("%w: %v", ErrBadPayload, err)
	}

	raw := make([]byte, payloadHeaderLen+len(normURL))
	raw[0] = payloadVersion
	raw[1] = byte(p.displayerRole)
	copy(raw[2:34], p.displayerID[:])
	copy(raw[34:50], p.secret[:])
	raw[50] = byte(len(normURL))
	copy(raw[51:], normURL)

	out = payload{
		raw:           raw,
		relayURL:      normURL,
		displayerID:   p.displayerID,
		secret:        p.secret,
		version:       payloadVersion,
		displayerRole: p.displayerRole,
	}
	encoded = PayloadPrefix + base32NoPad.EncodeToString(raw)
	return encoded, out, nil
}

func parsePayload(token string, opts parseOptions) (out payload, err error) {
	s := strings.TrimSpace(token)
	upper, ok := toUpperASCII(s)
	if !ok {
		return payload{}, fmt.Errorf("%w: token must be printable ascii", ErrBadPayload)
	}
	if !strings.HasPrefix(upper, PayloadPrefix) {
		return payload{}, fmt.Errorf("%w: missing %s prefix", ErrBadPayload, PayloadPrefix)
	}
	body := upper[len(PayloadPrefix):]
	if body == "" || strings.ContainsRune(body, '=') {
		return payload{}, fmt.Errorf("%w: invalid base32 body", ErrBadPayload)
	}

	raw, err := base32NoPad.DecodeString(body)
	if err != nil {
		return payload{}, fmt.Errorf("%w: %v", ErrBadPayload, err)
	}
	var secret [16]byte
	defer func() {
		if err != nil {
			clear(raw)
			clear(secret[:])
		}
	}()
	if base32NoPad.EncodeToString(raw) != body {
		return payload{}, fmt.Errorf("%w: non-canonical base32 body", ErrBadPayload)
	}
	if len(raw) < payloadHeaderLen {
		return payload{}, fmt.Errorf("%w: truncated payload", ErrBadPayload)
	}
	if raw[0] != payloadVersion {
		return payload{}, fmt.Errorf("%w: unsupported version %d", ErrBadPayload, raw[0])
	}
	r := role(raw[1])
	if !r.valid() {
		return payload{}, fmt.Errorf("%w: invalid role %d", ErrBadPayload, r)
	}

	var displayerID [32]byte
	copy(displayerID[:], raw[2:34])
	if _, err = key.NewEndpointID(displayerID); err != nil {
		return payload{}, fmt.Errorf("%w: invalid displayer id", ErrBadPayload)
	}

	copy(secret[:], raw[34:50])

	urlLen := int(raw[50])
	if urlLen == 0 || len(raw) != payloadHeaderLen+urlLen {
		return payload{}, fmt.Errorf("%w: invalid relay length", ErrBadPayload)
	}
	rawURL := string(raw[payloadHeaderLen:])
	normURL, normErr := NormalizeRelayURL(rawURL, opts.allowInsecure)
	if normErr != nil {
		err = fmt.Errorf("%w: %v", ErrBadPayload, normErr)
		return payload{}, err
	}
	if normURL != rawURL {
		err = fmt.Errorf("%w: non-canonical relay url", ErrBadPayload)
		return payload{}, err
	}

	if opts.callerRole != 0 && r == opts.callerRole {
		err = ErrWrongRole
		return payload{}, err
	}
	if opts.enforceAllowlist {
		allowed := normalizeRelayAllowlist(opts.allowedRelays, opts.allowInsecure)
		if !slices.Contains(allowed, normURL) {
			err = fmt.Errorf("%w: relay not in allowlist", ErrBadPayload)
			return payload{}, err
		}
	}

	return payload{
		raw:           raw,
		relayURL:      normURL,
		displayerID:   displayerID,
		secret:        secret,
		version:       raw[0],
		displayerRole: r,
	}, nil
}

func isAllowedFormatRune(r rune) bool {
	switch {
	case r == '\u200c', r == '\u200d', r == '\u200e', r == '\u200f':
		return true
	case r >= '\U000e0030' && r <= '\U000e0039':
		return true
	case r >= '\U000e0061' && r <= '\U000e007a':
		return true
	case r == '\U000e007f':
		return true
	default:
		return false
	}
}

func isDisallowedPlainTextRune(r rune) bool {
	if unicode.IsControl(r) || r == '\u2028' || r == '\u2029' {
		return true
	}
	if unicode.Is(unicode.Cf, r) && !isAllowedFormatRune(r) {
		return true
	}
	switch r {
	case '\u115f', '\u1160', '\u3164', '\uffa0', '\u2800':
		return true
	}
	return false
}

func hasVisibleGraphic(s string) bool {
	for _, r := range s {
		if unicode.IsSpace(r) || isDisallowedPlainTextRune(r) || unicode.Is(unicode.Cf, r) {
			continue
		}
		if unicode.Is(unicode.Mn, r) || unicode.Is(unicode.Mc, r) || unicode.Is(unicode.Me, r) {
			continue
		}
		if unicode.IsGraphic(r) {
			return true
		}
	}
	return false
}

func sanitizePlainText(s string, maxRunes int) string {
	var b strings.Builder
	count := 0
	for _, r := range s {
		if count >= maxRunes {
			break
		}
		if r == utf8.RuneError || isDisallowedPlainTextRune(r) {
			continue
		}
		b.WriteRune(r)
		count++
	}
	out := strings.TrimSpace(b.String())
	if !hasVisibleGraphic(out) {
		return ""
	}
	return out
}

func toUpperASCII(s string) (string, bool) {
	if s == "" {
		return "", false
	}
	buf := make([]byte, len(s))
	for i := range len(s) {
		c := s[i]
		if c < 0x21 || c > 0x7e {
			return "", false
		}
		if c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		}
		buf[i] = c
	}
	return string(buf), true
}

func isASCIIHost(host string) bool {
	for i := range len(host) {
		c := host[i]
		if c < 0x21 || c > 0x7e || c == '%' || c == '\\' {
			return false
		}
	}
	return true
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
