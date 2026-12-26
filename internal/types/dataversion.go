package types

import (
	"cmp"
	"errors"
	"slices"
	"strings"
)

// DataVersion names the definitions a writer held when it emitted a
// Change: the gate parks the change until the receiver holds them too.
//
// Wire format: `typeId:shortId` pairs separated by `;`. An owner may
// appear in several pairs, one per definition the change depends on.
// Both halves are base58-derived (CIDs / shortIds) and carry neither
// `:` nor `;`. Empty means no schema gate.
//
// Examples:
//   "":                                  no schema gate
//   "<typeId>:<shortId>":                one definition
//   "<typeIdA>:<sA>;<typeIdA>:<sB>":     two definitions of one owner
//   "<typeIdA>:<sA>;<typeIdB>:<sB>":     two owners
//
// docs/types-properties.md § "Change-level DataVersion".

// DataVersionPair is one (typeId, shortId) entry inside a DataVersion.
type DataVersionPair struct {
	TypeId  string
	ShortId string
}

// ErrInvalidDataVersion is returned by ParseDataVersion when the
// input doesn't match `typeId:shortId[;...]`.
var ErrInvalidDataVersion = errors.New("types: invalid DataVersion")

// EncodeDataVersion joins the pairs into wire form, sorted and without
// duplicates: one set of pairs has one encoding, whatever order a
// writer collected it in. A pair with an empty half is skipped, since
// an owner with no shortId has nothing to gate on. Returns "" when no
// pair remains.
func EncodeDataVersion(pairs []DataVersionPair) string {
	if len(pairs) > 1 {
		pairs = slices.Clone(pairs)
		slices.SortFunc(pairs, func(a, b DataVersionPair) int {
			return cmp.Or(strings.Compare(a.TypeId, b.TypeId), strings.Compare(a.ShortId, b.ShortId))
		})
		pairs = slices.Compact(pairs)
	}
	size := 0
	for _, p := range pairs {
		size += len(p.TypeId) + len(p.ShortId) + 2
	}
	var b strings.Builder
	b.Grow(size)
	for _, p := range pairs {
		if p.TypeId == "" || p.ShortId == "" {
			continue
		}
		if b.Len() > 0 {
			b.WriteByte(';')
		}
		b.WriteString(p.TypeId)
		b.WriteByte(':')
		b.WriteString(p.ShortId)
	}
	return b.String()
}

// ParseDataVersion splits a wire-format DataVersion into its pairs.
// Empty input yields nil, no error — the gate treats that as "no
// schema constraints attached to this change". Returns
// ErrInvalidDataVersion on malformed input.
func ParseDataVersion(s string) ([]DataVersionPair, error) {
	if s == "" {
		return nil, nil
	}
	parts := strings.Split(s, ";")
	out := make([]DataVersionPair, 0, len(parts))
	for _, p := range parts {
		colon := strings.IndexByte(p, ':')
		if colon <= 0 || colon == len(p)-1 {
			return nil, ErrInvalidDataVersion
		}
		out = append(out, DataVersionPair{
			TypeId:  p[:colon],
			ShortId: p[colon+1:],
		})
	}
	return out, nil
}
