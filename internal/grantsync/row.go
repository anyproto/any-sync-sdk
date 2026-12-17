package grantsync

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strconv"

	"github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/auth/authproto"
)

// rowKey is the key of every device's row in the tech space's key-value store.
const rowKey = "grants/receipt"

// Row is what a device publishes of the receipt it holds: the digest of the
// rights the receipt gives and the coordinator time it was signed at.
type Row struct {
	Digest   string `json:"h"`
	IssuedAt uint64 `json:"t"`
}

// pendingFor reports whether a sibling's row asks the device holding mine to
// ask the coordinator again: the rights differ, and mine is not signed margin
// seconds after the sibling's. A receipt signed that much later has already
// seen whatever the sibling's receipt reflects.
func (r Row) pendingFor(mine Row, margin uint64) bool {
	return r.Digest != mine.Digest && (mine.IssuedAt < r.IssuedAt || mine.IssuedAt-r.IssuedAt < margin)
}

// rowOf returns the row of a raw receipt; ok is false for none or one that
// does not parse.
func rowOf(raw []byte) (row Row, ok bool) {
	if len(raw) == 0 {
		return Row{}, false
	}
	payload, err := auth.ParseReceipt(raw)
	if err != nil {
		return Row{}, false
	}
	return Row{Digest: digest(rightsOf(payload.GetGrants())), IssuedAt: payload.GetIssuedAt()}, true
}

// rightsOf returns the permissions per scope the grants give, encoded as the
// auth client encodes them: a permission by its number, so SDKs that know
// different permissions agree on the same receipt.
func rightsOf(grants []*authproto.Grant) (rights []string) {
	for _, g := range grants {
		var scopes []string
		switch scope := g.GetScope().(type) {
		case *authproto.Grant_AllSpaces:
			if !scope.AllSpaces {
				continue
			}
			scopes = []string{"*"}
		case *authproto.Grant_Spaces:
			scopes = scope.Spaces.GetSpaceIds()
		default:
			scopes = []string{"?"}
		}
		for _, perm := range g.GetPerms() {
			if perm == authproto.Permission_PermUnspecified {
				continue
			}
			for _, scope := range scopes {
				if scope != "" {
					rights = append(rights, strconv.Itoa(int(perm))+"/"+scope)
				}
			}
		}
	}
	return rights
}

// digest hashes a set of rights. Grant ends are left out: the coordinator caps
// every end at the receipt's own, so they change with every renewal.
func digest(rights []string) string {
	rights = slices.Compact(slices.Sorted(slices.Values(rights)))
	// a list of strings always encodes
	raw, _ := json.Marshal(rights)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:16])
}

func encodeRow(r Row) ([]byte, error) {
	return json.Marshal(r)
}

func decodeRow(raw []byte) (r Row, ok bool) {
	if json.Unmarshal(raw, &r) != nil || r.Digest == "" {
		return Row{}, false
	}
	return r, true
}
