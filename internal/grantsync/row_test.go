package grantsync

import (
	"math"
	"testing"

	"github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/auth/authproto"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	syncWrite = authproto.Permission_SyncWrite
	fileWrite = authproto.Permission_FileWrite
)

// issuer signs receipts for one account in one network.
type issuer struct {
	network crypto.PrivKey
	account crypto.PubKey
}

func newIssuer(t *testing.T) issuer {
	network, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	_, account, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	return issuer{network: network, account: account}
}

func (is issuer) receipt(t *testing.T, issuedAt uint64, grants ...*authproto.Grant) []byte {
	raw, err := auth.IssueReceipt(is.network, auth.ReceiptParams{
		Account:    is.account,
		Grants:     grants,
		IssuedAt:   issuedAt,
		ValidUntil: issuedAt + 86400,
	})
	require.NoError(t, err)
	return raw
}

func allSpaces(until uint64, perms ...authproto.Permission) *authproto.Grant {
	return &authproto.Grant{Perms: perms, ValidUntil: until, Scope: &authproto.Grant_AllSpaces{AllSpaces: true}}
}

func someSpaces(until uint64, spaceIds []string, perms ...authproto.Permission) *authproto.Grant {
	return &authproto.Grant{Perms: perms, ValidUntil: until, Scope: &authproto.Grant_Spaces{Spaces: &authproto.SpaceList{SpaceIds: spaceIds}}}
}

func TestRowOf_DigestCoversRightsOnly(t *testing.T) {
	is := newIssuer(t)
	a, ok := rowOf(is.receipt(t, 100, allSpaces(500, syncWrite, fileWrite), someSpaces(300, []string{"s1", "s2"}, syncWrite)))
	require.True(t, ok)
	// another order, other ends, signed later: a renewal of the same rights
	b, ok := rowOf(is.receipt(t, 200, someSpaces(900, []string{"s2", "s1"}, syncWrite), allSpaces(900, fileWrite, syncWrite)))
	require.True(t, ok)

	assert.Equal(t, a.Digest, b.Digest)
	assert.Equal(t, uint64(100), a.IssuedAt)
	assert.Equal(t, uint64(200), b.IssuedAt)
}

func TestRowOf_DigestFollowsRights(t *testing.T) {
	is := newIssuer(t)
	digestOf := func(grants ...*authproto.Grant) string {
		row, ok := rowOf(is.receipt(t, 100, grants...))
		require.True(t, ok)
		return row.Digest
	}
	digests := []string{
		digestOf(),
		digestOf(allSpaces(500, syncWrite)),
		digestOf(allSpaces(500, syncWrite, fileWrite)),
		digestOf(someSpaces(500, []string{"s1"}, syncWrite)),
		digestOf(someSpaces(500, []string{"s1", "s2"}, syncWrite)),
	}
	seen := map[string]bool{}
	for _, d := range digests {
		assert.False(t, seen[d], "digest %s repeats", d)
		seen[d] = true
	}
}

func TestRowOf_NotAReceipt(t *testing.T) {
	_, ok := rowOf(nil)
	assert.False(t, ok)
	_, ok = rowOf([]byte("not a receipt"))
	assert.False(t, ok)
}

func TestRow_PendingFor(t *testing.T) {
	const margin = 60
	granted, empty := digest([]string{"1/*"}), digest(nil)
	cases := []struct {
		name    string
		sibling Row
		mine    Row
		want    bool
	}{
		{"same rights", Row{granted, 100}, Row{granted, 50}, false},
		{"other rights, mine older", Row{granted, 100}, Row{empty, 50}, true},
		{"other rights, mine signed within the margin", Row{granted, 100}, Row{empty, 159}, true},
		{"other rights, mine signed a margin later", Row{granted, 100}, Row{empty, 160}, false},
		{"stale sibling row, mine much newer", Row{granted, 100}, Row{empty, 5000}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assert.Equal(t, c.want, c.sibling.pendingFor(c.mine, margin))
		})
	}
}

func TestDecodeRow(t *testing.T) {
	raw, err := encodeRow(Row{Digest: "abc", IssuedAt: 7})
	require.NoError(t, err)
	row, ok := decodeRow(raw)
	require.True(t, ok)
	assert.Equal(t, Row{Digest: "abc", IssuedAt: 7}, row)

	_, ok = decodeRow([]byte(`{"t":7}`))
	assert.False(t, ok)
	_, ok = decodeRow([]byte(`nope`))
	assert.False(t, ok)
}

func TestRightsOf(t *testing.T) {
	unknown := authproto.Permission(99)
	rights := rightsOf([]*authproto.Grant{
		allSpaces(500, syncWrite, unknown, authproto.Permission_PermUnspecified),
		{Perms: []authproto.Permission{fileWrite}, Scope: &authproto.Grant_AllSpaces{AllSpaces: false}},
		someSpaces(500, []string{"s1", ""}, fileWrite),
		{Perms: []authproto.Permission{syncWrite}},
	})
	// permissions by number, as the auth client keys them: SDKs that do not
	// know a permission agree with those that do
	assert.ElementsMatch(t, []string{"1/*", "99/*", "2/s1", "1/?"}, rights)
}

func TestRow_PendingForNearTheEndOfTime(t *testing.T) {
	const margin = 60
	granted, empty := digest([]string{"1/*"}), digest(nil)
	end := uint64(math.MaxUint64)
	assert.True(t, Row{granted, end - 10}.pendingFor(Row{empty, end - 5}, margin))
	assert.False(t, Row{granted, 10}.pendingFor(Row{empty, end}, margin))
	assert.True(t, Row{granted, end}.pendingFor(Row{empty, 10}, margin))
}
