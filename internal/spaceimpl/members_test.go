package spaceimpl

import (
	"testing"

	"github.com/anyproto/any-sync/commonspace/object/accountdata"
	"github.com/anyproto/any-sync/commonspace/object/acl/list"
	"github.com/anyproto/any-sync/consensus/consensusproto"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/space"
)

// An account that asked to join has one row, whoever reads the ACL. A
// direct add over the request makes it a member's row, and the symkey
// the request carried is still learned.
func TestCollectMembers_JoinRequest(t *testing.T) {
	f := newRotationFixture(t)
	joiner, err := accountdata.NewRandom()
	require.NoError(t, err)
	identity := joiner.SignKey.GetPublic()
	const symKey = "symkey"
	accept := func(rec *consensusproto.RawRecord, err error) string {
		t.Helper()
		require.NoError(t, err)
		accepted, err := f.log.accept(rec)
		require.NoError(t, err)
		return accepted.Id
	}
	// row returns the joiner's only row and symkey as a device of keys
	// reads them.
	row := func(keys *accountdata.AccountKeys) (space.Member, string) {
		t.Helper()
		members, symKeys := collectMembers(f.log.device(keys))
		var rows []space.Member
		for _, m := range members {
			if m.Identity == identity.Account() {
				rows = append(rows, m)
			}
		}
		require.Len(t, rows, 1)
		return rows[0], symKeys[identity.Account()]
	}

	invite, err := f.log.device(f.owner).RecordBuilder().BuildInvite()
	accept(invite.InviteRec, err)
	requestId := accept(f.log.device(joiner).RecordBuilder().BuildRequestJoin(list.RequestJoinPayload{
		InviteKey: invite.InviteKey, Metadata: []byte(symKey),
	}))
	joining := space.Member{Identity: identity.Account(), Status: space.MemberStatusJoining, RequestRecordId: requestId}
	got, learned := row(f.owner)
	assert.Equal(t, joining, got)
	assert.Equal(t, symKey, learned)
	got, learned = row(joiner)
	assert.Equal(t, joining, got)
	assert.Empty(t, learned, "the joiner holds no metadata key")

	accept(f.log.device(f.owner).RecordBuilder().BuildAccountsAdd(list.AccountsAddPayload{
		Additions: []list.AccountAdd{{Identity: identity, Permissions: list.AclPermissionsWriter}},
	}))
	got, learned = row(f.owner)
	assert.Equal(t, space.Member{Identity: identity.Account(), Permission: space.PermissionWriter, Status: space.MemberStatusActive}, got)
	assert.Equal(t, symKey, learned)

	const newer = "newer symkey"
	change, err := newReadKeyChange()
	require.NoError(t, err)
	accept(f.log.device(f.owner).RecordBuilder().BuildAccountRemove(list.AccountRemovePayload{
		Identities: []crypto.PubKey{identity}, Change: change,
	}))
	accept(f.log.device(joiner).RecordBuilder().BuildRequestJoin(list.RequestJoinPayload{
		InviteKey: invite.InviteKey, Metadata: []byte(symKey),
	}))
	accept(f.log.device(f.owner).RecordBuilder().BuildAccountsAdd(list.AccountsAddPayload{
		Additions: []list.AccountAdd{{Identity: identity, Permissions: list.AclPermissionsWriter, Metadata: []byte(newer)}},
	}))
	_, learned = row(f.owner)
	assert.Equal(t, newer, learned, "the add's symkey is the newer one")
}
