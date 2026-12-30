package anysyncsdk

import (
	"context"
	"testing"
	"time"

	"github.com/anyproto/any-store/v2/query"
	"github.com/anyproto/any-sync/consensus/consensusproto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/space"
)

// The members view holds one row per account, and the row of an account
// that waits for approval carries its request's record id.
func TestSDK_Members_OneRowPerAccount(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	net := installFakeNetwork(t)
	dataDir := t.TempDir()
	cfg := childTestConfig(t, dataDir)
	network := newTestNetworkKey(t, &cfg)
	net.coord.shareable = func(string) error { return nil }
	net.nodes.add = func(_ string, rec *consensusproto.RawRecord) (*consensusproto.RawRecordWithId, error) {
		return network.accept(rec), nil
	}
	sdk, err := Open(ctx, cfg, wmProvider(t, dataDir))
	require.NoError(t, err)
	defer func() { _ = sdk.Close() }()
	owner := space.Member{
		Identity:   sdk.app.AccountKeys().SignKey.GetPublic().Account(),
		Permission: space.PermissionOwner, Status: space.MemberStatusActive,
	}

	for name, admit := range map[string]func(sp space.Space, requestId, identity string) error{
		"accepted request": func(sp space.Space, requestId, _ string) error {
			return sp.ACL().AcceptRequest(ctx, requestId, space.PermissionWriter)
		},
		"direct add over the request": func(sp space.Space, _, identity string) error {
			return sp.ACL().AddAccounts(ctx, []space.MemberAdd{{Identity: identity, Permission: space.PermissionWriter}})
		},
	} {
		t.Run(name, func(t *testing.T) {
			sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: name})
			require.NoError(t, err)
			handle, err := sdk.app.GetSpace(ctx, sp.Id())
			require.NoError(t, err)
			expect := func(t *testing.T, joiner space.Member) {
				t.Helper()
				members, err := sp.Members().List(ctx)
				require.NoError(t, err)
				for i := range members {
					members[i].Name, members[i].Description, members[i].IconCID = "", "", ""
				}
				assert.ElementsMatch(t, []space.Member{owner, joiner}, members)
				got, err := sp.Members().Get(ctx, joiner.Identity)
				require.NoError(t, err)
				assert.Equal(t, joiner, got)
				byIdentity := query.Key{Path: []string{"id"}, Filter: query.NewComp(query.CompOpEq, joiner.Identity)}
				assert.EventuallyWithT(t, func(c *assert.CollectT) {
					rows, err := sp.Members().Query().Filter(byIdentity).All(ctx)
					require.NoError(c, err)
					require.Len(c, rows, 1)
					assert.Equal(c, joiner.RequestRecordId, string(rows[0].GetStringBytes("requestId")))
				}, 10*time.Second, 50*time.Millisecond)
			}

			requestId := network.postJoinRequest(t, ctx, sp, handle.Inner().Acl())
			requests, err := sp.Members().JoinRequests(ctx)
			require.NoError(t, err)
			require.Len(t, requests, 1)
			identity := requests[0].Identity
			expect(t, space.Member{Identity: identity, Status: space.MemberStatusJoining, RequestRecordId: requestId})

			require.NoError(t, admit(sp, requestId, identity))
			expect(t, space.Member{Identity: identity, Permission: space.PermissionWriter, Status: space.MemberStatusActive})
			requests, err = sp.Members().JoinRequests(ctx)
			require.NoError(t, err)
			assert.Empty(t, requests, "a member waits for no approval")
		})
	}
}
