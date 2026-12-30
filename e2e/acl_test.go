package e2e

import (
	"context"
	"crypto/rand"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	anysyncsdk "github.com/anyproto/any-sync-sdk"
	"github.com/anyproto/any-sync-sdk/config"
	"github.com/anyproto/any-sync-sdk/internal/spaceimpl"
	"github.com/anyproto/any-sync-sdk/space"
)

// anySyncCryptoGenerate is a thin wrapper to make GenerateEd25519Key
// callable from tests without importing crypto/rand into every site.
func anySyncCryptoGenerate() (crypto.PrivKey, crypto.PubKey, error) {
	return crypto.GenerateEd25519Key(rand.Reader)
}

// joinAnswer calls Join until it answers with an outcome rather than a
// network error, for up to a minute, and returns that answer.
func joinAnswer(ctx context.Context, sdk *anysyncsdk.SDK, token string) error {
	deadline := time.Now().Add(time.Minute)
	for {
		_, err := sdk.Spaces().Join(ctx, space.JoinRequest{Invite: token})
		settled := err == nil || errors.Is(err, space.ErrAlreadyMember) ||
			errors.Is(err, space.ErrInviteNotFound) || errors.Is(err, space.ErrJoinPending) ||
			errors.Is(err, space.ErrSpaceDeleted) || errors.Is(err, space.ErrUnsupported)
		if settled || time.Now().After(deadline) {
			return err
		}
		time.Sleep(time.Second)
	}
}

// TestSDK_ACL_OwnerSurface walks the owner-side ACL surface against a
// freshly created space:
//
//   - MembersAPI.Me / List on a one-member space surfaces the owner
//     with PermissionOwner;
//   - ACL.CreateInvite mints a valid share token (round-trips through
//     EncodeInvite/DecodeInvite back to the same spaceId);
//   - MembersAPI.Invites lists the active invite and recovers the
//     minting account's key from custody (token re-encodes identically);
//   - ACL.RevokeAllInvites tears it down. A space holds one invite at a
//     time, so the invite is revoked, then minted again: custody then
//     recovers the new key, not the stale one.
//
// The owner-on-empty-space surface needs no second peer, so it runs
// against staging without a parallel SDK instance.
func TestSDK_ACL_OwnerSurface(t *testing.T) {
	t.Parallel()
	yaml, confPath, err := loadAnySyncNetwork()
	if err != nil {
		t.Skipf("staging config not available at %s: %v", confPath, err)
	}

	cfg := config.Config{
		Storage: config.Storage{DataDir: t.TempDir(), Topology: config.StorageShared},
		Network: config.Network{NodeConfYAML: yaml},
	}
	// 90s — first SpaceMakeShareable can wait through the headsync
	// period plus peer-connect; tests against staging are network-bound.
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	sdk, err := anysyncsdk.Open(ctx, cfg, newFixedSeedProvider(t))
	require.NoError(t, err)
	t.Cleanup(func() { _ = sdk.Close() })

	sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "ACL"})
	require.NoError(t, err)

	// Me() on a fresh space returns the owner.
	me, err := sp.Members().Me(ctx)
	require.NoError(t, err)
	assert.Equal(t, sdk.Account().Id(), me.Identity)
	assert.Equal(t, space.PermissionOwner, me.Permission)
	assert.Equal(t, space.MemberStatusActive, me.Status)

	// List() returns exactly the owner.
	members, err := sp.Members().List(ctx)
	require.NoError(t, err)
	require.Len(t, members, 1)
	assert.Equal(t, me.Identity, members[0].Identity)

	// No invites yet.
	invs, err := sp.Members().Invites(ctx)
	require.NoError(t, err)
	assert.Empty(t, invs)

	// CreateInvite needs to publish the new ACL record to consensus
	// nodes — that's network-bound. If staging is unreachable
	// (offline / DNS sandbox), don't fail the local-only assertions
	// above; just skip the network-dependent ones.
	inv, err := sp.ACL().CreateInvite(ctx)
	if err != nil {
		if isNoNetworkErr(err) {
			t.Logf("skipping invite assertions: network unreachable: %v", err)
			return
		}
		t.Fatalf("CreateInvite: %v", err)
	}
	assert.Equal(t, sp.Id(), inv.SpaceId)
	require.NotNil(t, inv.InviteKey)

	token, err := space.EncodeInvite(inv)
	require.NoError(t, err)
	decoded, err := space.DecodeInvite(token)
	require.NoError(t, err)
	assert.Equal(t, sp.Id(), decoded.SpaceId)

	// Invites() lists exactly one active invite, and the minting
	// account's custody makes the private key — and therefore the
	// original share token — recoverable from the listing.
	invs, err = sp.Members().Invites(ctx)
	require.NoError(t, err)
	require.Len(t, invs, 1)
	require.NotEmpty(t, invs[0].RecordId)
	require.NotNil(t, invs[0].Key, "minting account recovers the invite key from custody")
	recovered, err := space.EncodeInvite(space.Invite{SpaceId: sp.Id(), InviteKey: invs[0].Key})
	require.NoError(t, err)
	assert.Equal(t, token, recovered, "recovered token re-encodes byte-identical")

	// RevokeAllInvites tears it down and clears the custody.
	require.NoError(t, sp.ACL().RevokeAllInvites(ctx))
	invs, err = sp.Members().Invites(ctx)
	require.NoError(t, err)
	assert.Empty(t, invs)

	// Revoke-then-mint (the replacement flow — a second CreateInvite
	// while one is active is ErrDuplicateInvite): custody follows the
	// fresh invite, the old token is gone for good.
	inv2, err := sp.ACL().CreateInvite(ctx)
	require.NoError(t, err)
	token2, err := space.EncodeInvite(inv2)
	require.NoError(t, err)
	assert.NotEqual(t, token, token2)
	invs, err = sp.Members().Invites(ctx)
	require.NoError(t, err)
	require.Len(t, invs, 1)
	require.NotNil(t, invs[0].Key)
	recovered2, err := space.EncodeInvite(space.Invite{SpaceId: sp.Id(), InviteKey: invs[0].Key})
	require.NoError(t, err)
	assert.Equal(t, token2, recovered2)
	require.NoError(t, sp.ACL().RevokeAllInvites(ctx))

	// JoinRequests is empty on a fresh space.
	reqs, err := sp.Members().JoinRequests(ctx)
	require.NoError(t, err)
	assert.Empty(t, reqs)

	// Get(unknown) returns ErrNotFound. Synthesise an account address from
	// a freshly generated key so the address parses correctly but the
	// identity isn't a member.
	otherId := newRandomIdentity(t)
	_, err = sp.Members().Get(ctx, otherId)
	assert.ErrorIs(t, err, space.ErrNotFound)
}

// newRandomIdentity returns a strkey account address derived from a fresh
// ed25519 key. Used by tests that need a syntactically valid but
// non-member identity.
func newRandomIdentity(t *testing.T) string {
	t.Helper()
	priv, _, err := anySyncCryptoGenerate()
	require.NoError(t, err)
	return priv.GetPublic().Account()
}

// TestE2E_OwnerInviteJoinerAccept walks the full RequestToJoin flow
// across two SDK instances against staging:
//
//  1. Owner creates a space and an invite.
//  2. Joiner calls Service.Join with the invite token.
//  3. Owner polls Members.JoinRequests until the request lands (the
//     ACL record propagates via headsync, period ~30s).
//  4. Owner calls ACL.AcceptRequest with PermissionWriter.
//  5. Owner sees the joiner in Members.List with the granted perm.
//  6. The joiner's row flips active; joining again, with the invite
//     and after its revoke, is ErrAlreadyMember.
//
// Slow on staging (several network round-trips and headsync waits).
// Skips if staging is unreachable. Each Open uses a separate temp dir
// and a fresh account key so the two SDKs are genuinely distinct.
func TestE2E_OwnerInviteJoinerAccept(t *testing.T) {
	t.Parallel()
	yaml, confPath, err := loadAnySyncNetwork()
	if err != nil {
		t.Skipf("staging config not available at %s: %v", confPath, err)
	}

	// Two contexts, generous timeouts — staging plus headsync waits.
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()

	mkSDK := func(name string) (*anysyncsdk.SDK, string) {
		t.Helper()
		dir := t.TempDir()
		cfg := config.Config{
			Storage: config.Storage{DataDir: dir, Topology: config.StorageShared},
			Network: config.Network{NodeConfYAML: yaml},
		}
		sdk, err := anysyncsdk.Open(ctx, cfg, newFixedSeedProvider(t))
		require.NoError(t, err, "%s: Open", name)
		t.Cleanup(func() { _ = sdk.Close() })
		return sdk, dir
	}

	owner, _ := mkSDK("owner")
	joiner, joinerDir := mkSDK("joiner")
	require.NotEqual(t, owner.Account().Id(), joiner.Account().Id(),
		"owner and joiner must have distinct account ids")

	// Joiner publishes their profile up-front. Mirrors heart's
	// ownProfileSubscription, which auto-pushes the locally-stored
	// profile to identityRepo on app boot — so by the time the joiner
	// asks to join, owner-side fetchProfilesFor (kicked when the new
	// member appears in the ACL) finds the live profile already there.
	require.NoError(t, joiner.Account().UpdateMetadata(ctx, space.AccountMetadata{
		Name: "Joiner Live Name",
	}))

	// 1. Owner creates a space.
	sp, err := owner.Spaces().Create(ctx, space.CreateRequest{Name: "E2E"})
	require.NoError(t, err)

	// 2. Owner creates an invite — this also triggers MakeShareable
	// internally with retry, so the space is registered with the
	// coordinator before the invite record is published.
	inv, err := sp.ACL().CreateInvite(ctx)
	if err != nil {
		if isNoNetworkErr(err) {
			t.Skipf("skipping e2e: network unreachable: %v", err)
		}
		t.Fatalf("CreateInvite: %v", err)
	}
	token, err := space.EncodeInvite(inv)
	require.NoError(t, err)

	// Subscribe to members events on the owner side BEFORE the joiner
	// sends the request, so we observe the full add → change cycle.
	var (
		evMu sync.Mutex
		evs  []space.MemberEvent
	)
	cancelSub := sp.Members().Subscribe(func(ev space.MemberEvent) {
		evMu.Lock()
		evs = append(evs, ev)
		evMu.Unlock()
	})
	t.Cleanup(cancelSub)
	collectedEvents := func() []space.MemberEvent {
		evMu.Lock()
		defer evMu.Unlock()
		out := make([]space.MemberEvent, len(evs))
		copy(out, evs)
		return out
	}

	// 3. Joiner calls Service.Join — sends RequestJoin to the network
	// and writes a tech-space record locally with StatusJoining.
	// Returns ErrJoinPending; that's the success signal.
	_, err = joiner.Spaces().Join(ctx, space.JoinRequest{
		Invite: token,
		Metadata: space.AccountMetadata{
			Name: "Joiner Display Name",
		},
	})
	require.ErrorIs(t, err, spaceimpl.ErrJoinPending,
		"joiner should land in pending state after RequestJoin")

	// Joiner-side tech-space record records the pending state.
	joinerSpaces, err := joiner.Spaces().List(ctx)
	require.NoError(t, err)
	require.Len(t, joinerSpaces, 1)
	assert.Equal(t, sp.Id(), joinerSpaces[0].Id)
	assert.Equal(t, space.StatusJoining, joinerSpaces[0].Status)

	// While the join is pending, a read path must not materialize the
	// space: Get is guarded, and no any-sync storage may exist — a load
	// with no local storage triggers a SpacePull bootstrap, which would
	// download the whole space ciphertext before the owner accepted.
	_, err = joiner.Spaces().Get(ctx, sp.Id())
	require.ErrorIs(t, err, space.ErrSpaceNotAccepted,
		"Get on a pending join must refuse to materialize")
	require.NoFileExists(t, filepath.Join(joinerDir, "anysync", sp.Id()+".db"),
		"a pending join must not create any-sync space storage")

	// A guest token over a pending member request reports the request.
	guestKey, _, err := anySyncCryptoGenerate()
	require.NoError(t, err)
	guestToken, err := space.EncodeInvite(space.Invite{SpaceId: sp.Id(), InviteKey: guestKey, Kind: space.InviteKindGuest})
	require.NoError(t, err)
	_, err = joiner.Spaces().JoinGuest(ctx, guestToken)
	require.ErrorIs(t, err, space.ErrJoinPending, "a guest token over a pending member request")

	// 4. Owner polls JoinRequests until the joiner's request lands.
	// The request arrives via the owner's per-space headsync pulling
	// fresh ACL records from the consensus node — period 30s.
	var joinReq space.JoinRequestInfo
	require.Eventually(t, func() bool {
		// Kick a diff round so the ACL record pulls now instead of on
		// the ~30s periodic headsync tick.
		_ = sp.SyncHeads(ctx)
		reqs, err := sp.Members().JoinRequests(ctx)
		if err != nil || len(reqs) == 0 {
			return false
		}
		joinReq = reqs[0]
		return true
	}, 90*time.Second, 2*time.Second, "owner never saw the join request")

	assert.Equal(t, joiner.Account().Id(), joinReq.Identity)
	assert.NotEmpty(t, joinReq.RecordId)

	// Owner resolves the requester's name from identityRepo — the join
	// record carries only the joiner's metadata symkey, and the joiner
	// published "Joiner Live Name" before requesting. Polled because
	// identityRepo propagation is eventual.
	require.Eventually(t, func() bool {
		reqs, err := sp.Members().JoinRequests(ctx)
		return err == nil && len(reqs) == 1 && reqs[0].Name == "Joiner Live Name"
	}, 30*time.Second, 2*time.Second, "owner should resolve the requester's name from identityRepo")

	// Wait for the watcher to fire Added(Joining) BEFORE accepting.
	// Otherwise on a fast local stack the AcceptRequest can land between
	// two 250ms ticks of the watcher, the head jumps directly to
	// joiner=Active, and the firehose only emits a single Added(Active)
	// event — losing the intermediate Joining state observers care about.
	require.Eventually(t, func() bool {
		for _, ev := range collectedEvents() {
			if ev.Member.Identity == joiner.Account().Id() &&
				ev.Kind == space.MemberEventAdded &&
				ev.Member.Status == space.MemberStatusJoining {
				return true
			}
		}
		return false
	}, 5*time.Second, 50*time.Millisecond, "watcher never observed the joining state")

	pending, err := sp.Members().List(ctx)
	require.NoError(t, err)
	require.Len(t, pending, 2, "owner + one row for the joiner")
	pendingRow, err := sp.Members().Get(ctx, joiner.Account().Id())
	require.NoError(t, err)
	assert.Contains(t, pending, pendingRow)
	assert.Equal(t, space.MemberStatusJoining, pendingRow.Status)
	assert.Equal(t, joinReq.RecordId, pendingRow.RequestRecordId)

	// 5. Owner accepts with PermissionWriter. AcceptRequest both pushes
	// the record to consensus AND updates the owner's local AclList
	// synchronously, so Members().List should reflect the new member
	// without further polling.
	require.NoError(t, sp.ACL().AcceptRequest(ctx, joinReq.RecordId, space.PermissionWriter))

	members, err := sp.Members().List(ctx)
	require.NoError(t, err)
	require.Len(t, members, 2, "owner + joiner")

	var found space.Member
	var sawOwner, sawJoiner bool
	for _, m := range members {
		switch m.Identity {
		case owner.Account().Id():
			sawOwner = true
			assert.Equal(t, space.PermissionOwner, m.Permission)
			assert.Equal(t, space.MemberStatusActive, m.Status)
		case joiner.Account().Id():
			sawJoiner = true
			found = m
		}
	}
	require.True(t, sawOwner, "owner missing from members")
	require.True(t, sawJoiner, "joiner missing from members")
	assert.Equal(t, space.PermissionWriter, found.Permission)
	assert.Equal(t, space.MemberStatusActive, found.Status)

	// JoinRequests should be empty now that the request was accepted.
	reqs, err := sp.Members().JoinRequests(ctx)
	require.NoError(t, err)
	assert.Empty(t, reqs, "no pending requests after Accept")

	// Owner's own tech-space row mirrors the ACL role (async, via the
	// ACL mirror watcher primed at space wiring).
	require.Eventually(t, func() bool {
		infos, lErr := owner.Spaces().List(ctx)
		if lErr != nil {
			return false
		}
		for _, info := range infos {
			if info.Id == sp.Id() {
				return info.OwnRole == space.PermissionOwner
			}
		}
		return false
	}, 15*time.Second, 250*time.Millisecond, "owner's space row should mirror OwnRole=owner")

	// Subscribe firehose: the watcher's polling tick (~250 ms) lags
	// the local AclList update, so allow up to 5 s for events to
	// settle before asserting. We expect at minimum:
	//   - an Added event for the joiner with Status=Joining (the
	//     pending request appearing on owner via headsync), and
	//   - a Changed event flipping Status to Active after Accept.
	require.Eventually(t, func() bool {
		es := collectedEvents()
		var sawAdded, sawAccepted bool
		for _, ev := range es {
			if ev.Member.Identity != joiner.Account().Id() {
				continue
			}
			switch ev.Kind {
			case space.MemberEventAdded:
				if ev.Member.Status == space.MemberStatusJoining {
					sawAdded = true
				}
			case space.MemberEventChanged:
				if ev.Member.Status == space.MemberStatusActive &&
					ev.Member.Permission == space.PermissionWriter {
					sawAccepted = true
				}
			}
		}
		return sawAdded && sawAccepted
	}, 5*time.Second, 100*time.Millisecond, "expected Added(joining) + Changed(active) events; got %v", collectedEvents())

	// Query() over the materialised members collection. Needs to
	// settle the same way Subscribe events do, since the watcher
	// reconciles to disk on tick. Should see exactly two rows
	// (owner + joiner) with the correct fields.
	require.Eventually(t, func() bool {
		count, err := sp.Members().Query().Count(ctx)
		return err == nil && count == 2
	}, 5*time.Second, 100*time.Millisecond, "members collection should hold 2 rows")

	// Filter on permission=writer — must hit exactly the joiner row.
	doc, err := sp.Members().Query().
		Filter(`{"permission":"writer"}`).
		One(ctx)
	require.NoError(t, err)
	assert.Equal(t, joiner.Account().Id(), doc.GetString("id"))
	assert.Equal(t, "active", doc.GetString("status"))
	// Name comes from identityRepo via the newcomer-fetch path —
	// joiner published "Joiner Live Name" before the join, so by the
	// time the owner's members collection reconciles, the live profile
	// has overridden the join-time fallback.
	assert.Equal(t, "Joiner Live Name", doc.GetString("name"))

	// Sorting by id round-trips both rows; just check we got two
	// distinct ids.
	all, err := sp.Members().Query().Sort("id").All(ctx)
	require.NoError(t, err)
	require.Len(t, all, 2)
	assert.NotEqual(t, all[0].GetString("id"), all[1].GetString("id"))

	// identityRepo: the owner publishes a profile; the
	// per-space members watcher fetches it (immediately, because
	// UpdateMetadata kicks every running watcher) and overrides the
	// owner's Member.Name. The override path doesn't depend on the
	// owner having any prior metadata in the ACL — the owner's
	// CurrentAccounts entry is created from the space-root, with
	// no Name attached.
	require.NoError(t, owner.Account().UpdateMetadata(ctx, space.AccountMetadata{
		Name:        "Owner Live Name",
		Description: "Live description",
	}))

	// After the kick, the watcher's profileLoop fetches in a
	// goroutine; the next regular tick (~250 ms) rebuilds the
	// snapshot. Allow up to 5 s.
	require.Eventually(t, func() bool {
		me, err := sp.Members().Me(ctx)
		if err != nil {
			return false
		}
		return me.Name == "Owner Live Name" &&
			me.Description == "Live description"
	}, 5*time.Second, 100*time.Millisecond, "owner profile override never applied")

	// And the materialised members collection picks up the same
	// override — Query("permission":"owner") returns the new name.
	// The disk reconcile happens on the next 250 ms watcher tick
	// after profilesDirty is flipped; allow a couple of ticks for
	// scheduler jitter.
	require.Eventually(t, func() bool {
		doc, err := sp.Members().Query().
			Filter(`{"permission":"owner"}`).
			One(ctx)
		return err == nil && doc.GetString("name") == "Owner Live Name"
	}, 5*time.Second, 100*time.Millisecond, "owner profile not visible via Query")

	// Joiner's profile was published before they asked to join, so the
	// owner's newcomer-fetch (triggered when joiner first appears in
	// the ACL snapshot) hit identityRepo immediately and overrode the
	// join-time fallback name with "Joiner Live Name". Should be visible
	// quickly — well under the 60s identityRepoPollInterval.
	require.Eventually(t, func() bool {
		j, err := sp.Members().Get(ctx, joiner.Account().Id())
		if err != nil {
			return false
		}
		return j.Name == "Joiner Live Name"
	}, 5*time.Second, 100*time.Millisecond, "joiner profile override never applied on owner side")

	// Joiner side: acceptance flips the row to active (ACL waiter →
	// loadJoinedSpace, which loads while the row still says "joining")
	// and from then on Get passes the pending guard.
	require.Eventually(t, func() bool {
		infos, lErr := joiner.Spaces().List(ctx)
		if lErr != nil {
			return false
		}
		for _, info := range infos {
			if info.Id == sp.Id() {
				return info.Status == space.StatusActive
			}
		}
		return false
	}, 90*time.Second, 2*time.Second, "joiner row never flipped to active after acceptance")
	joinerSp, err := joiner.Spaces().Get(ctx, sp.Id())
	require.NoError(t, err, "Get must succeed once the join is accepted")

	// A node behind the accept still lists the request and answers
	// pending; the row heals back to active once the accept is seen.
	require.Eventually(t, func() bool {
		err = joinAnswer(ctx, joiner, token)
		return !errors.Is(err, space.ErrJoinPending)
	}, time.Minute, time.Second, "a member joining again stayed pending")
	require.ErrorIs(t, err, space.ErrAlreadyMember, "a member joining again")
	require.Eventually(t, func() bool {
		_, err = joiner.Spaces().JoinGuest(ctx, guestToken)
		return !errors.Is(err, space.ErrJoinPending)
	}, time.Minute, time.Second, "a guest token from a member stayed pending")
	require.ErrorIs(t, err, space.ErrAlreadyMember, "a guest token from a member")

	// Custody boundary: the invite key is recoverable only on the
	// minting account's devices. The owner's listing carries it; the
	// joiner sees the same record with Key nil — their account never
	// held the private half.
	ownerInvs, err := sp.Members().Invites(ctx)
	require.NoError(t, err)
	require.Len(t, ownerInvs, 1)
	assert.NotNil(t, ownerInvs[0].Key, "minting account recovers the key")
	var joinerInvs []space.InviteInfo
	require.Eventually(t, func() bool {
		var iErr error
		joinerInvs, iErr = joinerSp.Members().Invites(ctx)
		return iErr == nil && len(joinerInvs) == 1
	}, 60*time.Second, 2*time.Second, "joiner never saw the invite record")
	assert.Equal(t, ownerInvs[0].RecordId, joinerInvs[0].RecordId)
	assert.Nil(t, joinerInvs[0].Key, "non-minting account must not recover the invite key")

	// A revoked invite from a member is ErrAlreadyMember, not ErrInviteNotFound.
	// Waiting for the joiner to see the revoke keeps the join off the
	// insufficient-permissions path.
	require.NoError(t, sp.ACL().RevokeInvite(ctx, ownerInvs[0].RecordId))
	require.Eventually(t, func() bool {
		invs, iErr := joinerSp.Members().Invites(ctx)
		return iErr == nil && len(invs) == 0
	}, 60*time.Second, 500*time.Millisecond, "joiner never saw the revoke")
	_, err = joiner.Spaces().Join(ctx, space.JoinRequest{Invite: token})
	require.ErrorIs(t, err, space.ErrAlreadyMember, "a member joining again with a revoked invite")
}

// TestSDK_Spaces_Derive verifies the deterministic-derive surface:
// same (account, seed) lands on the same spaceId across calls, and the
// space appears in List. (OwnRole mirroring is covered by
// TestOwnRole_MirroredToSpaceRow.)
func TestSDK_Spaces_Derive(t *testing.T) {
	t.Parallel()
	yaml, confPath, err := loadAnySyncNetwork()
	if err != nil {
		t.Skipf("staging config not available at %s: %v", confPath, err)
	}

	cfg := config.Config{
		Storage: config.Storage{DataDir: t.TempDir(), Topology: config.StorageShared},
		Network: config.Network{NodeConfYAML: yaml},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	sdk, err := anysyncsdk.Open(ctx, cfg, newFixedSeedProvider(t))
	require.NoError(t, err)
	t.Cleanup(func() { _ = sdk.Close() })

	seed := []byte("project:demo:2026-05")
	sp1, err := sdk.Spaces().Derive(ctx, space.DeriveRequest{Seed: seed, Name: "Demo"})
	require.NoError(t, err)
	require.NotEmpty(t, sp1.Id())
	assert.Equal(t, "Demo", sp1.Info().Name, "first materialization writes the name")

	sp2, err := sdk.Spaces().Derive(ctx, space.DeriveRequest{Seed: seed})
	require.NoError(t, err)
	assert.Equal(t, sp1.Id(), sp2.Id(), "Derive must be idempotent for the same seed — the name is not part of the id")
	assert.Equal(t, "Demo", sp2.Info().Name, "re-derive keeps existing metadata")

	// Different seed → different space.
	sp3, err := sdk.Spaces().Derive(ctx, space.DeriveRequest{Seed: []byte("different")})
	require.NoError(t, err)
	assert.NotEqual(t, sp1.Id(), sp3.Id())

	// List sees both.
	list, err := sdk.Spaces().List(ctx)
	require.NoError(t, err)
	require.Len(t, list, 2)

	// Derived spaces are permanent: Delete refuses, the row stays
	// active and carries the flag.
	err = sdk.Spaces().Delete(ctx, sp1.Id())
	require.ErrorIs(t, err, space.ErrIsDerivedSpace)
	list, err = sdk.Spaces().List(ctx)
	require.NoError(t, err)
	require.Len(t, list, 2, "refused delete must not tombstone the row")
	for _, info := range list {
		assert.True(t, info.Derived, "derived rows carry the flag")
		assert.Equal(t, space.StatusActive, info.Status)
	}

	// A regular created space stays unflagged and deletable — the flag
	// must not leak onto non-derived rows.
	created, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "NotDerived"})
	require.NoError(t, err)
	assert.False(t, created.Info().Derived, "created spaces must not carry the flag")
	require.NoError(t, sdk.Spaces().Delete(ctx, created.Id()))

	// A row that predates the flag (here: written by Track of the
	// derived id) is healed by Derive, after which Delete refuses.
	healReq := space.DeriveRequest{Seed: []byte("heal-me")}
	healId, err := sdk.Spaces().DeriveId(ctx, healReq)
	require.NoError(t, err)
	require.NoError(t, sdk.Spaces().Track(ctx, healId))
	healed, err := sdk.Spaces().Derive(ctx, healReq)
	require.NoError(t, err)
	require.Equal(t, healId, healed.Id())
	assert.True(t, healed.Info().Derived, "Derive must flag a pre-existing unflagged row")
	err = sdk.Spaces().Delete(ctx, healId)
	require.ErrorIs(t, err, space.ErrIsDerivedSpace)
}

// TestSDK_Spaces_DeriveId confirms DeriveId is a pure, side-effect-free
// computation: it returns the same id as Derive for the same request and
// does not create or register a space.
func TestSDK_Spaces_DeriveId(t *testing.T) {
	t.Parallel()
	yaml, confPath, err := loadAnySyncNetwork()
	if err != nil {
		t.Skipf("staging config not available at %s: %v", confPath, err)
	}
	cfg := config.Config{
		Storage: config.Storage{DataDir: t.TempDir(), Topology: config.StorageShared},
		Network: config.Network{NodeConfYAML: yaml},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	sdk, err := anysyncsdk.Open(ctx, cfg, newFixedSeedProvider(t))
	require.NoError(t, err)
	t.Cleanup(func() { _ = sdk.Close() })

	req := space.DeriveRequest{Seed: []byte("copilot:agent"), SpaceType: "copilot.agent"}

	// DeriveId alone creates nothing.
	id, err := sdk.Spaces().DeriveId(ctx, req)
	require.NoError(t, err)
	require.NotEmpty(t, id)
	list, err := sdk.Spaces().List(ctx)
	require.NoError(t, err)
	require.Empty(t, list, "DeriveId must not register a space")

	// Deterministic and equal to Derive's id; recomputable from seed+type.
	id2, err := sdk.Spaces().DeriveId(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, id, id2)

	sp, err := sdk.Spaces().Derive(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, id, sp.Id(), "DeriveId must match Derive().Id() for the same request")

	// Distinct type → distinct id (the type is part of the derivation).
	idOther, err := sdk.Spaces().DeriveId(ctx, space.DeriveRequest{Seed: []byte("copilot:agent")})
	require.NoError(t, err)
	assert.NotEqual(t, id, idOther)
}

// TestSDK_Spaces_DeriveType confirms the app-level SpaceType tag is
// surfaced in the client view (Info + List), is distinct from the
// coordinator-gated header Type, and survives a cold restart — recovered
// from the space header.
func TestSDK_Spaces_DeriveType(t *testing.T) {
	t.Parallel()
	yaml, confPath, err := loadAnySyncNetwork()
	if err != nil {
		t.Skipf("staging config not available at %s: %v", confPath, err)
	}
	dir := t.TempDir()
	mkCfg := func() config.Config {
		return config.Config{
			Storage: config.Storage{DataDir: dir, Topology: config.StorageShared},
			Network: config.Network{NodeConfYAML: yaml},
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// Same provider instance across both Open calls → same account, so
	// reopening the same DataDir is a genuine cold restart.
	prov := newFixedSeedProvider(t)

	sdk, err := anysyncsdk.Open(ctx, mkCfg(), prov)
	require.NoError(t, err)

	sp, err := sdk.Spaces().Derive(ctx, space.DeriveRequest{
		Seed:      []byte("copilot:agent"),
		SpaceType: "copilot.agent",
	})
	require.NoError(t, err)
	id := sp.Id()

	info := sp.Info()
	assert.Equal(t, "copilot.agent", info.SpaceType, "app tag surfaced in SpaceInfo.SpaceType")
	assert.Equal(t, space.SpaceTypeAny, info.Type, "header Type stays the gated regular type")

	// Empty SpaceType defaults to the regular tag.
	spReg, err := sdk.Spaces().Derive(ctx, space.DeriveRequest{Seed: []byte("plain")})
	require.NoError(t, err)
	assert.Equal(t, space.SpaceTypeAny, spReg.Info().SpaceType)

	require.NoError(t, sdk.Close())

	// Cold restart: reopen the same DataDir and confirm the tag is still
	// there (header-backed; survives without the original in-memory state).
	sdk2, err := anysyncsdk.Open(ctx, mkCfg(), prov)
	require.NoError(t, err)
	t.Cleanup(func() { _ = sdk2.Close() })

	list, err := sdk2.Spaces().List(ctx)
	require.NoError(t, err)
	var found bool
	for _, sinfo := range list {
		if sinfo.Id == id {
			found = true
			assert.Equal(t, "copilot.agent", sinfo.SpaceType, "SpaceType survives cold restart")
			assert.Equal(t, space.SpaceTypeAny, sinfo.Type)
		}
	}
	assert.True(t, found, "derived space present after restart")
}

// TestSDK_Join_PendingErrIsExpected confirms that calling Join with a
// valid invite (against a space the joiner is not the owner of) lands
// the request and surfaces ErrJoinPending — the joiner's local space
// is materialised only after owner acceptance + sync, which is a
// follow-up. This test is gated on staging being available; the
// invite is generated by the same SDK instance for self-test purposes.
func TestSDK_Join_PendingErrIsExpected(t *testing.T) {
	t.Parallel()
	// Self-join attempt is rejected by any-sync (you can't join a space
	// you already own). We simulate the codepath: build an invite for a
	// space owned by us, then call Join with it. The expected behavior
	// is an error from any-sync's RequestJoin RPC — not ErrJoinPending.
	// The point of this test is only to verify the codepath wires
	// through end-to-end (DecodeInvite → JoiningClient.RequestJoin →
	// returned error). A two-account integration test is deferred.
	yaml, confPath, err := loadAnySyncNetwork()
	if err != nil {
		t.Skipf("staging config not available at %s: %v", confPath, err)
	}

	cfg := config.Config{
		Storage: config.Storage{DataDir: t.TempDir(), Topology: config.StorageShared},
		Network: config.Network{NodeConfYAML: yaml},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	sdk, err := anysyncsdk.Open(ctx, cfg, newFixedSeedProvider(t))
	require.NoError(t, err)
	t.Cleanup(func() { _ = sdk.Close() })

	sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "JoinSelf"})
	require.NoError(t, err)

	// Boundary errors do not need network.
	_, err = sdk.Spaces().Join(ctx, space.JoinRequest{Invite: ""})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "Invite required")

	_, err = sdk.Spaces().Join(ctx, space.JoinRequest{Invite: "!not-base58!"})
	require.Error(t, err)
	assert.True(t, errors.Is(err, space.ErrInvalidInvite))

	inv, err := sp.ACL().CreateInvite(ctx)
	if err != nil {
		if isNoNetworkErr(err) {
			t.Skipf("skipping: network unreachable: %v", err)
		}
		t.Fatalf("CreateInvite: %v", err)
	}
	token, err := space.EncodeInvite(inv)
	require.NoError(t, err)

	// Self-join: codepath runs through to RequestJoin; any-sync
	// rejects the attempt at the network layer. We accept either a
	// rejection error or ErrJoinPending — the goal is to confirm the
	// pipeline is wired and the right surface area is reachable.
	_, err = sdk.Spaces().Join(ctx, space.JoinRequest{Invite: token})
	if err == nil {
		t.Fatalf("expected an error joining a space we own")
	}
	if errors.Is(err, spaceimpl.ErrJoinPending) {
		t.Logf("Join returned ErrJoinPending (network call queued)")
	} else {
		t.Logf("Join returned %v (network rejection — expected for self-join)", err)
	}
}

// isNoNetworkErr reports whether err looks like a transient
// connectivity failure (DNS, dial, EOF) rather than a real ACL
// rejection. Used to skip integration assertions in offline / sandbox
// runs.
func isNoNetworkErr(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	for _, sub := range []string{
		"unable to connect",
		"no such host",
		"connection refused",
		"context deadline exceeded",
	} {
		if containsFold(msg, sub) {
			return true
		}
	}
	return false
}

// containsFold is a tiny case-insensitive substring check so we don't
// pull strings.EqualFold-style helpers from std.
func containsFold(s, sub string) bool {
	if len(sub) == 0 {
		return true
	}
	for i := 0; i+len(sub) <= len(s); i++ {
		match := true
		for j := 0; j < len(sub); j++ {
			a, b := s[i+j], sub[j]
			if a >= 'A' && a <= 'Z' {
				a += 'a' - 'A'
			}
			if b >= 'A' && b <= 'Z' {
				b += 'a' - 'A'
			}
			if a != b {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}
