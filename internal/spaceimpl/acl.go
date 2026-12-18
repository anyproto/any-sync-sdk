package spaceimpl

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"time"

	anyauth "github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/auth/authproto"
	"github.com/anyproto/any-sync/commonspace/acl/aclclient"
	"github.com/anyproto/any-sync/commonspace/object/acl/aclrecordproto"
	"github.com/anyproto/any-sync/commonspace/object/acl/list"
	"github.com/anyproto/any-sync/consensus/consensusproto"
	syncnet "github.com/anyproto/any-sync/net"
	"github.com/anyproto/any-sync/util/crypto"

	"github.com/anyproto/any-sync-sdk/internal/techspace"
	"github.com/anyproto/any-sync-sdk/space"
)

// aclAPI implements space.ACL on top of any-sync's per-space
// AclSpaceClient. The space is loaded through the App cache on each
// call — short-lived; the cache TTL keeps things idle when not in use.
type aclAPI struct {
	s *spaceImpl
}

func newACLAPI(s *spaceImpl) *aclAPI { return &aclAPI{s: s} }

// client loads the underlying any-sync space and pulls its ACL client.
// Each call rebinds — the cache returns the same loaded space until
// it TTL-evicts.
func (a *aclAPI) client(ctx context.Context) (aclclient.AclSpaceClient, error) {
	handle, err := a.s.app.GetSpace(ctx, a.s.id)
	if err != nil {
		return nil, fmt.Errorf("acl: load space: %w", err)
	}
	return handle.Inner().AclClient(), nil
}

// CreateInvite mints a RequestToJoin invite. ReplaceInvite refuses it
// with ErrDuplicateInvites while one is active, and revokes the active
// invites of other types in the same record. Output is a
// share-friendly base58 token.
//
// The space must be registered with the coordinator before any ACL
// record can be published — otherwise the node returns
// "space not exists". CreateInvite calls SpaceMakeShareable
// transparently. The first call after Create may race with the
// periodic headsync that pushes the space header to the coordinator;
// we retry with a short backoff so callers don't have to.
//
// The invite private key is persisted as this account's issued-key
// custody (synced tech-space row), so every device of the minting
// account can re-encode the same token — Members.Invites returns it
// on the matching row. Persist failure fails the call: the ACL invite
// stands with a token nobody holds, and the next mint is refused as a
// duplicate until that invite is revoked.
//
// The caller's context bounds the wait for the first push only: see
// afterFirstPush. One that ended before the call returns its error.
func (a *aclAPI) CreateInvite(ctx context.Context) (_ space.Invite, err error) {
	defer typeACLError(ctx, &err)
	if err := ctx.Err(); err != nil {
		return space.Invite{}, fmt.Errorf("acl: %w", err)
	}
	cl, err := a.client(ctx)
	if err != nil {
		return space.Invite{}, err
	}
	if err := ensureShareable(ctx, a.s); err != nil {
		return space.Invite{}, err
	}
	ctx, done := a.afterFirstPush(ctx)
	defer done()
	res, err := cl.ReplaceInvite(ctx, aclclient.InvitePayload{
		InviteType: aclrecordproto.AclInviteType_RequestToJoin,
	})
	if err != nil {
		return space.Invite{}, fmt.Errorf("acl: replace invite: %w", err)
	}
	if err := addRecordWaitingForLog(ctx, cl, res.InviteRec); err != nil {
		return space.Invite{}, fmt.Errorf("acl: publish invite: %w", translateACLError(err))
	}
	if err := a.s.persistIssuedKey(ctx, techspace.IssuedKeyMember, res.InviteKey); err != nil {
		return space.Invite{}, err
	}
	return space.Invite{SpaceId: a.s.id, InviteKey: res.InviteKey}, nil
}

// addRecordWaitingForLog publishes an ACL record, retrying while the
// space's consensus log is still being created. ensureShareable only
// confirms the coordinator has the space header; the consensus ACL log
// is created separately and lazily by a tree node when it first loads
// the pushed space (nodeSpace.Init -> consensusclient.AddLog). Until
// that lands, the node/coordinator reject the record with "log not
// found". This is a transient startup race on a freshly-created space,
// so we retry with a short backoff instead of surfacing it to callers.
func addRecordWaitingForLog(ctx context.Context, cl aclclient.AclSpaceClient, rec *consensusproto.RawRecord) error {
	return callWaitingForLog(ctx, func(ctx context.Context) error { return cl.AddRecord(ctx, rec) })
}

// afterFirstPush returns the context the steps of a sharing call run
// under once its wait for the first push is over. The caller's context
// ends that wait and nothing after it. The requests that follow end
// with the service, and after sharingTimeout; the local write that
// follows a published record, its key or its notifications, is cut by
// neither.
func (a *aclAPI) afterFirstPush(ctx context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Duration(sharingTimeout.Load()))
	stop := context.AfterFunc(a.s.parent.seedCtx, cancel)
	return ctx, func() {
		stop()
		cancel()
	}
}

// callWaitingForLog runs an ACL publish call with the log-not-ready
// retry described on addRecordWaitingForLog. call is re-invoked whole on
// each attempt — for client methods without a build/publish split (e.g.
// AddAccounts) the record is rebuilt per attempt, which is fine: prior
// attempts were rejected, so no duplicate can land. Each attempt has
// publishTimeout.
func callWaitingForLog(ctx context.Context, call func(ctx context.Context) error) error {
	const (
		maxAttempts = 35
		backoff     = time.Second
	)
	var lastErr error
	for i := 0; i < maxAttempts; i++ {
		if err := withPublishTimeout(ctx, call); err != nil {
			lastErr = err
			if !isLogNotReady(err) {
				return err
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(backoff):
			}
			continue
		}
		return nil
	}
	return fmt.Errorf("consensus log not ready after %d attempts: %w", maxAttempts, lastErr)
}

// isLogNotReady matches the "log not found" rejection returned while a
// freshly-created space's consensus ACL log is still being established.
// The error crosses the DRPC boundary, so substring match is the
// pragmatic route — there's no exported sentinel to errors.Is against.
func isLogNotReady(err error) bool {
	return err != nil && strings.Contains(err.Error(), "log not found")
}

// ensureShareable calls coordinator.SpaceMakeShareable, retrying on
// "space not exists" to give the per-space headsync time to push the
// space header to the network. SpaceService.CreateSpace only writes
// locally; the headsync periodic loop pushes via SpacePush on the
// next tick (configured at 30s by anysyncx.GetSpace().SyncPeriod —
// the first tick fires immediately, but peer connections may not be
// established yet, so the first attempt is best-effort).
//
// Only the space's Owner makes the call: the coordinator refuses it
// from any other account, and an account that is not the Owner acts in
// a space that is shared already, or it would not be a member of it.
//
// Idempotent on the coordinator — calling it many times is cheap.
//
// Total retry window ≈ 35s — long enough to clear the worst case of
// peer-connect-then-syncperiod-tick.
//
// A child the coordinator refused to sign is on no node: once the
// coordinator answers that it does not know the space, a refusal its
// row holds is returned with no further wait. A wait that runs out,
// or that the caller's context ends, returns space.ErrSpaceUnknown.
func ensureShareable(ctx context.Context, s *spaceImpl) error {
	const maxAttempts = 35
	if !s.localIdentityIsOwner(ctx) {
		return nil
	}
	if !s.app.CanWrite(authproto.Permission_SyncWrite, s.id) {
		return fmt.Errorf("acl: make shareable: %w", space.ErrPlanRequired)
	}
	coord := s.app.Coordinator()
	// lastErr is the coordinator's last "space not exists".
	var lastErr error
	for i := 0; i < maxAttempts; i++ {
		if err := coord.SpaceMakeShareable(ctx, s.id); err != nil {
			if anyauth.IsGrantDenied(err) {
				s.app.NoteCoordinatorGrantDenied(s.id)
				return fmt.Errorf("acl: make shareable: %w", space.ErrPlanRequired)
			}
			if !isSpaceNotPushedYet(err) {
				if lastErr != nil && ctx.Err() != nil {
					// The context ended in a request of the wait.
					return notPushedInTime(ctx.Err())
				}
				return fmt.Errorf("acl: make shareable: %w", err)
			}
			lastErr = err
			// Read after the coordinator's answer: the row can still hold
			// a refusal for a child another device got signed.
			if refused := s.signRefusal(ctx); refused != nil {
				return refused
			}
			select {
			case <-ctx.Done():
				return notPushedInTime(ctx.Err())
			case <-time.After(time.Duration(makeShareableBackoff.Load())):
			}
			continue
		}
		return nil
	}
	return fmt.Errorf("acl: make shareable (after %d attempts): %w: %w", maxAttempts, space.ErrSpaceUnknown, lastErr)
}

// isSpaceNotPushedYet matches the coordinator's "space not exists"
// rejection. The error is wrapped through the DRPC layer; substring
// match is the pragmatic route since there's no exported sentinel.
func isSpaceNotPushedYet(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "space not exists") || strings.Contains(msg, "space does not exist")
}

func (a *aclAPI) RevokeInvite(ctx context.Context, inviteRecordId string) (err error) {
	defer typeACLError(ctx, &err)
	if inviteRecordId == "" {
		return errors.New("acl: RevokeInvite: inviteRecordId required")
	}
	cl, err := a.client(ctx)
	if err != nil {
		return err
	}
	if err := cl.RevokeInvite(ctx, inviteRecordId); err != nil {
		return translateACLError(err)
	}
	a.clearStaleMemberCustody(ctx)
	return nil
}

func (a *aclAPI) RevokeAllInvites(ctx context.Context) (err error) {
	defer typeACLError(ctx, &err)
	cl, err := a.client(ctx)
	if err != nil {
		return err
	}
	if err := cl.RevokeAllInvites(ctx); err != nil {
		return translateACLError(err)
	}
	a.clearStaleMemberCustody(ctx)
	return nil
}

// clearStaleMemberCustody drops this account's member-invite custody
// once it no longer matches an active invite record — called after a
// successful revoke. Best-effort: the revoke already landed and the
// read path hides stale custody, so failures are swallowed.
func (a *aclAPI) clearStaleMemberCustody(ctx context.Context) {
	key, ok := a.s.loadIssuedKey(ctx, techspace.IssuedKeyMember)
	if !ok {
		return
	}
	handle, err := a.s.app.GetSpace(ctx, a.s.id)
	if err != nil {
		return
	}
	acl := handle.Inner().Acl()
	if acl == nil {
		return
	}
	acl.RLock()
	_, matchErr := acl.AclState().GetInviteIdByPrivKey(key)
	acl.RUnlock()
	if matchErr == nil {
		// Custody still matches an active invite — keep it.
		return
	}
	_ = a.s.clearIssuedKey(ctx, techspace.IssuedKeyMember)
}

func (a *aclAPI) AcceptRequest(ctx context.Context, requestRecordId string, perm space.Permission) (err error) {
	defer typeACLError(ctx, &err)
	if requestRecordId == "" {
		return errors.New("acl: AcceptRequest: requestRecordId required")
	}
	if perm == space.PermissionGuest {
		if err := a.s.guestRoleRefusal(ctx, "AcceptRequest"); err != nil {
			return err
		}
	}
	cl, err := a.client(ctx)
	if err != nil {
		return err
	}
	return translateACLError(mapNoSuchRequest(cl.AcceptRequest(ctx, list.RequestAcceptPayload{
		RequestRecordId: requestRecordId,
		Permissions:     toAclPermissions(perm),
	})))
}

func (a *aclAPI) DeclineRequest(ctx context.Context, identity string) (err error) {
	defer typeACLError(ctx, &err)
	pk, err := decodeIdentity(identity)
	if err != nil {
		return err
	}
	cl, err := a.client(ctx)
	if err != nil {
		return err
	}
	return translateACLError(mapNoSuchRequest(cl.DeclineRequest(ctx, pk)))
}

func (a *aclAPI) ChangePermissions(ctx context.Context, changes []space.PermissionChange) (err error) {
	defer typeACLError(ctx, &err)
	if len(changes) == 0 {
		return errors.New("acl: ChangePermissions: empty changes")
	}
	if slices.ContainsFunc(changes, func(ch space.PermissionChange) bool { return ch.Permission == space.PermissionGuest }) {
		if err := a.s.guestRoleRefusal(ctx, "ChangePermissions"); err != nil {
			return err
		}
	}
	cl, err := a.client(ctx)
	if err != nil {
		return err
	}
	out := make([]list.PermissionChangePayload, 0, len(changes))
	for i, ch := range changes {
		pk, err := decodeIdentity(ch.Identity)
		if err != nil {
			return fmt.Errorf("acl: change %d: %w", i, err)
		}
		out = append(out, list.PermissionChangePayload{
			Identity:    pk,
			Permissions: toAclPermissions(ch.Permission),
		})
	}
	return translateACLError(cl.ChangePermissions(ctx, list.PermissionChangesPayload{Changes: out}))
}

func (a *aclAPI) RemoveAccounts(ctx context.Context, identities []string) (err error) {
	defer typeACLError(ctx, &err)
	if len(identities) == 0 {
		return errors.New("acl: RemoveAccounts: empty identities")
	}
	pks := make([]crypto.PubKey, 0, len(identities))
	for i, id := range identities {
		pk, err := decodeIdentity(id)
		if err != nil {
			return fmt.Errorf("acl: identity %d: %w", i, err)
		}
		pks = append(pks, pk)
	}
	change, err := newReadKeyChange()
	if err != nil {
		return err
	}
	cl, err := a.client(ctx)
	if err != nil {
		return err
	}
	return translateACLError(cl.RemoveAccounts(ctx, list.AccountRemovePayload{
		Identities: pks,
		Change:     change,
	}))
}

func (a *aclAPI) AddAccounts(ctx context.Context, accounts []space.MemberAdd) (err error) {
	defer typeACLError(ctx, &err)
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("acl: %w", err)
	}
	if len(accounts) == 0 {
		return errors.New("acl: AddAccounts: empty accounts")
	}
	if slices.ContainsFunc(accounts, func(m space.MemberAdd) bool { return m.Permission == space.PermissionGuest }) {
		if err := a.s.guestRoleRefusal(ctx, "AddAccounts"); err != nil {
			return err
		}
	}
	out := make([]list.AccountAdd, 0, len(accounts))
	named := make(map[string]struct{}, len(accounts))
	for i, m := range accounts {
		pk, err := decodeIdentity(m.Identity)
		if err != nil {
			return fmt.Errorf("acl: account %d: %w", i, err)
		}
		named[pk.Account()] = struct{}{}
		// Symkey-only metadata: the ACL carries a member's own metadata
		// symkey (m.Metadata name/icon is no longer written). An owner
		// adding accounts directly can't produce another account's key,
		// but if it has already learned that member's symkey (from a prior
		// 1-1 or shared space), it forwards it here so the other members
		// can resolve the added member's profile. Absent a cached key the
		// record carries no metadata, and resolution waits until the key
		// reaches this account another way.
		add := list.AccountAdd{
			Identity:    pk,
			Permissions: toAclPermissions(m.Permission),
		}
		if enc, ok := a.s.tsp.GetIdentityMetaKey(ctx, m.Identity); ok {
			add.Metadata = []byte(enc)
		}
		out = append(out, add)
	}
	member, err := a.holdsMember(ctx, out)
	if err != nil {
		return err
	}
	if member {
		return fmt.Errorf("acl: AddAccounts: %w: %w", space.ErrAlreadyMember, space.ErrDuplicateAccounts)
	}
	if len(named) != len(out) {
		return fmt.Errorf("acl: AddAccounts: an account is named twice: %w", space.ErrDuplicateAccounts)
	}
	cl, err := a.client(ctx)
	if err != nil {
		return err
	}
	// Same precondition as CreateInvite: the ACL record is rejected until
	// the coordinator knows the space ("space not exists" / log not
	// found), so register it shareable first. Idempotent + retried. It
	// runs after the identities decode and the member check, so a
	// malformed identity, a repeated add and an account named twice
	// leave the space unshared.
	if err := ensureShareable(ctx, a.s); err != nil {
		return err
	}
	ctx, done := a.afterFirstPush(ctx)
	defer done()
	if err := callWaitingForLog(ctx, func(ctx context.Context) error {
		return cl.AddAccounts(ctx, list.AccountsAddPayload{Additions: out})
	}); err != nil {
		// A record that made one of them a member arrived meanwhile.
		if errors.Is(err, list.ErrDuplicateAccounts) {
			return fmt.Errorf("acl: AddAccounts: %w: %w", space.ErrAlreadyMember, err)
		}
		return translateACLError(err)
	}
	// Membership is effective; notify the added accounts via the
	// coordinator inbox (durable, retried) so the space surfaces on their
	// devices as invite-pending. Queue failures are logged, never fail
	// the add.
	identities := make([]string, 0, len(accounts))
	for _, m := range accounts {
		identities = append(identities, m.Identity)
	}
	a.s.parent.markRegularInvitesToSend(ctx, a.s.id, identities)
	return nil
}

// holdsMember reports whether one of accounts holds a permission in
// this device's copy of the ACL.
func (a *aclAPI) holdsMember(ctx context.Context, accounts []list.AccountAdd) (bool, error) {
	handle, err := a.s.app.GetSpace(ctx, a.s.id)
	if err != nil {
		return false, fmt.Errorf("acl: load space: %w", err)
	}
	acl := handle.Inner().Acl()
	if acl == nil {
		return false, errors.New("acl: space has no acl")
	}
	acl.RLock()
	defer acl.RUnlock()
	state := acl.AclState()
	return slices.ContainsFunc(accounts, func(acc list.AccountAdd) bool {
		return !state.Permissions(acc.Identity).NoPermissions()
	}), nil
}

func (a *aclAPI) OwnershipChange(ctx context.Context, newOwner string, oldOwnerPerm space.Permission) (err error) {
	defer typeACLError(ctx, &err)
	pk, err := decodeIdentity(newOwner)
	if err != nil {
		return err
	}
	cl, err := a.client(ctx)
	if err != nil {
		return err
	}
	return translateACLError(cl.OwnershipChange(ctx, pk, toAclPermissions(oldOwnerPerm)))
}

func (a *aclAPI) RequestSelfRemove(ctx context.Context) (err error) {
	defer typeACLError(ctx, &err)
	cl, err := a.client(ctx)
	if err != nil {
		return err
	}
	return translateACLError(cl.RequestSelfRemove(ctx))
}

func (a *aclAPI) CancelJoinRequest(ctx context.Context) (err error) {
	defer typeACLError(ctx, &err)
	cl, err := a.client(ctx)
	if err != nil {
		return err
	}
	return translateACLError(cl.CancelRequest(ctx))
}

// requireOwner refuses a caller that is not the space's owner with
// space.ErrInsufficientPermissions; an ACL it cannot read is that
// failure, not a refusal.
func (a *aclAPI) requireOwner(ctx context.Context, op string) error {
	owner, err := a.s.localOwnership(ctx)
	if err != nil {
		return fmt.Errorf("acl: %s: %w", op, err)
	}
	if !owner {
		return fmt.Errorf("acl: %s: owner only: %w", op, space.ErrInsufficientPermissions)
	}
	return nil
}

// CreateGuestKey mints (or returns) the space's shared read-only guest
// identity — see space.ACL.CreateGuestKey. Idempotent via owner-side
// custody: the private key is persisted on the owner's tech-space row
// (it is not recoverable from the ACL), so repeated calls return the
// same invite while the guest account is still active.
//
// The custody field and the ACL are reconciled to hold exactly ONE
// guest identity: any ACL guest account the custody doesn't know —
// a concurrent mint on another device, a failed custody persist, a
// stored key whose account was revoked elsewhere — is removed (with a
// read-key rotation) before a fresh identity is minted. Without this,
// an orphaned guest identity would survive every future revocation:
// RemoveAccounts re-encrypts the rotated key for remaining members,
// guests included.
//
// guestRoleRefusal runs first: a context that ended before the call
// returns its error, and a space with no guest role is refused.
func (a *aclAPI) CreateGuestKey(ctx context.Context) (_ space.Invite, err error) {
	defer typeACLError(ctx, &err)
	if err := a.s.guestRoleRefusal(ctx, "CreateGuestKey"); err != nil {
		return space.Invite{}, err
	}
	if err := a.requireOwner(ctx, "CreateGuestKey"); err != nil {
		return space.Invite{}, err
	}
	if guestKey, ok := a.s.loadIssuedKey(ctx, techspace.IssuedKeyGuest); ok {
		guests, gErr := a.activeGuestIdentities(ctx)
		if gErr != nil {
			return space.Invite{}, gErr
		}
		// Custody active and no orphans — the idempotent fast path.
		if len(guests) == 1 && guests[0].Equals(guestKey.GetPublic()) {
			return space.Invite{SpaceId: a.s.id, InviteKey: guestKey, Kind: space.InviteKindGuest}, nil
		}
	}
	cl, err := a.client(ctx)
	if err != nil {
		return space.Invite{}, err
	}
	// Same publish preconditions as AddAccounts: coordinator must know
	// the space, consensus log must exist. No metadata and no inbox
	// notification — the guest identity is synthetic, nobody's device
	// listens for it.
	if err := ensureShareable(ctx, a.s); err != nil {
		return space.Invite{}, err
	}
	ctx, done := a.afterFirstPush(ctx)
	defer done()
	if err := withPublishTimeout(ctx, a.removeAllGuestIdentities); err != nil {
		return space.Invite{}, err
	}
	guestKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	if err != nil {
		return space.Invite{}, fmt.Errorf("acl: guest key: %w", err)
	}
	if err := callWaitingForLog(ctx, func(ctx context.Context) error {
		return cl.AddAccounts(ctx, list.AccountsAddPayload{Additions: []list.AccountAdd{{
			Identity:    guestKey.GetPublic(),
			Permissions: list.AclPermissionsGuest,
		}}})
	}); err != nil {
		return space.Invite{}, fmt.Errorf("acl: add guest account: %w", translateACLError(err))
	}
	if err := a.s.persistIssuedKey(ctx, techspace.IssuedKeyGuest, guestKey); err != nil {
		return space.Invite{}, err
	}
	return space.Invite{SpaceId: a.s.id, InviteKey: guestKey, Kind: space.InviteKindGuest}, nil
}

// RevokeGuestKey removes EVERY guest identity from the ACL (custodied
// or orphaned — public access must end regardless of which device
// minted what), rotating the read key, and clears the owner-side
// custody — see space.ACL.RevokeGuestKey. A space with no guest role is
// refused before anything else.
func (a *aclAPI) RevokeGuestKey(ctx context.Context) (err error) {
	defer typeACLError(ctx, &err)
	if err := a.s.guestRoleRefusal(ctx, "RevokeGuestKey"); err != nil {
		return err
	}
	if err := a.requireOwner(ctx, "RevokeGuestKey"); err != nil {
		return err
	}
	rec, _ := a.s.tsp.Get(ctx, a.s.id)
	stored := rec.IssuedInviteKey(techspace.IssuedKeyGuest)
	guests, err := a.activeGuestIdentities(ctx)
	if err != nil {
		return err
	}
	if len(guests) == 0 && stored == "" {
		return fmt.Errorf("acl: RevokeGuestKey: %w", space.ErrNoActiveGuestKey)
	}
	if err := a.removeAllGuestIdentities(ctx); err != nil {
		return err
	}
	return a.s.clearIssuedKey(ctx, techspace.IssuedKeyGuest)
}

// activeGuestIdentities lists every ACL account currently holding
// guest permission.
func (a *aclAPI) activeGuestIdentities(ctx context.Context) ([]crypto.PubKey, error) {
	handle, err := a.s.app.GetSpace(ctx, a.s.id)
	if err != nil {
		return nil, fmt.Errorf("acl: load space: %w", err)
	}
	acl := handle.Inner().Acl()
	if acl == nil {
		return nil, errors.New("acl: space has no acl")
	}
	acl.RLock()
	defer acl.RUnlock()
	var out []crypto.PubKey
	for _, acc := range acl.AclState().CurrentAccounts() {
		if acc.Permissions.IsGuest() {
			out = append(out, acc.PubKey)
		}
	}
	return out, nil
}

// removeAllGuestIdentities drops every guest account from the ACL in
// one RemoveAccounts (read-key rotation included). No-op when none.
func (a *aclAPI) removeAllGuestIdentities(ctx context.Context) error {
	guests, err := a.activeGuestIdentities(ctx)
	if err != nil {
		return err
	}
	if len(guests) == 0 {
		return nil
	}
	change, err := newReadKeyChange()
	if err != nil {
		return err
	}
	cl, err := a.client(ctx)
	if err != nil {
		return err
	}
	if err := cl.RemoveAccounts(ctx, list.AccountRemovePayload{
		Identities: guests,
		Change:     change,
	}); err != nil {
		return fmt.Errorf("acl: remove guest accounts: %w", translateACLError(err))
	}
	return nil
}

// RotationPending reads the ACL's pending rotation — see
// space.ACL.RotationPending.
func (a *aclAPI) RotationPending(ctx context.Context) (bool, error) {
	handle, err := a.s.app.GetSpace(ctx, a.s.id)
	if err != nil {
		return false, fmt.Errorf("acl: load space: %w", err)
	}
	acl := handle.Inner().Acl()
	if acl == nil {
		return false, errors.New("acl: space has no acl")
	}
	acl.RLock()
	defer acl.RUnlock()
	return acl.AclState().RotationPending(), nil
}

func (a *aclAPI) StopSharing(ctx context.Context) (err error) {
	defer typeACLError(ctx, &err)
	change, err := newReadKeyChange()
	if err != nil {
		return err
	}
	cl, err := a.client(ctx)
	if err != nil {
		return err
	}
	if err := cl.StopSharing(ctx, change); err != nil {
		return translateACLError(err)
	}
	// StopSharing revokes every invite as a side effect.
	a.clearStaleMemberCustody(ctx)
	return nil
}

// signRefusal returns the error of the check this space failed when
// the coordinator refused to sign it, nil when its row holds no such
// refusal.
func (s *spaceImpl) signRefusal(ctx context.Context) error {
	rec, ok := s.tsp.Get(ctx, s.id)
	if !ok {
		return nil
	}
	cause := refusalErr(rec.Refusal)
	if cause == nil {
		return nil
	}
	return fmt.Errorf("acl: space %q is on no node, the coordinator refused it (%s): %w", s.id, rec.Refusal, cause)
}

// guestRoleRefusal returns space.ErrNoGuestRole for a space of a type
// with no guest role: an organization and its spaces. The row's type
// decides, a set-once copy of the header's. A row with no type yet
// takes the header's: the space is loaded for it, and one that does not
// load returns that error. A context that ended returns its error.
func (s *spaceImpl) guestRoleRefusal(ctx context.Context, op string) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("acl: %w", err)
	}
	rec, _ := s.tsp.Get(ctx, s.id)
	spaceType := rec.Type
	if spaceType == "" {
		handle, err := s.app.GetSpace(ctx, s.id)
		if err != nil {
			return fmt.Errorf("acl: load space: %w", err)
		}
		hdr := spaceHeader(ctx, handle)
		if hdr == nil {
			return fmt.Errorf("acl: %s: space %q: header not readable", op, s.id)
		}
		spaceType = hdr.SpaceType
	}
	if hasGuestRole(spaceType) {
		return nil
	}
	return fmt.Errorf("acl: %s: space %q of type %s: %w", op, s.id, spaceType, space.ErrNoGuestRole)
}

// sharingTimeout bounds the requests a sharing call makes after the
// first push.
var sharingTimeout = newAtomicInterval(time.Minute)

// SetSharingTimeoutForTest overrides sharingTimeout and returns a func
// that restores it. Test seam.
func SetSharingTimeoutForTest(d time.Duration) (restore func()) {
	prev := sharingTimeout.Swap(int64(d))
	return func() { sharingTimeout.Store(prev) }
}

// publishTimeout bounds one request that publishes an ACL record after
// the first push: a node that stays connected and does not answer fails
// the call before sharingTimeout.
const publishTimeout = 30 * time.Second

// withPublishTimeout runs call under publishTimeout.
func withPublishTimeout(ctx context.Context, call func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, publishTimeout)
	defer cancel()
	return call(ctx)
}

// notPushedInTime is the error of a wait for the first push of a space
// that the caller's context ended.
func notPushedInTime(ctxErr error) error {
	return fmt.Errorf("acl: make shareable: %w: %w", space.ErrSpaceUnknown, ctxErr)
}

// makeShareableBackoff is the pause between two make-shareable requests
// for a space the coordinator does not know yet.
var makeShareableBackoff = newAtomicInterval(time.Second)

// SetMakeShareableBackoffForTest overrides that pause and returns a
// func that restores it. Test seam.
func SetMakeShareableBackoffForTest(d time.Duration) (restore func()) {
	prev := makeShareableBackoff.Swap(int64(d))
	return func() { makeShareableBackoff.Store(prev) }
}

// hasGuestRole reports whether a space of the header type lets an
// account hold the guest role.
func hasGuestRole(spaceType string) bool {
	return spaceType != space.SpaceTypeOrganization && spaceType != space.SpaceTypeOrganizationSpace
}

// newReadKeyChange mints a fresh metadata privkey + read key. The
// any-sync layer wraps these into the ACL record so removed members
// can no longer decrypt new content.
func newReadKeyChange() (list.ReadKeyChangePayload, error) {
	mdKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	if err != nil {
		return list.ReadKeyChangePayload{}, fmt.Errorf("acl: metadata key: %w", err)
	}
	readKey, err := crypto.NewRandomAES()
	if err != nil {
		return list.ReadKeyChangePayload{}, fmt.Errorf("acl: read key: %w", err)
	}
	return list.ReadKeyChangePayload{MetadataKey: mdKey, ReadKey: readKey}, nil
}

// mapNoSuchRequest makes any-sync's missing-request refusal match
// space.ErrAclRecordNotFound, which covers pending requests too.
func mapNoSuchRequest(err error) error {
	if errors.Is(err, list.ErrNoSuchRequest) {
		return fmt.Errorf("%w: %w", space.ErrAclRecordNotFound, err)
	}
	return err
}

func translateACLError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, space.ErrPlanRequired) {
		return err
	}
	if anyauth.IsGrantDenied(err) {
		return fmt.Errorf("%w: %w", space.ErrPlanRequired, err)
	}
	return err
}

// typeACLError sets *err to its typed meaning (aclFailed). Deferred, it
// keeps the caller's context: afterFirstPush rebinds ctx and cancels it.
func typeACLError(ctx context.Context, err *error) {
	*err = aclFailed(ctx, *err)
}

// aclFailed gives an ACL operation's failure its typed meaning: any-sync's
// no-such-account refusal is space.ErrNotFound, and a failure to reach
// the nodes or the coordinator is space.ErrNetworkUnavailable.
func aclFailed(ctx context.Context, err error) error {
	if errors.Is(err, list.ErrNoSuchAccount) {
		return fmt.Errorf("%w: %w", space.ErrNotFound, err)
	}
	return unreachable(ctx, err)
}

// unreachable marks a failure to reach the nodes or the coordinator as
// space.ErrNetworkUnavailable. A cancelled caller and any other failure,
// a node's refusal included, keep their own error.
func unreachable(ctx context.Context, err error) error {
	if err == nil || ctx.Err() != nil || !networkFailure(err) {
		return err
	}
	return fmt.Errorf("%w: %w", space.ErrNetworkUnavailable, err)
}

// networkFailure reports no node answering a dial, or a transport error
// such as a timeout or a connection cut mid-call (net.ErrClosed).
func networkFailure(err error) bool {
	var ne net.Error
	return errors.Is(err, syncnet.ErrUnableToConnect) || errors.As(err, &ne)
}

// decodeIdentity parses the SDK-facing identity string (StrKey account
// address form, matching Account.Id()) into a crypto.PubKey.
func decodeIdentity(s string) (crypto.PubKey, error) {
	if s == "" {
		return nil, fmt.Errorf("acl: identity empty: %w", space.ErrBadIdentity)
	}
	pk, err := crypto.DecodeAccountAddress(s)
	if err != nil {
		return nil, fmt.Errorf("acl: decode identity %q: %w: %w", s, space.ErrBadIdentity, err)
	}
	return pk, nil
}

// selfAclActive reports whether state places the account's own
// identity in StatusActive. Caller holds the ACL lock.
func selfAclActive(state *list.AclState) bool {
	me := state.Identity()
	if me == nil {
		return false
	}
	for _, acc := range state.CurrentAccounts() {
		if acc.PubKey.Equals(me) {
			return acc.Status == list.StatusActive
		}
	}
	return false
}

// toAclPermissions maps the SDK Permission enum to any-sync's value.
// Defined as a 1:1 lookup (rather than int conversion) so a future
// reorder of either enum surfaces here as a compile error.
func toAclPermissions(p space.Permission) list.AclPermissions {
	switch p {
	case space.PermissionNone:
		return list.AclPermissionsNone
	case space.PermissionReader:
		return list.AclPermissionsReader
	case space.PermissionGuest:
		return list.AclPermissionsGuest
	case space.PermissionWriter:
		return list.AclPermissionsWriter
	case space.PermissionAdmin:
		return list.AclPermissionsAdmin
	case space.PermissionOwner:
		return list.AclPermissionsOwner
	default:
		return list.AclPermissionsNone
	}
}

// fromAclPermissions is the reverse mapping — used by the read-side
// MembersAPI when decoding AclState into Member entries.
func fromAclPermissions(p list.AclPermissions) space.Permission {
	switch p {
	case list.AclPermissionsNone:
		return space.PermissionNone
	case list.AclPermissionsReader:
		return space.PermissionReader
	case list.AclPermissionsGuest:
		return space.PermissionGuest
	case list.AclPermissionsWriter:
		return space.PermissionWriter
	case list.AclPermissionsAdmin:
		return space.PermissionAdmin
	case list.AclPermissionsOwner:
		return space.PermissionOwner
	default:
		return space.PermissionNone
	}
}

// ownRole resolves this account's current ACL permission in spaceId
// from the loaded space's ACL state — the ACL mirror's source for the
// row's ownRole field. Same access pattern as PushKeys (space via the
// app cache, ACL read under RLock). An account absent from the ACL
// (e.g. a still-pending joiner) resolves to PermissionNone without
// error — that IS its current permission.
func (s *Service) ownRole(ctx context.Context, spaceId string) (space.Permission, error) {
	handle, err := s.app.GetSpace(ctx, spaceId)
	if err != nil {
		return space.PermissionNone, fmt.Errorf("ownRole: load space %q: %w", spaceId, err)
	}
	acl := handle.Inner().Acl()
	if acl == nil {
		return space.PermissionNone, fmt.Errorf("ownRole: space %q has no acl", spaceId)
	}
	acl.RLock()
	state := acl.AclState()
	perms := state.Permissions(state.Identity())
	acl.RUnlock()
	return fromAclPermissions(perms), nil
}

// encodeSelfSymKeyMetadata derives this account's metadata symkey and
// returns its marshalled bytes for the ACL RequestMetadata / create
// payload. The ACL carries ONLY the symkey, never inline name/icon —
// co-members cache the key and resolve the profile from identityRepo
// (see docs/one-to-one-spaces.md). any-sync encrypts these bytes at rest with the space
// metadata key, so only members can read the symkey. Returns nil bytes
// on derive/marshal failure (the member still joins; their profile just
// stays unresolved until a later key arrival).
func encodeSelfSymKeyMetadata(signKey crypto.PrivKey) ([]byte, error) {
	k, err := space.DeriveAccountMetadataSymKey(signKey)
	if err != nil {
		return nil, err
	}
	s, err := space.MarshalSymKey(k)
	if err != nil {
		return nil, err
	}
	return []byte(s), nil
}

// decodeSymKeyMetadata decrypts an active member's ACL RequestMetadata
// (encrypted at rest with the space metadata key) and returns the
// contact's metadata symkey string, "" when absent or the caller lacks
// the metadata key.
func decodeSymKeyMetadata(raw []byte, keys map[string]list.AclKeys, keyRecordId string) string {
	if len(raw) == 0 {
		return ""
	}
	k, ok := keys[keyRecordId]
	if !ok || k.MetadataPrivKey == nil {
		return ""
	}
	plain, err := k.MetadataPrivKey.Decrypt(raw)
	if err != nil {
		return ""
	}
	return string(plain)
}
