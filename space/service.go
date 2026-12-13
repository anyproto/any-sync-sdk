package space

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ErrSpaceNotAccepted is returned by Service.Get for a space this
// account knows of but has not accepted yet: a pending join
// (StatusJoining), an incoming or declined 1-1 (StatusOneToOnePending /
// StatusOneToOneDeclined), or a pending/declined direct-add invite.
// Nothing is downloaded for such spaces — a load with no local storage
// triggers any-sync's SpacePull bootstrap, so materializing a pending
// row would pull the whole space ciphertext before the user accepted
// it. Acceptance (owner approval of a join, AcceptOneToOne,
// AcceptInvite) is what authorizes materialization.
var ErrSpaceNotAccepted = errors.New("space: not accepted; not materialized")

// ErrSpaceDeleted is returned by Service.Get for a space whose index
// row carries a deletion marker (local or synced, including the 1-1
// offload marker), and by Join when the row is a synced tombstone (a
// device-local ended join is not — Join revives it). The storage is
// offloaded — loading would SpacePull a space the account removed,
// which the nodes reject anyway. A deleted 1-1 is re-creatable via
// Service.OneToOne, an ended join via Join; the synced tombstone Delete
// writes is terminal. Children and the child-space calls made from the
// parent side return it for a space the coordinator holds as deleted or
// in deletion; DeleteChild of such a child is done and returns nil. It
// is no proof that the space is gone for good: the coordinator lets the
// space's own owner take back a deletion that owner started.
var ErrSpaceDeleted = errors.New("space: deleted")

// ErrSpaceNotAvailable is returned by Service.Get for a space the
// account holds that this device cannot open: its local storage fails
// to open, or, with no local storage, its pull from the nodes fails
// (with no node reachable at all the pull waits for ctx instead). Not
// permanent: a pending account deletion can be reverted, an unpushed
// space can arrive. The cause stays in the chain.
var ErrSpaceNotAvailable = errors.New("space: not available on this device")

// ErrReadOnlySpace rejects synced writes into a space this account
// cannot write to: any space opened via a guest key, and any space
// where the ACL grants a role without write permission (reader /
// guest). The nodes would drop the records anyway — the SDK fails the
// write up front with a typed error instead of letting local state
// silently diverge or surfacing a low-level ACL rejection.
var ErrReadOnlySpace = errors.New("space: read-only")

// CRDTVersion is the version of the CRDT data model this SDK writes
// and the newest one it can serve. The tech space records it (the
// `crdtVersion` record on the space-index object) the first time an
// SDK of this version opens the account, and the value never
// decreases — a monotonic rule every replica enforces on apply. An SDK
// that finds a higher stored version refuses to open
// (ErrCRDTVersionNewer); one that sees the higher version arrive while
// running keeps serving reads and refuses every user-authored synced
// write with the same error (SDK.CRDTVersion reports the state). Bump
// it when a release writes data the previous release cannot read or
// would corrupt by writing.
//
// 2: one type per object — `any.type` and `any.collections` replace
// the `any.types` list; a release that reads the list sees every
// object as typeless.
// 3: versioned wire envelope (`p`/`fv`), hashed LWW-Element-Set `_ver`
// nodes, and `any.directCollections` + derived `any.collections` (`fv = 2`).
const CRDTVersion = 3

// ErrCRDTVersionNewer: the account's data was written by a newer SDK
// than this one — the tech space carries a CRDT version above
// CRDTVersion. Returned by Open and, once the higher version arrives
// at runtime, by every synced write. errors.As to
// CRDTVersionNewerError for the versions.
var ErrCRDTVersionNewer = errors.New("space: account CRDT version is newer than this SDK supports")

// CRDTVersionNewerError carries the versions behind ErrCRDTVersionNewer.
// SpaceId is non-empty when the refusal is scoped to one space whose tree
// carries changes written by a newer SDK version; empty means the account's
// tech-space CRDTVersion mark is newer (Stored > Supported).
type CRDTVersionNewerError struct {
	SpaceId   string
	Stored    int
	Supported int
}

func (e *CRDTVersionNewerError) Error() string {
	if e.SpaceId != "" && e.Stored == 0 {
		return fmt.Sprintf("space: space %s CRDT format is newer than this SDK supports (supported %d)", e.SpaceId, e.Supported)
	}
	return fmt.Sprintf("%v (stored %d, supported %d)", ErrCRDTVersionNewer, e.Stored, e.Supported)
}

func (e *CRDTVersionNewerError) Unwrap() error { return ErrCRDTVersionNewer }

// CRDTVersionState is the account's CRDT-version state: the version
// this SDK supports, the version the tech space records (0 until the
// first SDK carrying the mark opens the account), and whether the
// stored one is newer — in which case the SDK is read-only.
type CRDTVersionState struct {
	Supported int
	Stored    int
	Newer     bool
}

// ErrGuestJoinPending is returned by Service.JoinGuest when the guest
// row was recorded durably but the space content isn't pullable yet.
// Loading continues in the background and across restarts; callers
// poll List/Get or Subscribe for the flip to StatusActive.
var ErrGuestJoinPending = errors.New("space: guest join recorded; space load pending")

// ErrSpaceUnknown is returned by id-addressed Service methods (Get,
// Delete, SetSettings, the accept/decline families) when the spaceId
// has no row in the account's space index, and by the calls that ask
// the network about a space the index need not hold (Children and the
// child-space calls made from the parent side) when the coordinator
// does not know the space. That includes a space this account created
// and has not pushed yet: the error passes once the space is pushed.
// ACL.CreateInvite, AddAccounts and CreateGuestKey return it for such a
// space when the push has not landed after their wait. The calls that
// read the ACL or the header of a child return it also while no node
// holds the space.
var ErrSpaceUnknown = errors.New("unknown space")

// ErrJoinPending is returned by Join while the account's join request
// awaits the owner (the row reads StatusJoining), and when the ACL
// already grants a space whose row is not active: the space starts
// loading and the row flips to StatusActive once it loads (after a
// restart, Join again resumes it). JoinGuest returns it while a member
// request is pending. Callers poll List for the status flip and then
// call Get.
var ErrJoinPending = errors.New("join pending owner approval")

// ErrAlreadyMember is returned by Join when the account's row is active
// and the ACL already grants it permissions, by JoinGuest when the
// account tracks the space outside guest mode, and by ACL.AddAccounts
// when an added account holds a permission in this device's copy of
// the ACL.
var ErrAlreadyMember = errors.New("already a member")

// ErrJoinNotPending is returned by CancelJoin when there is no pending
// join request to withdraw: the row is not StatusJoining, or the ACL
// no longer holds the request because the owner already accepted it
// while the cancel was in flight (the space loads and the row reaches
// StatusActive — poll List / Subscribe), or a fresh request is on the
// chain that the first snapshot missed (the join controller settles
// it). Two outcomes are NOT this error: a request gone with no
// membership behind it — CancelJoin marks the row ended and returns
// nil — and a chain that could not be read, reported as the transport
// error with the row untouched.
var ErrJoinNotPending = errors.New("no pending join request")

// ErrInviteAcceptPending is returned by AcceptInvite when the accept
// was recorded (synced account-wide) but the space content is not
// pullable yet. Loading continues durably in the background and across
// restarts; callers poll List/Get or Subscribe for the flip to
// StatusActive.
var ErrInviteAcceptPending = errors.New("invite accepted; space load pending")

// ErrNotInvitePending is returned by AcceptInvite / DeclineInvite when
// the space is not awaiting direct-add invite approval.
var ErrNotInvitePending = errors.New("not invite-pending")

// ErrIsOneToOne is returned when a regular-space invite op targets a
// 1-1 space — use the OneToOne accept/decline methods instead.
var ErrIsOneToOne = errors.New("is a 1-1 space")

// ErrSelfPair is returned by OneToOne / RegisterIncoming when the
// given identity is the caller's own account.
var ErrSelfPair = errors.New("cannot pair with self")

// ErrBadSpaceId is returned by Track and by every child-space call
// (CreateChild for its parent id, RetryPush, Children and the calls
// made from the parent side) when the given id does not have the
// any-sync spaceId shape (`<cid>.<replication key base36>`). A
// malformed id would otherwise sit in the index and fail every Get
// with an opaque remote error — Track rejects it up front instead.
var ErrBadSpaceId = errors.New("invalid space id")

// ErrIsTechSpace is returned by Track, Delete and the push key lookup
// when the given id is the account's own tech space — the tech space is
// system-owned and never appears in the space list.
var ErrIsTechSpace = errors.New("cannot track the tech space")

// ErrIsDerivedSpace is returned by Delete when the target is a
// seed-derived space (created via Derive). Derived spaces are
// permanent: the deterministic id means a delete followed by a
// re-derive would recreate the space with fresh history under the
// same id — history replacement — and the sticky deleted tombstone
// would otherwise wedge the account's well-known derived id forever.
// The deriving account's row carries a synced set-once `derived` flag
// (surfaced as SpaceInfo.Derived) that every enforcement point keys
// on. 1-1 spaces keep their own re-derivable delete path.
var ErrIsDerivedSpace = errors.New("derived spaces cannot be deleted")

// ErrBadSpaceType is returned by Create when CreateRequest.SpaceType
// is outside the allow-list (SpaceTypeAny, SpaceTypeOrganization or
// empty). SpaceTypeOrganizationSpace is outside it: CreateChild makes
// such a space. The type is content-addressed into the immutable space
// header and coordinator-gated, so a bad value is rejected up front —
// classify with errors.Is to turn it into a caller-facing 4xx.
var ErrBadSpaceType = errors.New("unsupported space type")

// ErrAnySpaceTypeSet is returned by SetAnySpaceType when this device's
// row of the space already carries a different AnySpaceType.
var ErrAnySpaceTypeSet = errors.New("any space type is already set")

// Settings-patch sentinels — wrapped by SetSettings validation errors
// so callers can classify with errors.Is.
var (
	ErrSettingsEmpty      = errors.New("settings patch is empty")
	ErrSettingsBadKey     = errors.New("invalid settings key")
	ErrSettingsBadValue   = errors.New("unsupported settings value")
	ErrSettingsKeyOverlap = errors.New("settings key in both set and unset")
)

// Service is the space-level entrypoint exposed by the top-level SDK.
// It owns lifecycle (Create / Join / Derive / Delete) and the space
// list; individual space operations live on Space.
type Service interface {
	// Create a new space owned by the authenticated account:
	// SpaceTypeAny, or an organization when req.SpaceType is
	// SpaceTypeOrganization. An organization is a space like any other
	// that can have child spaces (CreateChild) and has no guest role
	// (ErrNoGuestRole).
	Create(ctx context.Context, req CreateRequest) (Space, error)

	// CreateChild creates a space of the organization
	// req.ParentSpaceId, a space of the account's index. Like Create it
	// is local and needs no network: the child's header carries
	// SpaceTypeOrganizationSpace and names the parent, the child takes
	// the parent's replication key, and nothing is written to the
	// parent. The caller owns the child; membership in the parent gives
	// no access to it.
	//
	// The network accepts the child at its first push: the account must
	// then be a Writer, an Admin or the Owner of the parent, and the
	// parent's Owner below its child spaces limit. A child the
	// coordinator refuses stays a usable local space with
	// SpaceInfo.Refusal naming the failed check; see RetryPush. A child
	// of a parent the account owns, or of one this device does not
	// store, is pushed once the network holds the parent: at once when
	// a tree node holds it already.
	//
	// ErrBadSpaceId for a parent id that is not a space id;
	// ErrSpaceUnknown, ErrSpaceDeleted or ErrSpaceNotAccepted for a
	// parent the account does not hold as an accepted space;
	// ErrParentSpaceInvalid for one the index already shows is not an
	// organization; ErrParentPermissionDenied when the parent's row
	// shows the account's role below Writer (SpaceInfo.OwnRole), while
	// a row with no role yet is let through. A refused CreateChild
	// creates nothing.
	CreateChild(ctx context.Context, req CreateChildRequest) (Space, error)

	// RetryPush asks the coordinator to sign the child space spaceId
	// now and returns its answer. Call it for a space whose
	// SpaceInfo.Refusal is set, once the cause is gone. Left alone, the
	// SDK asks again by itself, a minute after a refusal and then less
	// and less often, up to once an hour, and once after a restart; it
	// never asks again by itself after RefusalParentInvalid or
	// RefusalParentDeleted.
	//
	// nil: the coordinator signed, the refusal is cleared and the space
	// is pushed to the nodes in the background. One of
	// ErrParentSpaceNotAvailable, ErrParentSpaceDeleted,
	// ErrParentSpaceInvalid, ErrParentPermissionDenied,
	// ErrChildSpacesLimitReached, ErrCoordinatorLimitReached: it
	// refused again, and SpaceInfo.Refusal names that check.
	// ErrAccountDeleted: it signs nothing for an account that is
	// deleted or whose deletion is pending, and no refusal is recorded.
	// ErrOffline: it could not be reached and nothing changed.
	// ErrParentSpaceNotAvailable with no refusal recorded: the parent is
	// the account's own, or not stored on this device, and no tree node
	// holds it: the call asked the nodes for it, they answered that
	// they miss it, and the coordinator was not asked. The SDK asks
	// when a node holds the parent. ErrOffline when a node was out of
	// reach or gave no answer about that parent.
	//
	// ErrBadSpaceId for an id that is not a space id, ErrSpaceUnknown,
	// ErrSpaceDeleted or ErrSpaceNotAccepted for a
	// space the account does not hold as an accepted space,
	// ErrNotChildSpace for a top-level space, ErrSpaceNotStored on a
	// device that has no copy of the space: the push is retried from a
	// device that holds it. A refused child that is no longer wanted is
	// removed with Delete.
	RetryPush(ctx context.Context, spaceId string) error

	// Children lists the child spaces of parentSpaceId as the
	// coordinator holds them, the ones this account is not a member of
	// included. Only an Admin or the Owner of the parent gets the list:
	// ErrParentPermissionDenied for any other caller. A member finds
	// the children it belongs to in List, by SpaceInfo.ParentSpaceId.
	//
	// The type of parentSpaceId is not checked: an Admin or the Owner of
	// a space that is not an organization gets an empty list. An empty
	// list does not say that the space can have children;
	// SpaceInfo.Type does.
	//
	// The list is read from the coordinator on every call and kept
	// nowhere: ErrOffline when it cannot be reached. The account needs
	// no row for the parent, and none is created for a child.
	// ErrBadSpaceId for an id that is not a space id. A parent that is
	// not on the network yet reads ErrSpaceUnknown, then
	// ErrParentSpaceNotAvailable until its ACL is there.
	Children(ctx context.Context, parentSpaceId string) ([]ChildSpace, error)

	// ChildMembers lists the accounts of the child space childSpaceId
	// with their role and status, from the ACL the nodes serve. It is
	// the read of the parent's Admins and Owner, who are no members of
	// the child: ChangeChildOwner takes an active member of it,
	// RemoveChildMembers the identities to remove. An ACL names its
	// accounts by identity; their names are not readable without the
	// child's keys. The nodes serve a space's ACL to any account, so
	// the call checks no role.
	//
	// rotationPending is what ChildRotationPending reports, taken from
	// the same read of the ACL as the list.
	//
	// The child is not added to the index, loaded or stored. ErrOffline
	// when the nodes cannot be reached, ErrSpaceUnknown for a space the
	// coordinator does not know or no node holds (its ACL is not on the
	// network), ErrNotChildSpace for a space the index shows is not a
	// child space, ErrBadSpaceId for a malformed id.
	ChildMembers(ctx context.Context, childSpaceId string) (members []ChildMember, rotationPending bool, err error)

	// ChildRotationPending reports, from the ACL the nodes serve,
	// whether members removed from the child space childSpaceId still
	// hold its current read key: true from a RemoveChildMembers until
	// an Admin or the Owner of the child has changed the key. It is
	// ACL.RotationPending for the parent's Admins and Owner, who are no
	// members of the child. A child that stays pending has no device of
	// an Admin or the Owner left to change the key; DeleteChild is what
	// remains. Nothing of the child is tracked or stored. Like
	// ChildMembers it checks no role, and its errors are the same. A
	// caller that lists the members too takes the flag from
	// ChildMembers: each call reads the ACL from the nodes once.
	ChildRotationPending(ctx context.Context, childSpaceId string) (bool, error)

	// RemoveChildMembers removes members of the child space
	// childSpaceId without its read key. The network accepts it only
	// from an Admin or the Owner of the parent, who need not be a
	// member of the child; no role in the child allows it, the child's
	// Owner's included. An Admin or the Owner of the child removes
	// members with Space.ACL().RemoveAccounts, which changes the key in
	// the same record.
	//
	// The removal takes effect at once; the removed members keep the
	// current read key until an Admin or the Owner of the child changes
	// it, which the SDK does by itself on a device of such a member
	// (ACL.RotationPending). The child's Owner cannot be removed, and
	// an Admin of the parent does not remove an account that is an
	// Admin or the Owner of the parent.
	//
	// The record is built from the ACL the nodes serve and posted
	// through them: the child is not added to the index, loaded or
	// synced. ErrOffline when the network cannot be reached,
	// ErrSpaceUnknown as from ChildMembers,
	// ErrParentPermissionDenied for a caller who is not an Admin or the
	// Owner of the parent, and for an Admin of the parent who removes
	// one of its Admins or its Owner,
	// ErrAccountNotFound for an identity the child's ACL holds no
	// account of, ErrInsufficientPermissions for the child's Owner or
	// the caller among the identities, ErrNotChildSpace for a space the
	// index shows is not a child space, ErrBadSpaceId / ErrBadIdentity
	// for malformed input.
	//
	// The record names the ACL head it was built on. When another
	// record lands in the child's ACL first, the network refuses this
	// one with an error that is none of the above and nothing is
	// written: call again.
	RemoveChildMembers(ctx context.Context, childSpaceId string, identities []string) error

	// ChangeChildOwner hands the child space childSpaceId to newOwner,
	// an active member of it who is a member of the parent too. The
	// network accepts it from the Owner of the parent, who need not be
	// a member of the child, and from the child's own Owner, whatever
	// that account's role in the parent: for it the call does what
	// Space.ACL().OwnershipChange does. The previous owner stays a
	// member with oldOwnerPerm; removing them is a separate call.
	//
	// Nothing is added to the index, loaded or synced. Errors as for
	// RemoveChildMembers, the refusal of a record built on a head that
	// moved included; ErrParentPermissionDenied for a caller who is
	// neither of the two, ErrNotParentMember for a new owner who is no
	// member of the parent, ErrAccountNotFound for one who is no member
	// of the child, ErrInsufficientPermissions for one who is the Owner
	// already, and for an oldOwnerPerm of none, guest or owner.
	//
	// A space whose ACL names the account the owner is handed over only
	// as a child: by its row in the index, or, with no row or a row
	// with no type, by its header, read from the nodes:
	// ErrNotChildSpace when it names no parent, ErrSpaceUnknown when no
	// node holds the space. The record is built on that ACL. With no
	// row or a row with no type, a space in deletion or deleted, a
	// top-level one included, is ErrSpaceDeleted.
	ChangeChildOwner(ctx context.Context, childSpaceId, newOwner string, oldOwnerPerm Permission) error

	// DeleteChild deletes the child space childSpaceId on the network.
	// The network accepts it from the Owner of the parent, who need not
	// be a member of the child, and from the child's own owner,
	// whatever that account's role in the parent. The coordinator
	// answers before the call returns. When the account holds the child
	// in its index, the row then becomes a deleted one and the local
	// copy is removed, as after Delete.
	//
	// A space the coordinator holds as the account's own is deleted
	// only as a child: by its row in the index, or, with no row or a
	// row with no type, by its header, read from the nodes:
	// ErrNotChildSpace when it names no parent, ErrSpaceUnknown when no
	// node holds the space. With no row or a row with no type, such a
	// space in deletion or deleted, a top-level one included, reads no
	// header: nil, and the row, if there is one, becomes a deleted one.
	// The coordinator names the owner in one call and takes the delete
	// in the next: a top-level space handed to the account between the
	// two is deleted.
	//
	// Delete stays the call for a space of the account's own list: it
	// deletes on the network only a space the account owns, and for a
	// member of a child, the parent's Owner included, it removes the
	// child from the account alone.
	//
	// ErrOffline when the coordinator cannot be reached, or that header
	// cannot be read for a node out of reach (nothing changes),
	// ErrParentPermissionDenied for a caller who is neither
	// the parent's Owner nor the child's, ErrNotChildSpace for a space
	// the index shows is not a child space and for an active top-level
	// space of another account, an organization included, ErrBadSpaceId
	// for a malformed id.
	DeleteChild(ctx context.Context, childSpaceId string) error

	// Join a space via an invite. Depending on the invite key mode the
	// space is either immediately active or pending approval. The
	// pending join is account-wide: the row reads StatusJoining on every
	// device of the account, none materializes the space, and the
	// device that observes the acceptance loads it and flips the row
	// active for the rest. A row left by an earlier join that ended
	// without membership (owner declined, or withdrawn via CancelJoin —
	// surfaced as StatusDeleted) is revived: the request is posted again
	// and the row returns to StatusJoining. A row the ACL already grants
	// (accepted elsewhere, added directly) loads without a request; with
	// a gone invite only a joining row does. A synced tombstone (Delete)
	// is sticky and refused with ErrSpaceDeleted before anything reaches
	// the network. An active member joining again gets ErrAlreadyMember;
	// an active row the network ACL no longer grants, with the account's
	// request pending, returns to StatusJoining. A child space admits
	// only members of its parent: ErrNotParentMember when the network
	// refuses the join request of an account that is not one,
	// ErrParentSpaceNotAvailable when the coordinator cannot read the
	// parent's ACL, ErrParentSpaceDeleted when that parent is deleted,
	// with no row written.
	Join(ctx context.Context, req JoinRequest) (Space, error)

	// CancelJoin withdraws this account's pending join request for
	// spaceId (a row in StatusJoining) — from any of the account's
	// devices, not only the one that requested. Nothing local is
	// materialized: the request record lives on the space's ACL chain,
	// which the nodes serve directly, so the cancel is posted through
	// the joining client the way Join posted the request. On success the
	// row flips to StatusDeleted account-wide — the same end state an
	// owner decline leaves — and a later Join with a valid invite
	// revives it. ErrSpaceUnknown for an id with no row;
	// ErrJoinNotPending when the row is not joining or the owner
	// accepted the request first (see the sentinel for what happens to
	// the row then). A request already gone from the chain with no
	// membership behind it — withdrawn or declined elsewhere before the
	// marker synced — is settled here: the row is marked ended, nil. A
	// chain that cannot be read (offline) is reported as the transport
	// error and the row is left as it is.
	CancelJoin(ctx context.Context, spaceId string) error

	// JoinGuest adds a space via a guest invite (InviteKindGuest): the
	// invite carries the shared read-only guest identity, so there is no
	// join request and no owner approval — the space is pulled and opened
	// signing as that identity. One bounded synchronous load attempt is
	// made; if the content isn't pullable yet the row is recorded
	// durably, (nil, ErrGuestJoinPending) is returned, and loading
	// finishes in the background (resumed across restarts). The space is
	// read-only for life: synced writes fail with ErrReadOnlySpace and
	// Info reports OwnRole = PermissionGuest. Remove it with Delete
	// (local drop — a guest cannot write to the ACL). A space the account
	// tracks outside guest mode is refused with ErrAlreadyMember
	// (ErrJoinPending while its member request is pending), a synced
	// tombstone with ErrSpaceDeleted.
	JoinGuest(ctx context.Context, invite string) (Space, error)

	// Derive a deterministic space from the account keys. Used for
	// the tech space (never returned here) and future derived spaces.
	// Derived spaces are permanent — Delete refuses them with
	// ErrIsDerivedSpace (see the sentinel for why).
	Derive(ctx context.Context, req DeriveRequest) (Space, error)

	// DeriveId returns the deterministic spaceId for a DeriveRequest
	// without creating or loading the space. Same id as Derive(...).Id()
	// for the same request. Lets a consumer recompute a known derived
	// space's id (from its own seed) to recognize or filter it
	// client-side. The request is kept for the process lifetime: Get of
	// that id builds missing storage from it.
	DeriveId(ctx context.Context, req DeriveRequest) (string, error)

	// OneToOne reaches out to — or explicitly accepts / un-declines — the
	// derived 1-1 space shared with otherIdentity. Materializes and
	// activates it locally (implicit self-approval). Same id regardless of
	// key order — both peers land on the same space. Idempotent; overrides
	// a prior local decline.
	OneToOne(ctx context.Context, otherIdentity string) (Space, error)

	// AcceptOneToOne approves an incoming pending 1-1 by space id (as
	// surfaced in List with Status == StatusOneToOnePending): materializes
	// and activates it. The peer identity is read off the row, so the
	// caller needn't re-derive it. Equivalent to OneToOne(peer).
	AcceptOneToOne(ctx context.Context, spaceId string) (Space, error)

	// DeclineOneToOne rejects an incoming 1-1. Writes a synced sticky
	// marker so the request is suppressed on all the account's devices and
	// never auto-resurfaces; a later explicit OneToOne(peer) overrides it.
	DeclineOneToOne(ctx context.Context, spaceId string) error

	// RegisterIncoming records an incoming 1-1 request learned out-of-band
	// (no coordinator) as a pending row for the user to approve, without
	// materializing storage. displayHint is an optional name/icon snapshot
	// for the UI. No-op if a row for the derived space already exists.
	RegisterIncoming(ctx context.Context, peerIdentity string, displayHint AccountMetadata) error

	// AcceptInvite approves a direct-add invite (a space surfaced in List
	// with Status == StatusInvitePending or StatusInviteDeclined — the
	// account is already an ACL member; accept is a local materialization
	// gate). Flips the synced status to active (all the account's devices
	// converge) and loads the space. When the content isn't pullable yet
	// it returns ErrInviteAcceptPending and loading continues durably in
	// the background (crash/restart-safe); poll Get or Subscribe for the
	// flip. Idempotent; overrides a prior decline.
	AcceptInvite(ctx context.Context, spaceId string) (Space, error)

	// DeclineInvite rejects a direct-add invite. Writes a synced sticky
	// marker so the request is suppressed on all the account's devices; a
	// later AcceptInvite overrides it. No ACL write happens — the account
	// remains a member on the space's ACL. Nothing was materialized, so
	// nothing is removed.
	DeclineInvite(ctx context.Context, spaceId string) error

	// Get returns an already-joined space by id. Fails if the space is
	// unknown locally, with ErrSpaceNotAccepted for a known row whose
	// acceptance is still pending (joining / incoming 1-1 / direct-add
	// invite) — those must never be materialized by a read — and with
	// ErrSpaceDeleted for a deleted row. A 1-1 accepted or initiated on
	// another of the account's devices (synced remote=active) is adopted
	// transparently: Get materializes it locally, no per-device
	// re-accept needed.
	//
	// A space with a row and no local storage is pulled from its nodes
	// or a direct peer; with none reachable Get waits for ctx. A derived
	// space is the exception: once DeriveId or Derive has computed its
	// id in this process, Get builds the storage from the seed and
	// needs no network. A pull of that id already in flight is joined,
	// not replaced, so a host computes its ids right after Open.
	//
	// The account's own tech space id (SDK.TechSpaceId) returns a
	// restricted handle: reads, dataset declarations on bundle roots,
	// derived-only Bundles() and generic record writes work; the
	// system datasets are read-only through it and every lifecycle
	// surface (objects, types, members, ACL, files, history, …)
	// returns ErrUnsupported. It never appears in List / Subscribe.
	Get(ctx context.Context, spaceId string) (Space, error)

	// Track registers a foreign spaceId in the local space index without
	// joining it, so a later Get can open it — any-sync bootstraps the
	// space from its responsible nodes when local storage is missing.
	// The caller does not become a member and holds no keys: synced
	// content stays sealed. Idempotent; a no-op when the id is already
	// indexed (including own/joined spaces — Track never downgrades a
	// membership row).
	//
	// The broker path (headless + selective sync): Track the spaceId,
	// Get it, read the payloads index via Space.Payloads.
	Track(ctx context.Context, spaceId string) error

	// Evict closes a space without deleting anything: per-space watchers
	// stop, the in-memory store and the any-sync space are released. All
	// disk state stays — a later Get reopens the space from local
	// storage. Idempotent; evicting a space that isn't open is a no-op.
	//
	// This is close-on-demand for embedders that hold many spaces (the
	// filenode-v2 broker); Delete is the destructive sibling.
	Evict(ctx context.Context, spaceId string) error

	// List returns a point-in-time snapshot of all known spaces.
	// Mirror of the tech space's space index.
	List(ctx context.Context) ([]SpaceInfo, error)

	// SyncSpaceList forces an immediate head-sync round on the tech
	// space so spaces added or removed on other devices land in the
	// local index, instead of waiting for the periodic timer. Call it
	// before List to converge the space list on demand. Blocks until
	// the round completes.
	SyncSpaceList(ctx context.Context) error

	// WaitListSynced blocks until the tech space (the account's space
	// list) has completed a clean head-sync round with no trees parked
	// for retry — the restore-path gate before deciding "does space X
	// exist on this account" (creation-vs-restore split): after it
	// returns, List reflects the responsible node's converged view.
	// Retries rounds until ctx expires; unlike SyncSpaceList (one round,
	// error verbatim) a transiently offline node keeps it waiting rather
	// than failing.
	WaitListSynced(ctx context.Context) error

	// Delete tears down a space locally. For regular spaces this also
	// flags the space as deleted on the network; for 1-1 spaces it is
	// local-only (the space is always re-derivable). The record stays
	// in List with Status = StatusDeleted. Seed-derived spaces are
	// refused with ErrIsDerivedSpace (permanent), the tech space with
	// ErrIsTechSpace, and an id with no index row with ErrSpaceUnknown.
	// A row in StatusJoining is withdrawn (CancelJoin) rather than
	// tombstoned: the request leaves the chain and the row reads
	// StatusDeleted but stays re-joinable — a tombstone would leave the
	// request pending and the space unjoinable for this account forever.
	// If the owner accepted meanwhile, the delete proceeds as for any
	// member's space.
	//
	// An organization is deleted after its child spaces: the
	// coordinator refuses it while one is left. Delete of an
	// organization the account owns, or whose owner this device does
	// not know (its row shows no role, as on a device that never loaded
	// it), needs the coordinator: the signed delete is sent on the call
	// path, and the row is deleted only after an answer that settles
	// it: the coordinator accepted the delete, does not know the space,
	// holds another account as its owner (the account then leaves the
	// organization), or holds the space as deleted or in deletion.
	// ErrSpaceHasChildren when the index holds a child whose row names
	// the organization as its parent, or when the coordinator holds
	// one. An index that cannot be read for such a child fails the
	// call with its own error, and the coordinator is not asked.
	// ErrOffline for any other outcome of the signed delete: the
	// coordinator was not reached, did not answer in time, or failed.
	// The call writes nothing on this device in any of these cases.
	// After ErrOffline what the network holds is not known: a delete
	// the coordinator took whose answer was lost is pending there, a
	// repeated Delete completes it, and so does the deletion
	// reconciler once the coordinator reports the space deleted. A
	// deleted child counts until the coordinator has finished deleting
	// it: Children lists it until then.
	//
	// A deleted organization whose delete the coordinator refuses for
	// children reads RefusalHasChildren until they are gone (Children,
	// DeleteChild) and the delete went through. Its row was deleted
	// with no answer of the coordinator about its children: by a device
	// whose SDK does not know the type, while the row had no type yet,
	// or during a pending deletion of the account that is reverted
	// afterwards (the coordinator answers such a Delete that the space
	// is in deletion).
	Delete(ctx context.Context, spaceId string) error

	// SetSettings patches the account-private per-space client settings
	// — a free-form object on the space's tech-space row, synced across
	// the account's devices (owner-only ACL: other space members never
	// see it). Each set entry lands as its own $set at settings.<key>
	// and each unset key as a $unset, all in one change — so devices
	// editing DIFFERENT keys converge without clobbering each other;
	// the same key is per-key LWW.
	//
	// Keys are the caller's vocabulary: non-empty, dot-free (one level
	// under `settings` in v1). The key `anySpaceType` is the SDK's
	// (SetAnySpaceType) and is refused with ErrSettingsBadKey. Values
	// are scalars — string, bool, or any numeric type (stored as
	// float64, JSON semantics). At least one set or unset entry is
	// required; a key may not appear in both.
	// The spaceId must be known to the account (any row in List,
	// deleted included — a tombstone's settings stay editable).
	//
	// Read back via List / Get → SpaceInfo.Settings, or live via the
	// raw spaces-dataset query (Query(SpaceIndexObjectId(), "spaces"))
	// where the subtree appears under the row's `settings` field,
	// `anySpaceType` included.
	SetSettings(ctx context.Context, spaceId string, set map[string]any, unset []string) error

	// SetAnySpaceType gives a space the account already has its
	// AnySpaceType (see CreateRequest.AnySpaceType), on the account's
	// own row. A no-op when the row carries the same value,
	// ErrAnySpaceTypeSet when it carries another one. The check reads
	// this device's row and takes no lock: a writer that does not see
	// another's value succeeds, and the later change in the tree stands.
	// ErrSpaceUnknown when the account has no row for spaceId,
	// ErrSpaceDeleted when List reports the row as deleted.
	SetAnySpaceType(ctx context.Context, spaceId, anySpaceType string) error

	// SetDevice upserts THIS device's row in the account's devices
	// registry — a system dataset in the tech space, one row per device,
	// synced account-wide. The row id is always the local peer
	// id (SDK.PeerId()), never caller-supplied. Only non-empty fields are
	// written; each Apps entry lands per-slug (nil value removes the
	// slug), so writes touching different fields merge. At least one
	// field must be non-empty (ErrDeviceEmptyUpsert). ErrDevicePruned
	// when this device's row was deleted — the sticky tombstone
	// absorbs the write and the id can never re-register.
	//
	// Read back via ListDevices, or generically via
	// Query(SpaceIndexObjectId(), "devices").
	SetDevice(ctx context.Context, up DeviceUpsert) error

	// ClaimActive marks a device as the active instance of app: it
	// writes an activeClaims.<app> = {seq, at, target?} claim (seq =
	// max existing + 1) on THIS device's row, replacing the device's
	// previous claim for app. peerId names the device the claim hands
	// the app to; "" claims for this device. Conflict-resolution
	// semantics live in the reader — resolve the winner with
	// ActiveDevice, never by comparing claims ad hoc. There is no
	// un-claim (see ActiveDevice for what moves the winner).
	//
	// With peerId "", the claim also marks the app installed on the
	// own row. A non-empty peerId — another device's or this one's —
	// requires that row in this replica's registry (ErrDeviceUnknown)
	// carrying the app (ErrDeviceAppNotInstalled), and never writes
	// apps. ErrDevicePruned when this device's row was deleted (see
	// SetDevice), whatever peerId names. Claims from this device run
	// one at a time; a call whose ctx ends while waiting for another
	// returns ctx.Err().
	ClaimActive(ctx context.Context, app, peerId string) error

	// DeleteDevice prunes peerId's row — the "device doesn't exist"
	// signal that moves the active election away from it. The tombstone
	// is sticky: the peer id can never re-register (a pruned device
	// that comes back stays unlisted until it re-derives its peer
	// keys). ErrDeviceUnknown when the row doesn't exist;
	// ErrDeviceSelfDelete for the local device's own row (self-pruning
	// would permanently lock this installation out of the registry —
	// prune it from another device).
	DeleteDevice(ctx context.Context, peerId string) error

	// ListDevices returns a point-in-time snapshot of the devices
	// registry (pruned rows excluded). Feed it to ActiveDevice to
	// resolve the active instance of an app. Unavailability (tech
	// space not open yet) is an error, never an empty snapshot — an
	// election consumer must not mistake a closed service for an
	// empty registry.
	ListDevices(ctx context.Context) ([]Device, error)

	// Subscribe delivers space-list changes (added / updated / removed).
	// Returns a cancel function.
	Subscribe(cb func(SpaceListEvent)) (cancel func())

	// SpaceIndexObjectId returns the id of the tech-space index object —
	// the handle for generic Query/Subscribe over the system datasets
	// (spaces, profile, devices). Future system objects expose their own ids.
	SpaceIndexObjectId() string

	// Query builds a generic read query over a system object's dataset
	// (e.g. SpaceIndexObjectId() + "spaces"), with the same chainable
	// Filter / Sort / Limit / Snapshot / Subscribe surface as
	// Space.Query, ErrDatasetUnknown included. The bespoke List /
	// Subscribe methods are convenience wrappers over this.
	Query(objectId, dataset string) Query

	// Datasets returns the JSON-Schema description of the tech-space
	// system datasets (spaces, profile, devices) — field names, value shapes, and
	// per-field class (synced / derived / local) via `x-scope`. For
	// discovery, mirroring Space.Datasets.
	Datasets() []DatasetSchema

	// Status returns a snapshot of one space's rolled-up sync state.
	// Cheap; safe to call on every render tick. Spaces unknown to
	// the SDK return SpaceSyncStatus{SpaceId: spaceId,
	// State: SyncStateUnknown}.
	Status(spaceId string) SpaceSyncStatus

	// SubscribeStatus delivers SpaceSyncStatus events whenever any
	// known space's rollup transitions. Account-wide — one cb sees
	// every space. cb runs synchronously on the dispatcher
	// goroutine; keep work small or hand off.
	SubscribeStatus(cb func(SpaceSyncStatus)) (cancel func())
}

// CreateRequest is the input to Service.Create.
type CreateRequest struct {
	Name        string
	Description string
	IconCID     string
	// SpaceType is stamped into the space header at create time and
	// gated by the any-sync-coordinator: SpaceTypeAny, empty (same
	// meaning) or SpaceTypeOrganization. Anything else is rejected by
	// Create with ErrBadSpaceType; an invalid type would otherwise
	// produce a space the coordinator refuses to sync.
	SpaceType string
	// AnySpaceType says what the account uses the space for, e.g. the
	// space of one app. Written on the account's own row of the space
	// (SpaceInfo.AnySpaceType), never into the space: its other members
	// do not see it. Stored verbatim; empty leaves the space without
	// one.
	AnySpaceType string
}

// JoinRequest is the input to Service.Join.
type JoinRequest struct {
	// Invite is the invite string produced by ACL.CreateInvite on the
	// host side. The SDK parses it internally; opaque to the caller.
	Invite string

	// Metadata is the joining account's metadata that will be attached
	// to the ACL join record (display name, icon, etc.).
	Metadata AccountMetadata
}

// DeriveRequest is the input to Service.Derive.
type DeriveRequest struct {
	// Seed is hashed into the derivation. Zero seed = account-root
	// derivation (tech space).
	Seed []byte

	// SpaceType is an app-level tag surfaced as SpaceInfo.SpaceType for
	// client-side filtering. It is NOT the on-wire header type (that
	// stays SpaceTypeAny and is coordinator-gated) and not stamped into
	// the header as the type. Empty defaults to SpaceTypeAny.
	SpaceType string

	// Name is the initial display name, written on FIRST
	// materialization only (a pre-existing row keeps its metadata) and
	// NOT hashed into the derivation — the id is stable regardless.
	// Propagates into the in-space spaceIndex via the owner-side lazy
	// seed; rename later with Space.SetMetadata.
	Name string
}

// SpaceListEvent is delivered to Service.Subscribe callbacks.
type SpaceListEvent struct {
	Added   []SpaceInfo
	Updated []SpaceInfo
	Removed []string
}

// AccountLimits is what the network grants the account. Returned by
// Account().Limits. A part is nil while the network has never answered
// for it on this device; Storage also on a network that has no file
// nodes or keeps no account pool. SharedSpaces and ChildSpaces are one
// answer of the coordinator.
type AccountLimits struct {
	Storage      *StorageLimits
	SharedSpaces *SharedSpacesLimits
	ChildSpaces  *ChildSpacesLimits
}

// StorageLimits is the account's file-storage pool. On shared, personal,
// and other non-1:1 spaces, every durable file is charged to the space
// owner's pool regardless of which member uploaded it — files this account
// uploads as a participant in spaces owned by others draw from the owner's
// pool rather than this one (so a participant's own Limits() can show free
// space while an upload into another user's space enters FileStateLimited
// ("limited") if the owner's pool is full). On 1:1 spaces, each
// member's uploads are charged to their own pool. Transferring ownership of
// a space moves its counted file usage to the new owner. The file nodes
// account the pool on their own schedule, so a new grant, finished backup,
// or ownership transfer shows some minutes later.
type StorageLimits struct {
	// LimitBytes is the pool's cap; 0 when the network grants none.
	LimitBytes uint64
	// UsageBytes is the durable usage charged to this account's pool.
	UsageBytes uint64
	// FetchedAt is when the network gave this answer.
	FetchedAt time.Time
}

// SharedSpacesLimits bounds the shared spaces the account owns.
type SharedSpacesLimits struct {
	Limit uint32
	// FetchedAt is when the network gave this answer.
	FetchedAt time.Time
}

// ChildSpacesLimits bounds the child spaces of all the spaces the
// account owns, whoever created them.
type ChildSpacesLimits struct {
	Limit uint32
	// FetchedAt is when the network gave this answer.
	FetchedAt time.Time
}

// AccountDeletionState is where the account stands on the network.
type AccountDeletionState uint8

const (
	// AccountActive: no deletion is requested.
	AccountActive AccountDeletionState = iota + 1
	// AccountDeletionPending: deletion is requested and can still be
	// reverted. Until it is, the network may stop syncing the spaces
	// the account owns.
	AccountDeletionPending
	// AccountDeleted: the deletion can no longer be reverted — the
	// network is deleting the account's data or has deleted it.
	AccountDeleted
)

func (s AccountDeletionState) String() string {
	switch s {
	case AccountActive:
		return "active"
	case AccountDeletionPending:
		return "pending"
	case AccountDeleted:
		return "deleted"
	default:
		return "unknown"
	}
}

// AccountDeletion is the account's deletion state on the network.
// Returned by Account().Deletion, RequestDeletion and RevertDeletion.
type AccountDeletion struct {
	State AccountDeletionState
	// DeleteAt is when the network deletes the account's data. Set
	// while State is AccountDeletionPending.
	DeleteAt time.Time
	// FetchedAt is when the network gave this answer.
	FetchedAt time.Time
}

var (
	// ErrAccountDeletionPending is returned by Account().RequestDeletion
	// when the account's deletion is already pending.
	ErrAccountDeletionPending = errors.New("space: account deletion is already pending")
	// ErrAccountDeletionNotPending is returned by
	// Account().RevertDeletion when no deletion is pending.
	ErrAccountDeletionNotPending = errors.New("space: account deletion is not pending")
	// ErrAccountDeleted is returned by Account().RequestDeletion and
	// RevertDeletion once the network has deleted the account, and by
	// Service.RetryPush when the coordinator signs nothing for the
	// account: it is deleted, or its deletion is pending.
	ErrAccountDeleted = errors.New("space: account is deleted")
	// ErrAccountNotOnNetwork is returned by Account().RequestDeletion
	// and RevertDeletion for an account the network has never
	// registered: it holds nothing of the account.
	ErrAccountNotOnNetwork = errors.New("space: account is not on the network")
	// ErrNetworkUnavailable is returned by Account().RequestDeletion
	// and RevertDeletion when the coordinator could not be reached or
	// did not complete the call.
	ErrNetworkUnavailable = errors.New("space: network unavailable")
)

// AccountMetadata is the owner/member metadata attached to ACL join
// records (identityRepo-backed on the wire).
type AccountMetadata struct {
	Name        string
	Description string
	IconCID     string
}
