// Per-space ACL mirror: ACL-derived state → tech-space row. Mirrors
// the pattern of anytype-heart's SetAclInfo → space-view details
// write. Each pass also ends a pending read key rotation when this
// device can (rotation.go), and ends the membership of an account the
// ACL removed. Row fields:
//
//   - push keys — clients that must decrypt
//     push payloads while the SDK process is down (mobile
//     notification extensions) read the derived key material off the
//     space row and cache it natively;
//   - own role and owner — this account's ACL permission and the
//     owner's account identity, so List/Subscribe surface
//     SpaceInfo.OwnRole and Author without loading every space.
//
// Trigger model: one mirror attempt at wiring time (space load — the
// freshest ACL state, covering anything missed while unloaded) plus a
// kick per applied ACL record via the aclKickMux (local ops AND
// records pushed from peers), so a read-key rotation lands on the row
// promptly. A failed pass self-retries on a delay (bounded — see
// scheduleRetry) because on a quiet space no further ACL record will
// re-kick it. No periodic poll beyond that: keys only change when an
// ACL record applies, and applying requires the loaded space this
// watcher is wired to. A rotation this device could not publish is the
// exception: it is retried for as long as it is pending.

package spaceimpl

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anyproto/any-sync/app/logger"
	"github.com/anyproto/any-sync/commonspace/object/acl/list"
	"go.uber.org/zap"

	"github.com/anyproto/any-sync-sdk/internal/pushclient"
	"github.com/anyproto/any-sync-sdk/internal/spaceobjects"
	"github.com/anyproto/any-sync-sdk/internal/techspace"
	"github.com/anyproto/any-sync-sdk/space"
)

var aclMirrorLog = logger.NewNamed("sdk.aclmirror")

const (
	// aclMirrorTimeout bounds one mirror pass. It is local (loaded
	// space's ACL under RLock, tech-space store write) but for one read
	// of the coordinator's ACL before a membership ends
	// (joinResolveTimeout). stop() cancels the watcher ctx, so shutdown
	// never waits it out.
	aclMirrorTimeout = 30 * time.Second
	// aclMirrorRetryDelay / aclMirrorRetryMax bound the failed-pass retry
	// loop. Retries stop after the cap so an expected-persistent
	// failure (pending joiner without read access, space storage not
	// materialized yet) doesn't reload the space forever; any external
	// ACL kick — including the accept record that resolves the joiner
	// case — resets the budget.
	aclMirrorRetryDelay = 30 * time.Second
	aclMirrorRetryMax   = 5
	// aclRotationRetryDelay spaces the retries of a rotation that
	// could not be published once the budget above is spent: the
	// network may stay away for long, and the removed members read
	// until the key changes.
	aclRotationRetryDelay = 5 * time.Minute
)

type aclMirrorWatcher struct {
	s  *Service
	id string
	// a is the attachment of the loaded space the watcher mirrors.
	a *spaceAttachment

	// ctx is the watcher lifetime — mirror passes derive their
	// timeout from it, and stop() cancels it so an in-flight pass
	// aborts instead of stalling shutdown.
	ctx    context.Context
	cancel context.CancelFunc

	// kickCh coalesces mirror triggers (buffered 1) so the syncacl
	// write path never blocks on the mirror.
	kickCh   chan struct{}
	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup

	// retryMu guards the failed-pass retry state: one pending timer at
	// a time, attempts counted against aclMirrorRetryMax and reset by
	// any external ACL kick.
	retryMu    sync.Mutex
	retryTimer *time.Timer
	attempts   int

	// awaitsNetwork is set while a rotation was not published because
	// the network did not answer (rotation.go).
	awaitsNetwork atomic.Bool
	// awaitsPlan is set while a rotation was deferred for lack of a
	// sync-write grant (rotation.go).
	awaitsPlan  atomic.Bool
	planWakeSeq atomic.Uint64
}

func (w *aclMirrorWatcher) start() {
	go w.loop()
}

// UpdateAcl satisfies headupdater.AclUpdater (via the aclKickMux).
// Non-blocking by construction. An external kick means fresh ACL
// state, so it also resets the failed-pass retry budget.
func (w *aclMirrorWatcher) UpdateAcl(list.AclList) {
	w.resetAndKick()
}

func (w *aclMirrorWatcher) resetAndKick() {
	w.retryMu.Lock()
	w.attempts = 0
	if w.retryTimer != nil {
		w.retryTimer.Stop()
		w.retryTimer = nil
	}
	w.retryMu.Unlock()
	w.kick()
}

func (w *aclMirrorWatcher) kick() {
	select {
	case w.kickCh <- struct{}{}:
	default:
	}
}

func (w *aclMirrorWatcher) stop() {
	w.stopOnce.Do(func() {
		w.cancel()
		close(w.stopCh)
	})
	w.wg.Wait()
	// After the loop: its last pass may have armed a retry.
	w.retryMu.Lock()
	if w.retryTimer != nil {
		w.retryTimer.Stop()
		w.retryTimer = nil
	}
	w.retryMu.Unlock()
}

func (w *aclMirrorWatcher) loop() {
	defer w.wg.Done()
	for {
		select {
		case <-w.stopCh:
			return
		case <-w.kickCh:
			mirrored := w.mirror()
			rotated := w.completeRotation()
			if !mirrored || !rotated {
				w.scheduleRetry(!rotated)
			}
		}
	}
}

// scheduleRetry arms one delayed re-kick after a failed mirror pass —
// on a quiet space the wiring-time kick is the only trigger, so
// "the next ACL kick retries" alone would leave a transient failure
// (store busy at boot, row not written yet) sticking until restart.
// Bounded by aclMirrorRetryMax so an expected-persistent failure
// (pending joiner) doesn't spin; UpdateAcl resets the budget. With
// rotationOwed the retries go on past the budget, aclRotationRetryDelay
// apart.
func (w *aclMirrorWatcher) scheduleRetry(rotationOwed bool) {
	w.retryMu.Lock()
	defer w.retryMu.Unlock()
	if w.retryTimer != nil {
		return
	}
	delay := aclMirrorRetryDelay
	switch {
	case w.attempts < aclMirrorRetryMax:
		w.attempts++
	case rotationOwed:
		delay = aclRotationRetryDelay
	default:
		return
	}
	w.retryTimer = time.AfterFunc(delay, func() {
		w.retryMu.Lock()
		w.retryTimer = nil
		w.retryMu.Unlock()
		w.kick()
	})
}

// mirror derives the ACL-sourced row state — own role, owner,
// membership and push keys — and writes each onto the tech-space row
// when it differs from what's there. Returns false when the pass should be retried. The two
// halves succeed independently: a keyless reader or pending joiner
// still has a definite (possibly None) ACL permission entry, so the
// role lands even while PushKeys keeps erroring until the accept
// record (itself an ACL kick) resolves it. Derive failures are either
// transient (row not written yet) or expected (the pending-joiner
// case above); those log at debug only, write errors at warn.
func (w *aclMirrorWatcher) mirror() bool {
	ctx, cancel := context.WithTimeout(w.ctx, aclMirrorTimeout)
	defer cancel()

	// Row-exists check first — techspace writes are strict (non-upsert)
	// modifies that silently no-op on absent ids. The row snapshot also
	// backs the no-op guards below, so subscribers of the spaces
	// dataset don't see a spurious row event per ACL record.
	cur, ok := w.s.tsp.Get(ctx, w.id)
	if !ok {
		aclMirrorLog.Debug("mirror row absent", zap.String("spaceId", w.id))
		return false
	}

	done := true
	if !w.mirrorUpgradeRequired(ctx, cur) {
		done = false
	}
	role := ownRoleIn(w.a.cs.Acl())
	if !w.mirrorOwnRole(ctx, cur, role) {
		done = false
	}
	if !w.mirrorOwner(ctx, cur) {
		done = false
	}
	if over, ok := w.mirrorMembership(ctx, cur); over {
		return ok && done
	}
	w.mirrorWriteGate(cur, role)
	if !w.mirrorGuestRevoked(ctx, cur, role) {
		done = false
	}
	if !w.mirrorPushKeys(ctx, cur) {
		done = false
	}
	return done
}

// mirrorWriteGate maintains the Store's cached read-only gate from the
// converged ACL role: reader/guest roles (and every guest-mode row)
// reject user writes with ErrReadOnlySpace; writable roles clear it.
// PermissionNone is "unknown / not a member" — the gate is left as-is
// and any-sync's AddContent check stays the authority.
func (w *aclMirrorWatcher) mirrorWriteGate(cur techspace.SpaceIndexRecord, role space.Permission) {
	st := w.activeStore()
	if st == nil || w.ctx.Err() != nil {
		return
	}
	switch {
	case cur.GuestKey != "" || role == space.PermissionReader || role == space.PermissionGuest:
		st.SetWriteGateErr(space.ErrReadOnlySpace)
	case role != space.PermissionNone:
		st.SetWriteGateErr(nil)
	}
}

// activeStore returns the space's Store until the watcher stops.
func (w *aclMirrorWatcher) activeStore() *spaceobjects.Store {
	if w.ctx.Err() != nil {
		return nil
	}
	return w.a.store
}

// mirrorGuestRevoked maintains the guestRevoked localStatus on a
// guest-mode row: stamped when the shared guest identity (this space's
// state.Identity()) has lost its ACL permission — the owner revoked
// public access — and healed back to active if a fresh ACL shows it
// active again. Skipped while the initial load is still in flight
// (guestLoading): an incomplete ACL must not read as a revocation.
// Non-guest rows always report done.
func (w *aclMirrorWatcher) mirrorGuestRevoked(ctx context.Context, cur techspace.SpaceIndexRecord, role space.Permission) bool {
	if cur.GuestKey == "" || cur.LocalStatus == guestLoadingLocalStatus || cur.IsDeleted() {
		return true
	}
	var want string
	switch {
	case role == space.PermissionNone && cur.LocalStatus == techspace.StatusActive:
		// Only a row this device has fully loaded (localStatus active)
		// may flip to revoked: on a second device the row syncs in with
		// no localStatus while the ACL may not be pulled yet, and an
		// absent identity must not read as a revocation there — the
		// guest loader flips the row active after a complete pull, and
		// detection starts from that point.
		want = guestRevokedLocalStatus
	case role == space.PermissionGuest && cur.LocalStatus == guestRevokedLocalStatus:
		want = techspace.StatusActive
	default:
		return true
	}
	if _, err := w.s.tsp.SetLocalStatus(ctx, w.id, want); err != nil {
		aclMirrorLog.Warn("mirror guest revoked write failed", zap.String("spaceId", w.id), zap.Error(err))
		return false
	}
	return true
}

// mirrorOwnRole writes this account's current ACL permission onto the
// row when it differs (the SpaceInfo.OwnRole source). role is resolved
// once by mirror() and shared with the gate/revocation mirrors.
func (w *aclMirrorWatcher) mirrorOwnRole(ctx context.Context, cur techspace.SpaceIndexRecord, role space.Permission) bool {
	if cur.OwnRole == role {
		return true
	}
	if _, err := w.s.tsp.SetOwnRole(ctx, w.id, role); err != nil {
		aclMirrorLog.Warn("mirror own role write failed", zap.String("spaceId", w.id), zap.Error(err))
		return false
	}
	if w.s.app != nil && w.s.app.SyncStatus() != nil {
		w.s.app.SyncStatus().Refresh(w.id)
		w.s.app.SyncStatus().PresenceChanged()
	}
	return true
}

// mirrorOwner writes the ACL owner's account identity onto the row when
// it differs. A 1-1 space has no owner account and is left alone.
func (w *aclMirrorWatcher) mirrorOwner(ctx context.Context, cur techspace.SpaceIndexRecord) bool {
	if cur.Type == space.SpaceTypeOneToOne {
		return true
	}
	owner := aclOwner(w.a.cs.Acl())
	if owner == "" || cur.Owner == owner {
		return true
	}
	if _, err := w.s.tsp.SetOwner(ctx, w.id, owner); err != nil {
		aclMirrorLog.Warn("mirror owner write failed", zap.String("spaceId", w.id), zap.Error(err))
		return false
	}
	return true
}

// mirrorMembership settles a regular row that disagrees with the ACL on
// this account's membership. An active row of a removed account ends:
// the synced "not a member" state, after which the join controller asks
// the coordinator's ACL and drops the local copy; a row whose account
// the coordinator's ACL still grants is kept and the pass retried. An
// ended row of an active member is the coordinator's to revive, so the
// join controller is kicked and the pass retried. Guest-mode, 1-1 and derived rows are
// left alone. over reports that the row has nothing else to mirror.
func (w *aclMirrorWatcher) mirrorMembership(ctx context.Context, cur techspace.SpaceIndexRecord) (over, ok bool) {
	if cur.GuestKey != "" || cur.Derived || cur.Type == space.SpaceTypeOneToOne {
		return false, true
	}
	acl := w.a.cs.Acl()
	acl.RLock()
	state := acl.AclState()
	oneToOne := state.IsOneToOne()
	removed, active := selfAclRemoved(state), selfAclActive(state)
	acl.RUnlock()
	switch {
	case oneToOne:
		return false, true
	case removed && cur.RemoteStatus == techspace.StatusActive && !cur.IsDeleted() && cur.LocalStatus != joiningLocalStatus:
		// A copy opened from storage may be behind a later add: a member
		// of the coordinator's ACL keeps the row. An unreadable ACL does
		// not hold the end back; the join controller asks again.
		if res := w.s.resolveJoin(ctx, w.id); res.err == nil && res.granted {
			return true, false
		}
		if err := w.s.markJoinEnded(ctx, w.id); err != nil {
			aclMirrorLog.Warn("mirror removed write failed", zap.String("spaceId", w.id), zap.Error(err))
			return true, false
		}
		aclMirrorLog.Info("the ACL removed the account; membership ended", zap.String("spaceId", w.id))
		w.s.kickJoinController()
		return true, true
	case removed:
		// An invite, a join request or an ended row: its own flow settles it.
		return true, true
	case active && cur.JoinEnded():
		w.s.kickJoinController()
		return true, false
	}
	return false, true
}

func (w *aclMirrorWatcher) mirrorUpgradeRequired(ctx context.Context, cur techspace.SpaceIndexRecord) bool {
	st := w.activeStore()
	if st == nil {
		return true
	}
	want := st.UpgradeRequired()
	if cur.UpgradeRequired == want {
		return true
	}
	if _, err := w.s.tsp.SetUpgradeRequired(ctx, w.id, want); err != nil {
		aclMirrorLog.Warn("mirror upgradeRequired write failed", zap.String("spaceId", w.id), zap.Error(err))
		return false
	}
	return true
}

// mirrorPushKeys writes the derived push-key material onto the row
// when it differs.
func (w *aclMirrorWatcher) mirrorPushKeys(ctx context.Context, cur techspace.SpaceIndexRecord) bool {
	spaceKey, encKey, err := w.s.pushKeysIn(w.id, w.a.cs.Acl())
	if err != nil {
		aclMirrorLog.Debug("mirror derive failed", zap.String("spaceId", w.id), zap.Error(err))
		return false
	}
	want := space.PushKeys{}
	if want.SpaceKey, err = pushclient.EncodeSpaceKey(spaceKey); err != nil {
		aclMirrorLog.Debug("mirror encode space key failed", zap.String("spaceId", w.id), zap.Error(err))
		return false
	}
	if want.EncKey, err = pushclient.EncodeEncKey(encKey); err != nil {
		aclMirrorLog.Debug("mirror encode enc key failed", zap.String("spaceId", w.id), zap.Error(err))
		return false
	}
	if want.EncKeyId, err = pushclient.EncKeyId(encKey); err != nil {
		aclMirrorLog.Debug("mirror enc key id failed", zap.String("spaceId", w.id), zap.Error(err))
		return false
	}
	if cur.PushKeys != nil && *cur.PushKeys == want {
		return true
	}
	if _, err := w.s.tsp.SetPushKeys(ctx, w.id, want); err != nil {
		aclMirrorLog.Warn("mirror write failed", zap.String("spaceId", w.id), zap.Error(err))
		return false
	}
	return true
}

func newAclMirrorWatcher(a *spaceAttachment) *aclMirrorWatcher {
	w := &aclMirrorWatcher{
		s:      a.s,
		id:     a.id,
		a:      a,
		kickCh: make(chan struct{}, 1),
		stopCh: make(chan struct{}),
	}
	w.ctx, w.cancel = context.WithCancel(a.ctx)
	// Prime one pass so the row is mirrored at wiring time without
	// waiting for an ACL record.
	w.kickCh <- struct{}{}
	w.wg.Add(1)
	return w
}
