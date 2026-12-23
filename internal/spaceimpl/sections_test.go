package spaceimpl

import (
	"context"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/anysyncx"
	"github.com/anyproto/any-sync-sdk/internal/techspace"
	"github.com/anyproto/any-sync-sdk/space"
)

// Frames of the goroutines the section tests wait on.
const (
	frameOneToOne  = "spaceimpl.(*Service).activateOneToOne("
	frameJoinGuest = "spaceimpl.(*Service).JoinGuest("
	frameOffload   = "spaceimpl.(*Service).offload("
	frameStoreFor  = "spaceimpl.(*Service).StoreFor("
	frameLoad      = "spaceimpl.(*Service).load("
	// frameWaitHeld is a section waiting for its id: a section holds
	// it, or the load it cancelled has not ended.
	frameWaitHeld = "ocache2.(*Cache[...]).waitTicketHead("
	// frameGetSlow is a Get that missed; with frameGetFlight it waits
	// on a load, without it for an id a section holds.
	frameGetSlow   = "ocache2.(*Cache[...]).getSlow("
	frameGetFlight = "ocache2.(*Cache[...]).waitFlight("
)

// OneToOne right after the delete of the same 1-1 waits for an offload
// of the space that holds it: the sweep runs while the row says deleted,
// then OneToOne builds the space again, Active, loaded and stored. A
// reconciler pass that listed the row as deleted keeps it.
func TestSections_OneToOneReAddWaitsForAHeldOffload(t *testing.T) {
	e := newLifecycleEnv(t, "1-1-held-offload")
	peerId := randomIdentity(t)
	sp, err := e.s.OneToOne(e.ctx, peerId)
	require.NoError(t, err)
	id := sp.Id()
	_, oldObject := seedObject(t, e.ctx, sp)
	require.NoError(t, e.s.Delete(e.ctx, id))
	listed := e.list(t)

	// A reconciler pass that found the storage before the delete removed it.
	sweep := e.holdSweep(t, id)
	offloaded := goErr(func() error { return e.s.OffloadDeleted(e.ctx, id) })
	recv(t, sweep.entered, "the offload's sweep")
	readded := goCall(func() (space.Space, error) { return e.s.OneToOne(e.ctx, peerId) })
	requireWaiting(t, "OneToOne waits for the offload's section", frameOneToOne, frameWaitHeld)
	assert.Equal(t, techspace.OneToOneDeletedStatus, e.row(t, id).RemoteStatus, "the sweep runs under a deleted row")
	sweep.release()

	require.NoError(t, recv(t, offloaded, "the offload"))
	r := recv(t, readded, "OneToOne")
	require.NoError(t, r.err)
	e.requireLiveSpace(t, r.v)
	_, err = r.v.Objects().Get(e.ctx, oldObject)
	assert.Error(t, err, "the space was swept before it was built again")

	e.s.offloadDeletedOneToOnes(e.ctx, listed)
	e.requireLiveSpace(t, r.v)
}

// TestSections_OffloadDropsTheTechSpaceStateBeforeAReAdd checks that the
// offload of a deleted 1-1 prunes its identity sighting inside its
// section: OneToOne of the same peer waits for it, and the 1-1 it builds
// again keeps the sighting it records.
func TestSections_OffloadDropsTheTechSpaceStateBeforeAReAdd(t *testing.T) {
	e := newLifecycleEnv(t, "1-1-offload-tech-state")
	peerId, sp, _ := e.loadedOneToOne(t)
	id := sp.Id()
	sighted := func() bool {
		rec, ok := e.s.tsp.GetIdentity(e.ctx, peerId)
		return ok && slices.Contains(rec.SpaceIds, id)
	}
	require.Eventually(t, sighted, lifecycleTimeout, 5*time.Millisecond, "the 1-1 records its sighting")

	ctx := newStallCtx(e.ctx, "techspace.(*Service).RemoveSpaceFromIdentities")
	defer ctx.release()
	deleted := goErr(func() error { return e.s.Delete(ctx, id) })
	recv(t, ctx.stalled, "the offload's identities prune")
	readded := goCall(func() (space.Space, error) { return e.s.OneToOne(e.ctx, peerId) })
	requireWaiting(t, "OneToOne waits for the offload's section", frameOneToOne, frameWaitHeld)
	ctx.release()

	require.NoError(t, recv(t, deleted, "Delete"))
	r := recv(t, readded, "OneToOne")
	require.NoError(t, r.err)
	e.requireLiveSpace(t, r.v)
	assert.Eventually(t, sighted, lifecycleTimeout, 5*time.Millisecond, "the 1-1 built again keeps its sighting")
}

// A 1-1 deleted and added again at once, while the deletion reconciler
// runs its passes back to back, ends Active, loaded and stored each time,
// and a later pass that listed the row as deleted leaves it so.
func TestSections_OneToOneRecreatedRightAfterDelete(t *testing.T) {
	defer SetDeletionReconcileIntervalForTest(time.Millisecond)()
	e := newLifecycleEnv(t, "1-1-recreate")
	e.s.StartDeletionReconciler()
	peerId := randomIdentity(t)
	sp, err := e.s.OneToOne(e.ctx, peerId)
	require.NoError(t, err)

	const rounds = 8
	for round := range rounds {
		require.NoError(t, e.s.Delete(e.ctx, sp.Id()), "round %d", round)
		listed := e.list(t)
		e.s.kickDeletionReconciler()
		sp, err = e.s.OneToOne(e.ctx, peerId)
		require.NoError(t, err, "round %d", round)
		e.requireLiveSpace(t, sp)

		e.s.offloadDeletedOneToOnes(e.ctx, listed)
		e.requireLiveSpace(t, sp)
	}
}

// An offload that read the row of a deleted 1-1 before OneToOne added it
// again reads the row once more in its section and keeps what OneToOne
// built. A load waiting on the space gets it.
func TestSections_OffloadBehindAOneToOneReAddKeepsIt(t *testing.T) {
	e := newLifecycleEnv(t, "1-1-offload-behind")
	peerId := randomIdentity(t)
	sp, err := e.s.OneToOne(e.ctx, peerId)
	require.NoError(t, err)
	id := sp.Id()
	require.NoError(t, e.s.Delete(e.ctx, id))

	gate := e.gateLoad(t, id)
	loaded := goCall(func() (anysyncx.SpaceHandle, error) { return e.s.app.GetSpace(e.ctx, id) })
	recv(t, gate.held, "the load")
	readded := goCall(func() (space.Space, error) { return e.s.OneToOne(e.ctx, peerId) })
	recv(t, gate.preempted, "OneToOne cancels the load")
	offloaded := goErr(func() error { return e.s.OffloadDeleted(e.ctx, id) })
	requireWaiting(t, "the offload waits behind OneToOne", frameOffload, frameWaitHeld)
	gate.release()

	r := recv(t, readded, "OneToOne")
	require.NoError(t, r.err)
	require.NoError(t, recv(t, offloaded, "the offload"))
	e.requireLiveSpace(t, r.v)
	l := recv(t, loaded, "the load")
	require.NoError(t, l.err)
	assert.Equal(t, id, l.v.Id())
}

// OneToOne and AcceptOneToOne on a loaded 1-1 write its row as active
// and keep the runtime, whatever the row said.
func TestSections_ActivateLoadedOneToOne(t *testing.T) {
	e := newLifecycleEnv(t, "1-1-loaded")
	for _, tc := range []struct {
		name string
		// local and remote overwrite the active row's statuses when set.
		local, remote string
		accept        bool
	}{
		{name: "active"},
		{name: "declined", remote: oneToOneDeclinedRemoteStatus},
		{name: "pending", local: oneToOnePendingLocalStatus, accept: true},
		{name: "deleted", remote: techspace.OneToOneDeletedStatus},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peerId := randomIdentity(t)
			sp, err := e.s.OneToOne(e.ctx, peerId)
			require.NoError(t, err)
			id := sp.Id()
			_, objectId := seedObject(t, e.ctx, sp)
			a := e.s.attached(id)
			require.NotNil(t, a)
			built := len(e.hooks.builtFor(id))
			if tc.remote != "" {
				_, err = e.s.tsp.SetRemoteStatus(e.ctx, id, tc.remote)
				require.NoError(t, err)
			}
			if tc.local != "" {
				_, err = e.s.tsp.SetLocalStatus(e.ctx, id, tc.local)
				require.NoError(t, err)
			}

			var again space.Space
			if tc.accept {
				again, err = e.s.AcceptOneToOne(e.ctx, id)
			} else {
				again, err = e.s.OneToOne(e.ctx, peerId)
			}
			require.NoError(t, err)
			e.requireLiveSpace(t, again)
			row := e.row(t, id)
			assert.Equal(t, techspace.StatusActive, row.LocalStatus)
			assert.Equal(t, techspace.StatusActive, row.RemoteStatus)
			_, err = again.Objects().Get(e.ctx, objectId)
			require.NoError(t, err, "the storage stays")
			assert.Same(t, a, e.s.attached(id), "the runtime stays")
			assert.False(t, attachmentClosed(a))
			assert.Len(t, e.hooks.builtFor(id), built)
		})
	}
}

// An offline Derive ends while a load of the same space, started first,
// waits for a node it cannot reach: Derive cancels that load and returns
// the space it builds locally, and the waiting load gets the same space.
func TestSections_OfflineDeriveEndsALoadInFlight(t *testing.T) {
	e := newLifecycleEnv(t, "derive-in-flight")
	req := space.DeriveRequest{Seed: []byte("test/sections/derive")}
	id, err := e.s.DeriveId(e.ctx, req)
	require.NoError(t, err)
	// The row another device of the account wrote synced in; its storage did not.
	_, err = e.s.tsp.Add(e.ctx, techspace.SpaceIndexRecord{Id: id, Derived: true, RemoteStatus: techspace.StatusActive})
	require.NoError(t, err)
	require.False(t, e.s.app.SpaceExists(id))

	gate := e.gateLoad(t, id)
	gate.release()
	pulled := goCall(func() (anysyncx.SpaceHandle, error) { return e.s.app.GetSpace(e.ctx, id) })
	recv(t, gate.held, "the load")

	derived := goCall(func() (space.Space, error) { return e.s.Derive(e.ctx, req) })
	d := recv(t, derived, "Derive")
	require.NoError(t, d.err)
	assert.Equal(t, id, d.v.Id())
	recv(t, gate.preempted, "Derive cancels the load")
	e.requireLiveSpace(t, d.v)
	assert.True(t, e.row(t, id).Derived)

	p := recv(t, pulled, "the load started first")
	require.NoError(t, p.err)
	assert.Equal(t, id, p.v.Id())
}

// The delete-driven offload leaves a space whose row is live: a loaded
// space with a live row keeps its runtime; a space joined again while
// the offload waits for its section keeps its storage and collections.
func TestSections_OffloadDeletedKeepsASpaceThatIsBack(t *testing.T) {
	e := newLifecycleEnv(t, "offload-back")

	t.Run("live at the pre-check", func(t *testing.T) {
		id := e.addSpace(t, techspace.SpaceIndexRecord{})
		sp, a := e.load(t, id)
		typeId, objectId := seedObject(t, e.ctx, sp)
		f := spaceFixture{id: id, typeId: typeId, objectId: objectId, indexId: a.indexId}
		names := e.collections(t, f)

		require.NoError(t, e.s.OffloadDeleted(e.ctx, id))
		assert.Same(t, a, e.s.attached(id), "the runtime stays")
		assert.False(t, attachmentClosed(a))
		assert.Equal(t, names, e.collections(t, f))
		assert.True(t, e.s.app.SpaceExists(id))
		_, err := sp.Objects().Get(e.ctx, objectId)
		require.NoError(t, err)
	})

	t.Run("live in the section", func(t *testing.T) {
		f := e.evictedFixture(t)
		names := e.collections(t, f)
		gate := e.gateLoad(t, f.id)
		loaded := goCall(func() (space.Space, error) { return e.s.Get(e.ctx, f.id) })
		recv(t, gate.held, "the load")

		_, err := e.s.tsp.SetRemoteStatus(e.ctx, f.id, techspace.StatusDeleted)
		require.NoError(t, err)
		offloaded := goErr(func() error { return e.s.OffloadDeleted(e.ctx, f.id) })
		recv(t, gate.preempted, "the offload cancels the load")
		_, err = e.s.tsp.SetRemoteStatus(e.ctx, f.id, techspace.JoiningRemoteStatus)
		require.NoError(t, err)
		gate.release()

		require.NoError(t, recv(t, offloaded, "the offload"))
		assert.True(t, e.s.app.SpaceExists(f.id), "the storage stays")
		assert.Equal(t, names, e.collections(t, f), "the collections stay")
		require.ErrorIs(t, recv(t, loaded, "the load").err, space.ErrSpaceNotAccepted, "the load waits for the join")

		_, err = e.s.tsp.SetRemoteStatus(e.ctx, f.id, techspace.StatusActive)
		require.NoError(t, err)
		sp, _ := e.load(t, f.id)
		_, err = sp.Objects().Get(e.ctx, f.objectId)
		require.NoError(t, err)
	})
}

// An offload whose sweep fails keeps the storage file as the marker of
// its retry, and the retry sweeps everything.
func TestSections_FailedSweepKeepsTheStorage(t *testing.T) {
	e := newLifecycleEnv(t, "offload-failed-sweep")
	f := e.evictedFixture(t)
	_, err := e.s.tsp.SetRemoteStatus(e.ctx, f.id, techspace.StatusDeleted)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(e.ctx)
	defer cancel()
	e.s.SetOnSpaceOffloaded(func(spaceId string) {
		if spaceId == f.id {
			cancel()
		}
	})
	t.Cleanup(func() { e.s.SetOnSpaceOffloaded(nil) })
	require.ErrorIs(t, e.s.OffloadDeleted(ctx, f.id), context.Canceled)
	assert.True(t, e.s.app.SpaceExists(f.id), "the storage stays for the retry")
	assert.NotEmpty(t, e.collections(t, f))

	e.s.SetOnSpaceOffloaded(nil)
	require.NoError(t, e.s.OffloadDeleted(e.ctx, f.id))
	e.requireSwept(t, f)
}

// A load of a space while its offload sweeps waits for the section, then
// is refused as deleted and builds nothing.
func TestSections_LoadDuringTheOffloadWaitsThenIsRefused(t *testing.T) {
	e := newLifecycleEnv(t, "offload-load-waits")
	f := e.evictedFixture(t)
	built := len(e.hooks.builtFor(f.id))
	_, err := e.s.tsp.SetRemoteStatus(e.ctx, f.id, techspace.StatusDeleted)
	require.NoError(t, err)

	sweep := e.holdSweep(t, f.id)
	offloaded := goErr(func() error { return e.s.OffloadDeleted(e.ctx, f.id) })
	recv(t, sweep.entered, "the offload's sweep")
	loaded := goCall(func() (any, error) { return e.s.StoreFor(e.ctx, f.id) })
	requireGetWaitsHeld(t, "StoreFor waits for the offload's section", frameStoreFor)
	sweep.release()

	require.NoError(t, recv(t, offloaded, "the offload"))
	require.ErrorIs(t, recv(t, loaded, "StoreFor").err, space.ErrSpaceDeleted)
	assert.Len(t, e.hooks.builtFor(f.id), built, "the refused load builds no Store")
	e.requireSwept(t, f)
}

// JoinGuest with a rotated key on a loaded guest space closes the old
// runtime before it writes the new key, and the next load signs as the
// new key.
func TestSections_JoinGuestRotatesTheKeyOfALoadedSpace(t *testing.T) {
	e := newLifecycleEnv(t, "guest-rotate")
	e.wireGuestKeys()
	oldKey, oldEncoded := newGuestKey(t)
	id := e.addSpace(t, techspace.SpaceIndexRecord{GuestKey: oldEncoded})
	_, a := e.load(t, id)
	require.Equal(t, oldKey.GetPublic().Account(), e.loadedIdentity(t, id))
	keyAtClose := make(chan string, 1)
	a.mu.Lock()
	a.watchers = append(a.watchers, stopFunc(func() {
		rec, _, err := e.s.tsp.Lookup(e.ctx, id)
		assert.NoError(t, err)
		keyAtClose <- rec.GuestKey
	}))
	a.mu.Unlock()

	newKey, newEncoded := newGuestKey(t)
	sp, err := e.s.JoinGuest(e.ctx, guestInvite(t, id, newKey))
	require.NoError(t, err)
	assert.Equal(t, oldEncoded, recv(t, keyAtClose, "the close of the old runtime"),
		"the old runtime closes before the new key is written")
	assert.True(t, attachmentClosed(a))
	assert.Equal(t, newEncoded, e.row(t, id).GuestKey)
	assert.Equal(t, id, sp.Id())
	assert.NotSame(t, a, e.s.attached(id))
	assert.Equal(t, newKey.GetPublic().Account(), e.loadedIdentity(t, id), "the next load signs as the new key")
}

// A JoinGuest whose section cannot take the space before its context
// ends writes nothing: the row keeps the old key, and the space loads
// with it.
func TestSections_JoinGuestFailedSectionKeepsTheKey(t *testing.T) {
	e := newLifecycleEnv(t, "guest-rotate-failed")
	e.wireGuestKeys()
	oldKey, oldEncoded := newGuestKey(t)
	id := e.addSpace(t, techspace.SpaceIndexRecord{GuestKey: oldEncoded})
	gate := e.gateLoad(t, id)
	loaded := goCall(func() (space.Space, error) { return e.s.Get(e.ctx, id) })
	recv(t, gate.held, "the load")

	ctx, cancel := context.WithCancel(e.ctx)
	defer cancel()
	newKey, _ := newGuestKey(t)
	joined := goCall(func() (space.Space, error) { return e.s.JoinGuest(ctx, guestInvite(t, id, newKey)) })
	recv(t, gate.preempted, "JoinGuest's section cancels the load")
	cancel()
	require.ErrorIs(t, recv(t, joined, "JoinGuest").err, context.Canceled)
	gate.release()

	require.NoError(t, recv(t, loaded, "the load").err)
	rec := e.row(t, id)
	assert.Equal(t, oldEncoded, rec.GuestKey)
	assert.NotEqual(t, guestLoadingLocalStatus, rec.LocalStatus)
	assert.Equal(t, oldKey.GetPublic().Account(), e.loadedIdentity(t, id))
}

// The re-join of a deleted guest space lifts the delete inside its
// section: an offload of the space that sweeps first does so under the
// deleted row, and the re-join then waits for the pull; an offload that
// starts after the re-join reads the row live and keeps everything.
func TestSections_GuestRejoinUnDeletesInsideTheSection(t *testing.T) {
	e := newLifecycleEnv(t, "guest-rejoin")
	e.wireGuestKeys()
	key, encoded := newGuestKey(t)
	// deletedGuest stores a space with content under a guest row whose
	// delete synced in: on disk, not loaded.
	deletedGuest := func(t *testing.T) spaceFixture {
		t.Helper()
		f := e.evictedFixture(t)
		_, err := e.s.tsp.SetGuestKey(e.ctx, f.id, encoded)
		require.NoError(t, err)
		_, err = e.s.tsp.SetRemoteStatus(e.ctx, f.id, techspace.GuestDeletedRemoteStatus)
		require.NoError(t, err)
		return f
	}

	t.Run("offload first", func(t *testing.T) {
		f := deletedGuest(t)
		sweep := e.holdSweep(t, f.id)
		offloaded := goErr(func() error { return e.s.OffloadDeleted(e.ctx, f.id) })
		recv(t, sweep.entered, "the offload's sweep")
		ctx, cancel := context.WithCancel(e.ctx)
		defer cancel()
		joined := goCall(func() (space.Space, error) { return e.s.JoinGuest(ctx, guestInvite(t, f.id, key)) })
		requireWaiting(t, "JoinGuest waits for the offload's section", frameJoinGuest, frameWaitHeld)
		assert.Equal(t, techspace.GuestDeletedRemoteStatus, e.row(t, f.id).RemoteStatus, "the sweep runs under a deleted row")
		sweep.release()

		require.NoError(t, recv(t, offloaded, "the offload"))
		// The swept space has to be pulled, and no node answers.
		requireWaiting(t, "JoinGuest loads the space", frameJoinGuest, frameLoad)
		cancel()
		require.ErrorIs(t, recv(t, joined, "JoinGuest").err, space.ErrGuestJoinPending)
		rec := e.row(t, f.id)
		assert.Equal(t, techspace.StatusActive, rec.RemoteStatus)
		assert.Equal(t, guestLoadingLocalStatus, rec.LocalStatus)
		assert.False(t, e.s.app.SpaceExists(f.id), "swept before the re-join")
		assert.Empty(t, e.collections(t, f))
	})

	t.Run("re-join first", func(t *testing.T) {
		f := deletedGuest(t)
		names := e.collections(t, f)
		gate := e.gateLoad(t, f.id)
		joined := goCall(func() (space.Space, error) { return e.s.JoinGuest(e.ctx, guestInvite(t, f.id, key)) })
		recv(t, gate.held, "the re-join's load")

		require.NoError(t, recv(t, goErr(func() error { return e.s.OffloadDeleted(e.ctx, f.id) }), "the offload"))
		assert.True(t, e.s.app.SpaceExists(f.id), "the storage stays")
		assert.Equal(t, names, e.collections(t, f), "the collections stay")
		gate.letThrough()

		r := recv(t, joined, "JoinGuest")
		require.NoError(t, r.err)
		assert.Equal(t, techspace.StatusActive, e.row(t, f.id).RemoteStatus)
		assert.Equal(t, key.GetPublic().Account(), e.loadedIdentity(t, f.id))
		_, err := r.v.Objects().Get(e.ctx, f.objectId)
		require.NoError(t, err)
	})
}

// loadGate holds the first load of one space before its admission, as a
// pull waits on a node it cannot reach: until letThrough, or until a
// section cancels it; a cancelled load then fails at release.
type loadGate struct {
	*testHooks
	id        string
	taken     atomic.Bool
	held      chan struct{}
	preempted chan struct{}
	pass      chan struct{}
	resume    chan struct{}
	// letThrough sends the held load on to its admission; release lets a
	// cancelled one fail.
	letThrough func()
	release    func()
}

func (g *loadGate) Admit(ctx context.Context, spaceId string) error {
	if spaceId != g.id || !g.taken.CompareAndSwap(false, true) {
		return g.testHooks.Admit(ctx, spaceId)
	}
	close(g.held)
	select {
	case <-g.pass:
		return g.testHooks.Admit(ctx, spaceId)
	case <-ctx.Done():
	}
	close(g.preempted)
	<-g.resume
	return ctx.Err()
}

// sweepGate holds an offload of one space inside its section, before
// the sweep.
type sweepGate struct {
	entered chan struct{}
	release func()
}

// stopFunc is a watcher that runs f when its space closes.
type stopFunc func()

func (f stopFunc) stop() { f() }

// outcome is what a call on its own goroutine returned.
type outcome[T any] struct {
	v   T
	err error
}

// gateLoad puts a loadGate for spaceId in front of the env's hooks until
// the test ends.
func (e *lifecycleEnv) gateLoad(t *testing.T, spaceId string) *loadGate {
	t.Helper()
	g := &loadGate{
		testHooks: e.hooks,
		id:        spaceId,
		held:      make(chan struct{}),
		preempted: make(chan struct{}),
		pass:      make(chan struct{}),
		resume:    make(chan struct{}),
	}
	g.letThrough = sync.OnceFunc(func() { close(g.pass) })
	g.release = sync.OnceFunc(func() { close(g.resume) })
	e.s.app.SetSpaceHooks(g)
	t.Cleanup(func() {
		g.letThrough()
		g.release()
		e.s.app.SetSpaceHooks(e.hooks)
	})
	return g
}

// holdSweep makes the next offload sweep of spaceId wait for release.
func (e *lifecycleEnv) holdSweep(t *testing.T, spaceId string) sweepGate {
	t.Helper()
	entered, released := make(chan struct{}), make(chan struct{})
	g := sweepGate{entered: entered, release: sync.OnceFunc(func() { close(released) })}
	e.s.SetOnSpaceOffloaded(holdOnce(spaceId, entered, released))
	t.Cleanup(func() {
		g.release()
		e.s.SetOnSpaceOffloaded(nil)
	})
	return g
}

// requireLiveSpace checks that sp's space is active, loaded over its
// storage, and that sp writes and reads through the loaded Store.
func (e *lifecycleEnv) requireLiveSpace(t *testing.T, sp space.Space) {
	t.Helper()
	id := sp.Id()
	rec := e.row(t, id)
	assert.Equal(t, techspace.StatusActive, rec.RemoteStatus)
	assert.Equal(t, space.StatusActive, mapStatus(rec.Type, rec.LocalStatus, rec.RemoteStatus))
	assert.True(t, e.s.app.SpaceExists(id), "the storage exists")
	a := e.s.attached(id)
	require.NotNil(t, a, "the space is loaded")
	assert.False(t, attachmentClosed(a))
	typeId, objectId := seedObject(t, e.ctx, sp)
	_, err := sp.Objects().Get(e.ctx, objectId)
	require.NoError(t, err)
	assert.NotEmpty(t, e.collections(t, spaceFixture{id: id, typeId: typeId, objectId: objectId, indexId: a.indexId}))
}

// list reads every row of the tech space.
func (e *lifecycleEnv) list(t *testing.T) []techspace.SpaceIndexRecord {
	t.Helper()
	rows, err := e.s.tsp.List(e.ctx)
	require.NoError(t, err)
	return rows
}

// wireGuestKeys makes a load sign as the guest key its row holds, as
// the SDK wires it.
func (e *lifecycleEnv) wireGuestKeys() {
	techId := e.s.tsp.SpaceId()
	e.s.app.SetGuestKeyFn(func(spaceId string) (crypto.PrivKey, error) {
		if spaceId == techId {
			return nil, nil
		}
		rec, ok, err := e.s.tsp.Lookup(context.Background(), spaceId)
		if err != nil || !ok || rec.GuestKey == "" {
			return nil, err
		}
		return crypto.DecodeKeyFromString(rec.GuestKey, crypto.UnmarshalEd25519PrivateKey, nil)
	})
}

// loadedIdentity is the identity the loaded space's ACL acts as.
func (e *lifecycleEnv) loadedIdentity(t *testing.T, spaceId string) string {
	t.Helper()
	h, ok := e.s.app.PeekSpace(spaceId)
	require.True(t, ok, "the space is loaded")
	acl := h.Inner().Acl()
	acl.RLock()
	defer acl.RUnlock()
	return acl.AclState().Identity().Account()
}

// goCall runs fn on its own goroutine.
func goCall[T any](fn func() (T, error)) <-chan outcome[T] {
	ch := make(chan outcome[T], 1)
	go func() {
		v, err := fn()
		ch <- outcome[T]{v: v, err: err}
	}()
	return ch
}

// goErr runs fn on its own goroutine.
func goErr(fn func() error) <-chan error {
	ch := make(chan error, 1)
	go func() { ch <- fn() }()
	return ch
}

// requireWaiting waits until a goroutine runs every one of frames.
func requireWaiting(t *testing.T, what string, frames ...string) {
	t.Helper()
	require.Eventually(t, func() bool {
		return slices.ContainsFunc(goroutineStacks(), func(g string) bool {
			return !slices.ContainsFunc(frames, func(f string) bool { return !strings.Contains(g, f) })
		})
	}, lifecycleTimeout, time.Millisecond, what)
}

// requireGetWaitsHeld waits until a goroutine running frame waits in a
// Get for an id a section holds, not for a load.
func requireGetWaitsHeld(t *testing.T, what, frame string) {
	t.Helper()
	require.Eventually(t, func() bool {
		return slices.ContainsFunc(goroutineStacks(), func(g string) bool {
			return strings.Contains(g, frame) && strings.Contains(g, frameGetSlow) && !strings.Contains(g, frameGetFlight)
		})
	}, lifecycleTimeout, time.Millisecond, what)
}

// goroutineStacks returns the stack of every running goroutine.
func goroutineStacks() []string {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return strings.Split(string(buf[:n]), "\n\n")
		}
		buf = make([]byte, 2*len(buf))
	}
}

// randomIdentity is the account identity of a new key.
func randomIdentity(t *testing.T) string {
	t.Helper()
	_, pub, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	return pub.Account()
}

// newGuestKey returns a guest identity and its row encoding.
func newGuestKey(t *testing.T) (crypto.PrivKey, string) {
	t.Helper()
	key, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	encoded, err := crypto.EncodeKeyToString(key)
	require.NoError(t, err)
	return key, encoded
}

// guestInvite is a guest invite to spaceId signing as key.
func guestInvite(t *testing.T, spaceId string, key crypto.PrivKey) string {
	t.Helper()
	token, err := space.EncodeInvite(space.Invite{SpaceId: spaceId, InviteKey: key, Kind: space.InviteKindGuest})
	require.NoError(t, err)
	return token
}
