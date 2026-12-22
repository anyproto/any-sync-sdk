package spaceimpl

import (
	"context"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/techspace"
	"github.com/anyproto/any-sync-sdk/space"
)

const (
	// pullBound bounds a call that must not wait for a pull: no node
	// answers, so a pull would last until its ctx ends.
	pullBound = 15 * time.Second
	// raceRounds is how many times a race test starts its calls together.
	raceRounds = 6

	// frameSeal waits for the calls inside a closing runtime.
	frameSeal = "anysyncx.(*spaceRuntime).seal("
	// fnTakeSection reads the ctx of a section before it takes its id.
	fnTakeSection = "ocache2.(*Cache[...]).lockKeyHead"
	// fnActivateRow writes an activated 1-1's row.
	fnActivateRow = "spaceimpl.(*Service).activateOneToOneRow"
)

// OneToOne on a loaded 1-1 whose row is declined, racing a Delete of the
// same 1-1, ends with a live 1-1 over its storage. A Delete whose offload
// holds the space first sweeps it, and OneToOne waits for it and builds
// the space again. A Delete that lands while OneToOne writes the row
// over the open runtime has its offload wait for the write; the offload
// then reads the active row and keeps the space, which loads again.
func TestSections_OneToOneRacingDeleteOfADeclinedOneToOne(t *testing.T) {
	e := newLifecycleEnv(t, "1-1-declined-delete")

	t.Run("delete holds the space first", func(t *testing.T) {
		peerId, sp, _ := e.loadedOneToOne(t)
		id := sp.Id()
		e.decline(t, id)
		sweep := e.holdSweep(t, id)
		deleted := goErr(func() error { return e.s.Delete(e.ctx, id) })
		recv(t, sweep.entered, "the delete's sweep")

		ctx, cancel := context.WithTimeout(e.ctx, pullBound)
		defer cancel()
		activated := goCall(func() (space.Space, error) { return e.s.OneToOne(ctx, peerId) })
		requireWaiting(t, "OneToOne waits for the delete's section", frameOneToOne, frameWaitHeld)
		assert.Equal(t, techspace.OneToOneDeletedStatus, e.row(t, id).RemoteStatus, "the sweep runs under a deleted row")
		sweep.release()

		require.NoError(t, recv(t, deleted, "Delete"))
		r := recv(t, activated, "OneToOne")
		require.NoError(t, r.err)
		e.requireLiveSpace(t, r.v)
	})

	t.Run("delete lands in the row write", func(t *testing.T) {
		peerId, sp, _ := e.loadedOneToOne(t)
		id := sp.Id()
		_, objectId := seedObject(t, e.ctx, sp)
		e.decline(t, id)

		ctx, cancel := context.WithTimeout(e.ctx, pullBound)
		defer cancel()
		writing := newStallCtx(ctx, fnActivateRow)
		defer writing.release()
		activated := goCall(func() (space.Space, error) { return e.s.OneToOne(writing, peerId) })
		recv(t, writing.stalled, "OneToOne's row write")

		deleted := goErr(func() error { return e.s.Delete(e.ctx, id) })
		requireWaiting(t, "Delete's offload waits for the row write", frameOffload, frameSeal)
		assert.Equal(t, techspace.OneToOneDeletedStatus, e.row(t, id).RemoteStatus)
		writing.release()

		require.NoError(t, recv(t, deleted, "Delete"))
		r := recv(t, activated, "OneToOne")
		require.NoError(t, ctx.Err(), "OneToOne waited for a pull")
		require.NoError(t, r.err, "OneToOne returns the 1-1 it activated")
		e.requireLiveSpace(t, r.v)
		live, err := e.s.Get(e.ctx, id)
		require.NoError(t, err, "the offload kept the space")
		e.requireLiveSpace(t, live)
		_, err = live.Objects().Get(e.ctx, objectId)
		require.NoError(t, err)
	})
}

// OneToOne and Delete of a loaded, declined 1-1 started together end in
// one of two states: an active row over storage that loads, or a deleted
// row without storage that Get refuses. OneToOne fails only as deleted.
// Neither waits for a pull.
func TestSections_OneToOneAndDeleteStartedTogether(t *testing.T) {
	e := newLifecycleEnv(t, "1-1-delete-together")
	for round := range raceRounds {
		peerId, sp, _ := e.loadedOneToOne(t)
		id := sp.Id()
		e.decline(t, id)
		ctx, cancel := context.WithTimeout(e.ctx, pullBound)
		start := make(chan struct{})
		activated := goCall(func() (space.Space, error) {
			<-start
			return e.s.OneToOne(ctx, peerId)
		})
		deleted := goErr(func() error {
			<-start
			return e.s.Delete(ctx, id)
		})
		close(start)
		r := recv(t, activated, "OneToOne")
		require.NoError(t, recv(t, deleted, "Delete"), "round %d", round)
		require.NoError(t, ctx.Err(), "round %d: a call waited for a pull", round)
		cancel()
		if r.err != nil {
			assert.ErrorIs(t, r.err, space.ErrSpaceDeleted, "round %d", round)
			assert.Equal(t, techspace.OneToOneDeletedStatus, e.row(t, id).RemoteStatus, "round %d: OneToOne refused a live 1-1", round)
		}

		getCtx, cancelGet := context.WithTimeout(e.ctx, pullBound)
		_, err := e.s.Get(getCtx, id)
		cancelGet()
		switch status := e.row(t, id).RemoteStatus; status {
		case techspace.StatusActive:
			assert.True(t, e.s.app.SpaceExists(id), "round %d: an active row without storage", round)
			require.NoError(t, err, "round %d", round)
		case techspace.OneToOneDeletedStatus:
			assert.False(t, e.s.app.SpaceExists(id), "round %d: a deleted row over storage", round)
			require.ErrorIs(t, err, space.ErrSpaceDeleted, "round %d", round)
		default:
			require.Failf(t, "unexpected row", "round %d: remote status %q", round, status)
		}
	}
}

// A Delete that lands while OneToOne's load waits, after the section
// that built the storage and wrote the row, is not overridden by a
// vouch: the load is admitted by the row alone, the load of the deleted
// 1-1 is refused, and OneToOne returns ErrSpaceDeleted without waiting
// for a pull.
func TestSections_OneToOneLoadAfterItsSectionIsNotVouched(t *testing.T) {
	e := newLifecycleEnv(t, "1-1-load-not-vouched")
	peerId, sp, _ := e.loadedOneToOne(t)
	id := sp.Id()
	require.NoError(t, e.s.Evict(e.ctx, id))
	e.decline(t, id)
	entered, released := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(released) })
	defer release()
	hold := holdOnce(id, entered, released)
	var (
		vouchedAtLoad   atomic.Bool
		deleted         atomic.Bool
		admittedDeleted atomic.Int32
	)
	e.hooks.set(func(h *testHooks) {
		h.beforeAdmit = func(spaceId string) {
			if spaceId == id && e.s.vouches.has(id) {
				vouchedAtLoad.Store(true)
			}
			hold(spaceId)
		}
		h.admitted = func(spaceId string) {
			if spaceId == id && deleted.Load() {
				admittedDeleted.Add(1)
			}
		}
	})

	ctx, cancel := context.WithTimeout(e.ctx, pullBound)
	defer cancel()
	activated := goCall(func() (space.Space, error) { return e.s.OneToOne(ctx, peerId) })
	recv(t, entered, "OneToOne's load after its section")
	assert.Equal(t, techspace.StatusActive, e.row(t, id).RemoteStatus, "the section wrote the row")

	deleted.Store(true)
	removed := goErr(func() error { return e.s.Delete(e.ctx, id) })
	requireWaiting(t, "Delete's offload cancels the load", frameOffload, frameWaitHeld)
	release()

	require.NoError(t, recv(t, removed, "Delete"))
	r := recv(t, activated, "OneToOne")
	require.ErrorIs(t, r.err, space.ErrSpaceDeleted)
	require.NoError(t, ctx.Err(), "OneToOne waited for a pull")
	assert.False(t, vouchedAtLoad.Load(), "the load after the section is vouched")
	assert.Zero(t, admittedDeleted.Load(), "a load of the deleted 1-1 is admitted")
	assert.Equal(t, techspace.OneToOneDeletedStatus, e.row(t, id).RemoteStatus)
	assert.False(t, e.s.app.SpaceExists(id))
	e.requireNotLoaded(t, id)
}

// A new 1-1 row has its local status stamped active. OneToOne on a
// loaded 1-1 whose row has no local status stamps it over the open
// runtime: the runtime and the handles taken before stay.
func TestSections_OneToOneLocalStatus(t *testing.T) {
	e := newLifecycleEnv(t, "1-1-local-status")
	peerId, sp, a := e.loadedOneToOne(t)
	id := sp.Id()
	rec := e.row(t, id)
	assert.Equal(t, techspace.StatusActive, rec.LocalStatus)
	assert.Equal(t, techspace.StatusActive, rec.RemoteStatus)

	_, err := e.s.tsp.SetLocalStatus(e.ctx, id, "")
	require.NoError(t, err)
	again, err := e.s.OneToOne(e.ctx, peerId)
	require.NoError(t, err)
	assert.Equal(t, techspace.StatusActive, e.row(t, id).LocalStatus)
	assert.Same(t, a, e.s.attached(id), "the runtime stays")
	assert.False(t, attachmentClosed(a))
	assert.Len(t, e.hooks.builtFor(id), 1)
	e.requireLiveSpace(t, sp)
	e.requireLiveSpace(t, again)
}

// Two activations of one new or pending 1-1 both return live handles:
// the later one, which reached the space while the earlier one could
// not yet have written the row, finds the space loaded and keeps the
// earlier one's runtime.
func TestSections_ConcurrentActivationsKeepTheFirstRuntime(t *testing.T) {
	e := newLifecycleEnv(t, "1-1-two-activations")
	for _, tc := range []struct {
		name    string
		pending bool
	}{
		{name: "new"},
		{name: "pending", pending: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peerId := randomIdentity(t)
			id := e.oneToOneId(t, peerId)
			first := func() (space.Space, error) { return e.s.OneToOne(e.ctx, peerId) }
			if tc.pending {
				require.NoError(t, e.s.RegisterIncoming(e.ctx, peerId, space.AccountMetadata{}))
				require.Equal(t, oneToOnePendingLocalStatus, e.row(t, id).LocalStatus)
				first = func() (space.Space, error) { return e.s.AcceptOneToOne(e.ctx, id) }
			}

			// A section holds the space while the later activation reaches it.
			entered, ended := make(chan struct{}), make(chan struct{})
			endSection := sync.OnceFunc(func() { close(ended) })
			defer endSection()
			section := goErr(func() error {
				return e.s.app.WithSpaceClosed(e.ctx, id, func(context.Context) error {
					close(entered)
					<-ended
					return nil
				})
			})
			recv(t, entered, "the held section")
			later := newStallCtx(e.ctx, fnTakeSection)
			defer later.release()
			second := goCall(func() (space.Space, error) { return e.s.OneToOne(later, peerId) })
			recv(t, later.stalled, "the later activation waiting for the space")
			endSection()
			require.NoError(t, recv(t, section, "the held section"))

			sp, err := first()
			require.NoError(t, err)
			a := e.s.attached(id)
			require.NotNil(t, a)
			later.release()
			r := recv(t, second, "the later activation")
			require.NoError(t, r.err)

			assert.False(t, attachmentClosed(a), "the later activation closed the earlier one's runtime")
			assert.Same(t, a, e.s.attached(id))
			assert.Len(t, e.hooks.builtFor(id), 1)
			e.requireLiveSpace(t, sp)
			e.requireLiveSpace(t, r.v)
		})
	}
}

// Two activations of a loaded 1-1 whose row is not active, the earlier
// one held in its row write while the later one runs, both return live
// handles over the one runtime built for the space, and the row ends
// active.
func TestSections_ConcurrentActivationsOfALoadedOneToOne(t *testing.T) {
	e := newLifecycleEnv(t, "1-1-loaded-two-activations")
	for _, tc := range []struct {
		row    func(t *testing.T, id string)
		name   string
		accept bool
	}{
		{name: "pending", accept: true, row: func(t *testing.T, id string) {
			_, err := e.s.tsp.SetLocalStatus(e.ctx, id, oneToOnePendingLocalStatus)
			require.NoError(t, err)
		}},
		{name: "local status unset", row: func(t *testing.T, id string) {
			_, err := e.s.tsp.SetLocalStatus(e.ctx, id, "")
			require.NoError(t, err)
		}},
		{name: "declined", row: e.decline},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peerId, sp, a := e.loadedOneToOne(t)
			id := sp.Id()
			tc.row(t, id)

			writing := newStallCtx(e.ctx, fnActivateRow)
			defer writing.release()
			first := goCall(func() (space.Space, error) {
				if tc.accept {
					return e.s.AcceptOneToOne(writing, id)
				}
				return e.s.OneToOne(writing, peerId)
			})
			recv(t, writing.stalled, "the earlier activation's row write")
			second := recv(t, goCall(func() (space.Space, error) { return e.s.OneToOne(e.ctx, peerId) }), "the later activation")
			require.NoError(t, second.err)
			writing.release()
			r := recv(t, first, "the earlier activation")
			require.NoError(t, r.err)

			assert.Same(t, a, e.s.attached(id))
			assert.False(t, attachmentClosed(a))
			assert.Len(t, e.hooks.builtFor(id), 1)
			rec := e.row(t, id)
			assert.Equal(t, techspace.StatusActive, rec.RemoteStatus)
			assert.Equal(t, techspace.StatusActive, rec.LocalStatus)
			e.requireLiveSpace(t, sp)
			e.requireLiveSpace(t, r.v)
			e.requireLiveSpace(t, second.v)
		})
	}
}

// stallCtx is a ctx whose first use from inside a function named by
// stallIn stalls until release.
type stallCtx struct {
	context.Context
	stalled chan struct{}
	resumed chan struct{}
	release func()
	stallIn string
	once    sync.Once
}

// newStallCtx wraps ctx to stall in the function stallIn.
func newStallCtx(ctx context.Context, stallIn string) *stallCtx {
	c := &stallCtx{Context: ctx, stallIn: stallIn, stalled: make(chan struct{}), resumed: make(chan struct{})}
	c.release = sync.OnceFunc(func() { close(c.resumed) })
	return c
}

func (c *stallCtx) Done() <-chan struct{} {
	c.stall()
	return c.Context.Done()
}

func (c *stallCtx) Err() error {
	c.stall()
	return c.Context.Err()
}

func (c *stallCtx) Value(key any) any {
	c.stall()
	return c.Context.Value(key)
}

func (c *stallCtx) stall() {
	if !callerIn(c.stallIn) {
		return
	}
	c.once.Do(func() {
		close(c.stalled)
		<-c.resumed
	})
}

// loadedOneToOne creates a 1-1 with a new peer and returns it loaded.
func (e *lifecycleEnv) loadedOneToOne(t *testing.T) (peerId string, sp space.Space, a *spaceAttachment) {
	t.Helper()
	peerId = randomIdentity(t)
	sp, err := e.s.OneToOne(e.ctx, peerId)
	require.NoError(t, err)
	a = e.s.attached(sp.Id())
	require.NotNil(t, a)
	return peerId, sp, a
}

// decline writes a decline of the 1-1 id synced in from another device;
// the runtime stays loaded.
func (e *lifecycleEnv) decline(t *testing.T, id string) {
	t.Helper()
	_, err := e.s.tsp.SetRemoteStatus(e.ctx, id, oneToOneDeclinedRemoteStatus)
	require.NoError(t, err)
}

// oneToOneId is the id of the 1-1 with peerId.
func (e *lifecycleEnv) oneToOneId(t *testing.T, peerId string) string {
	t.Helper()
	otherPk, err := decodeIdentity(peerId)
	require.NoError(t, err)
	id, err := deriveOneToOneId(e.s.app.AccountKeys().SignKey, otherPk)
	require.NoError(t, err)
	return id
}

// callerIn reports whether the caller runs inside the function fn.
func callerIn(fn string) bool {
	pc := make([]uintptr, 128)
	frames := runtime.CallersFrames(pc[:runtime.Callers(3, pc)])
	for {
		f, more := frames.Next()
		if strings.HasSuffix(f.Function, fn) {
			return true
		}
		if !more {
			return false
		}
	}
}
