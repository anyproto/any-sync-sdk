package anysyncx

import (
	"context"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anyproto/any-sync/commonspace/spacepayloads"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/consensus/consensusproto"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// forgedPayload is a space payload any-sync's validation refuses.
type forgedPayload struct {
	name  string
	build func(victim, other testSpace) spacestorage.SpaceStorageCreatePayload
}

// forgedPayloads are payloads a peer can send for victim: another
// space's parts under victim's id, or an ACL root that does not parse.
var forgedPayloads = []forgedPayload{
	{"another space under the id", func(victim, other testSpace) spacestorage.SpaceStorageCreatePayload {
		return spacestorage.SpaceStorageCreatePayload{
			SpaceHeaderWithId:   &spacesyncproto.RawSpaceHeaderWithId{RawHeader: other.create.SpaceHeaderWithId.RawHeader, Id: victim.id},
			AclWithId:           other.create.AclWithId,
			SpaceSettingsWithId: other.create.SpaceSettingsWithId,
		}
	}},
	{"garbage acl", func(victim, _ testSpace) spacestorage.SpaceStorageCreatePayload {
		return spacestorage.SpaceStorageCreatePayload{
			SpaceHeaderWithId:   victim.create.SpaceHeaderWithId,
			AclWithId:           &consensusproto.RawRecordWithId{Payload: []byte("garbage"), Id: victim.create.AclWithId.Id},
			SpaceSettingsWithId: victim.create.SpaceSettingsWithId,
		}
	}},
}

// A push of a payload any-sync's validation refuses, from a peer that
// advertised the space, is refused before anything loads: no storage,
// no runtime, and admission is asked once, by the push.
func TestSpacePush_RefusesAnInvalidPayload(t *testing.T) {
	const peerId = "peer.pusher"
	for _, f := range forgedPayloads {
		t.Run(f.name, func(t *testing.T) {
			a := newOfflineApp(t)
			hooks := newRecordingHooks(a)
			victim := deriveTestSpace(t, a, "test.sections.push.forged.victim", false)
			other := deriveTestSpace(t, a, "test.sections.push.forged.other", false)
			forged := f.build(victim, other)
			require.Error(t, spacepayloads.ValidateSpaceStorageCreatePayload(forged))

			a.PeerStore().UpdateLocalPeer(peerId, []string{victim.id})
			ctx, cancel := context.WithTimeout(peer.CtxWithPeerId(context.Background(), peerId), waitTimeout)
			defer cancel()
			_, err := a.sync.SpacePush(ctx, testSpace{id: victim.id, create: forged}.pushRequest())
			require.ErrorIs(t, err, spacesyncproto.ErrUnexpected)
			requireNotLoaded(t, a, victim.id)
			assert.Equal(t, []string{victim.id}, hooks.askedIds(), "the push alone")
		})
	}
}

// A seeded load of an invalid payload fails before its section: Prepare
// does not run, nothing is built and no load is admitted.
func TestLoadSeeded_RefusesAnInvalidPayload(t *testing.T) {
	for _, f := range forgedPayloads {
		t.Run(f.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
			defer cancel()
			a := newOfflineApp(t)
			hooks := &switchHooks{}
			a.SetSpaceHooks(hooks)
			victim := deriveTestSpace(t, a, "test.sections.seed.forged.victim", true)
			other := deriveTestSpace(t, a, "test.sections.seed.forged.other", true)

			ran := false
			_, prepared, err := a.LoadSeeded(ctx, SpaceSeed{Payload: f.build(victim, other), Prepare: func(context.Context, func() (bool, error)) error {
				ran = true
				return nil
			}})
			require.Error(t, err)
			assert.False(t, prepared)
			assert.False(t, ran, "Prepare ran")
			requireNotLoaded(t, a, victim.id)
			assert.Zero(t, hooks.calls.Load(), "a load ran")
		})
	}
}

// A push of a stored space whose load is in flight joins that load: the
// load is not cancelled, the push returns once the load ends, and the
// peer needs no advertisement.
func TestSpacePush_JoinsTheLoadOfAStoredSpace(t *testing.T) {
	ctx := context.Background()
	a := newOfflineApp(t)
	sp := deriveTestSpace(t, a, "test.sections.push.stored.loading", false)
	sp.store(t, a)
	gate := newFirstLoadGate(a)

	got := goGet(ctx, a, sp.id)
	load := recv(t, gate.held, "the load")
	pctx, cancel := context.WithTimeout(peer.CtxWithPeerId(ctx, "peer.stranger"), waitTimeout)
	defer cancel()
	pushed := goErr(func() error {
		_, err := a.sync.SpacePush(pctx, sp.pushRequest())
		return err
	})
	requireBlocked(t, pushed, "a push of a space whose load is in flight")
	require.NoError(t, load.Err(), "the push cancelled the load")

	close(gate.release)
	require.NoError(t, recv(t, pushed, "the push"))
	r := recv(t, got, "the Get")
	require.NoError(t, r.err)
	h, ok := a.PeekSpace(sp.id)
	require.True(t, ok)
	assert.Same(t, h, r.h)
	assert.EqualValues(t, 2, gate.asks.Load(), "one load, and the push")
}

// A push of a space whose storage is what a killed create left, from a
// peer that did not advertise the space, builds nothing: the load
// removes the leftover and the push fails.
func TestSpacePush_LeftoverOfAKilledCreateBuildsNothing(t *testing.T) {
	for _, mode := range []string{"opened", killAtCommit} {
		t.Run(mode, func(t *testing.T) {
			a := newOfflineApp(t)
			hooks := &switchHooks{}
			a.SetSpaceHooks(hooks)
			sp := deriveTestSpace(t, a, "test.sections.push.husk."+mode, false)
			if mode == "opened" {
				makeOpenedHusk(t, a.storage.dbPath(sp.id), a.storage.anyStoreConfig())
			} else {
				killedCreate(t, a.storage, sp.id, mode)
			}
			require.True(t, a.SpaceExists(sp.id))

			ctx, cancel := context.WithTimeout(peer.CtxWithPeerId(context.Background(), "peer.stranger"), waitTimeout)
			defer cancel()
			_, err := a.sync.SpacePush(ctx, sp.pushRequest())
			require.ErrorIs(t, err, spacesyncproto.ErrUnexpected)
			requireNotLoaded(t, a, sp.id)
		})
	}
}

// TestSpacePush_RefusedInItsSectionBuildsNothing checks that a push
// admitted before it waits behind a section of its space builds nothing
// when admission refuses by the time its own section runs: no storage
// file, nothing loaded.
func TestSpacePush_RefusedInItsSectionBuildsNothing(t *testing.T) {
	const peerId = "peer.pusher"
	a := newOfflineApp(t)
	hooks := &switchHooks{}
	a.SetSpaceHooks(hooks)
	sp := deriveTestSpace(t, a, "test.sections.push.refused", false)
	a.PeerStore().UpdateLocalPeer(peerId, []string{sp.id})
	ctx, cancel := context.WithTimeout(peer.CtxWithPeerId(context.Background(), peerId), waitTimeout)
	defer cancel()

	var pushed <-chan error
	require.NoError(t, a.WithSpaceClosed(context.Background(), sp.id, func(context.Context) error {
		pushed = goErr(func() error {
			_, err := a.sync.SpacePush(ctx, sp.pushRequest())
			return err
		})
		require.Eventually(t, func() bool { return hooks.calls.Load() == 1 }, waitTimeout, time.Millisecond, "the push's admission")
		// The space is deleted while the push waits for the section.
		hooks.refuse(errRefused)
		return nil
	}))
	require.ErrorIs(t, recv(t, pushed, "the push"), spacesyncproto.ErrUnexpected)
	requireNotLoaded(t, a, sp.id)
	assert.EqualValues(t, 2, hooks.calls.Load(), "the push, then its section")
}

// TestSpacePush_ZeroByteFileTakesThePayload checks that a push over a
// 0-byte store file, which holds no space, builds the storage from its
// payload and loads it.
func TestSpacePush_ZeroByteFileTakesThePayload(t *testing.T) {
	const peerId = "peer.pusher"
	a := newOfflineApp(t)
	newTestHooks(a, nil)
	sp := deriveTestSpace(t, a, "test.sections.push.zerobyte", false)
	require.NoError(t, os.MkdirAll(a.storage.root, 0o755))
	require.NoError(t, os.WriteFile(a.storage.dbPath(sp.id), nil, 0o600))
	require.True(t, a.SpaceExists(sp.id))
	a.PeerStore().UpdateLocalPeer(peerId, []string{sp.id})
	ctx, cancel := context.WithTimeout(peer.CtxWithPeerId(context.Background(), peerId), waitTimeout)
	defer cancel()

	_, err := a.sync.SpacePush(ctx, sp.pushRequest())
	require.NoError(t, err)
	requireLoaded(t, a, sp.id)
	h, ok := a.PeekSpace(sp.id)
	require.True(t, ok)
	requireSpace(t, h.Inner().Storage(), idsOf(sp.create))
}

// firstLoadGate admits every load and holds the first one in admission
// until release, or until the load's ctx ends. The first load is
// refused with err when err is set before release.
type firstLoadGate struct {
	admitFunc
	err     error
	held    chan context.Context
	release chan struct{}
	asks    atomic.Int32
	taken   atomic.Bool
}

// newFirstLoadGate wires a firstLoadGate into a.
func newFirstLoadGate(a *App) *firstLoadGate {
	g := &firstLoadGate{held: make(chan context.Context, 1), release: make(chan struct{})}
	g.admitFunc = func(ctx context.Context, _ string) error {
		g.asks.Add(1)
		if !g.taken.CompareAndSwap(false, true) {
			return nil
		}
		g.held <- ctx
		select {
		case <-g.release:
			return g.err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	a.SetSpaceHooks(g)
	return g
}
