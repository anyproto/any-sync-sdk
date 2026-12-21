package anysyncx

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The head-sync a kick runs on each space it picked, a p2p kick
// (SyncSpaces) and the resync on a stream reopen alike, is a call into
// the space's runtime: the runtime's close waits for it and its ctx ends
// with the runtime. A runtime that starts to close after the kick picked
// it, and one that is not published, are not synced.
func TestSyncKick_HeadSyncRunsInTheRuntime(t *testing.T) {
	for _, tc := range []struct {
		name string
		kick func(h *spaceSyncHandler, spaceIds []string)
	}{
		{name: "p2p kick", kick: func(h *spaceSyncHandler, spaceIds []string) { h.SyncSpaces(spaceIds) }},
		{name: "resync", kick: func(h *spaceSyncHandler, _ []string) { newStreamHandler(h).kickResync() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newSpaceSyncHandler()
			spaces := []*gatedSyncSpace{newGatedSyncSpace(t, "space-a"), newGatedSyncSpace(t, "space-b")}
			rts := map[*gatedSyncSpace]*spaceRuntime{}
			for _, sp := range spaces {
				rts[sp] = publishSpace(h, sp)
			}
			loading := newGatedSyncSpace(t, "space-loading")
			unpublished := newSpaceRuntime(nil, loading.id)
			t.Cleanup(unpublished.cancel)
			unpublished.cs = loading
			h.put(unpublished)

			tc.kick(h, []string{spaces[0].id, spaces[1].id, loading.id})
			in, next := firstEntered(t, spaces[0], spaces[1])
			closeRuntime(rts[next])

			sealed := make(chan struct{})
			go func() {
				rts[in].closing.Store(true)
				rts[in].seal()
				close(sealed)
			}()
			requireBlocked(t, sealed, "the close with the kick's head-sync inside")
			assert.False(t, in.returned.Load())
			rts[in].cancel()
			recv(t, sealed, "the close once the head-sync's ctx ended")
			assert.True(t, in.returned.Load())

			requireBlocked(t, next.entered, "the head-sync of a runtime closed after the kick picked it")
			requireBlocked(t, loading.entered, "the head-sync of a runtime not published")
		})
	}
}

// newGatedSyncSpace is a gatedSyncSpace the test's cleanup releases.
func newGatedSyncSpace(t *testing.T, id string) *gatedSyncSpace {
	t.Helper()
	sp := &gatedSyncSpace{id: id, entered: make(chan struct{}, 1), release: make(chan struct{})}
	t.Cleanup(func() { close(sp.release) })
	return sp
}

// firstEntered returns the space whose head-sync starts first, and the
// other one.
func firstEntered(t *testing.T, a, b *gatedSyncSpace) (first, other *gatedSyncSpace) {
	t.Helper()
	select {
	case <-a.entered:
		return a, b
	case <-b.entered:
		return b, a
	case <-time.After(waitTimeout):
		require.FailNow(t, "no head-sync started")
		return nil, nil
	}
}

// closeRuntime starts rt's close the way spaceRuntime.close does: rt is
// marked closing, its ctx ends and new calls are refused.
func closeRuntime(rt *spaceRuntime) {
	rt.closing.Store(true)
	rt.cancel()
	rt.seal()
}
