package spaceimpl

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/techspace"
)

// TestAclMirrorWatcherStop_LeavesNoRetryArmed checks that a mirror pass
// that fails while the watcher stops leaves no retry timer once stop
// returns.
func TestAclMirrorWatcherStop_LeavesNoRetryArmed(t *testing.T) {
	base, cancel := context.WithCancel(context.Background())
	defer cancel()
	// The pass stalls at its start; the tech space is not open, so it
	// fails.
	ctx := newStallCtx(base, "spaceimpl.(*aclMirrorWatcher).mirror")
	defer ctx.release()
	w := &aclMirrorWatcher{
		s:      &Service{tsp: techspace.New(nil, nil)},
		id:     "bafyreiaclmirrorstop.1",
		a:      &spaceAttachment{},
		ctx:    ctx,
		cancel: cancel,
		kickCh: make(chan struct{}, 1),
		stopCh: make(chan struct{}),
	}
	w.wg.Add(1)
	w.start()
	w.kick()
	recv(t, ctx.stalled, "the mirror pass")

	stopped := goErr(func() error {
		w.stop()
		return nil
	})
	requireWaiting(t, "stop waits for the pass", "spaceimpl.(*aclMirrorWatcher).stop(", "sync.(*WaitGroup).Wait(")
	ctx.release()
	require.NoError(t, recv(t, stopped, "stop"))

	w.retryMu.Lock()
	defer w.retryMu.Unlock()
	assert.Nil(t, w.retryTimer, "a retry is armed after stop")
}
