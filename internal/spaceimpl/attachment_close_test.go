package spaceimpl

import (
	"context"
	"fmt"
	"maps"
	"sync"
	"testing"

	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/techspace"
	"github.com/anyproto/any-sync-sdk/space"
)

// The attachment's Close stops every watcher of the space while the
// space's Store is still open, and closes the Store after them.
func TestAttachmentClose_StopsEveryWatcherWhileTheStoreIsOpen(t *testing.T) {
	e := newLifecycleEnv(t, "close-watchers")
	base := watcherGoroutines()
	_, peer, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	id := e.addSpace(t, techspace.SpaceIndexRecord{OneToOnePeer: peer.Account()})
	sp, a := e.load(t, id)
	defer sp.Members().Subscribe(func(space.MemberEvent) {})()
	requireWatchers(t, base, spaceWatchers)

	stops := probeStops(e.ctx, a)
	require.NoError(t, e.s.Evict(e.ctx, id))
	e.requireNotLoaded(t, id)
	assert.True(t, storeClosed(e.ctx, a.store, a.indexId), "Close closes the Store")
	assert.Equal(t, map[string]bool{
		"*spaceimpl.spaceIndexWatcher":   true,
		"*spaceimpl.accountMirror":       true,
		"*spaceimpl.aclMirrorWatcher":    true,
		"*spaceimpl.oneToOneKeysWatcher": true,
		"*spaceimpl.memberWatcher":       true,
	}, stops.storeOpen(), "each watcher's stop, and whether the Store was open when it began")
}

// stopLog records, per watcher type, whether the Store was open when the
// watcher's stop began.
type stopLog struct {
	mu   sync.Mutex
	open map[string]bool
}

func (l *stopLog) add(name string, open bool) {
	l.mu.Lock()
	l.open[name] = open
	l.mu.Unlock()
}

func (l *stopLog) storeOpen() map[string]bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return maps.Clone(l.open)
}

// probedStop is a watcher whose stop first records whether the Store is
// open.
type probedStop struct {
	stopper
	log  *stopLog
	open func() bool
}

func (p probedStop) stop() {
	p.log.add(fmt.Sprintf("%T", p.stopper), p.open())
	p.stopper.stop()
}

// probeStops wraps every watcher a holds in a probedStop over a's Store.
func probeStops(ctx context.Context, a *spaceAttachment) *stopLog {
	l := &stopLog{open: map[string]bool{}}
	open := func() bool { return !storeClosed(ctx, a.store, a.indexId) }
	a.mu.Lock()
	defer a.mu.Unlock()
	for i, w := range a.watchers {
		a.watchers[i] = probedStop{stopper: w, log: l, open: open}
	}
	return l
}
