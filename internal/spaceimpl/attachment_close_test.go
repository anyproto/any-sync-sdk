package spaceimpl

import (
	"context"
	"fmt"
	"maps"
	"sync"
	"testing"

	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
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

// TestAttachmentClose_UndrainedSpaceSavesNoWatermark checks that at
// Service close a space whose runtime gave up waiting for a call inside
// saves no catch-up watermark, and a drained space saves one.
func TestAttachmentClose_UndrainedSpaceSavesNoWatermark(t *testing.T) {
	e := newLifecycleEnv(t, "close-undrained")
	held := e.addSpace(t, techspace.SpaceIndexRecord{})
	drained := e.addSpace(t, techspace.SpaceIndexRecord{})
	e.load(t, held)
	e.load(t, drained)
	var (
		mu    sync.Mutex
		saved []string
	)
	e.s.SetOnWatermark(func(spaceId string, _ spacestorage.SpaceStorage) {
		mu.Lock()
		saved = append(saved, spaceId)
		mu.Unlock()
	})

	// A call inside the space that does not see the close.
	inside, released := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(released) })
	defer release()
	call := goCall(func() (bool, error) {
		return e.s.app.WithSpaceOpen(context.Background(), held, func() error {
			close(inside)
			<-released
			return nil
		})
	})
	recv(t, inside, "the call inside the space")
	require.NoError(t, e.closeService())
	release()
	r := recv(t, call, "the call")
	require.NoError(t, r.err)
	require.True(t, r.v, "the call ran inside the space")

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{drained}, saved)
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

// A space's store finishes at its open the definition rebuilds a previous
// run left listed, before the space is handed out.
func TestAttachment_OpenFinishesListedDefinitionRebuilds(t *testing.T) {
	e := newLifecycleEnv(t, "resume-definitions")
	id := e.addSpace(t, techspace.SpaceIndexRecord{})
	sp, _ := e.load(t, id)
	typeId, _ := seedObject(t, e.ctx, sp)
	meta, err := e.s.db.Collection(e.ctx, crdt.MetaCollectionName)
	require.NoError(t, err)
	require.NoError(t, crdt.AddRebuildingDefinition(e.ctx, meta, id, typeId))
	require.NoError(t, e.s.Evict(e.ctx, id))

	e.load(t, id)
	listed, err := crdt.LoadRebuildingDefinitions(e.ctx, meta, id)
	require.NoError(t, err)
	assert.Empty(t, listed)
}
