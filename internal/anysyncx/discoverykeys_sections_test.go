package anysyncx

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A batch asked while one of its spaces loads answers the idle space at
// once and leaves the loading one out, without cancelling the load and
// without remembering it as failed: once the load ends its key comes.
func TestDiscoveryKeys_BusySpaceIsLeftOut(t *testing.T) {
	ctx := context.Background()
	a := newOfflineApp(t)
	loading := deriveTestSpace(t, a, "test.sections.keys.loading", true)
	idle := deriveTestSpace(t, a, "test.sections.keys.idle", true)
	loading.store(t, a)
	idle.store(t, a)
	want := map[string][]byte{loading.id: deriveKey(t, a, loading.id), idle.id: deriveKey(t, a, idle.id)}
	newAnnouncements(a, loading.id)
	gate := newFirstLoadGate(a)

	got := goGet(ctx, a, loading.id)
	load := recv(t, gate.held, "the load")
	caller, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	keys := a.discoveryKeys.DiscoveryKeys(caller, []string{loading.id, idle.id})
	require.NoError(t, caller.Err(), "the batch waited for the load")
	assert.Equal(t, map[string][]byte{idle.id: want[idle.id]}, keys)
	require.NoError(t, load.Err(), "the lookup cancelled the load")

	close(gate.release)
	require.NoError(t, recv(t, got, "the Get").err)
	assert.Equal(t, want, a.discoveryKeys.DiscoveryKeys(ctx, []string{loading.id, idle.id}))
}

// The end of a load whose key a lookup left out announces one storage
// set change, at a moment the key reads through the loaded runtime. A
// load whose key nobody asked for announces nothing.
func TestDiscoveryKeys_LeftOutKeyIsAnnouncedWhenTheLoadEnds(t *testing.T) {
	ctx := context.Background()
	a := newOfflineApp(t)
	asked := deriveTestSpace(t, a, "test.sections.keys.asked", true)
	unasked := deriveTestSpace(t, a, "test.sections.keys.unasked", true)
	asked.store(t, a)
	unasked.store(t, a)
	want := deriveKey(t, a, asked.id)
	announced := newAnnouncements(a, asked.id)
	gate := newFirstLoadGate(a)

	got := goGet(ctx, a, asked.id)
	recv(t, gate.held, "the load")
	assert.Empty(t, a.discoveryKeys.DiscoveryKeys(ctx, []string{asked.id}))
	assert.Empty(t, announced.keys(), "announced during the load")
	close(gate.release)
	require.NoError(t, recv(t, got, "the Get").err)
	assert.Equal(t, [][]byte{want}, announced.keys())

	_, err := a.GetSpace(ctx, unasked.id)
	require.NoError(t, err)
	assert.Len(t, announced.keys(), 1, "a load nobody asked a key of announced")
}

// A failed load announces nothing; the next load, which succeeds,
// announces the key left out during the failed one.
func TestDiscoveryKeys_FailedLoadAnnouncesNothing(t *testing.T) {
	ctx := context.Background()
	errLoad := errors.New("test: load refused")
	a := newOfflineApp(t)
	sp := deriveTestSpace(t, a, "test.sections.keys.failed", true)
	sp.store(t, a)
	want := deriveKey(t, a, sp.id)
	announced := newAnnouncements(a, sp.id)
	gate := newFirstLoadGate(a)
	gate.err = errLoad

	got := goGet(ctx, a, sp.id)
	recv(t, gate.held, "the load")
	assert.Empty(t, a.discoveryKeys.DiscoveryKeys(ctx, []string{sp.id}))
	close(gate.release)
	require.ErrorIs(t, recv(t, got, "the failed Get").err, errLoad)
	assert.Empty(t, announced.keys(), "a failed load announced")

	_, err := a.GetSpace(ctx, sp.id)
	require.NoError(t, err)
	assert.Equal(t, [][]byte{want}, announced.keys())
}

// LoadSeeded of a new space announces a storage set change at a moment
// the new space's key reads.
func TestDiscoveryKeys_SeededCreateAnnouncesTheKey(t *testing.T) {
	ctx := context.Background()
	a := newOfflineApp(t)
	sp := deriveTestSpace(t, a, "test.sections.keys.seeded", true)
	announced := newAnnouncements(a, sp.id)

	_, err := sp.load(ctx, a)
	require.NoError(t, err)
	assert.Contains(t, announced.keys(), deriveKey(t, a, sp.id))
}

// A lookup whose caller's ctx has ended remembers no failure.
func TestDiscoveryKeys_EndedCtxCachesNothing(t *testing.T) {
	ctx := context.Background()
	a := newOfflineApp(t)
	sp := deriveTestSpace(t, a, "test.sections.keys.ended", true)
	sp.store(t, a)
	want := deriveKey(t, a, sp.id)

	ended, cancel := context.WithCancel(ctx)
	cancel()
	assert.Empty(t, a.discoveryKeys.DiscoveryKeys(ended, []string{sp.id}))
	assert.Equal(t, map[string][]byte{sp.id: want}, a.discoveryKeys.DiscoveryKeys(ctx, []string{sp.id}))
}

// announcements records, for each storage set change, the discovery key
// of one space read from the change's notification.
type announcements struct {
	a    *App
	id   string
	read [][]byte
	mu   sync.Mutex
}

// newAnnouncements replaces a's set-change notification with one that
// records id's key.
func newAnnouncements(a *App, id string) *announcements {
	n := &announcements{a: a, id: id}
	a.storage.SetOnSetChange(n.record)
	return n
}

func (n *announcements) record() {
	key := n.a.discoveryKeys.DiscoveryKeys(context.Background(), []string{n.id})[n.id]
	n.mu.Lock()
	n.read = append(n.read, key)
	n.mu.Unlock()
}

// keys returns the key read at each notification, nil where it was
// absent.
func (n *announcements) keys() [][]byte {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.read)
}

// deriveKey derives id's discovery key, bypassing the key cache.
func deriveKey(t *testing.T, a *App, id string) []byte {
	t.Helper()
	key, err := a.discoveryKeys.derive(context.Background(), id)
	require.NoError(t, err)
	require.NotEmpty(t, key)
	return key
}
