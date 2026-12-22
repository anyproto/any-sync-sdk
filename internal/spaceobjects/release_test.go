package spaceobjects

import (
	"context"
	"maps"
	"sync"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-sync/app/ocache2"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/synctree/updatelistener"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/schema"
	"github.com/anyproto/any-sync-sdk/space"
)

// releaseObjects loads the Objects of a release test and counts their
// loads and closes by id.
type releaseObjects struct {
	db     anystore.DB
	known  map[string]bool
	mu     sync.Mutex
	trees  map[string]*closableStubTree
	loads  map[string]int
	closes map[string]int
}

// load builds a new Object for a known id.
func (r *releaseObjects) load(ctx context.Context, id string) (*object.Object, error) {
	r.mu.Lock()
	r.loads[id]++
	r.mu.Unlock()
	if !r.known[id] {
		return nil, space.ErrObjectNotFound
	}
	ctrl, err := crdt.NewController(ctx, id, r.db, crdt.HandlerReg{Name: "blocks", Handler: &crdt.DefaultHandler{}, Schema: schema.Dataset{Dynamic: true}})
	if err != nil {
		return nil, err
	}
	tree := &closableStubTree{stubTree{id: id}}
	r.mu.Lock()
	r.trees[id] = tree
	r.mu.Unlock()
	return object.New(object.Config{SpaceId: "spaceA", Controller: ctrl, OnClose: func() {
		r.mu.Lock()
		r.closes[id]++
		r.mu.Unlock()
	}}, func(updatelistener.UpdateListener) (objecttree.ObjectTree, error) { return tree, nil })
}

// setBusy locks or unlocks the tree of id's loaded Object: an Object
// declines TryClose while a handler holds its tree locked.
func (r *releaseObjects) setBusy(id string, busy bool) {
	r.mu.Lock()
	tree := r.trees[id]
	r.mu.Unlock()
	if busy {
		tree.Lock()
	} else {
		tree.Unlock()
	}
}

func (r *releaseObjects) closed(id string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.closes[id]
}

func (r *releaseObjects) loadCounts() map[string]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return maps.Clone(r.loads)
}

// releaseStore is a Store whose cache holds an Object for each of ids.
func releaseStore(t *testing.T, ids ...string) (*Store, *releaseObjects) {
	db, err := anystore.Open(t.Context(), t.TempDir()+"/test.db", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	objs := &releaseObjects{
		db:     db,
		known:  map[string]bool{},
		trees:  map[string]*closableStubTree{},
		loads:  map[string]int{},
		closes: map[string]int{},
	}
	s := &Store{cache: stubCache(objs.load)}
	t.Cleanup(func() {
		s.stopRelease()
		_ = s.cache.Close(context.Background())
	})
	for _, id := range ids {
		objs.known[id] = true
		_, err := s.cache.Get(t.Context(), id, loadInput{})
		require.NoError(t, err)
	}
	return s, objs
}

// setReleased sets an id's release state as the loop would find it.
func setReleased(s *Store, id string, r releasedObject) {
	s.releaseMu.Lock()
	defer s.releaseMu.Unlock()
	if s.released == nil {
		s.released = map[string]releasedObject{}
	}
	s.released[id] = r
}

// A released Object closes once it has gone releaseIdle without a Get,
// and a Get restarts the wait. One whose tree is locked declines and is
// tried again. A load within releaseKeep of the close is released once
// more, and a load after that is not; an id the cache does not hold is
// not loaded.
func TestStoreRelease(t *testing.T) {
	s, objs := releaseStore(t, "idle", "busy", "held")
	objs.setBusy("busy", true)
	t0 := time.Now().Add(-time.Hour)
	for _, id := range []string{"idle", "busy", "held", "absent"} {
		setReleased(s, id, releasedObject{last: t0})
	}

	require.True(t, s.sweepReleased(t0.Add(releaseIdle-time.Millisecond)))
	for _, id := range []string{"idle", "busy", "held"} {
		require.Zero(t, objs.closed(id), id)
	}

	s.touchReleased("held")
	now := time.Now()
	require.True(t, s.sweepReleased(now))
	require.Equal(t, 1, objs.closed("idle"))
	_, err := s.cache.Pick(t.Context(), "idle")
	require.ErrorIs(t, err, ocache2.ErrMissing)
	require.Zero(t, objs.closed("busy"))
	_, err = s.cache.Pick(t.Context(), "busy")
	require.NoError(t, err)
	require.Zero(t, objs.closed("held"))

	_, err = s.cache.Get(t.Context(), "idle", loadInput{})
	require.NoError(t, err)
	s.touchReleased("idle")
	objs.setBusy("busy", false)
	later := time.Now().Add(releaseIdle)
	require.True(t, s.sweepReleased(later))
	require.Equal(t, 2, objs.closed("idle"), "the reload is released once more")
	require.Equal(t, 1, objs.closed("busy"))
	require.Equal(t, 1, objs.closed("held"))
	require.ElementsMatch(t, []string{"busy", "held", "absent"}, releasedIds(s))

	_, err = s.cache.Get(t.Context(), "idle", loadInput{})
	require.NoError(t, err)
	s.touchReleased("idle")
	require.False(t, s.sweepReleased(later.Add(releaseKeep)))
	require.Nil(t, s.released)
	require.Equal(t, 2, objs.closed("idle"), "a second reload stays")
	require.Equal(t, map[string]int{"idle": 3, "busy": 1, "held": 1}, objs.loadCounts())
}

// Release starts the loop that closes released Objects; it ends once no
// id is released, and a Release after that starts it again. Once the
// store stops it, a Release is dropped. The spaceIndex is never
// released.
func TestStoreReleaseLoop(t *testing.T) {
	s, objs := releaseStore(t, "a", "index")
	s.spaceIndexObjId = "index"

	s.Release("index")
	require.False(t, releaseRunning(s))
	require.Empty(t, releasedIds(s))

	s.Release("a")
	require.True(t, releaseRunning(s))
	setReleased(s, "a", releasedObject{last: time.Now().Add(-releaseIdle)})
	require.Eventually(t, func() bool { return objs.closed("a") == 1 }, 5*releaseTick, 10*time.Millisecond)
	setReleased(s, "a", releasedObject{closed: time.Now().Add(-releaseKeep)})
	require.Eventually(t, func() bool { return !releaseRunning(s) }, 5*releaseTick, 10*time.Millisecond)
	require.Empty(t, releasedIds(s))

	s.Release("a")
	require.True(t, releaseRunning(s))
	s.stopRelease()
	s.Release("b")
	require.ElementsMatch(t, []string{"a"}, releasedIds(s))
	setReleased(s, "a", releasedObject{last: time.Now().Add(-releaseIdle)})
	require.False(t, s.sweepReleased(time.Now()), "a stopped store sweeps nothing")
	require.Equal(t, 1, objs.closed("a"))
}

// Store.Get restarts a released Object's wait, and Store.Close stops the
// release loop.
func TestStoreReleaseGetAndClose(t *testing.T) {
	s := NewStore(StoreConfig{SpaceId: "spaceA"})
	_ = s.cache.Close(context.Background())
	s.cache = stubCache(func(context.Context, string) (*object.Object, error) { return &object.Object{}, nil })

	s.Release("a")
	setReleased(s, "a", releasedObject{last: time.Now().Add(-time.Hour)})
	before := time.Now()
	_, err := s.Get(t.Context(), "a")
	require.NoError(t, err)
	s.releaseMu.Lock()
	last := s.released["a"].last
	s.releaseMu.Unlock()
	require.False(t, last.Before(before))

	require.NoError(t, s.Close())
	s.Release("b")
	require.ElementsMatch(t, []string{"a"}, releasedIds(s))
}

func releasedIds(s *Store) []string {
	s.releaseMu.Lock()
	defer s.releaseMu.Unlock()
	ids := make([]string, 0, len(s.released))
	for id := range s.released {
		ids = append(ids, id)
	}
	return ids
}

func releaseRunning(s *Store) bool {
	s.releaseMu.Lock()
	defer s.releaseMu.Unlock()
	return s.releaseRunning
}
