package spaceobjects

import (
	"context"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anyproto/any-sync/app/ocache2"
	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/treestorage"
	"github.com/anyproto/any-sync/commonspace/objecttreebuilder"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/object"
)

// stubCache is an object cache over load, with no idle eviction.
func stubCache(load func(ctx context.Context, id string) (*object.Object, error)) *objectCache {
	return ocache2.New(func(ctx context.Context, id string, _ loadInput) (*object.Object, error) {
		return load(ctx, id)
	}, ocache2.Options{})
}

// TestGet_LoadOpensTreeWithCallersPeer checks that the peer a Get's ctx
// names is the one the tree open of its load sees, and that a Get whose
// ctx names none opens with none.
func TestGet_LoadOpensTreeWithCallersPeer(t *testing.T) {
	env := newLoadEnv(t, "a")
	w := env.open(t, "writer", 1)
	objectId, _ := w.createWithHistory(1)
	w.close()

	b := &peerTreeBuilder{}
	st, _ := storeOver{db: "reader", space: peerTreeSpace{Space: env.space(t), b: b}, version: 1}.open(t, env)

	_, err := st.Get(peer.CtxWithPeerId(env.ctx, "peerA"), objectId)
	require.ErrorIs(t, err, treestorage.ErrUnknownTreeId)
	_, err = st.Get(env.ctx, objectId)
	require.ErrorIs(t, err, treestorage.ErrUnknownTreeId)
	assert.Equal(t, []string{"peerA", ""}, b.asked())
}

// TestGet_RemoteLoadIsBounded checks that the load of a tree the
// storage does not hold ends on its own when the peer never answers,
// whatever its callers wait for, and that the next load asks its own
// peer. A stored tree loads without the bound.
func TestGet_RemoteLoadIsBounded(t *testing.T) {
	env := newLoadEnv(t, "a")
	w := env.open(t, "writer", 1)
	stored, _ := w.createWithHistory(1)
	w.close()
	prev := remoteLoadTimeout
	remoteLoadTimeout = 100 * time.Millisecond
	t.Cleanup(func() { remoteLoadTimeout = prev })

	b := &peerTreeBuilder{silent: "silent", release: make(chan struct{})}
	st, _ := storeOver{db: "reader", space: peerTreeSpace{Space: env.space(t), b: b}, version: 1}.open(t, env)
	silent := peer.CtxWithPeerId(env.ctx, "silent")

	get := func(objectId string) <-chan error {
		ch := make(chan error, 1)
		go func() {
			_, err := st.Get(silent, objectId)
			ch <- err
		}()
		return ch
	}
	require.ErrorIs(t, requireRecv(t, get("missingTree"), "the missing tree's load"), context.DeadlineExceeded)
	_, err := st.Get(peer.CtxWithPeerId(env.ctx, "peerB"), "missingTree")
	require.ErrorIs(t, err, treestorage.ErrUnknownTreeId)
	assert.Equal(t, []string{"silent", "peerB"}, b.asked())

	got := get(stored)
	select {
	case err := <-got:
		require.FailNow(t, "the load of a stored tree was cut short", "%v", err)
	case <-time.After(5 * remoteLoadTimeout):
	}
	close(b.release)
	require.ErrorIs(t, requireRecv(t, got, "the stored tree's load"), treestorage.ErrUnknownTreeId)
}

// TestGet_CancelledCallerLeavesTheLoadToTheOthers checks that a caller
// whose ctx ends leaves alone: the load goes on for the caller that
// still waits, and runs once.
func TestGet_CancelledCallerLeavesTheLoadToTheOthers(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var loads atomic.Int32
	st, obj := payloadStore(t, func(loadInput) error {
		if loads.Add(1) == 1 {
			close(entered)
		}
		<-release
		return nil
	})
	type result struct {
		obj any
		err error
	}
	get := func(ctx context.Context) <-chan result {
		ch := make(chan result, 1)
		go func() {
			got, err := st.Get(ctx, "obj")
			ch <- result{got, err}
		}()
		return ch
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first := get(ctx)
	requireRecv(t, entered, "the load")
	second := get(context.Background())
	buf := make([]byte, 4<<20)
	require.Eventually(t, func() bool {
		stacks := string(buf[:runtime.Stack(buf, true)])
		return strings.Count(stacks, "ocache2.(*Cache[...]).waitFlight(") >= 2
	}, 10*time.Second, time.Millisecond, "both callers wait on the load")

	cancel()
	require.ErrorIs(t, requireRecv(t, first, "the cancelled caller").err, context.Canceled)
	close(release)
	r := requireRecv(t, second, "the other caller")
	require.NoError(t, r.err)
	assert.Same(t, obj, r.obj)
	assert.EqualValues(t, 1, loads.Load())
}

// peerTreeSpace is a space whose tree builds go to b.
type peerTreeSpace struct {
	commonspace.Space
	b *peerTreeBuilder
}

func (s peerTreeSpace) TreeBuilder() objecttreebuilder.TreeBuilder { return s.b }

// peerTreeBuilder records the peer the ctx of every tree build names
// and fails the build as a missing tree. A build for the silent peer
// first waits for release or the end of its ctx.
type peerTreeBuilder struct {
	objecttreebuilder.TreeBuilder
	silent  string
	release chan struct{}
	mu      sync.Mutex
	peers   []string
}

func (b *peerTreeBuilder) BuildTree(ctx context.Context, _ string, _ objecttreebuilder.BuildTreeOpts) (objecttree.ObjectTree, error) {
	id, _ := peer.CtxPeerId(ctx)
	b.mu.Lock()
	b.peers = append(b.peers, id)
	b.mu.Unlock()
	if id != "" && id == b.silent {
		select {
		case <-b.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return nil, treestorage.ErrUnknownTreeId
}

// asked returns the peers of the builds so far.
func (b *peerTreeBuilder) asked() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.peers)
}
