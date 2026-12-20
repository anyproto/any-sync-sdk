package anysyncx

import (
	"context"
	"crypto/rand"
	"sync"
	"testing"
	"time"

	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/treechangeproto"
	"github.com/anyproto/any-sync/commonspace/object/tree/treestorage"
	"github.com/anyproto/any-sync/commonspace/objecttreebuilder"
	"github.com/anyproto/any-sync/commonspace/sync/objectsync/objectmessages"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/config"
)

func peerIdOf(t *testing.T, ctx context.Context) string {
	t.Helper()
	id, err := peer.CtxPeerId(ctx)
	require.NoError(t, err)
	return id
}

// queueingSpace queues a head update with the ctx it was given and
// returns, as the commonspace does; a worker handles it later under that
// ctx.
type queueingSpace struct {
	commonspace.Space
	id     string
	queued chan context.Context
}

func (s *queueingSpace) Id() string { return s.id }

func (s *queueingSpace) HandleMessage(ctx context.Context, _ *objectmessages.HeadUpdate) error {
	s.queued <- ctx
	return nil
}

// A head update the space queues is handled after the stream handler
// returns: its ctx outlives the call.
func TestStreamHandler_QueuedHeadUpdateCtxOutlivesTheCall(t *testing.T) {
	h := newSpaceSyncHandler()
	sp := &queueingSpace{id: "space-a", queued: make(chan context.Context, 1)}
	publishSpace(h, sp)
	sh := newStreamHandler(h)

	hu := &objectmessages.HeadUpdate{Meta: objectmessages.ObjectMeta{SpaceId: "space-a", ObjectId: "obj"}}
	streamCtx := peer.CtxWithPeerId(context.Background(), "peer-1")
	require.NoError(t, sh.HandleMessage(streamCtx, "peer-1", hu))
	queuedCtx := <-sp.queued
	require.NoError(t, queuedCtx.Err(), "the queued head update's ctx")
	assert.Equal(t, "peer-1", peerIdOf(t, queuedCtx))
}

// buildHooks attaches a registry that builds each tree from the space's
// storage, as the upper layer does.
type buildHooks struct{}

func (buildHooks) Admit(context.Context, string) error { return nil }
func (buildHooks) Attach(_ context.Context, sp commonspace.Space) (SpaceAttachment, error) {
	return &buildAttachment{sp: sp, trees: map[string]objecttree.ObjectTree{}}, nil
}

type buildAttachment struct {
	sp    commonspace.Space
	mu    sync.Mutex
	trees map[string]objecttree.ObjectTree
}

func (b *buildAttachment) GetTree(ctx context.Context, treeId string) (objecttree.ObjectTree, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if t, ok := b.trees[treeId]; ok {
		return t, nil
	}
	t, err := b.sp.TreeBuilder().BuildTree(ctx, treeId, objecttreebuilder.BuildTreeOpts{})
	if err != nil {
		return nil, err
	}
	b.trees[treeId] = t
	return t, nil
}
func (*buildAttachment) HasTree(context.Context, string) (bool, error) { return true, nil }
func (*buildAttachment) PutTree(context.Context, treestorage.TreeStorageCreatePayload) error {
	return nil
}
func (*buildAttachment) MarkTreeDeleted(context.Context, string) error { return nil }
func (*buildAttachment) DeleteTree(context.Context, string) error      { return nil }
func (*buildAttachment) ShouldPullTree(context.Context, string, *treechangeproto.RawTreeChangeWithId, []string) bool {
	return true
}
func (*buildAttachment) PullFirst(context.Context) []string           { return nil }
func (*buildAttachment) PullFirstTypes() []string                     { return nil }
func (*buildAttachment) ReleaseTree(string)                           {}
func (*buildAttachment) Start(context.Context, context.Context) error { return nil }
func (*buildAttachment) Close() error                                 { return nil }

func newOfflineAppWith(t *testing.T, p *testSeedProvider) *App {
	t.Helper()
	off := false
	a, err := New(context.Background(), config.Config{
		Storage: config.Storage{DataDir: t.TempDir(), Topology: config.StorageShared},
		Network: config.Network{NodeConfYAML: offlineNodeConf},
		P2P:     config.P2P{Enabled: &off},
	}, p)
	require.NoError(t, err)
	t.Cleanup(func() { _ = a.Close(context.Background()) })
	return a
}

// A change a peer pushes on the stream for a loaded space is applied.
func TestStreamHandler_PushedHeadUpdateApplies(t *testing.T) {
	ctx := context.Background()
	prov := newTestSeedProvider(t)
	a := newOfflineAppWith(t, prov)
	b := newOfflineAppWith(t, prov)
	a.SetSpaceHooks(buildHooks{})
	b.SetSpaceHooks(buildHooks{})
	spA := deriveTestSpace(t, a, "stream.push", true)
	spB := deriveTestSpace(t, b, "stream.push", true)
	require.Equal(t, spA.id, spB.id)

	hA, err := a.GetSpace(spA.armed(ctx), spA.id)
	require.NoError(t, err)
	hB, err := b.GetSpace(spB.armed(ctx), spB.id)
	require.NoError(t, err)

	seed := make([]byte, 32)
	_, _ = rand.Read(seed)
	key := a.AccountKeys().SignKey
	payload, err := hB.Inner().TreeBuilder().CreateTree(ctx, objecttree.ObjectTreeCreatePayload{
		PrivKey: key, ChangeType: "push", SpaceId: spA.id, IsEncrypted: true, Seed: seed, Timestamp: time.Now().Unix(),
	})
	require.NoError(t, err)
	treeB, err := hB.Inner().TreeBuilder().PutTree(ctx, payload, nil)
	require.NoError(t, err)
	_, err = hA.Inner().TreeBuilder().PutTree(ctx, payload, nil)
	require.NoError(t, err)

	treeB.Lock()
	res, err := treeB.AddContent(ctx, objecttree.SignableChangeContent{Data: []byte("x"), Key: key, ShouldBeEncrypted: true, DataType: "push"})
	treeB.Unlock()
	require.NoError(t, err)
	require.Len(t, res.Added, 1)

	msg := treechangeproto.WrapHeadUpdate(&treechangeproto.TreeHeadUpdate{
		Heads:   res.Heads,
		Changes: res.RawChanges(),
	}, payload.RootRawChange)
	raw, err := msg.MarshalVT()
	require.NoError(t, err)
	hu := &objectmessages.HeadUpdate{Meta: objectmessages.ObjectMeta{SpaceId: spA.id, ObjectId: treeB.Id()}, Bytes: raw}

	sh := newStreamHandler(a.sync)
	streamCtx := peer.CtxWithPeerId(context.Background(), "peer-b")
	require.NoError(t, sh.HandleMessage(streamCtx, "peer-b", hu))

	require.Eventually(t, func() bool {
		e, err := hA.Inner().Storage().HeadStorage().GetEntry(ctx, treeB.Id())
		return err == nil && len(e.Heads) == 1 && e.Heads[0] == res.Heads[0]
	}, 5*time.Second, 20*time.Millisecond, "the pushed change never reached the space's storage")
}
