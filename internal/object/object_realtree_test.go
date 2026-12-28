package object

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"

	anystore1 "github.com/anyproto/any-store"
	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-sync/commonspace/headsync/headstorage"
	"github.com/anyproto/any-sync/commonspace/object/accountdata"
	"github.com/anyproto/any-sync/commonspace/object/acl/list"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/synctree"
	"github.com/anyproto/any-sync/commonspace/object/tree/synctree/updatelistener"
	"github.com/anyproto/any-sync/commonspace/object/tree/treechangeproto"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/anyproto/any-sync/commonspace/sync/objectsync/objectmessages"
	"github.com/anyproto/any-sync/commonspace/sync/syncdeps"
	"github.com/anyproto/any-sync/commonspace/syncstatus"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/schema"
)

const realSpaceId = "space-real"

// realFixture is one object on a real any-sync sync tree: the object's
// tree storage, an author tree on its own storage that signs changes for
// it, and the SDK db its controllers live in.
type realFixture struct {
	t      *testing.T
	ctx    context.Context
	keys   *accountdata.AccountKeys
	acl    list.AclList
	root   *treechangeproto.RawTreeChangeWithId
	author objecttree.ObjectTree
	treeDB anystore1.DB
	heads  headstorage.HeadStorage
	addSeq *atomic.Uint64
	sdkDB  anystore.DB
	seqs   *crdt.ApplySeqAllocator
	raw    map[string]*treechangeproto.RawTreeChangeWithId
	recs   int
	// callbacks lists the listener callbacks the sync trees fired.
	callbacks []string
}

func newRealFixture(t *testing.T) *realFixture {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	keys, err := accountdata.NewRandom()
	require.NoError(t, err)
	acl, err := list.NewInMemoryDerivedAcl(realSpaceId, keys)
	require.NoError(t, err)
	seed := make([]byte, 32)
	_, err = rand.Read(seed)
	require.NoError(t, err)
	root, err := objecttree.CreateObjectTreeRoot(objecttree.ObjectTreeCreatePayload{
		PrivKey:    keys.SignKey,
		ChangeType: "test.object",
		SpaceId:    realSpaceId,
		Seed:       seed,
		Timestamp:  1700000000,
	}, acl)
	require.NoError(t, err)

	f := &realFixture{t: t, ctx: ctx, keys: keys, acl: acl, root: root, addSeq: &atomic.Uint64{},
		seqs: crdt.NewApplySeqAllocator(nil), raw: map[string]*treechangeproto.RawTreeChangeWithId{}}
	f.author = f.newAuthor()

	f.treeDB = openStore1(t, filepath.Join(dir, "tree.db"))
	changesColl, err := f.treeDB.Collection(ctx, objecttree.CollName)
	require.NoError(t, err)
	require.NoError(t, changesColl.EnsureIndex(ctx, anystore1.IndexInfo{
		Fields: []string{objecttree.TreeKey, objecttree.OrderKey},
		Unique: true,
	}))
	f.heads, err = headstorage.New(ctx, f.treeDB)
	require.NoError(t, err)
	_, err = objecttree.CreateStorage(ctx, root, f.heads, f.treeDB)
	require.NoError(t, err)
	require.NoError(t, spacestorage.EnsureAddSeqIndex(ctx, f.treeDB))

	f.sdkDB, err = anystore.Open(ctx, filepath.Join(dir, "sdk.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = f.sdkDB.Close() })
	return f
}

func openStore1(t *testing.T, path string) anystore1.DB {
	t.Helper()
	db, err := anystore1.Open(context.Background(), path, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

type addSeqSetter interface{ SetAddSeq(*atomic.Uint64) }

// storage opens a handle on the object's tree storage; every handle
// shares one AddSeq counter, as the space storage's do.
func (f *realFixture) storage() objecttree.Storage {
	st, err := objecttree.NewStorage(f.ctx, f.root.Id, f.heads, f.treeDB)
	require.NoError(f.t, err)
	st.(addSeqSetter).SetAddSeq(f.addSeq)
	return st
}

// newAuthor opens an author tree on the object's root, on its own
// storage: its changes reach the object only when stored or delivered.
func (f *realFixture) newAuthor() objecttree.ObjectTree {
	f.t.Helper()
	db := openStore1(f.t, filepath.Join(f.t.TempDir(), "author.db"))
	heads, err := headstorage.New(f.ctx, db)
	require.NoError(f.t, err)
	st, err := objecttree.CreateStorage(f.ctx, f.root, heads, db)
	require.NoError(f.t, err)
	st.(addSeqSetter).SetAddSeq(&atomic.Uint64{})
	tree, err := objecttree.BuildEmptyDataObjectTree(st, f.acl)
	require.NoError(f.t, err)
	return tree
}

// author1 signs ch on the main author tree and returns its change id.
func (f *realFixture) author1(ch crdt.Change) string {
	f.t.Helper()
	return f.sign(f.author, ch)
}

// sign signs ch on the author tree and returns its change id.
func (f *realFixture) sign(author objecttree.ObjectTree, ch crdt.Change) string {
	f.t.Helper()
	payload, err := NewCodec().Encode(&ch)
	require.NoError(f.t, err)
	author.Lock()
	defer author.Unlock()
	res, err := author.AddContent(f.ctx, objecttree.SignableChangeContent{
		Data:              payload,
		Key:               f.keys.SignKey,
		ShouldBeEncrypted: true,
		DataType:          ch.Dataset,
	})
	require.NoError(f.t, err)
	raw := res.RawChanges()
	require.Len(f.t, raw, 1)
	f.raw[raw[0].Id] = raw[0]
	return raw[0].Id
}

// authorN signs n changes, each creating its own blocks record.
func (f *realFixture) authorN(n int) []string {
	f.t.Helper()
	ids := make([]string, n)
	for i := range ids {
		f.recs++
		ids[i] = f.author1(f.blocksChange(f.recs))
	}
	return ids
}

func (f *realFixture) blocksChange(n int) crdt.Change {
	return setRecord(f.t, recId(n), "name", fmt.Sprintf("v%d", n))
}

func recId(n int) string { return fmt.Sprintf("rec-%d", n) }

// store writes the changes to the object's tree storage as one batch
// (one AddSeq) through a tree with no listener: the object hears
// nothing until it replays.
func (f *realFixture) store(ids ...string) {
	f.t.Helper()
	tree, err := objecttree.BuildEmptyDataObjectTree(f.storage(), f.acl)
	require.NoError(f.t, err)
	tree.Lock()
	defer tree.Unlock()
	res, err := tree.AddRawChanges(f.ctx, f.payload(ids))
	require.NoError(f.t, err)
	require.Len(f.t, res.Added, len(ids))
}

// storeEach stores each change as its own batch (its own AddSeq).
func (f *realFixture) storeEach(ids ...string) {
	f.t.Helper()
	for _, id := range ids {
		f.store(id)
	}
}

func (f *realFixture) payload(ids []string) objecttree.RawChangesPayload {
	p := objecttree.RawChangesPayload{NewHeads: []string{ids[len(ids)-1]}}
	for _, id := range ids {
		p.RawChanges = append(p.RawChanges, f.raw[id])
	}
	return p
}

// deliver hands the changes to the open object's sync tree as one
// inbound batch, the way the sync handler does: under the tree lock,
// the listener fires after the storage write.
func (f *realFixture) deliver(o *Object, ids ...string) (objecttree.AddResult, error) {
	f.t.Helper()
	st, ok := o.Tree().(synctree.SyncTree)
	require.True(f.t, ok)
	st.Lock()
	defer st.Unlock()
	return st.AddRawChangesFromPeer(f.ctx, "peer-1", f.payload(ids))
}

// controller opens the object's controller; a reopened one seeds its
// watermark from the db.
func (f *realFixture) controller() *crdt.Controller {
	f.t.Helper()
	ctrl, err := crdt.NewController(f.ctx, f.root.Id, f.sdkDB,
		crdt.HandlerReg{Name: "blocks", Handler: crdt.DefaultHandler{}, Schema: schema.Dataset{Dynamic: true}},
		crdt.HandlerReg{Name: "other", Handler: crdt.DefaultHandler{}, Schema: schema.Dataset{Dynamic: true}},
		crdt.HandlerReg{Name: "flags", Handler: crdt.DefaultHandler{}, Schema: schema.Dataset{
			Dynamic: true,
			Fields: []schema.Field{
				{Id: "seen", Schema: schema.Leaf(schema.KindString), Scope: schema.ScopeLocal},
				{Id: "mirror", Schema: schema.Leaf(schema.KindString), Scope: schema.ScopeAccount},
			},
		}},
	)
	require.NoError(f.t, err)
	ctrl.SetSpaceId(realSpaceId)
	ctrl.SetApplySeqAllocator(f.seqs)
	return ctrl
}

// open runs object.New over the stored tree the way the space store
// does (sync tree build, deferred updater), without the ColdRestore.
func (f *realFixture) open(cfg Config) *Object {
	f.t.Helper()
	cfg.SpaceId = realSpaceId
	cfg.SignKey = f.keys.SignKey
	o, err := New(cfg, func(l updatelistener.UpdateListener) (objecttree.ObjectTree, error) {
		if l != nil {
			l = recordingListener{UpdateListener: l, calls: &f.callbacks}
		}
		tree, err := synctree.BuildSyncTreeOrGetRemote(f.ctx, f.root.Id, synctree.BuildDeps{
			SpaceId:         realSpaceId,
			SyncClient:      offlineSyncClient{synctree.NewRequestFactory(realSpaceId)},
			Listener:        l,
			AclList:         f.acl,
			SpaceStorage:    fixtureSpaceStorage{f: f},
			OnClose:         func(string) {},
			SyncStatus:      syncstatus.NewNoOpSyncStatus(),
			BuildObjectTree: objecttree.BuildEmptyDataObjectTree,
		})
		if err != nil {
			return nil, err
		}
		tree.SetDeferredUpdater(true)
		return tree, nil
	})
	require.NoError(f.t, err)
	f.t.Cleanup(func() { _ = o.Close() })
	return o
}

// load is open followed by ColdRestore.
func (f *realFixture) load(cfg Config) *Object {
	f.t.Helper()
	o := f.open(cfg)
	require.NoError(f.t, o.ColdRestore(f.ctx))
	return o
}

// addSeqOf reads the AddSeq the object's storage gave a change.
func (f *realFixture) addSeqOf(id string) uint64 {
	f.t.Helper()
	ch, err := f.storage().Get(f.ctx, id)
	require.NoError(f.t, err)
	return ch.AddSeq
}

// fixtureSpaceStorage serves the object's tree storage to the sync
// tree builder; nothing else of the space storage is used.
type fixtureSpaceStorage struct {
	spacestorage.SpaceStorage
	f *realFixture
}

func (s fixtureSpaceStorage) TreeStorage(context.Context, string) (objecttree.Storage, error) {
	return s.f.storage(), nil
}

// recordingListener records each sync tree callback and forwards it.
type recordingListener struct {
	updatelistener.UpdateListener
	calls *[]string
}

func (r recordingListener) Update(tree objecttree.ObjectTree) error {
	*r.calls = append(*r.calls, "update")
	return r.UpdateListener.Update(tree)
}

func (r recordingListener) Rebuild(tree objecttree.ObjectTree) error {
	*r.calls = append(*r.calls, "rebuild")
	return r.UpdateListener.Rebuild(tree)
}

// offlineSyncClient builds head updates and sends nothing.
type offlineSyncClient struct{ synctree.RequestFactory }

func (offlineSyncClient) Broadcast(context.Context, *objectmessages.HeadUpdate) error { return nil }
func (offlineSyncClient) SendTreeRequest(context.Context, syncdeps.Request, syncdeps.ResponseCollector) error {
	return nil
}
func (offlineSyncClient) QueueRequest(context.Context, syncdeps.Request) error { return nil }

// applyEvent is one AfterApply call.
type applyEvent struct {
	changeId  string
	dataset   string
	addSeq    uint64
	versionId crdt.VersionId
	applySeq  uint64
	replaying bool
	// bound: the Object's tree was bound, i.e. New had returned.
	bound    bool
	local    bool
	injected bool
}

// parkedChange is a change the gate held: its payload and envelope.
type parkedChange struct {
	raw []byte
	env crdt.Change
}

// hooks records what an Object's Config hooks see, in order.
type hooks struct {
	offered []string
	applies []applyEvent
	replays int
	gaps    []bool
	// hold names the change ids the gate parks.
	hold   map[string]bool
	parked []parkedChange
}

func newHooks() *hooks { return &hooks{hold: map[string]bool{}} }

// config wires the hooks and ctrl into a Config.
func (h *hooks) config(ctrl *crdt.Controller) Config {
	return Config{
		Controller: ctrl,
		Gate: func(_ context.Context, ch *crdt.Change, raw []byte) (GateVerdict, error) {
			h.offered = append(h.offered, ch.ChangeId)
			if !h.hold[ch.ChangeId] {
				return GateVerdict{}, nil
			}
			p := parkedChange{raw: append([]byte(nil), raw...), env: crdt.Change{
				SpaceId: ch.SpaceId, ObjectId: ch.ObjectId, ChangeId: ch.ChangeId,
				AddSeq: ch.AddSeq, VersionId: ch.VersionId, Timestamp: ch.Timestamp,
			}}
			return GateVerdict{
				Park: true,
				ParkInTx: func(context.Context) error {
					h.parked = append(h.parked, p)
					return nil
				},
			}, nil
		},
		AfterApply: func(_ context.Context, o *Object, ch *crdt.Change, res *crdt.ApplyResult) {
			h.applies = append(h.applies, applyEvent{
				changeId: ch.ChangeId, dataset: ch.Dataset, addSeq: ch.AddSeq, versionId: ch.VersionId,
				applySeq: res.ApplySeq, replaying: o.Replaying(), bound: o.Tree() != nil,
				local: ch.Route == crdt.RouteLocal, injected: ch.Route == crdt.RouteInjected,
			})
		},
		AfterReplay: func(context.Context, *Object) { h.replays++ },
		OnGap:       func(gap bool) { h.gaps = append(h.gaps, gap) },
	}
}

// appliedIds lists the applied change ids from event i on.
func (h *hooks) appliedIds(from int) []string {
	var ids []string
	for _, e := range h.applies[from:] {
		ids = append(ids, e.changeId)
	}
	return ids
}

// mark is a position in the hook record.
type mark struct{ offered, applied, replays, gaps int }

func (h *hooks) mark() mark {
	return mark{offered: len(h.offered), applied: len(h.applies), replays: h.replays, gaps: len(h.gaps)}
}

// drain re-applies a parked change through ApplyDecoded, as the
// space store's drainer does.
func drain(ctx context.Context, o *Object, p parkedChange) error {
	ch, err := NewCodec().Decode(p.raw)
	if err != nil {
		return err
	}
	ch.SpaceId, ch.ObjectId, ch.ChangeId = p.env.SpaceId, p.env.ObjectId, p.env.ChangeId
	ch.AddSeq, ch.VersionId, ch.Timestamp = p.env.AddSeq, p.env.VersionId, p.env.Timestamp
	return o.ApplyDecoded(ctx, ch)
}

type treeIterFaultDB struct {
	anystore1.DB
	armed     atomic.Bool
	failAfter int
	iterErr   error
}

func (d *treeIterFaultDB) Collection(ctx context.Context, name string) (anystore1.Collection, error) {
	c, err := d.DB.Collection(ctx, name)
	if err != nil || name != objecttree.CollName {
		return c, err
	}
	return &treeIterFaultColl{Collection: c, db: d}, nil
}

func (d *treeIterFaultDB) OpenCollection(ctx context.Context, name string) (anystore1.Collection, error) {
	c, err := d.DB.OpenCollection(ctx, name)
	if err != nil || name != objecttree.CollName {
		return c, err
	}
	return &treeIterFaultColl{Collection: c, db: d}, nil
}

type treeIterFaultColl struct {
	anystore1.Collection
	db *treeIterFaultDB
}

func (c *treeIterFaultColl) Find(qry any) anystore1.Query {
	return &treeIterFaultQuery{Query: c.Collection.Find(qry), db: c.db}
}

type treeIterFaultQuery struct {
	anystore1.Query
	db *treeIterFaultDB
}

func (q *treeIterFaultQuery) Sort(fields ...any) anystore1.Query {
	return &treeIterFaultQuery{Query: q.Query.Sort(fields...), db: q.db}
}

func (q *treeIterFaultQuery) Iter(ctx context.Context) (anystore1.Iterator, error) {
	it, err := q.Query.Iter(ctx)
	if err != nil || !q.db.armed.Load() {
		return it, err
	}
	return &treeIterFaultIter{Iterator: it, remaining: q.db.failAfter, iterErr: q.db.iterErr}, nil
}

type treeIterFaultIter struct {
	anystore1.Iterator
	iterErr   error
	remaining int
	failed    bool
}

func (it *treeIterFaultIter) Next() bool {
	if it.failed {
		return false
	}
	if it.remaining <= 0 {
		it.failed = true
		return false
	}
	it.remaining--
	return it.Iterator.Next()
}

func (it *treeIterFaultIter) Err() error {
	if it.failed {
		return it.iterErr
	}
	return it.Iterator.Err()
}

// A mid-scan Iterator.Err() inside a shared-AddSeq batch keeps the replay window open so a healthy retry materializes every sibling.
func TestReplay_StorageIteratorErrInsideSharedAddSeqBatchResumesWindow(t *testing.T) {
	f := newRealFixture(t)
	ids := f.authorN(3)
	f.store(ids...)
	batchSeq := f.addSeqOf(ids[0])
	require.Equal(t, batchSeq, f.addSeqOf(ids[1]))
	require.Equal(t, batchSeq, f.addSeqOf(ids[2]))

	injected := errors.New("injected tree changes iterator error")
	faultDB := &treeIterFaultDB{
		DB:        f.treeDB,
		failAfter: 1,
		iterErr:   injected,
	}
	f.treeDB = faultDB

	h := newHooks()
	ctrl := f.controller()
	o := f.open(h.config(ctrl))

	faultDB.armed.Store(true)
	o.Tree().Lock()
	err := o.Update(o.Tree())
	o.Tree().Unlock()
	require.ErrorIs(t, err, injected)
	assert.Equal(t, []bool{true}, h.gaps)
	assert.Equal(t, uint64(0), ctrl.MaxAddSeq(), "incomplete scan must not close shared-AddSeq batch")
	require.NotNil(t, ctrl.ReplayWindow())
	assert.Equal(t, batchSeq, ctrl.ReplayWindow().Target)
	requireBlocks(t, o, 1)
	assert.Nil(t, ctrl.Get(f.ctx, "blocks", recId(2)))
	assert.Nil(t, ctrl.Get(f.ctx, "blocks", recId(3)))

	faultDB.armed.Store(false)
	m := h.mark()
	o.Tree().Lock()
	err = o.Update(o.Tree())
	o.Tree().Unlock()
	require.NoError(t, err)
	assert.Equal(t, ids[1:3], h.appliedIds(m.applied))
	assert.Equal(t, []bool{true, false}, h.gaps)
	assert.Nil(t, ctrl.ReplayWindow())
	assert.Equal(t, batchSeq, ctrl.MaxAddSeq())
	requireBlocks(t, o, 1, 2, 3)
}

// Empty-data trees must decode plaintext (ReadKeyId == "") changes across local
// writes, ColdRestore reload, and inbound AddRawChanges replay.
func TestRealTree_EmptyDataPlaintextLocalAndInbound(t *testing.T) {
	f := newRealFixture(t)
	ptSpecs := map[string]PlaintextSpec{
		"test.object": {Datasets: map[string]struct{}{"blocks": {}}},
	}

	h1 := newHooks()
	cfg1 := h1.config(f.controller())
	cfg1.PlaintextSpecs = ptSpecs
	o1 := f.load(cfg1)

	_, err := o1.LocalWrite(f.ctx, setChange(t, "blocks", "b-local", "text", "local-plain"))
	require.NoError(t, err)
	doc := o1.Controller().Get(f.ctx, "blocks", "b-local")
	require.NotNil(t, doc)
	assert.Equal(t, "local-plain", doc.GetString("text"))

	// Cold reload onto a fresh controller must decode the stored plaintext change via IterateAfterAddSeq.
	freshDB, err := anystore.Open(f.ctx, filepath.Join(t.TempDir(), "fresh.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = freshDB.Close() })
	f.sdkDB = freshDB

	h2 := newHooks()
	cfg2 := h2.config(f.controller())
	cfg2.PlaintextSpecs = ptSpecs
	o2 := f.load(cfg2)

	reloaded := o2.Controller().Get(f.ctx, "blocks", "b-local")
	require.NotNil(t, reloaded)
	assert.Equal(t, "local-plain", reloaded.GetString("text"))

	// Inbound unencrypted change delivered through AddRawChanges + deferred updater.
	inboundCh := setChange(t, "blocks", "b-remote", "text", "remote-plain")
	payload, err := NewCodec().Encode(&inboundCh)
	require.NoError(t, err)

	author := f.newAuthor()
	author.Lock()
	o2.Tree().Lock()
	existing, err := o2.Tree().GetChange(o2.Tree().Heads()[0])
	require.NoError(t, err)
	assert.Empty(t, existing.ReadKeyId, "local plaintext write must omit ReadKeyId")
	sc, err := o2.Tree().Storage().Get(f.ctx, existing.Id)
	require.NoError(t, err)
	o2.Tree().Unlock()
	_, err = author.AddRawChanges(f.ctx, objecttree.RawChangesPayload{
		NewHeads:   []string{sc.Id},
		RawChanges: []*treechangeproto.RawTreeChangeWithId{sc.RawTreeChangeWithId()},
	})
	require.NoError(t, err)
	res, err := author.AddContent(f.ctx, objecttree.SignableChangeContent{
		Data:              payload,
		Key:               f.keys.SignKey,
		ShouldBeEncrypted: false,
		Timestamp:         1700000002,
	})
	author.Unlock()
	require.NoError(t, err)

	o2.Tree().Lock()
	_, err = o2.Tree().AddRawChanges(f.ctx, objecttree.RawChangesPayload{
		NewHeads:   res.Heads,
		RawChanges: res.RawChanges(),
	})
	require.NoError(t, err)
	inboundMeta, err := o2.Tree().GetChange(res.Heads[0])
	require.NoError(t, err)
	assert.Empty(t, inboundMeta.ReadKeyId, "inbound plaintext write must omit ReadKeyId")
	o2.Tree().Unlock()

	remoteDoc := o2.Controller().Get(f.ctx, "blocks", "b-remote")
	require.NotNil(t, remoteDoc)
	assert.Equal(t, "remote-plain", remoteDoc.GetString("text"))
}

// DefaultSnapshotInterval and DefaultSnapshotJitter are active by default,
// and a tree crossing them marks one write in [interval, interval+jitter] as
// a snapshot before resetting the loaded tree.
func TestDefaultSnapshotInterval_CrossesOnce(t *testing.T) {
	require.Equal(t, int64(1000), DefaultSnapshotInterval)
	require.Equal(t, int64(500), DefaultSnapshotJitter)
	require.Equal(t, DefaultSnapshotInterval, SnapshotInterval.Load())
	require.Equal(t, DefaultSnapshotJitter, SnapshotJitter.Load())

	f := newRealFixture(t)
	f.acl.RLock()
	aclHead := f.acl.Head().Id
	f.acl.RUnlock()

	seedCount := int(DefaultSnapshotInterval) - 2
	cb := objecttree.NewEmptyDataChangeBuilder(crypto.NewKeyStorage(), f.root)
	raws := make([]*treechangeproto.RawTreeChangeWithId, 0, seedCount)
	prev := f.root.Id
	for i := range seedCount {
		_, raw, err := cb.Build(objecttree.BuilderContent{
			TreeHeadIds:    []string{prev},
			AclHeadId:      aclHead,
			SnapshotBaseId: f.root.Id,
			Unencrypted:    true,
			PrivKey:        f.keys.SignKey,
			Content:        []byte{0},
			Timestamp:      1700000001 + int64(i),
		})
		require.NoError(t, err)
		raws = append(raws, raw)
		prev = raw.Id
	}

	seedTree, err := objecttree.BuildEmptyDataObjectTree(f.storage(), f.acl)
	require.NoError(t, err)
	seedTree.Lock()
	_, err = seedTree.AddRawChanges(f.ctx, objecttree.RawChangesPayload{
		NewHeads:     []string{prev},
		RawChanges:   raws,
		SnapshotPath: []string{f.root.Id},
	})
	seedTree.Unlock()
	require.NoError(t, err)

	o := f.load(Config{Controller: f.controller()})
	treeLen := func() int {
		o.Tree().Lock()
		defer o.Tree().Unlock()
		return o.Tree().Len()
	}
	require.Equal(t, int(DefaultSnapshotInterval)-1, treeLen())

	w1, err := o.LocalWrite(f.ctx, f.blocksChange(1))
	require.NoError(t, err)
	assert.Equal(t, int(DefaultSnapshotInterval), treeLen())
	cs, err := f.storage().CommonSnapshot(f.ctx)
	require.NoError(t, err)
	assert.Equal(t, f.root.Id, cs)

	expected := map[string]string{recId(1): "v1"}
	nextRec := 2
	var snapChangeId string
	for range int(DefaultSnapshotJitter) + 1 {
		w, err := o.LocalWrite(f.ctx, f.blocksChange(nextRec))
		require.NoError(t, err)
		expected[recId(nextRec)] = fmt.Sprintf("v%d", nextRec)
		nextRec++
		if treeLen() == 1 {
			snapChangeId = w.ChangeId
			break
		}
	}
	require.NotEmpty(t, snapChangeId, "snapshot must fire within [DefaultSnapshotInterval, DefaultSnapshotInterval+DefaultSnapshotJitter]")
	assert.NotEqual(t, w1.ChangeId, snapChangeId)
	cs, err = f.storage().CommonSnapshot(f.ctx)
	require.NoError(t, err)
	assert.Equal(t, snapChangeId, cs)

	for expectedLen := 2; expectedLen <= 3; expectedLen++ {
		w, err := o.LocalWrite(f.ctx, f.blocksChange(nextRec))
		require.NoError(t, err)
		expected[recId(nextRec)] = fmt.Sprintf("v%d", nextRec)
		nextRec++
		assert.NotEqual(t, snapChangeId, w.ChangeId)
		assert.Equal(t, expectedLen, treeLen())
		cs, err = f.storage().CommonSnapshot(f.ctx)
		require.NoError(t, err)
		assert.Equal(t, snapChangeId, cs)
	}

	var snapshotIds []string
	err = f.storage().GetAfterOrder(f.ctx, "", func(_ context.Context, sc objecttree.StorageChange) (bool, error) {
		if sc.Id == f.root.Id {
			return true, nil
		}
		var raw treechangeproto.RawTreeChange
		if err := raw.UnmarshalVT(sc.RawChange); err != nil {
			return false, err
		}
		var ch treechangeproto.TreeChange
		if err := ch.UnmarshalVT(raw.Payload); err != nil {
			return false, err
		}
		if ch.IsSnapshot {
			snapshotIds = append(snapshotIds, sc.Id)
		}
		return true, nil
	})
	require.NoError(t, err)
	assert.Equal(t, []string{snapChangeId}, snapshotIds)
	requireRecords(t, o, expected)
}

type fakeLenTree struct {
	objecttree.ObjectTree
	length int
}

func (f *fakeLenTree) Len() int { return f.length }

// TestSnapshotJitter_SpreadsTargetsAndResetsBelowInterval verifies that
// jitter chooses varied thresholds within [interval, interval+jitter] across
// objects and clears a cached threshold when a remote snapshot shrinks the
// loaded tree below SnapshotInterval.
func TestSnapshotJitter_SpreadsTargetsAndResetsBelowInterval(t *testing.T) {
	targets := make(map[int64]struct{}, 32)
	for range 32 {
		o := &Object{tree: &fakeLenTree{length: int(DefaultSnapshotInterval)}}
		var target int64
		if o.snapshotDue() {
			target = DefaultSnapshotInterval
		} else {
			target = o.snapshotAt
		}
		assert.GreaterOrEqual(t, target, DefaultSnapshotInterval)
		assert.LessOrEqual(t, target, DefaultSnapshotInterval+DefaultSnapshotJitter)
		targets[target] = struct{}{}
	}
	assert.Greater(t, len(targets), 1, "jitter should spread targets across objects")

	tr := &fakeLenTree{length: int(DefaultSnapshotInterval)}
	o := &Object{tree: tr, snapshotAt: DefaultSnapshotInterval + 250}
	assert.False(t, o.snapshotDue())
	assert.Equal(t, DefaultSnapshotInterval+250, o.snapshotAt)

	tr.length = 1
	assert.False(t, o.snapshotDue())
	assert.Zero(t, o.snapshotAt)
}

// Concurrent writes can keep the loaded tree from shrinking to a snapshot:
// the next one still waits for another interval of changes.
func TestSnapshotDue_SpacedWhileTheTreeKeepsItsLength(t *testing.T) {
	tr := &fakeLenTree{length: int(DefaultSnapshotInterval)}
	o := &Object{tree: tr}
	var at []int
	for ; tr.length < 10_000; tr.length++ {
		if o.snapshotDue() {
			at = append(at, tr.length)
		}
	}
	require.NotEmpty(t, at)
	for i := 1; i < len(at); i++ {
		gap := int64(at[i] - at[i-1])
		assert.GreaterOrEqual(t, gap, DefaultSnapshotInterval)
		assert.LessOrEqual(t, gap, DefaultSnapshotInterval+DefaultSnapshotJitter)
	}
}

// A target set on a long tree does not hold back snapshots once the tree is short.
func TestSnapshotDue_TargetFollowsAShrunkTree(t *testing.T) {
	tr := &fakeLenTree{length: 1_000_000}
	o := &Object{tree: tr}
	require.True(t, o.snapshotDue())
	tr.length = int(DefaultSnapshotInterval + DefaultSnapshotJitter)
	assert.True(t, o.snapshotDue())
}
