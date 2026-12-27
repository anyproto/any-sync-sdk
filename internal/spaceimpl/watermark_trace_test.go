package spaceimpl

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"path/filepath"
	"sync"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/spacepayloads"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/config"
	"github.com/anyproto/any-sync-sdk/handler"
	"github.com/anyproto/any-sync-sdk/internal/anysyncx"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/schema"
	"github.com/anyproto/any-sync-sdk/internal/spaceobjects"
	"github.com/anyproto/any-sync-sdk/space"
)

const wtOfflineNodeConf = `id: 64384a038e697b7fce2f447e
networkId: N4N1wDHFpFpovXBqdbq2TDXE9tXdXbtV1eTJFpKJW4YeaJqR
fileNetworkId: N94J2dKztjLWR3RM3nkmWg7Qp1KgCL49qKKgJ8XSyD3LpfBN
nodes:
- peerId: 12D3KooWKLCajM89S8unbt3tgGbRLgmiWnFZT3adn9A5pQciBSLa
  addresses:
  - 127.0.0.1:1
  types:
  - coordinator
- peerId: 12D3KooWKnXTtbveMDUFfeSqR5dt9a4JW66tZQXG7C7PdDh3vqGu
  addresses:
  - 127.0.0.1:1
  types:
  - tree
- peerId: 12D3KooWNT4hbNKXeFuDtdQ13ZbhQ1oJJ2AVWgAQVRrCj6Zb5wxk
  addresses:
  - 127.0.0.1:1
  types:
  - consensus
creationTime: '2023-04-13T20:29:23+02:00'
`

type wtKeys struct{ account, device []byte }

func (k wtKeys) AccountKey(context.Context) ([]byte, error) { return k.account, nil }
func (k wtKeys) DeviceKey(context.Context) ([]byte, error)  { return k.device, nil }

func wtKey(label string) []byte {
	s := sha256.Sum256([]byte("spaceimpl-watermark-test/" + label))
	return ed25519.NewKeyFromSeed(s[:])
}

func newOfflineSpace(t *testing.T) (s *spaceImpl, objectId string) {
	s, objectId, _ = newOfflineSpaceHooked(t)
	return s, objectId
}

type hookReadDB struct {
	anystore.DB
	mu       sync.Mutex
	onReadTx func()
}

func (h *hookReadDB) setOnReadTx(fn func()) {
	h.mu.Lock()
	h.onReadTx = fn
	h.mu.Unlock()
}

func (h *hookReadDB) ReadTx(ctx context.Context) (anystore.ReadTx, error) {
	tx, err := h.DB.ReadTx(ctx)
	if err != nil {
		return nil, err
	}
	h.mu.Lock()
	fn := h.onReadTx
	h.onReadTx = nil
	h.mu.Unlock()
	if fn != nil {
		fn()
	}
	return tx, nil
}

func newOfflineSpaceHooked(t *testing.T) (s *spaceImpl, objectId string, hdb *hookReadDB) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	off := false
	app, err := anysyncx.New(ctx, config.Config{
		Storage: config.Storage{DataDir: dir, Topology: config.StorageShared},
		Network: config.Network{NodeConfYAML: []byte(wtOfflineNodeConf)},
		P2P:     config.P2P{Enabled: &off},
	}, wtKeys{account: wtKey("account"), device: wtKey("device")})
	require.NoError(t, err)
	t.Cleanup(func() { _ = app.Close(context.Background()) })

	signKey := app.AccountKeys().SignKey
	payload := spacepayloads.SpaceDerivePayload{
		SigningKey:       signKey,
		MasterKey:        signKey,
		SpaceType:        "wt.space",
		FileProtoVersion: spacesyncproto.SpaceFileProtoVersion_SpaceFileProtoVersionV2,
	}
	spaceId, err := app.SpaceService().DeriveId(ctx, payload)
	require.NoError(t, err)
	app.MarkSpaceLocalOnly(spaceId)
	_, err = app.SpaceService().DeriveSpace(ctx, payload)
	require.NoError(t, err)

	rawDB, err := anystore.Open(ctx, filepath.Join(dir, "sdk.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = rawDB.Close() })
	hdb = &hookReadDB{DB: rawDB}

	extTypes := []handler.Type{{
		Id:   "wt-type",
		Name: "WT",
		Datasets: []handler.Dataset{{
			Name:        "wt_notes",
			DataVersion: "wt-notes-v1",
			Handler:     crdt.DefaultHandler{},
			Schema: schema.Dataset{Fields: []schema.Field{
				{Id: "title", Schema: schema.Leaf(schema.KindString), Scope: schema.ScopeSynced},
				{Id: "unread", Schema: schema.Leaf(schema.KindBoolean), Scope: schema.ScopeLocal},
			}},
		}},
	}}
	store := spaceobjects.NewStore(spaceobjects.StoreConfig{
		Space:    loadedSpace(t, app, spaceId),
		DB:       hdb,
		SignKey:  signKey,
		SpaceId:  spaceId,
		Alloc:    object.NewVersionAllocator(""),
		ExtTypes: extTypes,
	})
	require.NoError(t, store.EnsureApplySeq(ctx))
	t.Cleanup(func() { _ = store.Close() })

	impl := newSpace(spaceId, app, nil, store, nil)
	objectId, err = impl.Objects().Create(ctx, space.CreateObjectOpts{Type: "wt-type"})
	require.NoError(t, err)
	return impl, objectId, hdb
}

// loadedSpace loads spaceId on app and returns its commonspace.
func loadedSpace(t *testing.T, app *anysyncx.App, spaceId string) commonspace.Space {
	t.Helper()
	h, err := app.GetSpace(context.Background(), spaceId)
	require.NoError(t, err)
	return h.Inner()
}

func waitOneSubEvent(t *testing.T, sub space.QuerySubscription) space.SubscriptionEvent {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	ev, err := sub.Events().WaitOne(ctx)
	require.NoError(t, err)
	return ev
}

func TestSpaceImpl_WatermarkEpochAndTraceEcho(t *testing.T) {
	ctx := context.Background()
	s, objId := newOfflineSpace(t)

	epoch, err := s.Changes().Generation(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, epoch)

	// 1. Snapshot and Subscribe on an unmaterialized dataset carry committed (StoreEpoch, ApplySeq).
	snap0, err := s.Query(objId, "wt_notes").Sort("title").Limit(1).Snapshot(ctx, space.QueryOpts{IncludeTotal: true})
	require.NoError(t, err)
	assert.Equal(t, epoch, snap0.StoreEpoch)
	assert.Greater(t, snap0.ApplySeq, uint64(0), "bootstrap write already advanced space applySeq")

	qres, err := s.Query(objId, "wt_notes").Sort("title").Limit(1).Subscribe(ctx, space.QueryOpts{IncludeTotal: true})
	require.NoError(t, err)
	defer func() { _ = qres.Sub.Close() }()
	assert.Equal(t, epoch, qres.StoreEpoch)
	assert.Equal(t, snap0.ApplySeq, qres.ApplySeq)

	// 2. Synced Modify echoes StoreEpoch, ApplySeq, ChangeId, and TraceIds onto ModifyResult and SubscriptionEvent.
	syncRes, err := s.Modify(ctx, space.ModifyBatch{
		ObjectId: objId,
		Dataset:  "wt_notes",
		TraceIds: []string{"sync-t1", "sync-t2"},
		Records: []space.RecordModify{
			{Id: "r1", Upsert: true, Ops: []space.Op{{Type: space.OpSet, Path: "title", Value: "a"}}},
			{Id: "r2", Upsert: true, Ops: []space.Op{{Type: space.OpSet, Path: "title", Value: "b"}}},
			{Id: "r3", Upsert: true, Ops: []space.Op{{Type: space.OpSet, Path: "title", Value: "c"}}},
		},
	})
	require.NoError(t, err)
	assert.Equal(t, epoch, syncRes.StoreEpoch)
	assert.Greater(t, syncRes.ApplySeq, snap0.ApplySeq)
	assert.NotEmpty(t, syncRes.ChangeId)
	assert.Equal(t, []string{"sync-t1", "sync-t2"}, syncRes.TraceIds)

	evSync := waitOneSubEvent(t, qres.Sub)
	assert.Equal(t, syncRes.VersionId, evSync.VersionId)
	assert.Equal(t, syncRes.ChangeId, evSync.ChangeId)
	assert.Equal(t, []string{"sync-t1", "sync-t2"}, evSync.TraceIds)
	assert.Equal(t, syncRes.ApplySeq, evSync.ApplySeq)
	assert.Equal(t, epoch, evSync.StoreEpoch)
	require.Len(t, evSync.Added, 1)
	assert.Equal(t, "r1", evSync.Added[0].Id)

	snap1, err := s.Query(objId, "wt_notes").Snapshot(ctx, space.QueryOpts{})
	require.NoError(t, err)
	assert.Equal(t, epoch, snap1.StoreEpoch)
	assert.Equal(t, syncRes.ApplySeq, snap1.ApplySeq)

	// 3. ScopeLocal Modify carries TraceIds in memory on ModifyResult and SubscriptionEvent without writing _traces on disk.
	localRes, err := s.Modify(ctx, space.ModifyBatch{
		ObjectId: objId,
		Dataset:  "wt_notes",
		Scope:    space.ScopeLocal,
		TraceIds: []string{"local-echo-1"},
		Records: []space.RecordModify{
			{Id: "r1", Ops: []space.Op{{Type: space.OpSet, Path: "unread", Value: true}}},
		},
	})
	require.NoError(t, err)
	assert.Empty(t, localRes.ChangeId)
	assert.Equal(t, []string{"local-echo-1"}, localRes.TraceIds)
	assert.Equal(t, epoch, localRes.StoreEpoch)
	assert.Greater(t, localRes.ApplySeq, syncRes.ApplySeq)

	evLocal := waitOneSubEvent(t, qres.Sub)
	assert.Equal(t, localRes.VersionId, evLocal.VersionId)
	assert.Empty(t, evLocal.ChangeId)
	assert.Equal(t, []string{"local-echo-1"}, evLocal.TraceIds)
	assert.Equal(t, localRes.ApplySeq, evLocal.ApplySeq)
	assert.Equal(t, epoch, evLocal.StoreEpoch)
	require.Len(t, evLocal.Updated, 1)
	assert.Equal(t, "r1", evLocal.Updated[0].Id)

	r1Doc, err := s.Query(objId, "wt_notes").Filter(rowIs("r1")).One(ctx)
	require.NoError(t, err)
	tracesVal := r1Doc.Get(crdt.TracesKey)
	require.NotNil(t, tracesVal)
	assert.Nil(t, tracesVal.Get(string(localRes.VersionId)), "local write must not persist _traces on disk")
	assert.NotNil(t, tracesVal.Get(string(syncRes.VersionId)), "synced _traces entry remains intact")

	// 4. Zero-landed Modify returns ApplySeq == 0 and emits no SubscriptionEvent.
	zeroRes, err := s.Modify(ctx, space.ModifyBatch{
		ObjectId: objId,
		Dataset:  "wt_notes",
		Scope:    space.ScopeLocal,
		TraceIds: []string{"zero-trace"},
		Records: []space.RecordModify{
			{Id: "absent-id", Ops: []space.Op{{Type: space.OpSet, Path: "unread", Value: true}}},
		},
	})
	require.NoError(t, err)
	require.NotEmpty(t, zeroRes.Rejections)
	assert.Zero(t, zeroRes.ApplySeq)
	assert.Equal(t, epoch, zeroRes.StoreEpoch)
	assert.Equal(t, []string{"zero-trace"}, zeroRes.TraceIds)

	snapAfterZero, err := s.Query(objId, "wt_notes").Snapshot(ctx, space.QueryOpts{})
	require.NoError(t, err)
	assert.Equal(t, localRes.ApplySeq, snapAfterZero.ApplySeq)

	// 5. Deleting r1 and r2 forces a window refill for r3: own event carries delete metadata, resync event carries refill watermark.
	delRes, err := s.Delete(ctx, space.DeleteBatch{
		ObjectId:  objId,
		Dataset:   "wt_notes",
		RecordIds: []string{"r1", "r2"},
		TraceIds:  []string{"del-trace"},
	})
	require.NoError(t, err)
	assert.Greater(t, delRes.ApplySeq, localRes.ApplySeq)
	assert.Equal(t, epoch, delRes.StoreEpoch)
	assert.Equal(t, []string{"del-trace"}, delRes.TraceIds)

	evDelOwn := waitOneSubEvent(t, qres.Sub)
	assert.Equal(t, delRes.VersionId, evDelOwn.VersionId)
	assert.Equal(t, delRes.ChangeId, evDelOwn.ChangeId)
	assert.Equal(t, []string{"del-trace"}, evDelOwn.TraceIds)
	assert.Equal(t, delRes.ApplySeq, evDelOwn.ApplySeq)
	assert.Equal(t, epoch, evDelOwn.StoreEpoch)
	require.Len(t, evDelOwn.Removed, 1)
	assert.Equal(t, "r1", evDelOwn.Removed[0].Id)

	evRefill := waitOneSubEvent(t, qres.Sub)
	assert.Empty(t, evRefill.VersionId)
	assert.Empty(t, evRefill.ChangeId)
	assert.Nil(t, evRefill.TraceIds)
	assert.Equal(t, delRes.ApplySeq, evRefill.ApplySeq)
	assert.Equal(t, epoch, evRefill.StoreEpoch)
	require.Len(t, evRefill.Added, 1)
	assert.Equal(t, "r3", evRefill.Added[0].Id)
}

func TestSpaceImpl_ObjectStampEchoesTracesAndBatchSnapshots(t *testing.T) {
	ctx := context.Background()
	s, objId := newOfflineSpace(t)

	objsRes, err := s.QueryObjects().Subscribe(ctx, space.QueryOpts{MailboxCapacity: 64})
	require.NoError(t, err)
	defer func() { _ = objsRes.Sub.Close() }()

	// 1. Single synced Modify stamps the shared objects row and echoes ChangeId, TraceIds, and ApplySeq.
	modRes, err := s.Modify(ctx, space.ModifyBatch{
		ObjectId: objId,
		Dataset:  "wt_notes",
		TraceIds: []string{"stamp-echo-1"},
		Records:  []space.RecordModify{{Id: "r1", Upsert: true, Ops: []space.Op{{Type: space.OpSet, Path: "title", Value: "v1"}}}},
	})
	require.NoError(t, err)

	ev1 := waitOneSubEvent(t, objsRes.Sub)
	assert.Equal(t, modRes.ApplySeq, ev1.ApplySeq)
	assert.Equal(t, modRes.ChangeId, ev1.ChangeId)
	assert.Equal(t, []string{"stamp-echo-1"}, ev1.TraceIds)
	require.Len(t, ev1.Updated, 1)
	assert.Equal(t, modRes.ApplySeq, uint64(ev1.Updated[0].Doc.GetInt(crdt.ApplySeqField)))

	// 2. ApplyClaimedBatch of 3 changes delivers each change's objects stamp with its own PostDoc snapshot.
	obj, err := s.store.Get(ctx, objId)
	require.NoError(t, err)
	now := time.Now().Unix()
	var items []object.ClaimedChange
	for i, ver := range []string{"~~1", "~~2", "~~3"} {
		ch, berr := buildChange(space.ModifyBatch{
			Dataset:  "wt_notes",
			TraceIds: []string{"batch-" + ver},
			Records:  []space.RecordModify{{Id: "r1", Ops: []space.Op{{Type: space.OpSet, Path: "title", Value: ver}}}},
		})
		require.NoError(t, berr)
		ch.DataVersion = "wt-notes-v1"
		ch.SpaceId = s.Id()
		ch.ObjectId = objId
		ch.VersionId = crdt.VersionId(ver)
		ch.ChangeId = "claimed-" + ver
		ch.Timestamp = now + int64(i+1)*10
		ch.Creator = "peer-" + ver
		items = append(items, object.ClaimedChange{Change: ch})
	}
	n, err := obj.ApplyClaimedBatch(ctx, items)
	require.NoError(t, err)
	require.Equal(t, 3, n)

	var prevSeq uint64
	for i, ver := range []string{"~~1", "~~2", "~~3"} {
		ev := waitOneSubEvent(t, objsRes.Sub)
		assert.Greater(t, ev.ApplySeq, prevSeq)
		prevSeq = ev.ApplySeq
		assert.Equal(t, "claimed-"+ver, ev.ChangeId)
		assert.Equal(t, []string{"batch-" + ver}, ev.TraceIds)
		require.Len(t, ev.Updated, 1, "event %d", i)
		assert.Equal(t, ev.ApplySeq, uint64(ev.Updated[0].Doc.GetInt(crdt.ApplySeqField)), "event %d doc _applySeq must match event ApplySeq", i)
		assert.Equal(t, "peer-"+ver, ev.Updated[0].Doc.GetString("modifiedBy"))
	}

	// 3. Rebuilding an object that wrote wt_notes before modifying objects directly preserves monotonic ApplySeq on objects events.
	_, err = s.Modify(ctx, space.ModifyBatch{
		ObjectId: objId,
		Dataset:  "objects",
		Records:  []space.RecordModify{{Id: objId, Ops: []space.Op{{Type: space.OpSet, Path: "any.name", Value: "renamed"}}}},
	})
	require.NoError(t, err)
	_ = waitOneSubEvent(t, objsRes.Sub)

	require.NoError(t, s.Reindex(ctx, objId))
	rebuildEvs := objsRes.Sub.Events().GetAll()
	require.NotEmpty(t, rebuildEvs)
	var lastRebuildSeq uint64
	for _, rev := range rebuildEvs {
		if rev.ApplySeq == 0 {
			continue
		}
		assert.GreaterOrEqual(t, rev.ApplySeq, lastRebuildSeq, "objects events during rebuild must not invert ApplySeq order")
		lastRebuildSeq = rev.ApplySeq
	}
}

func TestSpaceImpl_ConcurrentFirstWriteSubscribeWatermark(t *testing.T) {
	ctx := context.Background()
	s, _ := newOfflineSpace(t)

	for round := range 25 {
		objId, err := s.Objects().Create(ctx, space.CreateObjectOpts{Type: "wt-type"})
		require.NoError(t, err)

		start := make(chan struct{})
		subDone := make(chan *space.QueryResult, 1)
		subErr := make(chan error, 1)
		go func() {
			<-start
			qr, serr := s.Query(objId, "wt_notes").Subscribe(ctx, space.QueryOpts{IncludeTotal: true, MailboxCapacity: 32})
			if serr != nil {
				subErr <- serr
				return
			}
			subDone <- qr
		}()

		close(start)
		wres, err := s.Modify(ctx, space.ModifyBatch{
			ObjectId: objId,
			Dataset:  "wt_notes",
			Records:  []space.RecordModify{{Id: "r1", Upsert: true, Ops: []space.Op{{Type: space.OpSet, Path: "title", Value: "first"}}}},
		})
		require.NoError(t, err, "round %d", round)

		select {
		case serr := <-subErr:
			require.NoError(t, serr, "round %d", round)
		case qr := <-subDone:
			seen := len(qr.Initial) > 0
			for _, ev := range qr.Sub.Events().GetAll() {
				if ev.StoreEpoch == qr.StoreEpoch && ev.ApplySeq <= qr.ApplySeq {
					continue
				}
				if len(ev.Added) > 0 || len(ev.Updated) > 0 {
					seen = true
				}
			}
			_ = qr.Sub.Close()
			assert.True(t, seen, "round %d: Rule-2 subscriber missed first write (qr.ApplySeq=%d write.ApplySeq=%d initial=%d)",
				round, qr.ApplySeq, wres.ApplySeq, len(qr.Initial))
		}
	}
}

func TestSpaceImpl_WatermarkReadInsideReadTxSnapshot(t *testing.T) {
	ctx := context.Background()
	s, objId, hdb := newOfflineSpaceHooked(t)

	seed, err := s.Modify(ctx, space.ModifyBatch{
		ObjectId: objId,
		Dataset:  "wt_notes",
		Records: []space.RecordModify{
			{Id: "r1", Upsert: true, Ops: []space.Op{{Type: space.OpSet, Path: "title", Value: "a"}}},
			{Id: "r2", Upsert: true, Ops: []space.Op{{Type: space.OpSet, Path: "title", Value: "b"}}},
			{Id: "r3", Upsert: true, Ops: []space.Op{{Type: space.OpSet, Path: "title", Value: "c"}}},
		},
	})
	require.NoError(t, err)

	bumpOutsideReadTx := func(target uint64) {
		wtx, werr := hdb.DB.WriteTx(ctx)
		require.NoError(t, werr)
		metaColl, cerr := hdb.DB.Collection(wtx.Context(), crdt.MetaCollectionName)
		require.NoError(t, cerr)
		require.NoError(t, crdt.WriteMetaRow(wtx.Context(), metaColl, crdt.MetaWrite{
			ObjectId:    objId,
			SpaceId:     s.Id(),
			MaxApplySeq: target,
		}))
		require.NoError(t, wtx.Commit())
	}

	// 1. Snapshot reads CommittedWatermark inside ReadTx, not from a post-ReadTx commit.
	const bump1 = uint64(100_000)
	hdb.setOnReadTx(func() { bumpOutsideReadTx(bump1) })
	snap, err := s.Query(objId, "wt_notes").Snapshot(ctx, space.QueryOpts{IncludeTotal: true})
	require.NoError(t, err)
	assert.Equal(t, seed.ApplySeq, snap.ApplySeq)

	// 2. Subscribe reads CommittedWatermark inside its fenced ReadTx.
	const bump2 = uint64(200_000)
	hdb.setOnReadTx(func() { bumpOutsideReadTx(bump2) })
	qres, err := s.Query(objId, "wt_notes").Sort("title").Limit(1).Subscribe(ctx, space.QueryOpts{IncludeTotal: true})
	require.NoError(t, err)
	defer func() { _ = qres.Sub.Close() }()
	assert.Equal(t, bump1, qres.ApplySeq)

	// 3. Window refill reads CommittedWatermark inside newRefill's ReadTx.
	const bump3 = uint64(300_000)
	hdb.setOnReadTx(func() { bumpOutsideReadTx(bump3) })
	_, err = s.Delete(ctx, space.DeleteBatch{
		ObjectId:  objId,
		Dataset:   "wt_notes",
		RecordIds: []string{"r1", "r2"},
	})
	require.NoError(t, err)
	_ = waitOneSubEvent(t, qres.Sub)
	evRefill := waitOneSubEvent(t, qres.Sub)
	assert.Equal(t, bump2, evRefill.ApplySeq, "refill watermark must come from newRefill ReadTx snapshot")
}
