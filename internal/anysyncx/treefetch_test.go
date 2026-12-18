package anysyncx

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"testing"

	anystore "github.com/anyproto/any-store"
	"github.com/anyproto/any-sync/commonspace/headsync/headstorage"
	"github.com/anyproto/any-sync/commonspace/object/accountdata"
	"github.com/anyproto/any-sync/commonspace/object/acl/list"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/synctree"
	"github.com/anyproto/any-sync/commonspace/object/tree/synctree/response"
	"github.com/anyproto/any-sync/commonspace/object/tree/treechangeproto"
	"github.com/anyproto/any-sync/commonspace/object/tree/treestorage"
	"github.com/anyproto/any-sync/commonspace/spacestate"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/commonspace/sync/objectsync/objectmessages"
	"github.com/anyproto/any-sync/commonspace/sync/syncdeps"
	"github.com/anyproto/any-sync/consensus/consensusproto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStorageFetcher_RejectsWrongRootAndDeletedOtherTree(t *testing.T) {
	t.Run("mismatched root id is rejected before storage", func(t *testing.T) {
		ctx := context.Background()
		fx := newTreeFetchFixture(t)
		treeA := fx.buildRemoteTree(t, "docA", []byte("body-a"))
		treeB := fx.buildRemoteTree(t, "docB", []byte("body-b"))

		client := &stubFetchSyncClient{
			factory: synctree.NewRequestFactory(fx.spaceId),
			send: func(ctx context.Context, _ syncdeps.Request, coll syncdeps.ResponseCollector) error {
				return coll.CollectResponse(ctx, "peer1", treeA.id, &response.Response{
					Root:    treeB.root,
					Changes: treeB.changes,
					Heads:   treeB.heads,
				})
			},
		}
		f := &storageFetcher{
			syncClient:  client,
			storage:     fx.dstStore,
			acl:         fx.acl,
			remoteLoads: spacestate.NewRemoteLoads(),
		}

		_, _, err := f.fetch(ctx, "peer1", treeA.id)
		require.ErrorIs(t, err, errBadRoot)
		_, err = fx.dstStore.TreeStorage(ctx, treeA.id)
		require.ErrorIs(t, err, treestorage.ErrUnknownTreeId)
		_, err = fx.dstStore.TreeStorage(ctx, treeB.id)
		require.ErrorIs(t, err, treestorage.ErrUnknownTreeId)
	})

	t.Run("mismatched deleted tree root returns errBadRoot instead of already deleted", func(t *testing.T) {
		ctx := context.Background()
		fx := newTreeFetchFixture(t)
		treeA := fx.buildRemoteTree(t, "docA", []byte("body-a"))
		treeB := fx.buildRemoteTree(t, "docB", []byte("body-b"))

		deleted := headstorage.DeletedStatusDeleted
		require.NoError(t, fx.dstStore.HeadStorage().UpdateEntry(ctx, headstorage.HeadsUpdate{
			Id:            treeB.id,
			DeletedStatus: &deleted,
		}))

		client := &stubFetchSyncClient{
			factory: synctree.NewRequestFactory(fx.spaceId),
			send: func(ctx context.Context, _ syncdeps.Request, coll syncdeps.ResponseCollector) error {
				return coll.CollectResponse(ctx, "peer1", treeA.id, &response.Response{
					Root:    treeB.root,
					Changes: treeB.changes,
					Heads:   treeB.heads,
				})
			},
		}
		f := &storageFetcher{
			syncClient:  client,
			storage:     fx.dstStore,
			acl:         fx.acl,
			remoteLoads: spacestate.NewRemoteLoads(),
		}

		_, _, err := f.fetch(ctx, "peer1", treeA.id)
		require.ErrorIs(t, err, errBadRoot)
		require.NotErrorIs(t, err, spacestorage.ErrTreeStorageAlreadyDeleted)
		_, err = fx.dstStore.TreeStorage(ctx, treeA.id)
		require.ErrorIs(t, err, treestorage.ErrUnknownTreeId)
		_, err = fx.dstStore.TreeStorage(ctx, treeB.id)
		require.ErrorIs(t, err, treestorage.ErrUnknownTreeId)
	})
}

func TestStorageFetcher_RejectsTamperedRootCidAndFollowupRoot(t *testing.T) {
	t.Run("corrupted root bytes fail CID verification before validation", func(t *testing.T) {
		ctx := context.Background()
		fx := newTreeFetchFixture(t)
		treeA := fx.buildRemoteTree(t, "docA", []byte("body-a"))
		badBytes := slices.Clone(treeA.root.RawChange)
		badBytes[len(badBytes)-1] ^= 0xff
		badRoot := &treechangeproto.RawTreeChangeWithId{
			Id:        treeA.id,
			RawChange: badBytes,
		}

		client := &stubFetchSyncClient{
			factory: synctree.NewRequestFactory(fx.spaceId),
			send: func(ctx context.Context, _ syncdeps.Request, coll syncdeps.ResponseCollector) error {
				return coll.CollectResponse(ctx, "peer1", treeA.id, &response.Response{
					Root:    badRoot,
					Changes: []*treechangeproto.RawTreeChangeWithId{badRoot},
					Heads:   []string{treeA.id},
				})
			},
		}
		f := &storageFetcher{syncClient: client, storage: fx.dstStore, acl: fx.acl}

		_, _, err := f.fetch(ctx, "peer1", treeA.id)
		require.ErrorIs(t, err, errBadRoot)
		_, err = fx.dstStore.TreeStorage(ctx, treeA.id)
		require.ErrorIs(t, err, treestorage.ErrUnknownTreeId)
	})

	t.Run("follow-up batch with mismatched non-nil root fails after held root", func(t *testing.T) {
		ctx := context.Background()
		fx := newTreeFetchFixture(t)
		treeA := fx.buildRemoteTree(t, "docA", []byte("body-a"))
		treeB := fx.buildRemoteTree(t, "docB", nil)

		client := &stubFetchSyncClient{
			factory: synctree.NewRequestFactory(fx.spaceId),
			send: func(ctx context.Context, _ syncdeps.Request, coll syncdeps.ResponseCollector) error {
				err := coll.CollectResponse(ctx, "peer1", treeA.id, &response.Response{
					Root:    treeA.root,
					Changes: []*treechangeproto.RawTreeChangeWithId{treeA.root},
					Heads:   []string{treeA.id},
				})
				require.NoError(t, err)
				return coll.CollectResponse(ctx, "peer1", treeA.id, &response.Response{
					Root:    treeB.root,
					Changes: treeA.changes[1:],
					Heads:   treeA.heads,
				})
			},
		}
		f := &storageFetcher{syncClient: client, storage: fx.dstStore, acl: fx.acl}

		_, _, err := f.fetch(ctx, "peer1", treeA.id)
		require.ErrorIs(t, err, errBadRoot)
		_, err = fx.dstStore.TreeStorage(ctx, treeA.id)
		require.ErrorIs(t, err, treestorage.ErrUnknownTreeId)
	})

	t.Run("follow-up batch with mismatched non-nil root fails after tree created", func(t *testing.T) {
		ctx := context.Background()
		fx := newTreeFetchFixture(t)
		treeA := fx.buildRemoteTree(t, "docA", []byte("body-1"), []byte("body-2"))
		treeB := fx.buildRemoteTree(t, "docB", nil)

		client := &stubFetchSyncClient{
			factory: synctree.NewRequestFactory(fx.spaceId),
			send: func(ctx context.Context, _ syncdeps.Request, coll syncdeps.ResponseCollector) error {
				err := coll.CollectResponse(ctx, "peer1", treeA.id, &response.Response{
					Root:    treeA.root,
					Changes: treeA.changes[:2],
					Heads:   []string{treeA.changes[1].Id},
				})
				require.NoError(t, err)
				return coll.CollectResponse(ctx, "peer1", treeA.id, &response.Response{
					Root:    treeB.root,
					Changes: treeA.changes[2:],
					Heads:   treeA.heads,
				})
			},
		}
		f := &storageFetcher{syncClient: client, storage: fx.dstStore, acl: fx.acl}

		_, _, err := f.fetch(ctx, "peer1", treeA.id)
		require.ErrorIs(t, err, errBadRoot)
	})
	t.Run("stream error after partial batch 1 surfaces error instead of local true", func(t *testing.T) {
		ctx := context.Background()
		fx := newTreeFetchFixture(t)
		treeA := fx.buildRemoteTree(t, "docA", []byte("body-1"), []byte("body-2"))
		streamErr := errors.New("stream reset mid-transfer")

		client := &stubFetchSyncClient{
			factory: synctree.NewRequestFactory(fx.spaceId),
			send: func(ctx context.Context, _ syncdeps.Request, coll syncdeps.ResponseCollector) error {
				err := coll.CollectResponse(ctx, "peer1", treeA.id, &response.Response{
					Root:    treeA.root,
					Changes: treeA.changes[:2],
					Heads:   []string{treeA.changes[1].Id},
				})
				require.NoError(t, err)
				return streamErr
			},
		}
		f := &storageFetcher{syncClient: client, storage: fx.dstStore, acl: fx.acl}

		_, local, err := f.fetch(ctx, "peer1", treeA.id)
		require.ErrorIs(t, err, streamErr)
		assert.False(t, local)
	})
}

func TestStorageFetcher_HeldRootOnlyFirstBatch(t *testing.T) {
	t.Run("root-only batch 1 is held until batch 2 arrives", func(t *testing.T) {
		ctx := context.Background()
		fx := newTreeFetchFixture(t)
		treeA := fx.buildRemoteTree(t, "docA", []byte("body-a"))

		client := &stubFetchSyncClient{
			factory: synctree.NewRequestFactory(fx.spaceId),
			send: func(ctx context.Context, _ syncdeps.Request, coll syncdeps.ResponseCollector) error {
				err := coll.CollectResponse(ctx, "peer1", treeA.id, &response.Response{
					Root:    treeA.root,
					Changes: []*treechangeproto.RawTreeChangeWithId{treeA.root},
					Heads:   []string{treeA.id},
				})
				require.NoError(t, err)
				_, stErr := fx.dstStore.TreeStorage(ctx, treeA.id)
				require.ErrorIs(t, stErr, treestorage.ErrUnknownTreeId)

				return coll.CollectResponse(ctx, "peer1", treeA.id, &response.Response{
					Changes: treeA.changes[1:],
					Heads:   treeA.heads,
				})
			},
		}
		f := &storageFetcher{syncClient: client, storage: fx.dstStore, acl: fx.acl}

		ct, local, err := f.fetch(ctx, "peer1", treeA.id)
		require.NoError(t, err)
		assert.Equal(t, "docA", ct)
		assert.False(t, local)

		st, err := fx.dstStore.TreeStorage(ctx, treeA.id)
		require.NoError(t, err)
		heads, err := st.Heads(ctx)
		require.NoError(t, err)
		assert.Equal(t, treeA.heads, heads)
	})

	t.Run("root-only batch 1 commits on clean stream EOF", func(t *testing.T) {
		ctx := context.Background()
		fx := newTreeFetchFixture(t)
		treeA := fx.buildRemoteTree(t, "docA")

		client := &stubFetchSyncClient{
			factory: synctree.NewRequestFactory(fx.spaceId),
			send: func(ctx context.Context, _ syncdeps.Request, coll syncdeps.ResponseCollector) error {
				return coll.CollectResponse(ctx, "peer1", treeA.id, &response.Response{
					Root:    treeA.root,
					Changes: []*treechangeproto.RawTreeChangeWithId{treeA.root},
					Heads:   []string{treeA.id},
				})
			},
		}
		f := &storageFetcher{syncClient: client, storage: fx.dstStore, acl: fx.acl}

		ct, local, err := f.fetch(ctx, "peer1", treeA.id)
		require.NoError(t, err)
		assert.Equal(t, "docA", ct)
		assert.False(t, local)

		st, err := fx.dstStore.TreeStorage(ctx, treeA.id)
		require.NoError(t, err)
		heads, err := st.Heads(ctx)
		require.NoError(t, err)
		assert.Equal(t, []string{treeA.id}, heads)
	})

	t.Run("root-only batch 1 followed by stream error stores nothing", func(t *testing.T) {
		ctx := context.Background()
		fx := newTreeFetchFixture(t)
		treeA := fx.buildRemoteTree(t, "docA", []byte("body-a"))
		streamErr := errors.New("stream reset")

		client := &stubFetchSyncClient{
			factory: synctree.NewRequestFactory(fx.spaceId),
			send: func(ctx context.Context, _ syncdeps.Request, coll syncdeps.ResponseCollector) error {
				err := coll.CollectResponse(ctx, "peer1", treeA.id, &response.Response{
					Root:    treeA.root,
					Changes: []*treechangeproto.RawTreeChangeWithId{treeA.root},
					Heads:   []string{treeA.id},
				})
				require.NoError(t, err)
				return streamErr
			},
		}
		f := &storageFetcher{syncClient: client, storage: fx.dstStore, acl: fx.acl}

		_, _, err := f.fetch(ctx, "peer1", treeA.id)
		require.ErrorIs(t, err, streamErr)
		_, err = fx.dstStore.TreeStorage(ctx, treeA.id)
		require.ErrorIs(t, err, treestorage.ErrUnknownTreeId)
	})
}

func TestFetchCollector_ForwardsSnapshotPathAndIgnoresEmptyBatch(t *testing.T) {
	ctx := context.Background()
	rec := &recordingObjectTree{}
	coll := &fetchCollector{
		treeId: "tree-1",
		tree:   rec,
	}

	err := coll.CollectResponse(ctx, "peer1", "tree-1", &response.Response{
		Heads:        []string{"stale-head"},
		Changes:      nil,
		SnapshotPath: []string{"snap-ignored"},
	})
	require.NoError(t, err)
	assert.Empty(t, rec.payloads)

	change := &treechangeproto.RawTreeChangeWithId{Id: "c2", RawChange: []byte("raw")}
	err = coll.CollectResponse(ctx, "peer1", "tree-1", &response.Response{
		Heads:        []string{"c2"},
		Changes:      []*treechangeproto.RawTreeChangeWithId{change},
		SnapshotPath: []string{"snap-1", "tree-1"},
	})
	require.NoError(t, err)
	require.Len(t, rec.payloads, 1)
	assert.Equal(t, []string{"c2"}, rec.payloads[0].NewHeads)
	assert.Equal(t, []*treechangeproto.RawTreeChangeWithId{change}, rec.payloads[0].RawChanges)
	assert.Equal(t, []string{"snap-1", "tree-1"}, rec.payloads[0].SnapshotPath)
}

func TestStorageFetcher_RemoteLoadsAndConcurrentStore(t *testing.T) {
	t.Run("marks RemoteLoads while request runs and clears on return", func(t *testing.T) {
		ctx := context.Background()
		fx := newTreeFetchFixture(t)
		treeA := fx.buildRemoteTree(t, "docA", []byte("body-a"))
		loads := spacestate.NewRemoteLoads()
		markedDuringSend := false

		client := &stubFetchSyncClient{
			factory: synctree.NewRequestFactory(fx.spaceId),
			send: func(ctx context.Context, _ syncdeps.Request, coll syncdeps.ResponseCollector) error {
				markedDuringSend = loads.Has(treeA.id)
				return coll.CollectResponse(ctx, "peer1", treeA.id, &response.Response{
					Root:    treeA.root,
					Changes: treeA.changes,
					Heads:   treeA.heads,
				})
			},
		}
		f := &storageFetcher{
			syncClient:  client,
			storage:     fx.dstStore,
			acl:         fx.acl,
			remoteLoads: loads,
		}

		ct, local, err := f.fetch(ctx, "peer1", treeA.id)
		require.NoError(t, err)
		assert.Equal(t, "docA", ct)
		assert.False(t, local)
		assert.True(t, markedDuringSend)
		assert.False(t, loads.Has(treeA.id))
	})

	t.Run("concurrent store during SendTreeRequest returns local true", func(t *testing.T) {
		ctx := context.Background()
		fx := newTreeFetchFixture(t)
		treeA := fx.buildRemoteTree(t, "docA", []byte("body-a"))
		loads := spacestate.NewRemoteLoads()

		client := &stubFetchSyncClient{
			factory: synctree.NewRequestFactory(fx.spaceId),
			send: func(ctx context.Context, _ syncdeps.Request, coll syncdeps.ResponseCollector) error {
				_, err := objecttree.ValidateRawTreeDefault(treestorage.TreeStorageCreatePayload{
					RootRawChange: treeA.root,
					Changes:       treeA.changes,
					Heads:         treeA.heads,
				}, fx.dstStore, fx.acl)
				require.NoError(t, err)
				return coll.CollectResponse(ctx, "peer1", treeA.id, &response.Response{
					Root:    treeA.root,
					Changes: treeA.changes,
					Heads:   treeA.heads,
				})
			},
		}
		f := &storageFetcher{
			syncClient:  client,
			storage:     fx.dstStore,
			acl:         fx.acl,
			remoteLoads: loads,
		}

		ct, local, err := f.fetch(ctx, "peer1", treeA.id)
		require.NoError(t, err)
		assert.Equal(t, "docA", ct)
		assert.True(t, local)
		assert.False(t, loads.Has(treeA.id))
	})
}

func TestStorageFetcher_HeadsOnlyStubAndDeletedMarker(t *testing.T) {
	t.Run("heads-only stub without stored rows fetches normally", func(t *testing.T) {
		ctx := context.Background()
		fx := newTreeFetchFixture(t)
		treeA := fx.buildRemoteTree(t, "docA", []byte("body-a"))

		require.NoError(t, fx.dstStore.HeadStorage().UpdateEntry(ctx, headstorage.HeadsUpdate{
			Id:    treeA.id,
			Heads: treeA.heads,
		}))

		sendCalls := 0
		client := &stubFetchSyncClient{
			factory: synctree.NewRequestFactory(fx.spaceId),
			send: func(ctx context.Context, _ syncdeps.Request, coll syncdeps.ResponseCollector) error {
				sendCalls++
				return coll.CollectResponse(ctx, "peer1", treeA.id, &response.Response{
					Root:    treeA.root,
					Changes: treeA.changes,
					Heads:   treeA.heads,
				})
			},
		}
		f := &storageFetcher{syncClient: client, storage: fx.dstStore, acl: fx.acl}

		ct, local, err := f.fetch(ctx, "peer1", treeA.id)
		require.NoError(t, err)
		assert.Equal(t, "docA", ct)
		assert.False(t, local)
		assert.Equal(t, 1, sendCalls)
		_, err = fx.dstStore.TreeStorage(ctx, treeA.id)
		require.NoError(t, err)
	})

	for _, tc := range []struct {
		name   string
		status headstorage.DeletedStatus
	}{
		{"queued", headstorage.DeletedStatusQueued},
		{"deleted", headstorage.DeletedStatusDeleted},
	} {
		t.Run("deleted marker "+tc.name+" refuses without contacting peer", func(t *testing.T) {
			ctx := context.Background()
			fx := newTreeFetchFixture(t)
			treeA := fx.buildRemoteTree(t, "docA", []byte("body-a"))

			status := tc.status
			require.NoError(t, fx.dstStore.HeadStorage().UpdateEntry(ctx, headstorage.HeadsUpdate{
				Id:            treeA.id,
				DeletedStatus: &status,
			}))

			sendCalls := 0
			client := &stubFetchSyncClient{
				factory: synctree.NewRequestFactory(fx.spaceId),
				send: func(context.Context, syncdeps.Request, syncdeps.ResponseCollector) error {
					sendCalls++
					return nil
				},
			}
			f := &storageFetcher{syncClient: client, storage: fx.dstStore, acl: fx.acl}

			_, _, err := f.fetch(ctx, "peer1", treeA.id)
			require.ErrorIs(t, err, spacestorage.ErrTreeStorageAlreadyDeleted)
			assert.Zero(t, sendCalls)
		})
	}
}

type stubFetchSyncClient struct {
	synctree.SyncClient
	factory synctree.RequestFactory
	send    func(ctx context.Context, req syncdeps.Request, coll syncdeps.ResponseCollector) error
}

func (s *stubFetchSyncClient) CreateNewTreeRequest(peerId, objectId string) *objectmessages.Request {
	return s.factory.CreateNewTreeRequest(peerId, objectId)
}

func (s *stubFetchSyncClient) SendTreeRequest(ctx context.Context, req syncdeps.Request, coll syncdeps.ResponseCollector) error {
	return s.send(ctx, req, coll)
}

type recordingObjectTree struct {
	objecttree.ObjectTree
	payloads []objecttree.RawChangesPayload
}

func (r *recordingObjectTree) Lock()   {}
func (r *recordingObjectTree) Unlock() {}

func (r *recordingObjectTree) AddRawChanges(_ context.Context, payload objecttree.RawChangesPayload) (objecttree.AddResult, error) {
	r.payloads = append(r.payloads, payload)
	return objecttree.AddResult{}, nil
}

type remoteTreeData struct {
	id      string
	root    *treechangeproto.RawTreeChangeWithId
	changes []*treechangeproto.RawTreeChangeWithId
	heads   []string
}

type treeFetchFixture struct {
	spaceId  string
	keys     *accountdata.AccountKeys
	acl      list.AclList
	srcStore spacestorage.SpaceStorage
	dstStore spacestorage.SpaceStorage
}

func (fx *treeFetchFixture) buildRemoteTree(t *testing.T, changeType string, payloads ...[]byte) remoteTreeData {
	t.Helper()
	ctx := context.Background()
	root, err := objecttree.CreateObjectTreeRoot(objecttree.ObjectTreeCreatePayload{
		PrivKey:     fx.keys.SignKey,
		ChangeType:  changeType,
		SpaceId:     fx.spaceId,
		IsEncrypted: true,
	}, fx.acl)
	require.NoError(t, err)

	trSt, err := fx.srcStore.CreateTreeStorage(ctx, treestorage.TreeStorageCreatePayload{
		RootRawChange: root,
		Heads:         []string{root.Id},
	})
	require.NoError(t, err)
	ot, err := objecttree.BuildObjectTree(trSt, fx.acl)
	require.NoError(t, err)

	for _, body := range payloads {
		if body == nil {
			continue
		}
		ot.Lock()
		_, err = ot.AddContent(ctx, objecttree.SignableChangeContent{
			Data:              body,
			Key:               fx.keys.SignKey,
			ShouldBeEncrypted: true,
		})
		ot.Unlock()
		require.NoError(t, err)
	}

	var changes []*treechangeproto.RawTreeChangeWithId
	require.NoError(t, trSt.GetAfterOrder(ctx, "", func(_ context.Context, ch objecttree.StorageChange) (bool, error) {
		changes = append(changes, &treechangeproto.RawTreeChangeWithId{
			Id:        ch.Id,
			RawChange: slices.Clone(ch.RawChange),
		})
		return true, nil
	}))
	ot.Lock()
	heads := slices.Clone(ot.Heads())
	ot.Unlock()
	return remoteTreeData{
		id:      root.Id,
		root:    root,
		changes: changes,
		heads:   heads,
	}
}

func newTreeFetchFixture(t *testing.T) *treeFetchFixture {
	t.Helper()
	ctx := context.Background()
	spaceId := "space-fetch-test"
	exec := list.NewAclExecutor(spaceId)
	require.NoError(t, exec.Execute("a.init::a"))
	acc := exec.ActualAccounts()["a"]

	settingsRoot, err := objecttree.CreateObjectTreeRoot(objecttree.ObjectTreeCreatePayload{
		PrivKey:     acc.Keys.SignKey,
		ChangeType:  "settings",
		SpaceId:     spaceId,
		IsEncrypted: true,
	}, acc.Acl)
	require.NoError(t, err)

	aclRoot := acc.Acl.Root()
	makeStore := func(name string) spacestorage.SpaceStorage {
		db, openErr := anystore.Open(ctx, filepath.Join(t.TempDir(), name), nil)
		require.NoError(t, openErr)
		t.Cleanup(func() { _ = db.Close() })
		st, createErr := spacestorage.Create(ctx, db, spacestorage.SpaceStorageCreatePayload{
			AclWithId: &consensusproto.RawRecordWithId{
				Id:      aclRoot.Id,
				Payload: aclRoot.Payload,
			},
			SpaceHeaderWithId: &spacesyncproto.RawSpaceHeaderWithId{
				Id:        spaceId,
				RawHeader: []byte("header"),
			},
			SpaceSettingsWithId: settingsRoot,
		})
		require.NoError(t, createErr)
		return st
	}

	return &treeFetchFixture{
		spaceId:  spaceId,
		keys:     acc.Keys,
		acl:      acc.Acl,
		srcStore: makeStore("src.db"),
		dstStore: makeStore("dst.db"),
	}
}
