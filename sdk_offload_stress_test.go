package anysyncsdk

import (
	"bytes"
	"context"
	"fmt"
	mrand "math/rand"
	"sync"
	"testing"
	"time"

	"github.com/anyproto/any-sync/commonspace/object/tree/treechangeproto"
	"github.com/anyproto/any-sync/util/cidutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/handler"
	"github.com/anyproto/any-sync-sdk/space"
)

func TestSnapshot_ColdHandleInsideReadOnlyTx(t *testing.T) {
	dataDir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	cfg := wmConfig(t, dataDir)
	p2pOff := false
	cfg.P2P.Enabled = &p2pOff
	sdk, err := Open(ctx, cfg, wmProvider(t, dataDir))
	require.NoError(t, err)
	defer func() { _ = sdk.Close() }()

	sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "ColdSnapshot"})
	require.NoError(t, err)
	objId, err := sp.Objects().Create(ctx, space.CreateObjectOpts{Type: "wm-blocks-type"})
	require.NoError(t, err)
	_, err = sp.Modify(ctx, space.ModifyBatch{
		ObjectId: objId,
		Dataset:  wmDataset,
		Records: []space.RecordModify{
			{Id: "r1", Upsert: true, Ops: []space.Op{{Type: space.OpSet, Path: "n", Value: 1}}},
			{Id: "r2", Upsert: true, Ops: []space.Op{{Type: space.OpSet, Path: "n", Value: 2}}},
		},
	})
	require.NoError(t, err)

	// Evict and reload so the rebuilt controller's dataset handle is cold.
	require.NoError(t, sdk.Spaces().Evict(ctx, sp.Id()))
	reloaded, err := sdk.Spaces().Get(ctx, sp.Id())
	require.NoError(t, err)

	tx, err := sdk.db.ReadTx(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Commit() }()

	res, err := reloaded.Query(objId, wmDataset).Sort("n").Snapshot(tx.Context(), space.QueryOpts{IncludeTotal: true})
	require.NoError(t, err, "Snapshot inside a read-only tx must succeed on a cold dataset handle")
	assert.Equal(t, 2, res.Total)
	require.Len(t, res.Initial, 2)
}

func TestEvictAndOffload_RandomizedConcurrentStress(t *testing.T) {
	dataDir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	cfg := wmConfig(t, dataDir)
	p2pOff := false
	cfg.P2P.Enabled = &p2pOff
	cfg.Types[0].Datasets[0].Schema = handler.Schema{
		Dynamic: true,
		Fields: []handler.Field{
			{Id: "localTag", Scope: handler.ScopeLocal},
		},
	}

	sdk, err := Open(ctx, cfg, wmProvider(t, dataDir))
	require.NoError(t, err)
	defer func() { require.NoError(t, sdk.Close()) }()

	type spaceSlot struct {
		spaceId string
		objId   string
		collId  string
		fileId  string
		unsub   func()
	}

	var (
		slotsMu sync.RWMutex
		slots   = make([]spaceSlot, 4)
	)

	attachSubscribers := func(sp space.Space, objId string) func() {
		spId := sp.Id()
		unsubChanges := sp.Changes().Subscribe(func(_ space.ObjectChange) {
			// Synchronous re-entry with context.Background() while the apply /
			// LocalSet / reparent pass holds the tree lock or active-pass count.
			got, gErr := sdk.Spaces().Get(context.Background(), spId)
			if gErr == nil {
				_, _ = got.Members().List(context.Background())
				_, _ = got.Query(objId, wmDataset).Snapshot(context.Background(), space.QueryOpts{IncludeTotal: true})
			}
		})
		unsubFiles := sp.Files().SubscribeStatus(func(_ space.FileStatus) {
			if got, gErr := sdk.Spaces().Get(context.Background(), spId); gErr == nil {
				_, _ = got.Members().List(context.Background())
			}
		})
		return func() {
			unsubChanges()
			unsubFiles()
		}
	}

	createSlot := func(idx int) (spaceSlot, error) {
		sp, cErr := sdk.Spaces().Create(ctx, space.CreateRequest{Name: fmt.Sprintf("stress-%d", idx)})
		if cErr != nil {
			return spaceSlot{}, cErr
		}
		collId, cErr := sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "folder"})
		if cErr != nil {
			return spaceSlot{}, cErr
		}
		objId, cErr := sp.Objects().Create(ctx, space.CreateObjectOpts{Type: "wm-blocks-type"})
		if cErr != nil {
			return spaceSlot{}, cErr
		}
		fInfo, cErr := sp.Files().Attach(ctx, objId, bytes.NewReader(bytes.Repeat([]byte{byte(idx + 1)}, 16<<10)), space.AttachOpts{
			Name: "blob.bin",
			Mime: "application/octet-stream",
		})
		if cErr != nil {
			return spaceSlot{}, cErr
		}
		return spaceSlot{
			spaceId: sp.Id(),
			objId:   objId,
			collId:  collId,
			fileId:  fInfo.FileId,
			unsub:   attachSubscribers(sp, objId),
		}, nil
	}

	for i := range slots {
		slot, sErr := createSlot(i)
		require.NoError(t, sErr)
		slots[i] = slot
	}
	defer func() {
		slotsMu.Lock()
		for i := range slots {
			if slots[i].unsub != nil {
				slots[i].unsub()
			}
		}
		slotsMu.Unlock()
	}()

	unsubSync := sdk.Spaces().SubscribeStatus(func(st space.SpaceSyncStatus) {
		if st.SpaceId == "" {
			return
		}
		if got, gErr := sdk.Spaces().Get(context.Background(), st.SpaceId); gErr == nil {
			_, _ = got.Members().List(context.Background())
		}
	})
	defer unsubSync()

	// Build a synthetic valid root change for ShouldPullTree probes.
	rootProto := &treechangeproto.RootChange{ChangeType: "object", SpaceId: "probe"}
	rootPayload, err := rootProto.MarshalVT()
	require.NoError(t, err)
	rawOuter, err := (&treechangeproto.RawTreeChange{Payload: rootPayload}).MarshalVT()
	require.NoError(t, err)
	rawRootId, err := cidutil.NewCidFromBytes(rawOuter)
	require.NoError(t, err)
	probeRoot := &treechangeproto.RawTreeChangeWithId{Id: rawRootId, RawChange: rawOuter}

	runCtx, stopRun := context.WithTimeout(ctx, 1200*time.Millisecond)
	defer stopRun()

	const numWorkers = 12
	var wg sync.WaitGroup
	wg.Add(numWorkers)
	for w := range numWorkers {
		go func(workerId int) {
			defer wg.Done()
			rng := mrand.New(mrand.NewSource(int64(1000 + workerId)))
			step := 0
			for runCtx.Err() == nil {
				step++
				idx := rng.Intn(len(slots))
				slotsMu.RLock()
				cur := slots[idx]
				slotsMu.RUnlock()
				if cur.spaceId == "" {
					continue
				}

				switch rng.Intn(10) {
				case 0, 1:
					// Synced Modify + ScopeLocal Modify (fires synchronous Changes subscribers).
					if sp, gErr := sdk.Spaces().Get(ctx, cur.spaceId); gErr == nil {
						_, _ = sp.Modify(ctx, space.ModifyBatch{
							ObjectId: cur.objId,
							Dataset:  wmDataset,
							Records: []space.RecordModify{{
								Id:     fmt.Sprintf("r-%d-%d", workerId, step%8),
								Upsert: true,
								Ops:    []space.Op{{Type: space.OpSet, Path: "n", Value: step}},
							}},
						})
						_, _ = sp.Modify(ctx, space.ModifyBatch{
							ObjectId: cur.objId,
							Dataset:  wmDataset,
							Records: []space.RecordModify{{
								Id:     fmt.Sprintf("r-%d-%d", workerId, step%8),
								Upsert: true,
								Ops:    []space.Op{{Type: space.OpSet, Path: "localTag", Value: fmt.Sprintf("t-%d", step)}},
							}},
						})
					}
				case 2:
					// Collection attach/detach triggers local reparent passes holding active-pass locks.
					if sp, gErr := sdk.Spaces().Get(ctx, cur.spaceId); gErr == nil {
						if step%2 == 0 {
							_, _ = sp.Properties().AttachCollection(ctx, cur.objId, cur.collId)
						} else {
							_, _ = sp.Properties().DetachCollection(ctx, cur.objId, cur.collId)
						}
					}
				case 3:
					// Query / Snapshot / Aggregate reads (including inside a read-only tx).
					if sp, gErr := sdk.Spaces().Get(ctx, cur.spaceId); gErr == nil {
						_, _ = sp.Query(cur.objId, wmDataset).Count(ctx)
						if tx, tErr := sdk.db.ReadTx(ctx); tErr == nil {
							_, _ = sp.Query(cur.objId, wmDataset).Snapshot(tx.Context(), space.QueryOpts{IncludeTotal: true})
							_ = tx.Commit()
						}
						_, _ = sp.Aggregate(cur.objId, wmDataset, `[{"$count":"n"}]`).All(ctx)
					}
				case 4:
					// Inbound sync & readsync registry lookups.
					_, _ = sdk.spaces.GetTree(ctx, cur.spaceId, cur.objId)
					_, _ = sdk.spaces.HasTree(ctx, cur.spaceId, cur.objId)
					_ = sdk.spaces.ShouldPullTree(ctx, cur.spaceId, rawRootId, probeRoot, []string{rawRootId})
					_, _ = sdk.spaces.StoreForReadSync(ctx, cur.spaceId)
				case 5:
					// File pin + file GC sweeps.
					if sp, gErr := sdk.Spaces().Get(ctx, cur.spaceId); gErr == nil {
						_ = sp.Files().Pin(ctx, cur.fileId)
					}
					_ = sdk.filesGC.Sweep(ctx)
					_, _ = sdk.filesGC.FreeUp(ctx, 4096)
				case 6, 7:
					// Plain Evict + reload + re-attach subscribers.
					_ = sdk.Spaces().Evict(ctx, cur.spaceId)
					if sp, gErr := sdk.Spaces().Get(ctx, cur.spaceId); gErr == nil {
						newUnsub := attachSubscribers(sp, cur.objId)
						slotsMu.Lock()
						if slots[idx].spaceId == cur.spaceId {
							oldUnsub := slots[idx].unsub
							slots[idx].unsub = newUnsub
							slotsMu.Unlock()
							if oldUnsub != nil {
								oldUnsub()
							}
						} else {
							slotsMu.Unlock()
							newUnsub()
						}
					}
				case 8, 9:
					// Destructive Delete (OffloadSpace) on slot 0 or 1, then replace with a fresh space.
					if idx > 1 {
						continue
					}
					_ = sdk.Spaces().Delete(ctx, cur.spaceId)
					// Late inbound sync / readsync probes against the deleted space must not resurrect it.
					_, _ = sdk.spaces.GetTree(ctx, cur.spaceId, cur.objId)
					_, _ = sdk.spaces.StoreForReadSync(ctx, cur.spaceId)

					next, cErr := createSlot(workerId*1000 + step)
					if cErr != nil {
						continue
					}
					slotsMu.Lock()
					old := slots[idx]
					slots[idx] = next
					slotsMu.Unlock()
					if old.unsub != nil {
						old.unsub()
					}
				}
			}
		}(w)
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		require.FailNow(t, "concurrent Evict/OffloadSpace stress test deadlocked")
	}
}
