package gc

import (
	"context"
	"io"
	"path/filepath"
	"sync"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"
	"github.com/ipfs/go-cid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/files/carfile"
	"github.com/anyproto/any-sync-sdk/internal/files/store"
)

func newStoreWithDB(t *testing.T) (*store.Store, anystore.DB) {
	t.Helper()
	dir := t.TempDir()
	db, err := anystore.Open(context.Background(), filepath.Join(dir, "meta.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	st, err := store.New(context.Background(), filepath.Join(dir, "files"), db)
	require.NoError(t, err)
	return st, db
}

func backdateAccess(t *testing.T, db anystore.DB, root cid.Cid, ts time.Time) {
	t.Helper()
	ctx := context.Background()
	coll, err := db.OpenCollection(ctx, store.FilesCollection)
	require.NoError(t, err)
	mod := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		v.Set("la", a.NewNumberInt(int(ts.Unix())))
		return v, true, nil
	})
	_, err = coll.UpdateId(ctx, spaceId+"/"+root.String(), mod)
	require.NoError(t, err)
}

func TestReclaim_ListedRootWithoutRefStays(t *testing.T) {
	ctx := context.Background()
	st := newStore(t)
	info := addOrphanCar(t, st, 80_000)
	setClocks(t, -time.Second, -time.Second)
	rows := &fakeRows{
		st:     st,
		byRoot: map[string]RootRows{info.Root.String(): {FileIds: []string{"f1"}}},
	}
	svc := New(st, rows, nil)

	require.NoError(t, svc.Sweep(ctx))
	freed, err := svc.FreeUp(ctx, 1<<30)
	require.NoError(t, err)
	assert.Zero(t, freed)
	assert.Equal(t, store.StateComplete, stateOf(t, st, info.Root))
}

func TestFreeUp_IntentMarkedCarDoesNotCutOffBudget(t *testing.T) {
	ctx := context.Background()
	st, db := newStoreWithDB(t)
	marked := addOrphanCar(t, st, 80_000)
	evictable := addFile(t, st, 80_000, "f-durable")
	backdateAccess(t, db, marked.Root, time.Now().Add(-2*time.Hour))
	backdateAccess(t, db, evictable.Root, time.Now().Add(-time.Hour))
	require.NoError(t, st.SetKV(ctx, store.IntentKey(spaceId, marked.Root, "a1"), "owner1"))
	setClocks(t, -time.Second, StalePartialTTL)

	rows := &fakeRows{
		st: st,
		m:  map[string]rowFact{"f-durable": {durable: true, exists: true}},
	}
	freed, err := New(st, rows, nil).FreeUp(ctx, marked.Size)
	require.NoError(t, err)
	assert.Equal(t, evictable.Size, freed, "intent-marked CAR must not count toward planned budget")
	assert.Equal(t, store.StateComplete, stateOf(t, st, marked.Root))
	assert.Equal(t, store.StateOffload, stateOf(t, st, evictable.Root))
}

func TestFreeUp_StaleIntentOnDurableFile(t *testing.T) {
	ctx := context.Background()
	for name, tc := range map[string]struct {
		grace time.Duration
		freed bool
	}{
		"crashed attach":   {grace: -time.Second, freed: true},
		"attach in flight": {grace: time.Hour},
	} {
		t.Run(name, func(t *testing.T) {
			st := newStore(t)
			info := addFile(t, st, 80_000, "f1")
			require.NoError(t, st.SetKV(ctx, store.IntentKey(spaceId, info.Root, "a1"), "owner1"))
			setClocks(t, tc.grace, StalePartialTTL)
			rows := &fakeRows{st: st, m: map[string]rowFact{"f1": {durable: true, exists: true}}}
			freed, err := New(st, rows, nil).FreeUp(ctx, 1<<30)
			require.NoError(t, err)
			assert.Equal(t, tc.freed, freed == info.Size)
		})
	}
}

func TestFreeUp_NewIntentKeepsDurableFile(t *testing.T) {
	ctx := context.Background()
	st := newStore(t)
	info := addFile(t, st, 80_000, "f1")
	setClocks(t, -time.Second, StalePartialTTL)
	rows := &fakeRows{st: st, m: map[string]rowFact{"f1": {durable: true, exists: true}}}
	rows.onSpaceFiles = func() {
		require.NoError(t, st.SetKV(ctx, store.IntentKey(spaceId, info.Root, "new"), "owner1"))
	}
	freed, err := New(st, rows, nil).FreeUp(ctx, 1<<30)
	require.NoError(t, err)
	assert.Zero(t, freed)
}

func TestSweep_DeadRefsAndStaleEmptyIntentDeleteInOnePass(t *testing.T) {
	ctx := context.Background()
	st := newStore(t)
	info := addFile(t, st, 80_000, "fdead")
	require.NoError(t, st.SetKV(ctx, store.IntentKey(spaceId, info.Root, "stale"), "owner1"))
	setClocks(t, -time.Second, StalePartialTTL)

	require.NoError(t, New(st, &fakeRows{st: st, m: map[string]rowFact{}}, nil).Sweep(ctx))
	assert.Equal(t, "gone", stateOf(t, st, info.Root))
	assert.Empty(t, intentsOf(t, st, info.Root))
}

func TestFreeUp_ConcurrentCallsCountBytesOnce(t *testing.T) {
	ctx := context.Background()
	for _, durable := range []bool{true, false} {
		st := newStore(t)
		info := addFile(t, st, 80_000, "f1")
		setClocks(t, -time.Second, -time.Second)
		var gate sync.WaitGroup
		gate.Add(2)
		rows := &fakeRows{
			st: st,
			m:  map[string]rowFact{"f1": {durable: true, exists: durable}},
			onSpaceFiles: func() {
				gate.Done()
				gate.Wait()
			},
		}
		svc := New(st, rows, nil)
		var (
			wg    sync.WaitGroup
			freed [2]int64
		)
		for i := range freed {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				var err error
				freed[idx], err = svc.FreeUp(ctx, 1<<30)
				assert.NoError(t, err)
			}(i)
		}
		wg.Wait()
		assert.Equal(t, info.Size, freed[0]+freed[1])
	}
}

func TestFreeUp_ConcurrentDirectOffloadCountsZero(t *testing.T) {
	ctx := context.Background()
	st := newStore(t)
	info := addFile(t, st, 80_000, "f1")
	rows := &fakeRows{
		st: st,
		m:  map[string]rowFact{"f1": {durable: true, exists: true}},
		onSpaceFiles: func() {
			require.NoError(t, st.Offload(ctx, spaceId, info.Root))
		},
	}
	freed, err := New(st, rows, nil).FreeUp(ctx, 1<<30)
	require.NoError(t, err)
	assert.Zero(t, freed)
	assert.Equal(t, store.StateOffload, stateOf(t, st, info.Root))
}

func TestSweep_TouchedPartialStays(t *testing.T) {
	ctx := context.Background()
	st, db := newStoreWithDB(t)
	info := addPartial(t, st, 130_000, "f1")
	backdateAccess(t, db, info.Root, time.Now().Add(-10*time.Second))
	setClocks(t, time.Hour, 5*time.Second)
	rows := &fakeRows{
		st: st,
		m:  map[string]rowFact{"f1": {durable: true, exists: true}},
		onSpaceFiles: func() {
			require.NoError(t, st.Touch(ctx, spaceId, info.Root))
		},
	}
	require.NoError(t, New(st, rows, nil).Sweep(ctx))
	assert.Equal(t, store.StatePartial, stateOf(t, st, info.Root))
}

func TestSweep_CompletedPartialStays(t *testing.T) {
	ctx := context.Background()
	st := newStore(t)
	info, finish := addAlmostComplete(t, st, 130_000, "f1")
	setClocks(t, time.Hour, -time.Second)
	rows := &fakeRows{
		st:           st,
		m:            map[string]rowFact{"f1": {durable: true, exists: true}},
		onSpaceFiles: finish,
	}
	require.NoError(t, New(st, rows, nil).Sweep(ctx))
	assert.Equal(t, store.StateComplete, stateOf(t, st, info.Root))
}

func addAlmostComplete(t *testing.T, st *store.Store, size int, ref string) (store.Info, func()) {
	t.Helper()
	ctx := context.Background()
	scratch := newStore(t)
	src := addFile(t, scratch, size, ref)
	from, err := scratch.Open(ctx, spaceId, src.Root)
	require.NoError(t, err)
	t.Cleanup(func() { _ = from.Close() })

	car, err := io.ReadAll(io.NewSectionReader(from, 0, src.Size))
	require.NoError(t, err)
	hdr, err := carfile.ParseHeader(car[:4096])
	require.NoError(t, err)
	info, err := st.CreateSparse(ctx, spaceId, car[:4096], car[hdr.IndexOffset:], ref)
	require.NoError(t, err)
	to, err := st.Open(ctx, spaceId, info.Root)
	require.NoError(t, err)
	t.Cleanup(func() { _ = to.Close() })

	return info, func() {
		for i := range to.NumBlocks() {
			if to.HasSection(i) {
				continue
			}
			c := to.Section(i).Cid
			data, rerr := from.ReadBlock(ctx, c)
			require.NoError(t, rerr)
			require.NoError(t, to.WriteBlock(ctx, c, data))
		}
		require.True(t, to.Complete())
	}
}
