package spaceobjects

import (
	"context"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-sync/app/ocache2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/schema"
	"github.com/anyproto/any-sync-sdk/internal/types"
)

const evictedId = "obj"

type evictFixture struct {
	ctx  context.Context
	st   *Store
	tree *scriptTree
	obj  *object.Object
}

func newEvictFixture(t *testing.T, system []SystemDataset, changes ...crdt.Change) *evictFixture {
	t.Helper()
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "evict.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	st := NewStore(StoreConfig{DB: db, SpaceId: "spaceA", SystemDatasets: system})
	sp := newScriptSpace()
	sp.serve(t, st)
	tree := sp.tree(evictedId)
	for _, ch := range changes {
		tree.add(t, ch)
	}
	obj, err := st.Get(ctx, evictedId)
	require.NoError(t, err)
	return &evictFixture{ctx: ctx, st: st, tree: tree, obj: obj}
}

// declineEviction starts an eviction of the Object, whose tree the caller
// holds locked, and returns while it runs; finish lets it put the Object back.
func (f *evictFixture) declineEviction(t *testing.T) (finish func()) {
	t.Helper()
	entered, release := make(chan struct{}), make(chan struct{})
	f.tree.onTryLock = func() {
		close(entered)
		<-release
	}
	removed := make(chan bool, 1)
	go func() {
		ok, _ := f.st.cache.TryRemove(evictedId)
		removed <- ok
	}()
	requireRecv(t, entered, "the eviction")
	return func() {
		close(release)
		require.False(t, requireRecv(t, removed, "the end of the eviction"))
	}
}

// start runs call and returns once it ended or waits for the Object's key.
func (f *evictFixture) start(t *testing.T, call func()) (done chan struct{}) {
	t.Helper()
	done = make(chan struct{})
	go func() {
		defer close(done)
		call()
	}()
	buf := make([]byte, 4<<20)
	require.Eventually(t, func() bool {
		select {
		case <-done:
			return true
		default:
		}
		stacks := string(buf[:runtime.Stack(buf, true)])
		return strings.Contains(stacks, "ocache2.(*Cache[...]).waitTicketHead(") ||
			strings.Contains(stacks, "ocache2.(*Cache[...]).getSlow(") ||
			strings.Contains(stacks, "spaceobjects.pollCache(")
	}, 10*time.Second, time.Millisecond, "the call neither ended nor waits for the key")
	return done
}

// A writer inside its apply lands a row while the Object is out of the
// cache: being closed, or about to decline. The purge removes that row.
func TestPurge_RemovesTheRowWrittenDuringAnEviction(t *testing.T) {
	purges := map[string]func(*evictFixture) error{
		"MarkTreeDeleted": func(f *evictFixture) error { return f.st.MarkTreeDeleted(f.ctx, evictedId) },
		"PurgeObjects":    func(f *evictFixture) error { return f.st.PurgeObjects(f.ctx, []string{evictedId}) },
	}
	evictions := map[string]func(*testing.T, *evictFixture) (finish func()){
		"closing": func(t *testing.T, f *evictFixture) func() {
			go f.st.Drop(evictedId)
			require.Eventually(t, func() bool {
				_, state := f.st.cache.Peek(evictedId, false)
				return state == ocache2.Held
			}, 10*time.Second, time.Millisecond)
			return func() {}
		},
		"declining": func(t *testing.T, f *evictFixture) func() { return f.declineEviction(t) },
	}
	for purgeName, purge := range purges {
		for evictionName, evict := range evictions {
			t.Run(purgeName+"/"+evictionName, func(t *testing.T) {
				f := newEvictFixture(t, nil)
				applying, apply, written := make(chan struct{}), make(chan struct{}), make(chan error, 1)
				go func() {
					_, err := f.obj.IfIdleForDrain(func() error {
						close(applying)
						<-apply
						ch := cpMemberCreateChange(evictedId)
						ch.ObjectId, ch.VersionId = evictedId, "v1"
						return f.obj.Controller().ApplyChange(f.ctx, ch)
					})
					written <- err
				}()
				requireRecv(t, applying, "the writer")

				finish := evict(t, f)
				var purgeErr error
				purged := f.start(t, func() { purgeErr = purge(f) })
				finish()
				close(apply)
				require.NoError(t, requireRecv(t, written, "the write"))
				requireRecv(t, purged, "the purge")
				require.NoError(t, purgeErr)
				assert.False(t, objectRowExists(t, f.ctx, f.st, evictedId), "the purged object's row is back")
			})
		}
	}
}

// An Object built before a dataset was defined, back in the cache after it
// declined to close, does not serve the Get after EnsureDatasetRegistered.
func TestEnsureDatasetRegistered_EvictsAStaleObjectThatDeclinedToClose(t *testing.T) {
	f := newEvictFixture(t, nil)
	seedTypeObject(t, f.ctx, f.st.db, "spaceA", catTypeId)
	seedDatasetDefs(t, f.ctx, f.st.db, catTypeId, "notes", "a")
	f.st.refreshType(f.ctx, catTypeId)
	notes := types.CollectionName(catTypeId, "notes")
	require.True(t, f.st.DatasetRegistered(notes))
	require.False(t, f.obj.Controller().HasDataset(notes))

	f.tree.Lock()
	finish := f.declineEviction(t)
	ensured := f.start(t, func() { f.st.EnsureDatasetRegistered(f.ctx, evictedId, notes) })
	finish()
	f.tree.Unlock()
	requireRecv(t, ensured, "EnsureDatasetRegistered")

	obj, err := f.st.Get(f.ctx, evictedId)
	require.NoError(t, err)
	assert.True(t, obj.Controller().HasDataset(notes), "the stale Object serves the Get")
}

// A drain restores the deferred local values of an Object that declines to
// close while the drain runs.
func TestDrain_RestoresLocalValuesOfAnObjectThatDeclinedToClose(t *testing.T) {
	const notes = "drain_notes"
	a := &anyenc.Arena{}
	sch := schema.Dataset{IdRule: schema.IdUser, Fields: []schema.Field{
		{Id: "title", Schema: schema.Leaf(schema.KindString)},
		{Id: "pin", Schema: schema.Leaf(schema.KindString), Scope: schema.ScopeLocal},
	}}
	h, err := crdt.NewSchemaHandler(sch)
	require.NoError(t, err)
	f := newEvictFixture(t,
		[]SystemDataset{{DataVersion: "notes-v1", Reg: crdt.HandlerReg{Name: notes, Version: 1, Handler: h, Schema: sch}}},
		crdt.Change{ChangeId: "c1", Dataset: notes, DataVersion: "notes-v1", Records: []crdt.RecordChange{{
			Id: "r1", Upsert: true, Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"title"}, Payload: a.NewString("hello")}},
		}}})
	require.NoError(t, crdt.WriteReindexLocalLeaves(f.ctx, f.st.db, crdt.ReindexLocalBatch{
		ObjectId: evictedId, SpaceId: "spaceA",
		Leaves: []crdt.LocalLeaf{{Dataset: notes, RecordId: "r1", Path: []string{"pin"}, Value: a.NewString("pinned").MarshalTo(nil)}},
	}))

	f.tree.Lock()
	finish := f.declineEviction(t)
	var drainErr error
	drained := f.start(t, func() { drainErr = f.st.Drain(f.ctx) })
	finish()
	f.tree.Unlock()
	requireRecv(t, drained, "the drain")
	require.NoError(t, drainErr)

	rec := f.obj.Controller().Get(f.ctx, notes, "r1")
	require.NotNil(t, rec)
	assert.Equal(t, "pinned", rec.GetString("pin"))
}

// The sweep leaves an Object that declines to close to the cache's TTL, as
// any other resident one.
func TestReindexSweep_SkipsReleaseForAnObjectThatDeclinedToClose(t *testing.T) {
	f := newEvictFixture(t, nil)
	f.st.sweepMu.Lock()
	require.True(t, f.st.ensureSweepContextLocked())
	f.st.sweepMu.Unlock()

	f.tree.Lock()
	finish := f.declineEviction(t)
	swept := f.start(t, func() { f.st.runSweepTask(f.ctx, evictedId) })
	finish()
	f.tree.Unlock()
	requireRecv(t, swept, "the sweep")
	assert.Empty(t, releasedIds(f.st))
}

// HasObjectApplyGap waits for an Object that declines to close rather than
// reporting no gap while the eviction is in flight.
func TestHasObjectApplyGap_WaitsForDeclinedEviction(t *testing.T) {
	f := newEvictFixture(t, nil)

	f.tree.Lock()
	finish := f.declineEviction(t)
	var (
		hasGap bool
		gapErr error
	)
	checked := f.start(t, func() {
		hasGap, gapErr = f.st.HasObjectApplyGap(f.ctx, evictedId)
	})
	f.st.gaps.Set(evictedId, true)
	finish()
	f.tree.Unlock()
	requireRecv(t, checked, "HasObjectApplyGap")
	require.NoError(t, gapErr)
	assert.True(t, hasGap)
}
