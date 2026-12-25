package spaceobjects

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"
	"github.com/anyproto/any-sync/app/ocache2"
	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/headsync/headstorage"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/synctree/updatelistener"
	"github.com/anyproto/any-sync/commonspace/object/tree/treestorage"
	"github.com/anyproto/any-sync/commonspace/objecttreebuilder"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/readstate"
	"github.com/anyproto/any-sync-sdk/space"
)

// gatedSpace counts its tree opens and runs open before each.
type gatedSpace struct {
	commonspace.Space
	opens *atomic.Int32
	open  func() error
}

func (s gatedSpace) TreeBuilder() objecttreebuilder.TreeBuilder {
	return gatedTreeBuilder{TreeBuilder: s.Space.TreeBuilder(), space: s}
}

type gatedTreeBuilder struct {
	objecttreebuilder.TreeBuilder
	space gatedSpace
}

func (b gatedTreeBuilder) BuildTree(ctx context.Context, id string, opts objecttreebuilder.BuildTreeOpts) (objecttree.ObjectTree, error) {
	b.space.opens.Add(1)
	if b.space.open != nil {
		if err := b.space.open(); err != nil {
			return nil, err
		}
	}
	return b.TreeBuilder.BuildTree(ctx, id, opts)
}

func (b gatedTreeBuilder) PutTree(ctx context.Context, p treestorage.TreeStorageCreatePayload, l updatelistener.UpdateListener) (objecttree.ObjectTree, error) {
	b.space.opens.Add(1)
	return b.TreeBuilder.PutTree(ctx, p, l)
}

// readFixture is a store over the database "subject", whose rows hold every
// change of objectId.
type readFixture struct {
	t        *testing.T
	env      *loadEnv
	objectId string
	st       *Store
	opens    atomic.Int32
}

const readFixtureChanges = 6

// start opens the store at the given handler version; open runs before every
// tree open.
func (f *readFixture) start(version int, open func() error) {
	f.t.Helper()
	sp := gatedSpace{Space: f.env.space(f.t), opens: &f.opens, open: open}
	f.st, _ = storeOver{db: "subject", space: sp, version: version}.open(f.t, f.env)
}

// texts reads the rows through ctrl.
func (f *readFixture) texts(ctrl *crdt.Controller) map[string]string {
	f.t.Helper()
	docs, err := ctrl.ListRecords(f.env.ctx, ltDataset)
	require.NoError(f.t, err)
	out := map[string]string{}
	for _, d := range docs {
		out[d.GetString("id")] = d.GetString(ltText)
	}
	return out
}

func (f *readFixture) read() *crdt.Controller {
	f.t.Helper()
	ctrl, err := f.st.ReadController(f.env.ctx, f.objectId, ltDataset)
	require.NoError(f.t, err)
	return ctrl
}

// markDeleted queues the object for deletion in head storage alone.
func (f *readFixture) markDeleted() {
	f.t.Helper()
	status := headstorage.DeletedStatusQueued
	require.NoError(f.t, f.st.cs.Storage().HeadStorage().UpdateEntry(f.env.ctx, headstorage.HeadsUpdate{Id: f.objectId, DeletedStatus: &status}))
}

// newReadFixture writes the object and closes its store; start opens a new one.
func newReadFixture(t *testing.T) *readFixture {
	t.Helper()
	f := &readFixture{t: t, env: newLoadEnv(t, "a")}
	w := f.env.open(t, "subject", 1)
	f.objectId, _ = w.createWithHistory(readFixtureChanges)
	w.close()
	return f
}

func TestReadController_CurrentRowsNeedNoTree(t *testing.T) {
	f := newReadFixture(t)
	f.start(1, nil)
	assert.True(t, f.st.RowsCurrent(f.env.ctx, f.objectId))
	ctrl := f.read()
	assert.Equal(t, ltExpectedTexts(readFixtureChanges), f.texts(ctrl))
	assert.Same(t, ctrl, f.read(), "one reader serves later reads")

	unknown, err := f.st.ReadController(f.env.ctx, f.objectId, "no-such-dataset")
	require.NoError(t, err)
	assert.False(t, unknown.HasDataset("no-such-dataset"))

	assert.Zero(t, f.opens.Load())
	assert.Nil(t, f.st.PeekLoaded(f.objectId))
}

// Whatever only a load repairs or knows sends the read through the load.
func TestReadController_FallsBackToTheLoad(t *testing.T) {
	for _, tc := range []struct {
		name    string
		version int
		prepare func(t *testing.T, f *readFixture)
	}{
		{name: "changes not applied", prepare: func(t *testing.T, f *readFixture) {
			w := f.env.open(t, "ahead", 1)
			w.write(w.get(f.objectId), ltRecords[0], "v0")
			w.close()
			f.start(1, nil)
		}},
		{name: "stale handler version", prepare: func(t *testing.T, f *readFixture) { f.start(2, nil) }},
		{name: "interrupted rebuild", prepare: func(t *testing.T, f *readFixture) {
			f.env.interrupt(t, "subject", f.objectId, 2)
			f.start(2, nil)
		}},
		{name: "recorded gap", prepare: func(t *testing.T, f *readFixture) {
			f.start(1, nil)
			f.st.gaps.Set(f.objectId, true)
		}},
		{name: "local values waiting", prepare: func(t *testing.T, f *readFixture) {
			f.start(1, nil)
			require.NoError(t, crdt.WriteReindexLocalLeaves(f.env.ctx, f.st.db, crdt.ReindexLocalBatch{
				ObjectId: f.objectId, SpaceId: f.env.spaceId,
				Leaves: []crdt.LocalLeaf{{Dataset: ltDataset, RecordId: ltRecords[0], Path: []string{ltPin}, Value: (&anyenc.Arena{}).NewNumberInt(5).MarshalTo(nil)}},
			}))
		}},
		{name: "rows purged", prepare: func(t *testing.T, f *readFixture) {
			f.start(1, nil)
			coll, err := f.st.metaCollection(f.env.ctx)
			require.NoError(t, err)
			_, err = coll.UpdateId(f.env.ctx, f.objectId, query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
				v.Set("del", a.NewTrue())
				return v, true, nil
			}))
			require.NoError(t, err)
		}},
		{name: "read state not seeded", prepare: func(t *testing.T, f *readFixture) {
			f.start(1, nil)
			coll, err := f.st.db.OpenCollection(f.env.ctx, readstate.StateCollectionName)
			require.NoError(t, err)
			_, err = coll.Find(nil).Delete(f.env.ctx)
			require.NoError(t, err)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newReadFixture(t)
			tc.prepare(t, f)
			assert.False(t, f.st.RowsCurrent(f.env.ctx, f.objectId))
			f.opens.Store(0)
			ctrl := f.read()
			assert.Positive(t, f.opens.Load())
			obj := f.st.PeekLoaded(f.objectId)
			require.NotNil(t, obj)
			assert.Same(t, obj.Controller(), ctrl)
			assert.Len(t, f.texts(ctrl), len(ltRecords))
			assert.Same(t, ctrl, f.read(), "a loaded object serves its reads")
		})
	}
}

func TestReadController_AbsentObject(t *testing.T) {
	f := newReadFixture(t)
	f.start(1, nil)
	_, err := f.st.ReadController(f.env.ctx, "no-such-object", "no-such-dataset")
	assert.ErrorIs(t, err, space.ErrObjectNotFound)

	f.opens.Store(0)
	f.read()
	require.Zero(t, f.opens.Load())
	f.markDeleted()
	assert.False(t, f.st.RowsCurrent(f.env.ctx, f.objectId))
	f.read()
	assert.Positive(t, f.opens.Load(), "the tree decides what a deleted object answers")
}

// keepDoc stores a document as it is.
var keepDoc = query.ModifyFunc(func(_ *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) { return v, true, nil })

func TestReadController_SelectiveStub(t *testing.T) {
	f := newReadFixture(t)
	f.start(1, nil)
	f.st.selective = map[string]struct{}{"other": {}}
	assert.True(t, f.st.RowsCurrent(f.env.ctx, f.objectId))
	coll, err := f.st.skiplistColl(f.env.ctx)
	require.NoError(t, err)
	_, err = coll.UpsertId(f.env.ctx, f.objectId, keepDoc)
	require.NoError(t, err)
	assert.False(t, f.st.RowsCurrent(f.env.ctx, f.objectId))
}

// A read does not wait for a load that another call started, and a load that
// fails leaves nothing behind.
func TestReadController_DuringALoad(t *testing.T) {
	f := newReadFixture(t)
	failed := errors.New("tree open failed")
	entered, result := make(chan struct{}), make(chan error)
	f.start(1, func() error {
		entered <- struct{}{}
		return <-result
	})
	load := func() chan error {
		done := make(chan error, 1)
		go func() {
			_, err := f.st.Get(f.env.ctx, f.objectId)
			done <- err
		}()
		requireRecv(t, entered, "the tree open")
		return done
	}

	done := load()
	assert.True(t, f.st.RowsCurrent(f.env.ctx, f.objectId))
	during := f.read()
	assert.Equal(t, ltExpectedTexts(readFixtureChanges), f.texts(during))
	result <- failed
	require.ErrorIs(t, requireRecv(t, done, "the failed load"), failed)
	assert.False(t, during.HasCachedCollection(ltDataset), "the failed load closed the handles")
	assert.Equal(t, ltExpectedTexts(readFixtureChanges), f.texts(during), "a late read reopens by name")
	assert.Equal(t, ltExpectedTexts(readFixtureChanges), f.texts(f.read()))

	done = load()
	during = f.read()
	f.markDeleted()
	assert.False(t, f.st.RowsCurrent(f.env.ctx, f.objectId), "deleted while it loads")
	live := headstorage.DeletedStatusNotDeleted
	require.NoError(t, f.st.cs.Storage().HeadStorage().UpdateEntry(f.env.ctx, headstorage.HeadsUpdate{Id: f.objectId, DeletedStatus: &live}))
	result <- nil
	require.NoError(t, requireRecv(t, done, "the load"))
	assert.Same(t, f.st.PeekLoaded(f.objectId).Controller(), during)
}

// A load goes on after its only caller left, and still serves reads.
func TestReadController_DuringAnAbandonedLoad(t *testing.T) {
	f := newReadFixture(t)
	entered, release := make(chan struct{}), make(chan struct{})
	f.start(1, func() error {
		close(entered)
		<-release
		return nil
	})
	defer close(release)
	loadCtx, leave := context.WithCancel(f.env.ctx)
	left := make(chan error, 1)
	go func() {
		_, err := f.st.Get(loadCtx, f.objectId)
		left <- err
	}()
	requireRecv(t, entered, "the tree open")
	leave()
	require.ErrorIs(t, requireRecv(t, left, "the caller"), context.Canceled)
	_, state := f.st.cache.Peek(f.objectId, false)
	require.Equal(t, ocache2.Held, state)

	ctx, cancel := context.WithTimeout(f.env.ctx, 5*time.Second)
	defer cancel()
	ctrl, err := f.st.ReadController(ctx, f.objectId, ltDataset)
	require.NoError(t, err)
	assert.Equal(t, ltExpectedTexts(readFixtureChanges), f.texts(ctrl))
}

// A load of rows that need it keeps the reads waiting for its outcome.
func TestReadController_WaitsForALoadThatRepairs(t *testing.T) {
	f := newReadFixture(t)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	f.start(2, func() error {
		once.Do(func() { close(entered) })
		<-release
		return nil
	})
	loaded := make(chan error, 1)
	go func() {
		_, err := f.st.Get(f.env.ctx, f.objectId)
		loaded <- err
	}()
	requireRecv(t, entered, "the tree open")
	got := make(chan *crdt.Controller, 1)
	go func() {
		ctrl, _ := f.st.ReadController(f.env.ctx, f.objectId, ltDataset)
		got <- ctrl
	}()
	select {
	case <-got:
		require.FailNow(t, "read the rows a rebuild is about to replace")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	assert.Equal(t, ltExpectedTexts(readFixtureChanges), f.texts(requireRecv(t, got, "the read")))
	require.NoError(t, requireRecv(t, loaded, "the load"))
}

// The object's load closes the reader's handles before it opens its own.
func TestReadController_LoadTakesOverFromTheReader(t *testing.T) {
	f := newReadFixture(t)
	f.start(1, nil)
	reader := f.read()
	f.texts(reader)
	require.True(t, reader.HasCachedCollection(ltDataset))

	obj, err := f.st.Get(f.env.ctx, f.objectId)
	require.NoError(t, err)
	assert.NotSame(t, reader, obj.Controller())
	assert.False(t, reader.HasCachedCollection(ltDataset))
	assert.Zero(t, f.st.readers.Len())
	s := &loadSession{t: t, env: f.env, db: f.st.db, st: f.st}
	s.write(obj, ltRecords[0], "new")
	assert.Equal(t, "new", f.texts(f.read())[ltRecords[0]])
	assert.Equal(t, "new", f.texts(reader)[ltRecords[0]], "a retained reader reopens by name")

	f.st.Drop(f.objectId)
	assert.Equal(t, "new", f.texts(f.read())[ltRecords[0]])
	assert.Nil(t, f.st.PeekLoaded(f.objectId))
	_, state := f.st.cache.Peek(f.objectId, false)
	assert.Equal(t, ocache2.Miss, state)
}

// Reads, writes and evictions of one object at once: every read sees every
// record, and no write meets a handle a reader closed.
func TestReadController_ConcurrentWithWritesAndEvictions(t *testing.T) {
	f := newReadFixture(t)
	f.start(1, nil)
	s := &loadSession{t: t, env: f.env, db: f.st.db, st: f.st}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				ctrl, err := f.st.ReadController(f.env.ctx, f.objectId, ltDataset)
				if !assert.NoError(t, err) {
					return
				}
				docs, err := ctrl.ListRecords(f.env.ctx, ltDataset)
				if !assert.NoError(t, err) || !assert.Len(t, docs, len(ltRecords)) {
					return
				}
			}
		})
	}
	for i := range 60 {
		obj, err := f.st.Get(f.env.ctx, f.objectId)
		require.NoError(t, err)
		s.write(obj, ltRecords[i%len(ltRecords)], "w")
		f.st.Drop(f.objectId)
		time.Sleep(time.Millisecond)
	}
	close(stop)
	wg.Wait()
}

// Reads that meet one eviction don't wait for each other, and keep no load out.
func TestReadController_ManyReadsMeetAnEviction(t *testing.T) {
	const readers, rounds = 16, 10
	f := newReadFixture(t)
	f.start(1, nil)
	ctx, cancel := context.WithTimeout(f.env.ctx, 20*time.Second)
	defer cancel()
	for range rounds {
		_, err := f.st.Get(ctx, f.objectId)
		require.NoError(t, err)
		var wg sync.WaitGroup
		for range readers {
			wg.Go(func() {
				for f.st.PeekLoaded(f.objectId) != nil && ctx.Err() == nil {
					runtime.Gosched()
				}
				_, err := f.st.ReadController(ctx, f.objectId, ltDataset)
				assert.NoError(t, err)
			})
		}
		time.Sleep(time.Millisecond)
		f.st.Drop(f.objectId)
		_, err = f.st.Get(ctx, f.objectId)
		require.NoError(t, err)
		wg.Wait()
	}
}

// A read that meets an eviction waits for its outcome, and uses the object
// that declined to close.
func TestReadController_DuringADeclinedEviction(t *testing.T) {
	f := newEvictFixture(t, nil)
	f.tree.Lock()
	finish := f.declineEviction(t)
	var ctrl *crdt.Controller
	done := f.start(t, func() { ctrl, _ = f.st.ReadController(f.ctx, evictedId, "") })
	finish()
	f.tree.Unlock()
	requireRecv(t, done, "the read")
	assert.Same(t, f.obj.Controller(), ctrl)
}
