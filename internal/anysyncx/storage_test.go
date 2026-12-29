package anysyncx

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	anystorev1 "github.com/anyproto/any-store"
	"github.com/anyproto/any-store/anyenc"
	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/app/logger"
	"github.com/anyproto/any-sync/app/ocache2"
	"github.com/anyproto/any-sync/commonspace/object/acl/list"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/consensus/consensusproto"
	"github.com/anyproto/go-sqlite"
	"github.com/anyproto/go-sqlite/sqlitex"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

// Opening a space store must point sqlite's temp directory at a dir
// under the provider root. Android has no usable entry in sqlite's
// built-in temp-dir candidates, and without one any write tx that
// spills a savepoint sub-journal dies with SQLITE_IOERR — remote
// new-tree pulls never persist (SYN-82).
func TestStorageProviderSqliteTempDir(t *testing.T) {
	root := filepath.Join(t.TempDir(), "anysync")
	p := newStorageProvider(root)
	require.NoError(t, p.Init(nil))
	require.DirExists(t, p.tmpDir())

	db, err := anystorev1.Open(context.Background(), filepath.Join(root, "test.db"), p.anyStoreConfig())
	require.NoError(t, err)
	defer db.Close()

	// temp_store_directory sets the process-global sqlite3_temp_directory,
	// so any fresh connection reflects what the open above configured.
	conn, err := sqlite.OpenConn(":memory:")
	require.NoError(t, err)
	defer conn.Close()
	var got string
	require.NoError(t, sqlitex.ExecuteTransient(conn, "PRAGMA temp_store_directory", &sqlitex.ExecOptions{
		ResultFunc: func(stmt *sqlite.Stmt) error {
			got = stmt.ColumnText(0)
			return nil
		},
	}))
	require.Equal(t, p.tmpDir(), got)
}

// stubSpaceStorage stands in for any-sync's space storage: the provider
// only ever hands it back, so nothing past Id is called.
type stubSpaceStorage struct {
	spacestorage.SpaceStorage
	id string
}

func (s stubSpaceStorage) Id() string { return s.id }

// countingOpen opens a real any-store v1 DB at the space's path and
// counts how often the provider asked for it.
func countingOpen(t *testing.T, p *storageProvider, id string, opens *atomic.Int32) func() (anystorev1.DB, spacestorage.SpaceStorage, error) {
	t.Helper()
	return func() (anystorev1.DB, spacestorage.SpaceStorage, error) {
		opens.Add(1)
		db, err := anystorev1.Open(context.Background(), p.dbPath(id), p.anyStoreConfig())
		if err != nil {
			return nil, nil, err
		}
		return db, stubSpaceStorage{id: id}, nil
	}
}

func newTestProvider(t *testing.T) *storageProvider {
	t.Helper()
	p := newStorageProvider(filepath.Join(t.TempDir(), "anysync"))
	require.NoError(t, p.Init(nil))
	return p
}

func refDB(st spacestorage.SpaceStorage) anystorev1.DB { return st.(*storeRef).e.db }

func requireDBClosed(t *testing.T, db anystorev1.DB) {
	t.Helper()
	_, err := db.ReadTx(context.Background())
	require.ErrorIs(t, err, anystorev1.ErrDBIsClosed)
}

func requireDBOpen(t *testing.T, db anystorev1.DB) {
	t.Helper()
	tx, err := db.ReadTx(context.Background())
	require.NoError(t, err)
	require.NoError(t, tx.Commit())
}

// Holders racing on one space share a single DB; it closes with the last
// reference, and the next holder opens a fresh one.
func TestStorageProviderSharesOneStore(t *testing.T) {
	p := newTestProvider(t)
	ctx := context.Background()
	const id = "space.shared"
	var opens atomic.Int32
	open := countingOpen(t, p, id, &opens)

	const holders = 8
	refs := make([]spacestorage.SpaceStorage, holders)
	var wg sync.WaitGroup
	for i := range refs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			st, err := p.acquire(ctx, id, false, open)
			assert.NoError(t, err)
			refs[i] = st
		}()
	}
	wg.Wait()
	require.EqualValues(t, 1, opens.Load())
	db := refDB(refs[0])
	for _, st := range refs[1:] {
		require.Same(t, db, refDB(st))
	}

	// A second Close on the same reference releases nothing.
	for range 2 {
		require.NoError(t, refs[0].Close(ctx))
	}
	for _, st := range refs[1 : holders-1] {
		require.NoError(t, st.Close(ctx))
	}
	requireDBOpen(t, db)

	require.NoError(t, refs[holders-1].Close(ctx))
	requireDBClosed(t, db)
	p.mu.Lock()
	require.Empty(t, p.stores)
	p.mu.Unlock()

	st, err := p.acquire(ctx, id, false, open)
	require.NoError(t, err)
	require.EqualValues(t, 2, opens.Load())
	requireDBOpen(t, refDB(st))
	require.NoError(t, st.Close(ctx))
}

// A create over an open store is refused without touching it.
func TestStorageProviderCreateOverOpenStore(t *testing.T) {
	p := newTestProvider(t)
	ctx := context.Background()
	const id = "space.exists"
	var opens atomic.Int32
	st, err := p.acquire(ctx, id, false, countingOpen(t, p, id, &opens))
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close(ctx) })

	_, err = p.acquire(ctx, id, true, countingOpen(t, p, id, &opens))
	require.ErrorIs(t, err, spacestorage.ErrSpaceStorageExists)
	require.EqualValues(t, 1, opens.Load())
	requireDBOpen(t, refDB(st))
}

// closeAll closes stores still held, and nothing opens after it.
func TestStorageProviderCloseAll(t *testing.T) {
	p := newTestProvider(t)
	ctx := context.Background()
	const id = "space.shutdown"
	var opens atomic.Int32
	open := countingOpen(t, p, id, &opens)
	st, err := p.acquire(ctx, id, false, open)
	require.NoError(t, err)
	db := refDB(st)

	p.closeAll()
	requireDBClosed(t, db)
	_, err = p.acquire(ctx, id, false, open)
	require.ErrorIs(t, err, errStorageClosed)
	require.NoError(t, st.Close(ctx))
	require.EqualValues(t, 1, opens.Load())
}

// TestStorageProviderOpenPanicFreesTheId checks that an open that
// panics frees its id: the panic reaches the opener, a caller that waited
// on that open runs an open of its own, and closeAll returns.
func TestStorageProviderOpenPanicFreesTheId(t *testing.T) {
	p := newTestProvider(t)
	const id = "space.open.panic"
	errOpen := errors.New("test: open failed")
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	waiter := newJoinCtx(ctx)
	opening := make(chan struct{})
	panicked := make(chan any, 1)
	go func() {
		defer func() { panicked <- recover() }()
		_, _ = p.acquire(context.Background(), id, false, func() (anystorev1.DB, spacestorage.SpaceStorage, error) {
			close(opening)
			// The open fails once another caller waits for it.
			<-waiter.joined
			panic("test: open panicked")
		})
	}()
	recv(t, opening, "the open")
	waited := goErr(func() error {
		_, err := p.acquire(waiter, id, false, func() (anystorev1.DB, spacestorage.SpaceStorage, error) {
			return nil, nil, errOpen
		})
		return err
	})

	assert.Equal(t, "test: open panicked", recv(t, panicked, "the opener"))
	require.ErrorIs(t, recv(t, waited, "the waiting open"), errOpen, "the waiter did not run its own open")
	recv(t, goErr(func() error {
		p.closeAll()
		return nil
	}), "closeAll")
	requireNoEntries(t, p)
}

// TestStorageProviderCloseAllWaitsForALastRelease checks that closeAll,
// waiting for an open whose holder releases the store at once, returns
// only after the store's close has ended, and the store closes once.
func TestStorageProviderCloseAllWaitsForALastRelease(t *testing.T) {
	ctx := context.Background()
	p := newTestProvider(t)
	const id = "space.close.release"
	db := &gatedCloseDB{entered: make(chan struct{}, 2), release: make(chan struct{})}
	releaseClose := sync.OnceFunc(func() { close(db.release) })
	t.Cleanup(releaseClose)
	opening := make(chan struct{})
	released := make(chan error, 1)
	go func() {
		st, err := p.acquire(ctx, id, false, func() (anystorev1.DB, spacestorage.SpaceStorage, error) {
			close(opening)
			// The open ends once closeAll has taken the entries.
			<-p.closeCtx.Done()
			raw, err := anystorev1.Open(ctx, p.dbPath(id), p.anyStoreConfig())
			if err != nil {
				return nil, nil, err
			}
			db.DB = raw
			return db, stubSpaceStorage{id: id}, nil
		})
		if err == nil {
			err = st.Close(ctx)
		}
		released <- err
	}()
	recv(t, opening, "the open")
	closed := goErr(func() error {
		p.closeAll()
		return nil
	})

	recv(t, db.entered, "the store's close")
	requireBlocked(t, closed, "closeAll with the store's close running")
	releaseClose()
	recv(t, closed, "closeAll")
	require.NoError(t, recv(t, released, "the release"))
	assert.EqualValues(t, 1, db.closes.Load())
}

// gatedCloseDB is a DB whose Close reports its start on entered, waits
// for release and counts the calls.
type gatedCloseDB struct {
	anystorev1.DB
	entered chan struct{}
	release chan struct{}
	closes  atomic.Int32
}

func (d *gatedCloseDB) Close() error {
	d.closes.Add(1)
	d.entered <- struct{}{}
	<-d.release
	return d.DB.Close()
}

// A failed space load releases the references it took; a loaded space
// keeps only its own.
func TestStorageProviderLoadScope(t *testing.T) {
	p := newTestProvider(t)
	ctx := context.Background()
	const id = "space.load"
	var opens atomic.Int32
	open := countingOpen(t, p, id, &opens)

	loadCtx, scope := withLoadScope(ctx)
	dropped, err := p.acquire(loadCtx, id, false, open)
	require.NoError(t, err)
	_, err = p.acquire(loadCtx, id, false, open)
	require.NoError(t, err)
	db := refDB(dropped)
	scope.releaseExcept(ctx, nil)
	requireDBClosed(t, db)

	loadCtx, scope = withLoadScope(ctx)
	_, err = p.acquire(loadCtx, id, false, open)
	require.NoError(t, err)
	kept, err := p.acquire(loadCtx, id, false, open)
	require.NoError(t, err)
	scope.releaseExcept(ctx, kept)
	requireDBOpen(t, refDB(kept))
	require.NoError(t, kept.Close(ctx))
	requireDBClosed(t, refDB(kept))
}

func makeTestSpaceCreatePayload(t *testing.T, spaceId string) spacestorage.SpaceStorageCreatePayload {
	t.Helper()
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
	return spacestorage.SpaceStorageCreatePayload{
		AclWithId: &consensusproto.RawRecordWithId{
			Id:      aclRoot.Id,
			Payload: aclRoot.Payload,
		},
		SpaceHeaderWithId: &spacesyncproto.RawSpaceHeaderWithId{
			Id:        spaceId,
			RawHeader: []byte("header"),
		},
		SpaceSettingsWithId: settingsRoot,
	}
}

func hasAddSeqIndex(t *testing.T, db anystorev1.DB) bool {
	t.Helper()
	coll, err := db.OpenCollection(context.Background(), objecttree.CollName)
	require.NoError(t, err)
	want := []string{objecttree.TreeKey, objecttree.AddSeqKey, objecttree.OrderKey}
	return slices.ContainsFunc(coll.GetIndexes(), func(idx anystorev1.Index) bool {
		info := idx.Info()
		return info.Unique && !info.Sparse && slices.Equal(info.Fields, want)
	})
}

func TestStorageProviderEnsureAddSeqIndex(t *testing.T) {
	ctx := context.Background()
	p := newTestProvider(t)
	t.Cleanup(func() { p.closeAll() })

	// CreateSpaceStorage ensures (t, q, o) on a freshly created space store.
	const createdId = "space.created"
	stCreated, err := p.CreateSpaceStorage(ctx, makeTestSpaceCreatePayload(t, createdId))
	require.NoError(t, err)
	assert.True(t, hasAddSeqIndex(t, refDB(stCreated)))
	require.NoError(t, stCreated.Close(ctx))

	// WaitSpaceStorage upgrades an existing store created without (t, q, o) and logs slow builds.
	core, recorded := observer.New(zapcore.InfoLevel)
	prevLog := storageLog
	prevThreshold := slowIndexBuildThreshold
	storageLog = logger.CtxLogger{Logger: zap.New(core)}
	slowIndexBuildThreshold = 0
	t.Cleanup(func() {
		storageLog = prevLog
		slowIndexBuildThreshold = prevThreshold
	})

	const existingId = "space.existing"
	rawDB, err := anystorev1.Open(ctx, p.dbPath(existingId), p.anyStoreConfig())
	require.NoError(t, err)
	_, err = spacestorage.Create(ctx, rawDB, makeTestSpaceCreatePayload(t, existingId))
	require.NoError(t, err)
	assert.False(t, hasAddSeqIndex(t, rawDB), "spacestorage.Create leaves AddSeq index opt-in")
	require.NoError(t, rawDB.Close())

	stOpened, err := p.WaitSpaceStorage(ctx, existingId)
	require.NoError(t, err)
	assert.True(t, hasAddSeqIndex(t, refDB(stOpened)))
	require.NoError(t, stOpened.Close(ctx))

	entries := recorded.FilterMessage("ensure addSeq index").All()
	require.NotEmpty(t, entries)
	var loggedExisting bool
	for _, entry := range entries {
		ctxMap := entry.ContextMap()
		if ctxMap["spaceId"] != existingId {
			continue
		}
		loggedExisting = true
		dur, ok := ctxMap["dur"].(time.Duration)
		require.True(t, ok)
		assert.GreaterOrEqual(t, dur, time.Duration(0))
	}
	assert.True(t, loggedExisting, "expected ensure addSeq index log entry for %s", existingId)

	// After cancelOpens (before closeAll), already-indexed stores still open via the in-memory index check,
	// while unindexed stores abort with errStorageClosed; after closeAll, all opens fail.
	p2 := newTestProvider(t)
	const indexedId = "space.shutdown.indexed"
	stIdx, err := p2.CreateSpaceStorage(ctx, makeTestSpaceCreatePayload(t, indexedId))
	require.NoError(t, err)
	require.NoError(t, stIdx.Close(ctx))

	const unindexedId = "space.shutdown.unindexed"
	rawUnindexed, err := anystorev1.Open(ctx, p2.dbPath(unindexedId), p2.anyStoreConfig())
	require.NoError(t, err)
	_, err = spacestorage.Create(ctx, rawUnindexed, makeTestSpaceCreatePayload(t, unindexedId))
	require.NoError(t, err)
	require.NoError(t, rawUnindexed.Close())

	p2.cancelOpens()
	stIndexedAfterCancel, err := p2.WaitSpaceStorage(ctx, indexedId)
	require.NoError(t, err)
	require.NoError(t, stIndexedAfterCancel.Close(ctx))
	_, err = p2.WaitSpaceStorage(ctx, unindexedId)
	require.ErrorIs(t, err, errStorageClosed)

	p2.closeAll()
	_, err = p2.WaitSpaceStorage(ctx, indexedId)
	require.ErrorIs(t, err, errStorageClosed)
}

func TestStorageProviderEnsureAddSeqIndex_IgnoresCallerCtxCancel(t *testing.T) {
	ctx := context.Background()
	p := newTestProvider(t)
	t.Cleanup(func() { p.closeAll() })

	const id = "space.cancel.caller"
	rawDB, err := anystorev1.Open(ctx, p.dbPath(id), p.anyStoreConfig())
	require.NoError(t, err)
	_, err = spacestorage.Create(ctx, rawDB, makeTestSpaceCreatePayload(t, id))
	require.NoError(t, err)
	require.NoError(t, rawDB.Close())

	openCtx, cancelOpen := context.WithCancel(ctx)
	defer cancelOpen()

	prev := ensureAddSeqIndexFn
	ensureAddSeqIndexFn = func(idxCtx context.Context, db anystorev1.DB) error {
		// Cancel the caller's WaitSpaceStorage ctx mid-open; EnsureAddSeqIndex must keep
		// running on the provider's closeCtx and finish building (t, q, o).
		cancelOpen()
		return prev(idxCtx, db)
	}
	t.Cleanup(func() { ensureAddSeqIndexFn = prev })

	st, err := p.WaitSpaceStorage(openCtx, id)
	require.NoError(t, err)
	assert.True(t, hasAddSeqIndex(t, refDB(st)))
	require.NoError(t, st.Close(ctx))
}

func TestStorageProviderEnsureAddSeqIndex_CancelOpensInterruptsBuild(t *testing.T) {
	ctx := context.Background()
	p := newTestProvider(t)

	core, recorded := observer.New(zapcore.InfoLevel)
	prevLog := storageLog
	prevThreshold := slowIndexBuildThreshold
	storageLog = logger.CtxLogger{Logger: zap.New(core)}
	slowIndexBuildThreshold = 0
	t.Cleanup(func() {
		storageLog = prevLog
		slowIndexBuildThreshold = prevThreshold
	})

	const id = "space.cancel.shutdown"
	rawDB, err := anystorev1.Open(ctx, p.dbPath(id), p.anyStoreConfig())
	require.NoError(t, err)
	_, err = spacestorage.Create(ctx, rawDB, makeTestSpaceCreatePayload(t, id))
	require.NoError(t, err)
	require.NoError(t, rawDB.Close())

	inBuild := make(chan struct{})
	prev := ensureAddSeqIndexFn
	ensureAddSeqIndexFn = func(idxCtx context.Context, _ anystorev1.DB) error {
		close(inBuild)
		<-idxCtx.Done()
		return idxCtx.Err()
	}
	t.Cleanup(func() { ensureAddSeqIndexFn = prev })

	openErrCh := make(chan error, 1)
	go func() {
		_, openErr := p.WaitSpaceStorage(ctx, id)
		openErrCh <- openErr
	}()

	select {
	case <-inBuild:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "ensureAddSeqIndexFn was not entered")
	}
	p.cancelOpens()
	closeDone := make(chan struct{})
	go func() {
		p.closeAll()
		close(closeDone)
	}()

	select {
	case openErr := <-openErrCh:
		require.ErrorIs(t, openErr, errStorageClosed)
	case <-time.After(2 * time.Second):
		require.FailNow(t, "WaitSpaceStorage did not abort on cancelOpens")
	}
	select {
	case <-closeDone:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "closeAll blocked on cancelled index build")
	}

	entries := recorded.FilterMessage("ensure addSeq index canceled").All()
	require.Len(t, entries, 1)
	ctxMap := entries[0].ContextMap()
	assert.Equal(t, id, ctxMap["spaceId"])
	dur, ok := ctxMap["dur"].(time.Duration)
	require.True(t, ok)
	assert.GreaterOrEqual(t, dur, time.Duration(0))
}

func TestAppClose_CancelsIndexBuildBeforeSpaceCacheClose(t *testing.T) {
	ctx := context.Background()
	p := newTestProvider(t)

	const id = "space.appclose.cancel"
	rawDB, err := anystorev1.Open(ctx, p.dbPath(id), p.anyStoreConfig())
	require.NoError(t, err)
	_, err = spacestorage.Create(ctx, rawDB, makeTestSpaceCreatePayload(t, id))
	require.NoError(t, err)
	require.NoError(t, rawDB.Close())

	inBuild := make(chan struct{})
	prev := ensureAddSeqIndexFn
	ensureAddSeqIndexFn = func(idxCtx context.Context, _ anystorev1.DB) error {
		close(inBuild)
		<-idxCtx.Done()
		return idxCtx.Err()
	}
	t.Cleanup(func() { ensureAddSeqIndexFn = prev })

	loadErrCh := make(chan error, 1)
	cache := ocache2.New(func(loadCtx context.Context, spaceId string, _ struct{}) (*spaceRuntime, error) {
		st, openErr := p.WaitSpaceStorage(loadCtx, spaceId)
		loadErrCh <- openErr
		if openErr != nil {
			return nil, openErr
		}
		return nil, st.Close(context.Background())
	}, ocache2.Options{})

	getErrCh := make(chan error, 1)
	go func() {
		_, getErr := cache.Get(ctx, id, struct{}{})
		getErrCh <- getErr
	}()

	select {
	case <-inBuild:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "ensureAddSeqIndexFn was not entered")
	}

	a := &App{
		a:          new(app.App),
		sync:       newSpaceSyncHandler(),
		storage:    p,
		loads:      newLoadSet(),
		spaceCache: cache,
	}
	closeStart := time.Now()
	closeErrCh := make(chan error, 1)
	go func() {
		closeErrCh <- a.Close(ctx)
	}()

	select {
	case closeErr := <-closeErrCh:
		require.NoError(t, closeErr)
		assert.Less(t, time.Since(closeStart), time.Second)
	case <-time.After(2 * time.Second):
		require.FailNow(t, "App.Close stalled waiting on spaceCache.Close before cancelling index build")
	}

	select {
	case loadErr := <-loadErrCh:
		require.ErrorIs(t, loadErr, errStorageClosed)
	case <-time.After(2 * time.Second):
		require.FailNow(t, "WaitSpaceStorage did not return after App.Close")
	}

	select {
	case getErr := <-getErrCh:
		require.Error(t, getErr)
	case <-time.After(2 * time.Second):
		require.FailNow(t, "cache.Get did not return after App.Close")
	}
}

func TestStorageProviderEnsureAddSeqIndex_ErrorIsNonFatal(t *testing.T) {
	ctx := context.Background()
	p := newTestProvider(t)
	t.Cleanup(func() { p.closeAll() })

	prev := ensureAddSeqIndexFn
	ensureAddSeqIndexFn = func(context.Context, anystorev1.DB) error {
		return errors.New("injected index build failure")
	}
	t.Cleanup(func() { ensureAddSeqIndexFn = prev })

	// CreateSpaceStorage must keep the newly created DB file even if index creation fails.
	const createdId = "space.nonfatal.create"
	stCreated, err := p.CreateSpaceStorage(ctx, makeTestSpaceCreatePayload(t, createdId))
	require.NoError(t, err)
	assert.FileExists(t, p.dbPath(createdId))
	assert.False(t, hasAddSeqIndex(t, refDB(stCreated)))
	require.NoError(t, stCreated.Close(ctx))

	// WaitSpaceStorage must also succeed non-fatally when index creation fails.
	stReopened, err := p.WaitSpaceStorage(ctx, createdId)
	require.NoError(t, err)
	assert.False(t, hasAddSeqIndex(t, refDB(stReopened)))
	require.NoError(t, stReopened.Close(ctx))

	// CreateSpaceStorage must also preserve the created DB file when cancelOpens aborts index creation.
	p2 := newTestProvider(t)
	t.Cleanup(func() { p2.closeAll() })
	ensureAddSeqIndexFn = func(idxCtx context.Context, _ anystorev1.DB) error {
		p2.cancelOpens()
		return idxCtx.Err()
	}
	const cancelCreateId = "space.cancel.create"
	_, err = p2.CreateSpaceStorage(ctx, makeTestSpaceCreatePayload(t, cancelCreateId))
	require.ErrorIs(t, err, errStorageClosed)
	assert.FileExists(t, p2.dbPath(cancelCreateId))
}

// A durable provider syncs a space store's WAL on every commit; the
// default leaves it to checkpoints.
func TestStorageProviderSynchronousLevel(t *testing.T) {
	p := newTestProvider(t)
	assert.Equal(t, "normal", p.anyStoreConfig().SQLiteConnectionOptions["synchronous"])
	p.durable = true
	assert.Equal(t, "full", p.anyStoreConfig().SQLiteConnectionOptions["synchronous"])

	// The store opens and writes at that level.
	ctx := context.Background()
	db, err := anystorev1.Open(ctx, p.dbPath("space.durable"), p.anyStoreConfig())
	require.NoError(t, err)
	coll, err := db.Collection(ctx, "c")
	require.NoError(t, err)
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":"a"}`)))
	require.NoError(t, db.Close())
}

// A space store's WAL file is cut back to the size limit by the first
// write after a complete checkpoint.
func TestStorageProviderWALSizeLimit(t *testing.T) {
	p := newTestProvider(t)
	ctx := context.Background()
	path := p.dbPath("space.wal")
	db, err := anystorev1.Open(ctx, path, p.anyStoreConfig())
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	coll, err := db.Collection(ctx, "c")
	require.NoError(t, err)

	walSize := func() int64 {
		st, err := os.Stat(path + "-wal")
		require.NoError(t, err)
		return st.Size()
	}
	// Grow the WAL past the limit, below the commit-time checkpoint.
	payload := strings.Repeat("x", 1024)
	docs := make([]*anyenc.Value, 0, 500)
	for n := 0; walSize() <= walSizeLimit*5/4; {
		require.Less(t, n, 64<<10, "the WAL does not grow past the limit")
		docs = docs[:0]
		for range cap(docs) {
			docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(`{"id":"%d","v":"%s"}`, n, payload)))
			n++
		}
		require.NoError(t, coll.Insert(ctx, docs...))
	}

	require.NoError(t, db.Flush(ctx, 0, anystorev1.FlushModeCheckpointPassive))
	assert.Greater(t, walSize(), int64(walSizeLimit), "a checkpoint alone keeps the file")

	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":"last"}`)))
	assert.LessOrEqual(t, walSize(), int64(walSizeLimit))
}
