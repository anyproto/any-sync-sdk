package anysyncx

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	anystorev1 "github.com/anyproto/any-store"
	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/app/logger"
	"github.com/anyproto/any-sync/app/ocache"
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

// A delete waits for the remaining holder, refuses new ones meanwhile,
// then closes the DB and removes its files.
func TestStorageProviderDeleteWaitsForHolders(t *testing.T) {
	p := newTestProvider(t)
	ctx := context.Background()
	const id = "space.delete"
	var opens atomic.Int32
	open := countingOpen(t, p, id, &opens)
	st, err := p.acquire(ctx, id, false, open)
	require.NoError(t, err)
	db := refDB(st)

	deleted := make(chan error, 1)
	go func() { deleted <- p.DeleteSpaceStorageFile(ctx, id) }()
	require.Eventually(t, func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		e := p.stores[id]
		return e != nil && e.deleting
	}, 5*time.Second, time.Millisecond)
	_, err = p.acquire(ctx, id, false, open)
	require.ErrorIs(t, err, errStorageDeleting)
	select {
	case err := <-deleted:
		t.Fatalf("delete finished under a holder: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	require.NoError(t, st.Close(ctx))
	select {
	case err := <-deleted:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("delete did not finish after the holder released")
	}
	requireDBClosed(t, db)
	require.NoFileExists(t, p.dbPath(id))
	require.False(t, p.SpaceExists(id))

	_, err = p.acquire(ctx, id, false, func() (anystorev1.DB, spacestorage.SpaceStorage, error) {
		return nil, nil, spacestorage.ErrSpaceStorageMissing
	})
	require.ErrorIs(t, err, spacestorage.ErrSpaceStorageMissing)
}

// A holder that never releases cannot block a delete past the drain
// bound; its late Close is harmless.
func TestStorageProviderDeleteClosesHeldStoreAfterTimeout(t *testing.T) {
	prev := storeDrainTimeout
	storeDrainTimeout = 50 * time.Millisecond
	t.Cleanup(func() { storeDrainTimeout = prev })

	p := newTestProvider(t)
	ctx := context.Background()
	const id = "space.leaked"
	var opens atomic.Int32
	st, err := p.acquire(ctx, id, false, countingOpen(t, p, id, &opens))
	require.NoError(t, err)
	db := refDB(st)

	require.NoError(t, p.DeleteSpaceStorageFile(ctx, id))
	requireDBClosed(t, db)
	require.NoFileExists(t, p.dbPath(id))
	require.NoError(t, st.Close(ctx))
}

// Deleting a space nobody holds removes its files; deleting a missing
// one is not an error.
func TestStorageProviderDeleteUnopened(t *testing.T) {
	p := newTestProvider(t)
	ctx := context.Background()
	const id = "space.cold"
	var opens atomic.Int32
	st, err := p.acquire(ctx, id, false, countingOpen(t, p, id, &opens))
	require.NoError(t, err)
	require.NoError(t, st.Close(ctx))
	require.FileExists(t, p.dbPath(id))

	require.NoError(t, p.DeleteSpaceStorageFile(ctx, id))
	require.NoFileExists(t, p.dbPath(id))
	require.NoError(t, p.DeleteSpaceStorageFile(ctx, id))
	p.mu.Lock()
	require.Empty(t, p.stores)
	p.mu.Unlock()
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

// A claim refuses new holders before the space's own reference goes, so
// no load can reopen the store between an eviction and the removal.
func TestStorageProviderClaimBlocksOpens(t *testing.T) {
	p := newTestProvider(t)
	ctx := context.Background()
	const id = "space.claimed"
	var opens atomic.Int32
	open := countingOpen(t, p, id, &opens)
	loaded, err := p.acquire(ctx, id, false, open)
	require.NoError(t, err)
	db := refDB(loaded)

	claim, err := p.ClaimSpaceStorage(ctx, id)
	require.NoError(t, err)
	_, err = p.acquire(ctx, id, false, open)
	require.ErrorIs(t, err, errStorageDeleting)
	_, err = p.ClaimSpaceStorage(ctx, id)
	require.ErrorIs(t, err, errStorageDeleting)

	require.NoError(t, loaded.Close(ctx))
	requireDBOpen(t, db)
	require.NoError(t, claim.Delete(ctx))
	requireDBClosed(t, db)
	require.NoFileExists(t, p.dbPath(id))
	require.EqualValues(t, 1, opens.Load())
}

// Releasing a claim gives the store back: a held store stays open and
// shared, and one whose last holder left during the claim closes.
func TestStorageProviderClaimRelease(t *testing.T) {
	p := newTestProvider(t)
	ctx := context.Background()
	const id = "space.released"
	var opens atomic.Int32
	open := countingOpen(t, p, id, &opens)
	held, err := p.acquire(ctx, id, false, open)
	require.NoError(t, err)
	db := refDB(held)

	claim, err := p.ClaimSpaceStorage(ctx, id)
	require.NoError(t, err)
	claim.Release()
	again, err := p.acquire(ctx, id, false, open)
	require.NoError(t, err)
	require.Same(t, db, refDB(again))
	require.NoError(t, again.Close(ctx))

	claim, err = p.ClaimSpaceStorage(ctx, id)
	require.NoError(t, err)
	require.NoError(t, held.Close(ctx))
	requireDBOpen(t, db)
	claim.Release()
	requireDBClosed(t, db)
	require.FileExists(t, p.dbPath(id))

	reopened, err := p.acquire(ctx, id, false, open)
	require.NoError(t, err)
	require.EqualValues(t, 2, opens.Load())
	require.NoError(t, reopened.Close(ctx))

	// A claim on a store nobody holds is a placeholder; releasing it
	// leaves nothing behind.
	claim, err = p.ClaimSpaceStorage(ctx, id)
	require.NoError(t, err)
	claim.Release()
	p.mu.Lock()
	require.Empty(t, p.stores)
	p.mu.Unlock()
}

// A delete removes the files even when its ctx has ended: the offload
// that calls it has already dropped the space's collections, and a kept
// file would wait for a restart.
func TestStorageProviderDeleteIgnoresCancelledCtx(t *testing.T) {
	prev := storeDrainTimeout
	storeDrainTimeout = 50 * time.Millisecond
	t.Cleanup(func() { storeDrainTimeout = prev })

	p := newTestProvider(t)
	const id = "space.cancelled"
	var opens atomic.Int32
	held, err := p.acquire(context.Background(), id, false, countingOpen(t, p, id, &opens))
	require.NoError(t, err)
	db := refDB(held)

	claim, err := p.ClaimSpaceStorage(context.Background(), id)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.NoError(t, claim.Delete(ctx))
	requireDBClosed(t, db)
	require.NoFileExists(t, p.dbPath(id))
	require.NoError(t, held.Close(context.Background()))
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
	t.Cleanup(p.closeAll)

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
	t.Cleanup(p.closeAll)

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

type testCachedSpace struct {
	st spacestorage.SpaceStorage
}

func (s *testCachedSpace) Close() error {
	return s.st.Close(context.Background())
}

func (s *testCachedSpace) TryClose(time.Duration) (bool, error) {
	return true, s.Close()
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
	cache := ocache.New(func(loadCtx context.Context, spaceId string) (ocache.Object, error) {
		st, openErr := p.WaitSpaceStorage(loadCtx, spaceId)
		loadErrCh <- openErr
		if openErr != nil {
			return nil, openErr
		}
		return &testCachedSpace{st: st}, nil
	}).(spaceCache)

	getErrCh := make(chan error, 1)
	go func() {
		_, getErr := cache.Get(ctx, id)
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
	t.Cleanup(p.closeAll)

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
	t.Cleanup(p2.closeAll)
	ensureAddSeqIndexFn = func(idxCtx context.Context, _ anystorev1.DB) error {
		p2.cancelOpens()
		return idxCtx.Err()
	}
	const cancelCreateId = "space.cancel.create"
	_, err = p2.CreateSpaceStorage(ctx, makeTestSpaceCreatePayload(t, cancelCreateId))
	require.ErrorIs(t, err, errStorageClosed)
	assert.FileExists(t, p2.dbPath(cancelCreateId))
}
