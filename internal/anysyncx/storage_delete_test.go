package anysyncx

import (
	"bytes"
	"context"
	"os"
	"sync/atomic"
	"testing"

	anystorev1 "github.com/anyproto/any-store"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// blockingCloseDB is a DB whose Close waits for release.
type blockingCloseDB struct {
	anystorev1.DB
	closing chan struct{}
	release chan struct{}
}

func (d *blockingCloseDB) Close() error {
	close(d.closing)
	<-d.release
	return d.DB.Close()
}

// deleteStore removes a store nobody holds with its companions and
// announces the change; a missing file is not an error and is announced
// too.
func TestStorageProviderDeleteStore(t *testing.T) {
	ctx := context.Background()
	p := newTestProvider(t)
	changes := countSetChanges(p)
	const id = "space.delete"
	path := p.dbPath(id)
	st, err := p.CreateSpaceStorage(ctx, makeTestSpaceCreatePayload(t, id))
	require.NoError(t, err)
	require.NoError(t, st.Close(ctx))
	for _, suffix := range []string{"-wal", "-shm", ".lock"} {
		require.NoError(t, os.WriteFile(path+suffix, []byte("x"), 0o600))
	}
	require.EqualValues(t, 1, changes.Load())

	require.NoError(t, p.deleteStore(ctx, id))
	requireNoStoreFiles(t, path)
	assert.False(t, p.SpaceExists(id))
	assert.EqualValues(t, 2, changes.Load())
	requireNoEntries(t, p)
	_, err = p.WaitSpaceStorage(ctx, id)
	require.ErrorIs(t, err, spacestorage.ErrSpaceStorageMissing)

	require.NoError(t, p.deleteStore(ctx, id))
	assert.EqualValues(t, 3, changes.Load())
	requireNoEntries(t, p)
}

// deleteStore of a store nobody holds removes it even when its ctx has
// ended: an offload whose collections are dropped keeps no file.
func TestStorageProviderDeleteStore_EndedCtx(t *testing.T) {
	p := newTestProvider(t)
	const id = "space.delete.ended"
	var opens atomic.Int32
	st, err := p.acquire(context.Background(), id, false, countingOpen(t, p, id, &opens))
	require.NoError(t, err)
	require.NoError(t, st.Close(context.Background()))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.NoError(t, p.deleteStore(ctx, id))
	requireNoStoreFiles(t, p.dbPath(id))
	requireNoEntries(t, p)
}

// deleteStore refuses a store a holder has open with errStorageHeld and
// leaves it open and shared; once the holder releases it, the delete
// removes it.
func TestStorageProviderDeleteStore_RefusesHeldStore(t *testing.T) {
	ctx := context.Background()
	p := newTestProvider(t)
	changes := countSetChanges(p)
	const id = "space.delete.held"
	var opens atomic.Int32
	open := countingOpen(t, p, id, &opens)
	st, err := p.acquire(ctx, id, false, open)
	require.NoError(t, err)
	db := refDB(st)

	require.ErrorIs(t, p.deleteStore(ctx, id), errStorageHeld)
	require.FileExists(t, p.dbPath(id))
	requireDBOpen(t, db)
	again, err := p.acquire(ctx, id, false, open)
	require.NoError(t, err)
	assert.Same(t, db, refDB(again))
	require.NoError(t, again.Close(ctx))
	assert.Zero(t, changes.Load())

	require.NoError(t, st.Close(ctx))
	requireDBClosed(t, db)
	require.NoError(t, p.deleteStore(ctx, id))
	requireNoStoreFiles(t, p.dbPath(id))
	assert.EqualValues(t, 1, opens.Load())
	assert.EqualValues(t, 1, changes.Load())
}

// deleteStore waits for a store that is closing and then removes it; its
// ctx bounds the wait.
func TestStorageProviderDeleteStore_WaitsForAClosingStore(t *testing.T) {
	ctx := context.Background()
	p := newTestProvider(t)
	const id = "space.delete.closing"
	db := &blockingCloseDB{closing: make(chan struct{}), release: make(chan struct{})}
	st, err := p.acquire(ctx, id, false, func() (anystorev1.DB, spacestorage.SpaceStorage, error) {
		raw, err := anystorev1.Open(ctx, p.dbPath(id), p.anyStoreConfig())
		if err != nil {
			return nil, nil, err
		}
		db.DB = raw
		return db, stubSpaceStorage{id: id}, nil
	})
	require.NoError(t, err)
	released := goErr(func() error { return st.Close(ctx) })
	recv(t, db.closing, "the store closing")

	ended, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, p.deleteStore(ended, id), context.Canceled)
	require.FileExists(t, p.dbPath(id))

	deleted := goErr(func() error { return p.deleteStore(ctx, id) })
	requireBlocked(t, deleted, "a delete of a closing store")
	close(db.release)
	require.NoError(t, recv(t, released, "the close"))
	require.NoError(t, recv(t, deleted, "the delete"))
	requireNoStoreFiles(t, p.dbPath(id))
	requireNoEntries(t, p)
}

// deleteStore after closeAll refuses with errStorageClosed and keeps the
// file.
func TestStorageProviderDeleteStore_ClosedProvider(t *testing.T) {
	ctx := context.Background()
	p := newTestProvider(t)
	const id = "space.delete.shutdown"
	st, err := p.CreateSpaceStorage(ctx, makeTestSpaceCreatePayload(t, id))
	require.NoError(t, err)
	require.NoError(t, st.Close(ctx))

	p.closeAll()
	require.ErrorIs(t, p.deleteStore(ctx, id), errStorageClosed)
	require.FileExists(t, p.dbPath(id))
}

// seed creates a missing or zero-byte store, releases it and announces
// it; it leaves a file with content alone, a husk included, and reports
// which it did.
func TestStorageProviderSeed(t *testing.T) {
	ctx := context.Background()
	p := newTestProvider(t)
	t.Cleanup(func() { p.closeAll() })
	changes := countSetChanges(p)

	const missingId = "space.seed.missing"
	payload := makeTestSpaceCreatePayload(t, missingId)
	created, err := p.seed(ctx, payload)
	require.NoError(t, err)
	assert.True(t, created)
	requireNoEntries(t, p)
	assert.EqualValues(t, 1, changes.Load())
	st, err := p.WaitSpaceStorage(ctx, missingId)
	require.NoError(t, err)
	requireSpace(t, st, idsOf(payload))
	require.NoError(t, st.Close(ctx))

	const emptyId = "space.seed.empty"
	emptyPath := p.dbPath(emptyId)
	require.NoError(t, os.WriteFile(emptyPath, nil, 0o600))
	require.NoError(t, os.WriteFile(emptyPath+".lock", nil, 0o600))
	created, err = p.seed(ctx, makeTestSpaceCreatePayload(t, emptyId))
	require.NoError(t, err)
	assert.True(t, created)
	assert.NoFileExists(t, emptyPath+".lock")
	assert.NotZero(t, fileSize(t, emptyPath))
	assert.EqualValues(t, 2, changes.Load())

	before, err := os.ReadFile(p.dbPath(missingId))
	require.NoError(t, err)
	created, err = p.seed(ctx, makeTestSpaceCreatePayload(t, missingId))
	require.NoError(t, err)
	assert.False(t, created)
	after, err := os.ReadFile(p.dbPath(missingId))
	require.NoError(t, err)
	assert.True(t, bytes.Equal(before, after), "a seed over a store changed it")

	const huskId = "space.seed.husk"
	makeOpenedHusk(t, p.dbPath(huskId), p.anyStoreConfig())
	created, err = p.seed(ctx, makeTestSpaceCreatePayload(t, huskId))
	require.NoError(t, err)
	assert.False(t, created)
	assert.Empty(t, rawCollectionNames(t, p, huskId), "a seed over a husk built in it")
	assert.EqualValues(t, 2, changes.Load())
	requireNoEntries(t, p)
}
