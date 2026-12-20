package anysyncx

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	anystorev1 "github.com/anyproto/any-store"
	"github.com/anyproto/any-store/anyenc"
	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Environment of the child process killedCreate starts.
const (
	killModeEnv  = "ANYSYNCX_KILLED_CREATE_MODE"
	killRootEnv  = "ANYSYNCX_KILLED_CREATE_ROOT"
	killSpaceEnv = "ANYSYNCX_KILLED_CREATE_SPACE"
	killedMarker = "anysyncx: killing the create"
)

// Where the child process of killedCreate dies.
const (
	// killAtCommit dies when the create's transaction would commit, after
	// every collection and document of the space is written in it.
	killAtCommit = "commit"
	// killAtSpilledCommit is killAtCommit with ~16 MiB more written in the
	// transaction first, so sqlite spills uncommitted pages to the WAL.
	killAtSpilledCommit = "spill"
	// killAfterCommit dies right after the commit, before any checkpoint:
	// the space lives in the WAL only.
	killAfterCommit = "after-commit"
)

var createdLine = regexp.MustCompile(`created acl=(\S+) settings=(\S+)`)

// killingDB kills the process when the first write transaction opened
// through it commits: spacestorage.Create's own transaction. Later ones
// pass through unwrapped.
type killingDB struct {
	anystorev1.DB
	t      *testing.T
	spill  bool
	opened bool
}

func (d *killingDB) WriteTx(ctx context.Context) (anystorev1.WriteTx, error) {
	tx, err := d.DB.WriteTx(ctx)
	if err != nil || d.opened {
		return tx, err
	}
	d.opened = true
	return &killingTx{WriteTx: tx, db: d}, nil
}

type killingTx struct {
	anystorev1.WriteTx
	db *killingDB
}

func (tx *killingTx) Commit() error {
	if tx.db.spill {
		coll, err := tx.db.DB.Collection(tx.Context(), "spill")
		require.NoError(tx.db.t, err)
		blob := strings.Repeat("x", 64<<10)
		for i := range 256 {
			doc := anyenc.MustParseJson(fmt.Sprintf(`{"id":"%d","blob":"%s"}`, i, blob))
			require.NoError(tx.db.t, coll.Insert(tx.Context(), doc))
		}
	}
	killSelf(tx.db.t)
	return nil
}

// TestKilledCreateHelperProcess is the child process of killedCreate; it
// does nothing in a normal run.
func TestKilledCreateHelperProcess(t *testing.T) {
	mode := os.Getenv(killModeEnv)
	if mode == "" {
		return
	}
	ctx := context.Background()
	p := newStorageProvider(os.Getenv(killRootEnv))
	require.NoError(t, p.Init(nil))
	id := os.Getenv(killSpaceEnv)
	db, err := anystorev1.Open(ctx, p.dbPath(id), p.anyStoreConfig())
	require.NoError(t, err)
	payload := makeTestSpaceCreatePayload(t, id)
	if mode == killAfterCommit {
		_, err = spacestorage.Create(ctx, db, payload)
		require.NoError(t, err)
		fmt.Printf("created acl=%s settings=%s\n", payload.AclWithId.Id, payload.SpaceSettingsWithId.Id)
		killSelf(t)
	}
	_, err = spacestorage.Create(ctx, &killingDB{DB: db, t: t, spill: mode == killAtSpilledCommit}, payload)
	require.FailNow(t, "the create returned", "err: %v", err)
}

func killSelf(t *testing.T) {
	fmt.Println(killedMarker)
	proc, err := os.FindProcess(os.Getpid())
	require.NoError(t, err)
	require.NoError(t, proc.Kill())
	time.Sleep(time.Minute)
}

// killedCreate creates space id under p's root in a child process that
// dies as mode says, and returns the child's output. It skips the test
// where the test binary cannot be started again.
func killedCreate(t *testing.T, p *storageProvider, id, mode string) string {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestKilledCreateHelperProcess$", "-test.count=1")
	cmd.Env = append(os.Environ(), killModeEnv+"="+mode, killRootEnv+"="+p.root, killSpaceEnv+"="+id)
	out, err := cmd.CombinedOutput()
	var exitErr *exec.ExitError
	if err != nil && !errors.As(err, &exitErr) {
		t.Skipf("the test binary cannot be started again: %v", err)
	}
	require.Error(t, err, "the child must die, output:\n%s", out)
	require.Contains(t, string(out), killedMarker, "the child must die at the kill point, output:\n%s", out)
	return string(out)
}

func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	fi, err := os.Stat(path)
	require.NoError(t, err)
	return fi.Size()
}

// rawCollectionNames opens the space's db outside the provider.
func rawCollectionNames(t *testing.T, p *storageProvider, id string) []string {
	t.Helper()
	ctx := context.Background()
	db, err := anystorev1.Open(ctx, p.dbPath(id), p.anyStoreConfig())
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	names, err := db.GetCollectionNames(ctx)
	require.NoError(t, err)
	return names
}

// makeOpenedHusk leaves at id's path what an open with nothing created
// leaves: a db with content and no collection.
func makeOpenedHusk(t *testing.T, path string, cfg *anystorev1.Config) {
	t.Helper()
	db, err := anystorev1.Open(context.Background(), path, cfg)
	require.NoError(t, err)
	require.NoError(t, db.Close())
	fi, err := os.Stat(path)
	require.NoError(t, err)
	require.NotZero(t, fi.Size())
}

func requireNoStoreFiles(t *testing.T, path string) {
	t.Helper()
	for _, suffix := range []string{"", "-wal", "-shm", ".lock"} {
		require.NoFileExists(t, path+suffix)
	}
}

func requireNoEntries(t *testing.T, p *storageProvider) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	require.Empty(t, p.stores)
}

func countSetChanges(p *storageProvider) *atomic.Int32 {
	var n atomic.Int32
	p.SetOnSetChange(func() { n.Add(1) })
	return &n
}

// lockDir makes dir refuse new and removed entries until unlock or the
// test's end. It skips the test where dir stays writable, as it does for
// root.
func lockDir(t *testing.T, dir string) (unlock func()) {
	t.Helper()
	fi, err := os.Stat(dir)
	require.NoError(t, err)
	require.NoError(t, os.Chmod(dir, 0o500))
	unlock = sync.OnceFunc(func() { require.NoError(t, os.Chmod(dir, fi.Mode().Perm())) })
	t.Cleanup(unlock)
	probe := filepath.Join(dir, "probe")
	if err := os.WriteFile(probe, nil, 0o600); err == nil {
		_ = os.Remove(probe)
		unlock()
		t.Skip("a read-only directory stays writable for this user")
	}
	return unlock
}

// armed is ctx carrying the space description a load builds storage from.
func armed(ctx context.Context, payload spacestorage.SpaceStorageCreatePayload) context.Context {
	return context.WithValue(ctx, commonspace.AddSpaceCtxKey, commonspace.SpaceDescription{
		SpaceHeader:          payload.SpaceHeaderWithId,
		AclId:                payload.AclWithId.Id,
		AclPayload:           payload.AclWithId.Payload,
		SpaceSettingsId:      payload.SpaceSettingsWithId.Id,
		SpaceSettingsPayload: payload.SpaceSettingsWithId.RawChange,
	})
}

// spaceIds names a space and the ACL and settings it was created with.
type spaceIds struct{ space, acl, settings string }

// idsOf names the space payload creates.
func idsOf(payload spacestorage.SpaceStorageCreatePayload) spaceIds {
	return spaceIds{space: payload.SpaceHeaderWithId.Id, acl: payload.AclWithId.Id, settings: payload.SpaceSettingsWithId.Id}
}

// requireSpace checks st holds the space want names, with the AddSeq
// index installed.
func requireSpace(t *testing.T, st spacestorage.SpaceStorage, want spaceIds) {
	t.Helper()
	ctx := context.Background()
	state, err := st.StateStorage().GetState(ctx)
	require.NoError(t, err)
	assert.Equal(t, want.space, state.SpaceId)
	assert.Equal(t, want.acl, state.AclId)
	assert.Equal(t, want.settings, state.SettingsId)
	acl, err := st.AclStorage()
	require.NoError(t, err)
	head, err := acl.Head(ctx)
	require.NoError(t, err)
	assert.Equal(t, want.acl, head)
	assert.True(t, hasAddSeqIndex(t, refDB(st)))
}

// A create killed at any point before its commit leaves a db with
// content and no collection: the space create writes every collection in
// one transaction, and uncommitted pages sqlite spilled to the WAL are
// discarded on recovery.
func TestStorageHusk_KilledCreateLeavesNoCollection(t *testing.T) {
	for _, mode := range []string{killAtCommit, killAtSpilledCommit} {
		t.Run(mode, func(t *testing.T) {
			p := newTestProvider(t)
			const id = "space.killed"
			killedCreate(t, p, id, mode)
			path := p.dbPath(id)
			require.NotZero(t, fileSize(t, path))
			if mode == killAtSpilledCommit {
				require.Greater(t, fileSize(t, path+"-wal"), int64(1<<20), "uncommitted pages reach the WAL")
			}
			assert.Empty(t, rawCollectionNames(t, p, id))
		})
	}

	// A create killed after its commit leaves a space, even with every
	// page still in the WAL.
	p := newTestProvider(t)
	const id = "space.committed"
	killedCreate(t, p, id, killAfterCommit)
	require.NotZero(t, fileSize(t, p.dbPath(id)+"-wal"))
	assert.NotEmpty(t, rawCollectionNames(t, p, id))
}

// A plain open of a husk removes it with its companions and fails
// without reporting the storage missing, so the load does not pull. The
// next open finds no file; a create then builds the space.
func TestStorageHusk_WaitRemovesHusk(t *testing.T) {
	ctx := context.Background()
	p := newTestProvider(t)
	t.Cleanup(p.closeAll)
	changes := countSetChanges(p)
	const id = "space.husk"
	path := p.dbPath(id)
	killedCreate(t, p, id, killAtCommit)
	require.FileExists(t, path+"-wal")
	require.NoError(t, os.WriteFile(path+".lock", nil, 0o600))

	_, err := p.WaitSpaceStorage(ctx, id)
	require.ErrorIs(t, err, errStorageHusk)
	require.NotErrorIs(t, err, spacestorage.ErrSpaceStorageMissing)
	requireNoStoreFiles(t, path)
	assert.False(t, p.SpaceExists(id))
	assert.EqualValues(t, 1, changes.Load())
	requireNoEntries(t, p)

	_, err = p.WaitSpaceStorage(ctx, id)
	require.ErrorIs(t, err, spacestorage.ErrSpaceStorageMissing)
	assert.EqualValues(t, 1, changes.Load())

	payload := makeTestSpaceCreatePayload(t, id)
	st, err := p.CreateSpaceStorage(ctx, payload)
	require.NoError(t, err)
	requireSpace(t, st, idsOf(payload))
	require.NoError(t, st.Close(ctx))
}

// An open whose ctx carries the space description removes the husk and
// reports the storage missing, so the load builds the space at once.
func TestStorageHusk_ArmedWaitRebuilds(t *testing.T) {
	for _, mode := range []string{killAtCommit, killAtSpilledCommit} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			p := newTestProvider(t)
			t.Cleanup(p.closeAll)
			changes := countSetChanges(p)
			const id = "space.husk.armed"
			path := p.dbPath(id)
			killedCreate(t, p, id, mode)
			payload := makeTestSpaceCreatePayload(t, id)

			_, err := p.WaitSpaceStorage(armed(ctx, payload), id)
			require.ErrorIs(t, err, spacestorage.ErrSpaceStorageMissing)
			requireNoStoreFiles(t, path)
			assert.EqualValues(t, 1, changes.Load())
			requireNoEntries(t, p)

			st, err := p.CreateSpaceStorage(ctx, payload)
			require.NoError(t, err)
			require.NoError(t, st.Close(ctx))
			assert.EqualValues(t, 2, changes.Load())

			st, err = p.WaitSpaceStorage(ctx, id)
			require.NoError(t, err)
			requireSpace(t, st, idsOf(payload))
			require.NoError(t, st.Close(ctx))
		})
	}
}

// An open whose ctx describes another space removes the husk and fails
// as a husk: only the space's own description rebuilds it.
func TestStorageHusk_ForeignDescriptionFails(t *testing.T) {
	ctx := context.Background()
	p := newTestProvider(t)
	const id = "space.husk.foreign"
	makeOpenedHusk(t, p.dbPath(id), p.anyStoreConfig())

	_, err := p.WaitSpaceStorage(armed(ctx, makeTestSpaceCreatePayload(t, "space.other")), id)
	require.ErrorIs(t, err, errStorageHusk)
	require.NotErrorIs(t, err, spacestorage.ErrSpaceStorageMissing)
	requireNoStoreFiles(t, p.dbPath(id))
	requireNoEntries(t, p)
}

// A husk whose file cannot be removed fails the open with the removal's
// error, neither missing nor a husk, and stays with its WAL; once it can
// be removed, the next open removes it.
func TestStorageHusk_UnremovableHusk(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("a read-only directory does not refuse removal on Windows")
	}
	ctx := context.Background()
	p := newTestProvider(t)
	changes := countSetChanges(p)
	const id = "space.husk.kept"
	path := p.dbPath(id)
	killedCreate(t, p, id, killAtCommit)
	require.FileExists(t, path+"-wal")
	unlock := lockDir(t, p.root)

	_, err := p.WaitSpaceStorage(ctx, id)
	require.ErrorIs(t, err, fs.ErrPermission)
	require.NotErrorIs(t, err, errStorageHusk)
	require.NotErrorIs(t, err, spacestorage.ErrSpaceStorageMissing)
	require.FileExists(t, path)
	require.FileExists(t, path+"-wal")
	assert.Zero(t, changes.Load())
	requireNoEntries(t, p)

	unlock()
	_, err = p.WaitSpaceStorage(ctx, id)
	require.ErrorIs(t, err, errStorageHusk)
	requireNoStoreFiles(t, path)
	assert.EqualValues(t, 1, changes.Load())
}

// Opens racing on a husk share its removal: one reports the husk, the
// rest find no file.
func TestStorageHusk_ConcurrentWaits(t *testing.T) {
	ctx := context.Background()
	p := newTestProvider(t)
	changes := countSetChanges(p)
	const id = "space.husk.raced"
	killedCreate(t, p, id, killAtCommit)

	const openers = 8
	errs := make(chan error, openers)
	for range openers {
		go func() {
			_, err := p.WaitSpaceStorage(ctx, id)
			errs <- err
		}()
	}
	var husks, missing int
	for range openers {
		err := <-errs
		switch {
		case errors.Is(err, errStorageHusk):
			husks++
		case errors.Is(err, spacestorage.ErrSpaceStorageMissing):
			missing++
		default:
			assert.Fail(t, "unexpected open result", "err: %v", err)
		}
	}
	assert.Equal(t, 1, husks)
	assert.Equal(t, openers-1, missing)
	assert.EqualValues(t, 1, changes.Load())
	requireNoStoreFiles(t, p.dbPath(id))
	requireNoEntries(t, p)
}

// An any-store open with nothing created leaves a husk too.
func TestStorageHusk_OpenedNothingCreated(t *testing.T) {
	ctx := context.Background()
	p := newTestProvider(t)
	changes := countSetChanges(p)
	const id = "space.opened"
	makeOpenedHusk(t, p.dbPath(id), p.anyStoreConfig())
	require.Empty(t, rawCollectionNames(t, p, id))

	_, err := p.WaitSpaceStorage(ctx, id)
	require.ErrorIs(t, err, errStorageHusk)
	requireNoStoreFiles(t, p.dbPath(id))
	assert.EqualValues(t, 1, changes.Load())
	requireNoEntries(t, p)
}

// Opening a real store never removes it: closed cleanly or killed with
// the space in the WAL only, it reopens with its state, and a create
// over it is refused without opening the file.
func TestStorageHusk_RealStoreIsKept(t *testing.T) {
	ctx := context.Background()
	p := newTestProvider(t)
	t.Cleanup(p.closeAll)
	changes := countSetChanges(p)

	const cleanId = "space.real.clean"
	payload := makeTestSpaceCreatePayload(t, cleanId)
	st, err := p.CreateSpaceStorage(ctx, payload)
	require.NoError(t, err)
	require.NoError(t, st.Close(ctx))
	for range 3 {
		st, err := p.WaitSpaceStorage(ctx, cleanId)
		require.NoError(t, err)
		requireSpace(t, st, idsOf(payload))
		require.NoError(t, st.Close(ctx))
	}
	before, err := os.ReadFile(p.dbPath(cleanId))
	require.NoError(t, err)
	_, err = p.CreateSpaceStorage(ctx, makeTestSpaceCreatePayload(t, cleanId))
	require.ErrorIs(t, err, spacestorage.ErrSpaceStorageExists)
	after, err := os.ReadFile(p.dbPath(cleanId))
	require.NoError(t, err)
	assert.True(t, bytes.Equal(before, after), "a refused create leaves the file as it was")
	assert.NoFileExists(t, p.dbPath(cleanId)+"-wal", "a refused create does not open the file")

	const walId = "space.real.wal"
	out := killedCreate(t, p, walId, killAfterCommit)
	m := createdLine.FindStringSubmatch(out)
	require.Len(t, m, 3, "output:\n%s", out)
	_, err = p.CreateSpaceStorage(ctx, makeTestSpaceCreatePayload(t, walId))
	require.ErrorIs(t, err, spacestorage.ErrSpaceStorageExists)
	st, err = p.WaitSpaceStorage(ctx, walId)
	require.NoError(t, err)
	requireSpace(t, st, spaceIds{space: walId, acl: m[1], settings: m[2]})
	require.NoError(t, st.Close(ctx))
	require.FileExists(t, p.dbPath(walId))

	assert.EqualValues(t, 1, changes.Load(), "only the create announces a change")
}

// A store that fails to open for any reason other than holding no
// collection is reported and kept: a db with collections but no space,
// and a file that is not a db.
func TestStorageHusk_BrokenStoreIsKept(t *testing.T) {
	ctx := context.Background()
	p := newTestProvider(t)
	changes := countSetChanges(p)

	const partialId = "space.partial"
	db, err := anystorev1.Open(ctx, p.dbPath(partialId), p.anyStoreConfig())
	require.NoError(t, err)
	_, err = db.CreateCollection(ctx, "other")
	require.NoError(t, err)
	require.NoError(t, db.Close())
	_, err = p.WaitSpaceStorage(ctx, partialId)
	require.ErrorIs(t, err, anystorev1.ErrCollectionNotFound)
	require.NotErrorIs(t, err, errStorageHusk)
	require.NotErrorIs(t, err, spacestorage.ErrSpaceStorageMissing)
	assert.Equal(t, []string{"other"}, rawCollectionNames(t, p, partialId))

	const garbageId = "space.garbage"
	garbage := bytes.Repeat([]byte("not a database "), 512)
	require.NoError(t, os.WriteFile(p.dbPath(garbageId), garbage, 0o600))
	_, err = p.WaitSpaceStorage(ctx, garbageId)
	require.Error(t, err)
	require.NotErrorIs(t, err, errStorageHusk)
	require.NotErrorIs(t, err, spacestorage.ErrSpaceStorageMissing)
	_, err = p.CreateSpaceStorage(ctx, makeTestSpaceCreatePayload(t, garbageId))
	require.ErrorIs(t, err, spacestorage.ErrSpaceStorageExists)
	kept, err := os.ReadFile(p.dbPath(garbageId))
	require.NoError(t, err)
	assert.True(t, bytes.Equal(garbage, kept), "the file is left as it was")

	assert.Zero(t, changes.Load())
	requireNoEntries(t, p)
}

// A zero-byte db is missing to an open, which leaves it in place; a
// create sweeps it with its companions.
func TestStorageHusk_ZeroByteFile(t *testing.T) {
	ctx := context.Background()
	p := newTestProvider(t)
	t.Cleanup(p.closeAll)
	const id = "space.empty"
	path := p.dbPath(id)
	require.NoError(t, os.WriteFile(path, nil, 0o600))
	require.NoError(t, os.WriteFile(path+".lock", nil, 0o600))

	for _, openCtx := range []context.Context{ctx, armed(ctx, makeTestSpaceCreatePayload(t, id))} {
		_, err := p.WaitSpaceStorage(openCtx, id)
		require.ErrorIs(t, err, spacestorage.ErrSpaceStorageMissing)
		require.FileExists(t, path)
		assert.Zero(t, fileSize(t, path))
	}

	payload := makeTestSpaceCreatePayload(t, id)
	st, err := p.CreateSpaceStorage(ctx, payload)
	require.NoError(t, err)
	assert.NoFileExists(t, path+".lock")
	require.NoError(t, st.Close(ctx))
	st, err = p.WaitSpaceStorage(ctx, id)
	require.NoError(t, err)
	requireSpace(t, st, idsOf(payload))
	require.NoError(t, st.Close(ctx))
}
