package anysyncx

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	anystorev1 "github.com/anyproto/any-store"
	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/app/logger"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"go.uber.org/zap"
)

var storageLog = logger.NewNamed("anysyncx.storage")

// walSizeLimit is the size, in bytes, a space store's WAL file is cut
// back to once a checkpoint has copied all of it.
const walSizeLimit = 16 << 20

var (
	// errStorageHeld refuses to delete a space store that is open.
	errStorageHeld = errors.New("anysyncx: space storage is held")
	// errStorageClosed refuses to open a space store after shutdown.
	errStorageClosed = errors.New("anysyncx: space storage closed")
	// errStorageHusk reports a store file that held no space and is
	// removed.
	errStorageHusk = errors.New("anysyncx: unfinished space storage removed")
)

// slowIndexBuildThreshold logs a one-time AddSeq index build taking at least this long. Var: test seam.
var slowIndexBuildThreshold = 50 * time.Millisecond

// ensureAddSeqIndexFn installs the client AddSeq index on space open. Var: test seam.
var ensureAddSeqIndexFn = spacestorage.EnsureAddSeqIndex

// storageProvider opens any-sync's per-space SpaceStorage. any-sync uses
// any-store v1 internally; the SDK's own CRDT data lives in a separate
// any-store v2 DB (wired by other packages). Keeping the two cleanly
// separated dodges the v1↔v2 import-path conflict.
//
// The provider owns each store's lifetime. One DB is open per space,
// shared by every holder (the loaded space, a discovery-key derivation);
// each holder gets its own reference, and the DB closes when the last
// one is released. any-sync's own SpaceStorage.Close is a no-op, so
// without this no space DB would ever close: its files stay locked on
// Windows, and a clean shutdown leaves the durability sentinel dirty.
type storageProvider struct {
	root string
	// durable syncs every commit of a space store to disk; see
	// config.Storage.DurableSpaceCommits.
	durable bool

	closeCtx    context.Context
	closeCancel context.CancelFunc

	mu     sync.Mutex
	stores map[string]*storeEntry
	closed bool

	// onSetChange fires (async-safe, may be nil) after the set of
	// stored spaces changes — create or delete. The p2p exchange uses
	// it to re-advertise this device's space list to LAN peers.
	onSetChange func()
}

// storeEntry is one space's DB, shared by its holders. Guarded by
// storageProvider.mu.
type storeEntry struct {
	id string
	db anystorev1.DB
	st spacestorage.SpaceStorage
	// refs counts the holders that have not released their reference.
	refs int
	// pending is non-nil while the entry opens, closes or is deleted,
	// and closes when that finishes; the entry is unusable until then.
	pending chan struct{}

	dbClosed bool
}

// storeRef is one holder's SpaceStorage. Close releases the reference
// once; the DB closes with the last one.
type storeRef struct {
	spacestorage.SpaceStorage
	p    *storageProvider
	e    *storeEntry
	once sync.Once
}

func (r *storeRef) Close(context.Context) (err error) {
	r.once.Do(func() { err = r.p.release(r.e) })
	return err
}

// loadScope collects the references one space load takes. any-sync's
// pull and space-assembly error paths return without closing a storage
// they opened; the loader releases those through the scope, or the
// entry stays held and every later delete of the space is refused.
type loadScope struct {
	mu   sync.Mutex
	refs []*storeRef
}

type loadScopeKey struct{}

func withLoadScope(ctx context.Context) (context.Context, *loadScope) {
	scope := &loadScope{}
	return context.WithValue(ctx, loadScopeKey{}, scope), scope
}

// releaseExcept closes every reference the load took other than keep,
// the storage the loaded space owns (nil when the load failed).
func (l *loadScope) releaseExcept(ctx context.Context, keep spacestorage.SpaceStorage) {
	l.mu.Lock()
	refs := l.refs
	l.refs = nil
	l.mu.Unlock()
	for _, r := range refs {
		if keep == nil || spacestorage.SpaceStorage(r) != keep {
			_ = r.Close(ctx)
		}
	}
}

func (s *storageProvider) newRef(ctx context.Context, e *storeEntry) *storeRef {
	r := &storeRef{SpaceStorage: e.st, p: s, e: e}
	if scope, ok := ctx.Value(loadScopeKey{}).(*loadScope); ok {
		scope.mu.Lock()
		scope.refs = append(scope.refs, r)
		scope.mu.Unlock()
	}
	return r
}

// hold takes another reference to the store st refers to, for a holder
// that outlives st's own. nil when st is not one of the provider's.
func (s *storageProvider) hold(st spacestorage.SpaceStorage) *storeRef {
	r, ok := st.(*storeRef)
	if !ok {
		return nil
	}
	s.mu.Lock()
	r.e.refs++
	s.mu.Unlock()
	return &storeRef{SpaceStorage: r.e.st, p: s, e: r.e}
}

// SetOnSetChange installs the space-set change callback. Call during
// app assembly, before any create/delete can happen.
func (s *storageProvider) SetOnSetChange(fn func()) { s.onSetChange = fn }

func (s *storageProvider) notifySetChange() {
	if s.onSetChange != nil {
		s.onSetChange()
	}
}

func newStorageProvider(root string) *storageProvider {
	closeCtx, closeCancel := context.WithCancel(context.Background())
	return &storageProvider{
		root:        root,
		closeCtx:    closeCtx,
		closeCancel: closeCancel,
		stores:      make(map[string]*storeEntry),
	}
}

func (s *storageProvider) Init(_ *app.App) error {
	// Creates root too; sqlite rejects a temp_store_directory that
	// doesn't exist.
	return os.MkdirAll(s.tmpDir(), 0o755)
}

// tmpDir is where sqlite is told to put its temp files (statement
// sub-journals, transient indices). sqlite's built-in candidates
// ($TMPDIR, /var/tmp, /tmp, cwd) are all absent or unwritable inside
// an Android app sandbox, and without a writable temp dir any write
// tx that spills a savepoint sub-journal fails with SQLITE_IOERR
// ("disk I/O error") — which permanently broke remote new-tree pulls
// (SYN-82). Pointing temp_store_directory under our own root works on
// every platform.
func (s *storageProvider) tmpDir() string {
	return filepath.Join(s.root, "tmp")
}

// anyStoreConfig builds a fresh per-open config: any-store mutates the
// options map during Open, so it must not be shared across concurrent
// opens.
//
// Tuning mirrors anytype-heart's production space-store profile. A
// device runs many space DBs at once, so per-DB read connections are
// capped instead of scaling with NumCPU. Commit-time fsync is relaxed
// to checkpoint-time (synchronous=normal) unless the provider is
// durable: losing the last local commits on power loss is acceptable
// for a client because space state re-syncs.
// No sentinel: every mobile exit is a kill, so a dirty sentinel would
// make each open run `PRAGMA quick_check` over the whole store — ~6 s
// for a 160 MB space on a phone — for damage a process kill cannot
// cause (WAL mode keeps the file consistent). The commit-path
// autocheckpoint threshold is raised and the real checkpoint work
// happens on idle — without the idle flush, busy stores never
// checkpoint and all data accumulates in the WAL.
// A checkpoint leaves the WAL file at its largest size; the size limit
// cuts it back at the first write after a complete checkpoint, without
// waiting for readers.
func (s *storageProvider) anyStoreConfig() *anystorev1.Config {
	return &anystorev1.Config{
		ReadConnections: 8,
		// Process-global pool shared by every sqlite connection,
		// initialized once on the first open (later values are ignored).
		SQLiteGlobalPageCachePreallocateSizeBytes: 1 << 26,
		SQLiteConnectionOptions: map[string]string{
			// The value is interpolated into "PRAGMA %s = %s" verbatim;
			// paths must be single-quoted (embedded quotes doubled).
			"temp_store_directory": "'" + strings.ReplaceAll(s.tmpDir(), "'", "''") + "'",
			"synchronous":          s.synchronous(),
			"wal_autocheckpoint":   "10000",
			"journal_size_limit":   strconv.Itoa(walSizeLimit),
		},
		Durability: anystorev1.DurabilityConfig{
			AutoFlush: true,
			IdleAfter: 20 * time.Second,
			FlushMode: anystorev1.FlushModeCheckpointPassive,
			Sentinel:  false,
		},
	}
}

// synchronous is the SQLite synchronous level of a space store: "full"
// syncs the WAL on every commit, "normal" at checkpoints only.
func (s *storageProvider) synchronous() string {
	if s.durable {
		return "full"
	}
	return "normal"
}

func (s *storageProvider) Name() string { return spacestorage.CName }

// dbPath returns the path to a space's any-sync v1 DB. Distinct from
// the SDK's own v2 DB(s) regardless of StorageTopology.
func (s *storageProvider) dbPath(spaceId string) string {
	return filepath.Join(s.root, spaceId+".db")
}

func (s *storageProvider) cancelOpens() { s.closeCancel() }

func (s *storageProvider) ensureAddSeqIndex(id string, db anystorev1.DB) error {
	start := time.Now()
	err := ensureAddSeqIndexFn(s.closeCtx, db)
	dur := time.Since(start)
	if err != nil {
		if s.closeCtx.Err() != nil {
			if dur >= slowIndexBuildThreshold {
				storageLog.Info("ensure addSeq index canceled", zap.String("spaceId", id), zap.Duration("dur", dur))
			}
			return errStorageClosed
		}
		storageLog.Warn("ensure addSeq index", zap.String("spaceId", id), zap.Duration("dur", dur), zap.Error(err))
		return nil
	}
	if dur >= slowIndexBuildThreshold {
		storageLog.Info("ensure addSeq index", zap.String("spaceId", id), zap.Duration("dur", dur))
	}
	return nil
}

func (s *storageProvider) WaitSpaceStorage(ctx context.Context, id string) (spacestorage.SpaceStorage, error) {
	return s.acquire(ctx, id, false, func() (anystorev1.DB, spacestorage.SpaceStorage, error) {
		path := s.dbPath(id)
		fi, statErr := os.Stat(path)
		if errors.Is(statErr, os.ErrNotExist) {
			return nil, nil, spacestorage.ErrSpaceStorageMissing
		}
		// A zero-byte db is an uninitialized husk, not a space: sqlite's
		// open-with-create mints one when a reader races an offload that
		// removes the file between its stat and its open. Report missing
		// so the pull bootstrap recreates the space; CreateSpaceStorage
		// sweeps the husk.
		if statErr == nil && fi.Size() == 0 {
			return nil, nil, spacestorage.ErrSpaceStorageMissing
		}
		db, err := anystorev1.Open(ctx, path, s.anyStoreConfig())
		if err != nil {
			return nil, nil, err
		}
		st, err := spacestorage.New(ctx, id, db)
		if err != nil {
			husk := errors.Is(err, anystorev1.ErrCollectionNotFound) && isHusk(ctx, db)
			_ = db.Close()
			if !husk {
				return nil, nil, err
			}
			// A create killed before its commit left this file: it holds
			// no space, and while it stays the space counts as stored.
			// acquire runs one open per space, so no creator is behind it.
			if err := removeStoreFiles(path); err != nil {
				return nil, nil, fmt.Errorf("anysyncx: remove unfinished space storage %s: %w", id, err)
			}
			s.notifySetChange()
			// The load fails without a pull; the next one finds no file.
			return nil, nil, fmt.Errorf("%w: %s", errStorageHusk, id)
		}
		if err := s.ensureAddSeqIndex(id, db); err != nil {
			_ = db.Close()
			return nil, nil, err
		}
		return db, st, nil
	})
}

func (s *storageProvider) CreateSpaceStorage(ctx context.Context, payload spacestorage.SpaceStorageCreatePayload) (spacestorage.SpaceStorage, error) {
	id := payload.SpaceHeaderWithId.Id
	st, err := s.acquire(ctx, id, true, func() (anystorev1.DB, spacestorage.SpaceStorage, error) {
		path := s.dbPath(id)
		if fi, err := os.Stat(path); err == nil {
			if fi.Size() != 0 {
				return nil, nil, spacestorage.ErrSpaceStorageExists
			}
			// Zero-byte husk (see WaitSpaceStorage) — sweep it, with its
			// companions, and create fresh. Safe here: acquire runs one
			// open per space, so no creator can be behind the empty file.
			_ = removeStoreFiles(path)
		}
		db, err := anystorev1.Open(ctx, path, s.anyStoreConfig())
		if err != nil {
			return nil, nil, err
		}
		st, err := spacestorage.Create(ctx, db, payload)
		if err != nil {
			_ = db.Close()
			_ = removeStoreFiles(path)
			return nil, nil, err
		}
		if err := s.ensureAddSeqIndex(id, db); err != nil {
			_ = db.Close()
			return nil, nil, err
		}
		return db, st, nil
	})
	if err != nil {
		return nil, err
	}
	s.notifySetChange()
	return st, nil
}

// acquire returns a new reference to the space's store, opening it with
// open when no holder has it. Callers racing on one space share a single
// open. With create set, an already-open store is ErrSpaceStorageExists.
func (s *storageProvider) acquire(ctx context.Context, id string, create bool, open func() (anystorev1.DB, spacestorage.SpaceStorage, error)) (spacestorage.SpaceStorage, error) {
	for {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return nil, errStorageClosed
		}
		e := s.stores[id]
		switch {
		case e == nil:
			e = &storeEntry{id: id, pending: make(chan struct{})}
			s.stores[id] = e
			s.mu.Unlock()
			return s.openEntry(ctx, e, open)
		case e.pending != nil:
			pending := e.pending
			s.mu.Unlock()
			select {
			case <-pending:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		case create:
			s.mu.Unlock()
			return nil, spacestorage.ErrSpaceStorageExists
		default:
			e.refs++
			s.mu.Unlock()
			return s.newRef(ctx, e), nil
		}
	}
}

func (s *storageProvider) openEntry(ctx context.Context, e *storeEntry, open func() (anystorev1.DB, spacestorage.SpaceStorage, error)) (spacestorage.SpaceStorage, error) {
	finished := false
	defer func() {
		if finished {
			return
		}
		// open panicked: the id is free for the next open and for closeAll
		s.mu.Lock()
		pending := e.pending
		e.pending = nil
		delete(s.stores, e.id)
		s.mu.Unlock()
		close(pending)
	}()
	db, st, err := open()
	finished = true
	s.mu.Lock()
	pending := e.pending
	e.pending = nil
	if err != nil {
		delete(s.stores, e.id)
	} else {
		e.db, e.st, e.refs = db, st, 1
	}
	s.mu.Unlock()
	close(pending)
	if err != nil {
		return nil, err
	}
	return s.newRef(ctx, e), nil
}

// release drops one reference and closes the DB with the last one.
func (s *storageProvider) release(e *storeEntry) error {
	s.mu.Lock()
	e.refs--
	if e.refs > 0 || e.dbClosed {
		s.mu.Unlock()
		return nil
	}
	e.pending = make(chan struct{})
	e.dbClosed = true
	s.mu.Unlock()

	err := e.db.Close()
	if err != nil {
		storageLog.Warn("release: space store close", zap.String("spaceId", e.id), zap.Error(err))
	}

	s.mu.Lock()
	if s.stores[e.id] == e {
		delete(s.stores, e.id)
	}
	pending := e.pending
	e.pending = nil
	s.mu.Unlock()
	close(pending)
	return err
}

// AllSpaceIds lists every space with local any-sync storage, derived
// from the `<root>/<spaceId>.db` layout. Used by the p2p SpaceExchangeV2
// handshake to tell local peers what this device can sync.
func (s *storageProvider) AllSpaceIds() []string {
	entries, err := os.ReadDir(s.root)
	if err != nil {
		return nil
	}
	var ids []string
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".db") {
			continue
		}
		ids = append(ids, strings.TrimSuffix(name, ".db"))
	}
	return ids
}

func (s *storageProvider) SpaceExists(id string) bool {
	_, err := os.Stat(s.dbPath(id))
	return err == nil
}

// hasStore reports a store file with content: an empty one holds no
// space and an open treats it as missing.
func (s *storageProvider) hasStore(id string) bool {
	fi, err := os.Stat(s.dbPath(id))
	return err == nil && fi.Size() != 0
}

// read runs fn on the space's store, opened for the call.
func (s *storageProvider) read(ctx context.Context, id string, fn func(spacestorage.SpaceStorage) error) error {
	st, err := s.WaitSpaceStorage(ctx, id)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close(ctx) }()
	return fn(st)
}

// seed creates the space's store from payload unless a file holds one.
// The caller holds the space's cache entry in an exclusive section, so no
// load opens the store meanwhile.
func (s *storageProvider) seed(ctx context.Context, payload spacestorage.SpaceStorageCreatePayload) (created bool, err error) {
	if s.hasStore(payload.SpaceHeaderWithId.Id) {
		return false, nil
	}
	st, err := s.CreateSpaceStorage(ctx, payload)
	if err != nil {
		return false, err
	}
	return true, st.Close(ctx)
}

// deleteStore removes the space's on-disk DB file with its companions:
// the bulk of a space's local footprint. A store that is open is refused
// with errStorageHeld; a missing file is not an error. The caller holds
// the space's cache entry in an exclusive section.
func (s *storageProvider) deleteStore(ctx context.Context, id string) error {
	var e *storeEntry
	for e == nil {
		s.mu.Lock()
		cur := s.stores[id]
		switch {
		case s.closed:
			s.mu.Unlock()
			return errStorageClosed
		case cur == nil:
			// no open races the removal
			e = &storeEntry{id: id, pending: make(chan struct{}), dbClosed: true}
			s.stores[id] = e
			s.mu.Unlock()
		case cur.pending != nil:
			pending := cur.pending
			s.mu.Unlock()
			select {
			case <-pending:
			case <-ctx.Done():
				return ctx.Err()
			}
		default:
			refs := cur.refs
			s.mu.Unlock()
			return fmt.Errorf("%w: %s, %d references", errStorageHeld, id, refs)
		}
	}
	// A stale WAL next to a re-created space DB would corrupt it: the
	// companions go with the main file.
	err := removeStoreFiles(s.dbPath(id))

	s.mu.Lock()
	delete(s.stores, id)
	pending := e.pending
	e.pending = nil
	s.mu.Unlock()
	close(pending)
	if err != nil {
		return err
	}
	s.notifySetChange()
	return nil
}

// closeAll closes every open store and refuses later opens. It runs
// after the any-sync app has closed: the p2p server and the pool close
// last and can open a store until then. It reports the stores it closed
// and the slowest one.
func (s *storageProvider) closeAll() (closed int, slowestId string, slowest time.Duration) {
	s.mu.Lock()
	s.closed = true
	entries := make([]*storeEntry, 0, len(s.stores))
	for _, e := range s.stores {
		entries = append(entries, e)
	}
	s.mu.Unlock()
	s.closeCancel()

	for _, e := range entries {
		// An open or a last release of the entry in flight ends first.
		s.mu.Lock()
		for e.pending != nil {
			pending := e.pending
			s.mu.Unlock()
			<-pending
			s.mu.Lock()
		}
		if e.dbClosed || e.db == nil {
			s.mu.Unlock()
			continue
		}
		e.dbClosed = true
		refs := e.refs
		if s.stores[e.id] == e {
			delete(s.stores, e.id)
		}
		s.mu.Unlock()
		if refs > 0 {
			storageLog.Warn("close: space store still held",
				zap.String("spaceId", e.id), zap.Int("refs", refs))
		}
		start := time.Now()
		if err := e.db.Close(); err != nil {
			storageLog.Warn("close: space store", zap.String("spaceId", e.id), zap.Error(err))
		}
		closed++
		if d := time.Since(start); d > slowest {
			slowestId, slowest = e.id, d
		}
	}
	return closed, slowestId, slowest
}

// isHusk reports a db that holds no collection. A space create commits
// every collection in one transaction, so a db that has none is what a
// create killed before its commit left behind. An unreadable db is not a
// husk.
func isHusk(ctx context.Context, db anystorev1.DB) bool {
	names, err := db.GetCollectionNames(ctx)
	return err == nil && len(names) == 0
}

// removeStoreFiles removes a store's db file, then its companions:
// sqlite's -wal and -shm and the durability sentinel. A db file that
// stays keeps its companions and is reported.
func removeStoreFiles(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	for _, suffix := range []string{"-wal", "-shm", ".lock"} {
		_ = os.Remove(path + suffix)
	}
	return nil
}
