// Package store is the local content-addressed payload store of the
// files subsystem (SYN-25): one CARv2 per file keyed by its root cid
// (byte-identical to the uploaded S3 object), plus an any-store
// metadata collection holding the small hot state — download bitmap,
// state, per-file refs, the per-space content-dedup index and LRU
// access times. Blob bytes never enter the DB; evicting a file is one
// unlink.
//
// Layout under the store root:
//
//	<root>/tmp/<rand>.car              — in-progress upload builds (swept on open)
//	<root>/<spaceId>/<shard>/<rootCid>.car
//
// The per-space directory keeps space deletion a recursive remove and
// matches the per-space dedup/GC scope (rootCids never repeat across
// spaces — per-file random keys).
package store

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"
	"github.com/ipfs/go-cid"
)

const (
	// FilesCollection holds one row per stored CAR:
	// {id: "<spaceId>/<rootCid>", sp, root, st, sz, secs, have?, refs, la}.
	FilesCollection = "files_local"
	// DedupCollection is the per-space whole-file dedup index:
	// {id: "<spaceId>/<sha256 hex>", root, fileId}.
	DedupCollection = "files_dedup"
	// KVCollection holds small device-local state ({id, v}) — e.g. the
	// persisted publicReadBaseUrl per network.
	KVCollection = "files_kv"
)

// Row states.
const (
	StatePartial  = "partial"   // sparse skeleton, bitmap tracks arrived sections
	StateComplete = "complete"  // every section present and verified
	StateOffload  = "offloaded" // row kept, bytes dropped (refetchable)
)

// Row field keys.
const (
	fieldSpaceId  = "sp"
	fieldRoot     = "root"
	fieldState    = "st"
	fieldSize     = "sz"
	fieldSections = "secs"
	fieldHave     = "have"
	fieldRefs     = "refs"
	fieldAccess   = "la"
	fieldFileId   = "fileId"
	fieldOwner    = "owner"
	idField       = "id"
)

var (
	// ErrNotFound — no row for (spaceId, rootCid).
	ErrNotFound = errors.New("filestore: not found")
	// ErrNoBytes — the row exists but local bytes are gone (offloaded,
	// or the file vanished). Refetch via CreateSparse.
	ErrNoBytes = errors.New("filestore: bytes not local")
	// ErrBlockMissing — a wanted block's section hasn't arrived (or
	// failed verification). The fetch path resolves it and calls
	// Handle.WriteBlock.
	ErrBlockMissing = errors.New("filestore: block missing")
	// ErrSpaceDeleted — the space carries a deletion tombstone and cannot
	// accept new files.
	ErrSpaceDeleted = errors.New("filestore: space is deleted")
)

// Unreferenced names a stored file that DeleteUnreferenced may remove.
type Unreferenced struct {
	SpaceId string
	Root    cid.Cid
	// DeadRefs are refs already known to have no live row; any other ref keeps
	// the file.
	DeadRefs []string
	// IdleBefore keeps a file accessed at or after it when non-zero.
	IdleBefore time.Time
}

// OffloadCond describes the state a stored file must still match for OffloadIf
// to drop its local bytes.
type OffloadCond struct {
	SpaceId          string
	Root             cid.Cid
	SeenRefs         []string
	SeenIntents      []Intent
	NotAccessedAfter time.Time
	ExpectedState    string
}

// Store is the local payload store. Safe for concurrent use.
type Store struct {
	root           string
	db             anystore.DB
	files          anystore.Collection
	dedup          anystore.Collection
	kv             anystore.Collection
	rows           *rowRegistry
	deletedMu      sync.RWMutex
	isSpaceDeleted func(ctx context.Context, spaceId string) bool
}

// New opens (creating if needed) the store rooted at rootDir with
// metadata in db, and sweeps abandoned build temps.
func New(ctx context.Context, rootDir string, db anystore.DB) (*Store, error) {
	if err := os.MkdirAll(filepath.Join(rootDir, "tmp"), 0o755); err != nil {
		return nil, err
	}
	files, err := db.Collection(ctx, FilesCollection)
	if err != nil {
		return nil, fmt.Errorf("filestore: open %s: %w", FilesCollection, err)
	}
	if err = files.EnsureIndex(ctx, anystore.IndexInfo{
		Name:   "idx_files_local_sp",
		Fields: []string{fieldSpaceId},
		Sparse: true,
	}); err != nil {
		return nil, err
	}
	if err = files.EnsureIndex(ctx, anystore.IndexInfo{
		Name:   "idx_files_local_la",
		Fields: []string{fieldAccess},
	}); err != nil {
		return nil, err
	}
	dedup, err := db.Collection(ctx, DedupCollection)
	if err != nil {
		return nil, fmt.Errorf("filestore: open %s: %w", DedupCollection, err)
	}
	kv, err := db.Collection(ctx, KVCollection)
	if err != nil {
		return nil, fmt.Errorf("filestore: open %s: %w", KVCollection, err)
	}
	s := &Store{root: rootDir, db: db, files: files, dedup: dedup, kv: kv, rows: newRowRegistry()}
	s.sweepTmp()
	return s, nil
}

// sweepTmp removes build temps left by a crash. Any live Build was
// created after this ran (New is called once at SDK open).
func (s *Store) sweepTmp() {
	dir := filepath.Join(s.root, "tmp")
	ents, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range ents {
		_ = os.Remove(filepath.Join(dir, e.Name()))
	}
}

// TmpDir is the store's scratch directory (same filesystem as the
// CARs, swept on open). The upload spool spills oversized inputs here.
func (s *Store) TmpDir() string {
	return filepath.Join(s.root, "tmp")
}

// carPath is the final location of a stored file.
func (s *Store) carPath(spaceId string, root cid.Cid) string {
	name := root.String()
	shard := name[len(name)-2:]
	return filepath.Join(s.root, spaceId, shard, name+".car")
}

func rowId(spaceId string, root cid.Cid) string {
	return spaceId + "/" + root.String()
}

// Info is the metadata view of one stored file.
type Info struct {
	SpaceId    string
	Root       cid.Cid
	State      string
	Size       int64 // total CAR size in bytes (the S3 object size)
	Sections   int   // total blocks in the CAR
	Present    int   // arrived blocks (== Sections when complete)
	Refs       []string
	LastAccess time.Time
}

// Info returns the metadata row for (spaceId, root).
func (s *Store) Info(ctx context.Context, spaceId string, root cid.Cid) (Info, error) {
	doc, err := s.files.FindId(ctx, rowId(spaceId, root))
	if err != nil {
		if errors.Is(err, anystore.ErrDocNotFound) {
			return Info{}, ErrNotFound
		}
		return Info{}, err
	}
	return infoFromValue(doc.Value())
}

// ListSpace returns metadata for every stored file of a space (GC,
// status and eviction scans).
func (s *Store) ListSpace(ctx context.Context, spaceId string) ([]Info, error) {
	filter := query.Key{Path: []string{fieldSpaceId}, Filter: query.NewComp(query.CompOpEq, spaceId)}
	iter, err := s.files.Find(filter).Iter(ctx)
	if err != nil {
		return nil, err
	}
	defer iter.Close()
	var out []Info
	for iter.Next() {
		doc, derr := iter.Doc()
		if derr != nil {
			return nil, derr
		}
		info, ierr := infoFromValue(doc.Value())
		if ierr != nil {
			return nil, ierr
		}
		out = append(out, info)
	}
	if err := iter.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// IterateAll streams metadata for every stored file across all spaces
// (accounting and GC scans) — never materializes the whole set, which
// can be hundreds of thousands of rows. fn returns false to stop.
// Callers must not mutate the store from inside fn.
func (s *Store) IterateAll(ctx context.Context, fn func(Info) (bool, error)) error {
	return s.iterate(ctx, s.files.Find(nil), fn)
}

// IterateLRU streams metadata least-recently-used first (backed by the
// last-access index) — the eviction scan's order. Same contract as
// IterateAll.
func (s *Store) IterateLRU(ctx context.Context, fn func(Info) (bool, error)) error {
	return s.iterate(ctx, s.files.Find(nil).Sort(fieldAccess), fn)
}

func (s *Store) iterate(ctx context.Context, q anystore.Query, fn func(Info) (bool, error)) error {
	iter, err := q.Iter(ctx)
	if err != nil {
		return err
	}
	defer iter.Close()
	for iter.Next() {
		doc, err := iter.Doc()
		if err != nil {
			return err
		}
		info, err := infoFromValue(doc.Value())
		if err != nil {
			return err
		}
		cont, err := fn(info)
		if err != nil || !cont {
			return err
		}
	}
	return iter.Err()
}

func infoFromValue(v *anyenc.Value) (Info, error) {
	root, err := cid.Decode(string(v.GetStringBytes(fieldRoot)))
	if err != nil {
		return Info{}, fmt.Errorf("filestore: bad root in row %s: %w", v.GetStringBytes(idField), err)
	}
	info := Info{
		SpaceId:    string(v.GetStringBytes(fieldSpaceId)),
		Root:       root,
		State:      string(v.GetStringBytes(fieldState)),
		Size:       int64(v.GetFloat64(fieldSize)),
		Sections:   v.GetInt(fieldSections),
		LastAccess: time.Unix(int64(v.GetInt(fieldAccess)), 0),
	}
	for _, r := range v.GetArray(fieldRefs) {
		info.Refs = append(info.Refs, string(r.GetStringBytes()))
	}
	switch info.State {
	case StateComplete:
		info.Present = info.Sections
	case StatePartial:
		info.Present = decodeBitmap(v).count(info.Sections)
	}
	return info, nil
}

// Touch bumps the LRU access time.
func (s *Store) Touch(ctx context.Context, spaceId string, root cid.Cid) error {
	return s.updateExisting(ctx, rowId(spaceId, root), func(a *anyenc.Arena, v *anyenc.Value) {
		v.Set(fieldAccess, a.NewNumberInt(int(time.Now().Unix())))
	})
}

// AddRefs registers fileIds as users of this stored file (set union).
func (s *Store) AddRefs(ctx context.Context, spaceId string, root cid.Cid, fileIds ...string) error {
	if len(fileIds) == 0 {
		return nil
	}
	return s.updateExisting(ctx, rowId(spaceId, root), func(a *anyenc.Arena, v *anyenc.Value) {
		addRefs(a, v, fileIds)
	})
}

// RemoveRef drops one fileId ref; returns the remaining ref count so
// GC can see the file go unreferenced.
func (s *Store) RemoveRef(ctx context.Context, spaceId string, root cid.Cid, fileId string) (remaining int, err error) {
	err = s.updateExisting(ctx, rowId(spaceId, root), func(a *anyenc.Arena, v *anyenc.Value) {
		arr := v.GetArray(fieldRefs)
		out := a.NewArray()
		n := 0
		for _, r := range arr {
			if s := string(r.GetStringBytes()); s != fileId {
				out.SetArrayItem(n, a.NewString(s))
				n++
			}
		}
		v.Set(fieldRefs, out)
		remaining = n
	})
	return remaining, err
}

// Offload drops the local bytes but keeps the row (state=offloaded).
// Open handles observe the flip through the shared row state and stop
// mutating. The caller is responsible for the durability gate (only
// files with a verified networkSign may be offloaded).
//
// The bytes go before the row flips: Windows refuses to remove a file
// an open handle holds, and a row marked offloaded over bytes still on
// disk would leave the file unreadable. A failed removal changes
// nothing; a failed row write after it leaves a row with no bytes,
// which the next read refetches.
func (s *Store) Offload(ctx context.Context, spaceId string, root cid.Cid) error {
	id := rowId(spaceId, root)
	return s.withRow(id, func(rs *rowState) error {
		if err := removeCar(s.carPath(spaceId, root)); err != nil {
			return err
		}
		if err := s.updateExisting(ctx, id, func(a *anyenc.Arena, v *anyenc.Value) {
			v.Set(fieldState, a.NewString(StateOffload))
			v.Del(fieldHave)
		}); err != nil {
			return err
		}
		rs.state = StateOffload
		rs.have = nil
		rs.loaded = true
		return nil
	})
}

// Delete removes the file and its row entirely (the owning rows are
// gone). Dedup entries pointing at the root stay: a later BIND reuses
// remote content, not local bytes. The bytes go first, as in Offload.
func (s *Store) Delete(ctx context.Context, spaceId string, root cid.Cid) error {
	id := rowId(spaceId, root)
	return s.withRow(id, func(rs *rowState) error {
		if err := removeCar(s.carPath(spaceId, root)); err != nil {
			return err
		}
		if err := s.files.DeleteId(ctx, id); err != nil && !errors.Is(err, anystore.ErrDocNotFound) {
			return err
		}
		rs.state = stateGone
		rs.have = nil
		rs.loaded = true
		return nil
	})
}

// DeleteUnreferenced removes the file and its row unless a ref outside
// DeadRefs, an attach intent, or an access at or after IdleBefore holds it.
// Checks and deletion share one write transaction under the row lock.
func (s *Store) DeleteUnreferenced(ctx context.Context, u Unreferenced) (freed int64, err error) {
	id := rowId(u.SpaceId, u.Root)
	err = s.withRow(id, func(rs *rowState) error {
		tx, err := s.db.WriteTx(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()
		txCtx := tx.Context()
		info, err := s.Info(txCtx, u.SpaceId, u.Root)
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if (!u.IdleBefore.IsZero() && !info.LastAccess.Before(u.IdleBefore)) ||
			slices.ContainsFunc(info.Refs, func(ref string) bool {
				return !slices.Contains(u.DeadRefs, ref)
			}) {
			return nil
		}
		intents, err := s.Intents(txCtx, u.SpaceId, u.Root)
		if err != nil || len(intents) > 0 {
			return err
		}
		if err = removeCar(s.carPath(u.SpaceId, u.Root)); err != nil {
			return err
		}
		if err = s.files.DeleteId(txCtx, id); err != nil {
			return err
		}
		if err = tx.Commit(); err != nil {
			return err
		}
		rs.state, rs.have, rs.loaded = stateGone, nil, true
		if info.State == StateComplete || info.State == StatePartial {
			freed = info.Size
		}
		return nil
	})
	return freed, err
}

// OffloadIf drops local bytes and flips the row to StateOffload when the row
// still holds bytes, matches ExpectedState (when non-empty), was not accessed
// after NotAccessedAfter (when non-zero), and carries no ref outside SeenRefs
// and no attach intent outside SeenIntents. Checks and update share one write
// transaction under the row lock.
func (s *Store) OffloadIf(ctx context.Context, c OffloadCond) (freed int64, err error) {
	id := rowId(c.SpaceId, c.Root)
	err = s.withRow(id, func(rs *rowState) error {
		tx, err := s.db.WriteTx(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()
		txCtx := tx.Context()
		info, err := s.Info(txCtx, c.SpaceId, c.Root)
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if info.State != StateComplete && info.State != StatePartial {
			return nil
		}
		if c.ExpectedState != "" && info.State != c.ExpectedState {
			return nil
		}
		if (!c.NotAccessedAfter.IsZero() && info.LastAccess.After(c.NotAccessedAfter)) ||
			slices.ContainsFunc(info.Refs, func(ref string) bool {
				return !slices.Contains(c.SeenRefs, ref)
			}) {
			return nil
		}
		intents, err := s.Intents(txCtx, c.SpaceId, c.Root)
		if err != nil || slices.ContainsFunc(intents, func(in Intent) bool {
			return !slices.Contains(c.SeenIntents, in)
		}) {
			return err
		}
		if err = removeCar(s.carPath(c.SpaceId, c.Root)); err != nil {
			return err
		}
		if err = s.updateExisting(txCtx, id, func(a *anyenc.Arena, v *anyenc.Value) {
			v.Set(fieldState, a.NewString(StateOffload))
			v.Del(fieldHave)
		}); err != nil {
			return err
		}
		if err = tx.Commit(); err != nil {
			return err
		}
		rs.state, rs.have, rs.loaded = StateOffload, nil, true
		freed = info.Size
		return nil
	})
	return freed, err
}

// SetSpaceDeletedFn wires a positive-tombstone check used by Build.Finalize
// and CreateSparse to refuse new files for deleted spaces without blocking
// foreign avatar spaces.
func (s *Store) SetSpaceDeletedFn(fn func(ctx context.Context, spaceId string) bool) {
	s.deletedMu.Lock()
	s.isSpaceDeleted = fn
	s.deletedMu.Unlock()
}

func (s *Store) spaceDeleted(ctx context.Context, spaceId string) bool {
	s.deletedMu.RLock()
	fn := s.isSpaceDeleted
	s.deletedMu.RUnlock()
	return fn != nil && fn(ctx, spaceId)
}

func (s *Store) refuseWrite(ctx context.Context, spaceId string) error {
	if s.spaceDeleted(ctx, spaceId) {
		return ErrSpaceDeleted
	}
	return ctx.Err()
}

// HasSpaceDir reports whether spaceId has a files directory on disk.
func (s *Store) HasSpaceDir(spaceId string) bool {
	_, err := os.Stat(filepath.Join(s.root, spaceId))
	return err == nil
}

// HasSpaceData reports whether spaceId has either a files directory on disk
// or any metadata row in files_local.
func (s *Store) HasSpaceData(ctx context.Context, spaceId string) (bool, error) {
	if s.HasSpaceDir(spaceId) {
		return true, nil
	}
	filter := query.Key{Path: []string{fieldSpaceId}, Filter: query.NewComp(query.CompOpEq, spaceId)}
	iter, err := s.files.Find(filter).Limit(1).Iter(ctx)
	if err != nil {
		return false, err
	}
	has := iter.Next()
	if err = errors.Join(iter.Err(), iter.Close()); err != nil {
		return false, err
	}
	return has, nil
}

// DeleteSpace drops every row and the whole per-space directory.
func (s *Store) DeleteSpace(ctx context.Context, spaceId string) error {
	for _, coll := range []anystore.Collection{s.files, s.dedup} {
		filter := query.Key{Path: []string{fieldSpaceId}, Filter: query.NewComp(query.CompOpEq, spaceId)}
		iter, err := coll.Find(filter).Iter(ctx)
		if err != nil {
			return err
		}
		var ids []string
		for iter.Next() {
			doc, derr := iter.Doc()
			if derr != nil {
				iter.Close()
				return derr
			}
			ids = append(ids, string(doc.Value().GetStringBytes(idField)))
		}
		if err = errors.Join(iter.Err(), iter.Close()); err != nil {
			return err
		}
		for _, id := range ids {
			if coll == s.files {
				if err = s.withRow(id, func(rs *rowState) error {
					rs.state = stateGone
					rs.loaded = true
					err := coll.DeleteId(ctx, id)
					if errors.Is(err, anystore.ErrDocNotFound) {
						return nil
					}
					return err
				}); err != nil {
					return err
				}
				continue
			}
			if err = coll.DeleteId(ctx, id); err != nil && !errors.Is(err, anystore.ErrDocNotFound) {
				return err
			}
		}
	}
	// The space's KV entries: the file index and attach-intent markers.
	for _, prefix := range []string{fileIndexPrefix(spaceId), intentPrefix(spaceId)} {
		if err := s.DeleteKVPrefix(ctx, prefix); err != nil {
			return err
		}
	}
	return os.RemoveAll(filepath.Join(s.root, spaceId))
}

// ContentRef is one dedup-index entry: the file already registered
// for a plaintext sha256 in this space. OwnerId locates the payloads
// row (the BIND path needs the donor row's wrapped key + networkSign).
type ContentRef struct {
	Root    cid.Cid
	FileId  string
	OwnerId string
}

// RecordContent stores the per-space sha256 → (root, fileId, ownerId)
// dedup mapping consulted by the upload BIND path. Dedup is strictly
// per-space: a cross-space hit would share a rootCid across spaces and
// break per-space GC on the node.
func (s *Store) RecordContent(ctx context.Context, spaceId string, sha256 []byte, root cid.Cid, fileId, ownerId string) error {
	id := spaceId + "/" + fmt.Sprintf("%x", sha256)
	mod := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		v.Set(fieldSpaceId, a.NewString(spaceId))
		v.Set(fieldRoot, a.NewString(root.String()))
		v.Set(fieldFileId, a.NewString(fileId))
		v.Set(fieldOwner, a.NewString(ownerId))
		return v, true, nil
	})
	_, err := s.dedup.UpsertId(ctx, id, mod)
	return err
}

// LookupContent resolves a plaintext sha256 to an already-registered
// file in this space.
func (s *Store) LookupContent(ctx context.Context, spaceId string, sha256 []byte) (ref ContentRef, ok bool, err error) {
	doc, err := s.dedup.FindId(ctx, spaceId+"/"+fmt.Sprintf("%x", sha256))
	if err != nil {
		if errors.Is(err, anystore.ErrDocNotFound) {
			return ContentRef{}, false, nil
		}
		return ContentRef{}, false, err
	}
	v := doc.Value()
	root, err := cid.Decode(string(v.GetStringBytes(fieldRoot)))
	if err != nil {
		return ContentRef{}, false, err
	}
	return ContentRef{
		Root:    root,
		FileId:  string(v.GetStringBytes(fieldFileId)),
		OwnerId: string(v.GetStringBytes(fieldOwner)),
	}, true, nil
}

// SetKV persists one small device-local value.
func (s *Store) SetKV(ctx context.Context, key, value string) error {
	mod := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		v.Set("v", a.NewString(value))
		return v, true, nil
	})
	_, err := s.kv.UpsertId(ctx, key, mod)
	return err
}

// DeleteKV removes one value; missing keys are a no-op.
func (s *Store) DeleteKV(ctx context.Context, key string) error {
	err := s.kv.DeleteId(ctx, key)
	if errors.Is(err, anystore.ErrDocNotFound) {
		return nil
	}
	return err
}

// deleteKVsChunk bounds the keys one DeleteKVs statement names.
const deleteKVsChunk = 500

// DeleteKVs removes the given values in bounded statements; missing
// keys are a no-op.
func (s *Store) DeleteKVs(ctx context.Context, keys []string) error {
	for len(keys) > 0 {
		n := min(len(keys), deleteKVsChunk)
		a := &anyenc.Arena{}
		vals := make([]*anyenc.Value, n)
		for i, k := range keys[:n] {
			vals[i] = a.NewString(k)
		}
		filter := query.Key{Path: []string{idField}, Filter: query.NewInValue(vals...)}
		if _, err := s.kv.Find(filter).Delete(ctx); err != nil {
			return err
		}
		keys = keys[n:]
	}
	return nil
}

// DeleteKVPrefix removes every value whose key starts with prefix — a
// range on the primary key.
func (s *Store) DeleteKVPrefix(ctx context.Context, prefix string) error {
	if prefix == "" {
		return errors.New("filestore: DeleteKVPrefix requires a prefix")
	}
	hi, _ := prefixUpperBound(prefix)
	_, err := s.kv.Find(idRange(prefix, hi)).Delete(ctx)
	return err
}

// idRange matches ids in [lo, hi); an empty hi leaves the range open.
func idRange(lo, hi string) query.Filter {
	filter := query.And{
		query.Key{Path: []string{idField}, Filter: query.NewComp(query.CompOpGte, lo)},
	}
	if hi != "" {
		filter = append(filter, query.Key{Path: []string{idField}, Filter: query.NewComp(query.CompOpLt, hi)})
	}
	return filter
}

// prefixUpperBound is the smallest string above every string with the
// prefix: the prefix with its last non-0xFF byte incremented and the
// rest cut. ok is false when every byte is 0xFF (no upper bound).
func prefixUpperBound(prefix string) (string, bool) {
	b := []byte(prefix)
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] != 0xFF {
			b[i]++
			return string(b[:i+1]), true
		}
	}
	return "", false
}

// IntentKey is the KV key of one attach's intent marker: written (with
// the owning objectId as value) BEFORE the attach registers its row and
// cleared once the CAR ref + retry job landed. attachId is unique per
// attach, so attaches of the same content never clear each other's
// marker. GC treats a root with any marker as pinned and heals a stale
// one by re-linking the rows the crash orphaned — without it, a kill
// between the row write and the ref write would leave the only copy of
// a never-uploaded file unreferenced and GC would delete it.
func IntentKey(spaceId string, root cid.Cid, attachId string) string {
	return intentRootPrefix(spaceId, root) + attachId
}

func intentPrefix(spaceId string) string { return "intent/" + spaceId + "/" }

func intentRootPrefix(spaceId string, root cid.Cid) string {
	return intentPrefix(spaceId) + root.String() + "/"
}

// Intent is one attach-intent marker on a root.
type Intent struct {
	Key     string
	OwnerId string
}

// Intents lists root's attach-intent markers: the per-attach keys and
// the bare root key, which is a marker too. One range scan covers both:
// a CID string has no byte below '0', so [bare, bare+"0") holds only
// the bare key and the keys under bare+"/".
func (s *Store) Intents(ctx context.Context, spaceId string, root cid.Cid) ([]Intent, error) {
	bare := intentPrefix(spaceId) + root.String()
	under := bare + "/"
	iter, err := s.kv.Find(idRange(bare, bare+"0")).Iter(ctx)
	if err != nil {
		return nil, err
	}
	var out []Intent
	for iter.Next() {
		doc, derr := iter.Doc()
		if derr != nil {
			iter.Close()
			return nil, derr
		}
		v := doc.Value()
		key := string(v.GetStringBytes(idField))
		if key == bare || strings.HasPrefix(key, under) {
			out = append(out, Intent{Key: key, OwnerId: string(v.GetStringBytes("v"))})
		}
	}
	if err = errors.Join(iter.Err(), iter.Close()); err != nil {
		return nil, err
	}
	return out, nil
}

// AllIntents lists every attach-intent marker across all spaces, grouped by
// "<spaceId>/<rootCid>".
func (s *Store) AllIntents(ctx context.Context) (map[string][]Intent, error) {
	iter, err := s.kv.Find(idRange("intent/", "intent0")).Iter(ctx)
	if err != nil {
		return nil, err
	}
	var out map[string][]Intent
	for iter.Next() {
		doc, derr := iter.Doc()
		if derr != nil {
			iter.Close()
			return nil, derr
		}
		v := doc.Value()
		key := string(v.GetStringBytes(idField))
		rest, ok := strings.CutPrefix(key, "intent/")
		if !ok {
			continue
		}
		sp, tail, ok := strings.Cut(rest, "/")
		if !ok || sp == "" || tail == "" {
			continue
		}
		rootStr, _, _ := strings.Cut(tail, "/")
		if rootStr == "" {
			continue
		}
		if out == nil {
			out = make(map[string][]Intent)
		}
		rid := sp + "/" + rootStr
		out[rid] = append(out[rid], Intent{Key: key, OwnerId: string(v.GetStringBytes("v"))})
	}
	if err = errors.Join(iter.Err(), iter.Close()); err != nil {
		return nil, err
	}
	return out, nil
}

// FileIndexKey is the KV key of the local fileId → payloads-object
// entry the space layer keeps per attached file.
func FileIndexKey(spaceId, fileId string) string { return fileIndexPrefix(spaceId) + fileId }

func fileIndexPrefix(spaceId string) string { return "fidx/" + spaceId + "/" }

// GetKV reads one value; ok is false when the key was never set.
func (s *Store) GetKV(ctx context.Context, key string) (value string, ok bool, err error) {
	doc, err := s.kv.FindId(ctx, key)
	if err != nil {
		if errors.Is(err, anystore.ErrDocNotFound) {
			return "", false, nil
		}
		return "", false, err
	}
	return string(doc.Value().GetStringBytes("v")), true, nil
}

// updateExisting applies fn to an existing row in one atomic UpdateId;
// ErrNotFound if the row is absent — it never creates or resurrects a
// row, so a mutation racing a Delete cannot bring the row back.
func (s *Store) updateExisting(ctx context.Context, id string, fn func(a *anyenc.Arena, v *anyenc.Value)) error {
	mod := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		fn(a, v)
		return v, true, nil
	})
	if _, err := s.files.UpdateId(ctx, id, mod); err != nil {
		if errors.Is(err, anystore.ErrDocNotFound) {
			return ErrNotFound
		}
		return err
	}
	return nil
}

// upsertRow writes a full row (create or replace semantics for the
// managed fields).
func (s *Store) upsertRow(ctx context.Context, spaceId string, root cid.Cid, fn func(a *anyenc.Arena, v *anyenc.Value)) error {
	mod := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		v.Set(fieldSpaceId, a.NewString(spaceId))
		v.Set(fieldRoot, a.NewString(root.String()))
		v.Set(fieldAccess, a.NewNumberInt(int(time.Now().Unix())))
		fn(a, v)
		return v, true, nil
	})
	_, err := s.files.UpsertId(ctx, rowId(spaceId, root), mod)
	return err
}

func addRefs(a *anyenc.Arena, v *anyenc.Value, fileIds []string) {
	seen := map[string]bool{}
	out := a.NewArray()
	n := 0
	add := func(id string) {
		if id == "" || seen[id] {
			return
		}
		seen[id] = true
		out.SetArrayItem(n, a.NewString(id))
		n++
	}
	for _, r := range v.GetArray(fieldRefs) {
		add(string(r.GetStringBytes()))
	}
	for _, id := range fileIds {
		add(id)
	}
	v.Set(fieldRefs, out)
}

func removeCar(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func decodeBitmap(v *anyenc.Value) bitmap {
	b, err := base64.StdEncoding.DecodeString(string(v.GetStringBytes(fieldHave)))
	if err != nil {
		return nil
	}
	return b
}

func sizeValue(a *anyenc.Arena, size int64) *anyenc.Value {
	// float64 keeps 2 GiB+ sizes exact on 32-bit platforms (anyenc
	// numbers are float64; int would truncate at the platform width).
	return a.NewNumberFloat64(float64(size))
}
