package spaceimpl

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/anyproto/any-store/v2/anyenc"
	"io"
	"sort"
	"time"

	"github.com/anyproto/any-sync/app/logger"
	"github.com/ipfs/go-cid"
	"go.uber.org/zap"

	"github.com/anyproto/any-sync-sdk/internal/files/fetch"
	"github.com/anyproto/any-sync-sdk/internal/files/status"
	filestore "github.com/anyproto/any-sync-sdk/internal/files/store"
	"github.com/anyproto/any-sync-sdk/internal/files/upload"
	"github.com/anyproto/any-sync-sdk/internal/payloads"
	"github.com/anyproto/any-sync-sdk/space"
)

var filesLog = logger.NewNamed("sdk.files")

// filesAPI implements space.Files over the SDK-level upload service
// and this space's payloads surface.
type filesAPI struct {
	s *spaceImpl
}

func (s *spaceImpl) Files() space.Files {
	return &filesAPI{s: s}
}

// Attach ingests r as a file bound to objectId. See space.Files.
func (f *filesAPI) Attach(ctx context.Context, objectId string, r io.Reader, opts space.AttachOpts) (space.FileInfo, error) {
	return f.attach(ctx, objectId, r, opts, false)
}

// attach is Attach with the tier choice exposed: noInline forces the
// content-addressed tier (the account avatar, which non-members fetch
// by rootCid). Public callers never choose.
func (f *filesAPI) attach(ctx context.Context, objectId string, r io.Reader, opts space.AttachOpts, noInline bool) (space.FileInfo, error) {
	files := f.s.parent.files
	if files == nil {
		return space.FileInfo{}, errors.New("files: not configured")
	}
	if objectId == "" {
		return space.FileInfo{}, errors.New("files: objectId required")
	}
	if err := f.s.writeGate(ctx); err != nil {
		return space.FileInfo{}, err
	}
	owner, err := f.s.store.TreeEntry(ctx, objectId)
	if err != nil {
		return space.FileInfo{}, err
	}
	if !owner.Present {
		return space.FileInfo{}, fmt.Errorf("files: attach to %s: %w", objectId, space.ErrNotFound)
	}
	// Refuse a deleted owner before a byte of the body is read.
	// Registration checks again for an owner deleted during the upload.
	if owner.Deleted {
		return space.FileInfo{}, fmt.Errorf("files: attach to %s: %w", objectId, space.ErrObjectDeleted)
	}
	if err = f.validateVariant(ctx, objectId, opts); err != nil {
		return space.FileInfo{}, err
	}
	pa := f.s.PayloadsInternal()
	res, err := files.Add(ctx, payloadsRegistrar{p: pa}, f.s.id, objectId, r, upload.AddOpts{
		Name:      opts.Name,
		Mime:      opts.Mime,
		Variant:   string(opts.Variant),
		VariantOf: opts.VariantOf,
		NoInline:  noInline,
	})
	if err != nil {
		return space.FileInfo{}, err
	}
	// Seed the local fileId → payloads-object index so Get/Open resolve
	// with one lookup instead of a scan.
	if kv := f.s.parent.filesStore(); kv != nil {
		if payloadsObjId, derr := pa.ObjectId(ctx, objectId); derr == nil {
			_ = kv.SetKV(ctx, fileIndexKey(f.s.id, res.FileId), payloadsObjId)
		}
	}
	if res.Inline {
		// Full-tier attaches emit through the queue transitions; inline
		// never touches the queue, so emit its (terminal) status here.
		f.s.parent.fileStatusSubs.dispatch(f.s.id, space.FileStatus{
			FileId:   res.FileId,
			ObjectId: objectId,
			State:    space.FileStateDurable,
			Cached:   true,
		})
	}
	return space.FileInfo{
		FileId:    res.FileId,
		ObjectId:  objectId,
		RootCid:   res.RootCid,
		Size:      res.Size,
		Inline:    res.Inline,
		Durable:   res.Durable,
		Name:      opts.Name,
		Mime:      opts.Mime,
		Cached:    true, // just written (inline rides the row itself)
		Variant:   opts.Variant,
		VariantOf: opts.VariantOf,
	}, nil
}

// validateVariant enforces the variant attach contract: both fields
// together, and the original must be a file of the SAME object (that
// keeps sibling resolution a one-collection scan).
func (f *filesAPI) validateVariant(ctx context.Context, objectId string, opts space.AttachOpts) error {
	if opts.Variant == space.VariantOriginal && opts.VariantOf == "" {
		return nil
	}
	if opts.Variant == space.VariantOriginal || opts.VariantOf == "" {
		return fmt.Errorf("files: Variant and VariantOf must be set together: %w", space.ErrFileVariantInvalid)
	}
	orig, err := f.s.PayloadsInternal().FindRow(ctx, opts.VariantOf)
	if err != nil {
		return fmt.Errorf("files: variant original %s: %w", opts.VariantOf, err)
	}
	if orig.ObjectId != objectId {
		return fmt.Errorf("files: variant must attach to the original's object %s, not %s: %w", orig.ObjectId, objectId, space.ErrFileVariantInvalid)
	}
	return nil
}

// Open returns a seekable plaintext reader over the file (or one of
// its variants). See space.Files.
func (f *filesAPI) Open(ctx context.Context, fileId string, variant space.Variant) (space.FileReader, error) {
	fetchSvc := f.s.parent.fetch
	if fetchSvc == nil {
		return nil, errors.New("files: not configured")
	}
	row, err := f.s.PayloadsInternal().FindRow(ctx, fileId)
	if err != nil {
		return nil, err
	}
	if variant != space.VariantOriginal {
		if row, err = f.resolveVariant(ctx, row, variant); err != nil {
			return nil, err
		}
	}
	return f.openRow(ctx, row)
}

// openRow builds the reader pipeline for one resolved row.
func (f *filesAPI) openRow(ctx context.Context, row payloads.Row) (space.FileReader, error) {
	if row.Sealed {
		if row.UnsealErr != nil {
			return nil, fmt.Errorf("files: row %s cannot be unsealed (poisoned or malformed): %w", row.Id, row.UnsealErr)
		}
		return nil, errors.New("files: no space key (cannot decrypt)")
	}
	if row.Inline() {
		return newInlineReader(row.Enc.Inline), nil
	}
	if len(row.Enc.Key) == 0 {
		return nil, fmt.Errorf("files: row %s has no file key", row.Id)
	}
	root, err := cid.Decode(row.RootCid)
	if err != nil {
		return nil, fmt.Errorf("files: row %s rootCid: %w", row.Id, err)
	}
	r, err := f.s.parent.fetch.Open(ctx, fetchObject(f.s.id, root, row), row.Enc.Key, row.Id)
	if err != nil || row.NetworkSign != "" || f.s.isTechSpace() {
		return r, err
	}
	// The read may complete the local copy of a file nobody backed up.
	return &takeoverReader{FileReader: r, done: func() {
		// the caller's context may be over by the time it closes
		tctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), takeoverScheduleTimeout)
		defer cancel()
		f.s.scheduleTakeover(tctx, row)
	}}, nil
}

// takeoverScheduleTimeout bounds what a reader's Close spends on
// scheduling the takeover.
const takeoverScheduleTimeout = 2 * time.Second

// isTechSpace reports the tech space. Its files are not taken over on a
// read: a durable job there marks the device that set an avatar
// (TechFileUploading), and a sibling that only displayed it must not
// look like that device.
func (s *spaceImpl) isTechSpace() bool {
	tsp := s.parent.tsp
	return tsp != nil && s.id == tsp.SpaceId()
}

// takeoverReader runs done once the reader of an unsigned file closes.
type takeoverReader struct {
	space.FileReader
	done func()
}

func (r *takeoverReader) Close() error {
	err := r.FileReader.Close()
	r.done()
	return err
}

// scheduleTakeover queues the delayed backup of a file this device
// holds in full while its row is unsigned: whoever registered it has
// not made it durable, and this device can. Staggered by takeoverDelay,
// so an online creator or another downloader usually gets there first
// and the job then no-ops on the row's networkSign. Nothing is queued
// while a durable job is pending, the local copy is partial, or this
// device cannot write the receipt.
func (s *spaceImpl) scheduleTakeover(ctx context.Context, row payloads.Row) {
	q := s.parent.fqueue
	if q == nil || row.Inline() || row.NetworkSign != "" {
		return
	}
	if _, pending, err := q.Get(ctx, status.KindDurable, s.id, row.Id); err != nil || pending {
		return
	}
	root, err := cid.Decode(row.RootCid)
	if err != nil {
		return
	}
	info, err := s.parent.filesStore().Info(ctx, s.id, root)
	if err != nil || info.State != filestore.StateComplete || !s.canWrite(ctx) {
		return
	}
	if err = q.EnqueueDelayed(ctx, status.KindDurable, s.id, row.Id, takeoverDelay()); err != nil {
		filesLog.Warn("schedule durability takeover", zap.String("fileId", row.Id), zap.Error(err))
	}
}

// fetchObject names a row's content for the fetch service.
func fetchObject(spaceId string, root cid.Cid, row payloads.Row) fetch.Object {
	return fetch.Object{SpaceId: spaceId, Root: root, Durable: row.NetworkSign != "", Author: row.Author}
}

// resolveVariant finds the sibling row tagged {variantOf: orig,
// variant} among the original object's files (variants always bind to
// the same object — enforced at Attach).
func (f *filesAPI) resolveVariant(ctx context.Context, orig payloads.Row, variant space.Variant) (payloads.Row, error) {
	rows, err := f.s.PayloadsInternal().ListRows(ctx, orig.ObjectId)
	if err != nil {
		return payloads.Row{}, err
	}
	for _, r := range rows {
		if !r.Sealed && r.Enc.VariantOf == orig.Id && r.Enc.Variant == string(variant) {
			return r, nil
		}
	}
	return payloads.Row{}, fmt.Errorf("files: no %q variant of %s: %w", variant, orig.Id, space.ErrNotFound)
}

// Get returns the file's info. See space.Files.
func (f *filesAPI) Get(ctx context.Context, fileId string) (space.FileInfo, error) {
	row, err := f.s.PayloadsInternal().FindRow(ctx, fileId)
	if err != nil {
		return space.FileInfo{}, err
	}
	return f.rowToInfo(ctx, row), nil
}

// rowToInfo maps a typed row to the public FileInfo, resolving local
// availability from the store.
func (f *filesAPI) rowToInfo(ctx context.Context, row payloads.Row) space.FileInfo {
	info := space.FileInfo{
		FileId:    row.Id,
		ObjectId:  row.ObjectId,
		RootCid:   row.RootCid,
		Size:      row.Size,
		Inline:    row.Inline(),
		Durable:   row.Inline() || row.NetworkSign != "",
		Name:      row.Enc.Name,
		Mime:      row.Enc.Mime,
		Cached:    row.Inline(),
		Variant:   space.Variant(row.Enc.Variant),
		VariantOf: row.Enc.VariantOf,
	}
	if !row.Inline() {
		if root, err := cid.Decode(row.RootCid); err == nil {
			if st, err := f.s.parent.filesStore().Info(ctx, f.s.id, root); err == nil {
				info.Cached = st.State == filestore.StateComplete
			}
		}
	}
	return info
}

// List returns the space's files. See space.Files.
func (f *filesAPI) List(ctx context.Context, opts space.FileListOpts) ([]space.FileInfo, error) {
	opts.Cursor = ""
	page, err := f.ListPage(ctx, opts)
	return page.Files, err
}

// ListPage returns one page of the space's files. See space.Files.
//
// It reads the payloads rows the projection store holds and opens no
// payloads object: building each object's tree only to read rows
// already on disk made a large space's listing cost seconds and keep
// every tree in memory (PayloadsAPI.objectIds, scanRows).
func (f *filesAPI) ListPage(ctx context.Context, opts space.FileListOpts) (space.FilePage, error) {
	if opts.Limit < 0 {
		return space.FilePage{}, fmt.Errorf("files: negative limit %d", opts.Limit)
	}
	after, err := decodeFileCursor(opts.Cursor)
	if err != nil {
		return space.FilePage{}, err
	}
	pa := f.s.PayloadsInternal()
	var objIds []string
	if opts.ObjectId != "" {
		gone, err := pa.ownerDeleted(ctx, opts.ObjectId)
		if err != nil || gone {
			return space.FilePage{}, err
		}
		objId, ok, err := pa.existingObjectId(ctx, opts.ObjectId)
		if err != nil || !ok {
			return space.FilePage{}, err
		}
		if after.objId != "" && after.objId != objId {
			return space.FilePage{}, fmt.Errorf("files: cursor of another object: %w", space.ErrInvalidCursor)
		}
		objIds = []string{objId}
	} else if objIds, err = pa.objectIds(ctx); err != nil {
		return space.FilePage{}, err
	}
	// Resume at the cursor's object; it may be gone since, which
	// resumes at the next one.
	start := sort.SearchStrings(objIds, after.objId)
	// One row past the page says whether the page is the last.
	type listedRow struct {
		objId string
		row   payloads.Row
	}
	var rows []listedRow
	owners := &deletedOwners{store: f.s.store}
	full := func() bool { return opts.Limit > 0 && len(rows) > opts.Limit }
	for _, objId := range objIds[start:] {
		from := ""
		if objId == after.objId {
			from = after.fileId
		}
		if err := pa.scanRows(ctx, objId, from, owners, func(row payloads.Row) bool {
			rows = append(rows, listedRow{objId: objId, row: row})
			return !full()
		}); err != nil {
			return space.FilePage{}, err
		}
		if full() {
			break
		}
	}
	page := space.FilePage{}
	if full() {
		rows = rows[:opts.Limit]
		last := rows[len(rows)-1]
		page.Cursor = encodeFileCursor(fileCursor{objId: last.objId, fileId: last.row.Id})
	}
	page.Files = make([]space.FileInfo, 0, len(rows))
	for _, row := range rows {
		page.Files = append(page.Files, f.rowToInfo(ctx, row.row))
	}
	return page, nil
}

// Query returns the generic query surface over one object's payload
// rows. See space.Files.
func (f *filesAPI) Query(objectId string) (space.Query, error) {
	ctx := context.Background() // local reads only (derive + existence)
	pa := f.s.PayloadsInternal()
	gone, err := pa.ownerDeleted(ctx, objectId)
	if err != nil {
		return nil, err
	}
	if gone {
		return nil, fmt.Errorf("files: %s is deleted: %w", objectId, space.ErrNotFound)
	}
	objId, ok, err := pa.existingObjectId(ctx, objectId)
	if err != nil {
		return nil, err
	}
	if !ok {
		// The payloads object materializes with the first Attach; there
		// is no collection to query (or subscribe to) before that.
		return nil, fmt.Errorf("files: %s has no files yet: %w", objectId, space.ErrNotFound)
	}
	gate := func(ctx context.Context) error {
		gone, err := pa.ownerDeleted(ctx, objectId)
		if err != nil {
			return err
		}
		if gone {
			return fmt.Errorf("files: %s is deleted: %w", objectId, space.ErrNotFound)
		}
		return nil
	}
	return ownerGatedQuery{Query: f.s.Query(objId, payloads.Dataset), gate: gate}, nil
}

// ownerGatedQuery is the files Query: a query over the owner's payloads
// object that re-checks the owner on every terminal. The payloads
// object of a derived owner outlives it, so a Query held across the
// owner's deletion would otherwise keep reading its rows, and a
// Subscribe landing after the purge closed the object's subscriptions
// would stay open for good.
type ownerGatedQuery struct {
	space.Query
	gate func(ctx context.Context) error
}

func (q ownerGatedQuery) wrap(inner space.Query) space.Query {
	return ownerGatedQuery{Query: inner, gate: q.gate}
}

func (q ownerGatedQuery) Filter(filter any) space.Query { return q.wrap(q.Query.Filter(filter)) }
func (q ownerGatedQuery) Sort(sorts ...any) space.Query { return q.wrap(q.Query.Sort(sorts...)) }
func (q ownerGatedQuery) Limit(n int) space.Query       { return q.wrap(q.Query.Limit(n)) }
func (q ownerGatedQuery) Offset(n int) space.Query      { return q.wrap(q.Query.Offset(n)) }
func (q ownerGatedQuery) Projection(opts space.ProjectionOpts) space.Query {
	return q.wrap(q.Query.Projection(opts))
}

func (q ownerGatedQuery) Iter(ctx context.Context) (space.Iterator, error) {
	if err := q.gate(ctx); err != nil {
		return nil, err
	}
	return q.Query.Iter(ctx)
}

func (q ownerGatedQuery) All(ctx context.Context) ([]*anyenc.Value, error) {
	if err := q.gate(ctx); err != nil {
		return nil, err
	}
	return q.Query.All(ctx)
}

func (q ownerGatedQuery) One(ctx context.Context) (*anyenc.Value, error) {
	if err := q.gate(ctx); err != nil {
		return nil, err
	}
	return q.Query.One(ctx)
}

func (q ownerGatedQuery) Count(ctx context.Context) (int, error) {
	if err := q.gate(ctx); err != nil {
		return 0, err
	}
	return q.Query.Count(ctx)
}

func (q ownerGatedQuery) Snapshot(ctx context.Context, opts space.QueryOpts) (*space.QueryResult, error) {
	if err := q.gate(ctx); err != nil {
		return nil, err
	}
	return q.Query.Snapshot(ctx, opts)
}

// Subscribe gates twice: before, and again after the subscription is
// registered — a deletion between the two closed the object's
// subscriptions before this one existed, so it would never close.
func (q ownerGatedQuery) Subscribe(ctx context.Context, opts space.QueryOpts) (*space.QueryResult, error) {
	if err := q.gate(ctx); err != nil {
		return nil, err
	}
	res, err := q.Query.Subscribe(ctx, opts)
	if err != nil {
		return nil, err
	}
	if err := q.gate(ctx); err != nil {
		_ = res.Sub.Close()
		return nil, err
	}
	return res, nil
}

// Status derives the file's durability state on read. See space.Files.
func (f *filesAPI) Status(ctx context.Context, fileId string) (space.FileStatus, error) {
	return f.s.fileStatus(ctx, fileId)
}

// SubscribeStatus registers a local-transition listener. See
// space.Files.
func (f *filesAPI) SubscribeStatus(cb func(space.FileStatus)) (unsubscribe func()) {
	return f.s.parent.fileStatusSubs.add(f.s.id, cb)
}

// Stats aggregates this space's durability counts. See space.Files.
func (f *filesAPI) Stats(ctx context.Context) (space.FileStats, error) {
	var stats space.FileStats
	limited := map[string]bool{}
	if q := f.s.parent.fqueue; q != nil {
		jobs, err := q.ListSpace(ctx, f.s.id)
		if err != nil {
			return space.FileStats{}, err
		}
		for _, j := range jobs {
			if j.Kind == status.KindDurable && j.Limited {
				limited[j.FileId] = true
			}
		}
	}
	view := f.s.Payloads()
	objIds, err := view.ListObjects(ctx)
	if err != nil {
		return space.FileStats{}, err
	}
	for _, objId := range objIds {
		rows, err := view.ListRows(ctx, objId)
		if err != nil {
			return space.FileStats{}, err
		}
		for _, row := range rows {
			stats.Total++
			switch {
			case row.RootCid == "" || row.NetworkSign != "":
				stats.Durable++
			case limited[row.FileId]:
				stats.Limited++
			default:
				stats.InFlight++
			}
		}
	}
	return stats, nil
}

// Pin schedules a persistent full background fetch. See space.Files.
func (f *filesAPI) Pin(ctx context.Context, fileId string) error {
	q := f.s.parent.fqueue
	if q == nil {
		return errors.New("files: not configured")
	}
	row, err := f.s.PayloadsInternal().FindRow(ctx, fileId)
	if err != nil {
		return err
	}
	if row.Inline() {
		return nil // rides the row; nothing to fetch
	}
	return q.Enqueue(ctx, status.KindPin, f.s.id, fileId)
}

// Retry makes the file's pending background work due immediately,
// re-enqueueing the backup when the row is unsigned with complete
// local bytes. See space.Files.
func (f *filesAPI) Retry(ctx context.Context, fileId string) error {
	q := f.s.parent.fqueue
	if q == nil {
		return errors.New("files: not configured")
	}
	row, err := f.s.PayloadsInternal().FindRow(ctx, fileId)
	if err != nil {
		return err
	}
	kickedDurable, err := q.KickJob(ctx, status.KindDurable, f.s.id, fileId)
	if err != nil {
		return err
	}
	if _, err = q.KickJob(ctx, status.KindPin, f.s.id, fileId); err != nil {
		return err
	}
	if kickedDurable || row.Inline() || row.NetworkSign != "" {
		return nil
	}
	// Unsigned with no pending job (e.g. the row predates the queue or
	// its job was lost): re-enqueue when we hold the bytes to drive it.
	root, err := cid.Decode(row.RootCid)
	if err != nil {
		return err
	}
	info, err := f.s.parent.filesStore().Info(ctx, f.s.id, root)
	if err != nil || info.State != filestore.StateComplete {
		return nil // nothing local to upload; SYN-24 P2P may change this
	}
	return q.Enqueue(ctx, status.KindDurable, f.s.id, fileId)
}

// Offload drops the file's local bytes (refetchable-only). See
// space.Files.
func (f *filesAPI) Offload(ctx context.Context, fileId string) error {
	row, err := f.s.PayloadsInternal().FindRow(ctx, fileId)
	if err != nil {
		return err
	}
	if row.Inline() {
		return nil // rides the row; nothing local to drop
	}
	if row.NetworkSign == "" {
		return fmt.Errorf("files: offload %s — local bytes are the only copy: %w", fileId, space.ErrFileNotBackedUp)
	}
	root, err := cid.Decode(row.RootCid)
	if err != nil {
		return err
	}
	if err = f.s.parent.filesStore().Offload(ctx, f.s.id, root); err != nil {
		if errors.Is(err, filestore.ErrNotFound) {
			return nil // nothing local (never fetched here)
		}
		return err
	}
	f.s.parent.fileStatusSubs.dispatch(f.s.id, space.FileStatus{
		FileId:   row.Id,
		ObjectId: row.ObjectId,
		State:    space.FileStateDurable,
		Cached:   false,
	})
	return nil
}

// Delete removes the file's payload row (and its variant rows) in one
// synced change, then best-effort cleans the local side: pending queue
// jobs, the fileId → payloads-object index entry, and this row's
// content ref (an unreferenced CAR ages out via the safety sweep — the
// bytes are never dropped inline here). See space.Files.
func (f *filesAPI) Delete(ctx context.Context, fileId string) error {
	pa := f.s.PayloadsInternal()
	row, err := pa.FindRow(ctx, fileId)
	if err != nil {
		return err
	}
	// Cascade to variants: sibling rows of the same object tagged
	// VariantOf = fileId. Resolvable only with the space key (VariantOf
	// lives in the sealed meta) — a keyless reader deletes just the
	// addressed row, and the sweep prunes the orphans' refs if their
	// rows are later deleted too.
	victims := []payloads.Row{row}
	rows, err := pa.ListRows(ctx, row.ObjectId)
	if err != nil {
		return err
	}
	for _, r := range rows {
		if !r.Sealed && r.Enc.VariantOf == fileId {
			victims = append(victims, r)
		}
	}
	ids := make([]string, 0, len(victims))
	for _, r := range victims {
		ids = append(ids, r.Id)
	}
	if err = pa.DeleteRows(ctx, row.ObjectId, ids); err != nil {
		return err
	}
	for _, r := range victims {
		f.cleanupDeleted(ctx, r)
	}
	return nil
}

// cleanupDeleted drops one deleted row's local leftovers. Best-effort:
// every step is healed by the safety sweep (dead refs pruned,
// unreferenced CARs deleted past grace), so a failure logs and moves on
// rather than failing a deletion whose synced part already landed.
func (f *filesAPI) cleanupDeleted(ctx context.Context, row payloads.Row) {
	if q := f.s.parent.fqueue; q != nil {
		if err := q.Remove(ctx, status.KindDurable, f.s.id, row.Id); err != nil {
			filesLog.Warn("delete: remove durable job", zap.String("fileId", row.Id), zap.Error(err))
		}
		if err := q.Remove(ctx, status.KindPin, f.s.id, row.Id); err != nil {
			filesLog.Warn("delete: remove pin job", zap.String("fileId", row.Id), zap.Error(err))
		}
	}
	st := f.s.parent.filesStore()
	if st == nil {
		return
	}
	if err := st.DeleteKV(ctx, fileIndexKey(f.s.id, row.Id)); err != nil {
		filesLog.Warn("delete: clear file index", zap.String("fileId", row.Id), zap.Error(err))
	}
	if row.Inline() {
		return
	}
	root, err := cid.Decode(row.RootCid)
	if err != nil {
		return
	}
	if _, err = st.RemoveRef(ctx, f.s.id, root, row.Id); err != nil && !errors.Is(err, filestore.ErrNotFound) {
		filesLog.Warn("delete: release content ref", zap.String("fileId", row.Id), zap.Error(err))
	}
}

// inlineReader serves an inline-tier file from the unsealed row.
type inlineReader struct {
	*bytes.Reader
}

func newInlineReader(data []byte) *inlineReader {
	return &inlineReader{Reader: bytes.NewReader(data)}
}

func (r *inlineReader) Close() error { return nil }

func (r *inlineReader) Size() int64 { return r.Reader.Size() }

// payloadsRegistrar adapts PayloadsAPI to the upload.Registrar seam.
type payloadsRegistrar struct {
	p *PayloadsAPI
}

func (r payloadsRegistrar) RegisterFile(ctx context.Context, ownerId string, opts upload.RegisterOpts) (string, error) {
	fileId, _, err := r.p.RegisterFile(ctx, ownerId, RegisterFileOpts{
		RootCid:     opts.RootCid,
		Size:        opts.Size,
		NetworkSign: opts.NetworkSign,
		Enc:         opts.Enc,
	})
	return fileId, err
}

func (r payloadsRegistrar) SetNetworkSign(ctx context.Context, ownerId, fileId, sign string) error {
	return r.p.SetNetworkSign(ctx, ownerId, fileId, sign)
}

func (r payloadsRegistrar) FindRow(ctx context.Context, fileId string) (payloads.Row, error) {
	return r.p.findRow(ctx, fileId)
}

func (r payloadsRegistrar) Row(ctx context.Context, ownerId, fileId string) (payloads.Row, error) {
	return r.p.GetRow(ctx, ownerId, fileId)
}
