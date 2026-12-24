package crdt

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"

	"github.com/anyproto/any-sync-sdk/internal/anyencx"
)

// keySeparator joins the object id and the record id into the document
// id of a keyed dataset. An object id never contains it, so the first
// one always splits.
const keySeparator = "/"

// KeyedId is the document id a caller names a record of objectId by in
// a keyed dataset: an id already carrying the object's prefix is
// returned as is, so a caller may pass either form. For the record id
// a change carries use KeyedStoreId.
func KeyedId(objectId, recordId string) string {
	prefix := objectId + keySeparator
	if strings.HasPrefix(recordId, prefix) {
		return recordId
	}
	return prefix + recordId
}

// KeyedStoreId is the document id the record id of a change is stored
// under on objectId. Always the object's prefix plus the id: two record
// ids of one object never share a document, whatever they hold.
func KeyedStoreId(objectId, recordId string) string {
	return objectId + keySeparator + recordId
}

// KeyedBounds is the document-id range holding every row of objectId in
// a keyed dataset: lo inclusive, hi exclusive.
func KeyedBounds(objectId string) (lo, hi string) {
	return objectId + keySeparator, objectId + string(rune(keySeparator[0]+1))
}

// ensureHandlerIndexes calls EnsureIndex for every IndexInfo a dataset
// declared on its HandlerReg. No-op for an empty slice. EnsureIndex is
// idempotent, so callers may invoke this on every open without checking
// persistence.
func ensureHandlerIndexes(ctx context.Context, indexes []anystore.IndexInfo, coll anystore.Collection) error {
	for _, idx := range indexes {
		if err := coll.EnsureIndex(ctx, idx); err != nil {
			return err
		}
	}
	return nil
}

// reconcileIndexes brings a per-object collection's indexes in line
// with the dataset's registration when the collection is opened. A
// controller whose collections were released was replaced by a newer
// one: its registration may be the older, so it leaves the set under a
// prune prefix to its successor.
func (c *Controller) reconcileIndexes(ctx context.Context, dataset string, coll anystore.Collection) error {
	prefix := c.prunePrefixes[dataset]
	if prefix == "" || !c.collsReleased.Load() {
		if err := ensureHandlerIndexes(ctx, c.indexes[dataset], coll); err != nil {
			return err
		}
	}
	if err := ensureBuiltinIndexes(ctx, coll, !c.IsShared(dataset) || c.IsKeyed(dataset)); err != nil {
		return err
	}
	if c.collsReleased.Load() {
		return nil
	}
	return DropStaleIndexes(ctx, coll, c.indexes[dataset], prefix)
}

// StaleIndexes lists the collection's indexes named under prefix that
// are not among want. An empty prefix lists none.
func StaleIndexes(coll anystore.Collection, want []anystore.IndexInfo, prefix string) []string {
	if prefix == "" {
		return nil
	}
	keep := make(map[string]struct{}, len(want))
	for _, idx := range want {
		keep[idx.Name] = struct{}{}
	}
	var stale []string
	for _, idx := range coll.GetIndexes() {
		name := idx.Info().Name
		if !strings.HasPrefix(name, prefix) {
			continue
		}
		if _, ok := keep[name]; !ok {
			stale = append(stale, name)
		}
	}
	return stale
}

// MissingIndexes lists the indexes of want the collection does not
// hold yet, by name.
func MissingIndexes(coll anystore.Collection, want []anystore.IndexInfo) []anystore.IndexInfo {
	if len(want) == 0 {
		return nil
	}
	have := make(map[string]struct{})
	for _, idx := range coll.GetIndexes() {
		have[idx.Info().Name] = struct{}{}
	}
	var missing []anystore.IndexInfo
	for _, idx := range want {
		if _, ok := have[idx.Name]; !ok {
			missing = append(missing, idx)
		}
	}
	return missing
}

// DropStaleIndexes drops the collection's indexes named under prefix
// that are not among want, so the set under a prefix follows its
// registration. No-op for an empty prefix.
func DropStaleIndexes(ctx context.Context, coll anystore.Collection, want []anystore.IndexInfo, prefix string) error {
	for _, name := range StaleIndexes(coll, want, prefix) {
		if err := coll.DropIndex(ctx, name); err != nil && !errors.Is(err, anystore.ErrIndexNotFound) {
			return err
		}
	}
	return nil
}

const legacyAddSeqIndexName = "idx__addSeq"

// builtinIndexes are ensured on per-object and keyed data collections (excluding shared `objects`).
var builtinIndexes = []anystore.IndexInfo{{Name: "idx__applySeq", Fields: []string{ApplySeqField}, Sparse: true}}

func hasIndexNamed(coll anystore.Collection, target string) bool {
	return slices.ContainsFunc(coll.GetIndexes(), func(idx anystore.Index) bool {
		return idx.Info().Name == target
	})
}

// ensureBuiltinIndexes drops legacy idx__addSeq if present and ensures idx__applySeq when withApplySeq is true.
func ensureBuiltinIndexes(ctx context.Context, coll anystore.Collection, withApplySeq bool) error {
	if hasIndexNamed(coll, legacyAddSeqIndexName) {
		if err := coll.DropIndex(ctx, legacyAddSeqIndexName); err != nil && !errors.Is(err, anystore.ErrIndexNotFound) {
			return err
		}
	}
	if !withApplySeq {
		return nil
	}
	return ensureHandlerIndexes(ctx, builtinIndexes, coll)
}

// collectionForWrite returns the on-disk collection for the dataset,
// opening it (and creating it if absent) on first use. Caches the
// handle so subsequent writes skip the open. Used by the apply path.
func (c *Controller) collectionForWrite(ctx context.Context, dataset string) (anystore.Collection, error) {
	c.collMu.Lock()
	if coll, ok := c.collections[dataset]; ok {
		c.collMu.Unlock()
		return coll, nil
	}
	c.collMu.Unlock()
	if c.inBatch {
		if coll, ok := c.batchColls[dataset]; ok {
			return coll, nil
		}
	}
	collName := c.objectId + "_" + dataset
	coll, err := c.db.Collection(ctx, collName)
	if err != nil {
		return nil, fmt.Errorf("crdt: open collection %q: %w", collName, err)
	}
	if err := c.reconcileIndexes(ctx, dataset, coll); err != nil {
		return nil, fmt.Errorf("crdt: indexes for %q: %w", dataset, err)
	}
	if c.inBatch {
		if c.batchColls == nil {
			c.batchColls = make(map[string]anystore.Collection, 2)
		}
		c.batchColls[dataset] = coll
		c.batchOpened = append(c.batchOpened, dataset)
		return coll, nil
	}
	c.collMu.Lock()
	if existing, ok := c.collections[dataset]; ok {
		coll = existing
	} else if !c.collsReleased.Load() {
		c.collections[dataset] = coll
		c.lazyOpens.Add(1)
	}
	c.collMu.Unlock()
	return coll, nil
}

// collectionForRead returns the on-disk collection for the dataset
// without creating it. Returns nil when no writer has materialised
// the dataset yet — callers treat that as "no rows". Caches the
// handle on first successful open.
//
// The nil also covers an eviction race: any-store's ErrCollectionClosed
// WRAPS ErrCollectionNotFound, so a handle closed between resolution
// and use reads as "absent" for one call — the next call re-opens by
// name and sees the data again. Callers must treat the empty result as
// a snapshot, never persist it as a negative fact (none do today; keep
// it that way).
func (c *Controller) collectionForRead(ctx context.Context, dataset string) anystore.Collection {
	coll, _ := c.openForRead(ctx, dataset)
	return coll
}

// openForRead is collectionForRead reporting why an open failed: a nil
// collection with a nil error means the collection does not exist.
func (c *Controller) openForRead(ctx context.Context, dataset string) (anystore.Collection, error) {
	c.collMu.Lock()
	if coll, ok := c.collections[dataset]; ok {
		c.collMu.Unlock()
		return coll, nil
	}
	c.collMu.Unlock()
	inBatchTx := isBatchTxCtx(ctx)
	if inBatchTx && c.inBatch {
		if coll, ok := c.batchColls[dataset]; ok {
			return coll, nil
		}
	}
	if _, ok := c.handlers[dataset]; !ok {
		return nil, nil
	}
	coll, err := c.db.OpenCollection(ctx, c.objectId+"_"+dataset)
	if isCollectionNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if inBatchTx {
		return coll, nil
	}
	if err := c.reconcileIndexes(ctx, dataset, coll); err != nil {
		return nil, err
	}
	c.collMu.Lock()
	if existing, ok := c.collections[dataset]; ok {
		coll = existing
	} else if !c.collsReleased.Load() {
		c.collections[dataset] = coll
		c.lazyOpens.Add(1)
	}
	c.collMu.Unlock()
	return coll, nil
}

// reconcileOwned reconciles the indexes of every cached per-object
// handle again.
func (c *Controller) reconcileOwned(ctx context.Context) error {
	c.collMu.Lock()
	owned := make(map[string]anystore.Collection, len(c.collections))
	for dataset, coll := range c.collections {
		if _, ok := c.shared[dataset]; !ok {
			owned[dataset] = coll
		}
	}
	c.collMu.Unlock()
	for dataset, coll := range owned {
		if err := c.reconcileIndexes(ctx, dataset, coll); err != nil {
			return fmt.Errorf("crdt: indexes for %q: %w", dataset, err)
		}
	}
	return nil
}

// CloseOwnedCollections closes and forgets every cached PER-OBJECT
// collection handle (`<objectId>_<dataset>`). Shared (per-space)
// handles and the `_meta` collection stay untouched — the Store owns
// those, and they are shared across every controller in the space.
//
// Called on ocache eviction (Object.Close / TryClose): each open
// any-store handle pins its query-planner sketch and value caches for
// the process lifetime, so with a collection-per-object schema an
// account's heap grows linearly with objects ever touched unless idle
// objects release their handles.
//
// Recovery is open-by-name: the lazy paths (collectionForWrite /
// collectionForRead) re-open on the next touch, and after this call
// they stop caching (collsReleased), so a stale Controller retained
// past eviction can never hold a closed — or later-closed — handle.
//
// Serialization: the caller (Object close path) holds — or held —
// tree.Lock with Object.closed set, so no apply is in flight on this
// controller. Unlocked readers racing the close get a one-shot
// ErrCollectionClosed and re-open by name on retry.
func (c *Controller) CloseOwnedCollections() error {
	if c == nil {
		return nil
	}
	c.collMu.Lock()
	c.collsReleased.Store(true)
	var toClose []anystore.Collection
	for name, coll := range c.collections {
		if _, isShared := c.shared[name]; isShared {
			continue
		}
		delete(c.collections, name)
		toClose = append(toClose, coll)
	}
	c.collMu.Unlock()
	var firstErr error
	for _, coll := range toClose {
		if err := coll.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// Collection returns the any-store collection backing the named
// dataset. Exposed so query / iteration paths can hit any-store
// directly without going through Controller's own helpers. Returns
// nil when the dataset has no registered handler or no writer has
// materialised the per-object collection on disk yet.
func (c *Controller) Collection(ctx context.Context, dataset string) anystore.Collection {
	c.collMu.Lock()
	coll, ok := c.collections[dataset]
	c.collMu.Unlock()
	if ok {
		return coll
	}
	return c.collectionForRead(ctx, dataset)
}

// HasCachedCollection reports whether dataset currently has a cached collection handle on c.
func (c *Controller) HasCachedCollection(dataset string) bool {
	if c == nil {
		return false
	}
	c.collMu.Lock()
	_, ok := c.collections[dataset]
	c.collMu.Unlock()
	return ok
}

// PeekCollection returns the dataset's collection for a read that must
// not wait on any-store's writer: the resident handle, else the handle
// opened by name with no index reconciliation and nothing cached. A
// nil collection with a nil error means the dataset has no handler or
// no collection on disk; an open that fails is an error, so the caller
// does not mistake it for an empty dataset.
//
// Collection and the write path ensure the dataset's indexes in a
// write transaction on first open. Under a lock the apply path waits
// on (the subscribe engine's fence) that transaction would stall every
// apply in the space for as long as the writer is busy — a declared
// index build, for one. A read through a peeked handle may run before
// the handler's indexes exist; the next Collection or write call
// reconciles them.
func (c *Controller) PeekCollection(ctx context.Context, dataset string) (anystore.Collection, error) {
	c.collMu.Lock()
	coll, ok := c.collections[dataset]
	c.collMu.Unlock()
	if ok {
		return coll, nil
	}
	if _, ok := c.handlers[dataset]; !ok {
		return nil, nil
	}
	coll, err := c.db.OpenCollection(ctx, c.objectId+"_"+dataset)
	if isCollectionNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return coll, nil
}

// ReopenCollection opens the dataset's on-disk collection directly by name,
// bypassing the per-object handle cache and skipping index reconciliation.
// Shared datasets return their store-owned handle if present. Returns
// (nil, nil) when the dataset has no handler or no collection exists on disk.
func (c *Controller) ReopenCollection(ctx context.Context, dataset string) (anystore.Collection, error) {
	if c == nil {
		return nil, nil
	}
	if _, isShared := c.shared[dataset]; isShared {
		c.collMu.Lock()
		coll := c.collections[dataset]
		c.collMu.Unlock()
		return coll, nil
	}
	if _, ok := c.handlers[dataset]; !ok {
		return nil, nil
	}
	coll, err := c.db.OpenCollection(ctx, c.objectId+"_"+dataset)
	if isCollectionNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return coll, nil
}

// RecordGetter returns a ChangeCtx.Get implementation bound to ctx —
// the one wrapper both the handler-hook and read-tracking classify
// seams share. When ctx carries a WriteTx (the apply path), reads
// reuse that tx (any-store's getReadTx), so calling it from inside a
// Modify callback or an ApplyHook is safe. Empty ids resolve to nil
// without a store round-trip.
func (c *Controller) RecordGetter(ctx context.Context) func(dataset, id string) *anyenc.Value {
	return func(dataset, id string) *anyenc.Value {
		if id == "" {
			return nil
		}
		return c.Get(ctx, dataset, id)
	}
}

// Get returns the record by id from the dataset, or nil if absent.
//
// The returned *anyenc.Value is cloned off any-store's pooled doc
// buffer — safe to retain past the FindId call. Without the clone
// the value would alias a buffer that's released back to the pool
// before this function returns (any-store's FindId releases via
// defer).
//
// id is the record id a change carries. For the id a row is stored and
// read under — what StoreIds, events and reads return — use GetStored.
func (c *Controller) Get(ctx context.Context, dataset, id string) *anyenc.Value {
	return c.GetStored(ctx, dataset, c.StoreId(dataset, id))
}

// Lookup is Get for callers that must tell an absent record from a
// read that failed: (nil, nil) when the dataset or the record does not
// exist, the store's error otherwise. Cloned like Get.
func (c *Controller) Lookup(ctx context.Context, dataset, id string) (*anyenc.Value, error) {
	return c.LookupStored(ctx, dataset, c.StoreId(dataset, id))
}

// GetStored returns the record stored under storeId in the dataset, or
// nil if absent: the document id as it is, with no object prefix added.
// Cloned like Get. A read that fails reads as absent; callers that
// must tell the two apart use LookupStored.
func (c *Controller) GetStored(ctx context.Context, dataset, storeId string) *anyenc.Value {
	v, _ := c.LookupStored(ctx, dataset, storeId)
	return v
}

// LookupStored is GetStored for callers that must tell an absent record
// from a read that failed: (nil, nil) when the dataset has no
// collection or the record does not exist, the store's error otherwise.
func (c *Controller) LookupStored(ctx context.Context, dataset, storeId string) (*anyenc.Value, error) {
	coll, err := c.openForRead(ctx, dataset)
	if errors.Is(err, anystore.ErrCollectionClosed) {
		coll, err = c.ReopenCollection(ctx, dataset)
	}
	if err != nil {
		return nil, err
	}
	if coll == nil {
		return nil, nil
	}
	doc, err := coll.FindId(ctx, storeId)
	if errors.Is(err, anystore.ErrCollectionClosed) {
		coll, err = c.ReopenCollection(ctx, dataset)
		if err != nil {
			return nil, err
		}
		if coll == nil {
			return nil, nil
		}
		doc, err = coll.FindId(ctx, storeId)
	}
	if errors.Is(err, anystore.ErrDocNotFound) || isCollectionNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return anyencx.Clone(doc.Value()), nil
}

// IsShared reports whether the dataset uses a per-space shared
// collection holding one row per object (write-side rule: row id =
// ObjectId, not RecordChange.Id). Subscribers projecting changes back
// to a path-based wire need this to look up the right post-apply row.
// A keyed dataset is not shared in this sense.
func (c *Controller) IsShared(dataset string) bool {
	if c == nil {
		return false
	}
	if _, ok := c.shared[dataset]; !ok {
		return false
	}
	_, keyed := c.keyed[dataset]
	return !keyed
}

// IsKeyed reports whether the dataset's records live in a per-space
// collection under `<objectId>/<recordId>` (HandlerReg.Keyed). The
// collection Collection returns for it holds every object's rows:
// bound a read with KeyedBounds.
func (c *Controller) IsKeyed(dataset string) bool {
	if c == nil {
		return false
	}
	_, ok := c.keyed[dataset]
	return ok
}

// StoreId is the document id recordId — the id a change carries — is
// stored under in dataset: the keyed id for a keyed dataset, recordId
// itself otherwise.
func (c *Controller) StoreId(dataset, recordId string) string {
	if c == nil {
		return recordId
	}
	if _, keyed := c.keyed[dataset]; keyed {
		return KeyedStoreId(c.objectId, recordId)
	}
	return recordId
}

// StoreIds rewrites record ids to the document ids they are stored
// under in dataset, in place. A no-op unless the dataset is keyed.
func (c *Controller) StoreIds(dataset string, ids []string) {
	if c == nil {
		return
	}
	if _, keyed := c.keyed[dataset]; !keyed {
		return
	}
	for i := range ids {
		ids[i] = KeyedStoreId(c.objectId, ids[i])
	}
}

// keyedObject is the object id rows of dataset are stamped with: this
// controller's when the dataset is keyed, "" otherwise.
func (c *Controller) keyedObject(dataset string) string {
	if _, keyed := c.keyed[dataset]; keyed {
		return c.objectId
	}
	return ""
}

// objectRows is the filter selecting this object's rows in a keyed
// dataset's collection.
func (c *Controller) objectRows() query.Filter { return KeyedRows(c.objectId) }

// KeyedRows is the filter selecting objectId's rows in a keyed
// dataset's collection — a range on the primary key.
func KeyedRows(objectId string) query.Filter {
	lo, hi := KeyedBounds(objectId)
	return query.And{
		query.Key{Path: []string{IdField}, Filter: query.NewComp(query.CompOpGte, lo)},
		query.Key{Path: []string{IdField}, Filter: query.NewComp(query.CompOpLt, hi)},
	}
}

// KeyedRecordId is the record id inside the keyed document id id: what
// follows the object's prefix. An id without that prefix is returned
// as is.
func KeyedRecordId(objectId, id string) string {
	return strings.TrimPrefix(id, objectId+keySeparator)
}

// KeyedNames lists the keyed datasets among regs, in order.
func KeyedNames(regs []HandlerReg) []string {
	var names []string
	for i := range regs {
		if regs[i].Keyed {
			names = append(names, regs[i].Name)
		}
	}
	return names
}

// Records returns all live (non-tombstone) records in the dataset.
//
// Each value is cloned off the iterator's reusable buffer onto its
// own parser arena so caller-held pointers stay valid past iteration
// (any-store's iter.Doc reuses one DocBuffer across Next() calls).
// For streaming over many rows, hit Collection(dataset).Find(...) +
// Iter directly and clone selectively — Records always materialises.
//
// nil for a dataset without a collection and for a read that failed;
// ListRecords tells those apart.
func (c *Controller) Records(ctx context.Context, dataset string) []*anyenc.Value {
	out, err := c.ListRecords(ctx, dataset)
	if err != nil {
		return nil
	}
	return out
}

// ListRecords is Records with the read's error: a failed open, a scan
// the context ended or a row the store cannot read is an error, never
// a short result. A damaged page fails the whole list on purpose: the
// registries read through here (devices, spaces) are only safe when
// complete, so an incomplete list must not pass as the whole. A
// dataset without a collection is (nil, nil).
func (c *Controller) ListRecords(ctx context.Context, dataset string) (out []*anyenc.Value, err error) {
	coll, err := c.openForRead(ctx, dataset)
	if errors.Is(err, anystore.ErrCollectionClosed) {
		coll, err = c.ReopenCollection(ctx, dataset)
	}
	if err != nil {
		return nil, err
	}
	if coll == nil {
		return nil, nil
	}
	var filter query.Filter
	if c.IsKeyed(dataset) {
		filter = c.objectRows()
	}
	iter, err := coll.Find(filter).Iter(ctx)
	if errors.Is(err, anystore.ErrCollectionClosed) {
		coll, err = c.ReopenCollection(ctx, dataset)
		if err != nil {
			return nil, err
		}
		if coll == nil {
			return nil, nil
		}
		iter, err = coll.Find(filter).Iter(ctx)
	}
	if err != nil {
		if isCollectionNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("crdt: records iter: %w", err)
	}
	defer iter.Close()
	for iter.Next() {
		doc, derr := iter.Doc()
		if derr != nil {
			return nil, fmt.Errorf("crdt: records doc: %w", derr)
		}
		v := doc.Value()
		if isTombstone(v) {
			continue
		}
		if cloned := anyencx.Clone(v); cloned != nil {
			out = append(out, cloned)
		}
	}
	if err = iter.Err(); err != nil {
		return nil, fmt.Errorf("crdt: records iter: %w", err)
	}
	return out, nil
}

func isCollectionNotFound(err error) bool {
	return errors.Is(err, anystore.ErrCollectionNotFound) && !errors.Is(err, anystore.ErrCollectionClosed)
}

// readAttempts bounds the reopens of a collection that keeps closing.
const readAttempts = 5

// ReadCollection runs read over the named collection; found is false, and
// read does not run, when nothing has created it yet. Everyone who opens a
// collection gets the same handle, so another reader or an eviction may close
// it under read, which then runs again from its start over a reopened one.
func ReadCollection(ctx context.Context, db anystore.DB, name string, read func(anystore.Collection) error) (found bool, err error) {
	for attempt := 1; ; attempt++ {
		var coll anystore.Collection
		if coll, err = db.OpenCollection(ctx, name); err == nil {
			err = read(coll)
		}
		closed := errors.Is(err, anystore.ErrCollectionClosed) || errors.Is(err, anystore.ErrCollectionClosedDuringOpen)
		if closed && attempt < readAttempts && ctx.Err() == nil {
			continue
		}
		if isCollectionNotFound(err) {
			return false, nil
		}
		return err == nil, err
	}
}
