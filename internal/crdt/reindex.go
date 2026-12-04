package crdt

import (
	"context"
	"errors"
	"fmt"
	"sort"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"

	"github.com/anyproto/any-sync-sdk/internal/schema"
)

// ReindexLocalCollectionName stores chunked local-scope leaves captured during an in-flight rebuild.
const ReindexLocalCollectionName = "_reindex_local"

const reindexLocalChunkSize = 500

var reindexLocalIndexes = []anystore.IndexInfo{
	{Name: "idx__reindex_local_sp", Fields: []string{metaSpaceIdKey}, Sparse: true},
}

// Re-index detection.
//
// Every apply persists dataset→handler version onto the object's _meta
// row (PersistMeta). A handler whose compiled-in logic changes bumps its
// HandlerReg.Version; the next construction sees the stored version
// differ and reports the dataset stale, which is the store's cue to wipe
// the object's materialized rows and replay its tree (see
// spaceobjects/reindex.go).
//
// The wire DataVersion peers gate against is a different counter and must
// NOT be used for this: bumping it parks the dataset's changes on every
// peer still running the old code.

// staleDatasets lists datasets whose persisted handler version differs
// from the registered one, sorted for deterministic logs and tests.
//
// A dataset the object never wrote has no stored version and is never
// stale — there is nothing materialized to rebuild. A stored version for
// a dataset this controller doesn't register is ignored: the handler that
// owns it isn't loaded here (a type detached from the space),
// so a replay would not reproduce those rows anyway.
func staleDatasets(stored, registered map[string]int) []string {
	if len(stored) == 0 {
		return nil
	}
	var out []string
	for name, storedVer := range stored {
		if cur, ok := registered[name]; ok && cur != storedVer {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}

// NormalizedVersion resolves a HandlerReg.Version to the value that is
// actually persisted and compared: an unset version means 1.
func NormalizedVersion(v int) int {
	if v == 0 {
		return 1
	}
	return v
}

// versionSpan bounds the consumer half of a composed version. Well past
// any hand-maintained counter, and small enough that the pair stays
// readable in a _meta row.
const versionSpan = 1_000_000

// ComposeVersion packs an SDK-side and a consumer-side handler version
// into the single integer persisted per dataset. Only equality matters
// downstream, so any injective encoding works — this one keeps both
// halves legible (2_000_003 = SDK 2, consumer 3) and, unlike a sum,
// cannot let one side's bump cancel the other's.
func ComposeVersion(sdkVersion, consumerVersion int) int {
	if consumerVersion < 0 {
		consumerVersion = 0
	} else if consumerVersion >= versionSpan {
		consumerVersion = versionSpan - 1
	}
	return sdkVersion*versionSpan + consumerVersion
}

// StaleDatasets returns the datasets whose materialized rows were built
// by a different version of their handler. Empty for a fresh object (no
// stored versions) and for the common case where nothing changed.
func (c *Controller) StaleDatasets() []string {
	if c == nil {
		return nil
	}
	return c.staleDatasets
}

// LocalLeaf is one local-scope value captured before a rebuild's wipe.
type LocalLeaf struct {
	Dataset  string
	RecordId string
	Path     []string
	Value    []byte
	Upsert   bool
}

// Leaf keys inside the persisted array.
const (
	leafDatasetKey  = "d"
	leafRecordIdKey = "r"
	leafPathKey     = "p"
	leafValueKey    = "v"
	leafUpsertKey   = "u"
	leafItemsKey    = "l"
)

func encodeLocalLeaves(a *anyenc.Arena, leaves []LocalLeaf) *anyenc.Value {
	arr := a.NewArray()
	n := 0
	for _, leaf := range leaves {
		val, err := anyenc.Parse(leaf.Value)
		if err != nil {
			continue // unreadable capture: nothing to restore anyway
		}
		item := a.NewObject()
		item.Set(leafDatasetKey, a.NewString(leaf.Dataset))
		item.Set(leafRecordIdKey, a.NewString(leaf.RecordId))
		path := a.NewArray()
		for i, seg := range leaf.Path {
			path.SetArrayItem(i, a.NewString(seg))
		}
		item.Set(leafPathKey, path)
		item.Set(leafValueKey, val)
		if leaf.Upsert {
			item.Set(leafUpsertKey, a.NewTrue())
		}
		arr.SetArrayItem(n, item)
		n++
	}
	return arr
}

func decodeLocalLeaves(v *anyenc.Value) []LocalLeaf {
	if v == nil || v.Type() != anyenc.TypeArray {
		return nil
	}
	items := v.GetArray()
	out := make([]LocalLeaf, 0, len(items))
	for _, item := range items {
		val := item.Get(leafValueKey)
		if val == nil {
			continue
		}
		leaf := LocalLeaf{
			Dataset:  item.GetString(leafDatasetKey),
			RecordId: item.GetString(leafRecordIdKey),
			Value:    val.MarshalTo(nil),
			Upsert:   item.GetBool(leafUpsertKey),
		}
		for _, seg := range item.GetArray(leafPathKey) {
			leaf.Path = append(leaf.Path, seg.GetString())
		}
		out = append(out, leaf)
	}
	return out
}

func reindexLocalObjectFilter(objectId string) query.Filter {
	return query.And{
		query.Key{Path: []string{IdField}, Filter: query.NewComp(query.CompOpGte, objectId+" ")},
		query.Key{Path: []string{IdField}, Filter: query.NewComp(query.CompOpLt, objectId+"!")},
	}
}

func filterReadableLeaves(leaves []LocalLeaf) []LocalLeaf {
	var out []LocalLeaf
	for _, leaf := range leaves {
		if _, err := anyenc.Parse(leaf.Value); err == nil {
			cp := LocalLeaf{
				Dataset:  leaf.Dataset,
				RecordId: leaf.RecordId,
				Value:    append([]byte(nil), leaf.Value...),
				Upsert:   leaf.Upsert,
			}
			if len(leaf.Path) > 0 {
				cp.Path = append([]string(nil), leaf.Path...)
			}
			out = append(out, cp)
		}
	}
	return out
}

func openReindexLocalForWrite(ctx context.Context, db anystore.DB, create bool) (anystore.Collection, error) {
	if db == nil {
		return nil, nil
	}
	if !create {
		coll, err := db.OpenCollection(ctx, ReindexLocalCollectionName)
		if errors.Is(err, anystore.ErrCollectionNotFound) {
			return nil, nil
		}
		return coll, err
	}
	coll, err := db.Collection(ctx, ReindexLocalCollectionName)
	if err != nil {
		return nil, err
	}
	if missing := MissingIndexes(coll, reindexLocalIndexes); len(missing) > 0 {
		if err := coll.EnsureIndex(ctx, missing...); err != nil {
			return nil, err
		}
	}
	return coll, nil
}

func (c *Controller) writeReindexLocalInTx(txCtx context.Context, coll anystore.Collection, leaves []LocalLeaf) error {
	if coll == nil {
		return nil
	}
	if _, err := coll.Find(reindexLocalObjectFilter(c.objectId)).Delete(txCtx); err != nil {
		return err
	}
	for start, chunk := 0, 0; start < len(leaves); start, chunk = start+reindexLocalChunkSize, chunk+1 {
		end := start + reindexLocalChunkSize
		if end > len(leaves) {
			end = len(leaves)
		}
		a := &anyenc.Arena{}
		doc := a.NewObject()
		doc.Set(IdField, a.NewString(fmt.Sprintf("%s %08d", c.objectId, chunk)))
		if c.spaceId != "" {
			doc.Set(metaSpaceIdKey, a.NewString(c.spaceId))
		}
		doc.Set(leafItemsKey, encodeLocalLeaves(a, leaves[start:end]))
		if err := coll.UpsertOne(txCtx, doc); err != nil {
			return err
		}
	}
	return nil
}

// ReadReindexLocalLeaves reads all captured local-leaf chunks for objectId from _reindex_local.
func ReadReindexLocalLeaves(ctx context.Context, db anystore.DB, objectId string) ([]LocalLeaf, error) {
	coll, err := openReindexLocalForWrite(ctx, db, false)
	if err != nil || coll == nil {
		return nil, err
	}
	iter, err := coll.Find(reindexLocalObjectFilter(objectId)).Sort(IdField).Iter(ctx)
	if err != nil {
		return nil, err
	}
	defer iter.Close()
	var out []LocalLeaf
	for iter.Next() {
		doc, derr := iter.Doc()
		if derr != nil {
			return nil, derr
		}
		out = append(out, decodeLocalLeaves(doc.Value().Get(leafItemsKey))...)
	}
	return out, iter.Err()
}

const reindexLocalPurgeChunk = 256

// PurgeObjectReindexLocal deletes all _reindex_local chunk rows for the given objectIds in bounded transactions.
func PurgeObjectReindexLocal(ctx context.Context, db anystore.DB, objectIds ...string) error {
	if len(objectIds) == 0 {
		return nil
	}
	coll, err := openReindexLocalForWrite(ctx, db, false)
	if err != nil || coll == nil {
		return err
	}
	for start := 0; start < len(objectIds); start += reindexLocalPurgeChunk {
		end := start + reindexLocalPurgeChunk
		if end > len(objectIds) {
			end = len(objectIds)
		}
		tx, txErr := db.WriteTx(ctx)
		if txErr != nil {
			return txErr
		}
		txCtx := tx.Context()
		for _, id := range objectIds[start:end] {
			if id == "" {
				continue
			}
			if _, derr := coll.Find(reindexLocalObjectFilter(id)).Delete(txCtx); derr != nil {
				_ = tx.Rollback()
				return derr
			}
		}
		if cErr := tx.Commit(); cErr != nil {
			return cErr
		}
	}
	return nil
}

// PurgeSpaceReindexLocal deletes all _reindex_local rows scoped to spaceId plus any listed objectIds.
func PurgeSpaceReindexLocal(ctx context.Context, db anystore.DB, spaceId string, objectIds []string) error {
	coll, err := openReindexLocalForWrite(ctx, db, false)
	if err != nil || coll == nil {
		return err
	}
	var firstErr error
	if spaceId != "" {
		filter := query.Key{Path: []string{metaSpaceIdKey}, Filter: query.NewComp(query.CompOpEq, spaceId)}
		if _, derr := coll.Find(filter).Delete(ctx); derr != nil {
			firstErr = derr
		}
	}
	if perr := PurgeObjectReindexLocal(ctx, db, objectIds...); perr != nil && firstErr == nil {
		firstErr = perr
	}
	return firstErr
}

// ReindexPending reports whether a rebuild of this object was started and awaits PersistVersions.
func (c *Controller) ReindexPending() bool {
	return c != nil && c.reindexPending
}

// ReindexWiped reports whether wipeMaterialized finished on the in-flight rebuild.
func (c *Controller) ReindexWiped() bool {
	return c != nil && c.reindexWiped
}

// ReindexLocalLeaves returns a deep copy of the leaves persisted by an in-flight rebuild, or nil.
func (c *Controller) ReindexLocalLeaves() []LocalLeaf {
	if c == nil || c.reindexLeaves == nil {
		return nil
	}
	out := make([]LocalLeaf, len(c.reindexLeaves))
	for i, l := range c.reindexLeaves {
		out[i] = LocalLeaf{
			Dataset:  l.Dataset,
			RecordId: l.RecordId,
			Value:    append([]byte(nil), l.Value...),
			Upsert:   l.Upsert,
		}
		if len(l.Path) > 0 {
			out[i].Path = append([]string(nil), l.Path...)
		}
	}
	return out
}

// ResetForReindex rewinds MaxAddSeq to 0, clears any active replay window, and persists local leaves in _reindex_local.
func (c *Controller) ResetForReindex(ctx context.Context, leaves []LocalLeaf) error {
	return c.ResetForReindexWith(ctx, leaves, nil)
}

// ResetForReindexWith rewinds the replay cursor, stores local leaves in _reindex_local, and marks an un-wiped rebuild in one WriteTx alongside inTx.
func (c *Controller) ResetForReindexWith(ctx context.Context, leaves []LocalLeaf, inTx func(txCtx context.Context) error) error {
	clean := filterReadableLeaves(leaves)
	localColl, err := openReindexLocalForWrite(ctx, c.db, len(clean) > 0)
	if err != nil {
		return fmt.Errorf("crdt: open reindex local: %w", err)
	}
	tx, err := c.db.WriteTx(ctx)
	if err != nil {
		return fmt.Errorf("crdt: begin reindex reset tx: %w", err)
	}
	txCtx := tx.Context()
	if inTx != nil {
		if err := inTx(txCtx); err != nil {
			_ = tx.Rollback()
			return err
		}
	}
	if err := c.writeReindexLocalInTx(txCtx, localColl, clean); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("crdt: write reindex local: %w", err)
	}
	if err := WriteMetaRow(txCtx, c.metaColl, MetaWrite{
		ObjectId:     c.objectId,
		SpaceId:      c.spaceId,
		MaxAddSeq:    0,
		MaxApplySeq:  c.maxApplySeq,
		LocalAction:  ReindexLocalClear,
		ReindexState: ReindexMetaReset,
	}); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("crdt: commit reindex reset: %w", err)
	}
	c.maxAddSeq = 0
	c.replayWindow = nil
	c.staleDatasets = nil
	c.touchedVersions = make(map[string]int)
	c.reindexPending = true
	c.reindexWiped = false
	c.reindexLeaves = clean
	return nil
}

// MarkReindexWiped records that wipeMaterialized completed and clears pre-wipe handler versions.
func (c *Controller) MarkReindexWiped(ctx context.Context) error {
	if err := WriteMetaRow(ctx, c.metaColl, MetaWrite{
		ObjectId:        c.objectId,
		SpaceId:         c.spaceId,
		MaxAddSeq:       c.maxAddSeq,
		MaxApplySeq:     c.maxApplySeq,
		Window:          c.replayWindow,
		ReplaceVersions: true,
		ReindexState:    ReindexMetaWiped,
	}); err != nil {
		return err
	}
	c.touchedVersions = make(map[string]int)
	c.reindexPending = true
	c.reindexWiped = true
	return nil
}

// PersistVersions stamps current watermarks and touched handler versions and clears the in-flight rebuild state.
func (c *Controller) PersistVersions(ctx context.Context) error {
	localColl, err := openReindexLocalForWrite(ctx, c.db, false)
	if err != nil {
		return fmt.Errorf("crdt: open reindex local: %w", err)
	}
	tx, err := c.db.WriteTx(ctx)
	if err != nil {
		return fmt.Errorf("crdt: begin persist versions tx: %w", err)
	}
	txCtx := tx.Context()
	if localColl != nil {
		if _, err := localColl.Find(reindexLocalObjectFilter(c.objectId)).Delete(txCtx); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("crdt: clear reindex local: %w", err)
		}
	}
	if err := WriteMetaRow(txCtx, c.metaColl, MetaWrite{
		ObjectId:        c.objectId,
		SpaceId:         c.spaceId,
		MaxAddSeq:       c.maxAddSeq,
		MaxApplySeq:     c.maxApplySeq,
		Window:          c.replayWindow,
		HandlerVersions: c.touchedVersions,
		ReplaceVersions: true,
		LocalAction:     ReindexLocalClear,
		ReindexState:    ReindexMetaClear,
	}); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("crdt: commit persist versions: %w", err)
	}
	c.reindexPending = false
	c.reindexWiped = false
	c.reindexLeaves = nil
	return nil
}

// LocalFields returns the dataset's declared local-scope top-level field
// names. Local values are written by Object.LocalSet and never enter the
// DAG, so a replay cannot reproduce them — the re-index path snapshots
// these fields before the wipe and re-applies them after.
func (c *Controller) LocalFields(dataset string) []string {
	ds, ok := c.schemas[dataset]
	if !ok {
		return nil
	}
	var out []string
	for _, f := range ds.Fields {
		if f.Scope == schema.ScopeLocal {
			out = append(out, f.Id)
		}
	}
	sort.Strings(out)
	return out
}

// RegisteredDatasets returns every dataset name this controller handles,
// sorted. The re-index wipe walks them to find what to clear.
func (c *Controller) RegisteredDatasets() []string {
	out := make([]string, 0, len(c.handlers))
	for name := range c.handlers {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// StaleObjects returns the ids of objects in spaceId whose persisted
// handler versions differ from `registered`, plus those whose rebuild
// was interrupted (captured leaves still on the row) — the sweep's work
// list. Purged objects are skipped: their rows are already gone and a
// rebuild must never resurrect them.
//
// One scan of the space's _meta rows, bounded by its object count. The
// hv map is small (one entry per dataset the object wrote), so the
// per-row compare is cheap.
func StaleObjects(ctx context.Context, coll anystore.Collection, spaceId string, registered map[string]int) ([]string, error) {
	filter := query.Key{Path: []string{metaSpaceIdKey}, Filter: query.NewComp(query.CompOpEq, spaceId)}
	iter, err := coll.Find(filter).Iter(ctx)
	if err != nil {
		return nil, fmt.Errorf("crdt: stale-objects iter: %w", err)
	}
	defer iter.Close()
	var out []string
	stored := make(map[string]int, 8)
	for iter.Next() {
		doc, derr := iter.Doc()
		if derr != nil {
			return nil, derr
		}
		v := doc.Value()
		if v.GetBool(metaDeletedKey) {
			continue
		}
		if v.GetBool(metaReindexPendingKey) || v.Get(metaReindexLocalKey) != nil {
			out = append(out, v.GetString(IdField))
			continue
		}
		hv := v.Get(metaHandlerVersionsKey)
		if hv == nil || hv.Type() != anyenc.TypeObject {
			continue
		}
		clear(stored)
		decodeHandlerVersionsInto(hv, stored)
		if len(staleDatasets(stored, registered)) > 0 {
			out = append(out, v.GetString(IdField))
		}
	}
	return out, iter.Err()
}
