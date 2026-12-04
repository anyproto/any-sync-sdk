package crdt

import (
	"context"
	"fmt"
	"sort"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"

	"github.com/anyproto/any-sync-sdk/internal/schema"
)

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
	if consumerVersion < 0 || consumerVersion >= versionSpan {
		consumerVersion = consumerVersion % versionSpan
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
// Local values never entered the DAG, so no replay reproduces them; the
// re-index path re-applies these after the replay. Value is the leaf's
// anyenc encoding — the document it came from dies with its read.
type LocalLeaf struct {
	Dataset  string
	RecordId string
	Path     []string
	Value    []byte
}

// Leaf keys inside the persisted array: short, the blob rides a row
// that every load of the object reads.
const (
	leafDatasetKey  = "d"
	leafRecordIdKey = "r"
	leafPathKey     = "p"
	leafValueKey    = "v"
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
		}
		for _, seg := range item.GetArray(leafPathKey) {
			leaf.Path = append(leaf.Path, seg.GetString())
		}
		out = append(out, leaf)
	}
	return out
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
			Path:     append([]string(nil), l.Path...),
			Value:    append([]byte(nil), l.Value...),
		}
	}
	return out
}

// ResetForReindex rewinds MaxAddSeq to 0, clears any active replay window, and persists local leaves on _meta.
func (c *Controller) ResetForReindex(ctx context.Context, leaves []LocalLeaf) error {
	return c.ResetForReindexWith(ctx, leaves, nil)
}

// ResetForReindexWith rewinds the replay cursor and marks an un-wiped rebuild in one WriteTx alongside inTx.
func (c *Controller) ResetForReindexWith(ctx context.Context, leaves []LocalLeaf, inTx func(txCtx context.Context) error) error {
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
	if err := WriteMetaRow(txCtx, c.metaColl, MetaWrite{
		ObjectId:      c.objectId,
		SpaceId:       c.spaceId,
		MaxAddSeq:     0,
		MaxApplySeq:   c.maxApplySeq,
		ReindexLeaves: leaves,
		LocalAction:   ReindexLocalSet,
		ReindexState:  ReindexMetaReset,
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
	c.reindexPending = true
	c.reindexWiped = false
	c.reindexLeaves = nil
	return nil
}

// MarkReindexWiped records that wipeMaterialized completed for the in-flight rebuild.
func (c *Controller) MarkReindexWiped(ctx context.Context) error {
	if err := WriteMetaRow(ctx, c.metaColl, MetaWrite{
		ObjectId:     c.objectId,
		SpaceId:      c.spaceId,
		MaxAddSeq:    c.maxAddSeq,
		MaxApplySeq:  c.maxApplySeq,
		Window:       c.replayWindow,
		ReindexState: ReindexMetaWiped,
	}); err != nil {
		return err
	}
	c.reindexPending = true
	c.reindexWiped = true
	return nil
}

// PersistVersions stamps current watermarks and handler versions and clears the in-flight rebuild mark.
func (c *Controller) PersistVersions(ctx context.Context) error {
	if err := WriteMetaRow(ctx, c.metaColl, MetaWrite{
		ObjectId:        c.objectId,
		SpaceId:         c.spaceId,
		MaxAddSeq:       c.maxAddSeq,
		MaxApplySeq:     c.maxApplySeq,
		Window:          c.replayWindow,
		HandlerVersions: c.versions,
		LocalAction:     ReindexLocalClear,
		ReindexState:    ReindexMetaClear,
	}); err != nil {
		return err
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
