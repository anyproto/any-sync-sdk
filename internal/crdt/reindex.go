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

	"github.com/anyproto/any-sync-sdk/internal/schema"
)

// ReindexLocalCollectionName stores chunked local-scope leaves captured during an in-flight rebuild.
const ReindexLocalCollectionName = "_reindex_local"

// ReindexParkedCollectionName stores, per rebuilding object, the ids of the
// changes its rewind found parked.
const ReindexParkedCollectionName = "_reindex_parked"

const reindexLocalChunkSize = 500

// reindexSide is a collection of chunk rows a rebuild keeps per object:
// ids are "<objectId> <chunk>", scoped by the space id.
type reindexSide struct {
	name    string
	indexes []anystore.IndexInfo
}

func (side reindexSide) open(ctx context.Context, db anystore.DB, create bool) (anystore.Collection, error) {
	if db == nil {
		return nil, nil
	}
	if !create {
		coll, err := db.OpenCollection(ctx, side.name)
		if errors.Is(err, anystore.ErrCollectionNotFound) {
			return nil, nil
		}
		return coll, err
	}
	coll, err := db.Collection(ctx, side.name)
	if err != nil {
		return nil, err
	}
	if missing := MissingIndexes(coll, side.indexes); len(missing) > 0 {
		if err := coll.EnsureIndex(ctx, missing...); err != nil {
			return nil, err
		}
	}
	return coll, nil
}

func (side reindexSide) owners(ctx context.Context, db anystore.DB) ([]string, error) {
	coll, err := side.open(ctx, db, false)
	if err != nil || coll == nil {
		return nil, err
	}
	iter, err := coll.Find(nil).Sort(IdField).Iter(ctx)
	if err != nil {
		return nil, err
	}
	defer iter.Close()
	var owners []string
	var last string
	for iter.Next() {
		doc, derr := iter.Doc()
		if derr != nil {
			return nil, derr
		}
		id := doc.Value().GetString(IdField)
		sep := strings.LastIndexByte(id, ' ')
		if sep <= 0 {
			continue
		}
		owner := id[:sep]
		if owner != last {
			owners = append(owners, owner)
			last = owner
		}
	}
	return owners, iter.Err()
}

func (side reindexSide) purgeObjects(ctx context.Context, db anystore.DB, objectIds []string) error {
	coll, err := side.open(ctx, db, false)
	if err != nil || coll == nil {
		return err
	}
	for ids := range slices.Chunk(objectIds, reindexLocalPurgeChunk) {
		tx, txErr := db.WriteTx(ctx)
		if txErr != nil {
			return txErr
		}
		txCtx := tx.Context()
		for _, id := range ids {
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

func (side reindexSide) purgeSpace(ctx context.Context, db anystore.DB, spaceId string, objectIds []string) error {
	coll, err := side.open(ctx, db, false)
	if err != nil || coll == nil {
		return err
	}
	var firstErr error
	if spaceId != "" {
		filter := query.Key{Path: []string{metaSpaceIdKey}, Filter: query.NewComp(query.CompOpEq, spaceId)}
		for {
			ids, ierr := reindexLocalChunkIds(ctx, coll, filter)
			if ierr != nil {
				firstErr = ierr
				break
			}
			if len(ids) == 0 {
				break
			}
			if derr := deleteReindexLocalDocIds(ctx, db, coll, ids); derr != nil {
				firstErr = derr
				break
			}
		}
	}
	if perr := side.purgeObjects(ctx, db, objectIds); perr != nil && firstErr == nil {
		firstErr = perr
	}
	return firstErr
}

var (
	reindexLocalSide = reindexSide{name: ReindexLocalCollectionName, indexes: []anystore.IndexInfo{
		{Name: "idx__reindex_local_sp", Fields: []string{metaSpaceIdKey}, Sparse: true},
	}}
	reindexParkedSide = reindexSide{name: ReindexParkedCollectionName, indexes: []anystore.IndexInfo{
		{Name: "idx__reindex_parked_sp", Fields: []string{metaSpaceIdKey}, Sparse: true},
	}}
	reindexSides = []reindexSide{reindexLocalSide, reindexParkedSide}
)

// ReindexBaseline is what an object had applied when its rebuild rewound
// it: the replay cursor, the proto upgrade mark and the changes that were
// parked.
type ReindexBaseline struct {
	Window *ReplayWindow
	// Parked holds the ids of the changes the rewind unparked.
	Parked    map[string]struct{}
	MaxAddSeq uint64
	// ProtoMark is the proto version changes above which were skipped;
	// 0 when none was.
	ProtoMark int
}

// NeverApplied reports whether the rebuild applies ch for the first time.
func (b *ReindexBaseline) NeverApplied(ch *Change) bool {
	if ch.AddSeq > b.MaxAddSeq {
		w := b.Window
		if w == nil || w.Target == 0 || ch.AddSeq > w.Target || string(ch.VersionId) > w.OrderId {
			return true
		}
	}
	if b.ProtoMark > 0 && ch.ProtoVersion > b.ProtoMark {
		return true
	}
	_, parked := b.Parked[ch.ChangeId]
	return parked
}

// ReindexRewind is what a rewind does in its WriteTx besides resetting
// the cursor.
type ReindexRewind struct {
	// InTx runs first.
	InTx func(txCtx context.Context) error
	// Unpark removes the object's parked changes and returns the ids of
	// those the baseline records.
	Unpark func(txCtx context.Context) (changeIds []string, err error)
	// Baseline stores a ReindexBaseline, unless a pending rebuild holds
	// one already.
	Baseline bool
}

// Re-index detection.
//
// Each apply stamps the touched datasets' registered versions onto the
// object's _meta.hv map (datasets the object never touched are omitted).
// When a handler's compiled-in or configured version changes — or when a
// previously recorded _meta.uv upgrade mark is satisfied by a newer
// FormatVersion / SupportedProtoVersion — the next construction reports the
// object stale so the store captures local leaves into _reindex_local, wipes
// materialized rows, and replays the tree.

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
	slices.Sort(out)
	return out
}

// StaleUpgradeMarks lists _meta.uv keys whose now-supported version strictly exceeds the recorded mark.
func StaleUpgradeMarks(storedUV map[string]int, protoVer int, formatVers map[string]int) []string {
	if len(storedUV) == 0 {
		return nil
	}
	var out []string
	for key, marked := range storedUV {
		if key == ProtoUpgradeKey {
			if protoVer > marked {
				out = append(out, key)
			}
			continue
		}
		if curFV, ok := formatVers[key]; ok && curFV > marked {
			out = append(out, key)
		}
	}
	slices.Sort(out)
	return out
}

// UnsatisfiedUpgradeMarks returns a copy of _meta.uv entries that this build still does not satisfy (runningSupported <= marked).
func UnsatisfiedUpgradeMarks(storedUV map[string]int, protoVer int, formatVers map[string]int) map[string]int {
	if len(storedUV) == 0 {
		return nil
	}
	var out map[string]int
	for key, marked := range storedUV {
		if key == ProtoUpgradeKey {
			if protoVer <= marked {
				if out == nil {
					out = make(map[string]int, len(storedUV))
				}
				out[key] = marked
			}
			continue
		}
		curFV, ok := formatVers[key]
		if !ok || curFV <= marked {
			if out == nil {
				out = make(map[string]int, len(storedUV))
			}
			out[key] = marked
		}
	}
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

// LocalLeaf is one local-scope value captured before a rebuild's wipe; Upsert is set when the pre-wipe row held only local and system fields.
type LocalLeaf struct {
	Dataset  string
	RecordId string
	Path     []string
	Value    []byte
	Version  string
	Upsert   bool
}

// Leaf keys inside the persisted array.
const (
	leafDatasetKey  = "d"
	leafRecordIdKey = "r"
	leafPathKey     = "p"
	leafValueKey    = "v"
	leafVersionKey  = "ver"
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
		if leaf.Version != "" {
			item.Set(leafVersionKey, a.NewString(leaf.Version))
		}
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
			Version:  item.GetString(leafVersionKey),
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
				Version:  leaf.Version,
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
	return reindexLocalSide.open(ctx, db, create)
}

func (c *Controller) writeReindexLocalInTx(txCtx context.Context, coll anystore.Collection, leaves []LocalLeaf) error {
	return writeReindexLocalRowsInTx(txCtx, coll, reindexLocalWrite{
		objectId: c.objectId,
		spaceId:  c.spaceId,
		leaves:   leaves,
	})
}

func (c *Controller) pruneReindexLocalInTx(txCtx context.Context, ch Change, recordIds []string) error {
	if c == nil || c.db == nil || c.objectId == "" || len(ch.Records) == 0 {
		return nil
	}
	coll, err := openReindexLocalForWrite(txCtx, c.db, false)
	if err != nil || coll == nil {
		return err
	}
	existing, err := readReindexLocalInColl(txCtx, coll, c.objectId)
	if err != nil || len(existing) == 0 {
		return err
	}
	type touchedPath struct {
		recordId string
		path     []string
	}
	var touched []touchedPath
	for i, rc := range ch.Records {
		if i >= len(recordIds) {
			break
		}
		if recordIds[i] == "" {
			continue
		}
		recId := recordIds[i]
		if c.IsShared(ch.Dataset) {
			recId = c.objectId
		}
		for _, op := range rc.Ops {
			if op.Type == OpDelete {
				touched = append(touched, touchedPath{recordId: recId})
				continue
			}
			if len(op.Path) > 0 {
				touched = append(touched, touchedPath{recordId: recId, path: op.Path})
				continue
			}
			if op.Payload != nil && op.Payload.Type() == anyenc.TypeObject {
				obj, _ := op.Payload.Object()
				obj.Visit(func(k []byte, _ *anyenc.Value) {
					touched = append(touched, touchedPath{recordId: recId, path: strings.Split(string(k), ".")})
				})
			}
		}
	}
	if len(touched) == 0 {
		return nil
	}
	kept := make([]LocalLeaf, 0, len(existing))
	for _, leaf := range existing {
		if leaf.Dataset != ch.Dataset {
			kept = append(kept, leaf)
			continue
		}
		drop := slices.ContainsFunc(touched, func(tp touchedPath) bool {
			return tp.recordId == leaf.RecordId && (len(tp.path) == 0 || pathsOverlap(leaf.Path, tp.path))
		})
		if !drop {
			kept = append(kept, leaf)
		}
	}
	if len(kept) == len(existing) {
		return nil
	}
	return c.writeReindexLocalInTx(txCtx, coll, kept)
}

func pathsOverlap(a, b []string) bool {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

type reindexLocalWrite struct {
	objectId string
	spaceId  string
	leaves   []LocalLeaf
}

func writeReindexLocalRowsInTx(txCtx context.Context, coll anystore.Collection, w reindexLocalWrite) error {
	if coll == nil {
		return nil
	}
	if _, err := coll.Find(reindexLocalObjectFilter(w.objectId)).Delete(txCtx); err != nil {
		return err
	}
	for start, chunk := 0, 0; start < len(w.leaves); start, chunk = start+reindexLocalChunkSize, chunk+1 {
		end := start + reindexLocalChunkSize
		if end > len(w.leaves) {
			end = len(w.leaves)
		}
		a := &anyenc.Arena{}
		doc := a.NewObject()
		doc.Set(IdField, a.NewString(fmt.Sprintf("%s %08d", w.objectId, chunk)))
		if w.spaceId != "" {
			doc.Set(metaSpaceIdKey, a.NewString(w.spaceId))
		}
		doc.Set(leafItemsKey, encodeLocalLeaves(a, w.leaves[start:end]))
		if err := coll.UpsertOne(txCtx, doc); err != nil {
			return err
		}
	}
	return nil
}

type reindexParkedWrite struct {
	objectId  string
	spaceId   string
	changeIds []string
}

func writeReindexParkedInTx(txCtx context.Context, coll anystore.Collection, w reindexParkedWrite) error {
	if coll == nil {
		return nil
	}
	if _, err := coll.Find(reindexLocalObjectFilter(w.objectId)).Delete(txCtx); err != nil {
		return err
	}
	a := &anyenc.Arena{}
	chunk := 0
	for ids := range slices.Chunk(w.changeIds, reindexLocalChunkSize) {
		a.Reset()
		doc := a.NewObject()
		doc.Set(IdField, a.NewString(fmt.Sprintf("%s %08d", w.objectId, chunk)))
		if w.spaceId != "" {
			doc.Set(metaSpaceIdKey, a.NewString(w.spaceId))
		}
		items := a.NewArray()
		for i, id := range ids {
			items.SetArrayItem(i, a.NewString(id))
		}
		doc.Set(leafItemsKey, items)
		if err := coll.UpsertOne(txCtx, doc); err != nil {
			return err
		}
		chunk++
	}
	return nil
}

func readReindexParked(ctx context.Context, db anystore.DB, objectId string) (map[string]struct{}, error) {
	coll, err := reindexParkedSide.open(ctx, db, false)
	if err != nil || coll == nil {
		return nil, err
	}
	iter, err := coll.Find(reindexLocalObjectFilter(objectId)).Iter(ctx)
	if err != nil {
		return nil, err
	}
	defer iter.Close()
	var out map[string]struct{}
	for iter.Next() {
		doc, derr := iter.Doc()
		if derr != nil {
			return nil, derr
		}
		for _, item := range doc.Value().GetArray(leafItemsKey) {
			if out == nil {
				out = make(map[string]struct{})
			}
			out[item.GetString()] = struct{}{}
		}
	}
	return out, iter.Err()
}

// MergeLocalLeaves combines earlier deferred leaves with freshly captured leaves; fresh values win on matching (Dataset, RecordId, Path).
func MergeLocalLeaves(base, fresh []LocalLeaf) []LocalLeaf {
	if len(base) == 0 && len(fresh) == 0 {
		return nil
	}
	cleanBase := filterReadableLeaves(base)
	cleanFresh := filterReadableLeaves(fresh)
	if len(cleanBase) == 0 && len(cleanFresh) == 0 {
		return nil
	}
	keyOf := func(l LocalLeaf) string {
		return l.Dataset + "\x00" + l.RecordId + "\x00" + strings.Join(l.Path, "\x00")
	}
	out := make([]LocalLeaf, 0, len(cleanBase)+len(cleanFresh))
	pos := make(map[string]int, len(cleanBase)+len(cleanFresh))
	appendDedup := func(list []LocalLeaf) {
		for _, l := range list {
			k := keyOf(l)
			if i, ok := pos[k]; ok {
				l.Upsert = l.Upsert || out[i].Upsert
				out[i] = l
				continue
			}
			pos[k] = len(out)
			out = append(out, l)
		}
	}
	appendDedup(cleanBase)
	appendDedup(cleanFresh)
	return out
}

// ReindexLocalBatch groups an object's local leaves for WriteReindexLocalLeaves.
type ReindexLocalBatch struct {
	ObjectId string
	SpaceId  string
	Leaves   []LocalLeaf
}

// WriteReindexLocalLeaves replaces batch.ObjectId's _reindex_local chunks with batch.Leaves (deleting all chunks when empty).
func WriteReindexLocalLeaves(ctx context.Context, db anystore.DB, batch ReindexLocalBatch) error {
	clean := filterReadableLeaves(batch.Leaves)
	coll, err := openReindexLocalForWrite(ctx, db, len(clean) > 0)
	if err != nil || coll == nil {
		return err
	}
	tx, err := db.WriteTx(ctx)
	if err != nil {
		return err
	}
	if err := writeReindexLocalRowsInTx(tx.Context(), coll, reindexLocalWrite{
		objectId: batch.ObjectId,
		spaceId:  batch.SpaceId,
		leaves:   clean,
	}); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

// WriteReindexLocalIfIdle updates batch.ObjectId's _reindex_local chunks only if _meta does not mark the object deleted or mid-rebuild.
func WriteReindexLocalIfIdle(ctx context.Context, db anystore.DB, metaColl anystore.Collection, batch ReindexLocalBatch) (wrote bool, err error) {
	clean := filterReadableLeaves(batch.Leaves)
	coll, err := openReindexLocalForWrite(ctx, db, len(clean) > 0)
	if err != nil || coll == nil {
		return coll != nil, err
	}
	tx, err := db.WriteTx(ctx)
	if err != nil {
		return false, err
	}
	txCtx := tx.Context()
	if metaColl != nil {
		row, ok, merr := ReadMetaRow(txCtx, metaColl, batch.ObjectId)
		if merr != nil {
			_ = tx.Rollback()
			return false, merr
		}
		if ok && (row.ReindexPending || row.Deleted || len(row.ReindexLeaves) > 0) {
			_ = tx.Rollback()
			return false, nil
		}
	}
	if err := writeReindexLocalRowsInTx(txCtx, coll, reindexLocalWrite{
		objectId: batch.ObjectId,
		spaceId:  batch.SpaceId,
		leaves:   clean,
	}); err != nil {
		_ = tx.Rollback()
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

// ReadReindexLocalLeaves reads all captured local-leaf chunks for objectId from _reindex_local.
func ReadReindexLocalLeaves(ctx context.Context, db anystore.DB, objectId string) ([]LocalLeaf, error) {
	coll, err := openReindexLocalForWrite(ctx, db, false)
	if err != nil || coll == nil {
		return nil, err
	}
	return readReindexLocalInColl(ctx, coll, objectId)
}

// HasReindexLocalLeaves reports whether objectId has local-leaf chunks waiting in _reindex_local.
func HasReindexLocalLeaves(ctx context.Context, db anystore.DB, objectId string) (bool, error) {
	coll, err := openReindexLocalForWrite(ctx, db, false)
	if err != nil || coll == nil {
		return false, err
	}
	n, err := coll.Find(reindexLocalObjectFilter(objectId)).Limit(1).Count(ctx)
	return n > 0, err
}

func readReindexLocalInColl(ctx context.Context, coll anystore.Collection, objectId string) ([]LocalLeaf, error) {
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

// PurgeObjectReindexLocalInTx deletes objectId's _reindex_local and _reindex_parked chunk rows inside the caller's WriteTx.
func PurgeObjectReindexLocalInTx(txCtx context.Context, db anystore.DB, objectId string) error {
	if objectId == "" {
		return nil
	}
	for _, side := range reindexSides {
		coll, err := side.open(txCtx, db, false)
		if err != nil {
			return err
		}
		if coll == nil {
			continue
		}
		if _, err = coll.Find(reindexLocalObjectFilter(objectId)).Delete(txCtx); err != nil {
			return err
		}
	}
	return nil
}

// ReindexLocalOwners returns distinct objectIds that currently have rows in _reindex_local.
func ReindexLocalOwners(ctx context.Context, db anystore.DB) ([]string, error) {
	return reindexLocalSide.owners(ctx, db)
}

// ReindexParkedOwners returns distinct objectIds that currently have rows in _reindex_parked.
func ReindexParkedOwners(ctx context.Context, db anystore.DB) ([]string, error) {
	return reindexParkedSide.owners(ctx, db)
}

// PurgeObjectReindexLocal deletes all _reindex_local and _reindex_parked chunk rows for the given objectIds in bounded transactions.
func PurgeObjectReindexLocal(ctx context.Context, db anystore.DB, objectIds ...string) error {
	if len(objectIds) == 0 {
		return nil
	}
	for _, side := range reindexSides {
		if err := side.purgeObjects(ctx, db, objectIds); err != nil {
			return err
		}
	}
	return nil
}

// PurgeSpaceReindexLocal deletes all _reindex_local and _reindex_parked rows scoped to spaceId plus any listed objectIds.
func PurgeSpaceReindexLocal(ctx context.Context, db anystore.DB, spaceId string, objectIds []string) error {
	var firstErr error
	for _, side := range reindexSides {
		if err := side.purgeSpace(ctx, db, spaceId, objectIds); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func reindexLocalChunkIds(ctx context.Context, coll anystore.Collection, filter query.Filter) ([]string, error) {
	iter, err := coll.Find(filter).Limit(reindexLocalPurgeChunk).Iter(ctx)
	if err != nil {
		return nil, err
	}
	defer iter.Close()
	var ids []string
	for iter.Next() {
		doc, derr := iter.Doc()
		if derr != nil {
			return nil, derr
		}
		if id := doc.Value().GetString(IdField); id != "" {
			ids = append(ids, id)
		}
	}
	return ids, iter.Err()
}

func deleteReindexLocalDocIds(ctx context.Context, db anystore.DB, coll anystore.Collection, ids []string) error {
	tx, err := db.WriteTx(ctx)
	if err != nil {
		return err
	}
	txCtx := tx.Context()
	for _, id := range ids {
		if derr := coll.DeleteId(txCtx, id); derr != nil && !errors.Is(derr, anystore.ErrDocNotFound) {
			_ = tx.Rollback()
			return derr
		}
	}
	return tx.Commit()
}

// ReindexPending reports whether a rebuild of this object was started and awaits PersistVersions.
func (c *Controller) ReindexPending() bool {
	return c != nil && c.reindexPending
}

// ReindexBaseline returns what the object had applied when the pending
// rebuild rewound it; nil when no rebuild is pending or none was recorded.
func (c *Controller) ReindexBaseline() *ReindexBaseline {
	if c == nil {
		return nil
	}
	return c.reindexBaseline
}

// ReindexWiped reports whether the wipe finished on the in-flight rebuild.
func (c *Controller) ReindexWiped() bool {
	return c != nil && c.reindexWiped
}

// ReindexReplayed reports whether a wipe of the in-flight rebuild has
// finished, in this attempt or an earlier one: the object's collections
// hold that rebuild's replay.
func (c *Controller) ReindexReplayed() bool {
	return c != nil && c.reindexReplayed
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
			Version:  l.Version,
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
	return c.ResetForReindexWith(ctx, leaves, ReindexRewind{})
}

// ResetForReindexWith rewinds the replay cursor, stores local leaves in _reindex_local, and marks an un-wiped rebuild in one WriteTx alongside rw.
func (c *Controller) ResetForReindexWith(ctx context.Context, leaves []LocalLeaf, rw ReindexRewind) (err error) {
	clean := filterReadableLeaves(leaves)
	localColl, err := openReindexLocalForWrite(ctx, c.db, len(clean) > 0)
	if err != nil {
		return fmt.Errorf("crdt: open reindex local: %w", err)
	}
	var (
		baseline   *ReindexBaseline
		parkedColl anystore.Collection
	)
	if rw.Baseline && !c.reindexPending {
		baseline = &ReindexBaseline{
			MaxAddSeq: c.maxAddSeq,
			Window:    cloneReplayWindow(c.replayWindow),
			ProtoMark: c.upgradeVersions[ProtoUpgradeKey],
		}
		if parkedColl, err = reindexParkedSide.open(ctx, c.db, rw.Unpark != nil); err != nil {
			return fmt.Errorf("crdt: open reindex parked: %w", err)
		}
	}
	tx, err := c.db.WriteTx(ctx)
	if err != nil {
		return fmt.Errorf("crdt: begin reindex reset tx: %w", err)
	}
	txCtx := tx.Context()
	if rw.InTx != nil {
		if err := rw.InTx(txCtx); err != nil {
			_ = tx.Rollback()
			return err
		}
	}
	var parked []string
	if rw.Unpark != nil {
		if parked, err = rw.Unpark(txCtx); err != nil {
			_ = tx.Rollback()
			return err
		}
	}
	if baseline != nil {
		if len(parked) > 0 {
			baseline.Parked = make(map[string]struct{}, len(parked))
			for _, id := range parked {
				baseline.Parked[id] = struct{}{}
			}
		}
		if err := writeReindexParkedInTx(txCtx, parkedColl, reindexParkedWrite{
			objectId:  c.objectId,
			spaceId:   c.spaceId,
			changeIds: parked,
		}); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("crdt: write reindex parked: %w", err)
		}
	}
	if err := c.writeReindexLocalInTx(txCtx, localColl, clean); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("crdt: write reindex local: %w", err)
	}
	if err := WriteMetaRow(txCtx, c.metaColl, MetaWrite{
		ObjectId:             c.objectId,
		SpaceId:              c.spaceId,
		MaxAddSeq:            0,
		MaxApplySeq:          c.maxApplySeq.Load(),
		ClearUpgradeVersions: true,
		LocalAction:          ReindexLocalClear,
		ReindexState:         ReindexMetaReset,
		Baseline:             baseline,
	}); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("crdt: commit reindex reset: %w", err)
	}
	if baseline != nil {
		c.reindexBaseline = baseline
	}
	c.maxAddSeq = 0
	c.replayWindow = nil
	c.staleDatasets = nil
	c.touchedVersions = make(map[string]int)
	c.upgradeVersions = make(map[string]int)
	c.hasUnsatisfiedUV = false
	c.reindexPending = true
	c.reindexWiped = false
	c.reindexLeaves = clean
	return nil
}

// MarkReindexWiped records that the wipe completed and clears pre-wipe handler versions.
func (c *Controller) MarkReindexWiped(ctx context.Context) error {
	done, err := c.MarkReindexWipedInTx(ctx, nil)
	if err != nil {
		return err
	}
	done()
	return nil
}

// MarkReindexWipedInTx writes the wipe mark inside the caller's
// transaction, with preserved unregistered datasets at version 0 so they
// rebuild once registered. The caller runs committed once it commits.
func (c *Controller) MarkReindexWipedInTx(txCtx context.Context, preserved []string) (committed func(), err error) {
	nextHV := make(map[string]int, len(preserved))
	for _, ds := range preserved {
		if ds != "" {
			nextHV[ds] = 0
		}
	}
	if err := WriteMetaRow(txCtx, c.metaColl, MetaWrite{
		ObjectId:        c.objectId,
		SpaceId:         c.spaceId,
		MaxAddSeq:       c.maxAddSeq,
		MaxApplySeq:     c.maxApplySeq.Load(),
		Window:          c.replayWindow,
		HandlerVersions: nextHV,
		ReplaceVersions: true,
		ReindexState:    ReindexMetaWiped,
	}); err != nil {
		return nil, err
	}
	return func() {
		c.touchedVersions = nextHV
		c.reindexPending = true
		c.reindexWiped = true
		c.reindexReplayed = true
	}, nil
}

// PersistVersions stamps current watermarks and touched handler versions and clears the in-flight rebuild state.
func (c *Controller) PersistVersions(ctx context.Context) error {
	return c.PersistVersionsWith(ctx, nil, nil)
}

// PersistVersionsWith is PersistVersions that keeps the deferred local
// leaves and runs inTx in the same WriteTx.
func (c *Controller) PersistVersionsWith(ctx context.Context, deferred []LocalLeaf, inTx func(txCtx context.Context) error) (err error) {
	clean := filterReadableLeaves(deferred)
	localColl, err := openReindexLocalForWrite(ctx, c.db, len(clean) > 0)
	if err != nil {
		return fmt.Errorf("crdt: open reindex local: %w", err)
	}
	// Parked ids are stored with a baseline only.
	var parkedColl anystore.Collection
	if c.reindexBaseline != nil {
		if parkedColl, err = reindexParkedSide.open(ctx, c.db, false); err != nil {
			return fmt.Errorf("crdt: open reindex parked: %w", err)
		}
	}
	tx, err := c.db.WriteTx(ctx)
	if err != nil {
		return fmt.Errorf("crdt: begin persist versions tx: %w", err)
	}
	txCtx := tx.Context()
	if inTx != nil {
		if err := inTx(txCtx); err != nil {
			_ = tx.Rollback()
			return err
		}
	}
	if err := writeReindexParkedInTx(txCtx, parkedColl, reindexParkedWrite{objectId: c.objectId}); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("crdt: clear reindex parked: %w", err)
	}
	if err := c.writeReindexLocalInTx(txCtx, localColl, clean); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("crdt: update reindex local: %w", err)
	}
	if err := WriteMetaRow(txCtx, c.metaColl, MetaWrite{
		ObjectId:        c.objectId,
		SpaceId:         c.spaceId,
		MaxAddSeq:       c.maxAddSeq,
		MaxApplySeq:     c.maxApplySeq.Load(),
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
	c.reindexReplayed = false
	c.reindexLeaves = nil
	c.reindexBaseline = nil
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
	slices.Sort(out)
	return out
}

// RegisteredDatasets returns every dataset name this controller handles,
// sorted. The re-index wipe walks them to find what to clear.
func (c *Controller) RegisteredDatasets() []string {
	out := make([]string, 0, len(c.handlers))
	for name := range c.handlers {
		out = append(out, name)
	}
	slices.Sort(out)
	return out
}

// StaleSpec bundles the running handler, format, and protocol versions consulted by StaleObjectsWithSpec.
type StaleSpec struct {
	HandlerVersions map[string]int
	FormatVersions  map[string]int
	ProtoVersion    int
}

// StaleObjects lists objects in spaceId needing rebuild against registered handler versions and SupportedProtoVersion.
func StaleObjects(ctx context.Context, coll anystore.Collection, spaceId string, registered map[string]int) ([]string, error) {
	return StaleObjectsWithSpec(ctx, coll, spaceId, StaleSpec{
		HandlerVersions: registered,
		ProtoVersion:    SupportedProtoVersion,
	})
}

// IsMetaRowStale reports whether row's materialized rows were built by handler, format or protocol versions other than spec's.
func IsMetaRowStale(row MetaRow, spec StaleSpec) bool {
	protoVer := spec.ProtoVersion
	if protoVer <= 0 {
		protoVer = SupportedProtoVersion
	}
	return len(StaleUpgradeMarks(row.UpgradeVersions, protoVer, spec.FormatVersions)) > 0 ||
		len(staleDatasets(row.HandlerVersions, spec.HandlerVersions)) > 0
}

// StaleObjectsWithSpec lists objects in spaceId needing rebuild from hv mismatch, repaired uv marks, or interrupted rebuild state.
func StaleObjectsWithSpec(ctx context.Context, coll anystore.Collection, spaceId string, spec StaleSpec) (out []string, err error) {
	filter := query.Key{Path: []string{metaSpaceIdKey}, Filter: query.NewComp(query.CompOpEq, spaceId)}
	iter, err := coll.Find(filter).Iter(ctx)
	if err != nil {
		return nil, fmt.Errorf("crdt: stale-objects iter: %w", err)
	}
	defer iter.Close()
	// One row's version maps, reused across the scan.
	versions := MetaRow{
		HandlerVersions: make(map[string]int, 8),
		UpgradeVersions: make(map[string]int, 4),
	}
	for iter.Next() {
		doc, derr := iter.Doc()
		if derr != nil {
			return nil, derr
		}
		v := doc.Value()
		if v.GetBool(metaDeletedKey) {
			continue
		}
		if v.GetBool(metaReindexPendingKey) || v.Get(metaReindexLocalKey) != nil || v.Get(metaReplayWindowKey) != nil {
			out = append(out, v.GetString(IdField))
			continue
		}
		clear(versions.HandlerVersions)
		clear(versions.UpgradeVersions)
		decodeHandlerVersionsInto(v.Get(metaHandlerVersionsKey), versions.HandlerVersions)
		decodeHandlerVersionsInto(v.Get(metaUpgradeVersionsKey), versions.UpgradeVersions)
		if IsMetaRowStale(versions, spec) {
			out = append(out, v.GetString(IdField))
		}
	}
	return out, iter.Err()
}
