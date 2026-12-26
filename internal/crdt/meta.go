package crdt

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"
)

// MetaCollectionName is the shared collection for per-object metadata.
// Not prefixed by objectId — one collection holds metadata for all objects
// in the DB, keyed by objectId.
const MetaCollectionName = "_meta"

const (
	metaAddSeqKey          = "q"
	metaApplySeqKey        = "as"
	metaReplayWindowKey    = "w"
	metaWindowTargetKey    = "t"
	metaWindowOrderKey     = "ord"
	metaHandlerVersionsKey = "hv"
	metaUpgradeVersionsKey = "uv"
	metaReindexPendingKey  = "rp"
	metaReindexWipedKey    = "rw"
	// metaReindexReplayedKey: a wipe of the rebuild in flight committed, so
	// the object's collections hold that rebuild's replay. A rewind keeps
	// it; it goes with rp.
	metaReindexReplayedKey = "rr"
	// metaSpaceIdKey scopes a per-object row to its space. The SDK DB is
	// shared across spaces by default and AddSeq is per-space, so the
	// change-index query filters on this field. Absent on the
	// `space:<id>` watermark rows and on object rows written before
	// space-scoping (those stay invisible to the query until their next
	// change backfills the field — the accepted "index from now on"
	// behaviour).
	metaSpaceIdKey = "sp"

	// metaDeletedKey marks a per-object row as purged (object deletion).
	// Stamped in the same WriteTx as the shared-`objects` row removal,
	// bumping the row's applySeq to a fresh value, so the deletion surfaces
	// through the change-index feed as ObjectChange{Deleted:true} at an
	// applySeq strictly greater than the object's last content change.
	// Sticky: once set, never cleared (a deleted tree id is content-
	// addressable and any-sync permanently burns it, so the id never reuses).
	metaDeletedKey = "del"

	// metaDeletedHeadKey / metaReconcileVerKey are the deletion-reconcile
	// gate on the `space:<id>` row: the settings-tree head last reconciled
	// (dh) and the reconcile-logic version last applied (dv). See spacesync.
	metaDeletedHeadKey  = "dh"
	metaReconcileVerKey = "dv"

	// metaGenerationKey is the per-space rebuild epoch on the `space:<id>`
	// row. An sdk.db wipe drops the row, so the epoch changes — the signal a
	// consumer uses to detect a renumbered applySeq axis and full-reindex.
	metaGenerationKey = "gen"

	// metaSnapshotRowsKey on the `space:<id>` row records that
	// MarkSnapshotRowsStale ran for the space.
	metaSnapshotRowsKey = "sr"

	// metaRebuildingDefsKey on the `space:<id>` row lists the definition
	// objects whose rebuild has started and not finished.
	metaRebuildingDefsKey = "rd"
	// metaReindexBaselineKey holds what the object had applied when its
	// rebuild rewound it: {q, w, p}. Meaningful only next to rp.
	metaReindexBaselineKey = "rb"
	metaBaselineProtoKey   = "p"

	collParentMetaPrefix = "cp:"
	collParentField      = "p"
	collParentDirtyField = "d"

	// metaReindexLocalKey is the legacy inline local-leaf array on _meta (read for pre-chunk upgrade safety and cleared on PersistVersions; new writes store chunks in _reindex_local).
	metaReindexLocalKey = "rl"

	// spaceMetaKeyPrefix namespaces space-scoped rows inside the same
	// _meta collection. Colon is not a valid char in any-sync's
	// content-addressable object IDs, so "space:<id>" rows can't
	// collide with per-object rows keyed by objectId.
	spaceMetaKeyPrefix = "space:"

	metaBaselineRowId      = "_crdt_baseline"
	metaBaselineVersionKey = "v"
	legacyMetaSpQIndexName = "idx__meta_sp_q"
)

// CurrentCRDTBaseline is the persisted one-time whole-DB CRDT baseline version in _meta.
const CurrentCRDTBaseline = 2

// metaIndexes are the indexes every opener of the _meta collection ensures.
var metaIndexes = []anystore.IndexInfo{
	{Name: "idx__meta_sp", Fields: []string{metaSpaceIdKey}, Sparse: true},
	{Name: "idx__meta_sp_as", Fields: []string{metaSpaceIdKey, metaApplySeqKey}, Sparse: true},
}

// EnsureMetaIndexes drops legacy idx__meta_sp_q if present and builds missing metaIndexes.
func EnsureMetaIndexes(ctx context.Context, coll anystore.Collection) error {
	if hasIndexNamed(coll, legacyMetaSpQIndexName) {
		if err := coll.DropIndex(ctx, legacyMetaSpQIndexName); err != nil && !errors.Is(err, anystore.ErrIndexNotFound) {
			return err
		}
	}
	missing := MissingIndexes(coll, metaIndexes)
	if len(missing) == 0 {
		return nil
	}
	return coll.EnsureIndex(ctx, missing...)
}

// SpaceMetaKey returns the _meta document id for a space's row.
func SpaceMetaKey(spaceId string) string { return spaceMetaKeyPrefix + spaceId }

// ReplayWindow tracks an in-flight canonical-order replay batch above MaxAddSeq.
type ReplayWindow struct {
	Target  uint64
	OrderId string
}

// CursorPos represents an object's replay cursor (completed MaxAddSeq plus optional active window).
type CursorPos struct {
	MaxAddSeq uint64
	Window    *ReplayWindow
}

func cloneReplayWindow(w *ReplayWindow) *ReplayWindow {
	if w == nil || w.Target == 0 {
		return nil
	}
	cp := *w
	return &cp
}

// ReindexLocalAction controls how WriteMetaRow updates the rl field.
type ReindexLocalAction uint8

const (
	// ReindexLocalKeep leaves any existing rl field untouched.
	ReindexLocalKeep ReindexLocalAction = iota
	// ReindexLocalSet overwrites rl with MetaWrite.ReindexLeaves.
	ReindexLocalSet
	// ReindexLocalClear removes the rl field.
	ReindexLocalClear
)

// ReindexMetaState controls how WriteMetaRow updates the rp and rw flags.
type ReindexMetaState uint8

const (
	// ReindexMetaKeep leaves rp and rw untouched.
	ReindexMetaKeep ReindexMetaState = iota
	// ReindexMetaReset sets rp=true and clears rw; rr stays, and is set
	// for a row that held rp and rw.
	ReindexMetaReset
	// ReindexMetaWiped sets rp, rw and rr.
	ReindexMetaWiped
	// ReindexMetaClear removes rp, rw and rr.
	ReindexMetaClear
)

// MetaRow represents the decoded state of a per-object document in _meta.
type MetaRow struct {
	ObjectId        string
	SpaceId         string
	Window          *ReplayWindow
	ReindexBaseline *ReindexBaseline
	HandlerVersions map[string]int
	UpgradeVersions map[string]int
	ReindexLeaves   []LocalLeaf
	MaxAddSeq       uint64
	MaxApplySeq     uint64
	Deleted         bool
	ReindexPending  bool
	ReindexWiped    bool
	// ReindexReplayed: a wipe of the pending rebuild has committed.
	ReindexReplayed bool
}

// MetaWrite describes a per-object _meta upsert command; empty HandlerVersions leaves stored hv untouched unless ReplaceVersions is set.
type MetaWrite struct {
	// Baseline, when set, is stored as the rebuild's baseline.
	Baseline             *ReindexBaseline
	Window               *ReplayWindow
	HandlerVersions      map[string]int
	UpgradeMarks         map[string]int
	ObjectId             string
	SpaceId              string
	ReindexLeaves        []LocalLeaf
	MaxAddSeq            uint64
	MaxApplySeq          uint64
	LocalAction          ReindexLocalAction
	ReindexState         ReindexMetaState
	ReplaceVersions      bool
	ClearUpgradeVersions bool
}

// ReadMetaRow loads and decodes one per-object _meta row.
func ReadMetaRow(ctx context.Context, coll anystore.Collection, objectId string) (row MetaRow, ok bool, err error) {
	doc, err := coll.FindId(ctx, objectId)
	if err != nil {
		if errors.Is(err, anystore.ErrDocNotFound) {
			return MetaRow{}, false, nil
		}
		return MetaRow{}, false, err
	}
	row = DecodeMetaRow(doc.Value())
	if row.ObjectId == "" {
		row.ObjectId = objectId
	}
	return row, true, nil
}

// DecodeMetaRow decodes a _meta document value into a MetaRow.
func DecodeMetaRow(v *anyenc.Value) (row MetaRow) {
	if v == nil {
		return row
	}
	row.ObjectId = v.GetString(IdField)
	row.SpaceId = v.GetString(metaSpaceIdKey)
	decodeMetaCore(v, &row)
	return row
}

func decodeMetaCore(v *anyenc.Value, row *MetaRow) {
	row.MaxAddSeq = uint64(v.GetInt(metaAddSeqKey))
	row.MaxApplySeq = uint64(v.GetInt(metaApplySeqKey))
	row.Window = decodeReplayWindow(v)
	if rb := v.Get(metaReindexBaselineKey); rb != nil && rb.Type() == anyenc.TypeObject {
		row.ReindexBaseline = &ReindexBaseline{
			MaxAddSeq: uint64(rb.GetInt(metaAddSeqKey)),
			Window:    decodeReplayWindow(rb),
			ProtoMark: rb.GetInt(metaBaselineProtoKey),
		}
	}
	row.Deleted = v.GetBool(metaDeletedKey)
	row.ReindexPending = v.GetBool(metaReindexPendingKey)
	row.ReindexWiped = v.GetBool(metaReindexWipedKey)
	row.ReindexReplayed = row.ReindexPending && (row.ReindexWiped || v.GetBool(metaReindexReplayedKey))
	if hv := v.Get(metaHandlerVersionsKey); hv != nil && hv.Type() == anyenc.TypeObject {
		row.HandlerVersions = make(map[string]int)
		decodeHandlerVersionsInto(hv, row.HandlerVersions)
	}
	if uv := v.Get(metaUpgradeVersionsKey); uv != nil && uv.Type() == anyenc.TypeObject {
		row.UpgradeVersions = make(map[string]int)
		decodeHandlerVersionsInto(uv, row.UpgradeVersions)
	}
	if rl := v.Get(metaReindexLocalKey); rl != nil {
		row.ReindexPending = true
		row.ReindexLeaves = decodeLocalLeaves(rl)
	}
}

func decodeReplayWindow(v *anyenc.Value) *ReplayWindow {
	w := v.Get(metaReplayWindowKey)
	if w == nil || w.Type() != anyenc.TypeObject {
		return nil
	}
	target := uint64(w.GetInt(metaWindowTargetKey))
	if target == 0 {
		return nil
	}
	return &ReplayWindow{Target: target, OrderId: w.GetString(metaWindowOrderKey)}
}

func decodeHandlerVersionsInto(hv *anyenc.Value, dst map[string]int) {
	if hv == nil || hv.Type() != anyenc.TypeObject {
		return
	}
	obj, _ := hv.Object()
	obj.Visit(func(k []byte, vv *anyenc.Value) {
		if vv.Type() == anyenc.TypeNumber {
			dst[string(k)] = vv.GetInt()
		}
	})
}

type metaCoreStamp struct {
	maxAdd     int
	maxApply   uint64
	spaceId    string
	hv         map[string]int
	replaceVer bool
}

func (s metaCoreStamp) apply(a *anyenc.Arena, v *anyenc.Value) {
	v.Set(metaAddSeqKey, a.NewNumberInt(s.maxAdd))
	if v.Get(metaReplayWindowKey) != nil {
		v.Del(metaReplayWindowKey)
	}
	// A baseline or a replay mark without a pending rebuild is a leftover
	// of a build that finished the rebuild without knowing the key.
	if !v.GetBool(metaReindexPendingKey) {
		if v.Get(metaReindexBaselineKey) != nil {
			v.Del(metaReindexBaselineKey)
		}
		if v.Get(metaReindexReplayedKey) != nil {
			v.Del(metaReindexReplayedKey)
		}
	}
	// Monotonic: a purge stamps applySeq via PersistDeletionMark and a rebuild must not regress it.
	if s.maxApply > uint64(v.GetInt(metaApplySeqKey)) {
		v.Set(metaApplySeqKey, a.NewNumberInt(int(s.maxApply)))
	}
	if s.spaceId != "" {
		v.Set(metaSpaceIdKey, a.NewString(s.spaceId))
	}
	if len(s.hv) > 0 {
		hv := a.NewObject()
		for name, ver := range s.hv {
			hv.Set(name, a.NewNumberInt(ver))
		}
		v.Set(metaHandlerVersionsKey, hv)
	} else if s.replaceVer {
		v.Del(metaHandlerVersionsKey)
	}
}

func applyReplayWindow(a *anyenc.Arena, v *anyenc.Value, win *ReplayWindow) {
	if win == nil || win.Target == 0 {
		if v.Get(metaReplayWindowKey) != nil {
			v.Del(metaReplayWindowKey)
		}
		return
	}
	w := a.NewObject()
	w.Set(metaWindowTargetKey, a.NewNumberInt(int(win.Target)))
	w.Set(metaWindowOrderKey, a.NewString(win.OrderId))
	v.Set(metaReplayWindowKey, w)
}

func applyReindexMetaState(a *anyenc.Arena, v *anyenc.Value, state ReindexMetaState) {
	switch state {
	case ReindexMetaReset:
		// A build that writes no rr recorded this rebuild's wipe as rw.
		if v.GetBool(metaReindexPendingKey) && v.GetBool(metaReindexWipedKey) {
			v.Set(metaReindexReplayedKey, a.NewTrue())
		}
		v.Set(metaReindexPendingKey, a.NewTrue())
		v.Del(metaReindexWipedKey)
	case ReindexMetaWiped:
		v.Set(metaReindexPendingKey, a.NewTrue())
		v.Set(metaReindexWipedKey, a.NewTrue())
		v.Set(metaReindexReplayedKey, a.NewTrue())
	case ReindexMetaClear:
		v.Del(metaReindexPendingKey)
		v.Del(metaReindexWipedKey)
		v.Del(metaReindexReplayedKey)
		v.Del(metaReindexBaselineKey)
	}
}

func applyReindexBaseline(a *anyenc.Arena, v *anyenc.Value, b *ReindexBaseline) {
	if b == nil {
		return
	}
	rb := a.NewObject()
	rb.Set(metaAddSeqKey, a.NewNumberInt(int(b.MaxAddSeq)))
	applyReplayWindow(a, rb, b.Window)
	if b.ProtoMark > 0 {
		rb.Set(metaBaselineProtoKey, a.NewNumberInt(b.ProtoMark))
	}
	v.Set(metaReindexBaselineKey, rb)
}

func applyUpgradeMarks(a *anyenc.Arena, v *anyenc.Value, marks map[string]int, clearUV bool) {
	if clearUV {
		v.Del(metaUpgradeVersionsKey)
	}
	if len(marks) == 0 {
		return
	}
	merged := make(map[string]int, len(marks)+2)
	if cur := v.Get(metaUpgradeVersionsKey); cur != nil && cur.Type() == anyenc.TypeObject {
		decodeHandlerVersionsInto(cur, merged)
	}
	for k, ver := range marks {
		if existing, ok := merged[k]; !ok || ver < existing {
			merged[k] = ver
		}
	}
	uv := a.NewObject()
	for k, ver := range merged {
		uv.Set(k, a.NewNumberInt(ver))
	}
	v.Set(metaUpgradeVersionsKey, uv)
}

// WriteMetaRow upserts a per-object _meta row inside the record WriteTx.
// Empty SpaceId leaves sp unset, Deleted is untouched, and MaxApplySeq is monotonic.
func WriteMetaRow(ctx context.Context, coll anystore.Collection, w MetaWrite) (err error) {
	core := metaCoreStamp{
		maxAdd:     int(w.MaxAddSeq),
		maxApply:   w.MaxApplySeq,
		spaceId:    w.SpaceId,
		hv:         w.HandlerVersions,
		replaceVer: w.ReplaceVersions,
	}
	if w.LocalAction == ReindexLocalKeep && w.ReindexState == ReindexMetaKeep && w.Baseline == nil &&
		(w.Window == nil || w.Window.Target == 0) && len(w.UpgradeMarks) == 0 && !w.ClearUpgradeVersions {
		mod := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
			core.apply(a, v)
			return v, true, nil
		})
		_, err = coll.UpsertId(ctx, w.ObjectId, mod)
		return err
	}
	action := w.LocalAction
	state := w.ReindexState
	leaves := w.ReindexLeaves
	win := cloneReplayWindow(w.Window)
	marks := w.UpgradeMarks
	clearUV := w.ClearUpgradeVersions
	baseline := w.Baseline
	mod := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		core.apply(a, v)
		applyReplayWindow(a, v, win)
		applyReindexMetaState(a, v, state)
		applyReindexBaseline(a, v, baseline)
		applyUpgradeMarks(a, v, marks, clearUV)
		switch action {
		case ReindexLocalSet:
			v.Set(metaReindexLocalKey, encodeLocalLeaves(a, leaves))
		case ReindexLocalClear:
			v.Del(metaReindexLocalKey)
		}
		return v, true, nil
	})
	_, err = coll.UpsertId(ctx, w.ObjectId, mod)
	return err
}

// MetaOwnership reads the ownership fields off a per-object _meta row:
// the scoping spaceId (empty on pre-scoping rows) and the sticky purge
// marker. The orphan-collection GC uses it to decide whether a
// per-object collection's owner is live — a row claiming a live space
// without the purge marker proves liveness even when the object never
// got a shared `objects` row (base-dataset-only objects).
func MetaOwnership(v *anyenc.Value) (spaceId string, deleted bool) {
	return v.GetString(metaSpaceIdKey), v.GetBool(metaDeletedKey)
}

// ObjectSeq pairs an object id with its persisted max applySeq.
// Returned by QueryChangedObjects for the consumer-side change-index
// feed. Deleted is true when the row is a purged-object marker (the
// consumer evicts it) rather than a content change.
type ObjectSeq struct {
	ObjectId string
	ApplySeq uint64
	Deleted  bool
}

// ChangedObjectsQuery specifies a paged scan of changed objects (Limit <= 0 means uncapped; rows without sp are excluded).
type ChangedObjectsQuery struct {
	SpaceId string
	Since   uint64
	Limit   int
}

// QueryChangedObjects returns objects in q.SpaceId with applySeq > q.Since in ascending order.
// Page with the last ApplySeq; space: rows are excluded.
func QueryChangedObjects(ctx context.Context, coll anystore.Collection, q ChangedObjectsQuery) (out []ObjectSeq, err error) {
	if q.Since >= uint64(math.MaxInt) {
		return nil, nil
	}
	filter := query.And{
		query.Key{Path: []string{metaSpaceIdKey}, Filter: query.NewComp(query.CompOpEq, q.SpaceId)},
		query.Key{Path: []string{metaApplySeqKey}, Filter: query.NewComp(query.CompOpGt, int(q.Since))},
	}
	fq := coll.Find(filter).Sort(metaApplySeqKey)
	if q.Limit > 0 {
		fq = fq.Limit(uint(q.Limit))
	}
	iter, err := fq.Iter(ctx)
	if err != nil {
		return nil, fmt.Errorf("crdt: changed-objects iter: %w", err)
	}
	defer iter.Close()
	for iter.Next() {
		doc, derr := iter.Doc()
		if derr != nil {
			return nil, derr
		}
		v := doc.Value()
		out = append(out, ObjectSeq{
			ObjectId: v.GetString(IdField),
			ApplySeq: uint64(v.GetInt(metaApplySeqKey)),
			Deleted:  v.GetBool(metaDeletedKey),
		})
	}
	if err := iter.Err(); err != nil {
		return nil, fmt.Errorf("crdt: changed-objects iter: %w", err)
	}
	return out, nil
}

// MaxObjectApplySeq returns the highest persisted per-object applySeq in spaceId; run BackfillApplySeq first.
func MaxObjectApplySeq(ctx context.Context, coll anystore.Collection, spaceId string) (uint64, error) {
	iter, err := maxApplySeqQuery(coll, spaceId).Iter(ctx)
	if err != nil {
		return 0, fmt.Errorf("crdt: max-applyseq iter: %w", err)
	}
	defer iter.Close()
	if iter.Next() {
		doc, derr := iter.Doc()
		if derr != nil {
			return 0, derr
		}
		return uint64(doc.Value().GetInt(metaApplySeqKey)), nil
	}
	if err := iter.Err(); err != nil {
		return 0, fmt.Errorf("crdt: max-applyseq iter: %w", err)
	}
	return 0, nil
}

// maxApplySeqQuery reads the top of idx__meta_sp_as. The index is sparse, so the
// planner seeks it only when the filter guarantees both of its fields.
func maxApplySeqQuery(coll anystore.Collection, spaceId string) anystore.Query {
	filter := query.And{
		query.Key{Path: []string{metaSpaceIdKey}, Filter: query.NewComp(query.CompOpEq, spaceId)},
		query.Key{Path: []string{metaApplySeqKey}, Filter: query.Exists{}},
	}
	return coll.Find(filter).Sort("-" + metaApplySeqKey).Limit(1)
}

var missingApplySeqFilter = query.Key{
	Path:   []string{metaApplySeqKey},
	Filter: query.Not{Filter: query.Exists{}},
}

// BackfillApplySeq seeds applySeq := addSeq on this space's legacy
// per-object _meta rows (rows written before the applySeq watermark
// existed). One-off per space, guarded by a flag on the space's own
// _meta row; idempotent. Keeps consumer cursors valid across the
// re-key: every historical position N (AddSeq units) means the same
// thing on the applySeq axis, and the allocator seeds past it.
func BackfillApplySeq(ctx context.Context, coll anystore.Collection, spaceId string) error {
	const backfillFlagKey = "asbf"
	spaceKey := SpaceMetaKey(spaceId)
	if doc, err := coll.FindId(ctx, spaceKey); err == nil {
		if doc.Value().GetBool(backfillFlagKey) {
			return nil
		}
	} else if !errors.Is(err, anystore.ErrDocNotFound) {
		return err
	}

	filter := query.And{
		query.Key{Path: []string{metaSpaceIdKey}, Filter: query.NewComp(query.CompOpEq, spaceId)},
		missingApplySeqFilter,
	}
	// Collect ids first (the iterator and per-row updates can't share a
	// cursor), then stamp each row. Legacy rows are bounded by the
	// space's object count; this runs once per space ever.
	var ids []string
	var seqs []int
	iter, err := coll.Find(filter).Iter(ctx)
	if err != nil {
		return fmt.Errorf("crdt: applyseq backfill iter: %w", err)
	}
	for iter.Next() {
		doc, derr := iter.Doc()
		if derr != nil {
			_ = iter.Close()
			return derr
		}
		v := doc.Value()
		if q := v.GetInt(metaAddSeqKey); q > 0 {
			ids = append(ids, v.GetString(IdField))
			seqs = append(seqs, q)
		}
	}
	if err := iter.Err(); err != nil {
		_ = iter.Close()
		return fmt.Errorf("crdt: applyseq backfill iter: %w", err)
	}
	_ = iter.Close()
	for i, id := range ids {
		seq := seqs[i]
		mod := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
			if v.Get(metaApplySeqKey) != nil {
				return v, false, nil // raced a live apply — its stamp wins
			}
			v.Set(metaApplySeqKey, a.NewNumberInt(seq))
			return v, true, nil
		})
		if _, err := coll.UpdateId(ctx, id, mod); err != nil && !errors.Is(err, anystore.ErrDocNotFound) {
			return fmt.Errorf("crdt: applyseq backfill %s: %w", id, err)
		}
	}
	flagMod := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		v.Set(backfillFlagKey, a.NewTrue())
		return v, true, nil
	})
	if _, err := coll.UpsertId(ctx, spaceKey, flagMod); err != nil {
		return fmt.Errorf("crdt: applyseq backfill flag: %w", err)
	}
	return nil
}

// SnapshotRowsMarked reports whether MarkSnapshotRowsStale ran for spaceId.
func SnapshotRowsMarked(ctx context.Context, coll anystore.Collection, spaceId string) (bool, error) {
	doc, err := coll.FindId(ctx, SpaceMetaKey(spaceId))
	if errors.Is(err, anystore.ErrDocNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return doc.Value().GetBool(metaSnapshotRowsKey), nil
}

// MarkSnapshotRowsStale marks every dataset of objectIds for a rebuild, by
// storing handler version 0, and records on the space's row that it ran. An
// SDK that looks authors up in the loaded tree alone builds the rows of a tree
// with snapshots without them; the rows it left are rebuilt once.
func MarkSnapshotRowsStale(ctx context.Context, db anystore.DB, spaceId string, objectIds []string) error {
	coll, err := db.Collection(ctx, MetaCollectionName)
	if err != nil {
		return fmt.Errorf("crdt: open %s: %w", MetaCollectionName, err)
	}
	stale := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		hv := v.GetObject(metaHandlerVersionsKey)
		if hv == nil || v.GetBool(metaDeletedKey) {
			return v, false, nil
		}
		zero := a.NewObject()
		hv.Visit(func(name []byte, _ *anyenc.Value) {
			zero.Set(string(name), a.NewNumberInt(0))
		})
		v.Set(metaHandlerVersionsKey, zero)
		return v, true, nil
	})
	marked := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		v.Set(metaSnapshotRowsKey, a.NewTrue())
		return v, true, nil
	})
	tx, err := db.WriteTx(ctx)
	if err != nil {
		return fmt.Errorf("crdt: begin snapshot rows tx: %w", err)
	}
	for _, id := range objectIds {
		if _, err = coll.UpdateId(tx.Context(), id, stale); err != nil && !errors.Is(err, anystore.ErrDocNotFound) {
			_ = tx.Rollback()
			return fmt.Errorf("crdt: mark snapshot rows of %s: %w", id, err)
		}
	}
	if _, err = coll.UpsertId(tx.Context(), SpaceMetaKey(spaceId), marked); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("crdt: record snapshot rows check: %w", err)
	}
	return tx.Commit()
}

// LoadRebuildingDefinitions returns the definition objects of spaceId whose
// rebuild has started and not finished.
func LoadRebuildingDefinitions(ctx context.Context, coll anystore.Collection, spaceId string) ([]string, error) {
	doc, err := coll.FindId(ctx, SpaceMetaKey(spaceId))
	if errors.Is(err, anystore.ErrDocNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return rebuildingDefinitions(doc.Value()), nil
}

// AddRebuildingDefinition records objectId on spaceId's row as a definition
// whose rebuild is in flight.
func AddRebuildingDefinition(ctx context.Context, coll anystore.Collection, spaceId, objectId string) error {
	mod := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		ids := rebuildingDefinitions(v)
		if slices.Contains(ids, objectId) {
			return v, false, nil
		}
		setRebuildingDefinitions(a, v, append(ids, objectId))
		return v, true, nil
	})
	_, err := coll.UpsertId(ctx, SpaceMetaKey(spaceId), mod)
	return err
}

// RemoveRebuildingDefinition takes objectId off spaceId's list of
// definitions whose rebuild is in flight.
func RemoveRebuildingDefinition(ctx context.Context, coll anystore.Collection, spaceId, objectId string) error {
	mod := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		ids := rebuildingDefinitions(v)
		i := slices.Index(ids, objectId)
		if i < 0 {
			return v, false, nil
		}
		setRebuildingDefinitions(a, v, slices.Delete(ids, i, i+1))
		return v, true, nil
	})
	_, err := coll.UpdateId(ctx, SpaceMetaKey(spaceId), mod)
	if errors.Is(err, anystore.ErrDocNotFound) {
		return nil
	}
	return err
}

func rebuildingDefinitions(v *anyenc.Value) []string {
	items := v.GetArray(metaRebuildingDefsKey)
	if len(items) == 0 {
		return nil
	}
	ids := make([]string, 0, len(items)+1)
	for _, item := range items {
		if id := item.GetString(); id != "" {
			ids = append(ids, id)
		}
	}
	return ids
}

func setRebuildingDefinitions(a *anyenc.Arena, v *anyenc.Value, ids []string) {
	if len(ids) == 0 {
		v.Del(metaRebuildingDefsKey)
		return
	}
	arr := a.NewArray()
	for i, id := range ids {
		arr.SetArrayItem(i, a.NewString(id))
	}
	v.Set(metaRebuildingDefsKey, arr)
}

// HandlerVersions returns a map of dataset→version from the Controller's
// registered handlers.
func (c *Controller) HandlerVersions() map[string]int {
	if c.versions == nil {
		return map[string]int{}
	}
	return maps.Clone(c.versions)
}

// PersistMeta writes the Controller's watermarks and touched handler versions inside the caller's WriteTx; empty spaceId leaves sp unset.
func (c *Controller) PersistMeta(ctx context.Context, metaColl anystore.Collection) error {
	return WriteMetaRow(ctx, metaColl, MetaWrite{
		ObjectId:        c.objectId,
		SpaceId:         c.spaceId,
		MaxAddSeq:       c.maxAddSeq,
		MaxApplySeq:     c.maxApplySeq.Load(),
		Window:          c.replayWindow,
		HandlerVersions: c.touchedVersions,
	})
}

// LoadAndSeedMeta reads _meta, seeds watermarks (and pending rebuild state when present), and returns stored handler versions.
func (c *Controller) LoadAndSeedMeta(ctx context.Context, metaColl anystore.Collection) (handlerVersions map[string]int, err error) {
	doc, err := metaColl.FindId(ctx, c.objectId)
	if err != nil {
		if errors.Is(err, anystore.ErrDocNotFound) {
			return nil, nil
		}
		return nil, err
	}
	var row MetaRow
	decodeMetaCore(doc.Value(), &row)
	c.maxAddSeq = row.MaxAddSeq
	c.maxApplySeq.Store(row.MaxApplySeq)
	c.replayWindow = cloneReplayWindow(row.Window)
	if len(row.UpgradeVersions) > 0 {
		c.upgradeVersions = row.UpgradeVersions
	} else {
		c.upgradeVersions = make(map[string]int)
	}
	c.refreshUnsatisfiedUV()
	c.rowsPurged = row.Deleted
	if !row.Deleted && (row.ReindexPending || len(row.ReindexLeaves) > 0) {
		c.reindexPending = true
		c.reindexWiped = row.ReindexWiped
		c.reindexReplayed = row.ReindexReplayed
		if row.ReindexBaseline != nil && doc.Value().GetBool(metaReindexPendingKey) {
			if row.ReindexBaseline.Parked, err = readReindexParked(ctx, c.db, c.objectId); err != nil {
				return nil, err
			}
			c.reindexBaseline = row.ReindexBaseline
		}
		var chunkLeaves []LocalLeaf
		if c.db != nil {
			var lerr error
			chunkLeaves, lerr = ReadReindexLocalLeaves(ctx, c.db, c.objectId)
			if lerr != nil {
				return nil, lerr
			}
		}
		c.reindexLeaves = MergeLocalLeaves(row.ReindexLeaves, chunkLeaves)
	}
	return row.HandlerVersions, nil
}

// RowsPurged reports whether the object's rows were purged by its deletion
// when the Controller was built.
func (c *Controller) RowsPurged() bool { return c.rowsPurged }

// LoadSpaceMaxAddSeq reads the persisted space-level head-store
// watermark — the lower bound of "we've already replayed any-sync
// trees up to this LastAddSeq for this space". Returns 0 when no
// row exists yet (first boot or never caught up).
func LoadSpaceMaxAddSeq(ctx context.Context, coll anystore.Collection, spaceId string) (uint64, error) {
	doc, err := coll.FindId(ctx, SpaceMetaKey(spaceId))
	if err != nil {
		if errors.Is(err, anystore.ErrDocNotFound) {
			return 0, nil
		}
		return 0, err
	}
	return uint64(doc.Value().GetInt(metaAddSeqKey)), nil
}

// PersistSpaceMaxAddSeq writes the space-level head-store watermark.
// Written once at the end of a successful catch-up pass — per-change
// progress is already captured by the per-object _meta rows, so this
// value is a coarse-grained "no work needed at startup" hint, not a
// per-change atomic counter.
func PersistSpaceMaxAddSeq(ctx context.Context, coll anystore.Collection, spaceId string, maxAddSeq uint64) error {
	mod := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		v.Set(metaAddSeqKey, a.NewNumberInt(int(maxAddSeq)))
		return v, true, nil
	})
	_, err := coll.UpsertId(ctx, SpaceMetaKey(spaceId), mod)
	return err
}

// LoadSpaceDeletedGate reads the persisted deletion-reconcile gate for a
// space — the settings-tree head last reconciled (dh) and the
// reconcile-logic version last applied (dv). Returns ("", 0) when no row
// exists (fresh/rebuilt sdk.db), a guaranteed mismatch that forces exactly
// one reconcile sweep.
func LoadSpaceDeletedGate(ctx context.Context, coll anystore.Collection, spaceId string) (head string, ver int, err error) {
	doc, err := coll.FindId(ctx, SpaceMetaKey(spaceId))
	if err != nil {
		if errors.Is(err, anystore.ErrDocNotFound) {
			return "", 0, nil
		}
		return "", 0, err
	}
	v := doc.Value()
	return v.GetString(metaDeletedHeadKey), v.GetInt(metaReconcileVerKey), nil
}

// SpaceDeletedGate holds the settings-tree head and reconcile version on a space:<id> _meta row.
type SpaceDeletedGate struct {
	Head    string
	Version int
}

// LoadSpaceUpgradeMarks reads persisted _meta.uv marks off space:<spaceId>.
func LoadSpaceUpgradeMarks(ctx context.Context, coll anystore.Collection, spaceId string) (map[string]int, error) {
	if coll == nil || spaceId == "" {
		return nil, nil
	}
	doc, err := coll.FindId(ctx, SpaceMetaKey(spaceId))
	if err != nil {
		if errors.Is(err, anystore.ErrDocNotFound) {
			return nil, nil
		}
		return nil, err
	}
	uv := doc.Value().Get(metaUpgradeVersionsKey)
	if uv == nil || uv.Type() != anyenc.TypeObject {
		return nil, nil
	}
	out := make(map[string]int)
	decodeHandlerVersionsInto(uv, out)
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

// RecordSpaceUpgradeMarks merges marks into space:<spaceId>'s _meta.uv map while preserving q, gen, dh, and dv.
func RecordSpaceUpgradeMarks(ctx context.Context, coll anystore.Collection, spaceId string, marks map[string]int) error {
	if coll == nil || spaceId == "" || len(marks) == 0 {
		return nil
	}
	mod := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		applyUpgradeMarks(a, v, marks, false)
		return v, true, nil
	})
	_, err := coll.UpsertId(ctx, SpaceMetaKey(spaceId), mod)
	return err
}

// ReplaceSpaceUpgradeMarks overwrites space:<spaceId>'s _meta.uv map with marks (deleting uv when marks is empty).
func ReplaceSpaceUpgradeMarks(ctx context.Context, coll anystore.Collection, spaceId string, marks map[string]int) error {
	if coll == nil || spaceId == "" {
		return nil
	}
	key := SpaceMetaKey(spaceId)
	if len(marks) == 0 {
		mod := query.ModifyFunc(func(_ *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
			if v.Get(metaUpgradeVersionsKey) == nil {
				return v, false, nil
			}
			v.Del(metaUpgradeVersionsKey)
			return v, true, nil
		})
		_, err := coll.UpdateId(ctx, key, mod)
		if errors.Is(err, anystore.ErrDocNotFound) {
			return nil
		}
		return err
	}
	mod := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		uv := a.NewObject()
		for k, ver := range marks {
			uv.Set(k, a.NewNumberInt(ver))
		}
		v.Set(metaUpgradeVersionsKey, uv)
		return v, true, nil
	})
	_, err := coll.UpsertId(ctx, key, mod)
	return err
}

// PersistSpaceDeletedGate writes the deletion-reconcile gate, preserving q and gen on the space:<id> row.
func PersistSpaceDeletedGate(ctx context.Context, coll anystore.Collection, spaceId string, gate SpaceDeletedGate) error {
	mod := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		v.Set(metaDeletedHeadKey, a.NewString(gate.Head))
		v.Set(metaReconcileVerKey, a.NewNumberInt(gate.Version))
		return v, true, nil
	})
	_, err := coll.UpsertId(ctx, SpaceMetaKey(spaceId), mod)
	return err
}

// DeletionMark describes a purged-object stamp on _meta.
type DeletionMark struct {
	ObjectId string
	SpaceId  string
	ApplySeq uint64
}

// PersistDeletionMark stamps del=true, overwrites as=mark.ApplySeq (must exceed the object's last applySeq), and sets sp=mark.SpaceId inside the purge WriteTx.
func PersistDeletionMark(ctx context.Context, coll anystore.Collection, mark DeletionMark) error {
	mod := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		v.Set(metaDeletedKey, a.NewTrue())
		v.Set(metaApplySeqKey, a.NewNumberInt(int(mark.ApplySeq)))
		v.Set(metaSpaceIdKey, a.NewString(mark.SpaceId))
		return v, true, nil
	})
	_, err := coll.UpsertId(ctx, mark.ObjectId, mod)
	return err
}

// ApplySeqBump specifies an in-tx monotonic _meta.as advance for an object in a space.
type ApplySeqBump struct {
	ObjectId string
	SpaceId  string
	ApplySeq uint64
}

// BumpMetaApplySeq upserts b.ObjectId's _meta row, setting sp when absent and raising as monotonically without altering deletion or cursor fields.
func BumpMetaApplySeq(ctx context.Context, coll anystore.Collection, b ApplySeqBump) error {
	mod := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		changed := false
		if b.ApplySeq > uint64(v.GetInt(metaApplySeqKey)) {
			v.Set(metaApplySeqKey, a.NewNumberInt(int(b.ApplySeq)))
			changed = true
		}
		if b.SpaceId != "" && v.GetString(metaSpaceIdKey) == "" {
			v.Set(metaSpaceIdKey, a.NewString(b.SpaceId))
			changed = true
		}
		return v, changed, nil
	})
	_, err := coll.UpsertId(ctx, b.ObjectId, mod)
	return err
}

// MetaStatus reports whether a space-scoped per-object _meta row exists and carries the deletion mark.
func MetaStatus(ctx context.Context, coll anystore.Collection, objectId, spaceId string) (exists, deleted bool, err error) {
	doc, err := coll.FindId(ctx, objectId)
	if err != nil {
		if errors.Is(err, anystore.ErrDocNotFound) {
			return false, false, nil
		}
		return false, false, err
	}
	v := doc.Value()
	if string(v.GetStringBytes(metaSpaceIdKey)) != spaceId {
		return false, false, nil
	}
	return true, v.GetBool(metaDeletedKey), nil
}

// ReadGeneration reads the persisted per-space rebuild epoch without minting a row when absent.
func ReadGeneration(ctx context.Context, coll anystore.Collection, spaceId string) (string, error) {
	doc, err := coll.FindId(ctx, SpaceMetaKey(spaceId))
	if errors.Is(err, anystore.ErrDocNotFound) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return doc.Value().GetString(metaGenerationKey), nil
}

// LoadOrInitGeneration returns the per-space rebuild epoch on the
// space:<id> row, minting a fresh UUID when the row (or the gen field) is
// absent — an sdk.db wipe drops the row, so the epoch changes and signals a
// renumbered applySeq axis to consumers. Idempotent; call once at store
// load (single-threaded) to mint eagerly, and on every consumer read.
func LoadOrInitGeneration(ctx context.Context, coll anystore.Collection, spaceId string) (string, error) {
	if doc, err := coll.FindId(ctx, SpaceMetaKey(spaceId)); err == nil {
		if g := doc.Value().GetString(metaGenerationKey); g != "" {
			return g, nil
		}
	} else if !errors.Is(err, anystore.ErrDocNotFound) {
		return "", err
	}
	gen := newObjectID()
	mod := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		if v.GetString(metaGenerationKey) != "" { // raced another opener — keep theirs
			return v, false, nil
		}
		v.Set(metaGenerationKey, a.NewString(gen))
		return v, true, nil
	})
	if _, err := coll.UpsertId(ctx, SpaceMetaKey(spaceId), mod); err != nil {
		return "", err
	}
	// Re-read: a lost race means the persisted value is another opener's id.
	if doc, err := coll.FindId(ctx, SpaceMetaKey(spaceId)); err == nil {
		if g := doc.Value().GetString(metaGenerationKey); g != "" {
			return g, nil
		}
	}
	return gen, nil
}

// newObjectID mints a bson-style 12-byte ObjectID — 4-byte big-endian unix
// seconds + 8 random bytes — hex-encoded to a 24-char string. Same shape
// any-store uses for its own document/instance ids (its objectid package is
// internal, so we mint our own with stdlib crypto/rand, no extra dep).
// Time-ordered and unique; used as the per-space generation epoch, which
// only needs inequality across rebuilds.
func newObjectID() string {
	var b [12]byte
	binary.BigEndian.PutUint32(b[0:4], uint32(time.Now().Unix()))
	_, _ = rand.Read(b[4:])
	return hex.EncodeToString(b[:])
}

// SpaceMetaObjectIds returns every object id scoped to spaceId in _meta.
func SpaceMetaObjectIds(ctx context.Context, coll anystore.Collection, spaceId string) ([]string, error) {
	filter := query.Key{Path: []string{metaSpaceIdKey}, Filter: query.NewComp(query.CompOpEq, spaceId)}
	iter, err := coll.Find(filter).Iter(ctx)
	if err != nil {
		return nil, fmt.Errorf("crdt: space-meta iter: %w", err)
	}
	ids := make([]string, 0, 16)
	for iter.Next() {
		doc, derr := iter.Doc()
		if derr != nil {
			_ = iter.Close()
			return nil, fmt.Errorf("crdt: space-meta doc: %w", derr)
		}
		if id := doc.Value().GetString("id"); id != "" {
			ids = append(ids, id)
		}
	}
	iterErr := iter.Err()
	_ = iter.Close()
	if iterErr != nil {
		return nil, fmt.Errorf("crdt: space-meta scan: %w", iterErr)
	}
	return ids, nil
}

// PurgeSpaceMeta removes every _meta row belonging to spaceId, including its space:<id> row.
func PurgeSpaceMeta(ctx context.Context, coll anystore.Collection, spaceId string, objectIds []string) error {
	ids, err := SpaceMetaObjectIds(ctx, coll, spaceId)
	if err != nil {
		return err
	}
	ids = append(ids, objectIds...)
	ids = append(ids, SpaceMetaKey(spaceId))
	cpIter, cpErr := coll.Find(collParentMetaRows(spaceId)).Iter(ctx)
	if cpErr != nil {
		return fmt.Errorf("crdt: purge-meta coll-parents iter: %w", cpErr)
	}
	for cpIter.Next() {
		doc, derr := cpIter.Doc()
		if derr != nil {
			continue
		}
		if id := doc.Value().GetString(IdField); id != "" {
			ids = append(ids, id)
		}
	}
	cpIterErr := cpIter.Err()
	_ = cpIter.Close()
	if cpIterErr != nil {
		return fmt.Errorf("crdt: purge-meta coll-parents scan: %w", cpIterErr)
	}
	var firstErr error
	for _, id := range ids {
		if derr := coll.DeleteId(ctx, id); derr != nil && !errors.Is(derr, anystore.ErrDocNotFound) {
			if firstErr == nil {
				firstErr = derr
			}
		}
	}
	return firstErr
}

// UpgradeBaseline performs the one-time whole-DB CRDT baseline upgrade when _meta._crdt_baseline < CurrentCRDTBaseline.
// It drops purely derived shared tables (*__detached, _history_traces, _history_meta) and marks every live object row with uv["*"]=0
// while keeping materialized rows intact so reindexPrepare captures ScopeLocal leaves before wiping.
func UpgradeBaseline(ctx context.Context, db anystore.DB) (upgraded bool, err error) {
	if db == nil {
		return false, nil
	}
	metaColl, oerr := db.OpenCollection(ctx, MetaCollectionName)
	if errors.Is(oerr, anystore.ErrCollectionNotFound) {
		metaColl, err = db.Collection(ctx, MetaCollectionName)
		if err != nil {
			return false, fmt.Errorf("crdt: create meta for baseline: %w", err)
		}
		if err = EnsureMetaIndexes(ctx, metaColl); err != nil {
			return false, fmt.Errorf("crdt: ensure meta indexes for baseline: %w", err)
		}
		return false, stampBaselineRow(ctx, metaColl)
	}
	if oerr != nil {
		return false, fmt.Errorf("crdt: open meta for baseline: %w", oerr)
	}
	if err = EnsureMetaIndexes(ctx, metaColl); err != nil {
		return false, fmt.Errorf("crdt: ensure meta indexes: %w", err)
	}
	if doc, ferr := metaColl.FindId(ctx, metaBaselineRowId); ferr == nil {
		if doc.Value().GetInt(metaBaselineVersionKey) >= CurrentCRDTBaseline {
			return false, nil
		}
	} else if !errors.Is(ferr, anystore.ErrDocNotFound) {
		return false, fmt.Errorf("crdt: read baseline row: %w", ferr)
	}

	names, err := db.GetCollectionNames(ctx)
	if err != nil {
		return false, fmt.Errorf("crdt: list collections for baseline: %w", err)
	}
	for _, name := range names {
		if strings.HasSuffix(name, "__detached") || name == "_history_traces" || name == "_history_meta" {
			coll, cerr := db.OpenCollection(ctx, name)
			if errors.Is(cerr, anystore.ErrCollectionNotFound) {
				continue
			}
			if cerr != nil {
				return false, fmt.Errorf("crdt: open derived collection %q: %w", name, cerr)
			}
			if derr := coll.Drop(ctx); derr != nil && !errors.Is(derr, anystore.ErrCollectionNotFound) {
				return false, fmt.Errorf("crdt: drop derived collection %q: %w", name, derr)
			}
		}
	}

	tx, err := db.WriteTx(ctx)
	if err != nil {
		return false, fmt.Errorf("crdt: begin baseline tx: %w", err)
	}
	txCtx := tx.Context()
	iter, err := metaColl.Find(nil).Iter(txCtx)
	if err != nil {
		_ = tx.Rollback()
		return false, fmt.Errorf("crdt: iter meta for baseline: %w", err)
	}
	var (
		objectIds []string
		spaceIds  []string
	)
	for iter.Next() {
		doc, derr := iter.Doc()
		if derr != nil {
			_ = iter.Close()
			_ = tx.Rollback()
			return false, derr
		}
		v := doc.Value()
		id := v.GetString(IdField)
		if id == "" || id == metaBaselineRowId || strings.HasPrefix(id, collParentMetaPrefix) || v.GetBool(metaDeletedKey) {
			continue
		}
		if strings.HasPrefix(id, spaceMetaKeyPrefix) {
			if v.Get(metaAddSeqKey) != nil {
				spaceIds = append(spaceIds, id)
			}
			continue
		}
		objectIds = append(objectIds, id)
	}
	if ierr := iter.Err(); ierr != nil {
		_ = iter.Close()
		_ = tx.Rollback()
		return false, ierr
	}
	_ = iter.Close()

	for _, id := range spaceIds {
		mod := query.ModifyFunc(func(_ *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
			if v.Get(metaAddSeqKey) == nil {
				return v, false, nil
			}
			v.Del(metaAddSeqKey)
			return v, true, nil
		})
		if _, uerr := metaColl.UpdateId(txCtx, id, mod); uerr != nil && !errors.Is(uerr, anystore.ErrDocNotFound) {
			_ = tx.Rollback()
			return false, fmt.Errorf("crdt: reset space watermark on %s: %w", id, uerr)
		}
	}

	mark := map[string]int{ProtoUpgradeKey: 0}
	for _, id := range objectIds {
		mod := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
			applyUpgradeMarks(a, v, mark, false)
			return v, true, nil
		})
		if _, uerr := metaColl.UpsertId(txCtx, id, mod); uerr != nil {
			_ = tx.Rollback()
			return false, fmt.Errorf("crdt: mark baseline uv on %s: %w", id, uerr)
		}
	}
	if err = stampBaselineRow(txCtx, metaColl); err != nil {
		_ = tx.Rollback()
		return false, err
	}
	if err = tx.Commit(); err != nil {
		return false, fmt.Errorf("crdt: commit baseline tx: %w", err)
	}
	return len(objectIds) > 0 || len(spaceIds) > 0, nil
}

func stampBaselineRow(ctx context.Context, metaColl anystore.Collection) error {
	mod := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		v.Set(metaBaselineVersionKey, a.NewNumberInt(CurrentCRDTBaseline))
		return v, true, nil
	})
	_, err := metaColl.UpsertId(ctx, metaBaselineRowId, mod)
	return err
}

// CollectionParentAck identifies one collection's acknowledged parent state in _meta.
type CollectionParentAck struct {
	SpaceId      string
	CollectionId string
	ParentId     string
}

func collParentMetaKey(spaceId, collectionId string) string {
	return collParentMetaPrefix + spaceId + ":" + collectionId
}

func collParentMetaRows(spaceId string) query.Filter {
	lo := collParentMetaPrefix + spaceId + ":"
	hi := collParentMetaPrefix + spaceId + ";"
	return query.And{
		query.Key{Path: []string{IdField}, Filter: query.NewComp(query.CompOpGte, lo)},
		query.Key{Path: []string{IdField}, Filter: query.NewComp(query.CompOpLt, hi)},
	}
}

// ReadAckedCollectionParents reads persisted per-collection parent acks and dirty flags for spaceId from _meta.
func ReadAckedCollectionParents(ctx context.Context, coll anystore.Collection, spaceId string) (acked map[string]string, dirty map[string]bool, err error) {
	if coll == nil || spaceId == "" {
		return nil, nil, nil
	}
	prefix := collParentMetaPrefix + spaceId + ":"
	iter, err := coll.Find(collParentMetaRows(spaceId)).Iter(ctx)
	if err != nil {
		return nil, nil, err
	}
	defer iter.Close()
	for iter.Next() {
		doc, derr := iter.Doc()
		if derr != nil {
			return nil, nil, derr
		}
		v := doc.Value()
		if v == nil {
			continue
		}
		id := v.GetString(IdField)
		if !strings.HasPrefix(id, prefix) {
			continue
		}
		cid := id[len(prefix):]
		if cid == "" {
			continue
		}
		if p := v.GetString(collParentField); p != "" {
			if acked == nil {
				acked = make(map[string]string)
			}
			acked[cid] = p
		}
		if v.GetBool(collParentDirtyField) {
			if dirty == nil {
				dirty = make(map[string]bool)
			}
			dirty[cid] = true
		}
	}
	if err = iter.Err(); err != nil {
		return nil, nil, err
	}
	return acked, dirty, nil
}

// MarkCollectionParentDirty marks ack.CollectionId as mid-pass on its cp:<spaceId>:<collectionId> _meta row.
func MarkCollectionParentDirty(ctx context.Context, coll anystore.Collection, ack CollectionParentAck) error {
	if coll == nil || ack.SpaceId == "" || ack.CollectionId == "" {
		return nil
	}
	mod := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		if v.GetBool(collParentDirtyField) {
			return v, false, nil
		}
		v.Set(collParentDirtyField, a.NewTrue())
		return v, true, nil
	})
	_, err := coll.UpsertId(ctx, collParentMetaKey(ack.SpaceId, ack.CollectionId), mod)
	return err
}

// AckCollectionParent records ack.ParentId (or deletes the row when empty) and clears its dirty flag in O(1).
func AckCollectionParent(ctx context.Context, coll anystore.Collection, ack CollectionParentAck) (changed bool, err error) {
	if coll == nil || ack.SpaceId == "" || ack.CollectionId == "" {
		return false, nil
	}
	key := collParentMetaKey(ack.SpaceId, ack.CollectionId)
	if ack.ParentId == "" {
		err = coll.DeleteId(ctx, key)
		if errors.Is(err, anystore.ErrDocNotFound) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		return true, nil
	}
	mod := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		modified := false
		if v.GetString(collParentField) != ack.ParentId {
			v.Set(collParentField, a.NewString(ack.ParentId))
			modified = true
		}
		if v.GetBool(collParentDirtyField) {
			v.Del(collParentDirtyField)
			modified = true
		}
		if modified {
			changed = true
		}
		return v, modified, nil
	})
	_, err = coll.UpsertId(ctx, key, mod)
	return changed, err
}
