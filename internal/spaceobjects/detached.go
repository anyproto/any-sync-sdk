package spaceobjects

import (
	"context"
	"errors"
	"fmt"
	"slices"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"

	"github.com/anyproto/any-sync-sdk/internal/types"
)

// DetachedCollection is the on-disk collection that holds parked
// changes — those whose DataVersion references a (typeId, shortId)
// the apply path didn't know yet. Schema:
//
//	{
//	  id:        "<changeId>",
//	  spaceId:   string,
//	  objectId:  string,
//	  addSeq:    number,
//	  changeId:  string,
//	  timestamp: number,
//	  payload:   binary,           // wire-format bytes from the codec
//	  pending:   ["typeId:shortId", ...]   // unsatisfied pairs
//	}
//
// Indexed implicitly by id (the changeId). Drains scan all rows;
// for MVP scale this is fine — a full multi-peer cold-restore at
// scale needs an index on `pending` later.
const DetachedCollection = "_detached"

// DetachedRow is the stable view of one parked change. Fields map
// 1:1 to the on-disk shape.
//
// OrderId carries any-sync's per-tree lexid for the change; the
// drain path stamps it back onto crdt.Change.VersionId before apply
// so LWW gating uses any-sync's ordering, not a fresh local one.
type DetachedRow struct {
	ChangeId  string
	SpaceId   string
	ObjectId  string
	AddSeq    uint64
	OrderId   string
	Timestamp int64
	Payload   []byte
	Pending   []types.DataVersionPair
	// Dataset is the parked change's target dataset. Lets Drain skip
	// rows whose dataset is still unregistered without paying the
	// payload decode. Empty on rows parked by older SDKs (skipped
	// check).
	Dataset string
}

// Detached returns the per-space `_detached` collection, opening it
// on first call. Concurrency-safe.
func (s *Store) Detached(ctx context.Context) (anystore.Collection, error) {
	s.mu.Lock()
	if s.detached != nil {
		coll := s.detached
		s.mu.Unlock()
		return coll, nil
	}
	s.mu.Unlock()
	if s.closed.Load() {
		return nil, ErrStoreClosed
	}
	collName := s.spaceId + "_" + DetachedCollection
	coll, err := s.db.Collection(ctx, collName)
	if err != nil {
		return nil, fmt.Errorf("spaceobjects: open %s: %w", collName, err)
	}
	s.mu.Lock()
	if s.detached == nil {
		s.detached = coll
	} else {
		coll = s.detached
	}
	s.mu.Unlock()
	return coll, nil
}

// Park inserts (or replaces) a parked change. The pending list is
// the (typeId, shortId) pairs the change still needs before it can
// land. Returns nil even on idempotent re-park (already parked).
func (s *Store) Park(ctx context.Context, row DetachedRow) error {
	coll, err := s.Detached(ctx)
	if err != nil {
		return err
	}
	s.parkedAhead.add(row)
	return parkInColl(ctx, coll, row)
}

// parkInBatchTx writes row into _detached inside an active batch savepoint without caching an uncommitted handle on Store.
func (s *Store) parkInBatchTx(txCtx context.Context, row DetachedRow) error {
	s.mu.Lock()
	coll := s.detached
	s.mu.Unlock()
	if coll != nil {
		return parkInColl(txCtx, coll, row)
	}
	collName := s.spaceId + "_" + DetachedCollection
	opened, err := s.db.Collection(txCtx, collName)
	if err != nil {
		return fmt.Errorf("spaceobjects: open %s: %w", collName, err)
	}
	return parkInColl(txCtx, opened, row)
}

func parkInColl(ctx context.Context, coll anystore.Collection, row DetachedRow) error {
	a := &anyenc.Arena{}
	doc := a.NewObject()
	doc.Set("id", a.NewString(row.ChangeId))
	doc.Set("spaceId", a.NewString(row.SpaceId))
	doc.Set("objectId", a.NewString(row.ObjectId))
	doc.Set("addSeq", a.NewNumberInt(int(row.AddSeq)))
	doc.Set("orderId", a.NewString(row.OrderId))
	doc.Set("timestamp", a.NewNumberInt(int(row.Timestamp)))
	doc.Set("payload", a.NewBinary(row.Payload))
	pendingArr := a.NewArray()
	for i, p := range row.Pending {
		pendingArr.SetArrayItem(i, a.NewString(p.TypeId+":"+p.ShortId))
	}
	doc.Set("pending", pendingArr)
	if row.Dataset != "" {
		doc.Set("dataset", a.NewString(row.Dataset))
	}
	return coll.UpsertOne(ctx, doc)
}

// Unpark removes the parked change of objectId with the given id.
func (s *Store) Unpark(ctx context.Context, objectId, changeId string) error {
	coll, err := s.Detached(ctx)
	if err != nil {
		return err
	}
	defer s.parkedAhead.removed(objectId)
	return unparkInColl(ctx, coll, changeId)
}

func unparkInColl(ctx context.Context, coll anystore.Collection, changeId string) error {
	if err := coll.DeleteId(ctx, changeId); err != nil && !errors.Is(err, anystore.ErrDocNotFound) {
		return err
	}
	return nil
}

// claimDetachedInColl removes a parked change of objectId; false when it is gone already.
func (s *Store) claimDetachedInColl(ctx context.Context, coll anystore.Collection, objectId, changeId string) (bool, error) {
	if err := coll.DeleteId(ctx, changeId); err != nil {
		if errors.Is(err, anystore.ErrDocNotFound) {
			return false, nil
		}
		return false, err
	}
	s.parkedAhead.removed(objectId)
	return true, nil
}

// detachedIfExists is Detached without the create: nil when the space
// never parked a change. The purge paths use it so a purge creates no
// collection (an offload may be dropping it at the same time).
func (s *Store) detachedIfExists(ctx context.Context) (anystore.Collection, error) {
	coll, _, err := s.detachedIfExistsWithCache(ctx, true)
	return coll, err
}

func (s *Store) unparkIfExistsInTx(txCtx context.Context, objectId, changeId string, cache bool) error {
	if changeId == "" {
		return nil
	}
	detColl, _, err := s.detachedIfExistsWithCache(txCtx, cache)
	if err != nil || detColl == nil {
		return err
	}
	_, err = s.claimDetachedInColl(txCtx, detColl, objectId, changeId)
	return err
}

func (s *Store) detachedIfExistsWithCache(ctx context.Context, cache bool) (coll anystore.Collection, cached bool, err error) {
	s.mu.Lock()
	coll = s.detached
	s.mu.Unlock()
	if coll != nil {
		return coll, true, nil
	}
	coll, err = s.db.OpenCollection(ctx, s.spaceId+"_"+DetachedCollection)
	if err != nil {
		if errors.Is(err, anystore.ErrCollectionNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if !cache {
		return coll, false, nil
	}
	s.mu.Lock()
	if s.detached == nil {
		s.detached = coll
	} else {
		coll = s.detached
	}
	s.mu.Unlock()
	return coll, true, nil
}

// UnparkObject removes every parked change of objectId. A purge calls
// it: a deleted object's parked changes can never apply, and a row left
// behind would make every drain pass reload a dead object. One scan of
// the (normally tiny) collection; a batch purge narrows it with
// ParkedObjects first.
func (s *Store) UnparkObject(ctx context.Context, objectId string) error {
	coll, err := s.detachedIfExists(ctx)
	if err != nil || coll == nil {
		return err
	}
	return s.unparkObjectInColl(ctx, coll, objectId)
}

func (s *Store) unparkObjectInColl(ctx context.Context, coll anystore.Collection, objectId string) error {
	defer s.parkedAhead.removed(objectId)
	filter := query.Key{Path: []string{"objectId"}, Filter: query.NewComp(query.CompOpEq, objectId)}
	_, err := coll.Find(filter).Delete(ctx)
	return err
}

// unparkForBaseline removes every parked change of objectId and returns
// the ids of those read tracking can cover: a change of a tracked dataset,
// of a dataset no registration knows yet, or of a row that names no
// dataset.
func (s *Store) unparkForBaseline(ctx context.Context, coll anystore.Collection, objectId string) (tracked []string, err error) {
	defer s.parkedAhead.removed(objectId)
	filter := query.Key{Path: []string{"objectId"}, Filter: query.NewComp(query.CompOpEq, objectId)}
	iter, err := coll.Find(filter).Iter(ctx)
	if err != nil {
		return nil, err
	}
	var ids []string
	for iter.Next() {
		doc, derr := iter.Doc()
		if derr != nil {
			_ = iter.Close()
			return nil, derr
		}
		id := doc.Value().GetString("id")
		ids = append(ids, id)
		ds := doc.Value().GetString("dataset")
		if s.readTrackingFor(ds) != nil || !s.DatasetRegistered(ds) {
			tracked = append(tracked, id)
		}
	}
	err = iter.Err()
	if cerr := iter.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return nil, err
	}
	for _, id := range ids {
		if err = unparkInColl(ctx, coll, id); err != nil {
			return nil, err
		}
	}
	return tracked, nil
}

func (s *Store) hasDetachedForObject(ctx context.Context, objectId string) (bool, error) {
	coll, err := s.detachedIfExists(ctx)
	if err != nil || coll == nil {
		return false, err
	}
	filter := query.Key{Path: []string{"objectId"}, Filter: query.NewComp(query.CompOpEq, objectId)}
	iter, err := coll.Find(filter).Limit(1).Iter(ctx)
	if err != nil {
		return false, err
	}
	defer iter.Close()
	has := iter.Next()
	return has, iter.Err()
}

// ParkedObjects returns the ids of the objects with a parked change —
// one scan, for a batch purge to unpark only where there is something
// to unpark. Empty when nothing is parked.
func (s *Store) ParkedObjects(ctx context.Context) (map[string]struct{}, error) {
	coll, err := s.detachedIfExists(ctx)
	if err != nil || coll == nil {
		return nil, err
	}
	iter, err := coll.Find(nil).Iter(ctx)
	if err != nil {
		return nil, err
	}
	defer iter.Close()
	ids := map[string]struct{}{}
	for iter.Next() {
		doc, err := iter.Doc()
		if err != nil {
			return nil, err
		}
		if id := doc.Value().GetString("objectId"); id != "" {
			ids[id] = struct{}{}
		}
	}
	return ids, iter.Err()
}

// IterDetached calls fn for every parked change. The visitor reads
// each row out before advancing — safe against the iter-buffer-
// reuse issue, since we copy fields out of the value as we go.
//
// Iteration is best-effort (errors decoding individual rows are
// skipped with the rest still visited). Stops early on fn returning
// false.
func (s *Store) IterDetached(ctx context.Context, fn func(row DetachedRow) bool) error {
	return s.iterDetachedValues(ctx, func(v *anyenc.Value) bool {
		row := decodeDetachedRow(v)
		if row.ChangeId == "" {
			return true
		}
		return fn(row)
	})
}

func (s *Store) iterDetachedValues(ctx context.Context, fn func(v *anyenc.Value) bool) error {
	coll, err := s.Detached(ctx)
	if err != nil {
		return err
	}
	iter, err := coll.Find(nil).Iter(ctx)
	if err != nil {
		return fmt.Errorf("spaceobjects: detached iter: %w", err)
	}
	defer iter.Close()
	for iter.Next() {
		doc, err := iter.Doc()
		if err != nil {
			continue
		}
		if !fn(doc.Value()) {
			return nil
		}
	}
	return iter.Err()
}

// decodeDetachedRow extracts a DetachedRow from the on-disk anyenc
// value. Returns the zero value if the row is malformed.
func decodeDetachedRow(v *anyenc.Value) DetachedRow {
	row := decodeDetachedHeader(v)
	if row.ChangeId == "" {
		return DetachedRow{}
	}
	row.Payload = slices.Clone(v.GetBytes("payload"))
	return row
}

func decodeDetachedHeader(v *anyenc.Value) DetachedRow {
	if v == nil {
		return DetachedRow{}
	}
	id := v.GetString("id")
	if id == "" {
		return DetachedRow{}
	}
	row := DetachedRow{
		ChangeId:  id,
		SpaceId:   v.GetString("spaceId"),
		ObjectId:  v.GetString("objectId"),
		AddSeq:    uint64(v.GetInt("addSeq")),
		OrderId:   v.GetString("orderId"),
		Timestamp: int64(v.GetInt("timestamp")),
		Dataset:   v.GetString("dataset"),
	}
	if pending := v.GetArray("pending"); len(pending) > 0 {
		row.Pending = make([]types.DataVersionPair, 0, len(pending))
		for _, p := range pending {
			s := string(p.GetStringBytes())
			parsed, err := types.ParseDataVersion(s)
			if err != nil || len(parsed) != 1 {
				continue
			}
			row.Pending = append(row.Pending, parsed[0])
		}
	}
	return row
}
