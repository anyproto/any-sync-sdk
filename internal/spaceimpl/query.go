package spaceimpl

import (
	"context"
	"errors"
	"fmt"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"
	"github.com/anyproto/any-sync/commonspace/object/tree/treestorage"

	"github.com/anyproto/any-sync-sdk/internal/anyencx"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/spaceobjects"
	"github.com/anyproto/any-sync-sdk/internal/subscribe"
	"github.com/anyproto/any-sync-sdk/space"
)

// queryImpl implements space.Query backed by an any-store collection.
//
// Every terminal reads AND-of(<caller-filter>, _deletedAt missing), so
// callers writing free-form filters never see deleted rows by accident
// and a limit/offset window is cut over live rows; only the find path
// asked for tombstones (ProjectionOpts.IncludeDeleted) drops the
// clause. Variants/meta projection is a no-op in MVP — the raw record
// comes back as-is.
//
// The chained setters mutate the underlying receiver and return it;
// the public contract is immutable-looking, but a concrete *queryImpl
// is single-shot — re-using the builder across queries would conflate
// state. Callers go through Space.Query() each time.
type queryImpl struct {
	store    *spaceobjects.Store
	objectId string
	dataset  string
	// rows bounds a per-object read to the object's key range. Set when
	// the collection is resolved, from the controller that supplies it:
	// the catalog may no longer call the dataset shared while a resident
	// controller still reads the per-space collection.
	rows query.Filter

	// filter / sort hold the parsed query.Filter / query.Sort. Parse
	// errors are stashed in parseErr and surfaced on the first
	// terminal call (Iter / All / One / Count) so the caller sees
	// them in the same path as any other read error.
	filter   query.Filter
	sort     query.Sort
	parseErr error

	limit  uint
	offset uint
	opts   space.ProjectionOpts
	// allObjects reads a shared dataset across every object that holds
	// it (Space.QueryDataset); objectId is unused.
	allObjects bool
}

func newQuery(store *spaceobjects.Store, objectId, dataset string) *queryImpl {
	return &queryImpl{store: store, objectId: objectId, dataset: dataset}
}

// scoped is the filter a read runs: the caller's, narrowed to the
// object's rows when the collection holds every object's (q.rows).
func (q *queryImpl) scoped() query.Filter {
	return scopedFilter(q.rows, q.filter)
}

// scopedFilter is filter narrowed to rows; either may be nil.
func scopedFilter(rows, filter query.Filter) query.Filter {
	switch {
	case rows == nil:
		return filter
	case filter == nil:
		return rows
	}
	return query.And{rows, filter}
}

// objectRows narrows a collection to one object's rows: the owner's
// range of a keyed dataset, the object's own row of a shared dataset,
// nothing for a collection of the object's own.
func objectRows(ctrl *crdt.Controller, objectId, dataset string) query.Filter {
	switch {
	case ctrl.IsKeyed(dataset):
		return crdt.KeyedRows(objectId)
	case ctrl.IsShared(dataset):
		return rowIs(objectId)
	}
	return nil
}

// rowIs matches the row stored under id.
func rowIs(id string) query.Filter {
	return query.Key{Path: []string{crdt.IdField}, Filter: query.NewComp(query.CompOpEq, id)}
}

// refillTarget is what one refill reads: the collection, the window's
// filter, the filter of every row stored in the window's scope (for a
// lookup by id), and final, false for a row whose object is rebuilding.
type refillTarget struct {
	coll       anystore.Collection
	filter     query.Filter
	stored     query.Filter
	final      func(id string) bool
	rebuilding func() bool
	reopen     func(ctx context.Context) (anystore.Collection, error)
}

// refillSource resolves a refill's target within txCtx from the apply's Event.Source.
type refillSource func(txCtx context.Context, source any) (refillTarget, error)

// errRefillRebuilding defers a refill or lookup of rows an object is
// rebuilding.
var errRefillRebuilding = fmt.Errorf("%w: the object is rebuilding its rows", subscribe.ErrRefillDeferred)

// sharedSource reads the shared collection; a lookup of a rebuilding
// object's row is deferred.
func sharedSource(store *spaceobjects.Store, coll anystore.Collection, filter query.Filter) refillSource {
	return func(context.Context, any) (refillTarget, error) {
		return refillTarget{
			coll:   coll,
			filter: filter,
			stored: tombstoneSkip,
			final:  func(id string) bool { return !store.Rebuilding(id) },
		}, nil
	}
}

// objectWindow is a live query over one object's dataset. ctrl is the
// controller its first read went through; nil when there was no object.
type objectWindow struct {
	ctrl     *crdt.Controller
	filter   query.Filter
	objectId string
	dataset  string
}

// controller returns what a refill reads the window through: the object the
// apply ran on (source), the loaded instance, else the window's own
// controller, which opens the collection by name once its handles closed.
// nil when none carries the dataset.
func (w objectWindow) controller(store *spaceobjects.Store, source any) *crdt.Controller {
	if obj, _ := source.(*object.Object); obj != nil && obj.Controller() != nil && obj.Controller().ObjectId() == w.objectId {
		return w.carrying(obj.Controller())
	}
	if obj := store.PeekLoaded(w.objectId); obj != nil {
		return w.carrying(obj.Controller())
	}
	if store.RowsBroken(w.objectId) {
		return nil
	}
	return w.carrying(w.ctrl)
}

func (w objectWindow) carrying(ctrl *crdt.Controller) *crdt.Controller {
	if ctrl == nil || !ctrl.HasDataset(w.dataset) {
		return nil
	}
	return ctrl
}

// objectSource reads a per-object window without loading the object or
// waiting for it. No controller to read through: the refill fails. A
// rebuilding object: the refill is deferred.
func objectSource(store *spaceobjects.Store, w objectWindow) refillSource {
	objectId, dataset := w.objectId, w.dataset
	return func(txCtx context.Context, source any) (refillTarget, error) {
		if store.Rebuilding(objectId) {
			return refillTarget{}, errRefillRebuilding
		}
		ctrl := w.controller(store, source)
		if ctrl == nil {
			return refillTarget{}, errRefillNoObject
		}
		coll, err := ctrl.PeekCollection(txCtx, dataset)
		if err != nil {
			if store.Rebuilding(objectId) {
				return refillTarget{}, errRefillRebuilding
			}
			return refillTarget{}, err
		}
		rows := objectRows(ctrl, objectId, dataset)
		return refillTarget{
			coll:       coll,
			filter:     withoutTombstones(scopedFilter(rows, w.filter)),
			stored:     withoutTombstones(rows),
			rebuilding: func() bool { return store.Rebuilding(objectId) },
			reopen: func(ctx context.Context) (anystore.Collection, error) {
				return ctrl.ReopenCollection(ctx, dataset)
			},
		}, nil
	}
}

type refillSpec struct {
	ctx    context.Context
	store  *spaceobjects.Store
	source refillSource
	sort   query.Sort
	limit  uint
	offset uint
}

// newRefill returns a window's refill: one read transaction per call over spec.
func newRefill(spec refillSpec) subscribe.RefillFn {
	return func(src any) (subscribe.RefillRead, error) {
		tx, err := spec.store.ReadTx(spec.ctx)
		if err != nil {
			return subscribe.RefillRead{}, err
		}
		txCtx := tx.Context()
		t, err := spec.source(txCtx, src)
		if err != nil {
			_ = tx.Commit()
			return subscribe.RefillRead{}, err
		}
		epoch, seq, werr := spec.store.CommittedWatermark(txCtx)
		if werr != nil {
			_ = tx.Commit()
			return subscribe.RefillRead{}, werr
		}
		if t.coll == nil {
			_ = tx.Commit()
			if t.rebuilding != nil && t.rebuilding() {
				return subscribe.RefillRead{}, errRefillRebuilding
			}
			return subscribe.RefillRead{
				Rows:       func(func(id string, doc *anyenc.Value)) error { return nil },
				Lookup:     func(string) (*anyenc.Value, error) { return nil, nil },
				Close:      func() {},
				ApplySeq:   seq,
				StoreEpoch: epoch,
			}, nil
		}
		return subscribe.RefillRead{
			Rows: func(yield func(id string, doc *anyenc.Value)) error {
				if t.rebuilding != nil && t.rebuilding() {
					return errRefillRebuilding
				}
				var rowsYielded int
				run := func(c anystore.Collection) error {
					return readWindow(txCtx, c, t.filter, spec.sort, spec.limit, spec.offset, func(id string, v *anyenc.Value) {
						rowsYielded++
						yield(id, v)
					})
				}
				err := run(t.coll)
				if err != nil && t.rebuilding != nil && t.rebuilding() {
					return errRefillRebuilding
				}
				if errors.Is(err, anystore.ErrCollectionClosed) && rowsYielded == 0 && t.reopen != nil {
					reopened, oerr := t.reopen(txCtx)
					if oerr != nil {
						if t.rebuilding != nil && t.rebuilding() {
							return errRefillRebuilding
						}
						return oerr
					}
					if reopened == nil {
						if t.rebuilding != nil && t.rebuilding() {
							return errRefillRebuilding
						}
						return nil
					}
					t.coll = reopened
					err = run(reopened)
					if err != nil && t.rebuilding != nil && t.rebuilding() {
						return errRefillRebuilding
					}
				}
				if isCollectionNotFound(err) {
					return nil
				}
				return err
			},
			Lookup: func(id string) (*anyenc.Value, error) {
				if t.final != nil && !t.final(id) {
					return nil, errRefillRebuilding
				}
				if t.rebuilding != nil && t.rebuilding() {
					return nil, errRefillRebuilding
				}
				v, err := lookupStored(txCtx, t.coll, t.stored, id)
				if err != nil && t.rebuilding != nil && t.rebuilding() {
					return nil, errRefillRebuilding
				}
				if errors.Is(err, anystore.ErrCollectionClosed) && t.reopen != nil {
					reopened, oerr := t.reopen(txCtx)
					if oerr != nil {
						if t.rebuilding != nil && t.rebuilding() {
							return nil, errRefillRebuilding
						}
						return nil, oerr
					}
					if reopened == nil {
						if t.rebuilding != nil && t.rebuilding() {
							return nil, errRefillRebuilding
						}
						return nil, nil
					}
					t.coll = reopened
					v, err = lookupStored(txCtx, reopened, t.stored, id)
					if err != nil && t.rebuilding != nil && t.rebuilding() {
						return nil, errRefillRebuilding
					}
				}
				if isCollectionNotFound(err) {
					return nil, nil
				}
				return v, err
			},
			Close:      func() { _ = tx.Commit() },
			ApplySeq:   seq,
			StoreEpoch: epoch,
		}, nil
	}
}

// ObjectRefill is the refill of an unbounded, unfiltered subscription
// to one object's dataset, for watchers that read engine events alone.
func ObjectRefill(store *spaceobjects.Store, objectId, dataset string) subscribe.RefillFn {
	ctx := context.Background()
	store.WarmWatermark(ctx)
	return newRefill(refillSpec{
		ctx:    ctx,
		store:  store,
		source: objectSource(store, objectWindow{objectId: objectId, dataset: dataset}),
	})
}

// lookupStored reads one row by id: nil when absent or outside stored.
func lookupStored(ctx context.Context, coll anystore.Collection, stored query.Filter, id string) (*anyenc.Value, error) {
	it, err := coll.Find(query.And{rowIs(id), stored}).Limit(1).Iter(ctx)
	if err != nil {
		return nil, err
	}
	defer it.Close()
	var v *anyenc.Value
	if it.Next() {
		doc, err := it.Doc()
		if err != nil {
			return nil, err
		}
		v = anyencx.Clone(doc.Value())
	}
	return v, it.Err()
}

// errRefillNoObject: no object instance to read the rows through.
var errRefillNoObject = errors.New("query: refill: no loaded object to read through")

// newDatasetQuery builds a queryImpl over the per-space collection of a
// shared dataset — every object's records, no object named.
func newDatasetQuery(store *spaceobjects.Store, dataset string) *queryImpl {
	return &queryImpl{store: store, dataset: dataset, allObjects: true}
}

// resolveDatasetCollection resolves the per-space collection of a
// shared dataset. No object is loaded: the read sees the space's
// materialized state, as a QueryObjects read does.
func resolveDatasetCollection(ctx context.Context, store *spaceobjects.Store, dataset string) (anystore.Collection, error) {
	coll, ok, err := store.KeyedCollection(ctx, dataset)
	if err != nil {
		return nil, fmt.Errorf("query: %w", err)
	}
	if !ok {
		return nil, fmt.Errorf("query: %w: %q", space.ErrDatasetNotShared, dataset)
	}
	return coll, nil
}

// sharedObjectsDataset is the sentinel dataset name that makes the
// query/aggregation builders resolve to the per-space `objects`
// collection instead of a per-object dataset.
const sharedObjectsDataset = "<shared:objects>"

// newSharedQuery builds a queryImpl that resolves to the per-space
// `objects` collection on Iter — independent of any objectId.
func newSharedQuery(store *spaceobjects.Store) *queryImpl {
	return &queryImpl{store: store, dataset: sharedObjectsDataset}
}

// Filter parses the caller-supplied condition eagerly via
// parseCondition (an already-built query.Filter, a JSON string, or a
// map literal converted like a record value). Multiple Filter calls
// AND together. Parse errors are stashed and surfaced on the first
// terminal call.
func (q *queryImpl) Filter(filter any) space.Query {
	if q.parseErr != nil {
		return q
	}
	parsed, err := parseCondition(filter)
	if err != nil {
		q.parseErr = fmt.Errorf("query: filter: %w", err)
		return q
	}
	if q.filter == nil {
		q.filter = parsed
	} else {
		q.filter = query.And{q.filter, parsed}
	}
	return q
}

// Sort parses the caller-supplied sort keys eagerly via
// query.ParseSort. Each call appends; multiple sorts compose in
// declaration order. Parse errors are stashed and surfaced on the
// first terminal call.
func (q *queryImpl) Sort(sorts ...any) space.Query {
	if q.parseErr != nil || len(sorts) == 0 {
		return q
	}
	parsed, err := query.ParseSort(sorts...)
	if err != nil {
		q.parseErr = fmt.Errorf("query: sort: %w", err)
		return q
	}
	if q.sort == nil {
		q.sort = parsed
	} else {
		q.sort = query.Sorts{q.sort, parsed}
	}
	return q
}

func (q *queryImpl) Limit(n int) space.Query {
	if n > 0 {
		q.limit = uint(n)
	}
	return q
}

func (q *queryImpl) Offset(n int) space.Query {
	if n > 0 {
		q.offset = uint(n)
	}
	return q
}

// Projection records the requested options. Variant collapse and
// meta-stripping are still no-ops (tracked tasks; every record returns
// raw for those). IncludeDeleted is honored by the find path: Iter /
// All / One / Count run without the tombstone-skip clause.
func (q *queryImpl) Projection(opts space.ProjectionOpts) space.Query {
	q.opts = opts
	return q
}

// All materializes every match into a slice. Each row is cloned out
// of the iterator's reusable buffer onto a fresh parser arena, so
// caller-held pointers stay valid past the iteration.
func (q *queryImpl) All(ctx context.Context) ([]*anyenc.Value, error) {
	it, err := q.Iter(ctx)
	if err != nil {
		return nil, err
	}
	defer it.Close()
	var out []*anyenc.Value
	for it.Next() {
		doc, err := it.Doc()
		if err != nil {
			return nil, err
		}
		out = append(out, anyencx.Clone(doc))
	}
	return out, it.Err()
}

// One returns the first match or space.ErrNotFound. Stops the iterator
// after the first row. Cloned for caller-retain safety.
func (q *queryImpl) One(ctx context.Context) (*anyenc.Value, error) {
	q.limit = 1
	it, err := q.Iter(ctx)
	if err != nil {
		return nil, err
	}
	defer it.Close()
	if !it.Next() {
		if e := it.Err(); e != nil {
			return nil, e
		}
		return nil, space.ErrNotFound
	}
	doc, err := it.Doc()
	if err != nil {
		return nil, err
	}
	return anyencx.Clone(doc), nil
}

// Snapshot returns a point-in-time view plus, when opts.IncludeTotal is
// set, the count of matching records ignoring limit/offset and HasNext.
// The page and the count read from a single transaction. The
// tombstone-skip clause is pushed into the page filter so the page and
// the count match.
func (q *queryImpl) Snapshot(ctx context.Context, opts space.QueryOpts) (*space.QueryResult, error) {
	if q.parseErr != nil {
		return nil, q.parseErr
	}
	q.store.WarmWatermark(ctx)
	coll, ctrl, err := q.resolveTarget(ctx)
	if err != nil {
		return nil, err
	}

	tx, err := q.store.ReadTx(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Commit() }()

	if coll == nil && ctrl != nil {
		coll, err = ctrl.PeekCollection(tx.Context(), q.dataset)
		if err != nil {
			return nil, err
		}
	}
	epoch, seq, err := q.store.CommittedWatermark(tx.Context())
	if err != nil {
		return nil, err
	}
	if coll == nil {
		total := -1
		if opts.IncludeTotal {
			total = 0
		}
		return &space.QueryResult{Initial: nil, Total: total, ApplySeq: seq, StoreEpoch: epoch}, nil
	}

	combined := withoutTombstones(q.scoped())
	initial, err := q.page(tx.Context(), coll, combined)
	if errors.Is(err, anystore.ErrCollectionClosed) && ctrl != nil {
		coll, err = ctrl.ReopenCollection(tx.Context(), q.dataset)
		if err != nil {
			return nil, err
		}
		if coll == nil {
			total := -1
			if opts.IncludeTotal {
				total = 0
			}
			return &space.QueryResult{Initial: nil, Total: total, ApplySeq: seq, StoreEpoch: epoch}, nil
		}
		initial, err = q.page(tx.Context(), coll, combined)
	}
	if isCollectionNotFound(err) {
		total := -1
		if opts.IncludeTotal {
			total = 0
		}
		return &space.QueryResult{Initial: nil, Total: total, ApplySeq: seq, StoreEpoch: epoch}, nil
	}
	if err != nil {
		return nil, err
	}

	total := -1
	hasNext := false
	if opts.IncludeTotal {
		total, err = q.totalWithin(tx.Context(), coll, combined, int(q.limit), len(initial))
		if errors.Is(err, anystore.ErrCollectionClosed) && ctrl != nil {
			coll, err = ctrl.ReopenCollection(tx.Context(), q.dataset)
			if err != nil {
				return nil, err
			}
			if coll == nil {
				total = 0
			} else {
				total, err = q.totalWithin(tx.Context(), coll, combined, int(q.limit), len(initial))
			}
		}
		if err != nil {
			return nil, err
		}
		hasNext = int(q.offset)+len(initial) < total
	}

	return &space.QueryResult{
		Initial:    initial,
		Total:      total,
		HasNext:    hasNext,
		ApplySeq:   seq,
		StoreEpoch: epoch,
	}, nil
}

// page materializes the limit/offset window of `combined` within the
// supplied (transaction-bound) context. Rows are cloned off the
// iterator's reused buffer so they survive past iteration.
func (q *queryImpl) page(ctx context.Context, coll anystore.Collection, combined query.Filter) ([]*anyenc.Value, error) {
	aq := coll.Find(combined)
	if q.sort != nil {
		aq = aq.Sort(q.sort)
	}
	if q.limit > 0 {
		aq = aq.Limit(q.limit)
	}
	if q.offset > 0 {
		aq = aq.Offset(q.offset)
	}
	it, err := aq.Iter(ctx)
	if err != nil {
		return nil, err
	}
	defer it.Close()
	var out []*anyenc.Value
	for it.Next() {
		doc, err := it.Doc()
		if err != nil {
			return nil, err
		}
		out = append(out, anyencx.Clone(doc.Value()))
	}
	return out, it.Err()
}

// totalWithin returns the count of `combined` matches ignoring
// limit/offset, reading within the supplied context. asked is the row
// cap the page read used (0 for none) and got the rows it returned.
// When the page already reached the end of the result set the total
// is offset+got and no count query runs: that holds for an uncapped
// read or one shorter than its cap, with the got>0 || offset==0 guard
// ruling out an offset past the end of the result set.
func (q *queryImpl) totalWithin(ctx context.Context, coll anystore.Collection, combined query.Filter, asked, got int) (int, error) {
	if (asked == 0 || got < asked) && (got > 0 || q.offset == 0) {
		return int(q.offset) + got, nil
	}
	return coll.Find(combined).Count(ctx)
}

// Subscribe is the live-query terminal. Builds a windowed sub via the
// per-space engine; the snapshot read runs under engine.mu so apply
// events are fenced between the snapshot and the sub's registration.
// The snapshot's read transaction outlives the fence: IncludeTotal
// counts in it once the lock is released, so Total describes exactly
// the rows the snapshot read while applies run on.
//
// The controller is resolved BEFORE the engine lock. ReadController can
// load the object, and a load replays stored changes through
// Engine.OnApply, which takes the same lock: a load started (or joined)
// from inside the snapshot callback deadlocks the engine, and with it
// every apply in the space. Under the fence only the collection lookup, the snapshot
// read and the registration run — and the lookup peeks
// (Controller.PeekCollection): the first open of a dataset collection
// ensures its indexes in a write transaction, and that transaction
// waiting on any-store's writer under the fence would stall every
// apply in the space for as long as the writer is busy. The warm-up
// before the lock takes the open outside the fence; the peek covers a
// collection that appears in between.
//
// Initial in the returned QueryResult is the user-visible window
// (limit rows excluding the sentinel; or all rows when limit == 0),
// the caller's to drop once rendered: the subscription keeps no
// reference to it. Subsequent live updates flow through
// QueryResult.Sub.
func (q *queryImpl) Subscribe(ctx context.Context, opts space.QueryOpts) (*space.QueryResult, error) {
	if q.parseErr != nil {
		return nil, q.parseErr
	}
	if q.limit > 0 && q.sort == nil {
		return nil, subscribe.ErrLimitWithoutSort
	}

	// Resolve scope from the original builder shape.
	var scope subscribe.Scope
	switch {
	case q.dataset == sharedObjectsDataset:
		scope = subscribe.Scope{Shared: true}
	case q.allObjects:
		scope = subscribe.Scope{AllObjects: true, Dataset: q.dataset}
	default:
		scope = subscribe.Scope{Shared: false, ObjectId: q.objectId, Dataset: q.dataset}
	}

	var (
		sharedColl anystore.Collection
		ctrl       *crdt.Controller
		err        error
	)
	if scope.Shared {
		if sharedColl, err = q.store.SharedObjects(ctx); err != nil {
			return nil, err
		}
	} else if scope.AllObjects {
		if sharedColl, err = resolveDatasetCollection(ctx, q.store, q.dataset); err != nil {
			return nil, err
		}
	} else {
		// A missing object is an empty initial, whatever the dataset:
		// no controller says which datasets it carries. The engine
		// still registers the sub; if the object lands later, its
		// events flow in — same as a not-yet-materialised dataset.
		ctrl, err = q.store.ReadController(ctx, q.objectId, q.dataset)
		if err != nil && !errors.Is(err, treestorage.ErrUnknownTreeId) {
			return nil, fmt.Errorf("query: %w", err)
		}
		if ctrl != nil {
			if err = checkDataset(q.store, ctrl, q.dataset); err != nil {
				return nil, err
			}
			// Warm the controller's handle outside the fence: the first
			// open of a dataset collection ensures its indexes in a
			// write tx. Under the fence the lookup is then a map hit; a
			// collection that appears in between is peeked without
			// that write.
			if _, oerr := ctrl.OpenForRead(ctx, q.dataset); oerr != nil && !errors.Is(oerr, anystore.ErrCollectionClosed) {
				return nil, fmt.Errorf("query: %w", oerr)
			}
			q.rows = objectRows(ctrl, q.objectId, q.dataset)
		}
	}
	// The tombstone-skip clause is part of the filter, so the engine's
	// live-path evaluation rejects tombstoned post-states the same way
	// the snapshot read does.
	combined := withoutTombstones(q.scoped())
	// peekCollection resolves the dataset's collection through ctrl; nil
	// means nothing materialised yet. It peeks because the read runs under
	// engine.mu, where every apply in the space waits: a collection that
	// appeared since the warm-up is opened without the write transaction
	// that ensures its indexes. No object load and no DAG apply there
	// either.
	peekCollection := func(txCtx context.Context) (anystore.Collection, error) {
		if scope.Shared || scope.AllObjects {
			return sharedColl, nil
		}
		if ctrl == nil {
			return nil, nil
		}
		return ctrl.PeekCollection(txCtx, q.dataset)
	}

	q.store.WarmWatermark(ctx)

	var (
		snapshotRows []*anyenc.Value
		snapshotColl anystore.Collection
		snapshotTx   anystore.ReadTx
		snapSeq      uint64
		snapEpoch    string
		yielded      int
	)
	defer func() {
		if snapshotTx != nil {
			_ = snapshotTx.Commit()
		}
	}()

	// A refill is the snapshot's read again, in a read transaction of
	// its own, with the builder's state as it is now: a call chained on
	// later must not reach the live window.
	refillCtx := context.WithoutCancel(ctx)
	var source refillSource
	if scope.Shared || scope.AllObjects {
		source = sharedSource(q.store, sharedColl, combined)
	} else {
		source = objectSource(q.store, objectWindow{ctrl: ctrl, filter: q.filter, objectId: q.objectId, dataset: q.dataset})
	}
	cfg := subscribe.SubConfig{
		Scope:       scope,
		Filter:      combined,
		Sort:        q.sort,
		Limit:       int(q.limit),
		Offset:      int(q.offset),
		MailboxCap:  opts.MailboxCapacity,
		DriftBudget: opts.DriftBudgetPercent,
		SnapshotSeq: &snapSeq,
		Refill: newRefill(refillSpec{
			ctx:    refillCtx,
			store:  q.store,
			source: source,
			sort:   q.sort,
			limit:  q.limit,
			offset: q.offset,
		}),
	}

	sub, err := q.store.SubEngine().Subscribe(cfg, func(yield func(id string, doc *anyenc.Value)) error {
		tx, err := q.store.ReadTx(ctx)
		if err != nil {
			return err
		}
		snapshotTx = tx
		txCtx := tx.Context()
		if snapEpoch, snapSeq, err = q.store.CommittedWatermark(txCtx); err != nil {
			return err
		}
		coll, err := peekCollection(txCtx)
		if err != nil {
			return err
		}
		if coll == nil {
			return nil
		}
		snapshotColl = coll
		runRead := func(c anystore.Collection) error {
			return readWindow(txCtx, c, combined, q.sort, q.limit, q.offset, func(id string, v *anyenc.Value) {
				// Every row the read returned counts toward the cap,
				// including one skipped below.
				yielded++
				// Initial's copy of the visible rows, cloned off the
				// iterator's reused buffer. The sentinel is the engine's
				// alone, and an unbounded sub keeps no copy of its own.
				if id != "" && (q.limit == 0 || len(snapshotRows) < int(q.limit)) {
					snapshotRows = append(snapshotRows, anyencx.Clone(v))
				}
				yield(id, v)
			})
		}
		rerr := runRead(coll)
		if errors.Is(rerr, anystore.ErrCollectionClosed) && yielded == 0 && ctrl != nil {
			reopened, oerr := ctrl.ReopenCollection(txCtx, q.dataset)
			if oerr != nil {
				return oerr
			}
			if reopened == nil {
				snapshotColl = nil
				snapshotRows = nil
				return nil
			}
			snapshotColl = reopened
			rerr = runRead(reopened)
		}
		if isCollectionNotFound(rerr) {
			snapshotColl = nil
			snapshotRows = nil
			yielded = 0
			return nil
		}
		return rerr
	})
	if err != nil {
		return nil, err
	}

	totalCount := -1
	var countErr error
	if opts.IncludeTotal {
		totalCount = 0
		if snapshotTx != nil && snapshotColl != nil {
			// Counted in the snapshot's read after the fence: the total
			// describes exactly the rows the snapshot saw, and applies
			// run on meanwhile. The snapshot asked for limit+1 rows.
			asked := 0
			if q.limit > 0 {
				asked = int(q.limit) + 1
			}
			totalCount, countErr = q.totalWithin(snapshotTx.Context(), snapshotColl, combined, asked, yielded)
			if errors.Is(countErr, anystore.ErrCollectionClosed) && ctrl != nil {
				reopened, oerr := ctrl.ReopenCollection(snapshotTx.Context(), q.dataset)
				if oerr != nil {
					countErr = oerr
				} else if reopened == nil {
					totalCount = 0
					countErr = nil
				} else {
					totalCount, countErr = q.totalWithin(snapshotTx.Context(), reopened, combined, asked, yielded)
				}
			}
		}
	}
	if snapshotTx != nil {
		// The count was the transaction's last use. It is released
		// before anything below takes engine.mu: sub.Close with the
		// reader slot still held would order slot → lock, the reverse
		// of an apply's lock → slot in its post-value read.
		_ = snapshotTx.Commit()
		snapshotTx = nil
	}
	if !scope.Shared && !scope.AllObjects {
		// The object was resolved before the registration; a purge in
		// between closed the object's subscriptions before this one
		// existed, so it would stay open for good. An id not yet local
		// can be deleted before it lands the same way. One head-storage
		// read, after the fence. A count that failed on the purged
		// collection reports the deletion too.
		deleted, derr := q.store.TreeDeleted(ctx, q.objectId)
		if derr != nil {
			_ = sub.Close()
			return nil, derr
		}
		if deleted {
			_ = sub.Close()
			return nil, fmt.Errorf("query: %s: %w", q.objectId, space.ErrObjectNotFound)
		}
	}
	if countErr != nil {
		_ = sub.Close()
		return nil, countErr
	}

	hasNext := false
	if opts.IncludeTotal {
		hasNext = int(q.offset)+len(snapshotRows) < totalCount
	}
	return &space.QueryResult{
		Initial:    snapshotRows,
		Total:      totalCount,
		HasNext:    hasNext,
		ApplySeq:   snapSeq,
		StoreEpoch: snapEpoch,
		Sub:        sub,
	}, nil
}

// readWindow runs the window's read — limit+1 rows past the offset in
// sort order, so the engine seeds a sentinel beyond the limit rows the
// user sees — and hands every row it returns to row. The value is the
// iterator's and lasts until the next row.
func readWindow(ctx context.Context, coll anystore.Collection, filter query.Filter, sort query.Sort, limit, offset uint, row func(id string, v *anyenc.Value)) error {
	aq := coll.Find(filter)
	if sort != nil {
		aq = aq.Sort(sort)
	}
	if limit > 0 {
		aq = aq.Limit(limit + 1)
	}
	if offset > 0 {
		aq = aq.Offset(offset)
	}
	it, err := aq.Iter(ctx)
	if err != nil {
		return err
	}
	defer it.Close()
	for it.Next() {
		doc, err := it.Doc()
		if err != nil {
			return err
		}
		v := doc.Value()
		var id string
		if v != nil {
			id = string(v.GetStringBytes("id"))
		}
		row(id, v)
	}
	return it.Err()
}

// tombstoneSkip matches live rows only: a tombstone keeps _deletedAt
// and no user field. Pushed into every read's filter so the
// limit/offset window, the count and the live-path evaluation see one
// row set — a tombstone would otherwise sort first under a user-field
// sort and take a slot of the window.
var tombstoneSkip = query.Key{Path: []string{crdt.DeletedAtField}, Filter: query.Not{Filter: query.Exists{}}}

// withoutTombstones returns userFilter ANDed with tombstoneSkip.
func withoutTombstones(userFilter query.Filter) query.Filter {
	if userFilter == nil {
		return tombstoneSkip
	}
	return query.And{userFilter, tombstoneSkip}
}

// findFilter is the filter the find terminals (Iter / All / One /
// Count) run: the scoped filter, tombstones excluded unless
// ProjectionOpts.IncludeDeleted asks for them.
func (q *queryImpl) findFilter() query.Filter {
	if q.opts.IncludeDeleted {
		return q.scoped()
	}
	return withoutTombstones(q.scoped())
}

// Count returns the match count over the find filter.
func (q *queryImpl) Count(ctx context.Context) (int, error) {
	if q.parseErr != nil {
		return 0, q.parseErr
	}
	coll, ctrl, err := q.resolveTarget(ctx)
	if err != nil {
		return 0, err
	}
	if coll == nil {
		return 0, nil
	}
	n, err := coll.Find(q.findFilter()).Count(ctx)
	if errors.Is(err, anystore.ErrCollectionClosed) && ctrl != nil {
		coll, err = ctrl.ReopenCollection(ctx, q.dataset)
		if err != nil {
			return 0, err
		}
		if coll == nil {
			return 0, nil
		}
		n, err = coll.Find(q.findFilter()).Count(ctx)
	}
	if isCollectionNotFound(err) {
		return 0, nil
	}
	return n, err
}

// Iter opens a streaming iterator over the matching records.
func (q *queryImpl) Iter(ctx context.Context) (space.Iterator, error) {
	if q.parseErr != nil {
		return nil, q.parseErr
	}
	coll, ctrl, err := q.resolveTarget(ctx)
	if err != nil {
		return nil, err
	}
	if coll == nil {
		return emptyIterator{}, nil
	}
	built, err := q.build(coll)
	if err != nil {
		return nil, err
	}
	asIter, err := built.Iter(ctx)
	if errors.Is(err, anystore.ErrCollectionClosed) && ctrl != nil {
		coll, err = ctrl.ReopenCollection(ctx, q.dataset)
		if err != nil {
			return nil, err
		}
		if coll == nil {
			return emptyIterator{}, nil
		}
		built, err = q.build(coll)
		if err != nil {
			return nil, err
		}
		asIter, err = built.Iter(ctx)
	}
	if err != nil {
		if isCollectionNotFound(err) {
			return emptyIterator{}, nil
		}
		return nil, err
	}
	return &queryIterator{inner: asIter}, nil
}

// collection resolves the dataset's any-store collection. Returns
// (nil, nil) when the dataset has no rows materialised on the object —
// callers treat that as an empty result rather than an error, so the
// first query on a fresh object surfaces an empty list / zero count. A
// dataset the object's controller and the space do not have is
// space.ErrDatasetUnknown.
func (q *queryImpl) collection(ctx context.Context) (anystore.Collection, error) {
	coll, _, err := q.resolveTarget(ctx)
	return coll, err
}

// resolveTarget resolves the underlying collection, controller, and per-object row filter for q.
func (q *queryImpl) resolveTarget(ctx context.Context) (coll anystore.Collection, ctrl *crdt.Controller, err error) {
	if q.allObjects {
		coll, err = resolveDatasetCollection(ctx, q.store, q.dataset)
		return coll, nil, err
	}
	coll, ctrl, err = resolveCollection(ctx, q.store, q.objectId, q.dataset)
	q.rows = nil
	if ctrl != nil {
		q.rows = objectRows(ctrl, q.objectId, q.dataset)
	}
	return coll, ctrl, err
}

// resolveCollection is the dataset → any-store collection lookup
// shared by the query and aggregation builders. dataset
// "<shared:objects>" selects the per-space objects collection;
// anything else goes through the object's controller. See
// queryImpl.collection for the (nil, nil) empty-dataset contract.
func resolveCollection(ctx context.Context, store *spaceobjects.Store, objectId, dataset string) (coll anystore.Collection, ctrl *crdt.Controller, err error) {
	if dataset == sharedObjectsDataset {
		coll, err = store.SharedObjects(ctx)
		return coll, nil, err
	}
	ctrl, err = store.ReadController(ctx, objectId, dataset)
	if err != nil {
		return nil, nil, fmt.Errorf("query: %w", err)
	}
	if err := checkDataset(store, ctrl, dataset); err != nil {
		return nil, nil, err
	}
	// The controller that supplies the collection says how the object's
	// rows are scoped in it (objectRows).
	coll, err = ctrl.OpenForRead(ctx, dataset)
	if errors.Is(err, anystore.ErrCollectionClosed) {
		coll, err = ctrl.ReopenCollection(ctx, dataset)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("query: %w", err)
	}
	return coll, ctrl, nil
}

func isCollectionNotFound(err error) bool {
	return errors.Is(err, anystore.ErrCollectionNotFound) && !errors.Is(err, anystore.ErrCollectionClosed)
}

// checkDataset refuses a read through ctrl of a dataset neither it nor
// the space has: the name the write path refuses too. A controller
// built before a definition left the catalog keeps reading it.
func checkDataset(store *spaceobjects.Store, ctrl *crdt.Controller, dataset string) error {
	if ctrl.HasDataset(dataset) || store.DatasetRegistered(dataset) {
		return nil
	}
	return fmt.Errorf("query: %w: %q", space.ErrDatasetUnknown, dataset)
}

// emptyIterator is the Iter() result when the dataset has no
// materialised collection yet. Next always returns false; Doc never
// gets called by well-behaved callers.
type emptyIterator struct{}

func (emptyIterator) Next() bool                  { return false }
func (emptyIterator) Doc() (*anyenc.Value, error) { return nil, nil }
func (emptyIterator) Err() error                  { return nil }
func (emptyIterator) Close() error                { return nil }

// build folds the find filter / sort / limit / offset into an
// any-store Query. The tombstone skip is part of the filter, so the
// limit/offset window is cut over live rows.
func (q *queryImpl) build(coll anystore.Collection) (anystore.Query, error) {
	if q.parseErr != nil {
		return nil, q.parseErr
	}
	out := coll.Find(q.findFilter())
	if q.sort != nil {
		out = out.Sort(q.sort)
	}
	if q.limit > 0 {
		out = out.Limit(q.limit)
	}
	if q.offset > 0 {
		out = out.Offset(q.offset)
	}
	return out, nil
}

// queryIterator adapts any-store's Iterator to space.Iterator. Doc
// returns the value on the iterator's arena, valid until the next Next
// call; callers clone what they retain (All and One do).
type queryIterator struct {
	inner anystore.Iterator
}

func (i *queryIterator) Next() bool { return i.inner.Next() }

func (i *queryIterator) Doc() (*anyenc.Value, error) {
	doc, err := i.inner.Doc()
	if err != nil {
		return nil, err
	}
	return doc.Value(), nil
}

func (i *queryIterator) Err() error { return i.inner.Err() }

func (i *queryIterator) Close() error { return i.inner.Close() }

// Compile-time interface check.
var _ space.Query = (*queryImpl)(nil)
