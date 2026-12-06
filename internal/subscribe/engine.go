package subscribe

import (
	"errors"
	"sync"
	"sync/atomic"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"
	"github.com/anyproto/any-store/v2/syncpool"
	"github.com/cheggaaa/mb/v3"

	"github.com/anyproto/any-sync-sdk/space"
)

// defaultMailboxCap is the default per-sub mailbox capacity when
// SubConfig.MailboxCap is 0.
const defaultMailboxCap = 256

// minMailboxCap is the floor; capacities below this round up. Tiny
// mailboxes overflow almost immediately and the resulting churn (close
// + resubscribe) overwhelms callers — pick a reasonable minimum.
const minMailboxCap = 16

// defaultDriftBudgetPercent is the default drift threshold when
// SubConfig.DriftBudget is 0.
const defaultDriftBudgetPercent = 30

// SubConfig is the input to Engine.Subscribe. Built by queryImpl from
// the chained Filter / Sort / Limit + caller's QueryOpts. The engine
// owns the parsed query.Filter / query.Sort after registration; the
// caller must not mutate them.
type SubConfig struct {
	Scope       Scope
	Filter      query.Filter // already ANDed with `_deletedAt missing`
	Sort        query.Sort   // required when Limit > 0
	Limit       int          // 0 = unbounded; no sentinel, no fast-reject
	Offset      int          // rows the snapshot skipped; a window past offset 0 never starts complete
	MailboxCap  int          // 0 → defaultMailboxCap; clamped to >= minMailboxCap
	DriftBudget int          // percent of limit; 0 → defaultDriftBudgetPercent; ignored when Limit == 0
	// Refill opens a re-read of the sub's rows under engine.mu (the
	// snapshot's contract). nil disables refills: departures count
	// toward the drift budget and an unreadable row closes the sub.
	Refill RefillFn
	// SnapshotSeq optionally points to the committed ApplySeq populated by the SnapshotFn ReadTx.
	SnapshotSeq *uint64
}

// RefillFn opens one read of the sub's rows. source is Event.Source of
// the apply behind the refill (nil for a notification; the rebuilt
// object behind Resync). The engine closes the read. Storage not final:
// return an error wrapping ErrRefillDeferred.
type RefillFn func(source any) (RefillRead, error)

// ErrRefillDeferred marks a read of rows an object is rebuilding: the
// engine counts nothing and re-reads the window at Resync.
var ErrRefillDeferred = errors.New("subscribe: refill deferred: storage is not final")

// RefillRead is one read a refill reconciles the held set from, in a
// single transaction so its rows and lookups agree.
type RefillRead struct {
	// Rows yields the sub's query in order, as the snapshot did.
	Rows func(yield func(id string, doc *anyenc.Value)) error
	// Lookup reads one row by id, ignoring the query: nil when absent, a
	// tombstone or out of scope. A nil Lookup leaves a dropped row
	// displaced.
	Lookup func(id string) (*anyenc.Value, error)
	// Close ends the read.
	Close      func()
	ApplySeq   uint64
	StoreEpoch string
}

// SnapshotFn is the caller-supplied populator. It runs UNDER engine.mu
// (held by Subscribe), so apply events fired during the read block
// waiting on engine.mu and process after the new sub is registered.
// The callback yields every row its read returns, in sort order, as
// (id, post-doc); the engine extracts the sort tuple via cfg.Sort and
// inserts the entry, skipping a row with no doc or id. A windowed sub
// that then holds at most Limit rows holds every match: the read asked
// for Limit+1.
//
// The callback must only read already-materialised rows. Anything that
// can apply a change — loading an object (its replay runs OnApply),
// writing to the DAG — needs engine.mu itself and deadlocks the engine.
// Resolve objects before calling Subscribe.
type SnapshotFn func(yield func(id string, doc *anyenc.Value)) error

// ErrEngineClosed is returned by Subscribe after Close.
var ErrEngineClosed = errors.New("subscribe: engine closed")

// ErrLimitWithoutSort fires when a caller asks for Limit > 0 without
// supplying a Sort — the engine needs a total order to define
// "boundary" / "sentinel". Limit == 0 (unbounded) is fine without
// Sort.
var ErrLimitWithoutSort = errors.New("subscribe: Limit > 0 requires Sort")

// Engine is the per-space live-query engine. Cheap when no subs are
// registered: HasSubscribers is a single atomic load and the
// afterApply hook short-circuits on it.
type Engine struct {
	spaceId string

	mu          sync.Mutex
	subs        map[uint64]*querySub
	scope       scopeIndex
	nextId      atomic.Uint64
	counter     atomic.Int64 // live sub count; reads gate the apply hook
	subscribing atomic.Int32 // in-flight Subscribe snapshot count
	summary     atomic.Pointer[scopeSummary]
	closed      atomic.Bool

	scratch        []*querySub       // OnApply reuses to avoid per-event allocation
	lastObjectsSeq map[string]uint64 // highest delivered ApplySeq per objects row under mu
}

// New constructs an empty Engine for spaceId.
func New(spaceId string) *Engine {
	return &Engine{
		spaceId: spaceId,
		subs:    map[uint64]*querySub{},
		scope:   newScopeIndex(),
	}
}

// SpaceId returns the id of the space this engine serves.
func (e *Engine) SpaceId() string { return e.spaceId }

// HasSubscribers reports whether any sub is live. Single atomic load
// — call before paying the cost of building the wire Event in
// afterApply.
func (e *Engine) HasSubscribers() bool {
	return e.counter.Load() > 0
}

// EventScope identifies the (Dataset, ObjectId) routing key of an apply before an Event is constructed.
type EventScope struct {
	Dataset  string
	ObjectId string
}

// MayMatch reports lock-free whether any registered or in-flight subscription may cover (dataset, objectId).
func (e *Engine) MayMatch(dataset, objectId string) bool {
	if e == nil || e.closed.Load() || e.counter.Load() == 0 {
		return false
	}
	if e.subscribing.Load() > 0 {
		return true
	}
	sum := e.summary.Load()
	if sum == nil {
		return false
	}
	if dataset == ObjectsDataset && sum.hasShared {
		return true
	}
	if _, ok := sum.allObjDatasets[dataset]; ok {
		return true
	}
	_, ok := sum.objDatasets[scopePair{objectId: objectId, dataset: dataset}]
	return ok
}

// Subscribe registers a new querySub. The snapshot callback runs
// under engine.mu so the apply path is fenced between the snapshot
// read and the sub's registration — no events are missed and no
// events fire against an unregistered sub. The sub counts from before
// its snapshot: the apply path gates on HasSubscribers without the
// lock, and an apply that commits during the read must build its
// event and queue on the fence rather than skip the engine.
//
// Returns space.ErrSubscribeUnsupported when the engine is closed.
// Returns ErrLimitWithoutSort when cfg.Limit > 0 and cfg.Sort is nil.
func (e *Engine) Subscribe(cfg SubConfig, snapshot SnapshotFn) (*Sub, error) {
	if cfg.Limit > 0 && cfg.Sort == nil {
		return nil, ErrLimitWithoutSort
	}
	if cfg.MailboxCap <= 0 {
		cfg.MailboxCap = defaultMailboxCap
	}
	if cfg.MailboxCap < minMailboxCap {
		cfg.MailboxCap = minMailboxCap
	}
	if cfg.DriftBudget <= 0 {
		cfg.DriftBudget = defaultDriftBudgetPercent
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed.Load() {
		return nil, ErrEngineClosed
	}

	e.subscribing.Add(1)
	e.counter.Add(1)
	sub := newSub(cfg)
	if err := snapshot(sub.appendInitial); err != nil {
		e.counter.Add(-1)
		e.subscribing.Add(-1)
		return nil, err
	}
	if cfg.SnapshotSeq != nil && *cfg.SnapshotSeq > sub.snapSeq {
		sub.snapSeq = *cfg.SnapshotSeq
	}
	if cfg.Limit > 0 {
		// The snapshot reads limit+1 rows; holding fewer means nothing
		// lies past the window's edge.
		sub.complete = cfg.Offset == 0 && len(sub.entries) <= cfg.Limit
		sub.lostLimit = lossLimit(cfg.Limit, cfg.DriftBudget)
	}

	sub.id = e.nextId.Add(1)
	sub.engine = e
	e.subs[sub.id] = sub
	e.scope.add(sub)
	e.summary.Store(e.scope.summary())
	e.subscribing.Add(-1)
	return &Sub{querySub: sub}, nil
}

// errNoPostValue is the read error of a change that came with no
// post-apply lookup: every live record of it is unreadable.
var errNoPostValue = errors.New("subscribe: change carries no post-apply lookup")

// noPostValue stands in for a nil PostValueFn. A deleted record never
// reads its post value; any other record of the change is unreadable,
// and each sub in scope settles from storage or closes.
func noPostValue(int) (*anyenc.Value, error) { return nil, errNoPostValue }

// OnApply is the apply-path hook. afterApply calls this with the same
// Event built once for the dispatcher, plus the PostValueFn that
// lets the engine evaluate filter / sort against the post-apply doc.
// A nil postValue serves an event of deleted records only; for any
// other record it reads as an error.
//
// Cheap when there are no subs (HasSubscribers check returns false
// before this is even invoked by the caller). When subs exist, takes
// engine.mu briefly to fan to the matching ones.
func (e *Engine) OnApply(ev Event, postValue PostValueFn) {
	if e.closed.Load() {
		return
	}
	if e.counter.Load() == 0 {
		return
	}
	if postValue == nil {
		postValue = noPostValue
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	if !e.acceptEventLocked(ev) {
		return
	}
	e.scratch = e.scope.matches(ev, e.scratch[:0])
	if len(e.scratch) == 0 {
		return
	}
	for _, sub := range e.scratch {
		if sub.closed {
			continue
		}
		sub.apply(ev, postValue)
	}
	// A sub closed later must not stay reachable through the scratch
	// until a fan-out of the same size overwrites its slot.
	clear(e.scratch)
}

// OnApplyLazy matches scope under Engine.mu and invokes build only when at least one live subscription covers it.
func (e *Engine) OnApplyLazy(scope EventScope, build func() (Event, PostValueFn)) {
	if e == nil || e.closed.Load() || e.counter.Load() == 0 || build == nil {
		return
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	e.scratch = e.scope.matchesKey(scope.Dataset, scope.ObjectId, e.scratch[:0])
	if len(e.scratch) == 0 {
		return
	}
	ev, postValue := build()
	if len(ev.Records) == 0 || !e.acceptEventLocked(ev) {
		clear(e.scratch)
		return
	}
	if postValue == nil {
		postValue = noPostValue
	}
	for _, sub := range e.scratch {
		if sub.closed {
			continue
		}
		sub.apply(ev, postValue)
	}
	clear(e.scratch)
}

// Resync re-reads the windows an object's rebuild may have left behind:
// every window on objectId (one that cannot re-read closes), and every
// shared window that was deferred or holds the object's row, the latter
// by one lookup when the window is unbounded or past an offset.
func (e *Engine) Resync(objectId string, source any) {
	if e.closed.Load() || e.counter.Load() == 0 {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, perDs := range e.scope.perObj[objectId] {
		for _, s := range perDs {
			if !s.closed {
				s.resync(source)
			}
		}
	}
	for _, s := range e.scope.shared {
		switch {
		case s.closed:
		case !s.canRefill() || (!s.deferred && !s.windowed()):
			if s.entries[objectId] != nil {
				s.resettleRow(objectId, nil)
			}
		case s.deferred || s.entries[objectId] != nil:
			s.resync(nil)
		}
	}
}

// DeleteNotice describes synthetic record deletions emitted during an object purge without a CRDT apply.
type DeleteNotice struct {
	SpaceId    string
	Dataset    string
	ObjectId   string
	Ids        []string
	ApplySeq   uint64
	StoreEpoch string
}

// NotifyDelete emits synthetic delete events with empty VersionId for n.Ids (or n.ObjectId when Ids is empty).
func (e *Engine) NotifyDelete(n DeleteNotice) {
	var records []EventRecord
	if len(n.Ids) == 0 {
		if n.ObjectId == "" {
			return
		}
		records = []EventRecord{{Id: n.ObjectId, Deleted: true}}
	} else {
		records = make([]EventRecord, len(n.Ids))
		for i, id := range n.Ids {
			records[i] = EventRecord{Id: id, Deleted: true}
		}
	}
	e.OnApply(Event{
		SpaceId:    n.SpaceId,
		Dataset:    n.Dataset,
		ObjectId:   n.ObjectId,
		ApplySeq:   n.ApplySeq,
		StoreEpoch: n.StoreEpoch,
		Records:    records,
	}, nil)
}

// NotifyDeleted emits a synthetic delete event for objectId in dataset with empty VersionId.
func (e *Engine) NotifyDeleted(spaceId, dataset, objectId string) {
	e.NotifyDelete(DeleteNotice{SpaceId: spaceId, Dataset: dataset, ObjectId: objectId})
}

// NotifyRecordsDeleted emits a synthetic delete for records ids of (objectId, dataset) with empty VersionId.
func (e *Engine) NotifyRecordsDeleted(spaceId, dataset, objectId string, ids []string) {
	if len(ids) == 0 {
		return
	}
	e.NotifyDelete(DeleteNotice{SpaceId: spaceId, Dataset: dataset, ObjectId: objectId, Ids: ids})
}

// CloseObject closes every per-object subscription on objectId, across
// its datasets, with reason as the close error: the object was purged,
// so nothing will ever reach those subscriptions again. Runs after
// NotifyDeleted, so a Removed batch precedes the close. Shared and
// per-dataset subscriptions are untouched. The held set goes now;
// like an overflow close, the sub stays registered until the
// consumer's Close releases it. reason must be a plain sentinel (the
// close reason is an atomic value of one concrete type).
func (e *Engine) CloseObject(objectId string, reason error) {
	if e.closed.Load() || e.counter.Load() == 0 {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, perDs := range e.scope.perObj[objectId] {
		for _, s := range perDs {
			if s.closed {
				continue
			}
			s.closeWith(reason)
			s.release()
		}
	}
}

// closeSub removes a sub from the engine and releases its held set;
// the consumer's Sub handle keeps only the mailbox. Called via
// Sub.Close.
func (e *Engine) closeSub(s *querySub) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, ok := e.subs[s.id]; !ok {
		return
	}
	if !s.closed {
		s.closed = true
		_ = s.mb.Close()
	}
	s.release()
	delete(e.subs, s.id)
	e.scope.remove(s)
	e.summary.Store(e.scope.summary())
	e.counter.Add(-1)
}

// Close cancels every live sub. Idempotent.
func (e *Engine) Close() error {
	if !e.closed.CompareAndSwap(false, true) {
		return nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, s := range e.subs {
		if !s.closed {
			s.closed = true
			_ = s.mb.Close()
		}
		s.release()
	}
	e.subs = map[uint64]*querySub{}
	e.scope = newScopeIndex()
	e.lastObjectsSeq = nil
	e.summary.Store(nil)
	e.counter.Store(0)
	return nil
}

func (e *Engine) acceptEventLocked(ev Event) bool {
	if ev.Dataset != ObjectsDataset || ev.ObjectId == "" || ev.ApplySeq == 0 {
		return true
	}
	isDelete := len(ev.Records) == 1 && ev.Records[0].Deleted
	if !isDelete && ev.VersionId == "" && ev.ApplySeq < e.lastObjectsSeq[ev.ObjectId] {
		return false
	}
	if ev.ApplySeq > e.lastObjectsSeq[ev.ObjectId] {
		if e.lastObjectsSeq == nil {
			e.lastObjectsSeq = make(map[string]uint64)
		}
		e.lastObjectsSeq[ev.ObjectId] = ev.ApplySeq
	}
	return true
}

// Sub is the consumer-side handle returned by Engine.Subscribe. It
// implements space.QuerySubscription. The engine guarantees the
// mailbox carries only post-snapshot transitions (no replay of the
// snapshot itself).
type Sub struct {
	*querySub
}

// Events returns the underlying mb/v3 mailbox. Use Wait for batched
// delivery or WaitOne for single events.
func (s *Sub) Events() *mb.MB[space.SubscriptionEvent] { return s.mb }

// Err returns the close reason: nil while live or after Close,
// space.ErrSubscriptionOverflow, space.ErrSubscriptionDrifted (drift
// budget spent, a row that could not be settled, a failed re-read), or
// space.ErrObjectDeleted (CloseObject).
func (s *Sub) Err() error {
	if v, ok := s.err.Load().(error); ok {
		return v
	}
	return nil
}

// Close releases the subscription. Idempotent.
func (s *Sub) Close() error {
	if s.engine != nil {
		s.engine.closeSub(s.querySub)
	}
	return nil
}

// Compile-time interface check.
var _ space.QuerySubscription = (*Sub)(nil)

// docBufFor builds a fresh per-sub DocBuffer for filter.Ok eval. We
// don't share these across subs to keep ownership clean; the buffer
// is mutated during eval.
func docBufFor() *syncpool.DocBuffer {
	return &syncpool.DocBuffer{
		Arena:  &anyenc.Arena{},
		Parser: &anyenc.Parser{},
	}
}
