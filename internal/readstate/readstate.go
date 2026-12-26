// Package readstate owns the per-space read/unread engine: the unread
// entries, the per-object seen-heads frontier and per-tag counters. See
// docs/read-tracking.md.
//
// The engine persists two space-shared collections (one set per DB,
// like _meta):
//
//   - _read_unread — one row per unread change, deleted when read. A
//     row's stateSeq is the apply seq at which the change became unread
//     here; UnreadSince pages the space's rows on it.
//   - _read_state  — one row per tracked object: frontier heads,
//     pending remote heads, per-tag counters, and the object's last
//     stateSeq — the dirty-object feed (ChangedSince) reads THIS
//     table; there is no transitions log. A consumer re-pulls the
//     object's unread snapshot and diffs against what it holds.
//
// All mutating methods take the caller's tx context: the apply path
// calls Track inside the same WriteTx as the record mutations, so an
// unread entry is atomic with its change; marks and merges open their
// own tx at the service layer. Open creates the collections once,
// before the store is published; callers serialize per object (the apply
// path via the tree lock, merges/marks via the service's per-object
// mutex), while Engine maintains bounded in-memory frontier caches.
//
// Read marking is forward-only: MarkRead covers the given changes and
// their causal ancestry. The ancestor walk runs over unread rows
// (each row carries its change's prevIds) and traverses gaps — read,
// self-authored, or untracked changes between unread ones — through
// the Resolver, pruning where a walked change's versionId drops below
// the object's minimum unread versionId (an ancestor's versionId is
// always smaller than its descendant's, so nothing unread can hide
// below that line). MarkReadUpTo never walks: range coverage by
// versionId is gap-immune.
package readstate

import (
	"cmp"
	"context"
	"errors"
	"math"
	"slices"
	"sync"
	"sync/atomic"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"

	"github.com/anyproto/any-sync-sdk/internal/fanout"
)

const (
	UnreadCollectionName = "_read_unread"
	StateCollectionName  = "_read_state"
)

const (
	fSpace    = "sp"
	fObject   = "ob"
	fChange   = "ch"
	fVersion  = "v"
	fAddSeq   = "q"
	fApplySeq = "as"
	fRecords  = "rs"
	fTags     = "tg"
	fPrevIds  = "p"
	fKey      = "k"
	fStateSeq = "ss"
	fFrontier = "h"
	fPending  = "ph"
	fCounters = "cnt"
	fDataset  = "ds"
	fSeeded   = "sd"
)

// SeqFunc allocates the next per-space stateSeq. Wired to the space's
// ApplySeqAllocator so marks, merges, and applies share one monotonic
// cursor axis. Must be called with the tx held (allocation order =
// commit order).
type SeqFunc func(ctx context.Context) (uint64, error)

// Resolver looks up a change the unread rows no longer (or never did)
// cover — the gap-traversal fallback backed by any-sync's change
// storage. ok=false means the change has not arrived on this device.
// It runs inside the caller's write tx, so it must not wait on the
// network: when the lookup needs the space loaded it fails with
// ErrSpaceNotResident, and WriteTx loads the space through the Loader
// with the lock released before rerunning the caller. The apply path
// runs on a resident space and has no retry: there the refusal fails
// the apply, which the next replay repeats.
type Resolver func(ctx context.Context, objectId, changeId string) (prevIds []string, versionId string, ok bool, err error)

// Loader loads the Resolver's space. WriteTx calls it outside any tx.
type Loader func(ctx context.Context) error

// ErrSpaceNotResident is the Resolver's refusal to answer from a space
// that is not loaded.
var ErrSpaceNotResident = errors.New("readstate: space not resident")

// Track is the apply-path input: one tracked change, classified.
type Track struct {
	ObjectId  string
	Dataset   string
	ChangeId  string
	VersionId string
	AddSeq    uint64
	ApplySeq  uint64        // stateSeq for the unread transition
	AllocSeq  func() uint64 // optional lazy allocator when ApplySeq is 0 and state mutates
	RecordIds []string
	Tags      []string
	Key       string // supersede key; "" = none
	PrevIds   []string
	// Tracked=false records no unread entry but still clears a
	// superseded row (Key) and resolves a pending head.
	Tracked bool
	// SelfAuthored changes are born read and advance the frontier
	// in place when their whole causal past is covered.
	SelfAuthored bool
}

// Entry is one unread change as persisted.
type Entry struct {
	ObjectId  string
	Dataset   string
	ChangeId  string
	VersionId string
	AddSeq    uint64
	ApplySeq  uint64
	RecordIds []string
	Tags      []string
	Key       string
	PrevIds   []string
	// StateSeq orders entries by when they became unread on this
	// device.
	StateSeq uint64
}

// ObjectState is one dirty-object feed element: an object whose read
// state changed, at the stateSeq that change advanced it to.
type ObjectState struct {
	ObjectId string
	StateSeq uint64
}

// Cleared names the records a change deleted.
type Cleared struct {
	ObjectId string
	// Dataset holds the records.
	Dataset string
	// Before is the version of the deleting change.
	Before string
	// By is the deleting change: an unread entry of its own stays.
	By        string
	RecordIds []string
}

// MarkResult reports what a mark/merge covered.
type MarkResult struct {
	Removed  []Entry
	Frontier []string
	// Pending are marked ids not yet arrived on this device; they are
	// persisted and resolved when the change applies.
	Pending  []string
	StateSeq uint64 // 0 when nothing changed
}

type Engine struct {
	db      anystore.DB
	spaceId string
	seq     SeqFunc
	resolve Resolver
	load    Loader

	// subs are the best-effort state pings (objectId, stateSeq).
	// Callers fire NotifyState AFTER their tx commits — never from
	// inside one — so a subscriber's ChangedSince pull sees the data.
	subs fanout.Registry[statePing]

	// opened publishes Open's outcome; nil until Open ran. Every
	// collection-backed method gates on it through ready() and none
	// opens the collections itself: the DDL takes any-store's write
	// lock, and most callers already hold a write tx.
	openMu sync.Mutex
	opened atomic.Pointer[openResult]
	// closeMu is read-held by a write tx; Close takes it to wait for
	// the ones in flight and to set closed.
	closeMu     sync.RWMutex
	closed      bool
	unread      anystore.Collection
	state       anystore.Collection
	cacheMu     sync.Mutex
	swept       map[string]map[string]struct{}
	sweptStamps map[string]stateStamp
	closures    map[string]*frontierClosure
	cacheOrder  []string
	cachedNodes int
}

type openResult struct{ err error }

// ErrNotOpen is what the collection-backed methods return until Open
// ran; after a failed Open they return its error.
var ErrNotOpen = errors.New("readstate: engine not opened")

// New builds the engine over the space's share of db. No I/O: Open
// creates the collections. A nil load leaves ErrSpaceNotResident to
// the caller.
func New(db anystore.DB, spaceId string, seq SeqFunc, resolve Resolver, load Loader) *Engine {
	return &Engine{db: db, spaceId: spaceId, seq: seq, resolve: resolve, load: load}
}

// Close waits for the write txs in flight and makes WriteTx refuse with
// ErrSpaceNotResident: the engine's store is closed and its space may be
// offloaded.
func (e *Engine) Close() {
	e.closeMu.Lock()
	e.closed = true
	e.closeMu.Unlock()
}

func (e *Engine) isClosed() bool {
	e.closeMu.RLock()
	defer e.closeMu.RUnlock()
	return e.closed
}

// Open creates the collections and their indexes. The DDL takes
// any-store's write lock, so ctx must not carry a write tx and the
// caller must not hold one: the store build runs Open before the store
// is published, and every later method only reads and writes rows. A
// failed Open leaves the engine returning its error from every call
// until an Open succeeds; a no-op once it has.
func (e *Engine) Open(ctx context.Context) error {
	e.openMu.Lock()
	defer e.openMu.Unlock()
	if r := e.opened.Load(); r != nil && r.err == nil {
		return nil
	}
	open := func(name string, indexes ...anystore.IndexInfo) (anystore.Collection, error) {
		coll, err := e.db.Collection(ctx, name)
		if err != nil {
			return nil, err
		}
		// EnsureIndex takes a write transaction even for an index the
		// collection already holds.
		have := make(map[string]struct{})
		for _, idx := range coll.GetIndexes() {
			have[idx.Info().Name] = struct{}{}
		}
		var missing []anystore.IndexInfo
		for _, idx := range indexes {
			if _, ok := have[idx.Name]; !ok {
				missing = append(missing, idx)
			}
		}
		if len(missing) > 0 {
			if err = coll.EnsureIndex(ctx, missing...); err != nil {
				return nil, err
			}
		}
		return coll, nil
	}
	unread, err := open(UnreadCollectionName,
		anystore.IndexInfo{Name: "idx__read_ob_v", Fields: []string{fObject, fVersion}},
		anystore.IndexInfo{Name: "idx__read_ob_k", Fields: []string{fObject, fKey}, Sparse: true},
		anystore.IndexInfo{Name: "idx__read_sp_ss", Fields: []string{fSpace, fStateSeq}},
	)
	var state anystore.Collection
	if err == nil {
		state, err = open(StateCollectionName,
			anystore.IndexInfo{Name: "idx__read_state_sp_ss", Fields: []string{fSpace, fStateSeq}},
		)
	}
	if err == nil {
		e.unread, e.state = unread, state
	}
	e.opened.Store(&openResult{err: err})
	return err
}

// ready gates a method on Open's outcome.
func (e *Engine) ready() error {
	r := e.opened.Load()
	if r == nil {
		return ErrNotOpen
	}
	return r.err
}

func unreadRowId(objectId, changeId string) string { return objectId + ":" + changeId }

// objState is the _read_state row, loaded whole and written whole —
// one row per object keeps every mutation a single upsert.
type objState struct {
	frontier map[string]struct{}
	pending  map[string]struct{}
	counters map[string]int
	stateSeq uint64
	// seeded records that first-sight seeding ran for this object —
	// durable, so a crash between restore and seed re-seeds on the
	// next load instead of silently skipping.
	seeded bool
}

func (e *Engine) loadState(ctx context.Context, objectId string) (*objState, error) {
	st := &objState{
		frontier: map[string]struct{}{},
		pending:  map[string]struct{}{},
		counters: map[string]int{},
	}
	doc, err := e.state.FindId(ctx, objectId)
	if err != nil {
		if errors.Is(err, anystore.ErrDocNotFound) {
			return st, nil
		}
		return nil, err
	}
	v := doc.Value()
	for _, h := range v.GetArray(fFrontier) {
		st.frontier[string(h.GetStringBytes())] = struct{}{}
	}
	for _, h := range v.GetArray(fPending) {
		st.pending[string(h.GetStringBytes())] = struct{}{}
	}
	if cnt := v.Get(fCounters); cnt != nil && cnt.Type() == anyenc.TypeObject {
		obj, _ := cnt.Object()
		obj.Visit(func(k []byte, vv *anyenc.Value) {
			st.counters[string(k)] = vv.GetInt()
		})
	}
	st.stateSeq = uint64(v.GetInt(fStateSeq))
	st.seeded = v.GetBool(fSeeded)
	return st, nil
}

func (e *Engine) persistState(ctx context.Context, objectId string, st *objState) error {
	mod := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		v.Set(fSpace, a.NewString(e.spaceId))
		v.Set(fFrontier, stringSetValue(a, st.frontier))
		v.Set(fPending, stringSetValue(a, st.pending))
		cnt := a.NewObject()
		for tag, n := range st.counters {
			if n > 0 {
				cnt.Set(tag, a.NewNumberInt(n))
			}
		}
		v.Set(fCounters, cnt)
		v.Set(fStateSeq, a.NewNumberInt(int(st.stateSeq)))
		if st.seeded {
			v.Set(fSeeded, a.NewTrue())
		}
		return v, true, nil
	})
	_, err := e.state.UpsertId(ctx, objectId, mod)
	return err
}

func stringSetValue(a *anyenc.Arena, set map[string]struct{}) *anyenc.Value {
	arr := a.NewArray()
	i := 0
	for s := range set {
		arr.SetArrayItem(i, a.NewString(s))
		i++
	}
	return arr
}

func stringsValue(a *anyenc.Arena, ss []string) *anyenc.Value {
	arr := a.NewArray()
	for i, s := range ss {
		arr.SetArrayItem(i, a.NewString(s))
	}
	return arr
}

func valueStrings(v *anyenc.Value, key string) []string {
	arr := v.GetArray(key)
	if len(arr) == 0 {
		return nil
	}
	out := make([]string, 0, len(arr))
	for _, item := range arr {
		out = append(out, string(item.GetStringBytes()))
	}
	return out
}

func entryFromDoc(v *anyenc.Value) Entry {
	return Entry{
		ObjectId:  string(v.GetStringBytes(fObject)),
		Dataset:   string(v.GetStringBytes(fDataset)),
		ChangeId:  string(v.GetStringBytes(fChange)),
		VersionId: string(v.GetStringBytes(fVersion)),
		AddSeq:    uint64(v.GetInt(fAddSeq)),
		ApplySeq:  uint64(v.GetInt(fApplySeq)),
		RecordIds: valueStrings(v, fRecords),
		Tags:      valueStrings(v, fTags),
		Key:       string(v.GetStringBytes(fKey)),
		PrevIds:   valueStrings(v, fPrevIds),
		StateSeq:  uint64(v.GetInt(fStateSeq)),
	}
}

// loadEntries returns the object's unread rows with versionId <= upTo
// (all when upTo == ""), ascending by versionId.
func (e *Engine) loadEntries(ctx context.Context, objectId, upTo string) ([]Entry, error) {
	filter := query.And{
		query.Key{Path: []string{fObject}, Filter: query.NewComp(query.CompOpEq, objectId)},
	}
	if upTo != "" {
		filter = append(filter, query.Key{Path: []string{fVersion}, Filter: query.NewComp(query.CompOpLte, upTo)})
	}
	it, err := e.unread.Find(filter).Sort(fVersion).Iter(ctx)
	if err != nil {
		return nil, err
	}
	defer it.Close()
	var out []Entry
	for it.Next() {
		doc, err := it.Doc()
		if err != nil {
			return nil, err
		}
		out = append(out, entryFromDoc(doc.Value()))
	}
	if err := it.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (e *Engine) insertEntry(ctx context.Context, t Track) error {
	arena := &anyenc.Arena{}
	v := arena.NewObject()
	v.Set("id", arena.NewString(unreadRowId(t.ObjectId, t.ChangeId)))
	v.Set(fSpace, arena.NewString(e.spaceId))
	v.Set(fObject, arena.NewString(t.ObjectId))
	v.Set(fDataset, arena.NewString(t.Dataset))
	v.Set(fChange, arena.NewString(t.ChangeId))
	v.Set(fVersion, arena.NewString(t.VersionId))
	v.Set(fAddSeq, arena.NewNumberInt(int(t.AddSeq)))
	v.Set(fApplySeq, arena.NewNumberInt(int(t.ApplySeq)))
	v.Set(fRecords, stringsValue(arena, t.RecordIds))
	v.Set(fTags, stringsValue(arena, t.Tags))
	if t.Key != "" {
		v.Set(fKey, arena.NewString(t.Key))
	}
	v.Set(fPrevIds, stringsValue(arena, t.PrevIds))
	v.Set(fStateSeq, arena.NewNumberInt(int(t.ApplySeq)))
	return e.unread.UpsertOne(ctx, v)
}

// TrackChange records one classified change from the apply path. Must run
// inside the apply's WriteTx (pass tx.Context()).
func (e *Engine) TrackChange(ctx context.Context, t Track) error {
	if err := e.ready(); err != nil {
		return err
	}
	st, err := e.loadState(ctx, t.ObjectId)
	if err != nil {
		return err
	}
	beforeStamp := makeStateStamp(st)
	dirty := false

	// Supersede: a new entry (or an untracked change) with a key
	// replaces/clears the previous same-key entry.
	if t.Key != "" {
		old, err := e.findByKey(ctx, t.ObjectId, t.Key)
		if err != nil {
			return err
		}
		// A newer change holds the key: this one applies late.
		if old != nil && old.VersionId > t.VersionId {
			t.Tracked = false
			old = nil
		}
		// A change applied again keeps the entry it made.
		if old != nil && !(old.ChangeId == t.ChangeId && t.Tracked && !t.SelfAuthored) {
			if err = e.removeEntries(ctx, st, []Entry{*old}); err != nil {
				return err
			}
			e.syncStateStamp(t.ObjectId, beforeStamp, st)
			beforeStamp = makeStateStamp(st)
			dirty = true
		}
	}

	_, covered := st.frontier[t.ChangeId]
	_, wasPending := st.pending[t.ChangeId]
	if !covered && !wasPending && len(st.frontier) > 0 {
		if (!t.SelfAuthored && t.Tracked) || (t.SelfAuthored && len(t.PrevIds) == 0) {
			if covered, err = e.isCoveredByFrontier(ctx, t, st); err != nil {
				return err
			}
		}
	}

	ensureSeq := func() {
		if t.ApplySeq == 0 && t.AllocSeq != nil {
			t.ApplySeq = t.AllocSeq()
		}
	}

	if t.Tracked && !t.SelfAuthored && !covered && !wasPending {
		// A rebuild or a drain can apply a change that holds an entry.
		exists, err := e.hasEntry(ctx, t.ObjectId, t.ChangeId)
		if err != nil {
			return err
		}
		if !exists {
			ensureSeq()
			if err = e.insertEntry(ctx, t); err != nil {
				return err
			}
			for _, tag := range t.Tags {
				st.counters[tag]++
			}
			dirty = true
		}
	}

	selfAdvanced := false
	if t.SelfAuthored && !covered {
		// Advance the frontier in place when the change's whole causal
		// past is already covered — keeps the published frontier fresh
		// without a mark.
		allCovered := true
		for _, p := range t.PrevIds {
			if _, ok := st.frontier[p]; !ok {
				allCovered = false
				break
			}
		}
		if allCovered {
			for _, p := range t.PrevIds {
				delete(st.frontier, p)
			}
			st.frontier[t.ChangeId] = struct{}{}
			dirty = true
			selfAdvanced = true
		}
	}

	if !dirty && !wasPending {
		return nil
	}
	ensureSeq()
	if dirty {
		if t.ApplySeq > st.stateSeq {
			st.stateSeq = t.ApplySeq
		}
		if err = e.persistState(ctx, t.ObjectId, st); err != nil {
			return err
		}
		if selfAdvanced {
			e.advanceSelfFrontierCache(frontierCacheTransition{
				objectId: t.ObjectId,
				before:   beforeStamp,
				after:    st,
			}, t.ChangeId, t.PrevIds)
		} else {
			e.syncStateStamp(t.ObjectId, beforeStamp, st)
		}
		beforeStamp = makeStateStamp(st)
	}

	if wasPending {
		// A previously-marked head arrived: another device read up to
		// here. Cover it and its ancestry now.
		delete(st.pending, t.ChangeId)
		if t.ApplySeq > st.stateSeq {
			st.stateSeq = t.ApplySeq
		}
		if err = e.persistState(ctx, t.ObjectId, st); err != nil {
			return err
		}
		e.syncStateStamp(t.ObjectId, beforeStamp, st)
		if _, err = e.markLocked(ctx, t.ObjectId, []string{t.ChangeId}, t.ApplySeq); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) hasEntry(ctx context.Context, objectId, changeId string) (bool, error) {
	_, err := e.unread.FindId(ctx, unreadRowId(objectId, changeId))
	if errors.Is(err, anystore.ErrDocNotFound) {
		return false, nil
	}
	return err == nil, err
}

func (e *Engine) findByKey(ctx context.Context, objectId, key string) (*Entry, error) {
	filter := query.And{
		query.Key{Path: []string{fObject}, Filter: query.NewComp(query.CompOpEq, objectId)},
		query.Key{Path: []string{fKey}, Filter: query.NewComp(query.CompOpEq, key)},
	}
	it, err := e.unread.Find(filter).Limit(1).Iter(ctx)
	if err != nil {
		return nil, err
	}
	defer it.Close()
	if !it.Next() {
		return nil, it.Err()
	}
	doc, err := it.Doc()
	if err != nil {
		return nil, err
	}
	entry := entryFromDoc(doc.Value())
	return &entry, nil
}

// removeEntries deletes rows and adjusts counters. It does not touch
// the frontier.
func (e *Engine) removeEntries(ctx context.Context, st *objState, entries []Entry) error {
	for _, en := range entries {
		if err := e.unread.DeleteId(ctx, unreadRowId(en.ObjectId, en.ChangeId)); err != nil {
			if errors.Is(err, anystore.ErrDocNotFound) {
				continue
			}
			return err
		}
		for _, tag := range en.Tags {
			if st.counters[tag] > 0 {
				st.counters[tag]--
			}
		}
	}
	return nil
}

// MarkRead covers the given change ids and their causal ancestry.
// Ids not yet arrived on this device are persisted as pending heads.
// Runs in the caller's tx; the caller serializes per object.
func (e *Engine) MarkRead(ctx context.Context, objectId string, changeIds []string) (MarkResult, error) {
	if err := e.ready(); err != nil {
		return MarkResult{}, err
	}
	return e.markLocked(ctx, objectId, changeIds, 0)
}

func (e *Engine) markLocked(ctx context.Context, objectId string, changeIds []string, stateSeq uint64) (MarkResult, error) {
	st, err := e.loadState(ctx, objectId)
	if err != nil {
		return MarkResult{}, err
	}
	beforeStamp := makeStateStamp(st)
	todo := make([]string, 0, len(changeIds))
	for _, id := range changeIds {
		if _, ok := st.frontier[id]; !ok {
			todo = append(todo, id)
		}
	}
	if len(todo) == 0 && e.allStateFrontierSwept(objectId, st, changeIds) {
		return MarkResult{Frontier: setToSlice(st.frontier)}, nil
	}
	entries, err := e.loadEntries(ctx, objectId, "")
	if err != nil {
		return MarkResult{}, err
	}
	if len(todo) == 0 && len(entries) == 0 {
		e.recordFrontierAdvance(frontierCacheTransition{objectId: objectId, before: beforeStamp, after: st}, setToSlice(st.frontier), true)
		return MarkResult{Frontier: setToSlice(st.frontier)}, nil
	}
	if len(entries) == 0 {
		// Nothing to cover — never walk (with no unread rows the
		// versionId prune has no floor and a walk would chase prevIds
		// to the root). Known ids join the frontier, unknown ids park
		// as pending.
		return e.markNoEntries(ctx, objectId, st, todo, stateSeq)
	}
	byId := make(map[string]*Entry, len(entries))
	minUnreadV := ""
	for i := range entries {
		byId[entries[i].ChangeId] = &entries[i]
		if minUnreadV == "" || entries[i].VersionId < minUnreadV {
			minUnreadV = entries[i].VersionId
		}
	}

	var (
		covered      []Entry
		pending      []string
		visited      = map[string]struct{}{}
		resolvedPrev = map[string][]string{}
		sweptHeads   = make([]string, 0, len(changeIds))
		completeWalk = true
		stack        []string
		newHeads     []string // marked ids that exist locally
	)
	for _, id := range changeIds {
		if _, inFrontier := st.frontier[id]; inFrontier {
			if _, ok := byId[id]; ok {
				sweptHeads = append(sweptHeads, id)
				stack = append(stack, id)
				continue
			}
			if e.isStateFrontierSwept(objectId, st, id) {
				continue
			}
			prevs, v, ok, rerr := e.resolveGap(ctx, objectId, id)
			if rerr != nil {
				return MarkResult{}, rerr
			}
			if !ok {
				completeWalk = false
				continue
			}
			sweptHeads = append(sweptHeads, id)
			if minUnreadV == "" || v >= minUnreadV {
				resolvedPrev[id] = prevs
				stack = append(stack, id)
			}
			continue
		}
		if _, ok := byId[id]; ok {
			stack = append(stack, id)
			newHeads = append(newHeads, id)
			sweptHeads = append(sweptHeads, id)
			continue
		}
		// Not an unread row: already read here, or not yet synced.
		if prevs, v, ok, rerr := e.resolveGap(ctx, objectId, id); rerr != nil {
			return MarkResult{}, rerr
		} else if ok {
			// Exists locally and already read — still a frontier
			// candidate (another device may be behind).
			newHeads = append(newHeads, id)
			sweptHeads = append(sweptHeads, id)
			if minUnreadV == "" || v >= minUnreadV {
				resolvedPrev[id] = prevs
				stack = append(stack, id)
			}
		} else {
			pending = append(pending, id)
		}
	}

	for len(stack) > 0 {
		id := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if _, ok := visited[id]; ok {
			continue
		}
		visited[id] = struct{}{}
		var prevIds []string
		if en, ok := byId[id]; ok {
			covered = append(covered, *en)
			prevIds = en.PrevIds
		} else if e.isStateFrontierSwept(objectId, st, id) {
			continue
		} else if cached, ok := resolvedPrev[id]; ok {
			prevIds = cached
		} else {
			// Gap: read/untracked change between unread ones. Resolve
			// its prevIds from change storage; prune when nothing
			// unread can sit below.
			p, v, ok, rerr := e.resolveGap(ctx, objectId, id)
			if rerr != nil {
				return MarkResult{}, rerr
			}
			if !ok {
				completeWalk = false
				continue
			}
			if minUnreadV != "" && v < minUnreadV {
				continue
			}
			prevIds = p
		}
		stack = append(stack, prevIds...)
	}

	if len(covered) == 0 && len(pending) == 0 && len(newHeads) == 0 {
		e.recordFrontierAdvance(frontierCacheTransition{objectId: objectId, before: beforeStamp, after: st}, sweptHeads, completeWalk)
		return MarkResult{Frontier: setToSlice(st.frontier)}, nil
	}

	// Frontier: drop members referenced as prevIds of covered rows
	// (now redundant), then add the marked local ids. A marked id that
	// is itself a direct ancestor of another covered row gets dropped
	// by the same prevIds pass; deeper redundancy is tolerated — a
	// non-minimal frontier is correct, just larger.
	for _, en := range covered {
		for _, p := range en.PrevIds {
			delete(st.frontier, p)
		}
	}
	coveredPrev := map[string]struct{}{}
	for _, en := range covered {
		for _, p := range en.PrevIds {
			coveredPrev[p] = struct{}{}
		}
	}
	for _, h := range newHeads {
		if _, redundant := coveredPrev[h]; !redundant {
			st.frontier[h] = struct{}{}
		}
	}
	for _, id := range pending {
		st.pending[id] = struct{}{}
	}

	if err = e.removeEntries(ctx, st, covered); err != nil {
		return MarkResult{}, err
	}

	if stateSeq == 0 {
		if e.seq == nil {
			return MarkResult{}, errors.New("readstate: no seq allocator")
		}
		stateSeq, err = e.seq(ctx)
		if err != nil {
			return MarkResult{}, err
		}
	}
	if stateSeq > st.stateSeq {
		st.stateSeq = stateSeq
	}
	compacted := len(st.frontier) > maxFrontierSize
	if err = e.compactFrontier(ctx, objectId, st); err != nil {
		return MarkResult{}, err
	}
	if err = e.persistState(ctx, objectId, st); err != nil {
		return MarkResult{}, err
	}
	e.recordFrontierAdvance(frontierCacheTransition{
		objectId:  objectId,
		before:    beforeStamp,
		after:     st,
		compacted: compacted,
	}, sweptHeads, completeWalk)
	return MarkResult{
		Removed:  covered,
		Frontier: setToSlice(st.frontier),
		Pending:  pending,
		StateSeq: st.stateSeq,
	}, nil
}

// markNoEntries is markLocked's fully-read fast path: no unread rows
// exist, so marking only updates the frontier and pending sets.
func (e *Engine) markNoEntries(ctx context.Context, objectId string, st *objState, changeIds []string, stateSeq uint64) (MarkResult, error) {
	beforeStamp := makeStateStamp(st)
	changed := false
	var pending []string
	for _, id := range changeIds {
		_, _, ok, err := e.resolveGap(ctx, objectId, id)
		if err != nil {
			return MarkResult{}, err
		}
		if ok {
			st.frontier[id] = struct{}{}
			changed = true
			continue
		}
		if _, dup := st.pending[id]; !dup {
			st.pending[id] = struct{}{}
			pending = append(pending, id)
			changed = true
		}
	}
	if !changed {
		e.recordFrontierAdvance(frontierCacheTransition{objectId: objectId, before: beforeStamp, after: st}, setToSlice(st.frontier), true)
		return MarkResult{Frontier: setToSlice(st.frontier)}, nil
	}
	if stateSeq == 0 {
		if e.seq == nil {
			return MarkResult{}, errors.New("readstate: no seq allocator")
		}
		var err error
		if stateSeq, err = e.seq(ctx); err != nil {
			return MarkResult{}, err
		}
	}
	if stateSeq > st.stateSeq {
		st.stateSeq = stateSeq
	}
	compacted := len(st.frontier) > maxFrontierSize
	if err := e.compactFrontier(ctx, objectId, st); err != nil {
		return MarkResult{}, err
	}
	if err := e.persistState(ctx, objectId, st); err != nil {
		return MarkResult{}, err
	}
	e.recordFrontierAdvance(frontierCacheTransition{
		objectId:  objectId,
		before:    beforeStamp,
		after:     st,
		compacted: compacted,
	}, setToSlice(st.frontier), true)
	return MarkResult{Frontier: setToSlice(st.frontier), Pending: pending, StateSeq: st.stateSeq}, nil
}

// maxFrontierSize caps the persisted (and published) frontier. Growth
// comes from merging other devices' independently-reduced frontiers;
// members accumulate because reduction only fires via covered rows.
const maxFrontierSize = 64

// compactFrontier drops the oldest members (smallest local versionId,
// resolved via the gap resolver; unresolvable members drop first) when
// the frontier exceeds the cap. Locally safe: membership is only a
// classify shortcut and a walk stop — coverage of applied changes is
// the watermark's job. The published-coverage trade-off: a dropped
// member that was NOT an ancestor of the remaining set shrinks what
// other devices mark read, costing them a bounded re-read, never
// corruption; oldest-first makes that case rare. Only a cold space
// is an error: with the resolver silent, every member would rank as
// unresolvable and the drop would be arbitrary.
func (e *Engine) compactFrontier(ctx context.Context, objectId string, st *objState) error {
	if len(st.frontier) <= maxFrontierSize {
		return nil
	}
	type member struct{ id, v string }
	members := make([]member, 0, len(st.frontier))
	for id := range st.frontier {
		_, v, ok, err := e.resolveGap(ctx, objectId, id)
		if errors.Is(err, ErrSpaceNotResident) {
			return err
		}
		if err != nil || !ok {
			v = ""
		}
		members = append(members, member{id: id, v: v})
	}
	slices.SortFunc(members, func(a, b member) int { return cmp.Compare(a.v, b.v) })
	for _, m := range members[:len(members)-maxFrontierSize] {
		delete(st.frontier, m.id)
	}
	return nil
}

func (e *Engine) resolveGap(ctx context.Context, objectId, changeId string) ([]string, string, bool, error) {
	if e.resolve == nil {
		return nil, "", false, nil
	}
	return e.resolve(ctx, objectId, changeId)
}

// MarkReadUpTo covers every unread change with versionId <= upTo
// ("" = everything). Range coverage needs no ancestry walk.
func (e *Engine) MarkReadUpTo(ctx context.Context, objectId, upTo string) (MarkResult, error) {
	res, _, err := e.MarkReadUpToChunk(ctx, objectId, upTo, 0)
	return res, err
}

// MarkReadUpToChunk is MarkReadUpTo bounded to at most maxEntries
// covered entries (0 = unbounded); done=false means more remain below
// upTo. Covering a versionId prefix is a valid frontier advance
// (forward-only marking), so a caller can commit each chunk in its own
// tx and a crash mid-way just resumes — the huge-ReadAll path uses
// this to keep transactions bounded.
func (e *Engine) MarkReadUpToChunk(ctx context.Context, objectId, upTo string, maxEntries int) (MarkResult, bool, error) {
	if err := e.ready(); err != nil {
		return MarkResult{}, true, err
	}
	st, err := e.loadState(ctx, objectId)
	if err != nil {
		return MarkResult{}, true, err
	}
	beforeStamp := makeStateStamp(st)
	covered, err := e.loadEntries(ctx, objectId, upTo)
	if err != nil {
		return MarkResult{}, true, err
	}
	done := true
	if maxEntries > 0 && len(covered) > maxEntries {
		covered = covered[:maxEntries]
		done = false
	}
	if len(covered) == 0 {
		return MarkResult{Frontier: setToSlice(st.frontier)}, true, nil
	}

	// Frontier additions: covered ids not referenced as prevIds by
	// other covered rows (the maxima of the covered subgraph). Old
	// members referenced as prevIds of covered rows are redundant.
	inPrev := map[string]struct{}{}
	for _, en := range covered {
		for _, p := range en.PrevIds {
			inPrev[p] = struct{}{}
			delete(st.frontier, p)
		}
	}
	for _, en := range covered {
		if _, ok := inPrev[en.ChangeId]; !ok {
			st.frontier[en.ChangeId] = struct{}{}
		}
	}

	if err = e.removeEntries(ctx, st, covered); err != nil {
		return MarkResult{}, done, err
	}
	if e.seq == nil {
		return MarkResult{}, done, errors.New("readstate: no seq allocator")
	}
	stateSeq, err := e.seq(ctx)
	if err != nil {
		return MarkResult{}, done, err
	}
	if stateSeq > st.stateSeq {
		st.stateSeq = stateSeq
	}
	compacted := len(st.frontier) > maxFrontierSize
	if err = e.compactFrontier(ctx, objectId, st); err != nil {
		return MarkResult{}, done, err
	}
	if err = e.persistState(ctx, objectId, st); err != nil {
		return MarkResult{}, done, err
	}
	var sweptHeads []string
	if done && upTo == "" {
		sweptHeads = setToSlice(st.frontier)
	}
	e.recordFrontierAdvance(frontierCacheTransition{
		objectId:  objectId,
		before:    beforeStamp,
		after:     st,
		compacted: compacted,
	}, sweptHeads, done && upTo == "")
	return MarkResult{Removed: covered, Frontier: setToSlice(st.frontier), StateSeq: st.stateSeq}, done, nil
}

// MergeHeads applies another device's published frontier. Identical
// semantics to MarkRead: known ids cover their ancestry, unknown ids
// park as pending heads.
func (e *Engine) MergeHeads(ctx context.Context, objectId string, heads []string) (MarkResult, error) {
	return e.MarkRead(ctx, objectId, heads)
}

// ClearRecords drops deleted records from unread entries: an entry
// referencing only deleted records is removed (counters and feed
// updated); an entry also touching surviving records just sheds the
// deleted ids. It reaches the entries of c.Dataset, of every dataset when
// that is empty, whatever their version.
func (e *Engine) ClearRecords(ctx context.Context, c Cleared, stateSeq uint64) error {
	c.Before = ""
	return e.clearRecords(ctx, c, stateSeq)
}

// ClearRecordsBefore is ClearRecords for a delete that applies again: it
// reaches only the entries of c.Dataset made by changes older than
// c.Before.
func (e *Engine) ClearRecordsBefore(ctx context.Context, c Cleared, stateSeq uint64) error {
	if c.Before == "" {
		return nil
	}
	return e.clearRecords(ctx, c, stateSeq)
}

func (e *Engine) clearRecords(ctx context.Context, c Cleared, stateSeq uint64) (err error) {
	if err = e.ready(); err != nil {
		return err
	}
	objectId := c.ObjectId
	deleted := map[string]struct{}{}
	for _, id := range c.RecordIds {
		deleted[id] = struct{}{}
	}
	entries, err := e.loadEntries(ctx, objectId, c.Before)
	if err != nil {
		return err
	}
	st, err := e.loadState(ctx, objectId)
	if err != nil {
		return err
	}
	beforeClear := makeStateStamp(st)
	dirty := false
	for _, en := range entries {
		if c.Dataset != "" && en.Dataset != c.Dataset {
			continue
		}
		if c.Before != "" && en.VersionId >= c.Before {
			continue
		}
		if c.By != "" && en.ChangeId == c.By {
			continue
		}
		var kept []string
		for _, r := range en.RecordIds {
			if _, gone := deleted[r]; !gone {
				kept = append(kept, r)
			}
		}
		if len(kept) == len(en.RecordIds) {
			continue
		}
		dirty = true
		if len(kept) == 0 {
			if err = e.removeEntries(ctx, st, []Entry{en}); err != nil {
				return err
			}
			continue
		}
		keptCopy := kept
		mod := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
			v.Set(fRecords, stringsValue(a, keptCopy))
			return v, true, nil
		})
		if _, err = e.unread.UpsertId(ctx, unreadRowId(en.ObjectId, en.ChangeId), mod); err != nil {
			return err
		}
	}
	if !dirty {
		return nil
	}
	if stateSeq == 0 {
		if e.seq == nil {
			return errors.New("readstate: no seq allocator")
		}
		if stateSeq, err = e.seq(ctx); err != nil {
			return err
		}
	}
	if stateSeq > st.stateSeq {
		st.stateSeq = stateSeq
	}
	if err = e.persistState(ctx, objectId, st); err != nil {
		return err
	}
	e.syncStateStamp(objectId, beforeClear, st)
	return nil
}

// UnreadEntries returns the object's current unread set, ascending by versionId.
func (e *Engine) UnreadEntries(ctx context.Context, objectId string) ([]Entry, uint64, error) {
	if err := e.ready(); err != nil {
		return nil, 0, err
	}
	st, err := e.loadState(ctx, objectId)
	if err != nil {
		return nil, 0, err
	}
	entries, err := e.loadEntries(ctx, objectId, "")
	if err != nil {
		return nil, 0, err
	}
	return entries, st.stateSeq, nil
}

// Counts returns the per-tag unread counters for an object.
func (e *Engine) Counts(ctx context.Context, objectId string) (map[string]int, error) {
	if err := e.ready(); err != nil {
		return nil, err
	}
	st, err := e.loadState(ctx, objectId)
	if err != nil {
		return nil, err
	}
	return st.counters, nil
}

// Frontier returns the object's current seen-heads frontier and
// pending remote heads.
func (e *Engine) Frontier(ctx context.Context, objectId string) (heads, pending []string, err error) {
	if err = e.ready(); err != nil {
		return nil, nil, err
	}
	st, err := e.loadState(ctx, objectId)
	if err != nil {
		return nil, nil, err
	}
	return setToSlice(st.frontier), setToSlice(st.pending), nil
}

// ChangedSince returns objects whose read state advanced past since,
// ascending by stateSeq, capped at limit (0 = no cap). One element per
// object (this reads the per-object state rows, not a log): the
// consumer re-pulls UnreadEntries for each dirty object and diffs
// against what it holds. Page by passing the last StateSeq back.
func (e *Engine) ChangedSince(ctx context.Context, since uint64, limit int) ([]ObjectState, error) {
	if err := e.ready(); err != nil {
		return nil, err
	}
	if since >= uint64(math.MaxInt) {
		return nil, nil
	}
	filter := query.And{
		query.Key{Path: []string{fSpace}, Filter: query.NewComp(query.CompOpEq, e.spaceId)},
		query.Key{Path: []string{fStateSeq}, Filter: query.NewComp(query.CompOpGt, int(since))},
	}
	q := e.state.Find(filter).Sort(fSpace, fStateSeq)
	if limit > 0 {
		q = q.Limit(uint(limit))
	}
	it, err := q.Iter(ctx)
	if err != nil {
		return nil, err
	}
	defer it.Close()
	var out []ObjectState
	for it.Next() {
		doc, err := it.Doc()
		if err != nil {
			return nil, err
		}
		v := doc.Value()
		out = append(out, ObjectState{
			ObjectId: string(v.GetStringBytes("id")),
			StateSeq: uint64(v.GetInt(fStateSeq)),
		})
	}
	if err := it.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// UnreadSince returns the space's unread entries whose stateSeq exceeds
// since, ascending by stateSeq, capped at limit (0 = no cap). Each entry
// has its own stateSeq, so paging on the last one skips nothing.
func (e *Engine) UnreadSince(ctx context.Context, since uint64, limit int) ([]Entry, error) {
	if err := e.ready(); err != nil {
		return nil, err
	}
	if since >= uint64(math.MaxInt) {
		return nil, nil
	}
	it, err := e.unreadSinceQuery(since, limit).Iter(ctx)
	if err != nil {
		return nil, err
	}
	defer it.Close()
	var out []Entry
	for it.Next() {
		doc, err := it.Doc()
		if err != nil {
			return nil, err
		}
		out = append(out, entryFromDoc(doc.Value()))
	}
	if err := it.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (e *Engine) unreadSinceQuery(since uint64, limit int) anystore.Query {
	filter := query.And{
		query.Key{Path: []string{fSpace}, Filter: query.NewComp(query.CompOpEq, e.spaceId)},
		query.Key{Path: []string{fStateSeq}, Filter: query.NewComp(query.CompOpGt, int(since))},
	}
	q := e.unread.Find(filter).Sort(fSpace, fStateSeq)
	if limit > 0 {
		q = q.Limit(uint(limit))
	}
	return q
}

// MaxStateSeq returns the highest stateSeq persisted for spaceId, 0
// when the space has no read-state rows (or the table does not exist
// yet). Read marks mint their stateSeq from the space's apply-sequence
// allocator and persist it only here, so the allocator's seed takes
// this into account next to the objects' apply watermarks.
func MaxStateSeq(ctx context.Context, db anystore.DB, spaceId string) (uint64, error) {
	coll, err := db.OpenCollection(ctx, StateCollectionName)
	if err != nil {
		if errors.Is(err, anystore.ErrCollectionNotFound) {
			return 0, nil
		}
		return 0, err
	}
	filter := query.Key{Path: []string{fSpace}, Filter: query.NewComp(query.CompOpEq, spaceId)}
	it, err := coll.Find(filter).Sort("-" + fStateSeq).Limit(1).Iter(ctx)
	if err != nil {
		return 0, err
	}
	defer it.Close()
	if !it.Next() {
		return 0, it.Err()
	}
	doc, err := it.Doc()
	if err != nil {
		return 0, err
	}
	return uint64(doc.Value().GetInt(fStateSeq)), nil
}

// SubscribeState registers a best-effort ping fired after a committed
// read-state change (new unread, mark, merge). cb runs synchronously
// on the notifying path — keep it small. Cancel is idempotent. A
// dropped ping is recovered by pulling ChangedSince from the
// consumer's cursor.
func (e *Engine) SubscribeState(cb func(objectId string, stateSeq uint64)) (cancel func()) {
	if cb == nil {
		return func() {}
	}
	return e.subs.Add(func(p statePing) { cb(p.objectId, p.stateSeq) })
}

// statePing is the subs event payload.
type statePing struct {
	objectId string
	stateSeq uint64
}

// NotifyState fires the subscribed pings. Call AFTER the tx that
// produced stateSeq committed.
func (e *Engine) NotifyState(objectId string, stateSeq uint64) {
	e.subs.Dispatch(statePing{objectId: objectId, stateSeq: stateSeq})
}

// Seeded reports whether first-sight seeding already ran for the
// object. Durable: only SeedFrontier sets it, in the same tx as the
// seed itself, so the answer survives crashes on either side.
func (e *Engine) Seeded(ctx context.Context, objectId string) (bool, error) {
	if err := e.ready(); err != nil {
		return false, err
	}
	st, err := e.loadState(ctx, objectId)
	if err != nil {
		return false, err
	}
	return st.seeded, nil
}

// MarkSeeded records first-sight seeding as done WITHOUT touching
// entries or frontier — the consult-KV seed path uses it: the
// account's published frontiers, merged separately in the same tx,
// are the real seed. Idempotent.
func (e *Engine) MarkSeeded(ctx context.Context, objectId string) error {
	if err := e.ready(); err != nil {
		return err
	}
	st, err := e.loadState(ctx, objectId)
	if err != nil {
		return err
	}
	if st.seeded {
		return nil
	}
	beforeStamp := makeStateStamp(st)
	st.seeded = true
	if err := e.persistState(ctx, objectId, st); err != nil {
		return err
	}
	e.syncStateStamp(objectId, beforeStamp, st)
	return nil
}

// SeedFrontier performs first-sight seeding: sets the frontier to the
// given heads (everything at or behind them is read), drops any
// unread entries that slipped in around the restore (their became-
// read transitions surface on the feed), preserves pending remote
// heads, and records the seed durably — all in the caller's tx.
// Idempotent: a second call on a seeded object is a no-op. Returns
// whether the seed ran.
func (e *Engine) SeedFrontier(ctx context.Context, objectId string, heads []string) (bool, error) {
	if err := e.ready(); err != nil {
		return false, err
	}
	st, err := e.loadState(ctx, objectId)
	if err != nil {
		return false, err
	}
	if st.seeded {
		return false, nil
	}
	beforeSeed := makeStateStamp(st)
	entries, err := e.loadEntries(ctx, objectId, "")
	if err != nil {
		return false, err
	}
	if err = e.removeEntries(ctx, st, entries); err != nil {
		return false, err
	}
	st.frontier = map[string]struct{}{}
	for _, h := range heads {
		st.frontier[h] = struct{}{}
	}
	st.seeded = true
	// Bump the dirty-feed watermark only when the seed actually flipped
	// entries — seeding an untouched object is not consumer-visible.
	if len(entries) > 0 {
		if e.seq == nil {
			return false, errors.New("readstate: no seq allocator")
		}
		stateSeq, serr := e.seq(ctx)
		if serr != nil {
			return false, serr
		}
		if stateSeq > st.stateSeq {
			st.stateSeq = stateSeq
		}
	}
	if err = e.persistState(ctx, objectId, st); err != nil {
		return false, err
	}
	e.recordFrontierAdvance(frontierCacheTransition{
		objectId:  objectId,
		before:    beforeSeed,
		after:     st,
		compacted: true,
	}, setToSlice(st.frontier), true)
	return true, nil
}

// WriteTx runs fn inside a write transaction on the engine's DB —
// the tx opener for callers outside the apply path (marks, merges,
// reconcile). fn's error rolls the tx back and is returned.
//
// A gap walk may need the space, and loading one can wait on an
// unreachable sync node. When fn fails with ErrSpaceNotResident the
// tx is rolled back, the Loader runs with the write lock released,
// and fn reruns once in a fresh tx. ctx must not carry a write tx:
// Close waits for the txs in flight.
func (e *Engine) WriteTx(ctx context.Context, fn func(txCtx context.Context) error) error {
	err := e.writeTx(ctx, fn)
	if e.load == nil || !errors.Is(err, ErrSpaceNotResident) || e.isClosed() {
		return err
	}
	if err = e.load(ctx); err != nil {
		return err
	}
	return e.writeTx(ctx, fn)
}

func (e *Engine) writeTx(ctx context.Context, fn func(txCtx context.Context) error) error {
	e.closeMu.RLock()
	defer e.closeMu.RUnlock()
	if e.closed {
		return ErrSpaceNotResident
	}
	tx, err := e.db.WriteTx(ctx)
	if err != nil {
		return err
	}
	if err = fn(tx.Context()); err != nil {
		e.ClearCache()
		_ = tx.Rollback()
		return err
	}
	if err = tx.Commit(); err != nil {
		e.ClearCache()
		return err
	}
	return nil
}

func setToSlice(set map[string]struct{}) []string {
	if len(set) == 0 {
		return nil
	}
	out := make([]string, 0, len(set))
	for s := range set {
		out = append(out, s)
	}
	return out
}
