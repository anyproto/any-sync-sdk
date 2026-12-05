package readstate

// Bounded per-object frontier caches: `swept` records frontier heads proven
// to have no unread ancestors below them, and `closures` progressively caches
// resolved ancestor IDs ordered by monotonic versionId upper bounds (`upperV`).
// Every entry carries a `stateStamp` validated against `_read_state` on load
// and mutation so rolled-back transactions self-invalidate; `cacheMu` is
// released around `resolveGap` I/O and re-validated on re-entry.

import (
	"container/heap"
	"context"
	"errors"
	"slices"
)

const (
	maxCachedObjects = 64
	// maxObjectClosureNodes caps one object's cached ancestor set; deeper walks fall back to stateless traversal from cl.inFringe.
	maxObjectClosureNodes = 128_000
	maxCachedNodes        = 4 * maxObjectClosureNodes
)

type fringeItem struct {
	id     string
	upperV string
}

type fringeHeap []fringeItem

func (h fringeHeap) Len() int           { return len(h) }
func (h fringeHeap) Less(i, j int) bool { return h[i].upperV > h[j].upperV }
func (h fringeHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }

func (h *fringeHeap) Push(x any) {
	*h = append(*h, x.(fringeItem))
}

func (h *fringeHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

type stateStamp struct {
	stateSeq  uint64
	unreadSum int
	seeded    bool
	heads     map[string]struct{}
	pending   map[string]struct{}
}

func makeStateStamp(st *objState) stateStamp {
	sum := 0
	for _, c := range st.counters {
		sum += c
	}
	heads := make(map[string]struct{}, len(st.frontier))
	for h := range st.frontier {
		heads[h] = struct{}{}
	}
	pending := make(map[string]struct{}, len(st.pending))
	for p := range st.pending {
		pending[p] = struct{}{}
	}
	return stateStamp{
		stateSeq:  st.stateSeq,
		unreadSum: sum,
		seeded:    st.seeded,
		heads:     heads,
		pending:   pending,
	}
}

func (s stateStamp) matches(st *objState) bool {
	if s.stateSeq != st.stateSeq || s.seeded != st.seeded {
		return false
	}
	sum := 0
	for _, c := range st.counters {
		sum += c
	}
	if s.unreadSum != sum {
		return false
	}
	return sameStringSet(s.heads, st.frontier) && sameStringSet(s.pending, st.pending)
}

type expItem struct {
	id     string
	sortV  string
	upperV string
}

type expMinHeap []expItem

func (h expMinHeap) Len() int           { return len(h) }
func (h expMinHeap) Less(i, j int) bool { return h[i].sortV < h[j].sortV }
func (h expMinHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }

func (h *expMinHeap) Push(x any) {
	*h = append(*h, x.(expItem))
}

func (h *expMinHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

func uniqueParents(ss []string) []string {
	switch len(ss) {
	case 0, 1:
		return ss
	case 2:
		if ss[0] == ss[1] {
			return ss[:1]
		}
		return ss
	default:
		cp := slices.Clone(ss)
		slices.Sort(cp)
		return slices.Compact(cp)
	}
}

type frontierClosure struct {
	stateStamp
	ancestors map[string]struct{}
	expanded  map[string]struct{}
	inFringe  map[string]string
	fringe    fringeHeap
	expHeap   expMinHeap
	parents   map[string][]string
	childRefs map[string]int
	orphans   map[string]struct{}
	mutGen    uint64
	walking   int
}

func (cl *frontierClosure) recordSupersededHeadsLocked(before map[string]struct{}, after map[string]struct{}) {
	for h := range before {
		if _, still := after[h]; still {
			continue
		}
		if _, exp := cl.expanded[h]; !exp && cl.childRefs[h] == 0 {
			cl.orphans[h] = struct{}{}
		}
	}
}

func (cl *frontierClosure) trimToCapLocked(target int, cachedNodes *int) bool {
	if target < 1 {
		target = 1
	}
	if len(cl.ancestors) <= target {
		return true
	}
	trimmed := false
	for id := range cl.orphans {
		if len(cl.ancestors) <= target {
			break
		}
		delete(cl.orphans, id)
		if _, inAnc := cl.ancestors[id]; !inAnc {
			continue
		}
		if _, isExp := cl.expanded[id]; isExp {
			continue
		}
		if _, isHead := cl.heads[id]; isHead || cl.childRefs[id] > 0 {
			continue
		}
		delete(cl.ancestors, id)
		delete(cl.inFringe, id)
		*cachedNodes--
		trimmed = true
	}
	for len(cl.ancestors) > target && len(cl.expHeap) > 0 {
		exp := heap.Pop(&cl.expHeap).(expItem)
		if _, ok := cl.expanded[exp.id]; !ok {
			continue
		}
		delete(cl.expanded, exp.id)
		ps := cl.parents[exp.id]
		delete(cl.parents, exp.id)
		if _, isHead := cl.heads[exp.id]; isHead {
			cl.inFringe[exp.id] = "\xff"
		} else if cl.childRefs[exp.id] == 0 {
			if _, inAnc := cl.ancestors[exp.id]; inAnc {
				delete(cl.ancestors, exp.id)
				*cachedNodes--
			}
			delete(cl.inFringe, exp.id)
			delete(cl.orphans, exp.id)
		} else {
			cl.inFringe[exp.id] = exp.upperV
		}
		for _, p := range ps {
			rc := cl.childRefs[p] - 1
			if rc > 0 {
				cl.childRefs[p] = rc
				continue
			}
			delete(cl.childRefs, p)
			if _, isExp := cl.expanded[p]; isExp {
				continue
			}
			if _, isHead := cl.heads[p]; isHead {
				continue
			}
			if len(cl.ancestors) > target {
				if _, inAnc := cl.ancestors[p]; inAnc {
					delete(cl.ancestors, p)
					*cachedNodes--
				}
				delete(cl.inFringe, p)
				delete(cl.orphans, p)
			} else {
				cl.orphans[p] = struct{}{}
			}
		}
		trimmed = true
	}
	if len(cl.ancestors) > target {
		*cachedNodes -= len(cl.ancestors)
		return false
	}
	if trimmed {
		cl.fringe = cl.fringe[:0]
		for id, u := range cl.inFringe {
			cl.fringe = append(cl.fringe, fringeItem{id: id, upperV: u})
		}
		heap.Init(&cl.fringe)
	}
	return true
}

func (cl *frontierClosure) pushFringe(id, upperV string) {
	if _, done := cl.expanded[id]; done {
		return
	}
	if cur, ok := cl.inFringe[id]; ok && cur >= upperV {
		return
	}
	cl.inFringe[id] = upperV
	heap.Push(&cl.fringe, fringeItem{id: id, upperV: upperV})
}

// EvictCache drops cached frontier sweep and ancestor closure state for objectId.
func (e *Engine) EvictCache(objectId string) {
	e.cacheMu.Lock()
	defer e.cacheMu.Unlock()
	e.deleteCacheObjectLocked(objectId)
}

// ClearCache drops all cached frontier state for this engine.
func (e *Engine) ClearCache() {
	e.cacheMu.Lock()
	defer e.cacheMu.Unlock()
	e.swept = nil
	e.sweptStamps = nil
	e.closures = nil
	e.cacheOrder = nil
	e.cachedNodes = 0
}

func (e *Engine) touchCacheObjectLocked(objectId string) {
	if idx := slices.Index(e.cacheOrder, objectId); idx >= 0 {
		if idx == len(e.cacheOrder)-1 {
			return
		}
		e.cacheOrder = append(e.cacheOrder[:idx], e.cacheOrder[idx+1:]...)
	}
	e.cacheOrder = append(e.cacheOrder, objectId)
	for len(e.cacheOrder) > maxCachedObjects {
		victim := e.cacheOrder[0]
		if victim == objectId && len(e.cacheOrder) > 1 {
			victim = e.cacheOrder[1]
		}
		e.deleteCacheObjectLocked(victim)
	}
}

func (e *Engine) deleteCacheObjectLocked(objectId string) {
	if e.swept != nil {
		delete(e.swept, objectId)
	}
	if e.sweptStamps != nil {
		delete(e.sweptStamps, objectId)
	}
	if e.closures != nil {
		if cl, ok := e.closures[objectId]; ok {
			e.cachedNodes -= len(cl.ancestors)
			delete(e.closures, objectId)
		}
	}
	if idx := slices.Index(e.cacheOrder, objectId); idx >= 0 {
		e.cacheOrder = append(e.cacheOrder[:idx], e.cacheOrder[idx+1:]...)
	}
}

func (e *Engine) pruneCacheOrderIfEmptyLocked(objectId string) {
	if len(e.swept[objectId]) > 0 {
		return
	}
	if _, ok := e.closures[objectId]; ok {
		return
	}
	if idx := slices.Index(e.cacheOrder, objectId); idx >= 0 {
		e.cacheOrder = append(e.cacheOrder[:idx], e.cacheOrder[idx+1:]...)
	}
}

func (e *Engine) enforceClosureCapLocked(keepObjectId string) {
	for e.cachedNodes > maxCachedNodes && len(e.closures) > 1 {
		evicted := false
		for _, id := range e.cacheOrder {
			if id == keepObjectId {
				continue
			}
			if cl, ok := e.closures[id]; ok {
				e.cachedNodes -= len(cl.ancestors)
				delete(e.closures, id)
				e.pruneCacheOrderIfEmptyLocked(id)
				evicted = true
				break
			}
		}
		if !evicted {
			break
		}
	}
}

func (e *Engine) validateCacheOnLoad(objectId string, st *objState) {
	e.cacheMu.Lock()
	defer e.cacheMu.Unlock()
	if e.swept != nil {
		if _, ok := e.swept[objectId]; ok {
			stamp, hasStamp := e.sweptStamps[objectId]
			if !hasStamp || !stamp.matches(st) {
				delete(e.swept, objectId)
				delete(e.sweptStamps, objectId)
				e.pruneCacheOrderIfEmptyLocked(objectId)
			}
		}
	}
}

func (e *Engine) validSweptLocked(objectId string, st *objState) map[string]struct{} {
	if e.swept == nil {
		return nil
	}
	swept, ok := e.swept[objectId]
	if !ok {
		return nil
	}
	if st != nil {
		stamp, hasStamp := e.sweptStamps[objectId]
		if !hasStamp || !stamp.matches(st) {
			delete(e.swept, objectId)
			delete(e.sweptStamps, objectId)
			e.pruneCacheOrderIfEmptyLocked(objectId)
			return nil
		}
	}
	return swept
}

func (e *Engine) isFrontierSwept(objectId string, frontier map[string]struct{}, changeId string) bool {
	if _, ok := frontier[changeId]; !ok {
		return false
	}
	e.cacheMu.Lock()
	defer e.cacheMu.Unlock()
	swept, ok := e.swept[objectId]
	if !ok {
		return false
	}
	if stamp, hasStamp := e.sweptStamps[objectId]; !hasStamp || !sameStringSet(stamp.heads, frontier) {
		return false
	}
	_, hit := swept[changeId]
	return hit
}

func (e *Engine) isStateFrontierSwept(objectId string, st *objState, changeId string) bool {
	if _, ok := st.frontier[changeId]; !ok {
		return false
	}
	e.cacheMu.Lock()
	defer e.cacheMu.Unlock()
	swept := e.validSweptLocked(objectId, st)
	_, ok := swept[changeId]
	return ok
}

func (e *Engine) allStateFrontierSwept(objectId string, st *objState, changeIds []string) bool {
	if len(changeIds) == 0 {
		return true
	}
	e.cacheMu.Lock()
	defer e.cacheMu.Unlock()
	swept := e.validSweptLocked(objectId, st)
	if len(swept) == 0 {
		return false
	}
	for _, id := range changeIds {
		if _, inF := st.frontier[id]; !inF {
			return false
		}
		if _, ok := swept[id]; !ok {
			return false
		}
	}
	return true
}

type frontierCacheTransition struct {
	objectId  string
	before    stateStamp
	after     *objState
	compacted bool
}

func (e *Engine) recordFrontierAdvance(tr frontierCacheTransition, sweptHeads []string, walkComplete bool) {
	e.cacheMu.Lock()
	defer e.cacheMu.Unlock()

	var prevSwept map[string]struct{}
	if prev, ok := e.swept[tr.objectId]; ok {
		if stamp, hasStamp := e.sweptStamps[tr.objectId]; hasStamp && stamp.matchesStateStamp(tr.before) {
			prevSwept = prev
		}
	}
	nextSwept := make(map[string]struct{}, len(tr.after.frontier))
	for id := range prevSwept {
		if _, inF := tr.after.frontier[id]; inF {
			nextSwept[id] = struct{}{}
		}
	}
	if walkComplete {
		for _, id := range sweptHeads {
			if _, inF := tr.after.frontier[id]; inF {
				nextSwept[id] = struct{}{}
			}
		}
	}
	if len(nextSwept) == 0 {
		if e.swept != nil {
			delete(e.swept, tr.objectId)
		}
		if e.sweptStamps != nil {
			delete(e.sweptStamps, tr.objectId)
		}
	} else {
		if e.swept == nil {
			e.swept = make(map[string]map[string]struct{})
		}
		if e.sweptStamps == nil {
			e.sweptStamps = make(map[string]stateStamp)
		}
		e.swept[tr.objectId] = nextSwept
		e.sweptStamps[tr.objectId] = makeStateStamp(tr.after)
		e.touchCacheObjectLocked(tr.objectId)
	}

	if cl, ok := e.closures[tr.objectId]; ok {
		if tr.compacted || cl.walking > 0 || !cl.stateStamp.matchesStateStamp(tr.before) {
			e.cachedNodes -= len(cl.ancestors)
			delete(e.closures, tr.objectId)
			e.pruneCacheOrderIfEmptyLocked(tr.objectId)
			return
		}
		cl.mutGen++
		cl.recordSupersededHeadsLocked(tr.before.heads, tr.after.frontier)
		cl.stateStamp = makeStateStamp(tr.after)
		unexpandedHeads := 0
		for h := range tr.after.frontier {
			delete(cl.orphans, h)
			if _, known := cl.ancestors[h]; !known {
				cl.ancestors[h] = struct{}{}
				e.cachedNodes++
			}
			if _, exp := cl.expanded[h]; !exp {
				unexpandedHeads++
			}
			cl.pushFringe(h, "\xff")
		}
		if !cl.trimToCapLocked(maxObjectClosureNodes-unexpandedHeads, &e.cachedNodes) {
			delete(e.closures, tr.objectId)
			e.pruneCacheOrderIfEmptyLocked(tr.objectId)
			return
		}
		e.touchCacheObjectLocked(tr.objectId)
		e.enforceClosureCapLocked(tr.objectId)
		return
	}
	e.pruneCacheOrderIfEmptyLocked(tr.objectId)
}

func (s stateStamp) matchesStateStamp(other stateStamp) bool {
	return s.stateSeq == other.stateSeq &&
		s.unreadSum == other.unreadSum &&
		s.seeded == other.seeded &&
		sameStringSet(s.heads, other.heads) &&
		sameStringSet(s.pending, other.pending)
}

func (e *Engine) syncStateStamp(objectId string, before stateStamp, after *objState) {
	e.cacheMu.Lock()
	defer e.cacheMu.Unlock()
	nextStamp := makeStateStamp(after)
	dropped := false
	if _, ok := e.swept[objectId]; ok {
		stamp, hasStamp := e.sweptStamps[objectId]
		if hasStamp && stamp.matchesStateStamp(before) && sameStringSet(before.heads, after.frontier) {
			e.sweptStamps[objectId] = nextStamp
		} else {
			delete(e.swept, objectId)
			delete(e.sweptStamps, objectId)
			dropped = true
		}
	}
	if cl, ok := e.closures[objectId]; ok {
		if cl.stateStamp.matchesStateStamp(before) && sameStringSet(before.heads, after.frontier) {
			cl.stateStamp = nextStamp
		} else {
			e.cachedNodes -= len(cl.ancestors)
			delete(e.closures, objectId)
			dropped = true
		}
	}
	if dropped {
		e.pruneCacheOrderIfEmptyLocked(objectId)
	}
}

func (e *Engine) advanceSelfFrontierCache(tr frontierCacheTransition, newHead string, prevIds []string) {
	e.cacheMu.Lock()
	defer e.cacheMu.Unlock()
	if prevSwept, ok := e.swept[tr.objectId]; ok {
		stamp, hasStamp := e.sweptStamps[tr.objectId]
		if !hasStamp || !stamp.matchesStateStamp(tr.before) {
			delete(e.swept, tr.objectId)
			delete(e.sweptStamps, tr.objectId)
		} else {
			allSwept := len(prevIds) > 0
			for _, p := range prevIds {
				if _, ok := prevSwept[p]; !ok {
					allSwept = false
					break
				}
			}
			next := make(map[string]struct{}, len(tr.after.frontier))
			for id := range prevSwept {
				if id == newHead {
					continue
				}
				if _, inF := tr.after.frontier[id]; inF {
					next[id] = struct{}{}
				}
			}
			if allSwept {
				if _, inF := tr.after.frontier[newHead]; inF {
					next[newHead] = struct{}{}
				}
			}
			if len(next) == 0 {
				delete(e.swept, tr.objectId)
				delete(e.sweptStamps, tr.objectId)
			} else {
				e.swept[tr.objectId] = next
				e.sweptStamps[tr.objectId] = makeStateStamp(tr.after)
				e.touchCacheObjectLocked(tr.objectId)
			}
		}
	}
	if cl, ok := e.closures[tr.objectId]; ok {
		if cl.walking > 0 || !cl.stateStamp.matchesStateStamp(tr.before) {
			e.cachedNodes -= len(cl.ancestors)
			delete(e.closures, tr.objectId)
			e.pruneCacheOrderIfEmptyLocked(tr.objectId)
			return
		}
		cl.mutGen++
		cl.recordSupersededHeadsLocked(tr.before.heads, tr.after.frontier)
		cl.stateStamp = makeStateStamp(tr.after)
		delete(cl.orphans, newHead)
		if _, exists := cl.ancestors[newHead]; !exists {
			cl.ancestors[newHead] = struct{}{}
			e.cachedNodes++
		}
		cl.pushFringe(newHead, "\xff")
		unexpandedHeads := 0
		for h := range tr.after.frontier {
			if _, exp := cl.expanded[h]; !exp {
				unexpandedHeads++
			}
		}
		if !cl.trimToCapLocked(maxObjectClosureNodes-unexpandedHeads, &e.cachedNodes) {
			delete(e.closures, tr.objectId)
			e.pruneCacheOrderIfEmptyLocked(tr.objectId)
			return
		}
		e.touchCacheObjectLocked(tr.objectId)
		e.enforceClosureCapLocked(tr.objectId)
		return
	}
	e.pruneCacheOrderIfEmptyLocked(tr.objectId)
}

func sameStringSet(a, b map[string]struct{}) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if _, ok := b[k]; !ok {
			return false
		}
	}
	return true
}

func (e *Engine) closureForLocked(objectId string, st *objState) *frontierClosure {
	if e.closures == nil {
		e.closures = make(map[string]*frontierClosure)
	}
	if cl, ok := e.closures[objectId]; ok && cl.stateStamp.matches(st) {
		e.touchCacheObjectLocked(objectId)
		return cl
	}
	if old, ok := e.closures[objectId]; ok {
		e.cachedNodes -= len(old.ancestors)
	}
	cl := &frontierClosure{
		stateStamp: makeStateStamp(st),
		ancestors:  make(map[string]struct{}, len(st.frontier)),
		expanded:   make(map[string]struct{}, len(st.frontier)),
		inFringe:   make(map[string]string, len(st.frontier)),
		fringe:     make(fringeHeap, 0, len(st.frontier)),
		parents:    make(map[string][]string),
		childRefs:  make(map[string]int),
		orphans:    make(map[string]struct{}),
	}
	for h := range st.frontier {
		cl.ancestors[h] = struct{}{}
		cl.inFringe[h] = "\xff"
		cl.fringe = append(cl.fringe, fringeItem{id: h, upperV: "\xff"})
	}
	heap.Init(&cl.fringe)
	e.closures[objectId] = cl
	e.cachedNodes += len(cl.ancestors)
	e.touchCacheObjectLocked(objectId)
	e.enforceClosureCapLocked(objectId)
	return cl
}

func (e *Engine) isCoveredByFrontier(ctx context.Context, t Track, st *objState) (covered bool, err error) {
	if e.resolve == nil || len(st.frontier) == 0 {
		return false, nil
	}
	allInPrev := true
	for h := range st.frontier {
		if h == t.ChangeId {
			return true, nil
		}
		if !slices.Contains(t.PrevIds, h) {
			allInPrev = false
		}
	}
	if allInPrev {
		return false, nil
	}
	if len(st.frontier) > maxObjectClosureNodes {
		return e.walkStatelessFrom(ctx, statelessWalk{
			track: t,
			seeds: setToSlice(st.frontier),
		})
	}

	e.cacheMu.Lock()
	cl := e.closureForLocked(t.ObjectId, st)
	if _, ok := cl.ancestors[t.ChangeId]; ok {
		e.enforceClosureCapLocked(t.ObjectId)
		e.cacheMu.Unlock()
		return true, nil
	}

	retryMissing := map[string]string{}
	recordMissing := func(id, upperV string) {
		if cur, ok := retryMissing[id]; !ok || upperV > cur {
			retryMissing[id] = upperV
		}
	}
	restoreMissingLocked := func(c *frontierClosure) {
		for id, upperV := range retryMissing {
			c.pushFringe(id, upperV)
		}
	}

	cl.walking++
	for len(cl.fringe) > 0 && (t.VersionId == "" || cl.fringe[0].upperV >= t.VersionId) {
		if len(cl.ancestors) >= maxObjectClosureNodes {
			restoreMissingLocked(cl)
			seeds := make([]string, 0, len(cl.inFringe))
			for id, upperV := range cl.inFringe {
				if t.VersionId == "" || upperV >= t.VersionId {
					seeds = append(seeds, id)
				}
			}
			if len(retryMissing) > 0 {
				delete(e.swept, t.ObjectId)
				delete(e.sweptStamps, t.ObjectId)
			}
			gen := cl.mutGen
			cl.walking--
			e.enforceClosureCapLocked(t.ObjectId)
			e.cacheMu.Unlock()
			return e.walkStatelessFrom(ctx, statelessWalk{
				track:      t,
				seeds:      seeds,
				cl:         cl,
				mutGen:     gen,
				sawMissing: len(retryMissing) > 0,
			})
		}

		item := heap.Pop(&cl.fringe).(fringeItem)
		curUpper, inFringe := cl.inFringe[item.id]
		if !inFringe || curUpper != item.upperV {
			continue
		}
		delete(cl.inFringe, item.id)
		if _, done := cl.expanded[item.id]; done {
			continue
		}
		if _, miss := retryMissing[item.id]; miss {
			recordMissing(item.id, item.upperV)
			continue
		}
		cl.mutGen++
		e.cacheMu.Unlock()

		prevIds, v, ok, rerr := e.resolveGap(ctx, t.ObjectId, item.id)

		e.cacheMu.Lock()
		if e.closures[t.ObjectId] != cl || !cl.stateStamp.matches(st) {
			cl.walking--
			incomplete := len(retryMissing) > 0
			e.cacheMu.Unlock()
			if rerr != nil {
				if errors.Is(rerr, ErrObjectDeleted) {
					return e.walkStatelessFrom(ctx, statelessWalk{
						track:      t,
						seeds:      setToSlice(st.frontier),
						sawMissing: true,
					})
				}
				return false, rerr
			}
			if ok && slices.Contains(prevIds, t.ChangeId) {
				return true, nil
			}
			return e.walkStatelessFrom(ctx, statelessWalk{
				track:      t,
				seeds:      setToSlice(st.frontier),
				sawMissing: incomplete || !ok,
			})
		}
		if rerr != nil {
			if errors.Is(rerr, ErrObjectDeleted) {
				recordMissing(item.id, item.upperV)
				continue
			}
			cl.mutGen++
			cl.pushFringe(item.id, item.upperV)
			restoreMissingLocked(cl)
			cl.walking--
			e.enforceClosureCapLocked(t.ObjectId)
			e.cacheMu.Unlock()
			return false, rerr
		}
		if !ok {
			recordMissing(item.id, item.upperV)
			continue
		}
		ps := uniqueParents(prevIds)
		newParents := 0
		for _, p := range ps {
			if _, exists := cl.ancestors[p]; !exists {
				newParents++
			}
		}
		if len(cl.ancestors)+newParents > maxObjectClosureNodes+maxFrontierSize {
			cl.mutGen++
			cl.pushFringe(item.id, item.upperV)
			restoreMissingLocked(cl)
			seeds := make([]string, 0, len(cl.inFringe))
			for id, upperV := range cl.inFringe {
				if t.VersionId == "" || upperV >= t.VersionId {
					seeds = append(seeds, id)
				}
			}
			if len(retryMissing) > 0 {
				delete(e.swept, t.ObjectId)
				delete(e.sweptStamps, t.ObjectId)
			}
			gen := cl.mutGen
			cl.walking--
			e.enforceClosureCapLocked(t.ObjectId)
			e.cacheMu.Unlock()
			return e.walkStatelessFrom(ctx, statelessWalk{
				track:      t,
				seeds:      seeds,
				cl:         cl,
				mutGen:     gen,
				sawMissing: len(retryMissing) > 0,
			})
		}
		cl.mutGen++
		cl.expanded[item.id] = struct{}{}
		delete(cl.orphans, item.id)
		cl.parents[item.id] = ps
		for _, p := range ps {
			cl.childRefs[p]++
			delete(cl.orphans, p)
			if _, exists := cl.ancestors[p]; !exists {
				cl.ancestors[p] = struct{}{}
				e.cachedNodes++
			}
			if _, miss := retryMissing[p]; miss {
				recordMissing(p, v)
				continue
			}
			cl.pushFringe(p, v)
		}
		heap.Push(&cl.expHeap, expItem{id: item.id, sortV: v, upperV: item.upperV})
		if _, hit := cl.ancestors[t.ChangeId]; hit {
			restoreMissingLocked(cl)
			cl.walking--
			e.enforceClosureCapLocked(t.ObjectId)
			e.cacheMu.Unlock()
			return true, nil
		}
	}
	_, covered = cl.ancestors[t.ChangeId]
	restoreMissingLocked(cl)
	cl.walking--
	if !covered && len(retryMissing) > 0 {
		delete(e.swept, t.ObjectId)
		delete(e.sweptStamps, t.ObjectId)
	}
	e.enforceClosureCapLocked(t.ObjectId)
	e.cacheMu.Unlock()
	return covered, nil
}

type statelessWalk struct {
	track      Track
	seeds      []string
	cl         *frontierClosure
	mutGen     uint64
	sawMissing bool
}

func (e *Engine) isClosureExpandedAt(objectId string, cl *frontierClosure, mutGen uint64, id string) bool {
	if cl == nil {
		return false
	}
	e.cacheMu.Lock()
	same := e.closures[objectId] == cl && cl.mutGen == mutGen
	var exp bool
	if same {
		_, exp = cl.expanded[id]
	}
	e.cacheMu.Unlock()
	return exp
}

func (e *Engine) walkStatelessFrom(ctx context.Context, w statelessWalk) (covered bool, err error) {
	t := w.track
	sawMissing := w.sawMissing
	if len(w.seeds) == 0 {
		if sawMissing {
			e.dropSwept(t.ObjectId)
		}
		return false, nil
	}
	stack := slices.Clone(w.seeds)
	visited := make(map[string]struct{}, len(stack))
	for len(stack) > 0 {
		id := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if id == t.ChangeId {
			return true, nil
		}
		if _, ok := visited[id]; ok {
			continue
		}
		visited[id] = struct{}{}
		prevIds, v, ok, rerr := e.resolveGap(ctx, t.ObjectId, id)
		if rerr != nil {
			if errors.Is(rerr, ErrObjectDeleted) {
				sawMissing = true
				continue
			}
			return false, rerr
		}
		if !ok {
			sawMissing = true
			continue
		}
		if t.VersionId != "" && v < t.VersionId {
			continue
		}
		for _, p := range prevIds {
			if p == t.ChangeId {
				return true, nil
			}
			if _, seen := visited[p]; seen {
				continue
			}
			if e.isClosureExpandedAt(t.ObjectId, w.cl, w.mutGen, p) {
				visited[p] = struct{}{}
				continue
			}
			stack = append(stack, p)
		}
	}
	if sawMissing {
		e.dropSwept(t.ObjectId)
	}
	return false, nil
}

func (e *Engine) dropSwept(objectId string) {
	e.cacheMu.Lock()
	defer e.cacheMu.Unlock()
	if e.swept != nil {
		delete(e.swept, objectId)
	}
	if e.sweptStamps != nil {
		delete(e.sweptStamps, objectId)
	}
	e.pruneCacheOrderIfEmptyLocked(objectId)
}
