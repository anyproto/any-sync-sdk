package readstate

// Bounded per-object frontier caches: `swept` records frontier heads proven
// to have no unread ancestors below them, and `closures` progressively caches
// resolved ancestor IDs ordered by monotonic versionId upper bounds (`upperV`).
// Every entry carries a `stateStamp` validated against `_read_state` on
// lookup and mutation so rolled-back transactions self-invalidate; `cacheMu`
// is released around `resolveGap` I/O and re-validated on re-entry.

import (
	"container/heap"
	"context"
	"errors"
	"slices"
)

const (
	maxCachedObjects = 64
	// maxObjectClosureNodes caps one object's cached ancestor set; frontier advances may use maxObjectClosureSlack before rebuilding.
	maxObjectClosureNodes = 128_000
	maxObjectClosureSlack = maxFrontierSize
	maxCachedNodes        = 4 * (maxObjectClosureNodes + maxObjectClosureSlack)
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

type frontierClosure struct {
	stateStamp
	ancestors map[string]struct{}
	expanded  map[string]struct{}
	inFringe  map[string]string
	fringe    fringeHeap
	floorV    string
	walking   int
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
		newHeads := 0
		for h := range tr.after.frontier {
			if _, known := cl.ancestors[h]; !known {
				newHeads++
			}
		}
		if tr.compacted || cl.walking > 0 || !cl.stateStamp.matchesStateStamp(tr.before) ||
			len(cl.ancestors)+newHeads > maxObjectClosureNodes+maxObjectClosureSlack {
			e.cachedNodes -= len(cl.ancestors)
			delete(e.closures, tr.objectId)
			e.pruneCacheOrderIfEmptyLocked(tr.objectId)
			return
		}
		cl.stateStamp = makeStateStamp(tr.after)
		for h := range tr.after.frontier {
			if _, known := cl.ancestors[h]; !known {
				cl.ancestors[h] = struct{}{}
				e.cachedNodes++
			}
			cl.pushFringe(h, "\xff")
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
		if cl.walking == 0 && cl.stateStamp.matchesStateStamp(before) && sameStringSet(before.heads, after.frontier) {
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
		newNodes := 0
		if _, exists := cl.ancestors[newHead]; !exists {
			newNodes = 1
		}
		if cl.walking > 0 || !cl.stateStamp.matchesStateStamp(tr.before) ||
			len(cl.ancestors)+newNodes > maxObjectClosureNodes+maxObjectClosureSlack {
			e.cachedNodes -= len(cl.ancestors)
			delete(e.closures, tr.objectId)
			e.pruneCacheOrderIfEmptyLocked(tr.objectId)
			return
		}
		cl.stateStamp = makeStateStamp(tr.after)
		if newNodes > 0 {
			cl.ancestors[newHead] = struct{}{}
			e.cachedNodes++
		}
		allPrevKnown := true
		for _, p := range prevIds {
			if _, known := cl.ancestors[p]; !known {
				allPrevKnown = false
				break
			}
		}
		if allPrevKnown {
			delete(cl.inFringe, newHead)
			cl.expanded[newHead] = struct{}{}
		} else {
			cl.pushFringe(newHead, "\xff")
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
		return e.walkStatelessFrom(ctx, t, setToSlice(st.frontier), false)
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
	bailStatelessLocked := func() (bool, error) {
		restoreMissingLocked(cl)
		if _, hit := cl.ancestors[t.ChangeId]; hit {
			cl.walking--
			e.enforceClosureCapLocked(t.ObjectId)
			e.cacheMu.Unlock()
			return true, nil
		}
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
		cl.walking--
		e.enforceClosureCapLocked(t.ObjectId)
		e.cacheMu.Unlock()
		return e.walkStatelessFrom(ctx, t, seeds, len(retryMissing) > 0)
	}

	cl.walking++
	for len(cl.fringe) > 0 && (t.VersionId == "" || cl.fringe[0].upperV >= t.VersionId) {
		if len(cl.ancestors) >= maxObjectClosureNodes {
			if cl.floorV == "" && cl.fringe[0].upperV != "\xff" {
				cl.floorV = cl.fringe[0].upperV
			}
			if cl.floorV != "" && cl.fringe[0].upperV <= cl.floorV {
				return bailStatelessLocked()
			}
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
		e.cacheMu.Unlock()

		prevIds, v, ok, rerr := e.resolveGap(ctx, t.ObjectId, item.id)

		e.cacheMu.Lock()
		if e.closures[t.ObjectId] != cl || !cl.stateStamp.matches(st) {
			cl.walking--
			if e.closures[t.ObjectId] == cl {
				e.cachedNodes -= len(cl.ancestors)
				delete(e.closures, t.ObjectId)
				e.pruneCacheOrderIfEmptyLocked(t.ObjectId)
			}
			incomplete := len(retryMissing) > 0
			e.cacheMu.Unlock()
			if rerr != nil {
				if errors.Is(rerr, ErrObjectDeleted) {
					return e.walkStatelessFrom(ctx, t, setToSlice(st.frontier), true)
				}
				return false, rerr
			}
			if ok && slices.Contains(prevIds, t.ChangeId) {
				return true, nil
			}
			return e.walkStatelessFrom(ctx, t, setToSlice(st.frontier), incomplete || !ok)
		}
		if rerr != nil {
			if errors.Is(rerr, ErrObjectDeleted) {
				recordMissing(item.id, item.upperV)
				continue
			}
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
		newParents := 0
		for i, p := range prevIds {
			if slices.Contains(prevIds[:i], p) {
				continue
			}
			if _, exists := cl.ancestors[p]; !exists {
				newParents++
			}
		}
		if len(cl.ancestors)+newParents > maxObjectClosureNodes+maxObjectClosureSlack {
			if cl.floorV != "" {
				if e.closures[t.ObjectId] == cl {
					e.cachedNodes -= len(cl.ancestors)
					delete(e.closures, t.ObjectId)
					e.pruneCacheOrderIfEmptyLocked(t.ObjectId)
				}
				incomplete := len(retryMissing) > 0
				cl.walking--
				e.cacheMu.Unlock()
				if slices.Contains(prevIds, t.ChangeId) {
					return true, nil
				}
				return e.walkStatelessFrom(ctx, t, setToSlice(st.frontier), incomplete)
			}
			pushV := item.upperV
			if pushV == "\xff" && v != "" {
				pushV = v
			}
			if pushV != "\xff" {
				cl.floorV = pushV
			}
			cl.pushFringe(item.id, pushV)
			return bailStatelessLocked()
		}
		cl.expanded[item.id] = struct{}{}
		for _, p := range prevIds {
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

func (e *Engine) walkStatelessFrom(ctx context.Context, t Track, seeds []string, sawMissing bool) (covered bool, err error) {
	if len(seeds) == 0 {
		if sawMissing {
			e.dropSwept(t.ObjectId)
		}
		return false, nil
	}
	stack := slices.Clone(seeds)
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
			if _, seen := visited[p]; !seen {
				stack = append(stack, p)
			}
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
