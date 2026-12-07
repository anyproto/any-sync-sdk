package subscribe

// Scope locates which events a sub cares about.
//
// Shared=true means "every event whose dataset == ObjectsDataset
// across every object in the space" — the property firehose. The
// ObjectId/Dataset fields are ignored in this case.
//
// AllObjects=true means "every event of Dataset, whatever object it
// was applied on" — a shared dataset read across the space. ObjectId
// is ignored.
//
// Otherwise the scope is "events whose ObjectId/Dataset match exactly".
type Scope struct {
	ObjectId   string
	Dataset    string
	Shared     bool
	AllObjects bool
}

// scopeIndex groups querySubs by scope so OnApply can route an event
// to just the relevant subs in O(1) per bucket without scanning every
// sub. The shared-scope, per-dataset and per-(object, dataset) buckets
// are disjoint at register time — a single sub lives in exactly one.
type scopeIndex struct {
	shared     map[uint64]*querySub
	perDataset map[string]map[uint64]*querySub
	perObj     map[string]map[string]map[uint64]*querySub
}

func newScopeIndex() scopeIndex {
	return scopeIndex{
		shared:     map[uint64]*querySub{},
		perDataset: map[string]map[uint64]*querySub{},
		perObj:     map[string]map[string]map[uint64]*querySub{},
	}
}

func (idx *scopeIndex) add(s *querySub) {
	if s.cfg.Scope.Shared {
		idx.shared[s.id] = s
		return
	}
	if s.cfg.Scope.AllObjects {
		perDs, ok := idx.perDataset[s.cfg.Scope.Dataset]
		if !ok {
			perDs = map[uint64]*querySub{}
			idx.perDataset[s.cfg.Scope.Dataset] = perDs
		}
		perDs[s.id] = s
		return
	}
	perObj, ok := idx.perObj[s.cfg.Scope.ObjectId]
	if !ok {
		perObj = map[string]map[uint64]*querySub{}
		idx.perObj[s.cfg.Scope.ObjectId] = perObj
	}
	perDs, ok := perObj[s.cfg.Scope.Dataset]
	if !ok {
		perDs = map[uint64]*querySub{}
		perObj[s.cfg.Scope.Dataset] = perDs
	}
	perDs[s.id] = s
}

func (idx *scopeIndex) remove(s *querySub) {
	if s.cfg.Scope.Shared {
		delete(idx.shared, s.id)
		return
	}
	if s.cfg.Scope.AllObjects {
		perDs := idx.perDataset[s.cfg.Scope.Dataset]
		delete(perDs, s.id)
		if len(perDs) == 0 {
			delete(idx.perDataset, s.cfg.Scope.Dataset)
		}
		return
	}
	perObj, ok := idx.perObj[s.cfg.Scope.ObjectId]
	if !ok {
		return
	}
	perDs := perObj[s.cfg.Scope.Dataset]
	delete(perDs, s.id)
	if len(perDs) == 0 {
		delete(perObj, s.cfg.Scope.Dataset)
	}
	if len(perObj) == 0 {
		delete(idx.perObj, s.cfg.Scope.ObjectId)
	}
}

// matches appends every querySub whose scope covers ev.
func (idx *scopeIndex) matches(ev Event, out []*querySub) []*querySub {
	return idx.matchesKey(ev.Dataset, ev.ObjectId, out)
}

func (idx *scopeIndex) matchesKey(dataset, objectId string, out []*querySub) []*querySub {
	if dataset == ObjectsDataset {
		for _, s := range idx.shared {
			out = append(out, s)
		}
	}
	for _, s := range idx.perDataset[dataset] {
		out = append(out, s)
	}
	if perObj, ok := idx.perObj[objectId]; ok {
		if perDs, ok := perObj[dataset]; ok {
			for _, s := range perDs {
				out = append(out, s)
			}
		}
	}
	return out
}

type scopePair struct {
	objectId string
	dataset  string
}

type scopeSummary struct {
	allObjDatasets map[string]struct{}
	objDatasets    map[scopePair]struct{}
	hasShared      bool
}

func (idx *scopeIndex) summary() *scopeSummary {
	if len(idx.shared) == 0 && len(idx.perDataset) == 0 && len(idx.perObj) == 0 {
		return nil
	}
	sum := &scopeSummary{
		hasShared: len(idx.shared) > 0,
	}
	if len(idx.perDataset) > 0 {
		sum.allObjDatasets = make(map[string]struct{}, len(idx.perDataset))
		for ds := range idx.perDataset {
			sum.allObjDatasets[ds] = struct{}{}
		}
	}
	if len(idx.perObj) > 0 {
		sum.objDatasets = make(map[scopePair]struct{}, len(idx.perObj))
		for objId, perDs := range idx.perObj {
			for ds := range perDs {
				sum.objDatasets[scopePair{objectId: objId, dataset: ds}] = struct{}{}
			}
		}
	}
	return sum
}
