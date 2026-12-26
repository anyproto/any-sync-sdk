package spaceobjects

import (
	"context"
	"errors"
	"sync"

	"github.com/anyproto/any-store/v2/query"

	"github.com/anyproto/any-sync-sdk/internal/types"
)

// parkedAhead answers from memory whether an earlier change of the same object
// and dataset is parked, so the gate reads no storage while nothing is.
//
// It may name a row that is gone, never miss one that is there: a row is added
// before its commit, and a removal only marks the object for a re-read.
type parkedAhead struct {
	mu      sync.Mutex
	loaded  bool
	objects map[string]*parkedObject
}

type parkedObject struct {
	stale    bool // a row was removed: read the object's rows again
	datasets map[string]*parkedRows
}

// parkedRows sums up the parked rows of one dataset: the lowest OrderId, and
// the lowest OrderId that waits for each definition.
type parkedRows struct {
	first string
	waits map[types.DataVersionPair]string
}

func (o *parkedObject) add(row DetachedRow) {
	rows := o.datasets[row.Dataset]
	if rows == nil {
		rows = &parkedRows{first: row.OrderId, waits: map[types.DataVersionPair]string{}}
		o.datasets[row.Dataset] = rows
	}
	rows.first = min(rows.first, row.OrderId)
	for _, p := range row.Pending {
		if at, ok := rows.waits[p]; !ok || row.OrderId < at {
			rows.waits[p] = row.OrderId
		}
	}
}

// before reports whether a row below orderId is parked, and what those wait for.
func (o *parkedObject) before(dataset, orderId string) (held bool, waits []types.DataVersionPair) {
	rows := o.datasets[dataset]
	if rows == nil || rows.first >= orderId {
		return false, nil
	}
	for p, at := range rows.waits {
		if at < orderId {
			waits = append(waits, p)
		}
	}
	return true, waits
}

func newParkedObject() *parkedObject {
	return &parkedObject{datasets: map[string]*parkedRows{}}
}

func (p *parkedAhead) add(row DetachedRow) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.addLocked(row)
}

func (p *parkedAhead) addLocked(row DetachedRow) {
	if p.objects == nil {
		p.objects = map[string]*parkedObject{}
	}
	obj := p.objects[row.ObjectId]
	if obj == nil {
		obj = newParkedObject()
		p.objects[row.ObjectId] = obj
	}
	obj.add(row)
}

// removed marks objectId, or every object when it is empty, for a re-read.
func (p *parkedAhead) removed(objectId string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if objectId != "" {
		if obj := p.objects[objectId]; obj != nil {
			obj.stale = true
		}
		return
	}
	for _, obj := range p.objects {
		obj.stale = true
	}
}

// parkedBefore reports whether an earlier change of the object's dataset is
// parked, and the definitions those changes wait for. The caller holds the
// object's lock; ctx may carry its replay batch, whose own rows count too.
func (s *Store) parkedBefore(ctx context.Context, objectId, dataset, orderId string, inBatch bool) (held bool, waits []types.DataVersionPair, err error) {
	if err = s.loadParkedAhead(ctx); err != nil {
		return false, nil, err
	}
	p := &s.parkedAhead
	p.mu.Lock()
	obj := p.objects[objectId]
	if obj == nil || !obj.stale {
		if obj != nil {
			held, waits = obj.before(dataset, orderId)
		}
		p.mu.Unlock()
		return held, waits, nil
	}
	p.mu.Unlock()

	fresh := newParkedObject()
	filter := query.Key{Path: []string{"objectId"}, Filter: query.NewComp(query.CompOpEq, objectId)}
	if err = s.iterParkedHeaders(ctx, filter, fresh.add); err != nil {
		return false, nil, err
	}
	// The batch can still roll its removals back, so its view is not kept.
	if !inBatch {
		p.mu.Lock()
		if len(fresh.datasets) == 0 {
			delete(p.objects, objectId)
		} else {
			p.objects[objectId] = fresh
		}
		p.mu.Unlock()
	}
	held, waits = fresh.before(dataset, orderId)
	return held, waits, nil
}

// loadParkedAhead reads the rows of earlier sessions once.
func (s *Store) loadParkedAhead(ctx context.Context) error {
	p := &s.parkedAhead
	p.mu.Lock()
	loaded := p.loaded
	p.mu.Unlock()
	if loaded {
		return nil
	}
	// Not under mu: a gate inside a write transaction may be waiting for it.
	var rows []DetachedRow
	if err := s.iterParkedHeaders(ctx, nil, func(row DetachedRow) { rows = append(rows, row) }); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, row := range rows {
		p.addLocked(row)
	}
	p.loaded = true
	return nil
}

func (s *Store) iterParkedHeaders(ctx context.Context, filter any, fn func(DetachedRow)) (err error) {
	coll, _, err := s.detachedIfExistsWithCache(ctx, false)
	if err != nil || coll == nil {
		return err
	}
	iter, err := coll.Find(filter).Iter(ctx)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, iter.Close()) }()
	for iter.Next() {
		doc, derr := iter.Doc()
		if derr != nil {
			return derr
		}
		if row := decodeDetachedHeader(doc.Value()); row.ChangeId != "" {
			fn(row)
		}
	}
	return iter.Err()
}
