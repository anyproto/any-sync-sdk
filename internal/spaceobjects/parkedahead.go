package spaceobjects

import (
	"context"
	"errors"
	"sync"

	"github.com/anyproto/any-store/v2/query"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/types"
)

// parkedRows sums up the parked rows of one dataset by their lowest OrderIds:
// over all rows, and per definition over the rows that wait for it.
type parkedRows struct {
	first string
	waits map[types.DataVersionPair]string
}

// parkedObject sums up the parked rows of one object, by dataset.
type parkedObject map[string]*parkedRows

func (o parkedObject) add(row DetachedRow) {
	rows := o[row.Dataset]
	if rows == nil {
		rows = &parkedRows{first: row.OrderId, waits: map[types.DataVersionPair]string{}}
		o[row.Dataset] = rows
	}
	rows.first = min(rows.first, row.OrderId)
	for _, p := range row.Pending {
		if at, ok := rows.waits[p]; !ok || row.OrderId < at {
			rows.waits[p] = row.OrderId
		}
	}
}

// before reports whether a row below orderId is parked, and what those wait for.
func (o parkedObject) before(dataset, orderId string) (held bool, waits []types.DataVersionPair) {
	rows := o[dataset]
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

// parkedAhead sums up `_detached` in memory for the gate. It may name a row
// that is gone, never miss one that is there: adds come before the commit, and
// a removal makes the next gate call read the object's rows again.
type parkedAhead struct {
	mu      sync.Mutex
	loaded  bool
	objects map[string]parkedObject // nil value: its rows must be read
}

func (p *parkedAhead) set(objectId string, obj parkedObject) {
	if p.objects == nil {
		p.objects = map[string]parkedObject{}
	}
	p.objects[objectId] = obj
}

func (p *parkedAhead) add(row DetachedRow) {
	p.mu.Lock()
	defer p.mu.Unlock()
	obj, ok := p.objects[row.ObjectId]
	if !ok {
		obj = parkedObject{}
		p.set(row.ObjectId, obj)
	}
	if obj != nil {
		obj.add(row)
	}
}

func (p *parkedAhead) removed(objectId string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	// The first load may have read the row already.
	if _, ok := p.objects[objectId]; ok || !p.loaded {
		p.set(objectId, nil)
	}
}

// parkedBefore reports whether a change of ch's dataset ordered before ch is
// parked, and the definitions those changes wait for. The caller holds the
// object's lock; ctx may carry its replay batch.
func (s *Store) parkedBefore(ctx context.Context, objectId string, ch *crdt.Change, inBatch bool) (held bool, waits []types.DataVersionPair, err error) {
	if err = s.loadParkedAhead(ctx); err != nil {
		return false, nil, err
	}
	p := &s.parkedAhead
	p.mu.Lock()
	defer p.mu.Unlock()
	obj, ok := p.objects[objectId]
	if !ok {
		return false, nil, nil
	}
	if obj == nil {
		obj = parkedObject{}
		// A batch can still roll its removals back, so what it reads isn't kept.
		if !inBatch {
			p.objects[objectId] = obj // before the read, which a removal can overtake
		}
		p.mu.Unlock()
		rows, rerr := s.parkedHeaders(ctx, query.Key{Path: []string{"objectId"}, Filter: query.NewComp(query.CompOpEq, objectId)})
		p.mu.Lock()
		if rerr != nil {
			p.objects[objectId] = nil
			return false, nil, rerr
		}
		for _, row := range rows {
			obj.add(row)
		}
		if cur := p.objects[objectId]; cur != nil && len(cur) == 0 {
			delete(p.objects, objectId)
		}
	}
	held, waits = obj.before(ch.Dataset, string(ch.VersionId))
	return held, waits, nil
}

// loadParkedAhead reads the rows of earlier sessions on the first call.
func (s *Store) loadParkedAhead(ctx context.Context) error {
	p := &s.parkedAhead
	p.mu.Lock()
	loaded := p.loaded
	p.mu.Unlock()
	if loaded {
		return nil
	}
	// Read outside mu: a gate inside a write transaction may be waiting for it.
	rows, err := s.parkedHeaders(ctx, nil)
	if err != nil {
		return err
	}
	objects := map[string]parkedObject{}
	for _, row := range rows {
		if objects[row.ObjectId] == nil {
			objects[row.ObjectId] = parkedObject{}
		}
		objects[row.ObjectId].add(row)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.loaded {
		return nil
	}
	for id, obj := range objects {
		if _, ok := p.objects[id]; ok { // its rows changed since they were read
			obj = nil
		}
		p.set(id, obj)
	}
	p.loaded = true
	return nil
}

func (s *Store) parkedHeaders(ctx context.Context, filter any) (rows []DetachedRow, err error) {
	coll, _, err := s.detachedIfExistsWithCache(ctx, false)
	if err != nil || coll == nil {
		return nil, err
	}
	iter, err := coll.Find(filter).Iter(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, iter.Close()) }()
	for iter.Next() {
		doc, derr := iter.Doc()
		if derr != nil {
			return nil, derr
		}
		if row := decodeDetachedHeader(doc.Value()); row.ChangeId != "" {
			rows = append(rows, row)
		}
	}
	return rows, iter.Err()
}
