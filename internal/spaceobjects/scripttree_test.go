package spaceobjects

import (
	"context"
	"sync"
	"testing"

	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/synctree/updatelistener"
	"github.com/anyproto/any-sync/commonspace/object/tree/treestorage"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/anyproto/lexid"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
)

// scriptOrderIds mints order ids the way any-sync's tree storage does.
var scriptOrderIds = lexid.Must(lexid.CharsAllNoEscape, 4, 100)

// scriptTree is an object tree whose stored changes are scripted; a
// replay reads them through IterateAfterAddSeq.
type scriptTree struct {
	closableStubTree
	changesMu sync.Mutex
	changes   []objecttree.Change
	lastOrder string
}

func newScriptTree(id string) *scriptTree {
	return &scriptTree{closableStubTree: closableStubTree{stubTree{id: id}}}
}

// add stores ch as the tree's next change, giving it the next order id
// and add seq.
func (s *scriptTree) add(t *testing.T, ch crdt.Change) {
	t.Helper()
	raw, err := object.NewCodec().Encode(&ch)
	require.NoError(t, err)
	s.changesMu.Lock()
	defer s.changesMu.Unlock()
	s.lastOrder = scriptOrderIds.Next(s.lastOrder)
	if ch.Timestamp == 0 {
		ch.Timestamp = int64(1000 + len(s.changes))
	}
	s.changes = append(s.changes, objecttree.Change{
		Id: ch.ChangeId, AddSeq: uint64(len(s.changes) + 1), OrderId: s.lastOrder,
		Timestamp: ch.Timestamp, Data: raw,
	})
}

// stored returns the i-th stored change.
func (s *scriptTree) stored(i int) objecttree.Change {
	s.changesMu.Lock()
	defer s.changesMu.Unlock()
	return s.changes[i]
}

// orderOf returns the order id of the stored change changeId.
func (s *scriptTree) orderOf(changeId string) string {
	s.changesMu.Lock()
	defer s.changesMu.Unlock()
	for _, c := range s.changes {
		if c.Id == changeId {
			return c.OrderId
		}
	}
	return ""
}

func (s *scriptTree) IterateAfterAddSeq(_ context.Context, addSeq uint64, convert objecttree.ChangeConvertFunc, iterate objecttree.ChangeIterateFunc) error {
	s.changesMu.Lock()
	stored := append([]objecttree.Change(nil), s.changes...)
	s.changesMu.Unlock()
	for i := range stored {
		c := &stored[i]
		if c.AddSeq <= addSeq {
			continue
		}
		model, err := convert(c, c.Data)
		if err != nil {
			return err
		}
		c.Model = model
		if !iterate(c) {
			return nil
		}
	}
	return nil
}

// GetChange returns an unsigned change: a script has no identities.
func (s *scriptTree) GetChange(id string) (*objecttree.Change, error) {
	return &objecttree.Change{Id: id}, nil
}

// scriptSpace serves a store's object loads from scripted trees: the
// load path of Store.loadObject (controller, gate, rebuild of a stale
// object, cold restore) without an any-sync space.
type scriptSpace struct {
	mu      sync.Mutex
	trees   map[string]*scriptTree
	deleted map[string]bool
}

func newScriptSpace() *scriptSpace {
	return &scriptSpace{trees: map[string]*scriptTree{}, deleted: map[string]bool{}}
}

// tree returns the scripted tree of id, creating it empty.
func (sp *scriptSpace) tree(id string) *scriptTree {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	tr, ok := sp.trees[id]
	if !ok {
		tr = newScriptTree(id)
		sp.trees[id] = tr
	}
	return tr
}

// markDeleted makes later loads of id fail as a deleted tree does.
func (sp *scriptSpace) markDeleted(id string) {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	sp.deleted[id] = true
}

// attach wires store's object cache to the scripted trees without registering a test cleanup.
func (sp *scriptSpace) attach(store *Store) {
	_ = store.cache.Close(context.Background())
	store.cache = stubCache(func(ctx context.Context, id string) (*object.Object, error) {
		return sp.load(ctx, store, id)
	})
}

// serve points store's object cache at the scripted trees.
func (sp *scriptSpace) serve(t *testing.T, store *Store) {
	t.Helper()
	sp.attach(store)
	t.Cleanup(func() { _ = store.Close() })
}

func (sp *scriptSpace) load(ctx context.Context, s *Store, id string) (*object.Object, error) {
	sp.mu.Lock()
	tree, ok := sp.trees[id]
	deleted := sp.deleted[id]
	sp.mu.Unlock()
	if deleted {
		return nil, treeOpenError("BuildTree", id, spacestorage.ErrTreeStorageAlreadyDeleted)
	}
	if !ok {
		return nil, treeOpenError("BuildTree", id, treestorage.ErrUnknownTreeId)
	}
	ctrl, err := s.newController(ctx, id)
	if err != nil {
		return nil, err
	}
	stale := ctrl.StaleDatasets()
	pending := ctrl.ReindexPending()
	needWipe := len(stale) > 0 || (pending && !ctrl.ReindexWiped())
	resume := !needWipe && pending
	rebuilding := needWipe || resume
	wasGapped := s.gaps != nil && s.gaps.Has(id)
	if rebuilding && s.gaps != nil {
		s.gaps.Set(id, true)
	}
	var onGap func(bool)
	if s.gaps != nil {
		onGap = func(gap bool) { s.gaps.Set(id, gap) }
	}
	obj, err := object.New(object.Config{
		SpaceId:       s.spaceId,
		Controller:    ctrl,
		Gate:          s.gateFor(id, ctrl),
		WarmGate:      s.warmGateFor(ctrl),
		CatalogChange: s.catalogChangeFor(id),
		AfterApply:    s.afterApplyFor(),
		AfterReplay:   s.afterReplayFor(),
		ApplyGap:      wasGapped,
		OnGap:         onGap,
	}, func(updatelistener.UpdateListener) (objecttree.ObjectTree, error) { return tree, nil })
	if err != nil {
		if s.gaps != nil && !wasGapped && !ctrl.ReindexPending() {
			s.gaps.Set(id, false)
		}
		return nil, err
	}
	var leaves []localLeaf
	if needWipe {
		if leaves, err = s.reindexPrepare(ctx, id, ctrl, stale); err != nil {
			hasGap := obj.HasApplyGap()
			_ = obj.Close()
			if !wasGapped && !ctrl.ReindexPending() && !hasGap && s.gaps != nil {
				s.gaps.Set(id, false)
			}
			return nil, err
		}
	} else if resume {
		leaves = ctrl.ReindexLocalLeaves()
	}
	if err := obj.ColdRestore(ctx); err != nil {
		_ = obj.Close()
		if ctrl.ReindexPending() && ctx.Err() != nil {
			s.enqueueObjectForSweep(id)
		}
		return nil, err
	}
	if rebuilding {
		if err := s.reindexFinish(ctx, obj, ctrl, leaves); err != nil {
			_ = obj.Close()
			return nil, err
		}
		if s.gaps != nil && !obj.HasApplyGap() {
			s.gaps.Set(id, false)
		}
	}
	return obj, nil
}
