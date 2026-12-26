package spaceobjects

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/anyproto/any-store/v2/query"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
)

const (
	loadFlagRebuilding uint32 = 1 << iota
	loadFlagSkipReadTrack
	loadFlagSkipHistory
	loadFlagStaleInTx
	loadFlagMarkedStale
)

type loadState struct {
	flags atomic.Uint32
	// firstApply tells which changes of a rebuild's replay were never applied
	// before it. loadFlagSkipReadTrack does not cover them.
	firstApply func(ch *crdt.Change) bool
	// reader serves reads while the tree loads; nil when the stored rows
	// need the load.
	reader atomic.Pointer[rowReader]
	// decided closes once reader is set or known to stay nil.
	decided chan struct{}
	decide  sync.Once
}

// publish settles what reads that arrive during the load go through.
func (ls *loadState) publish(r *rowReader) {
	ls.decide.Do(func() {
		ls.reader.Store(r)
		close(ls.decided)
	})
}

func (ls *loadState) addFlags(mask uint32) {
	for {
		cur := ls.flags.Load()
		if ls.flags.CompareAndSwap(cur, cur|mask) {
			return
		}
	}
}

func (ls *loadState) clearFlags(mask uint32) {
	for {
		cur := ls.flags.Load()
		if ls.flags.CompareAndSwap(cur, cur&^mask) {
			return
		}
	}
}

func (s *Store) beginLoad(objectId string) *loadState {
	ls := &loadState{decided: make(chan struct{})}
	s.loads.Store(objectId, ls)
	return ls
}

func (s *Store) endLoad(objectId string, ls *loadState) {
	s.loads.Delete(objectId)
	ls.publish(nil)
}

func (s *Store) hasLoadFlag(objectId string, flag uint32) bool {
	v, ok := s.loads.Load(objectId)
	if !ok {
		return false
	}
	return v.(*loadState).flags.Load()&flag != 0
}

// skipsReadTrack reports whether the load of ch's object leaves ch unclassified.
func (s *Store) skipsReadTrack(ch *crdt.Change) bool {
	v, ok := s.loads.Load(ch.ObjectId)
	if !ok {
		return false
	}
	ls := v.(*loadState)
	return ls.flags.Load()&loadFlagSkipReadTrack != 0 && (ls.firstApply == nil || !ls.firstApply(ch))
}

// firstApplyBefore captures, before the rewind, what the object has not applied:
// changes past the cursor, parked ones and those skipped as newer than the old build.
func (s *Store) firstApplyBefore(ctx context.Context, objectId string, ctrl *crdt.Controller) (func(ch *crdt.Change) bool, error) {
	cursor, proto := ctrl.MaxAddSeq(), ctrl.UpgradeVersions()[crdt.ProtoUpgradeKey]
	parked := map[string]struct{}{}
	coll, err := s.detachedIfExists(ctx)
	if err != nil {
		return nil, err
	}
	if coll != nil {
		iter, err := coll.Find(query.Key{Path: []string{"objectId"}, Filter: query.NewComp(query.CompOpEq, objectId)}).Iter(ctx)
		if err != nil {
			return nil, err
		}
		defer iter.Close()
		for iter.Next() {
			doc, err := iter.Doc()
			if err != nil {
				return nil, err
			}
			parked[decodeDetachedHeader(doc.Value()).ChangeId] = struct{}{}
		}
		if err = iter.Err(); err != nil {
			return nil, err
		}
	}
	return func(ch *crdt.Change) bool {
		if _, ok := parked[ch.ChangeId]; ok {
			return true
		}
		// A delete clears again: its message may be one that becomes unread now.
		for i := range ch.Records {
			if slices.ContainsFunc(ch.Records[i].Ops, func(op crdt.Op) bool { return op.Type == crdt.OpDelete }) {
				return true
			}
		}
		// Mark 0 is the baseline upgrade's: nothing was skipped.
		return ch.AddSeq > cursor || proto > 0 && ch.ProtoVersion > proto
	}, nil
}
