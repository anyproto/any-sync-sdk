package spaceobjects

import (
	"sync"
	"sync/atomic"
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
