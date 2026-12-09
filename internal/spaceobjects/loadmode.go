package spaceobjects

import "sync/atomic"

const (
	loadFlagRebuilding uint32 = 1 << iota
	loadFlagSkipReadTrack
	loadFlagSkipHistory
	loadFlagStaleInTx
	loadFlagMarkedStale
)

type loadState struct {
	flags atomic.Uint32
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

func (s *Store) beginLoad(objectId string, flags uint32) *loadState {
	ls := &loadState{}
	ls.flags.Store(flags)
	s.loads.Store(objectId, ls)
	return ls
}

func (s *Store) endLoad(objectId string) {
	s.loads.Delete(objectId)
}

func (s *Store) hasLoadFlag(objectId string, flag uint32) bool {
	v, ok := s.loads.Load(objectId)
	if !ok {
		return false
	}
	return v.(*loadState).flags.Load()&flag != 0
}
