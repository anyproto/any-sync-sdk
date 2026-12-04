package spaceobjects

import "sync/atomic"

// LoadMode identifies the replay phase of an in-flight object load.
type LoadMode uint32

const (
	// LoadLive indicates normal operation or a warm load with no full replay.
	LoadLive LoadMode = iota
	// LoadFirstRestore indicates an initial cold restore from watermark 0.
	LoadFirstRestore
	// LoadRebuild indicates a handler-version wipe-and-replay rebuild.
	LoadRebuild
	// LoadResume indicates an interrupted rebuild resuming from its watermark.
	LoadResume
)

const (
	loadFlagRebuilding uint32 = 1 << iota
	loadFlagSkipReadTrack
	loadFlagSkipHistory
)

type loadState struct {
	mode  atomic.Uint32
	flags atomic.Uint32
}

func (ls *loadState) setMode(m LoadMode) {
	ls.mode.Store(uint32(m))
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

func (s *Store) beginLoad(objectId string, mode LoadMode, flags uint32) *loadState {
	ls := &loadState{}
	ls.mode.Store(uint32(mode))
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

// LoadModeOf returns the active LoadMode for objectId, or LoadLive when not loading.
func (s *Store) LoadModeOf(objectId string) LoadMode {
	v, ok := s.loads.Load(objectId)
	if !ok {
		return LoadLive
	}
	return LoadMode(v.(*loadState).mode.Load())
}
