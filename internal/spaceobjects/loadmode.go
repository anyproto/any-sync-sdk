package spaceobjects

import (
	"sync"
	"sync/atomic"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
)

const (
	loadFlagRebuilding uint32 = 1 << iota
	loadFlagSkipReadTrack
	loadFlagSkipHistory
	loadFlagStaleInTx
	loadFlagMarkedStale
	loadFlagSeedPending
)

type unreadRecord struct{ dataset, id string }

type loadState struct {
	// reader serves reads while the tree loads; nil when the stored rows
	// need the load.
	reader atomic.Pointer[rowReader]
	// readBaseline, when set, limits read tracking to the changes the
	// rebuild applies for the first time.
	readBaseline atomic.Pointer[crdt.ReindexBaseline]
	// unread maps a record with an unread entry to the lowest version
	// that made one; nil until a rebuild replays a delete.
	unread map[unreadRecord]string
	// decided closes once reader is set or known to stay nil.
	decided chan struct{}
	decide  sync.Once
	flags   atomic.Uint32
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

// trackFromBaseline turns a rebuild's read tracking back on, limited to
// what b had not applied. A load that seeds the read state keeps its own
// mode.
func (ls *loadState) trackFromBaseline(b *crdt.ReindexBaseline) {
	if b == nil || ls.flags.Load()&loadFlagSeedPending != 0 {
		return
	}
	ls.readBaseline.Store(b)
	ls.clearFlags(loadFlagSkipReadTrack)
}

// rebuildDone ends the rebuild's modes: a change applied from here on is
// live. A load that seeds the read state keeps its own mode.
func (ls *loadState) rebuildDone() {
	ls.clearFlags(loadFlagRebuilding)
	if ls.flags.Load()&loadFlagSeedPending == 0 {
		ls.clearFlags(loadFlagSkipReadTrack)
	}
}

func (ls *loadState) noteUnread(dataset, version string, recordIds []string) {
	if ls.unread == nil {
		return
	}
	for _, id := range recordIds {
		k := unreadRecord{dataset, id}
		if first, ok := ls.unread[k]; !ok || version < first {
			ls.unread[k] = version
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

func (s *Store) loadOf(objectId string) *loadState {
	v, ok := s.loads.Load(objectId)
	if !ok {
		return nil
	}
	return v.(*loadState)
}

func (s *Store) hasLoadFlag(objectId string, flag uint32) bool {
	v, ok := s.loads.Load(objectId)
	if !ok {
		return false
	}
	return v.(*loadState).flags.Load()&flag != 0
}
