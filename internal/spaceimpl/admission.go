package spaceimpl

import (
	"context"
	"fmt"
	"sync"

	"github.com/anyproto/any-sync-sdk/internal/anysyncx"
	"github.com/anyproto/any-sync-sdk/internal/techspace"
	"github.com/anyproto/any-sync-sdk/space"
)

var _ anysyncx.SpaceHooks = (*Service)(nil)

// vouchSet counts, per space id, the operations that vouch for its load.
type vouchSet struct {
	mu  sync.Mutex
	ids map[string]int
}

func (v *vouchSet) add(id string) (release func()) {
	v.mu.Lock()
	if v.ids == nil {
		v.ids = make(map[string]int)
	}
	v.ids[id]++
	v.mu.Unlock()
	return sync.OnceFunc(func() {
		v.mu.Lock()
		if v.ids[id]--; v.ids[id] <= 0 {
			delete(v.ids, id)
		}
		v.mu.Unlock()
	})
}

func (v *vouchSet) has(id string) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.ids[id] > 0
}

// Admit is the guard on every space load. It refuses while the service
// closes, when the tech-space row cannot be read, and when the row is
// absent, deleted or not accepted. A vouched load (see vouch) passes
// every row rule but the account-wide tombstone. The tech space has no
// row and always loads.
func (s *Service) Admit(ctx context.Context, spaceId string) error {
	return s.admit(ctx, spaceId, s.vouches.has(spaceId))
}

func (s *Service) admit(ctx context.Context, spaceId string, vouched bool) error {
	if s.isClosing() {
		return fmt.Errorf("spaceimpl: load space %q: %w", spaceId, errSpaceOffloading)
	}
	if s.tsp == nil {
		return nil
	}
	if id := s.tsp.SpaceId(); id != "" && spaceId == id {
		return nil
	}
	rec, ok, err := s.tsp.Lookup(ctx, spaceId)
	if err != nil {
		return fmt.Errorf("spaceimpl: load space %q: read row: %w", spaceId, err)
	}
	switch {
	case !ok && vouched:
		return nil
	case !ok:
		return fmt.Errorf("spaceimpl: %w %q", space.ErrSpaceUnknown, spaceId)
	case rec.RemoteStatus == techspace.StatusDeleted:
		return fmt.Errorf("spaceimpl: space %q: %w", spaceId, space.ErrSpaceDeleted)
	case vouched:
		return nil
	case rec.IsDeleted():
		return fmt.Errorf("spaceimpl: space %q: %w", spaceId, space.ErrSpaceDeleted)
	}
	return MaterializeBlock(rec)
}

// vouch admits spaceId until release while its row is absent, pending
// or holds a delete the account can undo. The caller has established the
// account's right to the space and writes the row itself: a derive, a
// 1-1 activation, a join loader.
func (s *Service) vouch(spaceId string) (release func()) {
	return s.vouches.add(spaceId)
}

// admitVouched is Admit as a vouched load gets it, for a caller about to
// write the row: of the row states only the account tombstone refuses
// it. No load sees the vouch.
func (s *Service) admitVouched(ctx context.Context, spaceId string) error {
	return s.admit(ctx, spaceId, true)
}

// loadVouched is load under a vouch.
func (s *Service) loadVouched(ctx context.Context, spaceId string) (space.Space, error) {
	defer s.vouch(spaceId)()
	return s.load(ctx, spaceId)
}
