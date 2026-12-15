package anysyncsdk

import (
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/anyproto/any-sync/auth/authproto"

	"github.com/anyproto/any-sync-sdk/space"
)

type grantsState struct {
	subs        map[uint64]func(space.GrantState)
	changed     chan struct{}
	nextSub     uint64
	mu          sync.Mutex
	dispatching bool
	closed      bool
}

func (g *grantsState) stop() {
	g.mu.Lock()
	g.closed = true
	g.mu.Unlock()
}

func (g *grantsState) signal() {
	if g.changed == nil {
		return
	}
	select {
	case g.changed <- struct{}{}:
	default:
	}
}

func (a *accountImpl) initGrants() {
	a.grants = grantsState{
		subs:    map[uint64]func(space.GrantState){},
		changed: make(chan struct{}, 1),
	}
}

// Grants returns the account's current sync grant state.
func (a *accountImpl) Grants() space.GrantState {
	st := a.app.AuthState()
	syncWrite := a.app.CanWrite(authproto.Permission_SyncWrite, "")
	fileWrite := a.app.CanWrite(authproto.Permission_FileWrite, "")
	var validUntil time.Time
	if st.ValidUntil > 0 {
		validUntil = time.Unix(int64(st.ValidUntil), 0).UTC()
	}
	return space.GrantState{
		ValidUntil:   validUntil,
		Enforced:     st.Enforced,
		PlanRequired: !syncWrite,
		SyncWrite:    syncWrite,
		FileWrite:    fileWrite,
		Fetched:      st.Fetched,
	}
}

// CanWrite reports whether writes with perm to spaceId are permitted by
// the account's current sync grants. An empty spaceId checks
// account-wide grants.
func (a *accountImpl) CanWrite(perm space.GrantPerm, spaceId string) bool {
	ap, ok := toAuthPerm(perm)
	if !ok {
		return false
	}
	return a.app.CanWrite(ap, spaceId)
}

// SubscribeGrants delivers the latest sync grant state on changes;
// rapid changes may coalesce.
func (a *accountImpl) SubscribeGrants(cb func(space.GrantState)) (cancel func()) {
	if cb == nil {
		return func() {}
	}
	g := &a.grants
	g.mu.Lock()
	defer g.mu.Unlock()
	id := g.nextSub
	g.nextSub++
	g.subs[id] = cb
	if !g.dispatching && !g.closed {
		g.dispatching = true
		go a.dispatchGrants()
	}
	return func() {
		g.mu.Lock()
		delete(g.subs, id)
		g.mu.Unlock()
	}
}

// RefreshGrants asks the coordinator for a fresh sync receipt now.
func (a *accountImpl) RefreshGrants() {
	a.app.AuthRefresh()
}

// ExpectGrants polls the coordinator for newly issued grants after a
// purchase.
func (a *accountImpl) ExpectGrants() {
	a.app.AuthExpectGrants()
}

func (a *accountImpl) noteGrantChange() {
	a.grants.signal()
}

func (a *accountImpl) dispatchGrants() {
	g := &a.grants
	for {
		select {
		case <-a.closeCtx.Done():
			return
		case <-g.changed:
		}
		cur := a.Grants()
		g.mu.Lock()
		ids := slices.Sorted(maps.Keys(g.subs))
		g.mu.Unlock()
		for _, id := range ids {
			g.mu.Lock()
			cb := g.subs[id]
			g.mu.Unlock()
			if cb != nil && a.closeCtx.Err() == nil {
				cb(cur)
			}
		}
	}
}

func toAuthPerm(perm space.GrantPerm) (authproto.Permission, bool) {
	switch perm {
	case space.GrantPermSyncWrite:
		return authproto.Permission_SyncWrite, true
	case space.GrantPermFileWrite:
		return authproto.Permission_FileWrite, true
	default:
		return authproto.Permission_PermUnspecified, false
	}
}
