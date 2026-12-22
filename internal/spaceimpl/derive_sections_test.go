package spaceimpl

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/anyproto/any-sync/commonspace/spacepayloads"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/anysyncx"
	"github.com/anyproto/any-sync-sdk/internal/techspace"
	"github.com/anyproto/any-sync-sdk/space"
)

// Derive of a loaded derived space whose row lacks the derived flag sets
// the flag and keeps the runtime.
func TestSections_DeriveFlagsALoadedSpaceRow(t *testing.T) {
	e := newLifecycleEnv(t, "derive-flag-loaded")
	req := space.DeriveRequest{Seed: []byte("test/sections/derive-flag")}
	payload, err := spacepayloads.StoragePayloadForSpaceDeriveV1(e.s.derivePayload(e.s.app.AccountKeys(), req))
	require.NoError(t, err)
	id := payload.SpaceHeaderWithId.Id
	// A row without the flag, as a Track of the derived id writes it.
	_, err = e.s.tsp.Add(e.ctx, techspace.SpaceIndexRecord{Id: id, RemoteStatus: techspace.StatusActive})
	require.NoError(t, err)
	_, err = e.s.tsp.SetLocalStatus(e.ctx, id, techspace.StatusActive)
	require.NoError(t, err)
	_, _, err = e.s.app.LoadSeeded(e.ctx, anysyncx.SpaceSeed{Payload: payload})
	require.NoError(t, err)
	a := e.s.attached(id)
	require.NotNil(t, a)
	require.False(t, e.row(t, id).Derived)
	built := len(e.hooks.builtFor(id))

	sp, err := e.s.Derive(e.ctx, req)
	require.NoError(t, err)
	assert.Equal(t, id, sp.Id())
	assert.True(t, e.row(t, id).Derived)
	assert.Same(t, a, e.s.attached(id), "the runtime stays")
	assert.False(t, attachmentClosed(a))
	assert.Len(t, e.hooks.builtFor(id), built)
}

// The Derive that builds the storage reports the space born; a Derive of
// the loaded space and one of the stored, evicted space do not.
func TestSections_DeriveBornOnce(t *testing.T) {
	e := newLifecycleEnv(t, "derive-born-once")
	var (
		mu   sync.Mutex
		born []string
	)
	e.s.SetOnSpaceBorn(func(spaceId string) {
		mu.Lock()
		born = append(born, spaceId)
		mu.Unlock()
	})
	req := space.DeriveRequest{Seed: []byte("test/sections/derive-born")}

	sp, err := e.s.Derive(e.ctx, req)
	require.NoError(t, err)
	id := sp.Id()
	_, err = e.s.Derive(e.ctx, req)
	require.NoError(t, err)
	require.NoError(t, e.s.Evict(e.ctx, id))
	_, err = e.s.Derive(e.ctx, req)
	require.NoError(t, err)

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{id}, born)
}

// TestSections_DeriveBornBeforeTheAttachmentLookup checks that the
// Derive that built the storage reports the space born before it looks
// the space up again, so a lookup that fails after an evict does not
// lose the report.
func TestSections_DeriveBornBeforeTheAttachmentLookup(t *testing.T) {
	e := newLifecycleEnv(t, "derive-born-evicted")
	var (
		mu   sync.Mutex
		born []string
	)
	e.s.SetOnSpaceBorn(func(spaceId string) {
		mu.Lock()
		born = append(born, spaceId)
		mu.Unlock()
	})
	bornIds := func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(born)
	}
	req := space.DeriveRequest{Seed: []byte("test/sections/derive-born-evicted")}
	id, err := e.s.DeriveId(e.ctx, req)
	require.NoError(t, err)

	// Derive stalls in its row check after the load, outside the section.
	base, cancel := context.WithCancel(e.ctx)
	defer cancel()
	ctx := &outsideStallCtx{stallCtx: newStallCtx(base, "spaceimpl.(*Service).ensureDerivedRow"), outside: "anysyncx.(*App).LoadSeeded"}
	defer ctx.release()
	derived := goCall(func() (space.Space, error) { return e.s.Derive(ctx, req) })
	recv(t, ctx.stalled, "Derive after its load")
	assert.Equal(t, []string{id}, bornIds(), "born when the load built the storage")

	require.NoError(t, e.s.Evict(e.ctx, id))
	cancel()
	ctx.release()
	r := recv(t, derived, "Derive")
	require.Error(t, r.err, "the lookup after the evict")
	assert.Equal(t, []string{id}, bornIds())
}

// outsideStallCtx is a stallCtx that does not stall while the call runs
// inside the function outside.
type outsideStallCtx struct {
	*stallCtx
	outside string
}

func (c *outsideStallCtx) Done() <-chan struct{} {
	c.stall()
	return c.Context.Done()
}

func (c *outsideStallCtx) Err() error {
	c.stall()
	return c.Context.Err()
}

func (c *outsideStallCtx) Value(key any) any {
	c.stall()
	return c.Context.Value(key)
}

func (c *outsideStallCtx) stall() {
	if !callerIn(c.outside) {
		c.stallCtx.stall()
	}
}

// Derive vouches only inside its section: the load after the section,
// which a Get of the derived id joins, is admitted by the row Derive
// wrote, and nothing is vouched once Derive returns.
func TestSections_DeriveLoadIsAdmittedByTheRow(t *testing.T) {
	e := newLifecycleEnv(t, "derive-not-vouched")
	req := space.DeriveRequest{Seed: []byte("test/sections/derive-vouch")}
	id, err := e.s.DeriveId(e.ctx, req)
	require.NoError(t, err)
	entered, released := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(released) })
	defer release()
	hold := holdOnce(id, entered, released)
	var vouchedAtLoad atomic.Bool
	e.hooks.set(func(h *testHooks) {
		h.beforeAdmit = func(spaceId string) {
			if spaceId == id && e.s.vouches.has(id) {
				vouchedAtLoad.Store(true)
			}
			hold(spaceId)
		}
	})

	derived := goCall(func() (space.Space, error) { return e.s.Derive(e.ctx, req) })
	recv(t, entered, "Derive's load after its section")
	rec := e.row(t, id)
	assert.True(t, rec.Derived)
	assert.Equal(t, techspace.StatusActive, rec.RemoteStatus)
	got := goCall(func() (space.Space, error) { return e.s.Get(e.ctx, id) })
	requireWaiting(t, "the Get joins the load", "spaceimpl.(*Service).Get(", "ocache2.(*Cache[...]).waitFlight(")
	release()

	r := recv(t, derived, "Derive")
	require.NoError(t, r.err)
	g := recv(t, got, "the Get")
	require.NoError(t, g.err)
	assert.Equal(t, id, g.v.Id())
	assert.False(t, vouchedAtLoad.Load(), "the load after the section is vouched")
	assert.False(t, e.s.vouches.has(id), "a vouch outlives Derive")
	e.requireLiveSpace(t, r.v)
}
