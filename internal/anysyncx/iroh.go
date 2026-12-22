//go:build !js

package anysyncx

import (
	"context"
	"sync"
	"time"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/net/transport"
	"github.com/anyproto/any-sync/net/transport/iroh"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/tmc/go-iroh/endpointticket"
)

const irohCloseTimeout = 2 * time.Second

type preferredRelaySetter interface {
	setPreferredIrohRelay(relayURL string)
}

// managedIroh wraps stock any-sync iroh.Iroh under the same component
// name so background pause can close the endpoint with a deadline and
// foreground wake can build a fresh stock instance keeping the accepter,
// both filters, one stable ticket channel, and the last home relay first.
type managedIroh struct {
	opMu         sync.Mutex
	closingWG    sync.WaitGroup
	closeTimeout time.Duration
	newInner     func() iroh.Iroh
	updates      chan struct{}

	mu            sync.Mutex
	app           *app.App
	relays        preferredRelaySetter
	pending       iroh.Iroh
	inner         iroh.Iroh
	accepter      transport.Accepter
	inFilter      func(peerId string) bool
	hsFilter      func(peerId string, identity crypto.PubKey) bool
	onTicketReady func()
	lastTicket    string
	filterGen     uint64
	watchCancel   context.CancelFunc
	watchWG       sync.WaitGroup
	started       bool
	closed        bool
}

func newManagedIroh() *managedIroh {
	return &managedIroh{
		closeTimeout: irohCloseTimeout,
		newInner:     iroh.New,
		updates:      make(chan struct{}, 1),
	}
}

func (m *managedIroh) Name() string { return iroh.CName }

func (m *managedIroh) Init(a *app.App) error {
	inner := m.makeInner()
	if err := inner.Init(a); err != nil {
		return err
	}
	relays, _ := a.Component("config").(preferredRelaySetter)
	m.mu.Lock()
	m.app = a
	m.relays = relays
	m.pending = inner
	m.mu.Unlock()
	return nil
}

func (m *managedIroh) Run(ctx context.Context) error {
	m.opMu.Lock()
	defer m.opMu.Unlock()

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return iroh.ErrNotRunning
	}
	pending := m.pending
	m.pending = nil
	m.mu.Unlock()

	if err := m.openLocked(ctx, pending); err != nil {
		return err
	}
	m.mu.Lock()
	m.started = true
	m.mu.Unlock()
	return nil
}

func (m *managedIroh) Close(ctx context.Context) error {
	m.opMu.Lock()
	defer m.opMu.Unlock()

	m.mu.Lock()
	m.closed = true
	pending := m.pending
	m.pending = nil
	m.mu.Unlock()

	err := m.closeInnerLocked(ctx)
	if pending != nil {
		_ = m.closeWithBudget(ctx, pending)
	}
	m.waitClosingLocked(ctx)
	return err
}

// PauseClose stops the live iroh endpoint with a bounded wait so
// subsequent dials fail fast with ErrNotRunning until Reopen runs.
func (m *managedIroh) PauseClose(ctx context.Context) error {
	m.opMu.Lock()
	defer m.opMu.Unlock()
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	return m.closeInnerLocked(ctx)
}

// Reopen closes any still-running iroh endpoint and starts a fresh
// stock instance preserving filters, accepter, ticket channel, and the
// last home relay first in the configured relay list.
func (m *managedIroh) Reopen(ctx context.Context) error {
	m.opMu.Lock()
	defer m.opMu.Unlock()
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}

	m.mu.Lock()
	canOpen := m.started && !m.closed
	m.mu.Unlock()
	if !canOpen {
		return nil
	}
	if err := m.closeInnerLocked(ctx); err != nil && ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	return m.openLocked(ctx, nil)
}

func (m *managedIroh) Running() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.inner != nil
}

func (m *managedIroh) SetAccepter(accepter transport.Accepter) {
	m.mu.Lock()
	m.accepter = accepter
	inner := m.inner
	m.mu.Unlock()
	if inner != nil {
		inner.SetAccepter(accepter)
	}
}

func (m *managedIroh) SetIncomingFilter(f func(peerId string) bool) {
	m.mu.Lock()
	m.inFilter = f
	m.filterGen++
	inner := m.inner
	m.mu.Unlock()
	if inner != nil {
		inner.SetIncomingFilter(f)
	}
}

func (m *managedIroh) SetHandshakeFilter(f func(peerId string, identity crypto.PubKey) bool) {
	m.mu.Lock()
	m.hsFilter = f
	m.filterGen++
	inner := m.inner
	m.mu.Unlock()
	if inner != nil {
		inner.SetHandshakeFilter(f)
	}
}

func (m *managedIroh) setOnTicketReady(fn func()) {
	m.mu.Lock()
	m.onTicketReady = fn
	m.mu.Unlock()
}

func (m *managedIroh) Dial(ctx context.Context, addr string) (transport.MultiConn, error) {
	m.mu.Lock()
	inner := m.inner
	m.mu.Unlock()
	if inner == nil {
		return nil, iroh.ErrNotRunning
	}
	return inner.Dial(ctx, addr)
}

func (m *managedIroh) Ticket() string {
	m.mu.Lock()
	inner := m.inner
	m.mu.Unlock()
	if inner == nil {
		return ""
	}
	return inner.Ticket()
}

func (m *managedIroh) TicketUpdates() <-chan struct{} {
	return m.updates
}

func (m *managedIroh) RelayConnected() bool {
	m.mu.Lock()
	inner := m.inner
	m.mu.Unlock()
	return inner != nil && inner.RelayConnected()
}

func (m *managedIroh) makeInner() iroh.Iroh {
	if m.newInner != nil {
		return m.newInner()
	}
	return iroh.New()
}

func (m *managedIroh) openLocked(ctx context.Context, inner iroh.Iroh) error {
	m.mu.Lock()
	a := m.app
	accepter := m.accepter
	inFilter := m.inFilter
	hsFilter := m.hsFilter
	snapFilterGen := m.filterGen
	closed := m.closed
	m.mu.Unlock()
	if closed {
		return iroh.ErrNotRunning
	}
	if inner == nil {
		inner = m.makeInner()
		if err := inner.Init(a); err != nil {
			return err
		}
	}
	if accepter != nil {
		inner.SetAccepter(accepter)
	}
	if inFilter != nil {
		inner.SetIncomingFilter(inFilter)
	}
	if hsFilter != nil {
		inner.SetHandshakeFilter(hsFilter)
	}
	if err := inner.Run(ctx); err != nil {
		_ = m.closeWithBudget(context.Background(), inner)
		return err
	}

	watchCtx, watchCancel := context.WithCancel(context.Background())
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		watchCancel()
		_ = m.closeWithBudget(context.Background(), inner)
		return iroh.ErrNotRunning
	}
	m.inner = inner
	m.watchCancel = watchCancel
	m.watchWG.Add(1)
	reapplyFilters := m.filterGen != snapFilterGen
	latestIn := m.inFilter
	latestHs := m.hsFilter
	m.mu.Unlock()

	if reapplyFilters {
		if latestIn != nil {
			inner.SetIncomingFilter(latestIn)
		}
		if latestHs != nil {
			inner.SetHandshakeFilter(latestHs)
		}
	}

	go m.forwardTickets(watchCtx, inner)
	return nil
}

func (m *managedIroh) closeInnerLocked(ctx context.Context) error {
	m.mu.Lock()
	inner := m.inner
	watchCancel := m.watchCancel
	m.inner = nil
	m.watchCancel = nil
	m.mu.Unlock()

	if watchCancel != nil {
		watchCancel()
		m.watchWG.Wait()
	}
	if inner == nil {
		return nil
	}
	return m.closeWithBudget(ctx, inner)
}

func (m *managedIroh) closeWithBudget(parent context.Context, inner iroh.Iroh) error {
	timeout := m.closeTimeout
	if timeout <= 0 {
		timeout = irohCloseTimeout
	}
	if parent == nil {
		parent = context.Background()
	}
	closeCtx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	done := make(chan error, 1)
	m.closingWG.Add(1)
	go func() {
		defer m.closingWG.Done()
		done <- inner.Close(closeCtx)
	}()
	select {
	case err := <-done:
		return err
	case <-closeCtx.Done():
		return closeCtx.Err()
	}
}

func (m *managedIroh) waitClosingLocked(parent context.Context) {
	timeout := m.closeTimeout
	if timeout <= 0 {
		timeout = irohCloseTimeout
	}
	if parent == nil {
		parent = context.Background()
	}
	waitCtx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	done := make(chan struct{})
	go func() {
		m.closingWG.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-waitCtx.Done():
	}
}

func (m *managedIroh) forwardTickets(ctx context.Context, inner iroh.Iroh) {
	defer m.watchWG.Done()
	m.observeInnerTicket(inner)
	updates := inner.TicketUpdates()
	for {
		select {
		case <-ctx.Done():
			return
		case _, ok := <-updates:
			if !ok {
				return
			}
			m.observeInnerTicket(inner)
		}
	}
}

func (m *managedIroh) observeInnerTicket(inner iroh.Iroh) {
	t := inner.Ticket()
	if t == "" {
		return
	}
	relay := ticketHomeRelay(t)
	m.mu.Lock()
	if m.inner != inner {
		m.mu.Unlock()
		return
	}
	changed := t != m.lastTicket
	m.lastTicket = t
	relays := m.relays
	onReady := m.onTicketReady
	m.mu.Unlock()

	if relay != "" && relays != nil {
		relays.setPreferredIrohRelay(relay)
	}
	if changed {
		select {
		case m.updates <- struct{}{}:
		default:
		}
	}
	if onReady != nil {
		onReady()
	}
}

func ticketHomeRelay(ticket string) string {
	addr, err := endpointticket.Decode(ticket)
	if err != nil {
		return ""
	}
	if urls := addr.RelayURLs(); len(urls) > 0 {
		return urls[0].String()
	}
	return ""
}
