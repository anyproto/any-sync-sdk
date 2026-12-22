//go:build !js

package anysyncx

import (
	"bytes"
	"context"
	"io"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/commonspace/object/accountdata"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/net/secureservice"
	"github.com/anyproto/any-sync/net/transport"
	"github.com/anyproto/any-sync/net/transport/iroh"
	"github.com/anyproto/any-sync/nodeconf"
	"github.com/anyproto/any-sync/testutil/accounttest"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tmc/go-iroh/relayserver"

	"github.com/anyproto/any-sync-sdk/config"
)

type recordingAccepter struct {
	mcs chan transport.MultiConn
}

func newRecordingAccepter() *recordingAccepter {
	return &recordingAccepter{mcs: make(chan transport.MultiConn, 8)}
}

func (a *recordingAccepter) Accept(mc transport.MultiConn) error {
	a.mcs <- mc
	return nil
}

type managedIrohFixture struct {
	app      *app.App
	cfg      *configAdapter
	tr       *managedIroh
	accepter *recordingAccepter
	peerId   string
}

func newManagedIrohFixture(t *testing.T, netKey crypto.PrivKey, relays []string) *managedIrohFixture {
	t.Helper()
	peerKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	keys := accountdata.New(peerKey, netKey)

	nc := nodeconf.Configuration{
		Id:           "conf1",
		NetworkId:    netKey.GetPublic().Network(),
		CreationTime: time.Now(),
	}
	on := true
	off := false
	cfg := newConfig(config.Config{
		Storage: config.Storage{DataDir: t.TempDir()},
		P2P: config.P2P{
			Enabled: &off,
			Global: config.GlobalP2P{
				Enabled:       &on,
				RelayURLs:     relays,
				InsecureRelay: true,
				DialTimeout:   5 * time.Second,
				KeepAlive:     10 * time.Second,
			},
		},
	}, nc)

	tr := newManagedIroh()
	accepter := newRecordingAccepter()
	tr.SetAccepter(accepter)
	tr.SetIncomingFilter(func(string) bool { return true })
	tr.SetHandshakeFilter(func(string, crypto.PubKey) bool { return true })

	a := new(app.App)
	a.Register(cfg).
		Register(accounttest.NewWithAcc(keys)).
		Register(noopNodeConfSource{}).
		Register(noopNodeConfStore{}).
		Register(nodeconf.New()).
		Register(secureservice.New()).
		Register(tr)
	require.NoError(t, a.Start(context.Background()))
	t.Cleanup(func() { _ = a.Close(context.Background()) })

	return &managedIrohFixture{
		app:      a,
		cfg:      cfg,
		tr:       tr,
		accepter: accepter,
		peerId:   keys.PeerId,
	}
}

func exchangeOverIroh(t *testing.T, dialer, receiver *managedIrohFixture, payload string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	mcC, err := dialer.tr.Dial(peer.CtxWithExpectedPeerId(ctx, receiver.peerId), receiver.tr.Ticket())
	require.NoError(t, err)
	defer func() { _ = mcC.Close() }()

	var mcS transport.MultiConn
	select {
	case mcS = <-receiver.accepter.mcs:
	case <-ctx.Done():
		require.FailNow(t, "receiver did not accept iroh connection")
	}
	defer func() { _ = mcS.Close() }()

	gotCh := make(chan string, 1)
	errCh := make(chan error, 1)
	go func() {
		conn, serr := mcS.Accept()
		if serr != nil {
			errCh <- serr
			return
		}
		defer func() { _ = conn.Close() }()
		var buf bytes.Buffer
		if _, cerr := io.Copy(&buf, conn); cerr != nil {
			errCh <- cerr
			return
		}
		gotCh <- buf.String()
	}()

	conn, err := mcC.Open(ctx)
	require.NoError(t, err)
	_, err = conn.Write([]byte(payload))
	require.NoError(t, err)
	require.NoError(t, conn.Close())

	select {
	case err := <-errCh:
		require.NoError(t, err)
	case got := <-gotCh:
		assert.Equal(t, payload, got)
	case <-ctx.Done():
		require.FailNow(t, "timed out waiting for iroh stream payload")
	}
}

func TestManagedIroh_PauseCloseReopenAndHomeRelayOrdering(t *testing.T) {
	relay1 := httptest.NewServer(relayserver.New())
	t.Cleanup(relay1.Close)
	relay2 := httptest.NewServer(relayserver.New())
	t.Cleanup(relay2.Close)

	netKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)

	// Start A with only relay2 reachable so it adopts relay2 as its home relay,
	// while B uses relay2 as well.
	fxA := newManagedIrohFixture(t, netKey, []string{relay2.URL})
	fxB := newManagedIrohFixture(t, netKey, []string{relay2.URL})

	updatesCh := fxA.tr.TicketUpdates()
	require.Eventually(t, func() bool {
		return fxA.tr.Ticket() != "" && fxA.tr.RelayConnected() &&
			fxB.tr.Ticket() != "" && fxB.tr.RelayConnected()
	}, 10*time.Second, 20*time.Millisecond)

	// Drain initial ticket update.
	select {
	case <-updatesCh:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "initial TicketUpdates signal did not arrive")
	}
	initialTicket := fxA.tr.Ticket()
	assert.Equal(t, relay2.URL+"/", ticketHomeRelay(initialTicket))

	// Initial traffic over relay succeeds.
	exchangeOverIroh(t, fxA, fxB, "before-pause")

	// Track filters across Reopen.
	var inCalls, hsCalls atomic.Int32
	fxA.tr.SetIncomingFilter(func(string) bool {
		inCalls.Add(1)
		return true
	})
	fxA.tr.SetHandshakeFilter(func(string, crypto.PubKey) bool {
		hsCalls.Add(1)
		return true
	})

	// PauseClose stops the endpoint; Dial fails fast with ErrNotRunning.
	require.NoError(t, fxA.tr.PauseClose(context.Background()))
	assert.False(t, fxA.tr.Running())
	assert.Empty(t, fxA.tr.Ticket())
	assert.False(t, fxA.tr.RelayConnected())
	_, err = fxA.tr.Dial(context.Background(), fxB.tr.Ticket())
	assert.ErrorIs(t, err, iroh.ErrNotRunning)

	// Reopen opens a fresh endpoint on the same TicketUpdates channel
	// and emits no spurious update when the ticket matches.
	require.NoError(t, fxA.tr.Reopen(context.Background()))
	assert.Equal(t, updatesCh, fxA.tr.TicketUpdates(), "TicketUpdates channel must stay stable across Reopen")
	require.Eventually(t, func() bool {
		return fxA.tr.Ticket() != "" && fxA.tr.RelayConnected()
	}, 10*time.Second, 20*time.Millisecond)
	assert.Equal(t, initialTicket, fxA.tr.Ticket(), "ticket must stay unchanged across reopen on same home relay")
	assert.Never(t, func() bool {
		select {
		case <-updatesCh:
			return true
		default:
			return false
		}
	}, 150*time.Millisecond, 10*time.Millisecond, "unchanged ticket must not emit a spurious TicketUpdates signal")

	// Reopened endpoint dials B cleanly.
	exchangeOverIroh(t, fxA, fxB, "after-reopen")

	// With multiple relays configured, GetIroh places the last observed
	// home relay (relay2) ahead of relay1 while preserving fallbacks.
	fxA.cfg.sdk.P2P.Global.RelayURLs = []string{relay1.URL, relay2.URL}
	assert.Equal(t, []string{relay2.URL, relay1.URL}, fxA.cfg.GetIroh().RelayURLs)

	// Reopen when PauseClose never ran (freeze inside grace) closes the old endpoint first.
	require.NoError(t, fxA.tr.Reopen(context.Background()))
	require.Eventually(t, func() bool {
		return fxA.tr.Ticket() != "" && fxA.tr.RelayConnected()
	}, 10*time.Second, 20*time.Millisecond)
	exchangeOverIroh(t, fxA, fxB, "after-direct-reopen")

	// Verify filters remained attached on the reopened endpoint by dialing A from a fresh endpoint C.
	fxC := newManagedIrohFixture(t, netKey, []string{relay1.URL, relay2.URL})
	require.Eventually(t, func() bool {
		return fxC.tr.Ticket() != "" && fxC.tr.RelayConnected()
	}, 10*time.Second, 20*time.Millisecond)
	exchangeOverIroh(t, fxC, fxA, "inbound-to-reopened")
	assert.Positive(t, inCalls.Load(), "incoming filter must survive Reopen")
	assert.Positive(t, hsCalls.Load(), "handshake filter must survive Reopen")
}

type hangingCloseIroh struct {
	iroh.Iroh
	unblock chan struct{}
	once    sync.Once
}

func (h *hangingCloseIroh) Init(*app.App) error            { return nil }
func (h *hangingCloseIroh) Run(context.Context) error      { return nil }
func (h *hangingCloseIroh) Ticket() string                 { return "" }
func (h *hangingCloseIroh) TicketUpdates() <-chan struct{} { return make(chan struct{}) }
func (h *hangingCloseIroh) RelayConnected() bool           { return false }
func (h *hangingCloseIroh) SetAccepter(transport.Accepter) {}
func (h *hangingCloseIroh) SetIncomingFilter(func(string) bool) {
}
func (h *hangingCloseIroh) SetHandshakeFilter(func(string, crypto.PubKey) bool) {
}
func (h *hangingCloseIroh) Close(context.Context) error {
	<-h.unblock
	return nil
}
func (h *hangingCloseIroh) release() {
	h.once.Do(func() { close(h.unblock) })
}

func TestManagedIroh_PauseCloseIsBounded(t *testing.T) {
	hung := &hangingCloseIroh{unblock: make(chan struct{})}
	t.Cleanup(hung.release)

	tr := newManagedIroh()
	tr.closeTimeout = 50 * time.Millisecond
	tr.newInner = func() iroh.Iroh { return hung }

	a := new(app.App)
	require.NoError(t, tr.Init(a))
	require.NoError(t, tr.Run(context.Background()))
	assert.True(t, tr.Running())

	start := time.Now()
	err := tr.PauseClose(context.Background())
	elapsed := time.Since(start)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Less(t, elapsed, 400*time.Millisecond, "PauseClose must not wait unbounded on hung inner Close")
	assert.False(t, tr.Running())
}

func TestManagedIroh_CloseWaitsForDetachedPauseClose(t *testing.T) {
	hung := &hangingCloseIroh{unblock: make(chan struct{})}
	t.Cleanup(hung.release)

	tr := newManagedIroh()
	tr.closeTimeout = time.Second
	tr.newInner = func() iroh.Iroh { return hung }

	a := new(app.App)
	require.NoError(t, tr.Init(a))
	require.NoError(t, tr.Run(context.Background()))

	// Cancel PauseClose's parent ctx mid-close so closeWithBudget returns early
	// while inner.Close is still finishing.
	pctx, pcancel := context.WithCancel(context.Background())
	pauseDone := make(chan error, 1)
	go func() {
		pauseDone <- tr.PauseClose(pctx)
	}()
	require.Eventually(t, func() bool { return !tr.Running() }, time.Second, 5*time.Millisecond)
	pcancel()
	assert.ErrorIs(t, <-pauseDone, context.Canceled)

	// Close must wait for the detached inner.Close goroutine to finish.
	closeDone := make(chan error, 1)
	go func() {
		closeDone <- tr.Close(context.Background())
	}()
	select {
	case err := <-closeDone:
		require.FailNowf(t, "Close returned before detached inner.Close finished", "err=%v", err)
	case <-time.After(60 * time.Millisecond):
	}
	hung.release()
	select {
	case err := <-closeDone:
		require.NoError(t, err)
	case <-time.After(time.Second):
		require.FailNow(t, "Close did not finish after detached inner.Close unblocked")
	}
}

func TestReorderRelayURLs(t *testing.T) {
	relays := []string{"https://r1.example.com", "https://r2.example.com", "https://r3.example.com"}

	assert.Equal(t, []string{"https://r2.example.com", "https://r1.example.com", "https://r3.example.com"},
		reorderRelayURLs(relays, "https://r2.example.com/"))
	assert.Equal(t, relays, reorderRelayURLs(relays, "https://r1.example.com/"))
	assert.Equal(t, relays, reorderRelayURLs(relays, "https://unknown.example.com/"))
	assert.Equal(t, relays, reorderRelayURLs(relays, ""))
	// Original slice must remain unmodified.
	assert.Equal(t, []string{"https://r1.example.com", "https://r2.example.com", "https://r3.example.com"}, relays)
}
