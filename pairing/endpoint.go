package pairing

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tmc/go-iroh/iroh"
	"github.com/tmc/go-iroh/key"
	"github.com/tmc/go-iroh/netaddr"
	"github.com/tmc/go-iroh/relay"
)

const (
	maxPreInitFrame     = 256
	maxFrame            = 4096
	maxPreProofInFlight = 8
	maxDrainIncoming    = 32
)

// Package-level transport timings default to the production wire limits and
// may be shortened inside same-package unit tests.
var (
	relayConnectTimeout  = 4 * time.Second
	preInitTimeout       = 5 * time.Second
	gracefulCloseWait    = 2 * time.Second
	receiverCloseFlush   = 50 * time.Millisecond
	frameWriteTimeout    = 2 * time.Second
	shutdownHandshakeCap = 1 * time.Second
	claimedShutdownCap   = 150 * time.Millisecond
	drainIncomingBudget  = 20 * time.Millisecond
	admissionAckTimeout  = 2 * time.Second
	admissionRetryBudget = 6 * time.Second
	admissionRetryDelay  = 150 * time.Millisecond
)

type abortReason string

const (
	abortRejected      abortReason = "rejected"
	abortWrongCode     abortReason = "wrong_code"
	abortBusy          abortReason = "busy"
	abortExpired       abortReason = "expired"
	abortProtocolError abortReason = "protocol_error"
)

func (r abortReason) toError() (ok bool, err error) {
	switch r {
	case abortRejected:
		return true, ErrRejected
	case abortWrongCode:
		return true, ErrWrongCode
	case abortBusy:
		return true, ErrBusy
	case abortExpired:
		return true, ErrExpired
	case abortProtocolError:
		return true, ErrProtocolError
	default:
		return false, ErrProtocolError
	}
}

type wireEnvelope struct {
	Type string `json:"type"`
}

type initMsg struct {
	Type string `json:"type"`
	MAC  []byte `json:"mac"`
}

type readyMsg struct {
	Type string `json:"type"`
}

type helloMsg struct {
	Type    string `json:"type"`
	Name    string `json:"name"`
	OS      string `json:"os,omitempty"`
	Version string `json:"version,omitempty"`
}

type codeReadyMsg struct {
	Type string `json:"type"`
	Yh   []byte `json:"yh"`
}

type codeProofMsg struct {
	Type string `json:"type"`
	Yj   []byte `json:"yj"`
	Tj   []byte `json:"tj"`
}

type offerMsg struct {
	Type        string `json:"type"`
	AccountId   string `json:"accountId"`
	AccountName string `json:"accountName,omitempty"`
	NetworkId   string `json:"networkId"`
	Sig         []byte `json:"sig"`
	ThMac       []byte `json:"thMac"`
}

type acceptMsg struct {
	Type string `json:"type"`
}

type grantMsg struct {
	Type       string `json:"type"`
	SealedSeed []byte `json:"sealedSeed"`
}

type doneMsg struct {
	Type   string `json:"type"`
	PeerId string `json:"peerId"`
}

type abortMsg struct {
	Type   string      `json:"type"`
	Reason abortReason `json:"reason"`
}

type pairTransport interface {
	readFrame(maxLen int) ([]byte, error)
	writeFrame(body []byte) error
	closeAsSender(reason string, readerDone <-chan struct{})
	closeAsReceiver(reason string)
	abortNow()
	closeConnOnly()
	peerCloseError(err error) error
	isTransientRefusal(err error) bool
}

type irohTransport struct {
	ep     *iroh.Endpoint
	conn   *iroh.Conn
	stream *iroh.Stream

	writeMu      sync.Mutex
	closeOnce    sync.Once
	ownsEndpoint bool
}

func (t *irohTransport) readFrame(maxLen int) ([]byte, error) {
	return readFramed(t.stream, maxLen)
}

func (t *irohTransport) writeFrame(body []byte) error {
	t.writeMu.Lock()
	defer t.writeMu.Unlock()
	_ = t.stream.SetWriteDeadline(time.Now().Add(frameWriteTimeout))
	err := writeFramed(t.stream, body)
	_ = t.stream.SetWriteDeadline(time.Time{})
	return err
}

func (t *irohTransport) closeAsSender(reason string, readerDone <-chan struct{}) {
	t.closeOnce.Do(func() {
		t.writeMu.Lock()
		_ = t.stream.Close()
		t.writeMu.Unlock()

		// Wait briefly for the peer's stream FIN or connection close so both
		// unilateral and simultaneous endings flush in one RTT.
		_ = t.stream.SetReadDeadline(time.Now().Add(gracefulCloseWait))
		timer := time.NewTimer(gracefulCloseWait)
		if readerDone != nil {
			select {
			case <-readerDone:
				timer.Stop()
			case <-t.conn.Context().Done():
				timer.Stop()
			case <-timer.C:
			}
		} else {
			select {
			case <-t.conn.Context().Done():
				timer.Stop()
			case <-timer.C:
			}
		}
		_ = t.conn.CloseWithError(0, reason)
		time.Sleep(receiverCloseFlush)
		if t.ownsEndpoint {
			shutdownEndpoint(t.ep)
		}
	})
}

func (t *irohTransport) closeAsReceiver(reason string) {
	t.closeOnce.Do(func() {
		// The receiver already parsed the final frame, so half-closing the
		// stream and closing the QUIC connection immediately wakes the sender
		// in one RTT even when the sender's reader is no longer running.
		t.writeMu.Lock()
		_ = t.stream.Close()
		t.writeMu.Unlock()
		_ = t.conn.CloseWithError(0, reason)
		time.Sleep(receiverCloseFlush)
		if t.ownsEndpoint {
			shutdownEndpoint(t.ep)
		}
	})
}

func (t *irohTransport) abortNow() {
	t.closeOnce.Do(func() {
		if t.conn != nil {
			_ = t.conn.CloseWithError(0, "aborted")
			time.Sleep(receiverCloseFlush)
		}
		if t.ownsEndpoint && t.ep != nil {
			shutdownEndpoint(t.ep)
		}
	})
}

func (t *irohTransport) closeConnOnly() {
	if t.conn != nil {
		_ = t.conn.CloseWithError(0, "retry")
	}
}

func (t *irohTransport) peerCloseError(err error) error {
	if mapped := classifyPeerCloseError(err); mapped != nil {
		return mapped
	}
	if t.conn != nil {
		if mapped := classifyPeerCloseError(context.Cause(t.conn.Context())); mapped != nil {
			return mapped
		}
	}
	return ErrPeerDisconnected
}

func (t *irohTransport) isTransientRefusal(err error) bool {
	if isTransientCapRefusal(err) {
		return true
	}
	if t.conn != nil {
		return isTransientCapRefusal(context.Cause(t.conn.Context()))
	}
	return false
}

type acceptedPeer struct {
	tr        pairTransport
	dialer    *scannerDialer
	scannerID [32]byte
}

type displayerBind struct {
	ep             *iroh.Endpoint
	payload        payload
	encoded        string
	winnerCh       chan acceptedPeer
	acceptStop     context.CancelFunc
	acceptDone     chan struct{}
	preClaimHsCtx  context.Context
	preClaimHsStop context.CancelFunc
	hsCtx          context.Context
	hsStop         context.CancelFunc
	inFlightCtx    context.Context
	inFlightStop   context.CancelFunc
	shutdownCtx    context.Context
	shutdownStop   context.CancelFunc
	inFlightWG     sync.WaitGroup
	shutdownOnce   sync.Once

	closeWhy    atomic.Pointer[abortReason]
	inFlight    atomic.Int32
	closing     atomic.Bool
	slotClaimed atomic.Bool
}

func (db *displayerBind) shutdownHandshakeTimeout() time.Duration {
	capDur := min(preInitTimeout, shutdownHandshakeCap)
	if db.slotClaimed.Load() {
		capDur = min(capDur, claimedShutdownCap)
	}
	return capDur
}

func (db *displayerBind) closeReason() string {
	if r := db.closeWhy.Load(); r != nil && *r != "" {
		return string(*r)
	}
	if db.slotClaimed.Load() {
		return string(abortBusy)
	}
	return string(abortRejected)
}

func (db *displayerBind) shutdown(reason abortReason) {
	db.shutdownOnce.Do(func() {
		if reason != "" {
			r := reason
			db.closeWhy.CompareAndSwap(nil, &r)
		}
		db.closing.Store(true)
		db.inFlightStop()
		db.shutdownStop()

		db.drainWinner()

		// Keep acceptLoop briefly answering already-in-flight dials so
		// handleIncoming returns the exact 1-RTT close reason.
		if !db.slotClaimed.Load() {
			time.Sleep(receiverCloseFlush)
		}

		// Stop acceptLoop before draining queued connections, replacing the
		// listener, and waiting on inFlightWG so acceptLoop never races Wait
		// and SetALPNs does not fail with ErrEndpointAcceptLoopInUse.
		db.acceptStop()
		<-db.acceptDone

		// Drain any connections already buffered in the active listener queue
		// before SetALPNs closes and discards that listener.
		db.drainQueuedIncoming()

		// Replace the listener with an empty ALPN set so late scanners fail
		// TLS ALPN negotiation instead of queueing in an unserved listener.
		_ = db.ep.SetALPNs([]string{})

		waitDone := make(chan struct{})
		go func() {
			db.inFlightWG.Wait()
			close(waitDone)
		}()
		capTimer := time.NewTimer(db.shutdownHandshakeTimeout())
		select {
		case <-waitDone:
			capTimer.Stop()
		case <-capTimer.C:
			db.preClaimHsStop()
			db.hsStop()
			<-waitDone
		}
		db.preClaimHsStop()
		db.hsStop()

		db.drainWinner()

		// Flush queued CONNECTION_CLOSE frames before shutting down the relay.
		time.Sleep(receiverCloseFlush)
		shutdownEndpoint(db.ep)
		db.payload.zero()
	})
}

func (db *displayerBind) drainQueuedIncoming() {
	deadline := time.Now().Add(drainIncomingBudget)
	for range maxDrainIncoming {
		rem := time.Until(deadline)
		if rem <= 0 {
			return
		}
		drainCtx, drainCancel := context.WithTimeout(context.Background(), min(2*time.Millisecond, rem))
		in, err := db.ep.AcceptIncoming(drainCtx)
		drainCancel()
		if err != nil {
			return
		}
		if db.inFlight.Add(1) > maxPreProofInFlight {
			db.inFlight.Add(-1)
			in.Refuse()
			continue
		}
		db.inFlightWG.Add(1)
		go db.closeQueuedIncoming(in)
	}
}

func (db *displayerBind) closeQueuedIncoming(in *iroh.Incoming) {
	defer db.inFlightWG.Done()
	defer db.inFlight.Add(-1)
	accepting, err := in.Accept()
	if err != nil {
		in.Refuse()
		return
	}
	hsCtx, cancel := context.WithTimeout(db.hsCtx, db.shutdownHandshakeTimeout())
	defer cancel()
	conn, err := accepting.Connection(hsCtx)
	if err != nil {
		return
	}
	_ = conn.CloseWithError(0, db.closeReason())
}

func (db *displayerBind) drainWinner() {
	select {
	case winner := <-db.winnerCh:
		r := abortReason(db.closeReason())
		_ = winner.tr.writeFrame(marshalAbort(r))
		if it, ok := winner.tr.(*irohTransport); ok {
			it.writeMu.Lock()
			_ = it.stream.Close()
			it.writeMu.Unlock()
			_ = it.conn.CloseWithError(0, string(r))
		} else {
			winner.tr.abortNow()
		}
	default:
	}
}

func (db *displayerBind) acceptLoop(ctx context.Context) {
	defer close(db.acceptDone)
	for {
		in, err := db.ep.AcceptIncoming(ctx)
		if err != nil {
			return
		}
		if db.inFlight.Add(1) > maxPreProofInFlight {
			db.inFlight.Add(-1)
			in.Refuse()
			continue
		}
		db.inFlightWG.Add(1)
		go db.handleIncoming(in)
	}
}

func (db *displayerBind) handleIncoming(in *iroh.Incoming) {
	defer db.inFlightWG.Done()
	defer db.inFlight.Add(-1)

	// One total deadline covers handshake completion, stream open, and reading
	// the initial admission frame. Pre-claim handshakes use preClaimHsCtx so
	// slot claim immediately cancels stalled strangers while post-claim dials
	// can still complete 1-RTT and receive an explicit "busy" close reason.
	parentHsCtx := db.preClaimHsCtx
	deadline := time.Now().Add(preInitTimeout)
	if db.slotClaimed.Load() {
		parentHsCtx = db.hsCtx
		deadline = time.Now().Add(min(preInitTimeout, shutdownHandshakeCap))
	}
	hsInitCtx, hsCancel := context.WithDeadline(parentHsCtx, deadline)
	defer hsCancel()

	accepting, err := in.Accept()
	if err != nil {
		return
	}
	conn, err := accepting.Connection(hsInitCtx)
	if err != nil {
		return
	}

	if db.closing.Load() || db.inFlightCtx.Err() != nil {
		_ = conn.CloseWithError(0, db.closeReason())
		return
	}
	if db.slotClaimed.Load() {
		_ = conn.CloseWithError(0, string(abortBusy))
		return
	}
	scannerID := conn.RemoteID().Bytes()
	initCtx, initCancel := context.WithDeadline(db.inFlightCtx, deadline)
	defer initCancel()

	stopCancelClose := context.AfterFunc(db.inFlightCtx, func() {
		_ = conn.CloseWithError(0, db.closeReason())
	})
	if db.inFlightCtx.Err() != nil {
		stopCancelClose()
		_ = conn.CloseWithError(0, db.closeReason())
		return
	}

	stream, err := conn.AcceptStream(initCtx)
	if err != nil {
		stopCancelClose()
		if db.inFlightCtx.Err() != nil {
			_ = conn.CloseWithError(0, db.closeReason())
		} else {
			_ = conn.CloseWithError(0, "no stream")
		}
		return
	}

	_ = stream.SetDeadline(deadline)
	frame, err := readFramed(stream, maxPreInitFrame)
	if err != nil {
		stopCancelClose()
		if db.inFlightCtx.Err() != nil {
			_ = conn.CloseWithError(0, db.closeReason())
		} else {
			_ = conn.CloseWithError(0, "bad init")
		}
		return
	}
	var msg initMsg
	if err := json.Unmarshal(frame, &msg); err != nil || msg.Type != "init" || len(msg.MAC) != 32 {
		stopCancelClose()
		_ = conn.CloseWithError(0, "bad init")
		return
	}

	wantMAC, err := initMAC(db.payload.secret, db.payload.displayerID, scannerID, db.payload.raw)
	if err != nil || !hmac.Equal(msg.MAC, wantMAC[:]) {
		stopCancelClose()
		_ = conn.CloseWithError(0, "bad init")
		return
	}
	_ = stream.SetDeadline(time.Time{})

	if !stopCancelClose() {
		_ = conn.CloseWithError(0, db.closeReason())
		return
	}

	if !db.slotClaimed.CompareAndSwap(false, true) {
		body := marshalAbort(abortBusy)
		_ = stream.SetWriteDeadline(time.Now().Add(frameWriteTimeout))
		_ = writeFramed(stream, body)
		_ = stream.Close()
		timer := time.NewTimer(gracefulCloseWait)
		select {
		case <-conn.Context().Done():
			timer.Stop()
		case <-db.shutdownCtx.Done():
			timer.Stop()
		case <-timer.C:
		}
		_ = conn.CloseWithError(0, string(abortBusy))
		return
	}

	// Dismiss already-handshaked pre-init connections immediately and cut
	// remaining pre-claim handshakes after shutdownHandshakeCap (1s) so
	// healthy losers still receive 1-RTT "busy" while stalled strangers clear.
	db.inFlightStop()
	time.AfterFunc(min(preInitTimeout, shutdownHandshakeCap), db.preClaimHsStop)

	tr := &irohTransport{ep: db.ep, conn: conn, stream: stream, ownsEndpoint: false}
	if err := tr.writeFrame(marshalReady()); err != nil && db.shutdownCtx.Err() != nil {
		_ = conn.CloseWithError(0, db.closeReason())
		return
	}
	select {
	case db.winnerCh <- acceptedPeer{tr: tr, scannerID: scannerID}:
	case <-db.shutdownCtx.Done():
		r := abortReason(db.closeReason())
		_ = tr.writeFrame(marshalAbort(r))
		tr.writeMu.Lock()
		_ = tr.stream.Close()
		tr.writeMu.Unlock()
		_ = conn.CloseWithError(0, string(r))
	}
}

type scannerDialer struct {
	ep            *iroh.Endpoint
	addr          netaddr.EndpointAddr
	initBody      []byte
	scannerID     [32]byte
	retryDeadline time.Time
}

func (d *scannerDialer) zero() {
	if d == nil {
		return
	}
	clear(d.initBody)
	d.initBody = nil
}

func (d *scannerDialer) dialOnce(ctx context.Context) (tr *irohTransport, retryable bool, err error) {
	conn, err := d.ep.Connect(ctx, d.addr, ALPN)
	if err != nil {
		if ctx.Err() != nil {
			return nil, false, ctx.Err()
		}
		if isTransientCapRefusal(err) {
			return nil, true, ErrBusy
		}
		if mapped := classifyPeerCloseError(err); mapped != nil {
			return nil, false, mapped
		}
		// Omit raw go-iroh text so ephemeral endpoint ids never reach logs.
		return nil, false, ErrPeerDisconnected
	}

	stream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		cause := context.Cause(conn.Context())
		_ = conn.CloseWithError(0, "open stream failed")
		if ctx.Err() != nil {
			return nil, false, ctx.Err()
		}
		if isTransientCapRefusal(err) || isTransientCapRefusal(cause) {
			return nil, true, ErrBusy
		}
		if mapped := classifyPeerCloseError(err); mapped != nil {
			return nil, false, mapped
		}
		if mapped := classifyPeerCloseError(cause); mapped != nil {
			return nil, false, mapped
		}
		return nil, false, ErrPeerDisconnected
	}

	tr = &irohTransport{ep: d.ep, conn: conn, stream: stream, ownsEndpoint: true}
	if err := tr.writeFrame(d.initBody); err != nil {
		cause := context.Cause(conn.Context())
		if isTransientCapRefusal(err) || isTransientCapRefusal(cause) {
			_ = conn.CloseWithError(0, "retry")
			return nil, true, ErrBusy
		}
		mapped := tr.peerCloseError(err)
		_ = conn.CloseWithError(0, "aborted")
		return nil, false, mapped
	}
	return tr, false, nil
}

func (d *scannerDialer) dial(ctx context.Context) (*irohTransport, error) {
	for {
		tr, retryable, err := d.dialOnce(ctx)
		if err == nil {
			return tr, nil
		}
		if retryable {
			rem := time.Until(d.retryDeadline)
			if rem <= 0 {
				shutdownEndpoint(d.ep)
				return nil, ErrBusy
			}
			if !sleepRetry(ctx, min(admissionRetryDelay, rem)) {
				shutdownEndpoint(d.ep)
				return nil, ctx.Err()
			}
			if !time.Now().Before(d.retryDeadline) {
				shutdownEndpoint(d.ep)
				return nil, ErrBusy
			}
			continue
		}
		shutdownEndpoint(d.ep)
		return nil, err
	}
}

func (d *scannerDialer) redial(cancelCh <-chan struct{}, expiresAt time.Time) (*irohTransport, error) {
	select {
	case <-cancelCh:
		shutdownEndpoint(d.ep)
		return nil, ErrRejected
	default:
	}
	if !time.Now().Before(expiresAt) {
		shutdownEndpoint(d.ep)
		return nil, ErrExpired
	}
	rem := time.Until(d.retryDeadline)
	if rem <= 0 {
		shutdownEndpoint(d.ep)
		return nil, ErrBusy
	}

	ctx, cancel := context.WithDeadline(context.Background(), expiresAt)
	defer cancel()
	go func() {
		select {
		case <-cancelCh:
			cancel()
		case <-ctx.Done():
		}
	}()
	if !sleepRetry(ctx, min(admissionRetryDelay, rem)) {
		shutdownEndpoint(d.ep)
		select {
		case <-cancelCh:
			return nil, ErrRejected
		default:
			return nil, ErrExpired
		}
	}
	if !time.Now().Before(d.retryDeadline) {
		shutdownEndpoint(d.ep)
		return nil, ErrBusy
	}
	tr, err := d.dial(ctx)
	if err != nil {
		select {
		case <-cancelCh:
			return nil, ErrRejected
		default:
			if !time.Now().Before(expiresAt) {
				return nil, ErrExpired
			}
			return nil, err
		}
	}
	return tr, nil
}

func bindDisplayer(ctx context.Context, r role, relayURLs []string, allowInsecure bool) (db *displayerBind, err error) {
	urls, err := normalizeRelayList(relayURLs, allowInsecure)
	if err != nil {
		return nil, err
	}

	var (
		ep        *iroh.Endpoint
		chosenURL string
		lastErr   error
	)
	for i, normURL := range urls {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		rURL, parseErr := netaddr.ParseRelayURL(normURL)
		if parseErr != nil {
			lastErr = parseErr
			continue
		}
		sk, keyErr := key.GenerateSecretKey()
		if keyErr != nil {
			return nil, fmt.Errorf("generate endpoint key: %w", keyErr)
		}
		cand, bindErr := iroh.Bind(ctx,
			iroh.WithSecretKey(sk),
			iroh.WithoutIPTransports(),
			iroh.WithoutNetReport(),
			iroh.WithProxy(iroh.ProxyFromEnvironment),
			iroh.WithALPNs(ALPN),
			iroh.WithRelayMode(relay.ModeCustomURLs(rURL)),
			iroh.WithTransportConfig(&iroh.QUICTransportConfig{MaxIncomingStreams: 1}),
		)
		if bindErr != nil {
			lastErr = bindErr
			continue
		}

		// Fast-fail on dead/503 relays only while another candidate URL remains
		// so a single broken relay does not burn the full timeout or spin retries.
		fastFail := i < len(urls)-1
		waitCtx, cancel := context.WithTimeout(ctx, relayConnectTimeout)
		waitErr := waitRelayConnected(waitCtx, cand, fastFail)
		cancel()
		if waitErr == nil {
			ep = cand
			chosenURL = normURL
			break
		}
		lastErr = waitErr
		shutdownEndpoint(cand)
	}
	if ep == nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("%w: %v", ErrRelayUnreachable, lastErr)
	}

	var secret [16]byte
	if _, err := io.ReadFull(rand.Reader, secret[:]); err != nil {
		shutdownEndpoint(ep)
		return nil, fmt.Errorf("generate pairing secret: %w", err)
	}

	encoded, p, err := encodePayload(payload{
		displayerRole: r,
		displayerID:   ep.ID().Bytes(),
		secret:        secret,
		relayURL:      chosenURL,
	}, allowInsecure)
	if err != nil {
		clear(secret[:])
		shutdownEndpoint(ep)
		return nil, err
	}

	acceptCtx, acceptStop := context.WithCancel(context.Background())
	preClaimHsCtx, preClaimHsStop := context.WithCancel(context.Background())
	hsCtx, hsStop := context.WithCancel(context.Background())
	inFlightCtx, inFlightStop := context.WithCancel(context.Background())
	shutdownCtx, shutdownStop := context.WithCancel(context.Background())
	db = &displayerBind{
		ep:             ep,
		payload:        p,
		encoded:        encoded,
		winnerCh:       make(chan acceptedPeer, 1),
		acceptStop:     acceptStop,
		acceptDone:     make(chan struct{}),
		preClaimHsCtx:  preClaimHsCtx,
		preClaimHsStop: preClaimHsStop,
		hsCtx:          hsCtx,
		hsStop:         hsStop,
		inFlightCtx:    inFlightCtx,
		inFlightStop:   inFlightStop,
		shutdownCtx:    shutdownCtx,
		shutdownStop:   shutdownStop,
	}
	go db.acceptLoop(acceptCtx)
	return db, nil
}

func dialDisplayer(ctx context.Context, p payload, allowInsecure bool) (peer acceptedPeer, err error) {
	normURL, err := NormalizeRelayURL(p.relayURL, allowInsecure)
	if err != nil {
		return acceptedPeer{}, fmt.Errorf("%w: %v", ErrBadPayload, err)
	}
	rURL, err := netaddr.ParseRelayURL(normURL)
	if err != nil {
		return acceptedPeer{}, fmt.Errorf("%w: %v", ErrBadPayload, err)
	}
	displayerID, err := key.NewEndpointID(p.displayerID)
	if err != nil {
		return acceptedPeer{}, fmt.Errorf("%w: %v", ErrBadPayload, err)
	}

	sk, err := key.GenerateSecretKey()
	if err != nil {
		return acceptedPeer{}, fmt.Errorf("generate endpoint key: %w", err)
	}
	ep, err := iroh.Bind(ctx,
		iroh.WithSecretKey(sk),
		iroh.WithoutIPTransports(),
		iroh.WithoutNetReport(),
		iroh.WithProxy(iroh.ProxyFromEnvironment),
		iroh.WithRelayMode(relay.ModeCustomURLs(rURL)),
		iroh.WithTransportConfig(&iroh.QUICTransportConfig{MaxIncomingStreams: 1}),
	)
	if err != nil {
		return acceptedPeer{}, fmt.Errorf("%w: %v", ErrRelayUnreachable, err)
	}

	waitCtx, waitCancel := context.WithTimeout(ctx, relayConnectTimeout)
	err = waitRelayConnected(waitCtx, ep, false)
	waitCancel()
	if err != nil {
		shutdownEndpoint(ep)
		if ctx.Err() != nil {
			return acceptedPeer{}, ctx.Err()
		}
		return acceptedPeer{}, fmt.Errorf("%w: %v", ErrRelayUnreachable, err)
	}

	scannerID := ep.ID().Bytes()
	mac, err := initMAC(p.secret, p.displayerID, scannerID, p.raw)
	if err != nil {
		shutdownEndpoint(ep)
		return acceptedPeer{}, err
	}
	initBody, err := json.Marshal(initMsg{Type: "init", MAC: mac[:]})
	if err != nil {
		shutdownEndpoint(ep)
		return acceptedPeer{}, err
	}

	dialer := &scannerDialer{
		ep:            ep,
		addr:          netaddr.NewEndpointAddr(displayerID).WithRelayURL(rURL),
		initBody:      initBody,
		scannerID:     scannerID,
		retryDeadline: time.Now().Add(admissionRetryBudget),
	}
	tr, err := dialer.dial(ctx)
	if err != nil {
		dialer.zero()
		return acceptedPeer{}, err
	}
	return acceptedPeer{tr: tr, dialer: dialer, scannerID: scannerID}, nil
}

func sleepRetry(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func isTransientCapRefusal(err error) bool {
	if err == nil {
		return false
	}
	if appErr, ok := iroh.AsApplicationError(err); ok && appErr.Remote {
		return appErr.Reason == "refused"
	}
	return strings.Contains(err.Error(), "APPLICATION_ERROR (remote)")
}

func classifyPeerCloseError(err error) error {
	if err == nil {
		return nil
	}
	if appErr, ok := iroh.AsApplicationError(err); ok && appErr.Remote {
		switch appErr.Reason {
		case "refused", string(abortBusy):
			return ErrBusy
		case string(abortRejected):
			return ErrRejected
		case string(abortExpired):
			return ErrExpired
		case string(abortProtocolError):
			return ErrProtocolError
		default:
			return nil
		}
	}
	// RFC 9000 §10.2.3: in.Refuse() before 1-RTT handshake confirmation sends
	// transport error 0x0c (APPLICATION_ERROR) with an empty reason phrase.
	if strings.Contains(err.Error(), "APPLICATION_ERROR (remote)") {
		return ErrBusy
	}
	return nil
}

func normalizeRelayList(relayURLs []string, allowInsecure bool) ([]string, error) {
	if len(relayURLs) == 0 {
		return nil, ErrDisabled
	}
	out := make([]string, 0, len(relayURLs))
	for _, raw := range relayURLs {
		norm, err := NormalizeRelayURL(raw, allowInsecure)
		if err != nil {
			return nil, fmt.Errorf("pairing: invalid configured relay url %q: %w", raw, err)
		}
		out = append(out, norm)
	}
	return out, nil
}

func waitRelayConnected(ctx context.Context, ep *iroh.Endpoint, fastFail bool) error {
	w := ep.HomeRelayStatus()
	for {
		if st := w.Current(); st != nil {
			if st.IsConnected() {
				return nil
			}
			if fastFail && st.LastError != nil {
				return st.LastError
			}
		}
		if _, err := w.Updated(ctx); err != nil {
			if st := w.Current(); st != nil && st.LastError != nil {
				return st.LastError
			}
			return err
		}
	}
}

func shutdownEndpoint(ep *iroh.Endpoint) {
	if ep == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), gracefulCloseWait)
	defer cancel()
	_ = ep.Shutdown(ctx)
}

func writeFramed(w io.Writer, body []byte) error {
	if len(body) == 0 || len(body) > maxFrame {
		return fmt.Errorf("%w: frame size %d out of bounds", ErrProtocolError, len(body))
	}
	buf := make([]byte, 2+len(body))
	binary.BigEndian.PutUint16(buf[:2], uint16(len(body)))
	copy(buf[2:], body)
	_, err := w.Write(buf)
	return err
}

func readFramed(r io.Reader, maxLen int) ([]byte, error) {
	var hdr [2]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := int(binary.BigEndian.Uint16(hdr[:]))
	if n == 0 || n > maxLen {
		return nil, fmt.Errorf("%w: frame length %d exceeds max %d", ErrProtocolError, n, maxLen)
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, err
	}
	return body, nil
}

func marshalReady() []byte {
	b, _ := json.Marshal(readyMsg{Type: "ready"})
	return b
}

func marshalAbort(reason abortReason) []byte {
	b, _ := json.Marshal(abortMsg{Type: "abort", Reason: reason})
	return b
}

func parseEnvelope(frame []byte) (string, error) {
	var env wireEnvelope
	if err := json.Unmarshal(frame, &env); err != nil || env.Type == "" {
		return "", ErrProtocolError
	}
	return env.Type, nil
}

func parseAbortError(frame []byte) error {
	var msg abortMsg
	if err := json.Unmarshal(frame, &msg); err != nil {
		return ErrProtocolError
	}
	ok, err := msg.Reason.toError()
	if !ok {
		return ErrProtocolError
	}
	return err
}

func sendTerminalAndClose(tr pairTransport, body []byte, reason string, readerDone <-chan struct{}) {
	if tr == nil {
		return
	}
	if err := tr.writeFrame(body); err != nil {
		tr.abortNow()
		return
	}
	tr.closeAsSender(reason, readerDone)
}

func sendAbortAndClose(tr pairTransport, reason abortReason, readerDone <-chan struct{}) {
	sendTerminalAndClose(tr, marshalAbort(reason), string(reason), readerDone)
}
