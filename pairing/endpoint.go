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

	relayConnectTimeout = 4 * time.Second
	preInitTimeout      = 5 * time.Second
	gracefulCloseWait   = 2 * time.Second
	receiverCloseFlush  = 50 * time.Millisecond
	frameWriteTimeout   = 2 * time.Second
)

type abortReason string

const (
	abortRejected      abortReason = "rejected"
	abortWrongCode     abortReason = "wrong_code"
	abortBusy          abortReason = "busy"
	abortExpired       abortReason = "expired"
	abortProtocolError abortReason = "protocol_error"
)

func (r abortReason) toError() (error, bool) {
	switch r {
	case abortRejected:
		return ErrRejected, true
	case abortWrongCode:
		return ErrWrongCode, true
	case abortBusy:
		return ErrBusy, true
	case abortExpired:
		return ErrExpired, true
	case abortProtocolError:
		return ErrProtocolError, true
	default:
		return ErrProtocolError, false
	}
}

type wireEnvelope struct {
	Type string `json:"type"`
}

type initMsg struct {
	Type string `json:"type"`
	MAC  []byte `json:"mac"`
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
	peerCloseError(err error) error
}

type irohTransport struct {
	ep     *iroh.Endpoint
	conn   *iroh.Conn
	stream *iroh.Stream

	writeMu   sync.Mutex
	closeOnce sync.Once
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

		// Wait briefly for the peer's stream FIN (signaled by readerDone) or
		// connection close so both unilateral and simultaneous endings flush in
		// one RTT instead of sitting out the fallback timer.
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
		shutdownEndpoint(t.ep)
	})
}

func (t *irohTransport) closeAsReceiver(reason string) {
	t.closeOnce.Do(func() {
		// Half-close the stream first so the sender's reader observes EOF
		// immediately and closes the QUIC connection cleanly.
		t.writeMu.Lock()
		_ = t.stream.Close()
		t.writeMu.Unlock()

		timer := time.NewTimer(gracefulCloseWait)
		select {
		case <-t.conn.Context().Done():
			timer.Stop()
		case <-timer.C:
		}
		_ = t.conn.CloseWithError(0, reason)
		time.Sleep(receiverCloseFlush)
		shutdownEndpoint(t.ep)
	})
}

func (t *irohTransport) abortNow() {
	t.closeOnce.Do(func() {
		if t.conn != nil {
			_ = t.conn.CloseWithError(0, "aborted")
			time.Sleep(receiverCloseFlush)
		}
		if t.ep != nil {
			shutdownEndpoint(t.ep)
		}
	})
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

type acceptedPeer struct {
	tr        pairTransport
	scannerID [32]byte
}

type displayerBind struct {
	ep           *iroh.Endpoint
	payload      payload
	encoded      string
	winnerCh     chan acceptedPeer
	acceptStop   context.CancelFunc
	acceptDone   chan struct{}
	inFlightCtx  context.Context
	inFlightStop context.CancelFunc
	inFlightWG   sync.WaitGroup

	closeWhy    atomic.Pointer[abortReason]
	closing     atomic.Bool
	closedAny   atomic.Bool
	slotClaimed atomic.Bool
	inFlight    atomic.Int32
}

func (db *displayerBind) stopAccept() {
	db.inFlightStop()
	db.acceptStop()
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

func (db *displayerBind) shutdownUnused(reason abortReason) {
	db.closeWhy.Store(&reason)
	db.closing.Store(true)
	db.inFlightStop()
	db.inFlightWG.Wait()

	// Drain any winner that passed init right as the session cancelled or
	// expired so it receives an explicit abort/close instead of hanging until
	// QUIC idle timeout.
	select {
	case winner := <-db.winnerCh:
		db.closedAny.Store(true)
		_ = winner.tr.writeFrame(marshalAbort(reason))
		if it, ok := winner.tr.(*irohTransport); ok {
			it.writeMu.Lock()
			_ = it.stream.Close()
			it.writeMu.Unlock()
			_ = it.conn.CloseWithError(0, string(reason))
		} else {
			winner.tr.abortNow()
		}
	default:
	}

	// Keep acceptLoop refusing late handshakes and RelayActor alive briefly so
	// every CONNECTION_CLOSE flushes before Endpoint.Shutdown cancels serveCtx.
	time.Sleep(receiverCloseFlush)
	db.acceptStop()
	shutdownEndpoint(db.ep)
	<-db.acceptDone
	db.payload.zero()
}

func (db *displayerBind) acceptLoop(ctx context.Context) {
	defer close(db.acceptDone)
	for {
		in, err := db.ep.AcceptIncoming(ctx)
		if err != nil {
			return
		}
		if db.closing.Load() {
			db.closedAny.Store(true)
			in.Refuse()
			continue
		}
		if db.slotClaimed.Load() {
			in.Refuse()
			continue
		}
		if db.inFlight.Add(1) > maxPreProofInFlight {
			db.inFlight.Add(-1)
			in.Refuse()
			continue
		}
		db.inFlightWG.Add(1)
		go db.handleIncoming(db.inFlightCtx, in)
	}
}

func (db *displayerBind) handleIncoming(ctx context.Context, in *iroh.Incoming) {
	defer db.inFlightWG.Done()
	defer db.inFlight.Add(-1)

	// One total deadline covers handshake completion, stream open, and reading
	// the initial admission frame.
	deadline := time.Now().Add(preInitTimeout)
	initCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()

	accepting, err := in.Accept()
	if err != nil {
		in.Refuse()
		return
	}
	conn, err := accepting.Connection(initCtx)
	if err != nil {
		db.closedAny.Store(true)
		in.Refuse()
		return
	}
	stopCancelClose := context.AfterFunc(ctx, func() {
		db.closedAny.Store(true)
		_ = conn.CloseWithError(0, db.closeReason())
	})
	if ctx.Err() != nil {
		stopCancelClose()
		db.closedAny.Store(true)
		_ = conn.CloseWithError(0, db.closeReason())
		return
	}

	stream, err := conn.AcceptStream(initCtx)
	if err != nil {
		stopCancelClose()
		_ = conn.CloseWithError(0, "no stream")
		return
	}

	_ = stream.SetDeadline(deadline)
	frame, err := readFramed(stream, maxPreInitFrame)
	if err != nil {
		stopCancelClose()
		_ = conn.CloseWithError(0, "bad init")
		return
	}
	var msg initMsg
	if err := json.Unmarshal(frame, &msg); err != nil || msg.Type != "init" || len(msg.MAC) != 32 {
		stopCancelClose()
		_ = conn.CloseWithError(0, "bad init")
		return
	}

	scannerID := conn.RemoteID().Bytes()
	wantMAC, err := initMAC(db.payload.secret, db.payload.displayerID, scannerID, db.payload.raw)
	if err != nil || !hmac.Equal(msg.MAC, wantMAC[:]) {
		stopCancelClose()
		_ = conn.CloseWithError(0, "bad init")
		return
	}
	_ = stream.SetDeadline(time.Time{})

	if !stopCancelClose() {
		db.closedAny.Store(true)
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
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
		_ = conn.CloseWithError(0, "busy")
		return
	}

	tr := &irohTransport{ep: db.ep, conn: conn, stream: stream}
	select {
	case db.winnerCh <- acceptedPeer{tr: tr, scannerID: scannerID}:
	case <-ctx.Done():
		db.closedAny.Store(true)
		_ = conn.CloseWithError(0, db.closeReason())
	}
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
	inFlightCtx, inFlightStop := context.WithCancel(context.Background())
	db = &displayerBind{
		ep:           ep,
		payload:      p,
		encoded:      encoded,
		winnerCh:     make(chan acceptedPeer, 1),
		acceptStop:   acceptStop,
		acceptDone:   make(chan struct{}),
		inFlightCtx:  inFlightCtx,
		inFlightStop: inFlightStop,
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

	addr := netaddr.NewEndpointAddr(displayerID).WithRelayURL(rURL)
	conn, err := ep.Connect(ctx, addr, ALPN)
	if err != nil {
		shutdownEndpoint(ep)
		if ctx.Err() != nil {
			return acceptedPeer{}, ctx.Err()
		}
		if mapped := classifyPeerCloseError(err); mapped != nil {
			return acceptedPeer{}, mapped
		}
		// Relay connection succeeded above, so a Connect failure means the
		// displaying peer is unreachable or gone; omit raw go-iroh text so
		// the ephemeral endpoint id never reaches logs.
		return acceptedPeer{}, ErrPeerDisconnected
	}
	stream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		mapped := classifyPeerCloseError(err)
		if mapped == nil {
			mapped = classifyPeerCloseError(context.Cause(conn.Context()))
		}
		_ = conn.CloseWithError(0, "open stream failed")
		shutdownEndpoint(ep)
		if mapped != nil {
			return acceptedPeer{}, mapped
		}
		return acceptedPeer{}, ErrPeerDisconnected
	}

	scannerID := ep.ID().Bytes()
	mac, err := initMAC(p.secret, p.displayerID, scannerID, p.raw)
	if err != nil {
		_ = conn.CloseWithError(0, "init failed")
		shutdownEndpoint(ep)
		return acceptedPeer{}, err
	}
	initBody, err := json.Marshal(initMsg{Type: "init", MAC: mac[:]})
	if err != nil {
		_ = conn.CloseWithError(0, "init failed")
		shutdownEndpoint(ep)
		return acceptedPeer{}, err
	}

	tr := &irohTransport{ep: ep, conn: conn, stream: stream}
	if err := tr.writeFrame(initBody); err != nil {
		mapped := tr.peerCloseError(err)
		tr.abortNow()
		return acceptedPeer{}, mapped
	}
	return acceptedPeer{tr: tr, scannerID: scannerID}, nil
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
	// RFC 9000 §10.2.3: when a server calls CloseWithError (in.Refuse) before
	// 1-RTT handshake confirmation, QUIC transmits transport error 0x0c
	// (APPLICATION_ERROR) with an empty reason phrase.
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
	err, ok := msg.Reason.toError()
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
