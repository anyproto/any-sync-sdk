package pairing

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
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

func (r abortReason) valid() bool {
	switch r {
	case abortRejected, abortWrongCode, abortBusy, abortExpired, abortProtocolError:
		return true
	default:
		return false
	}
}

func (r abortReason) toError() error {
	switch r {
	case abortRejected:
		return ErrRejected
	case abortWrongCode:
		return ErrWrongCode
	case abortBusy:
		return ErrBusy
	case abortExpired:
		return ErrExpired
	case abortProtocolError:
		return ErrProtocolError
	default:
		return ErrProtocolError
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
	closeAsSender(reason string)
	closeAsReceiver(reason string)
	abortNow()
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

func (t *irohTransport) closeAsSender(reason string) {
	t.closeOnce.Do(func() {
		t.writeMu.Lock()
		_ = t.stream.Close()
		t.writeMu.Unlock()

		// Wait briefly for the peer to consume the terminal frame and close
		// the QUIC connection before shutting down the endpoint, otherwise
		// Endpoint.Shutdown can drop the last unsent packets.
		timer := time.NewTimer(gracefulCloseWait)
		select {
		case <-t.conn.Context().Done():
			timer.Stop()
		case <-timer.C:
		}
		_ = t.conn.CloseWithError(0, reason)
		shutdownEndpoint(t.ep)
	})
}

func (t *irohTransport) closeAsReceiver(reason string) {
	t.closeOnce.Do(func() {
		_ = t.conn.CloseWithError(0, reason)
		// Allow RelayActor to flush CONNECTION_CLOSE over the relay WebSocket
		// before Endpoint.Shutdown cancels serveCtx.
		time.Sleep(receiverCloseFlush)
		shutdownEndpoint(t.ep)
	})
}

func (t *irohTransport) abortNow() {
	t.closeOnce.Do(func() {
		if t.conn != nil {
			_ = t.conn.CloseWithError(0, "aborted")
		}
		if t.ep != nil {
			shutdownEndpoint(t.ep)
		}
	})
}

type pipeTransport struct {
	conn      net.Conn
	writeMu   sync.Mutex
	closeOnce sync.Once
}

func (t *pipeTransport) readFrame(maxLen int) ([]byte, error) {
	return readFramed(t.conn, maxLen)
}

func (t *pipeTransport) writeFrame(body []byte) error {
	t.writeMu.Lock()
	defer t.writeMu.Unlock()
	_ = t.conn.SetWriteDeadline(time.Now().Add(frameWriteTimeout))
	err := writeFramed(t.conn, body)
	_ = t.conn.SetWriteDeadline(time.Time{})
	return err
}

func (t *pipeTransport) closeAsSender(_ string) {
	t.closeOnce.Do(func() { _ = t.conn.Close() })
}

func (t *pipeTransport) closeAsReceiver(_ string) {
	t.closeOnce.Do(func() { _ = t.conn.Close() })
}

func (t *pipeTransport) abortNow() {
	t.closeOnce.Do(func() { _ = t.conn.Close() })
}

type acceptedPeer struct {
	tr        pairTransport
	scannerID [32]byte
}

type displayerBind struct {
	ep          *iroh.Endpoint
	payload     Payload
	encoded     string
	winnerCh    chan acceptedPeer
	acceptStop  context.CancelFunc
	acceptDone  chan struct{}
	slotClaimed atomic.Bool
	inFlight    atomic.Int32
}

func bindDisplayer(ctx context.Context, role Role, relayURLs []string, allowInsecure bool) (*displayerBind, error) {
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
		rURL, err := netaddr.ParseRelayURL(normURL)
		if err != nil {
			lastErr = err
			continue
		}
		sk, err := key.GenerateSecretKey()
		if err != nil {
			return nil, fmt.Errorf("generate endpoint key: %w", err)
		}
		cand, err := iroh.Bind(ctx,
			iroh.WithSecretKey(sk),
			iroh.WithoutIPTransports(),
			iroh.WithoutNetReport(),
			iroh.WithProxy(iroh.ProxyFromEnvironment),
			iroh.WithALPNs(ALPN),
			iroh.WithRelayMode(relay.ModeCustomURLs(rURL)),
			iroh.WithTransportConfig(&iroh.QUICTransportConfig{MaxIncomingStreams: 1}),
		)
		if err != nil {
			lastErr = err
			continue
		}

		// Fast-fail on dead/503 relays only while another candidate URL remains
		// so a single broken relay does not burn the full timeout or spin retries.
		fastFail := i < len(urls)-1
		waitCtx, cancel := context.WithTimeout(ctx, relayConnectTimeout)
		err = waitRelayConnected(waitCtx, cand, fastFail)
		cancel()
		if err == nil {
			ep = cand
			chosenURL = normURL
			break
		}
		lastErr = err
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

	encoded, payload, err := EncodePayload(Payload{
		DisplayerRole: role,
		DisplayerID:   ep.ID().Bytes(),
		Secret:        secret,
		RelayURL:      chosenURL,
	}, allowInsecure)
	if err != nil {
		shutdownEndpoint(ep)
		return nil, err
	}

	acceptCtx, acceptStop := context.WithCancel(context.Background())
	db := &displayerBind{
		ep:         ep,
		payload:    payload,
		encoded:    encoded,
		winnerCh:   make(chan acceptedPeer, 1),
		acceptStop: acceptStop,
		acceptDone: make(chan struct{}),
	}
	go db.acceptLoop(acceptCtx)
	return db, nil
}

func (db *displayerBind) stopAccept() {
	db.acceptStop()
}

func (db *displayerBind) shutdownUnused() {
	db.acceptStop()
	shutdownEndpoint(db.ep)
	<-db.acceptDone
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
		go db.handleIncoming(ctx, in)
	}
}

func (db *displayerBind) handleIncoming(ctx context.Context, in *iroh.Incoming) {
	defer db.inFlight.Add(-1)

	initCtx, cancel := context.WithTimeout(ctx, preInitTimeout)
	defer cancel()

	accepting, err := in.Accept()
	if err != nil {
		in.Refuse()
		return
	}
	conn, err := accepting.Connection(initCtx)
	if err != nil {
		return
	}
	stream, err := conn.AcceptStream(initCtx)
	if err != nil {
		_ = conn.CloseWithError(0, "no stream")
		return
	}

	_ = stream.SetDeadline(time.Now().Add(preInitTimeout))
	frame, err := readFramed(stream, maxPreInitFrame)
	if err != nil {
		_ = conn.CloseWithError(0, "bad init")
		return
	}
	var msg initMsg
	if err := json.Unmarshal(frame, &msg); err != nil || msg.Type != "init" || len(msg.MAC) != 32 {
		_ = conn.CloseWithError(0, "bad init")
		return
	}

	scannerID := conn.RemoteID().Bytes()
	wantMAC, err := InitMAC(db.payload.Secret, db.payload.DisplayerID, scannerID, db.payload.Raw)
	if err != nil || !hmac.Equal(msg.MAC, wantMAC[:]) {
		_ = conn.CloseWithError(0, "bad init")
		return
	}
	_ = stream.SetDeadline(time.Time{})

	if !db.slotClaimed.CompareAndSwap(false, true) {
		body, _ := json.Marshal(abortMsg{Type: "abort", Reason: abortBusy})
		_ = stream.SetWriteDeadline(time.Now().Add(frameWriteTimeout))
		_ = writeFramed(stream, body)
		_ = stream.Close()
		timer := time.NewTimer(gracefulCloseWait)
		select {
		case <-conn.Context().Done():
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
		tr.abortNow()
	}
}

type dialResult struct {
	tr        pairTransport
	scannerID [32]byte
}

func dialDisplayer(ctx context.Context, p Payload, allowInsecure bool) (dialResult, error) {
	normURL, err := NormalizeRelayURL(p.RelayURL, allowInsecure)
	if err != nil {
		return dialResult{}, fmt.Errorf("%w: %v", ErrBadPayload, err)
	}
	rURL, err := netaddr.ParseRelayURL(normURL)
	if err != nil {
		return dialResult{}, fmt.Errorf("%w: %v", ErrBadPayload, err)
	}
	displayerID, err := key.NewEndpointID(p.DisplayerID)
	if err != nil {
		return dialResult{}, fmt.Errorf("%w: %v", ErrBadPayload, err)
	}

	sk, err := key.GenerateSecretKey()
	if err != nil {
		return dialResult{}, fmt.Errorf("generate endpoint key: %w", err)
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
		return dialResult{}, fmt.Errorf("%w: %v", ErrRelayUnreachable, err)
	}

	waitCtx, waitCancel := context.WithTimeout(ctx, relayConnectTimeout)
	err = waitRelayConnected(waitCtx, ep, false)
	waitCancel()
	if err != nil {
		shutdownEndpoint(ep)
		if ctx.Err() != nil {
			return dialResult{}, ctx.Err()
		}
		return dialResult{}, fmt.Errorf("%w: %v", ErrRelayUnreachable, err)
	}

	addr := netaddr.NewEndpointAddr(displayerID).WithRelayURL(rURL)
	conn, err := ep.Connect(ctx, addr, ALPN)
	if err != nil {
		shutdownEndpoint(ep)
		if ctx.Err() != nil {
			return dialResult{}, ctx.Err()
		}
		return dialResult{}, fmt.Errorf("%w: %v", ErrRelayUnreachable, err)
	}
	stream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		_ = conn.CloseWithError(0, "open stream failed")
		shutdownEndpoint(ep)
		return dialResult{}, fmt.Errorf("%w: %v", ErrPeerDisconnected, err)
	}

	scannerID := ep.ID().Bytes()
	mac, err := InitMAC(p.Secret, p.DisplayerID, scannerID, p.Raw)
	if err != nil {
		_ = conn.CloseWithError(0, "init failed")
		shutdownEndpoint(ep)
		return dialResult{}, err
	}
	initBody, err := json.Marshal(initMsg{Type: "init", MAC: mac[:]})
	if err != nil {
		_ = conn.CloseWithError(0, "init failed")
		shutdownEndpoint(ep)
		return dialResult{}, err
	}

	tr := &irohTransport{ep: ep, conn: conn, stream: stream}
	if err := tr.writeFrame(initBody); err != nil {
		tr.abortNow()
		return dialResult{}, fmt.Errorf("%w: %v", ErrPeerDisconnected, err)
	}
	return dialResult{tr: tr, scannerID: scannerID}, nil
}

func normalizeRelayList(relayURLs []string, allowInsecure bool) ([]string, error) {
	if len(relayURLs) == 0 {
		return nil, ErrDisabled
	}
	out := make([]string, 0, len(relayURLs))
	for _, raw := range relayURLs {
		norm, err := NormalizeRelayURL(raw, allowInsecure)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrBadPayload, err)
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
	if err := json.Unmarshal(frame, &msg); err != nil || !msg.Reason.valid() {
		return ErrProtocolError
	}
	return msg.Reason.toError()
}

func sendTerminalAndClose(tr pairTransport, body []byte, reason string) {
	if tr == nil {
		return
	}
	_ = tr.writeFrame(body)
	tr.closeAsSender(reason)
}

func sendAbortAndClose(tr pairTransport, reason abortReason) {
	sendTerminalAndClose(tr, marshalAbort(reason), string(reason))
}
