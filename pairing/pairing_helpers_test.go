package pairing

import (
	"context"
	"crypto/ed25519"
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"net/url"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anyproto/any-sync/util/crypto"
	"github.com/gtank/ristretto255"
	"github.com/stretchr/testify/require"
	"github.com/tmc/go-iroh/iroh"
	"github.com/tmc/go-iroh/key"
	"github.com/tmc/go-iroh/netaddr"
	"github.com/tmc/go-iroh/relay"
	"github.com/tmc/go-iroh/relayserver"
)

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

func (t *pipeTransport) closeAsSender(_ string, _ <-chan struct{}) {
	t.closeOnce.Do(func() { _ = t.conn.Close() })
}

func (t *pipeTransport) closeAsReceiver(_ string) {
	t.closeOnce.Do(func() { _ = t.conn.Close() })
}

func (t *pipeTransport) abortNow() {
	t.closeOnce.Do(func() { _ = t.conn.Close() })
}

func (t *pipeTransport) closeConnOnly() {
	t.closeOnce.Do(func() { _ = t.conn.Close() })
}

func (t *pipeTransport) peerCloseError(_ error) error {
	return ErrPeerDisconnected
}

func (t *pipeTransport) isTransientRefusal(_ error) bool {
	return false
}

type hookPipeTransport struct {
	*pipeTransport
	onWrite func(typ string) error
}

func (t *hookPipeTransport) writeFrame(body []byte) error {
	if t.onWrite != nil {
		if typ, err := parseEnvelope(body); err == nil {
			if herr := t.onWrite(typ); herr != nil {
				return herr
			}
		}
	}
	return t.pipeTransport.writeFrame(body)
}

type pipeFixture struct {
	jConn     net.Conn
	hConn     net.Conn
	p         payload
	scannerID [32]byte
}

type tcpProxy struct {
	ln     net.Listener
	target string
	delay  time.Duration
	mu     sync.Mutex
	frozen map[int]*atomic.Bool
	n      int
}

func (p *tcpProxy) url() string { return "http://" + p.ln.Addr().String() }

func (p *tcpProxy) freeze(i int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if f := p.frozen[i]; f != nil {
		f.Store(true)
	}
}

func (p *tcpProxy) serve(c net.Conn, fz *atomic.Bool) {
	up, err := net.Dial("tcp", p.target)
	if err != nil {
		_ = c.Close()
		return
	}
	pipe := func(dst, src net.Conn) {
		type chunk struct {
			at time.Time
			b  []byte
		}
		ch := make(chan chunk, 4096)
		go func() {
			for ck := range ch {
				time.Sleep(time.Until(ck.at))
				if fz.Load() {
					continue
				}
				if _, err := dst.Write(ck.b); err != nil {
					break
				}
			}
			_ = dst.Close()
			for range ch {
			}
		}()
		buf := make([]byte, 32<<10)
		for {
			n, err := src.Read(buf)
			if n > 0 {
				ch <- chunk{time.Now().Add(p.delay), slices.Clone(buf[:n])}
			}
			if err != nil {
				if err != io.EOF {
					_ = src.Close()
				}
				close(ch)
				return
			}
		}
	}
	go pipe(up, c)
	pipe(c, up)
}

type sessionRig struct {
	h *HolderSession
	j *JoinerSession
}

func (r sessionRig) advance(t *testing.T, stage string) {
	t.Helper()
	const w = 15 * time.Second
	waitHolderState(t, r.h, HolderStateAwaitingApproval, w)
	if stage == "awaiting_approval" {
		return
	}
	code, err := r.h.Approve()
	require.NoError(t, err)
	waitJoinerState(t, r.j, JoinerStateAwaitingCode, w)
	if stage == "awaiting_code" {
		return
	}
	require.NoError(t, r.j.SubmitCode(code))
	waitJoinerState(t, r.j, JoinerStateOffered, w)
	if stage == "offered" {
		return
	}
	require.NoError(t, r.j.ConfirmOffer())
	waitJoinerState(t, r.j, JoinerStateGranted, w)
	waitHolderState(t, r.h, HolderStateGranted, w)
}

func startJoinerOnPipe(cfg JoinerConfig, conn net.Conn, p payload, scannerID [32]byte) (*JoinerSession, error) {
	if err := validateJoinerConfig(cfg); err != nil {
		return nil, err
	}
	p.raw = slices.Clone(p.raw)
	stepTTL, maxLife := cfg.Timeouts.resolve()
	maxDead := time.Now().Add(maxLife)
	s := newJoinerSession(cfg, stepTTL, maxDead, JoinerStateConnected)
	s.relayURL = p.relayURL
	go s.runConnected(&pipeTransport{conn: conn}, p, scannerID)
	return s, nil
}

func startHolderOnPipe(cfg HolderConfig, conn net.Conn, p payload, scannerID [32]byte) (*HolderSession, error) {
	var err error
	if cfg, err = validateAndSanitizeHolderConfig(cfg); err != nil {
		return nil, err
	}
	p.raw = slices.Clone(p.raw)
	stepTTL, maxLife := cfg.Timeouts.resolve()
	maxDead := time.Now().Add(maxLife)
	s := newHolderSession(cfg, stepTTL, maxDead)
	s.relayURL = p.relayURL
	go s.runConnected(&pipeTransport{conn: conn}, p, scannerID)
	return s, nil
}

func nonZeroScalarFromUniform(uniform []byte) (*ristretto255.Scalar, error) {
	s, err := ristretto255.NewScalar().SetUniformBytes(uniform)
	if err != nil {
		return nil, err
	}
	if s.Equal(ristretto255.NewScalar()) == 1 {
		return nil, fmt.Errorf("%w: zero scalar", ErrProtocolError)
	}
	return s, nil
}

func newCPaceHolderFromUniform(th [32]byte, code string, scalarUniform []byte) (*cpaceHolder, error) {
	rh, err := nonZeroScalarFromUniform(scalarUniform)
	if err != nil {
		return nil, err
	}
	return newCPaceHolderWithScalar(th, code, rh)
}

func cpaceJoinerExchangeFromUniform(th [32]byte, code string, yhBytes, scalarUniform []byte) (cpaceJoinerResult, error) {
	rj, err := nonZeroScalarFromUniform(scalarUniform)
	if err != nil {
		return cpaceJoinerResult{}, err
	}
	return cpaceJoinerExchangeWithScalar(th, code, yhBytes, rj)
}

func testEndpointID(t *testing.T) [32]byte {
	t.Helper()
	sk, err := key.GenerateSecretKey()
	require.NoError(t, err)
	return sk.Public().EndpointID().Bytes()
}

func testAccountKey(t *testing.T) (priv crypto.PrivKey, accountId string, seed []byte) {
	t.Helper()
	priv, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	raw, err := priv.Raw()
	require.NoError(t, err)
	return priv, priv.GetPublic().Account(), slices.Clone(raw[:ed25519.SeedSize])
}

func testPipePair(t *testing.T) pipeFixture {
	t.Helper()
	c1, c2 := net.Pipe()
	t.Cleanup(func() {
		_ = c1.Close()
		_ = c2.Close()
	})
	_, p, err := encodePayload(payload{
		displayerRole: roleHolder,
		displayerID:   testEndpointID(t),
		secret:        [16]byte{1, 2, 3, 4},
		relayURL:      "https://relay.any.org",
	}, false)
	require.NoError(t, err)
	return pipeFixture{jConn: c1, hConn: c2, p: p, scannerID: testEndpointID(t)}
}

func waitJoinerState(t *testing.T, s *JoinerSession, want JoinerState, timeout time.Duration) JoinerSnapshot {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		snap := s.Snapshot()
		if snap.State == want || (snap.State.Terminal() && snap.State != want) {
			require.Equal(t, want, snap.State, "unexpected terminal error: %v", snap.Error)
			return snap
		}
		time.Sleep(10 * time.Millisecond)
	}
	snap := s.Snapshot()
	require.Equal(t, want, snap.State, "timed out waiting for joiner state %s (got %s, err=%v)", want, snap.State, snap.Error)
	return snap
}

func waitHolderState(t *testing.T, s *HolderSession, want HolderState, timeout time.Duration) HolderSnapshot {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		snap := s.Snapshot()
		if snap.State == want || (snap.State.Terminal() && snap.State != want) {
			require.Equal(t, want, snap.State, "unexpected terminal error: %v", snap.Error)
			return snap
		}
		time.Sleep(10 * time.Millisecond)
	}
	snap := s.Snapshot()
	require.Equal(t, want, snap.State, "timed out waiting for holder state %s (got %s, err=%v)", want, snap.State, snap.Error)
	return snap
}

func startTestRelay(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(relayserver.New())
	t.Cleanup(srv.Close)
	return srv
}

func startProxy(t *testing.T, target string, delay time.Duration) *tcpProxy {
	t.Helper()
	u, err := url.Parse(target)
	require.NoError(t, err)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	p := &tcpProxy{ln: ln, target: u.Host, delay: delay, frozen: map[int]*atomic.Bool{}}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			p.mu.Lock()
			fz := &atomic.Bool{}
			p.frozen[p.n] = fz
			p.n++
			p.mu.Unlock()
			go p.serve(c, fz)
		}
	}()
	return p
}

func startRig(t *testing.T, relayURL string, joinerDisplays bool, to Timeouts) sessionRig {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	priv, acc, _ := testAccountKey(t)
	hc := HolderConfig{RelayURLs: []string{relayURL}, AllowInsecure: true, SignKey: priv, AccountId: acc, NetworkId: "n", Timeouts: to}
	jc := JoinerConfig{RelayURLs: []string{relayURL}, AllowInsecure: true, Peer: PeerInfo{Name: "Dev"}, NetworkId: "n", Timeouts: to}
	var (
		r   sessionRig
		err error
	)
	if joinerDisplays {
		jc.Mode, hc.Mode = ModeDisplay, ModeScan
		r.j, err = StartJoiner(ctx, jc)
		require.NoError(t, err)
		hc.Payload = r.j.Snapshot().Payload
		r.h, err = StartHolder(ctx, hc)
		require.NoError(t, err)
	} else {
		hc.Mode, jc.Mode = ModeDisplay, ModeScan
		r.h, err = StartHolder(ctx, hc)
		require.NoError(t, err)
		jc.Payload = r.h.Snapshot().Payload
		r.j, err = StartJoiner(ctx, jc)
		require.NoError(t, err)
	}
	return r
}

func rawScanner(t *testing.T, ctx context.Context, p payload) (*iroh.Endpoint, netaddr.EndpointAddr) {
	t.Helper()
	u, err := netaddr.ParseRelayURL(p.relayURL)
	require.NoError(t, err)
	sk, err := key.GenerateSecretKey()
	require.NoError(t, err)
	ep, err := iroh.Bind(ctx, iroh.WithSecretKey(sk), iroh.WithoutIPTransports(), iroh.WithoutNetReport(),
		iroh.WithRelayMode(relay.ModeCustomURLs(u)))
	require.NoError(t, err)
	require.NoError(t, waitRelayConnected(ctx, ep, false))
	id, err := key.NewEndpointID(p.displayerID)
	require.NoError(t, err)
	return ep, netaddr.NewEndpointAddr(id).WithRelayURL(u)
}

func drainConn(c net.Conn) {
	buf := make([]byte, 4096)
	for {
		if _, err := c.Read(buf); err != nil {
			return
		}
	}
}

func settleGoroutines(base int, within time.Duration) int {
	deadline := time.Now().Add(within)
	for {
		runtime.GC()
		n := runtime.NumGoroutine() - base
		if n <= 0 || time.Now().After(deadline) {
			return n
		}
		time.Sleep(20 * time.Millisecond)
	}
}
