package pairing

import (
	"context"
	"crypto/ed25519"
	"crypto/hmac"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/anyproto/any-sync/util/crypto"
	"github.com/cheggaaa/mb/v3"

	"github.com/anyproto/any-sync-sdk/auth"
)

const (
	defaultStepTTL     = 2 * time.Minute
	defaultMaxLifetime = 10 * time.Minute
)

// Timeouts overrides session step and total lifetime deadlines. Zero fields use
// the defaults (2 minutes per step, 10 minutes overall).
type Timeouts struct {
	// StepTTL bounds each interactive step before advancing to the next state.
	StepTTL time.Duration
	// MaxLifetime caps total session duration across all steps.
	MaxLifetime time.Duration
}

func (t Timeouts) resolve() (stepTTL, maxLifetime time.Duration) {
	stepTTL = t.StepTTL
	if stepTTL <= 0 {
		stepTTL = defaultStepTTL
	}
	maxLifetime = t.MaxLifetime
	if maxLifetime <= 0 {
		maxLifetime = defaultMaxLifetime
	}
	if stepTTL > maxLifetime {
		stepTTL = maxLifetime
	}
	return stepTTL, maxLifetime
}

// JoinerState describes the lifecycle state of a JoinerSession.
type JoinerState string

const (
	// JoinerStateWaiting indicates a display-mode joiner is waiting for a holder to connect.
	JoinerStateWaiting JoinerState = "waiting"
	// JoinerStateConnected indicates the joiner sent hello and is waiting for holder approval.
	JoinerStateConnected JoinerState = "connected"
	// JoinerStateAwaitingCode indicates the holder approved and the joiner awaits SubmitCode.
	JoinerStateAwaitingCode JoinerState = "awaiting_code"
	// JoinerStateOffered indicates the holder's signed offer passed validation and awaits ConfirmOffer.
	JoinerStateOffered JoinerState = "offered"
	// JoinerStateGranted indicates the sealed account seed was decrypted and verified.
	JoinerStateGranted JoinerState = "granted"
	// JoinerStateCompleted indicates Complete wrote the done frame and committed local completion.
	JoinerStateCompleted JoinerState = "completed"
	// JoinerStateFailed indicates the session terminated unsuccessfully; Snapshot.Error gives the cause.
	JoinerStateFailed JoinerState = "failed"
)

// Terminal reports whether s is a terminal joiner state.
func (s JoinerState) Terminal() bool {
	return s == JoinerStateCompleted || s == JoinerStateFailed
}

// JoinerConfig configures StartJoiner.
type JoinerConfig struct {
	// OnChange, when non-nil, runs asynchronously on a serialized callback
	// goroutine whenever state changes. Signals are coalesced (always inspect
	// Snapshot), an already-queued callback may still run briefly after Cancel
	// returns, and closures referencing the variable StartJoiner assigns must
	// synchronize access (for example via atomic.Pointer). Any session method
	// is safe to call from OnChange.
	OnChange func()
	// OnGranted, when non-nil, runs once synchronously on the session goroutine
	// right after entering JoinerStateGranted, outside the session mutex, and
	// before reading any later frame or EOF from the peer. Intended for hosts
	// that auto-claim via TakeSeed. Return a non-nil error to zero any
	// unconsumed seed, fail, and abort the session with that error. A
	// concurrent Cancel can still fail the session before TakeSeed runs, so
	// always check TakeSeed's error. Never call mutating session methods
	// (Cancel, Fail, Complete, ConfirmOffer, SubmitCode) from OnGranted: doing
	// so permanently deadlocks the session goroutine and causes every later
	// Cancel call to hang as well. TakeSeed and Snapshot are safe.
	OnGranted func() error
	// CheckOffer, when non-nil, runs synchronously during offer validation
	// after the CPace MAC, account signature, and NetworkId match all succeed.
	// Return a non-nil error to reject the offer. Never call mutating session
	// methods from CheckOffer: doing so permanently deadlocks the session
	// goroutine and any subsequent Cancel call.
	CheckOffer func(Offer) error
	// RelayURLs lists the configured pairing relay URLs. Required in both
	// display mode (sequential failover) and scan mode (strict allowlist).
	RelayURLs []string
	// Payload is the ANYPAIR1 pairing token to dial in ModeScan.
	Payload string
	// NetworkId pins the expected any-sync network id. Required.
	NetworkId string
	// Mode selects ModeDisplay or ModeScan.
	Mode Mode
	// Peer describes this joining device shown to the holder during approval.
	Peer PeerInfo
	// Timeouts overrides step and total session deadlines when non-zero.
	Timeouts Timeouts
	// AllowInsecure permits http:// relay URLs for local testing.
	AllowInsecure bool
}

// JoinerSnapshot is an immutable view of a JoinerSession. It never exposes
// the account seed, and clears Payload once the session reaches a terminal state.
type JoinerSnapshot struct {
	ExpiresAt time.Time
	Error     error
	Offer     *Offer
	State     JoinerState
	Payload   string
	RelayURL  string
	PeerId    string
}

type joinerCmdKind uint8

const (
	joinerCmdSubmitCode joinerCmdKind = iota + 1
	joinerCmdConfirmOffer
	joinerCmdComplete
)

type joinerCmd struct {
	reply chan error
	value string
	kind  joinerCmdKind
}

type readEvent struct {
	frame []byte
	err   error
}

type changeNotifier struct {
	fn   func()
	wake *mb.MB[struct{}]
}

func (n *changeNotifier) signal() {
	if n == nil {
		return
	}
	_ = n.wake.TryAdd(struct{}{})
}

func (n *changeNotifier) close() {
	if n == nil {
		return
	}
	_ = n.wake.Close()
}

func (n *changeNotifier) run() {
	for {
		msgs, err := n.wake.Wait(context.Background())
		if len(msgs) > 0 {
			n.fn()
		}
		if err != nil {
			return
		}
	}
}

type joinerLoopState struct {
	tr            pairTransport
	stopRead      func()
	readerDone    <-chan struct{}
	clearSecrets  func()
	resetTimer    func()
	failAbort     func(abortReason, error)
	th            [32]byte
	yh            []byte
	yj            []byte
	keys          cpaceKeys
	offerInput    []byte
	codeProofSent bool
	acceptSent    bool
	receivedFrame bool
}

// JoinerSession runs the joining device side of a pairing exchange.
type JoinerSession struct {
	cfg      JoinerConfig
	stepTTL  time.Duration
	maxDead  time.Time
	cmdCh    chan joinerCmd
	cancelCh chan struct{}
	doneCh   chan struct{}
	notifier *changeNotifier

	cancelOnce sync.Once

	mu          sync.Mutex
	state       JoinerState
	payloadStr  string
	relayURL    string
	offer       *Offer
	peerId      string
	err         error
	expiresAt   time.Time
	seed        []byte
	seedClaimed bool
	completing  bool
}

// Snapshot returns a copy of the session's current public state.
func (s *JoinerSession) Snapshot() JoinerSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := JoinerSnapshot{
		ExpiresAt: s.expiresAt,
		Error:     s.err,
		State:     s.state,
		Payload:   s.payloadStr,
		RelayURL:  s.relayURL,
		PeerId:    s.peerId,
	}
	if s.offer != nil {
		cp := *s.offer
		snap.Offer = &cp
	}
	return snap
}

// SubmitCode submits the 6-digit verification code displayed by the holder.
func (s *JoinerSession) SubmitCode(code string) error {
	if err := ValidateCode(code); err != nil {
		return err
	}
	if s.getState() != JoinerStateAwaitingCode {
		return ErrInvalidState
	}
	return s.sendCmd(joinerCmdSubmitCode, code)
}

// ConfirmOffer confirms the holder's offered account and requests the seed.
func (s *JoinerSession) ConfirmOffer() error {
	if s.getState() != JoinerStateOffered {
		return ErrInvalidState
	}
	return s.sendCmd(joinerCmdConfirmOffer, "")
}

// TakeSeed claims the granted 32-byte account seed once and zeroes the
// session's internal copy immediately.
func (s *JoinerSession) TakeSeed() (accountId string, seed []byte, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.seedClaimed {
		return "", nil, ErrAlreadyClaimed
	}
	if s.state != JoinerStateGranted || len(s.seed) != ed25519.SeedSize || s.offer == nil {
		return "", nil, ErrInvalidState
	}
	if !time.Now().Before(s.expiresAt) {
		return "", nil, ErrInvalidState
	}
	seed = slices.Clone(s.seed)
	clear(s.seed)
	s.seed = nil
	s.seedClaimed = true
	return s.offer.AccountId, seed, nil
}

// Complete notifies the holder of the new device's peer id and finishes the
// pairing session cleanly. TakeSeed must have been called first.
func (s *JoinerSession) Complete(peerId string) error {
	if peerId == "" {
		return fmt.Errorf("%w: empty peerId", ErrProtocolError)
	}
	if err := ValidatePlainText(peerId, MaxPeerIDRunes); err != nil {
		return fmt.Errorf("%w: peerId: %v", ErrProtocolError, err)
	}
	return s.sendCmd(joinerCmdComplete, peerId)
}

// Fail records a caller-side failure (for example, a failed account boot after
// TakeSeed), zeroes any unconsumed seed, aborts the peer connection, and waits
// for transport teardown. Returns ErrInvalidState if the session is already
// terminal or committing completion.
func (s *JoinerSession) Fail(err error) error {
	if err == nil {
		err = ErrRejected
	}
	if !s.finishFailed(err) {
		if s.isCompleting() {
			<-s.doneCh
		}
		return ErrInvalidState
	}
	s.cancelOnce.Do(func() { close(s.cancelCh) })
	<-s.doneCh
	return nil
}

// Cancel aborts the session, immediately marks it failed (unless completion is
// already committed) and zeroes any unconsumed seed, then waits for bounded
// peer notification and transport/endpoint teardown (up to a few seconds when
// the peer or relay is unresponsive).
func (s *JoinerSession) Cancel() {
	s.finishFailed(ErrRejected)
	s.cancelOnce.Do(func() { close(s.cancelCh) })
	<-s.doneCh
}

func (s *JoinerSession) isCompleting() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.completing
}

func (s *JoinerSession) sendCmd(kind joinerCmdKind, value string) error {
	reply := make(chan error, 1)
	select {
	case s.cmdCh <- joinerCmd{kind: kind, value: value, reply: reply}:
		return <-reply
	case <-s.doneCh:
		return ErrInvalidState
	}
}

func (s *JoinerSession) runDisplay(db *displayerBind) {
	defer func() {
		s.closeNotifier()
		close(s.doneCh)
	}()
	stepTimer := time.NewTimer(time.Until(s.getExpiresAt()))
	defer stepTimer.Stop()

	for {
		select {
		case winner := <-db.winnerCh:
			if reason, stopped, err := s.checkStopped(stepTimer); stopped {
				s.finishFailed(err)
				sendAbortAndClose(winner.tr, reason, nil)
				db.shutdown(reason)
				return
			}
			s.runConnectedCore(winner.tr, copyDisplayPayload(db), winner.scannerID, nil)
			db.shutdown(abortBusy)
			return
		case cmd := <-s.cmdCh:
			cmd.reply <- ErrInvalidState
		case <-s.cancelCh:
			s.finishFailed(ErrRejected)
			db.shutdown(abortRejected)
			return
		case <-stepTimer.C:
			s.finishFailed(ErrExpired)
			db.shutdown(abortExpired)
			return
		}
	}
}

func (s *JoinerSession) runConnected(tr pairTransport, p payload, scannerID [32]byte) {
	s.runConnectedWithDialer(tr, p, scannerID, nil)
}

func (s *JoinerSession) runConnectedWithDialer(tr pairTransport, p payload, scannerID [32]byte, dialer *scannerDialer) {
	defer func() {
		s.closeNotifier()
		close(s.doneCh)
	}()
	s.runConnectedCore(tr, p, scannerID, dialer)
}

func (s *JoinerSession) runConnectedCore(tr pairTransport, p payload, scannerID [32]byte, dialer *scannerDialer) {
	var (
		st         joinerLoopState
		stopReader chan struct{}
		framesCh   <-chan readEvent
		readerDone <-chan struct{}
		stopOnce   sync.Once
		stopRead   func()
		helloBody  []byte
	)
	clearSecrets := func() {
		p.zero()
		dialer.zero()
		st.keys.zero()
		s.zeroSeed()
	}
	defer clearSecrets()

	startReader := func(cur pairTransport) {
		stopReader = make(chan struct{})
		framesCh, readerDone = startFrameReader(cur, stopReader)
		stopOnce = sync.Once{}
		stopRead = func() { stopOnce.Do(func() { close(stopReader) }) }
		st.tr = cur
		st.stopRead = stopRead
		st.readerDone = readerDone
	}
	defer func() {
		if stopRead != nil {
			stopRead()
		}
	}()

	failAbort := func(reason abortReason, err error) {
		s.finishFailed(err)
		clearSecrets()
		if stopRead != nil {
			stopRead()
		}
		sendAbortAndClose(st.tr, reason, st.readerDone)
	}

	var err error
	helloBody, err = json.Marshal(helloMsg{
		Type:    "hello",
		Name:    s.cfg.Peer.Name,
		OS:      s.cfg.Peer.OS,
		Version: s.cfg.Peer.Version,
	})
	if err != nil {
		s.finishFailed(ErrProtocolError)
		clearSecrets()
		tr.abortNow()
		return
	}
	th := transcriptHash(p.raw, scannerID, helloBody)
	p.zero()

	redial := func() bool {
		if dialer == nil {
			return false
		}
		if stopRead != nil {
			stopRead()
			<-readerDone
		}
		st.tr.closeConnOnly()
		nextTr, rerr := dialer.redial(s.cancelCh, s.getExpiresAt())
		if rerr != nil {
			s.finishFailed(rerr)
			clearSecrets()
			return false
		}
		startReader(nextTr)
		return true
	}

	writeHello := func() bool {
		for {
			if err := st.tr.writeFrame(helloBody); err != nil {
				if dialer != nil && st.tr.isTransientRefusal(err) {
					if redial() {
						continue
					}
					return false
				}
				mapped := drainAbortOr(framesCh, st.tr.peerCloseError(err))
				s.finishFailed(mapped)
				clearSecrets()
				st.tr.abortNow()
				return false
			}
			return true
		}
	}

	startReader(tr)
	if !writeHello() {
		return
	}
	s.advanceState(JoinerStateConnected)

	admitted := dialer == nil
	var (
		admTimer    *time.Timer
		admissionCh <-chan time.Time
	)
	if !admitted {
		admTimer = time.NewTimer(admissionAckTimeout)
		defer admTimer.Stop()
		admissionCh = admTimer.C
	}

	stepTimer := time.NewTimer(time.Until(s.getExpiresAt()))
	defer stepTimer.Stop()

	st.clearSecrets = clearSecrets
	st.resetTimer = func() { resetTimer(stepTimer, time.Until(s.getExpiresAt())) }
	st.failAbort = failAbort
	st.th = th

	for {
		select {
		case ev := <-framesCh:
			if reason, stopped, stopErr := s.checkStopped(stepTimer); stopped {
				failAbort(reason, stopErr)
				return
			}
			if ev.err != nil && !st.receivedFrame && dialer != nil && st.tr.isTransientRefusal(ev.err) {
				if !redial() || !writeHello() {
					return
				}
				if admTimer != nil {
					resetTimer(admTimer, admissionAckTimeout)
				}
				continue
			}
			if ev.err == nil && !admitted {
				st.receivedFrame = true
				dialer.zero()
				dialer = nil
				if s.handleAdmissionFrame(&st, ev.frame) {
					return
				}
				admitted = true
				admTimer.Stop()
				admissionCh = nil
				continue
			}
			if ev.err == nil && !st.receivedFrame {
				st.receivedFrame = true
				dialer.zero()
				dialer = nil
			}
			if s.handleFrame(&st, ev) {
				return
			}

		case <-admissionCh:
			if reason, stopped, stopErr := s.checkStopped(stepTimer); stopped {
				failAbort(reason, stopErr)
				return
			}
			s.finishFailed(st.tr.peerCloseError(nil))
			clearSecrets()
			if stopRead != nil {
				stopRead()
			}
			st.tr.abortNow()
			return

		case cmd := <-s.cmdCh:
			if reason, stopped, stopErr := s.checkStopped(stepTimer); stopped {
				cmd.reply <- ErrInvalidState
				failAbort(reason, stopErr)
				return
			}
			if s.handleCmd(&st, cmd) {
				return
			}

		case <-s.cancelCh:
			failAbort(abortRejected, ErrRejected)
			return

		case <-stepTimer.C:
			failAbort(abortExpired, ErrExpired)
			return
		}
	}
}

func (s *JoinerSession) handleAdmissionFrame(st *joinerLoopState, frame []byte) (done bool) {
	msgType, err := parseEnvelope(frame)
	if err != nil {
		st.failAbort(abortProtocolError, ErrProtocolError)
		return true
	}
	if msgType == "abort" {
		s.finishFailed(parseAbortError(frame))
		st.clearSecrets()
		st.tr.closeAsReceiver("abort")
		return true
	}
	if msgType != "ready" {
		st.failAbort(abortProtocolError, ErrProtocolError)
		return true
	}
	return false
}

func (s *JoinerSession) handleFrame(st *joinerLoopState, ev readEvent) (done bool) {
	if ev.err != nil {
		if errors.Is(ev.err, ErrProtocolError) {
			s.finishFailed(ErrProtocolError)
			st.clearSecrets()
			st.stopRead()
			sendAbortAndClose(st.tr, abortProtocolError, nil)
		} else {
			s.finishFailed(st.tr.peerCloseError(ev.err))
			st.clearSecrets()
			st.tr.abortNow()
		}
		return true
	}
	msgType, err := parseEnvelope(ev.frame)
	if err != nil {
		st.failAbort(abortProtocolError, ErrProtocolError)
		return true
	}
	if msgType == "abort" {
		err := parseAbortError(ev.frame)
		s.finishFailed(err)
		st.clearSecrets()
		st.tr.closeAsReceiver("abort")
		return true
	}

	switch s.getState() {
	case JoinerStateConnected:
		return s.handleConnectedFrame(st, msgType, ev.frame)
	case JoinerStateAwaitingCode:
		return s.handleAwaitingCodeFrame(st, msgType, ev.frame)
	case JoinerStateOffered:
		return s.handleOfferedFrame(st, msgType, ev.frame)
	case JoinerStateFailed, JoinerStateCompleted:
		st.failAbort(abortRejected, ErrRejected)
		return true
	default:
		st.failAbort(abortProtocolError, ErrProtocolError)
		return true
	}
}

func (s *JoinerSession) handleConnectedFrame(st *joinerLoopState, msgType string, frame []byte) bool {
	if msgType != "code_ready" {
		st.failAbort(abortProtocolError, ErrProtocolError)
		return true
	}
	var msg codeReadyMsg
	if err := json.Unmarshal(frame, &msg); err != nil {
		st.failAbort(abortProtocolError, ErrProtocolError)
		return true
	}
	if _, err := decodeNonIdentityElement(msg.Yh); err != nil {
		st.failAbort(abortProtocolError, ErrProtocolError)
		return true
	}
	st.yh = slices.Clone(msg.Yh)
	s.advanceState(JoinerStateAwaitingCode)
	st.resetTimer()
	return false
}

func (s *JoinerSession) handleAwaitingCodeFrame(st *joinerLoopState, msgType string, frame []byte) bool {
	if !st.codeProofSent || msgType != "offer" {
		st.failAbort(abortProtocolError, ErrProtocolError)
		return true
	}
	var msg offerMsg
	if err := json.Unmarshal(frame, &msg); err != nil {
		st.failAbort(abortProtocolError, ErrProtocolError)
		return true
	}
	offer := Offer{
		AccountId:   msg.AccountId,
		AccountName: msg.AccountName,
		NetworkId:   msg.NetworkId,
	}
	if err := offer.Validate(); err != nil {
		st.failAbort(abortProtocolError, ErrBadOffer)
		return true
	}
	st.offerInput = buildOfferInput(st.th, st.yh, st.yj, offer)
	wantThMac := computeHolderOfferMAC(st.keys.hConfirm, st.offerInput)
	if !hmac.Equal(msg.ThMac, wantThMac[:]) {
		st.failAbort(abortWrongCode, ErrWrongCode)
		return true
	}
	// Verify Ed25519 signature before NetworkId/CheckOffer so AccountId is a
	// valid StrKey address.
	if err := verifyOfferSig(offer.AccountId, st.offerInput, msg.Sig); err != nil {
		st.failAbort(abortProtocolError, ErrBadOffer)
		return true
	}
	if offer.NetworkId != s.cfg.NetworkId {
		st.failAbort(abortRejected, ErrNetworkMismatch)
		return true
	}
	if s.cfg.CheckOffer != nil {
		if err := s.cfg.CheckOffer(offer); err != nil {
			st.failAbort(abortRejected, err)
			return true
		}
	}
	if reason, ok, err := s.setOfferAndAdvance(offer); !ok {
		st.failAbort(reason, err)
		return true
	}
	st.resetTimer()
	return false
}

func (s *JoinerSession) handleOfferedFrame(st *joinerLoopState, msgType string, frame []byte) bool {
	if !st.acceptSent || msgType != "grant" {
		st.failAbort(abortProtocolError, ErrProtocolError)
		return true
	}
	var msg grantMsg
	if err := json.Unmarshal(frame, &msg); err != nil {
		st.failAbort(abortProtocolError, ErrProtocolError)
		return true
	}
	seed, err := openSeed(st.keys.grantKey, msg.SealedSeed, st.offerInput)
	if err != nil {
		st.failAbort(abortProtocolError, ErrBadOffer)
		return true
	}
	derivedId, rawKey, err := auth.AccountFromSeed(seed)
	clear(rawKey)
	if err != nil || derivedId != s.getOfferAccountId() {
		clear(seed)
		st.failAbort(abortProtocolError, ErrBadOffer)
		return true
	}
	if reason, ok, err := s.setSeedAndAdvance(seed); !ok {
		clear(seed)
		st.failAbort(reason, err)
		return true
	}
	st.keys.zero()
	if s.cfg.OnGranted != nil {
		if err := s.cfg.OnGranted(); err != nil {
			st.failAbort(abortRejected, err)
			return true
		}
	}
	st.resetTimer()
	return false
}

func (s *JoinerSession) handleCmd(st *joinerLoopState, cmd joinerCmd) (done bool) {
	switch cmd.kind {
	case joinerCmdSubmitCode:
		if s.getState() != JoinerStateAwaitingCode || st.codeProofSent {
			cmd.reply <- ErrInvalidState
			return false
		}
		res, err := cpaceJoinerExchange(st.th, cmd.value, st.yh)
		if err != nil {
			cmd.reply <- err
			return false
		}
		st.yj = res.yj
		st.keys = res.keys
		res.keys.zero()
		body, err := json.Marshal(codeProofMsg{Type: "code_proof", Yj: st.yj, Tj: res.tj[:]})
		if err != nil {
			cmd.reply <- ErrProtocolError
			return false
		}
		if err := st.tr.writeFrame(body); err != nil {
			mapped := st.tr.peerCloseError(err)
			s.finishFailed(mapped)
			st.clearSecrets()
			cmd.reply <- mapped
			st.tr.abortNow()
			return true
		}
		st.codeProofSent = true
		cmd.reply <- nil

	case joinerCmdConfirmOffer:
		if s.getState() != JoinerStateOffered || st.acceptSent {
			cmd.reply <- ErrInvalidState
			return false
		}
		body, _ := json.Marshal(acceptMsg{Type: "accept"})
		if err := st.tr.writeFrame(body); err != nil {
			mapped := st.tr.peerCloseError(err)
			s.finishFailed(mapped)
			st.clearSecrets()
			cmd.reply <- mapped
			st.tr.abortNow()
			return true
		}
		st.acceptSent = true
		cmd.reply <- nil

	case joinerCmdComplete:
		reason, fatal, err := s.beginComplete()
		if err != nil {
			if fatal {
				st.clearSecrets()
				st.stopRead()
				sendAbortAndClose(st.tr, reason, st.readerDone)
			}
			cmd.reply <- err
			return fatal
		}
		body, _ := json.Marshal(doneMsg{Type: "done", PeerId: cmd.value})
		if err := st.tr.writeFrame(body); err != nil {
			mapped := st.tr.peerCloseError(err)
			s.abortComplete(mapped)
			st.clearSecrets()
			cmd.reply <- mapped
			st.tr.abortNow()
			return true
		}
		s.commitComplete(cmd.value)
		st.clearSecrets()
		st.stopRead()
		st.tr.closeAsSender("done", st.readerDone)
		cmd.reply <- nil
		return true
	}
	return false
}

func (s *JoinerSession) checkStopped(stepTimer *time.Timer) (reason abortReason, stopped bool, err error) {
	return checkSessionStopped(s.cancelCh, s.getState().Terminal(), stepTimer, s.getExpiresAt())
}

func (s *JoinerSession) getState() JoinerState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state
}

func (s *JoinerSession) getExpiresAt() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.expiresAt
}

func (s *JoinerSession) getOfferAccountId() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.offer == nil {
		return ""
	}
	return s.offer.AccountId
}

func (s *JoinerSession) zeroSeed() {
	s.mu.Lock()
	clear(s.seed)
	s.seed = nil
	s.mu.Unlock()
}

func (s *JoinerSession) advanceState(next JoinerState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state.Terminal() {
		return
	}
	changed := s.state != next
	s.state = next
	s.expiresAt = nextStepExpiry(time.Now(), s.maxDead, s.stepTTL)
	if changed {
		s.notifier.signal()
	}
}

func (s *JoinerSession) setOfferAndAdvance(offer Offer) (reason abortReason, ok bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state.Terminal() {
		return abortRejected, false, ErrRejected
	}
	now := time.Now()
	if !now.Before(s.expiresAt) {
		return abortExpired, false, ErrExpired
	}
	cp := offer
	s.offer = &cp
	s.state = JoinerStateOffered
	s.expiresAt = nextStepExpiry(now, s.maxDead, s.stepTTL)
	s.notifier.signal()
	return "", true, nil
}

func (s *JoinerSession) setSeedAndAdvance(seed []byte) (reason abortReason, ok bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state.Terminal() {
		return abortRejected, false, ErrRejected
	}
	now := time.Now()
	if !now.Before(s.expiresAt) {
		return abortExpired, false, ErrExpired
	}
	s.seed = seed
	s.state = JoinerStateGranted
	s.expiresAt = nextStepExpiry(now, s.maxDead, s.stepTTL)
	s.notifier.signal()
	return "", true, nil
}

func (s *JoinerSession) beginComplete() (reason abortReason, fatal bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state == JoinerStateGranted && !s.seedClaimed {
		return "", false, ErrInvalidState
	}
	if s.state.Terminal() || s.completing {
		return "", false, ErrInvalidState
	}
	select {
	case <-s.cancelCh:
		s.finishFailedLocked(ErrRejected)
		return abortRejected, true, ErrInvalidState
	default:
	}
	if !time.Now().Before(s.expiresAt) {
		s.finishFailedLocked(ErrExpired)
		return abortExpired, true, ErrInvalidState
	}
	if s.state != JoinerStateGranted {
		return "", false, ErrInvalidState
	}
	s.completing = true
	return "", false, nil
}

func (s *JoinerSession) commitComplete(peerId string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.completing = false
	clear(s.seed)
	s.seed = nil
	s.payloadStr = ""
	s.peerId = peerId
	s.state = JoinerStateCompleted
	s.err = nil
	s.notifier.signal()
}

func (s *JoinerSession) abortComplete(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.completing = false
	clear(s.seed)
	s.seed = nil
	s.payloadStr = ""
	if s.state.Terminal() {
		return
	}
	s.state = JoinerStateFailed
	s.err = err
	s.notifier.signal()
}

func (s *JoinerSession) finishFailed(err error) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.finishFailedLocked(err)
}

func (s *JoinerSession) finishFailedLocked(err error) bool {
	clear(s.seed)
	s.seed = nil
	s.payloadStr = ""
	if s.state.Terminal() || s.completing {
		return false
	}
	s.state = JoinerStateFailed
	s.err = err
	s.notifier.signal()
	return true
}

func (s *JoinerSession) closeNotifier() {
	s.mu.Lock()
	s.notifier.close()
	s.mu.Unlock()
}

// HolderState describes the lifecycle state of a HolderSession.
type HolderState string

const (
	// HolderStateWaiting indicates the holder is waiting for the joiner's hello frame.
	HolderStateWaiting HolderState = "waiting"
	// HolderStateAwaitingApproval indicates hello arrived and Approve awaits user consent.
	HolderStateAwaitingApproval HolderState = "awaiting_approval"
	// HolderStateAwaitingCode indicates Approve drew a code and awaits the joiner's CPace proof.
	HolderStateAwaitingCode HolderState = "awaiting_code"
	// HolderStateAwaitingAccept indicates the holder sent the signed offer and awaits accept.
	HolderStateAwaitingAccept HolderState = "awaiting_accept"
	// HolderStateGranted indicates the sealed account seed was sent and awaits done.
	HolderStateGranted HolderState = "granted"
	// HolderStateCompleted indicates the joiner confirmed boot with done.
	HolderStateCompleted HolderState = "completed"
	// HolderStateFailed indicates the session terminated unsuccessfully; Snapshot.Error gives the cause.
	HolderStateFailed HolderState = "failed"
)

// Terminal reports whether s is a terminal holder state.
func (s HolderState) Terminal() bool {
	return s == HolderStateCompleted || s == HolderStateFailed
}

// HolderConfig configures StartHolder.
type HolderConfig struct {
	// SignKey is the running account's Ed25519 private signing key. Required.
	SignKey crypto.PrivKey
	// OnWrongCode, when non-nil, runs synchronously when the joiner submits a
	// wrong verification code, right before the session burns. Keep it fast.
	// Never call mutating session methods (Cancel, Approve) from OnWrongCode:
	// doing so permanently deadlocks the session goroutine and any subsequent
	// Cancel call.
	OnWrongCode func()
	// OnChange, when non-nil, runs asynchronously on a serialized callback
	// goroutine whenever state changes. Signals are coalesced (always inspect
	// Snapshot), an already-queued callback may still run briefly after Cancel
	// returns, and closures referencing the variable StartHolder assigns must
	// synchronize access (for example via atomic.Pointer). Any session method
	// is safe to call from OnChange.
	OnChange func()
	// RelayURLs lists the configured pairing relay URLs. Required in both
	// display mode (sequential failover) and scan mode (strict allowlist).
	RelayURLs []string
	// Payload is the ANYPAIR1 pairing token to dial in ModeScan.
	Payload string
	// AccountId is the StrKey account address matching SignKey. Required.
	AccountId string
	// AccountName is an optional display name included in the account offer.
	// Disallowed characters are stripped and overly long names are truncated so
	// an account with an unusual profile name can still pair.
	AccountName string
	// NetworkId is the any-sync network id advertised in the offer. Required.
	NetworkId string
	// Mode selects ModeDisplay or ModeScan.
	Mode Mode
	// Timeouts overrides step and total session deadlines when non-zero.
	Timeouts Timeouts
	// AllowInsecure permits http:// relay URLs for local testing.
	AllowInsecure bool
}

// HolderSnapshot is an immutable view of a HolderSession. Payload and Code are
// cleared once the session reaches a terminal state.
type HolderSnapshot struct {
	ExpiresAt time.Time
	Error     error
	Peer      *PeerInfo
	State     HolderState
	Payload   string
	RelayURL  string
	Code      string
	PeerId    string
	KeySent   bool
}

type holderApproveCmd struct {
	reply chan holderApproveReply
}

type holderApproveReply struct {
	err  error
	code string
}

type holderLoopState struct {
	tr            pairTransport
	stopRead      func()
	readerDone    <-chan struct{}
	clearSecrets  func()
	resetTimer    func()
	failAbort     func(abortReason, error)
	p             *payload
	cpace         *cpaceHolder
	offerInput    []byte
	keys          cpaceKeys
	th            [32]byte
	scannerID     [32]byte
	receivedFrame bool
}

// HolderSession runs the account-holding device side of a pairing exchange.
type HolderSession struct {
	cfg       HolderConfig
	stepTTL   time.Duration
	maxDead   time.Time
	approveCh chan holderApproveCmd
	cancelCh  chan struct{}
	doneCh    chan struct{}
	notifier  *changeNotifier

	cancelOnce sync.Once

	mu         sync.Mutex
	state      HolderState
	payloadStr string
	relayURL   string
	peer       *PeerInfo
	code       string
	peerId     string
	err        error
	expiresAt  time.Time
	keySent    bool
}

// Snapshot returns a copy of the session's current public state.
func (s *HolderSession) Snapshot() HolderSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := HolderSnapshot{
		ExpiresAt: s.expiresAt,
		Error:     s.err,
		State:     s.state,
		Payload:   s.payloadStr,
		RelayURL:  s.relayURL,
		Code:      s.code,
		PeerId:    s.peerId,
		KeySent:   s.keySent,
	}
	if s.peer != nil {
		cp := *s.peer
		snap.Peer = &cp
	}
	return snap
}

// Approve approves the connected joiner, draws a 6-digit verification code,
// starts CPace, and returns the code to display to the user.
func (s *HolderSession) Approve() (string, error) {
	if s.getState() != HolderStateAwaitingApproval {
		return "", ErrInvalidState
	}
	reply := make(chan holderApproveReply, 1)
	select {
	case s.approveCh <- holderApproveCmd{reply: reply}:
		res := <-reply
		return res.code, res.err
	case <-s.doneCh:
		return "", ErrInvalidState
	}
}

// Cancel aborts the session, immediately marks it failed and clears any
// displayed code or token, then waits for bounded peer notification and
// transport/endpoint teardown (up to a few seconds when the peer or relay is
// unresponsive). If the grant was already transmitted, the session ends in
// HolderStateFailed with KeySent true and ErrGrantUnconfirmed.
func (s *HolderSession) Cancel() {
	s.finishFailed(ErrRejected)
	s.cancelOnce.Do(func() { close(s.cancelCh) })
	<-s.doneCh
}

func (s *HolderSession) runDisplay(db *displayerBind) {
	defer func() {
		s.closeNotifier()
		close(s.doneCh)
	}()
	stepTimer := time.NewTimer(time.Until(s.getExpiresAt()))
	defer stepTimer.Stop()

	for {
		select {
		case winner := <-db.winnerCh:
			if reason, stopped, err := s.checkStopped(stepTimer); stopped {
				s.finishFailed(err)
				sendAbortAndClose(winner.tr, reason, nil)
				db.shutdown(reason)
				return
			}
			s.runConnectedCore(winner.tr, copyDisplayPayload(db), winner.scannerID, nil)
			db.shutdown(abortBusy)
			return
		case cmd := <-s.approveCh:
			cmd.reply <- holderApproveReply{err: ErrInvalidState}
		case <-s.cancelCh:
			s.finishFailed(ErrRejected)
			db.shutdown(abortRejected)
			return
		case <-stepTimer.C:
			s.finishFailed(ErrExpired)
			db.shutdown(abortExpired)
			return
		}
	}
}

func (s *HolderSession) runConnected(tr pairTransport, p payload, scannerID [32]byte) {
	s.runConnectedWithDialer(tr, p, scannerID, nil)
}

func (s *HolderSession) runConnectedWithDialer(tr pairTransport, p payload, scannerID [32]byte, dialer *scannerDialer) {
	defer func() {
		s.closeNotifier()
		close(s.doneCh)
	}()
	s.runConnectedCore(tr, p, scannerID, dialer)
}

func (s *HolderSession) runConnectedCore(tr pairTransport, p payload, scannerID [32]byte, dialer *scannerDialer) {
	var (
		st         holderLoopState
		stopReader chan struct{}
		framesCh   <-chan readEvent
		readerDone <-chan struct{}
		stopOnce   sync.Once
		stopRead   func()
	)
	clearSecrets := func() {
		p.zero()
		dialer.zero()
		if st.cpace != nil {
			st.cpace.zero()
			st.cpace = nil
		}
		st.keys.zero()
	}
	defer clearSecrets()

	startReader := func(cur pairTransport) {
		stopReader = make(chan struct{})
		framesCh, readerDone = startFrameReader(cur, stopReader)
		stopOnce = sync.Once{}
		stopRead = func() { stopOnce.Do(func() { close(stopReader) }) }
		st.tr = cur
		st.stopRead = stopRead
		st.readerDone = readerDone
	}
	defer func() {
		if stopRead != nil {
			stopRead()
		}
	}()

	failAbort := func(reason abortReason, err error) {
		s.finishFailed(err)
		clearSecrets()
		if stopRead != nil {
			stopRead()
		}
		sendAbortAndClose(st.tr, reason, st.readerDone)
	}

	admitted := dialer == nil
	var (
		admTimer    *time.Timer
		admissionCh <-chan time.Time
	)
	if !admitted {
		admTimer = time.NewTimer(admissionAckTimeout)
		defer admTimer.Stop()
		admissionCh = admTimer.C
	}

	stepTimer := time.NewTimer(time.Until(s.getExpiresAt()))
	defer stepTimer.Stop()

	st = holderLoopState{
		clearSecrets: clearSecrets,
		resetTimer:   func() { resetTimer(stepTimer, time.Until(s.getExpiresAt())) },
		failAbort:    failAbort,
		p:            &p,
		scannerID:    scannerID,
	}
	startReader(tr)

	for {
		select {
		case ev := <-framesCh:
			if reason, stopped, stopErr := s.checkStopped(stepTimer); stopped {
				failAbort(reason, stopErr)
				return
			}
			if ev.err != nil && !st.receivedFrame && dialer != nil && st.tr.isTransientRefusal(ev.err) {
				if stopRead != nil {
					stopRead()
					<-readerDone
				}
				st.tr.closeConnOnly()
				nextTr, rerr := dialer.redial(s.cancelCh, s.getExpiresAt())
				if rerr != nil {
					s.finishFailed(rerr)
					clearSecrets()
					return
				}
				startReader(nextTr)
				if admTimer != nil {
					resetTimer(admTimer, admissionAckTimeout)
				}
				continue
			}
			if ev.err == nil && !admitted {
				st.receivedFrame = true
				dialer.zero()
				dialer = nil
				if s.handleAdmissionFrame(&st, ev.frame) {
					return
				}
				admitted = true
				admTimer.Stop()
				admissionCh = nil
				continue
			}
			if ev.err == nil && !st.receivedFrame {
				st.receivedFrame = true
				dialer.zero()
				dialer = nil
			}
			if s.handleFrame(&st, ev) {
				return
			}

		case <-admissionCh:
			if reason, stopped, stopErr := s.checkStopped(stepTimer); stopped {
				failAbort(reason, stopErr)
				return
			}
			s.finishFailed(st.tr.peerCloseError(nil))
			clearSecrets()
			if stopRead != nil {
				stopRead()
			}
			st.tr.abortNow()
			return

		case cmd := <-s.approveCh:
			if reason, stopped, stopErr := s.checkStopped(stepTimer); stopped {
				cmd.reply <- holderApproveReply{err: ErrInvalidState}
				failAbort(reason, stopErr)
				return
			}
			if s.handleApprove(&st, cmd) {
				return
			}

		case <-s.cancelCh:
			failAbort(abortRejected, ErrRejected)
			return

		case <-stepTimer.C:
			failAbort(abortExpired, ErrExpired)
			return
		}
	}
}

func (s *HolderSession) handleAdmissionFrame(st *holderLoopState, frame []byte) (done bool) {
	msgType, err := parseEnvelope(frame)
	if err != nil {
		st.failAbort(abortProtocolError, ErrProtocolError)
		return true
	}
	if msgType == "abort" {
		s.finishFailed(parseAbortError(frame))
		st.clearSecrets()
		st.tr.closeAsReceiver("abort")
		return true
	}
	if msgType != "ready" {
		st.failAbort(abortProtocolError, ErrProtocolError)
		return true
	}
	return false
}

func (s *HolderSession) handleFrame(st *holderLoopState, ev readEvent) (done bool) {
	if ev.err != nil {
		if errors.Is(ev.err, ErrProtocolError) {
			s.finishFailed(ErrProtocolError)
			st.clearSecrets()
			st.stopRead()
			sendAbortAndClose(st.tr, abortProtocolError, nil)
		} else {
			s.finishFailed(st.tr.peerCloseError(ev.err))
			st.clearSecrets()
			st.tr.abortNow()
		}
		return true
	}
	msgType, err := parseEnvelope(ev.frame)
	if err != nil {
		st.failAbort(abortProtocolError, ErrProtocolError)
		return true
	}
	if msgType == "abort" {
		err := parseAbortError(ev.frame)
		s.finishFailed(err)
		st.clearSecrets()
		st.tr.closeAsReceiver("abort")
		return true
	}

	switch s.getState() {
	case HolderStateWaiting:
		return s.handleWaitingFrame(st, msgType, ev.frame)
	case HolderStateAwaitingCode:
		return s.handleAwaitingCodeFrame(st, msgType, ev.frame)
	case HolderStateAwaitingAccept:
		return s.handleAwaitingAcceptFrame(st, msgType)
	case HolderStateGranted:
		return s.handleGrantedFrame(st, msgType, ev.frame)
	case HolderStateFailed, HolderStateCompleted:
		st.failAbort(abortRejected, ErrRejected)
		return true
	default:
		st.failAbort(abortProtocolError, ErrProtocolError)
		return true
	}
}

func (s *HolderSession) handleWaitingFrame(st *holderLoopState, msgType string, frame []byte) bool {
	if msgType != "hello" {
		st.failAbort(abortProtocolError, ErrProtocolError)
		return true
	}
	var msg helloMsg
	if err := json.Unmarshal(frame, &msg); err != nil {
		st.failAbort(abortProtocolError, ErrProtocolError)
		return true
	}
	peer := PeerInfo{Name: msg.Name, OS: msg.OS, Version: msg.Version}
	if err := peer.Validate(); err != nil {
		st.failAbort(abortProtocolError, ErrProtocolError)
		return true
	}
	st.th = transcriptHash(st.p.raw, st.scannerID, frame)
	st.p.zero()
	s.setPeerAndAdvance(peer)
	st.resetTimer()
	return false
}

func (s *HolderSession) handleAwaitingCodeFrame(st *holderLoopState, msgType string, frame []byte) bool {
	if msgType != "code_proof" || st.cpace == nil {
		st.failAbort(abortProtocolError, ErrProtocolError)
		return true
	}
	var msg codeProofMsg
	if err := json.Unmarshal(frame, &msg); err != nil || len(msg.Tj) != 32 {
		st.failAbort(abortProtocolError, ErrProtocolError)
		return true
	}
	derived, err := st.cpace.finish(msg.Yj)
	yh := slices.Clone(st.cpace.yh)
	st.cpace.zero()
	st.cpace = nil
	if err != nil {
		st.failAbort(abortProtocolError, ErrProtocolError)
		return true
	}
	wantTj := computeJoinerConfirm(derived.jConfirm)
	if !hmac.Equal(msg.Tj, wantTj[:]) {
		derived.zero()
		if s.cfg.OnWrongCode != nil {
			s.cfg.OnWrongCode()
		}
		st.failAbort(abortWrongCode, ErrWrongCode)
		return true
	}
	st.keys = derived
	derived.zero()

	offer := Offer{
		AccountId:   s.cfg.AccountId,
		AccountName: s.cfg.AccountName,
		NetworkId:   s.cfg.NetworkId,
	}
	st.offerInput = buildOfferInput(st.th, yh, msg.Yj, offer)
	sig, err := signOffer(s.cfg.SignKey, st.offerInput)
	if err != nil {
		st.failAbort(abortRejected, ErrRejected)
		return true
	}
	thMac := computeHolderOfferMAC(st.keys.hConfirm, st.offerInput)
	body, err := json.Marshal(offerMsg{
		Type:        "offer",
		AccountId:   offer.AccountId,
		AccountName: offer.AccountName,
		NetworkId:   offer.NetworkId,
		Sig:         sig,
		ThMac:       thMac[:],
	})
	if err != nil {
		st.failAbort(abortProtocolError, ErrProtocolError)
		return true
	}
	if err := st.tr.writeFrame(body); err != nil {
		s.finishFailed(st.tr.peerCloseError(err))
		st.clearSecrets()
		st.tr.abortNow()
		return true
	}
	s.advanceState(HolderStateAwaitingAccept, "")
	st.resetTimer()
	return false
}

func (s *HolderSession) handleAwaitingAcceptFrame(st *holderLoopState, msgType string) bool {
	if msgType != "accept" {
		st.failAbort(abortProtocolError, ErrProtocolError)
		return true
	}
	sealed, err := s.sealAccountSeed(st.keys.grantKey, st.offerInput)
	st.keys.zero()
	if err != nil {
		if errors.Is(err, ErrProtocolError) {
			st.failAbort(abortProtocolError, ErrProtocolError)
		} else {
			st.failAbort(abortRejected, ErrRejected)
		}
		return true
	}
	if grantErr := s.tryMarkGranted(); grantErr != nil {
		clear(sealed)
		if errors.Is(grantErr, ErrExpired) {
			st.failAbort(abortExpired, ErrExpired)
		} else {
			st.failAbort(abortRejected, ErrRejected)
		}
		return true
	}
	body, err := json.Marshal(grantMsg{Type: "grant", SealedSeed: sealed})
	if err != nil {
		clear(sealed)
		st.failAbort(abortProtocolError, ErrProtocolError)
		return true
	}
	st.resetTimer()
	if err := st.tr.writeFrame(body); err != nil {
		s.finishFailed(ErrGrantUnconfirmed)
		st.clearSecrets()
		st.tr.abortNow()
		return true
	}
	return false
}

func (s *HolderSession) handleGrantedFrame(st *holderLoopState, msgType string, frame []byte) bool {
	if msgType != "done" {
		st.failAbort(abortProtocolError, ErrGrantUnconfirmed)
		return true
	}
	var msg doneMsg
	if err := json.Unmarshal(frame, &msg); err != nil || msg.PeerId == "" {
		st.failAbort(abortProtocolError, ErrGrantUnconfirmed)
		return true
	}
	if err := ValidatePlainText(msg.PeerId, MaxPeerIDRunes); err != nil {
		st.failAbort(abortProtocolError, ErrGrantUnconfirmed)
		return true
	}
	s.finishCompleted(msg.PeerId)
	st.clearSecrets()
	st.tr.closeAsReceiver("done")
	return true
}

func (s *HolderSession) handleApprove(st *holderLoopState, cmd holderApproveCmd) (done bool) {
	if !s.canApprove() {
		cmd.reply <- holderApproveReply{err: ErrInvalidState}
		return false
	}
	code, err := drawCode()
	if err != nil {
		cmd.reply <- holderApproveReply{err: err}
		return false
	}
	ch, err := newCPaceHolder(st.th, code)
	if err != nil {
		cmd.reply <- holderApproveReply{err: err}
		return false
	}
	body, err := json.Marshal(codeReadyMsg{Type: "code_ready", Yh: ch.yh})
	if err != nil {
		ch.zero()
		cmd.reply <- holderApproveReply{err: ErrProtocolError}
		return false
	}
	if err := st.tr.writeFrame(body); err != nil {
		ch.zero()
		mapped := st.tr.peerCloseError(err)
		s.finishFailed(mapped)
		st.clearSecrets()
		cmd.reply <- holderApproveReply{err: mapped}
		st.tr.abortNow()
		return true
	}
	if reason, advErr := s.tryAdvanceToAwaitingCode(code); advErr != nil {
		ch.zero()
		st.clearSecrets()
		st.stopRead()
		sendAbortAndClose(st.tr, reason, st.readerDone)
		cmd.reply <- holderApproveReply{err: advErr}
		return true
	}
	st.cpace = ch
	st.resetTimer()
	cmd.reply <- holderApproveReply{code: code}
	return false
}

func (s *HolderSession) checkStopped(stepTimer *time.Timer) (reason abortReason, stopped bool, err error) {
	return checkSessionStopped(s.cancelCh, s.getState().Terminal(), stepTimer, s.getExpiresAt())
}

func (s *HolderSession) canApprove() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != HolderStateAwaitingApproval || !time.Now().Before(s.expiresAt) {
		return false
	}
	select {
	case <-s.cancelCh:
		return false
	default:
		return true
	}
}

func (s *HolderSession) tryAdvanceToAwaitingCode(code string) (reason abortReason, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != HolderStateAwaitingApproval {
		s.finishFailedLocked(ErrRejected)
		return abortRejected, ErrInvalidState
	}
	select {
	case <-s.cancelCh:
		s.finishFailedLocked(ErrRejected)
		return abortRejected, ErrInvalidState
	default:
	}
	now := time.Now()
	if !now.Before(s.expiresAt) {
		s.finishFailedLocked(ErrExpired)
		return abortExpired, ErrInvalidState
	}
	s.state = HolderStateAwaitingCode
	s.code = code
	s.expiresAt = nextStepExpiry(now, s.maxDead, s.stepTTL)
	s.notifier.signal()
	return "", nil
}

func (s *HolderSession) tryMarkGranted() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state.Terminal() || s.keySent || s.state != HolderStateAwaitingAccept {
		return ErrRejected
	}
	select {
	case <-s.cancelCh:
		return ErrRejected
	default:
	}
	now := time.Now()
	if !now.Before(s.expiresAt) {
		return ErrExpired
	}
	s.state = HolderStateGranted
	s.code = ""
	s.keySent = true
	s.expiresAt = nextStepExpiry(now, s.maxDead, s.stepTTL)
	s.notifier.signal()
	return nil
}

func (s *HolderSession) sealAccountSeed(grantKey [32]byte, offerInput []byte) ([]byte, error) {
	raw, err := s.cfg.SignKey.Raw()
	if err != nil {
		return nil, err
	}
	defer clear(raw)
	if len(raw) < ed25519.SeedSize {
		return nil, fmt.Errorf("%w: short signing key", ErrProtocolError)
	}
	return sealSeed(grantKey, raw[:ed25519.SeedSize], offerInput)
}

func (s *HolderSession) getState() HolderState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state
}

func (s *HolderSession) getExpiresAt() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.expiresAt
}

func (s *HolderSession) setPeerAndAdvance(peer PeerInfo) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state.Terminal() {
		return
	}
	cp := peer
	s.peer = &cp
	s.state = HolderStateAwaitingApproval
	s.expiresAt = nextStepExpiry(time.Now(), s.maxDead, s.stepTTL)
	s.notifier.signal()
}

func (s *HolderSession) advanceState(next HolderState, code string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state.Terminal() {
		return
	}
	changed := s.state != next || s.code != code
	s.state = next
	s.code = code
	s.expiresAt = nextStepExpiry(time.Now(), s.maxDead, s.stepTTL)
	if changed {
		s.notifier.signal()
	}
}

func (s *HolderSession) finishCompleted(peerId string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.code = ""
	s.payloadStr = ""
	if !s.state.Terminal() {
		s.peerId = peerId
		s.state = HolderStateCompleted
		s.notifier.signal()
	}
}

func (s *HolderSession) finishFailed(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.finishFailedLocked(err)
}

func (s *HolderSession) finishFailedLocked(err error) {
	s.code = ""
	s.payloadStr = ""
	if s.state.Terminal() {
		return
	}
	s.state = HolderStateFailed
	if s.keySent {
		s.err = ErrGrantUnconfirmed
	} else {
		s.err = err
	}
	s.notifier.signal()
}

func (s *HolderSession) closeNotifier() {
	s.mu.Lock()
	s.notifier.close()
	s.mu.Unlock()
}

// StartJoiner starts a new joiner pairing session in display or scan mode.
func StartJoiner(ctx context.Context, cfg JoinerConfig) (*JoinerSession, error) {
	if err := validateJoinerConfig(cfg); err != nil {
		return nil, err
	}
	stepTTL, maxLife := cfg.Timeouts.resolve()
	maxDead := time.Now().UTC().Add(maxLife)

	switch cfg.Mode {
	case ModeDisplay:
		cfg.Payload = ""
		db, err := bindDisplayer(ctx, roleJoiner, cfg.RelayURLs, cfg.AllowInsecure)
		if err != nil {
			return nil, err
		}
		s := newJoinerSession(cfg, stepTTL, maxDead, JoinerStateWaiting)
		s.payloadStr = db.encoded
		s.relayURL = db.payload.relayURL
		go s.runDisplay(db)
		return s, nil

	case ModeScan:
		allowed, err := normalizeRelayList(cfg.RelayURLs, cfg.AllowInsecure)
		if err != nil {
			return nil, err
		}
		p, err := parsePayload(cfg.Payload, parseOptions{
			callerRole:       roleJoiner,
			allowedRelays:    allowed,
			enforceAllowlist: true,
			allowInsecure:    cfg.AllowInsecure,
		})
		cfg.Payload = ""
		if err != nil {
			return nil, err
		}
		dialed, err := dialDisplayer(ctx, p, cfg.AllowInsecure)
		if err != nil {
			p.zero()
			return nil, err
		}
		s := newJoinerSession(cfg, stepTTL, maxDead, JoinerStateConnected)
		s.relayURL = p.relayURL
		go s.runConnectedWithDialer(dialed.tr, p, dialed.scannerID, dialed.dialer)
		return s, nil

	default:
		return nil, fmt.Errorf("%w: unsupported mode %q", ErrBadPayload, cfg.Mode)
	}
}

// StartHolder starts a new holder pairing session in display or scan mode.
func StartHolder(ctx context.Context, cfg HolderConfig) (*HolderSession, error) {
	var err error
	if cfg, err = validateAndSanitizeHolderConfig(cfg); err != nil {
		return nil, err
	}
	stepTTL, maxLife := cfg.Timeouts.resolve()
	maxDead := time.Now().UTC().Add(maxLife)

	switch cfg.Mode {
	case ModeDisplay:
		cfg.Payload = ""
		db, err := bindDisplayer(ctx, roleHolder, cfg.RelayURLs, cfg.AllowInsecure)
		if err != nil {
			return nil, err
		}
		s := newHolderSession(cfg, stepTTL, maxDead)
		s.payloadStr = db.encoded
		s.relayURL = db.payload.relayURL
		go s.runDisplay(db)
		return s, nil

	case ModeScan:
		allowed, err := normalizeRelayList(cfg.RelayURLs, cfg.AllowInsecure)
		if err != nil {
			return nil, err
		}
		p, err := parsePayload(cfg.Payload, parseOptions{
			callerRole:       roleHolder,
			allowedRelays:    allowed,
			enforceAllowlist: true,
			allowInsecure:    cfg.AllowInsecure,
		})
		cfg.Payload = ""
		if err != nil {
			return nil, err
		}
		dialed, err := dialDisplayer(ctx, p, cfg.AllowInsecure)
		if err != nil {
			p.zero()
			return nil, err
		}
		s := newHolderSession(cfg, stepTTL, maxDead)
		s.relayURL = p.relayURL
		go s.runConnectedWithDialer(dialed.tr, p, dialed.scannerID, dialed.dialer)
		return s, nil

	default:
		return nil, fmt.Errorf("%w: unsupported mode %q", ErrBadPayload, cfg.Mode)
	}
}

func newChangeNotifier(fn func()) *changeNotifier {
	if fn == nil {
		return nil
	}
	n := &changeNotifier{
		fn:   fn,
		wake: mb.New[struct{}](1),
	}
	go n.run()
	return n
}

func validateJoinerConfig(cfg JoinerConfig) error {
	if err := cfg.Peer.Validate(); err != nil {
		return err
	}
	if cfg.NetworkId == "" {
		return errors.New("pairing: networkId is required")
	}
	if err := ValidatePlainText(cfg.NetworkId, MaxPeerIDRunes); err != nil {
		return fmt.Errorf("pairing: invalid networkId: %w", err)
	}
	return nil
}

func validateAndSanitizeHolderConfig(cfg HolderConfig) (HolderConfig, error) {
	if cfg.SignKey == nil {
		return cfg, errors.New("pairing: sign key is required")
	}
	cfg.AccountName = sanitizePlainText(cfg.AccountName, MaxAccountNameRunes)
	offer := Offer{
		AccountId:   cfg.AccountId,
		AccountName: cfg.AccountName,
		NetworkId:   cfg.NetworkId,
	}
	if err := offer.Validate(); err != nil {
		return cfg, err
	}
	if cfg.SignKey.GetPublic().Account() != cfg.AccountId {
		return cfg, fmt.Errorf("%w: sign key does not match accountId", ErrBadOffer)
	}
	raw, err := cfg.SignKey.Raw()
	if err != nil {
		return cfg, fmt.Errorf("pairing: read sign key: %w", err)
	}
	defer clear(raw)
	if len(raw) < ed25519.SeedSize {
		return cfg, fmt.Errorf("pairing: sign key too short (%d bytes)", len(raw))
	}
	return cfg, nil
}

func newJoinerSession(cfg JoinerConfig, stepTTL time.Duration, maxDead time.Time, initial JoinerState) *JoinerSession {
	return &JoinerSession{
		cfg:       cfg,
		stepTTL:   stepTTL,
		maxDead:   maxDead,
		cmdCh:     make(chan joinerCmd),
		cancelCh:  make(chan struct{}),
		doneCh:    make(chan struct{}),
		notifier:  newChangeNotifier(cfg.OnChange),
		state:     initial,
		expiresAt: nextStepExpiry(time.Now(), maxDead, stepTTL),
	}
}

func newHolderSession(cfg HolderConfig, stepTTL time.Duration, maxDead time.Time) *HolderSession {
	return &HolderSession{
		cfg:       cfg,
		stepTTL:   stepTTL,
		maxDead:   maxDead,
		approveCh: make(chan holderApproveCmd),
		cancelCh:  make(chan struct{}),
		doneCh:    make(chan struct{}),
		notifier:  newChangeNotifier(cfg.OnChange),
		state:     HolderStateWaiting,
		expiresAt: nextStepExpiry(time.Now(), maxDead, stepTTL),
	}
}

func checkSessionStopped(cancelCh <-chan struct{}, terminal bool, stepTimer *time.Timer, expiresAt time.Time) (reason abortReason, stopped bool, err error) {
	select {
	case <-cancelCh:
		return abortRejected, true, ErrRejected
	default:
	}
	if terminal {
		return abortRejected, true, ErrRejected
	}
	select {
	case <-stepTimer.C:
		return abortExpired, true, ErrExpired
	default:
	}
	if !time.Now().Before(expiresAt) {
		return abortExpired, true, ErrExpired
	}
	return "", false, nil
}

func drainAbortOr(framesCh <-chan readEvent, fallback error) error {
	timer := time.NewTimer(100 * time.Millisecond)
	defer timer.Stop()
	for range 2 {
		select {
		case ev := <-framesCh:
			if ev.err != nil {
				return fallback
			}
			t, err := parseEnvelope(ev.frame)
			if err != nil {
				return fallback
			}
			if t == "ready" {
				continue
			}
			if t == "abort" {
				return parseAbortError(ev.frame)
			}
			return fallback
		case <-timer.C:
			return fallback
		}
	}
	return fallback
}

func startFrameReader(tr pairTransport, stop <-chan struct{}) (frames <-chan readEvent, done <-chan struct{}) {
	ch := make(chan readEvent, 1)
	doneCh := make(chan struct{})
	go func() {
		defer close(doneCh)
		for {
			frame, err := tr.readFrame(maxFrame)
			if err != nil {
				select {
				case ch <- readEvent{err: err}:
				case <-stop:
				}
				return
			}
			select {
			case ch <- readEvent{frame: frame}:
			case <-stop:
				// Continue draining until peer FIN or read deadline so
				// closeAsSender observes EOF cleanly without racing Read.
			}
		}
	}()
	return ch, doneCh
}

func nextStepExpiry(now, maxDead time.Time, stepTTL time.Duration) time.Time {
	exp := now.UTC().Add(stepTTL)
	if exp.After(maxDead) {
		return maxDead.UTC()
	}
	return exp
}

func resetTimer(t *time.Timer, d time.Duration) {
	if d < 0 {
		d = 0
	}
	t.Reset(d)
}

func copyDisplayPayload(db *displayerBind) payload {
	return payload{
		raw:           slices.Clone(db.payload.raw),
		relayURL:      db.payload.relayURL,
		displayerID:   db.payload.displayerID,
		secret:        db.payload.secret,
		version:       db.payload.version,
		displayerRole: db.payload.displayerRole,
	}
}
