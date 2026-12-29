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
	// JoinerStateCompleted indicates Complete notified the holder and the session ended cleanly.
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
	// OnChange, when non-nil, is called asynchronously on a serialized
	// callback goroutine whenever the session state changes. Any session
	// method (including Snapshot, SubmitCode, ConfirmOffer, Complete, Fail,
	// and Cancel) is safe to call from OnChange.
	OnChange func()
	// CheckOffer, when non-nil, runs synchronously during offer validation
	// after the CPace MAC, account signature, and NetworkId match all succeed.
	// Return a non-nil error to reject the offer; do not call mutating session
	// methods from CheckOffer.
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
	fn     func()
	notify chan struct{}
	stop   chan struct{}
	once   sync.Once
}

func (n *changeNotifier) signal() {
	if n == nil {
		return
	}
	select {
	case n.notify <- struct{}{}:
	default:
	}
}

func (n *changeNotifier) close() {
	if n == nil {
		return
	}
	n.once.Do(func() { close(n.stop) })
}

func (n *changeNotifier) run() {
	for {
		select {
		case <-n.notify:
			n.fn()
		case <-n.stop:
			select {
			case <-n.notify:
				n.fn()
			default:
			}
			return
		}
	}
}

func newChangeNotifier(fn func()) *changeNotifier {
	if fn == nil {
		return nil
	}
	n := &changeNotifier{
		fn:     fn,
		notify: make(chan struct{}, 1),
		stop:   make(chan struct{}),
	}
	go n.run()
	return n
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
	return s.sendCmd(joinerCmdSubmitCode, code)
}

// ConfirmOffer confirms the holder's offered account and requests the seed.
func (s *JoinerSession) ConfirmOffer() error {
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
// terminal.
func (s *JoinerSession) Fail(err error) error {
	if err == nil {
		err = ErrRejected
	}
	if !s.finishFailed(err) {
		return ErrInvalidState
	}
	s.cancelOnce.Do(func() { close(s.cancelCh) })
	<-s.doneCh
	return nil
}

// Cancel aborts the session, immediately marks it failed and zeroes any
// unconsumed seed, notifies the peer when connected, and shuts down the
// transport.
func (s *JoinerSession) Cancel() {
	s.finishFailed(ErrRejected)
	s.cancelOnce.Do(func() { close(s.cancelCh) })
	<-s.doneCh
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
		s.notifier.close()
		close(s.doneCh)
	}()
	stepTimer := time.NewTimer(time.Until(s.getExpiresAt()))
	defer stepTimer.Stop()

	for {
		select {
		case winner := <-db.winnerCh:
			if err, reason, stopped := s.checkStopped(stepTimer); stopped {
				s.finishFailed(err)
				db.closeWhy.Store(&reason)
				db.acceptStop()
				<-db.acceptDone
				db.inFlightWG.Wait()
				sendAbortAndClose(winner.tr, reason, nil)
				db.payload.zero()
				return
			}
			s.runConnectedCore(winner.tr, db.payload, winner.scannerID)
			db.stopAccept()
			<-db.acceptDone
			db.inFlightWG.Wait()
			db.payload.zero()
			return
		case cmd := <-s.cmdCh:
			cmd.reply <- ErrInvalidState
		case <-s.cancelCh:
			s.finishFailed(ErrRejected)
			db.shutdownUnused(abortRejected)
			return
		case <-stepTimer.C:
			s.finishFailed(ErrExpired)
			db.shutdownUnused(abortExpired)
			return
		}
	}
}

func (s *JoinerSession) runConnected(tr pairTransport, p payload, scannerID [32]byte) {
	defer func() {
		p.zero()
		s.notifier.close()
		close(s.doneCh)
	}()
	s.runConnectedCore(tr, p, scannerID)
}

func (s *JoinerSession) runConnectedCore(tr pairTransport, p payload, scannerID [32]byte) {
	defer s.zeroSeed()

	stopReader := make(chan struct{})
	framesCh, readerDone := startFrameReader(tr, stopReader)
	var stopOnce sync.Once
	stopRead := func() { stopOnce.Do(func() { close(stopReader) }) }
	defer stopRead()

	failAbort := func(reason abortReason, err error) {
		s.finishFailed(err)
		stopRead()
		sendAbortAndClose(tr, reason, readerDone)
	}

	helloBody, err := json.Marshal(helloMsg{
		Type:    "hello",
		Name:    s.cfg.Peer.Name,
		OS:      s.cfg.Peer.OS,
		Version: s.cfg.Peer.Version,
	})
	if err != nil {
		s.finishFailed(ErrProtocolError)
		tr.abortNow()
		return
	}
	th := transcriptHash(p.raw, scannerID, helloBody)

	if err := tr.writeFrame(helloBody); err != nil {
		// Check whether the displayer sent an immediate abort (e.g. busy) before closing.
		mapped := s.drainAbortOr(framesCh, tr.peerCloseError(err))
		s.finishFailed(mapped)
		tr.abortNow()
		return
	}
	s.advanceState(JoinerStateConnected)

	stepTimer := time.NewTimer(time.Until(s.getExpiresAt()))
	defer stepTimer.Stop()

	var (
		yh            []byte
		yj            []byte
		keys          cpaceKeys
		offerInput    []byte
		codeProofSent bool
		acceptSent    bool
	)
	defer keys.zero()

	resetStepTimer := func() {
		resetTimer(stepTimer, time.Until(s.getExpiresAt()))
	}

	for {
		select {
		case ev := <-framesCh:
			if stopErr, reason, stopped := s.checkStopped(stepTimer); stopped {
				failAbort(reason, stopErr)
				return
			}
			if ev.err != nil {
				if errors.Is(ev.err, ErrProtocolError) {
					s.finishFailed(ErrProtocolError)
					stopRead()
					sendAbortAndClose(tr, abortProtocolError, nil)
				} else {
					s.finishFailed(tr.peerCloseError(ev.err))
					tr.abortNow()
				}
				return
			}
			msgType, err := parseEnvelope(ev.frame)
			if err != nil {
				failAbort(abortProtocolError, ErrProtocolError)
				return
			}
			if msgType == "abort" {
				err := parseAbortError(ev.frame)
				s.finishFailed(err)
				tr.closeAsReceiver("abort")
				return
			}

			switch s.getState() {
			case JoinerStateConnected:
				if msgType != "code_ready" {
					failAbort(abortProtocolError, ErrProtocolError)
					return
				}
				var msg codeReadyMsg
				if err := json.Unmarshal(ev.frame, &msg); err != nil {
					failAbort(abortProtocolError, ErrProtocolError)
					return
				}
				if _, err := decodeNonIdentityElement(msg.Yh); err != nil {
					failAbort(abortProtocolError, ErrProtocolError)
					return
				}
				yh = slices.Clone(msg.Yh)
				s.advanceState(JoinerStateAwaitingCode)
				resetStepTimer()

			case JoinerStateAwaitingCode:
				if !codeProofSent || msgType != "offer" {
					failAbort(abortProtocolError, ErrProtocolError)
					return
				}
				var msg offerMsg
				if err := json.Unmarshal(ev.frame, &msg); err != nil {
					failAbort(abortProtocolError, ErrProtocolError)
					return
				}
				offer := Offer{
					AccountId:   msg.AccountId,
					AccountName: msg.AccountName,
					NetworkId:   msg.NetworkId,
				}
				if err := offer.Validate(); err != nil {
					failAbort(abortProtocolError, ErrBadOffer)
					return
				}
				offerInput = buildOfferInput(th, yh, yj, offer)
				wantThMac := computeHolderOfferMAC(keys.hConfirm, offerInput)
				if !hmac.Equal(msg.ThMac, wantThMac[:]) {
					failAbort(abortWrongCode, ErrWrongCode)
					return
				}
				// Verify the Ed25519 signature before NetworkId/CheckOffer so
				// offer.AccountId is guaranteed to be a decoded StrKey address.
				if err := verifyOfferSig(offer.AccountId, offerInput, msg.Sig); err != nil {
					failAbort(abortProtocolError, ErrBadOffer)
					return
				}
				if offer.NetworkId != s.cfg.NetworkId {
					failAbort(abortRejected, ErrNetworkMismatch)
					return
				}
				if s.cfg.CheckOffer != nil {
					if err := s.cfg.CheckOffer(offer); err != nil {
						failAbort(abortRejected, err)
						return
					}
				}
				s.setOfferAndAdvance(offer)
				resetStepTimer()

			case JoinerStateOffered:
				if !acceptSent || msgType != "grant" {
					failAbort(abortProtocolError, ErrProtocolError)
					return
				}
				var msg grantMsg
				if err := json.Unmarshal(ev.frame, &msg); err != nil {
					failAbort(abortProtocolError, ErrProtocolError)
					return
				}
				seed, err := openSeed(keys.grantKey, msg.SealedSeed, offerInput)
				if err != nil {
					failAbort(abortProtocolError, ErrBadOffer)
					return
				}
				derivedId, rawKey, err := auth.AccountFromSeed(seed)
				clear(rawKey)
				if err != nil || derivedId != s.getOfferAccountId() {
					clear(seed)
					failAbort(abortProtocolError, ErrBadOffer)
					return
				}
				if !s.setSeedAndAdvance(seed) {
					clear(seed)
					failAbort(abortRejected, ErrRejected)
					return
				}
				resetStepTimer()

			default:
				failAbort(abortProtocolError, ErrProtocolError)
				return
			}

		case cmd := <-s.cmdCh:
			if stopErr, reason, stopped := s.checkStopped(stepTimer); stopped {
				cmd.reply <- ErrInvalidState
				failAbort(reason, stopErr)
				return
			}
			switch cmd.kind {
			case joinerCmdSubmitCode:
				if s.getState() != JoinerStateAwaitingCode || codeProofSent {
					cmd.reply <- ErrInvalidState
					continue
				}
				res, err := cpaceJoinerExchange(th, cmd.value, yh)
				if err != nil {
					cmd.reply <- err
					continue
				}
				yj = res.yj
				keys = res.keys
				res.keys.zero()
				body, err := json.Marshal(codeProofMsg{Type: "code_proof", Yj: yj, Tj: res.tj[:]})
				if err != nil {
					cmd.reply <- ErrProtocolError
					continue
				}
				if err := tr.writeFrame(body); err != nil {
					mapped := tr.peerCloseError(err)
					s.finishFailed(mapped)
					cmd.reply <- mapped
					tr.abortNow()
					return
				}
				codeProofSent = true
				cmd.reply <- nil

			case joinerCmdConfirmOffer:
				if s.getState() != JoinerStateOffered || acceptSent {
					cmd.reply <- ErrInvalidState
					continue
				}
				body, _ := json.Marshal(acceptMsg{Type: "accept"})
				if err := tr.writeFrame(body); err != nil {
					mapped := tr.peerCloseError(err)
					s.finishFailed(mapped)
					cmd.reply <- mapped
					tr.abortNow()
					return
				}
				acceptSent = true
				cmd.reply <- nil

			case joinerCmdComplete:
				if !s.canComplete() {
					cmd.reply <- ErrInvalidState
					continue
				}
				body, _ := json.Marshal(doneMsg{Type: "done", PeerId: cmd.value})
				if err := tr.writeFrame(body); err != nil {
					mapped := tr.peerCloseError(err)
					s.finishFailed(mapped)
					cmd.reply <- mapped
					tr.abortNow()
					return
				}
				s.finishCompleted(cmd.value)
				stopRead()
				tr.closeAsSender("done", readerDone)
				cmd.reply <- nil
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

func (s *JoinerSession) checkStopped(stepTimer *time.Timer) (err error, reason abortReason, stopped bool) {
	select {
	case <-s.cancelCh:
		return ErrRejected, abortRejected, true
	default:
	}
	if s.getState().Terminal() {
		return ErrRejected, abortRejected, true
	}
	select {
	case <-stepTimer.C:
		return ErrExpired, abortExpired, true
	default:
	}
	if !time.Now().Before(s.getExpiresAt()) {
		return ErrExpired, abortExpired, true
	}
	return nil, "", false
}

func (s *JoinerSession) drainAbortOr(framesCh <-chan readEvent, fallback error) error {
	timer := time.NewTimer(100 * time.Millisecond)
	defer timer.Stop()
	select {
	case ev := <-framesCh:
		if ev.err == nil {
			if t, err := parseEnvelope(ev.frame); err == nil && t == "abort" {
				return parseAbortError(ev.frame)
			}
		}
	case <-timer.C:
	}
	return fallback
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

func (s *JoinerSession) canComplete() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state == JoinerStateGranted && s.seedClaimed
}

func (s *JoinerSession) zeroSeed() {
	s.mu.Lock()
	clear(s.seed)
	s.seed = nil
	s.mu.Unlock()
}

func (s *JoinerSession) advanceState(next JoinerState) {
	s.mu.Lock()
	if s.state.Terminal() {
		s.mu.Unlock()
		return
	}
	changed := s.state != next
	s.state = next
	s.expiresAt = nextStepExpiry(time.Now(), s.maxDead, s.stepTTL)
	s.mu.Unlock()
	if changed {
		s.notifier.signal()
	}
}

func (s *JoinerSession) setOfferAndAdvance(offer Offer) {
	s.mu.Lock()
	if s.state.Terminal() {
		s.mu.Unlock()
		return
	}
	cp := offer
	s.offer = &cp
	s.state = JoinerStateOffered
	s.expiresAt = nextStepExpiry(time.Now(), s.maxDead, s.stepTTL)
	s.mu.Unlock()
	s.notifier.signal()
}

func (s *JoinerSession) setSeedAndAdvance(seed []byte) bool {
	s.mu.Lock()
	if s.state.Terminal() {
		s.mu.Unlock()
		return false
	}
	s.seed = seed
	s.state = JoinerStateGranted
	s.expiresAt = nextStepExpiry(time.Now(), s.maxDead, s.stepTTL)
	s.mu.Unlock()
	s.notifier.signal()
	return true
}

func (s *JoinerSession) finishCompleted(peerId string) {
	s.mu.Lock()
	clear(s.seed)
	s.seed = nil
	s.payloadStr = ""
	if !s.state.Terminal() {
		s.peerId = peerId
		s.state = JoinerStateCompleted
	}
	s.mu.Unlock()
	s.notifier.signal()
}

func (s *JoinerSession) finishFailed(err error) bool {
	s.mu.Lock()
	clear(s.seed)
	s.seed = nil
	s.payloadStr = ""
	if s.state.Terminal() {
		s.mu.Unlock()
		return false
	}
	s.state = JoinerStateFailed
	s.err = err
	s.mu.Unlock()
	s.notifier.signal()
	return true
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
	// wrong verification code, right before the session burns. Keep it fast
	// and do not call mutating session methods from it.
	OnWrongCode func()
	// OnChange, when non-nil, is called asynchronously on a serialized
	// callback goroutine whenever the session state changes. Any session
	// method (including Snapshot, Approve, and Cancel) is safe to call from it.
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
// displayed code or token, notifies the peer when connected, and shuts down
// the transport. If the grant was already transmitted, the session ends in
// HolderStateFailed with KeySent true and ErrGrantUnconfirmed.
func (s *HolderSession) Cancel() {
	s.finishFailed(ErrRejected)
	s.cancelOnce.Do(func() { close(s.cancelCh) })
	<-s.doneCh
}

func (s *HolderSession) runDisplay(db *displayerBind) {
	defer func() {
		s.notifier.close()
		close(s.doneCh)
	}()
	stepTimer := time.NewTimer(time.Until(s.getExpiresAt()))
	defer stepTimer.Stop()

	for {
		select {
		case winner := <-db.winnerCh:
			if err, reason, stopped := s.checkStopped(stepTimer); stopped {
				s.finishFailed(err)
				db.closeWhy.Store(&reason)
				db.acceptStop()
				<-db.acceptDone
				db.inFlightWG.Wait()
				sendAbortAndClose(winner.tr, reason, nil)
				db.payload.zero()
				return
			}
			s.runConnectedCore(winner.tr, db.payload, winner.scannerID)
			db.stopAccept()
			<-db.acceptDone
			db.inFlightWG.Wait()
			db.payload.zero()
			return
		case cmd := <-s.approveCh:
			cmd.reply <- holderApproveReply{err: ErrInvalidState}
		case <-s.cancelCh:
			s.finishFailed(ErrRejected)
			db.shutdownUnused(abortRejected)
			return
		case <-stepTimer.C:
			s.finishFailed(ErrExpired)
			db.shutdownUnused(abortExpired)
			return
		}
	}
}

func (s *HolderSession) runConnected(tr pairTransport, p payload, scannerID [32]byte) {
	defer func() {
		p.zero()
		s.notifier.close()
		close(s.doneCh)
	}()
	s.runConnectedCore(tr, p, scannerID)
}

func (s *HolderSession) runConnectedCore(tr pairTransport, p payload, scannerID [32]byte) {
	stopReader := make(chan struct{})
	framesCh, readerDone := startFrameReader(tr, stopReader)
	var stopOnce sync.Once
	stopRead := func() { stopOnce.Do(func() { close(stopReader) }) }
	defer stopRead()

	failAbort := func(reason abortReason, err error) {
		s.finishFailed(err)
		stopRead()
		sendAbortAndClose(tr, reason, readerDone)
	}

	stepTimer := time.NewTimer(time.Until(s.getExpiresAt()))
	defer stepTimer.Stop()

	var (
		th         [32]byte
		cpace      *cpaceHolder
		keys       cpaceKeys
		offerInput []byte
	)
	defer func() {
		if cpace != nil {
			cpace.zero()
		}
		keys.zero()
	}()

	resetStepTimer := func() {
		resetTimer(stepTimer, time.Until(s.getExpiresAt()))
	}

	for {
		select {
		case ev := <-framesCh:
			if stopErr, reason, stopped := s.checkStopped(stepTimer); stopped {
				failAbort(reason, stopErr)
				return
			}
			if ev.err != nil {
				if errors.Is(ev.err, ErrProtocolError) {
					s.finishFailed(ErrProtocolError)
					stopRead()
					sendAbortAndClose(tr, abortProtocolError, nil)
				} else {
					s.finishFailed(tr.peerCloseError(ev.err))
					tr.abortNow()
				}
				return
			}
			msgType, err := parseEnvelope(ev.frame)
			if err != nil {
				failAbort(abortProtocolError, ErrProtocolError)
				return
			}
			if msgType == "abort" {
				err := parseAbortError(ev.frame)
				s.finishFailed(err)
				tr.closeAsReceiver("abort")
				return
			}

			switch s.getState() {
			case HolderStateWaiting:
				if msgType != "hello" {
					failAbort(abortProtocolError, ErrProtocolError)
					return
				}
				var msg helloMsg
				if err := json.Unmarshal(ev.frame, &msg); err != nil {
					failAbort(abortProtocolError, ErrProtocolError)
					return
				}
				peer := PeerInfo{Name: msg.Name, OS: msg.OS, Version: msg.Version}
				if err := peer.Validate(); err != nil {
					failAbort(abortProtocolError, ErrProtocolError)
					return
				}
				th = transcriptHash(p.raw, scannerID, ev.frame)
				s.setPeerAndAdvance(peer)
				resetStepTimer()

			case HolderStateAwaitingCode:
				if msgType != "code_proof" || cpace == nil {
					failAbort(abortProtocolError, ErrProtocolError)
					return
				}
				var msg codeProofMsg
				if err := json.Unmarshal(ev.frame, &msg); err != nil || len(msg.Tj) != 32 {
					failAbort(abortProtocolError, ErrProtocolError)
					return
				}
				derived, err := cpace.finish(msg.Yj)
				yh := slices.Clone(cpace.yh)
				cpace.zero()
				cpace = nil
				if err != nil {
					failAbort(abortProtocolError, ErrProtocolError)
					return
				}
				wantTj := computeJoinerConfirm(derived.jConfirm)
				if !hmac.Equal(msg.Tj, wantTj[:]) {
					derived.zero()
					if s.cfg.OnWrongCode != nil {
						s.cfg.OnWrongCode()
					}
					failAbort(abortWrongCode, ErrWrongCode)
					return
				}
				keys = derived
				derived.zero()

				offer := Offer{
					AccountId:   s.cfg.AccountId,
					AccountName: s.cfg.AccountName,
					NetworkId:   s.cfg.NetworkId,
				}
				offerInput = buildOfferInput(th, yh, msg.Yj, offer)
				sig, err := signOffer(s.cfg.SignKey, offerInput)
				if err != nil {
					failAbort(abortProtocolError, ErrProtocolError)
					return
				}
				thMac := computeHolderOfferMAC(keys.hConfirm, offerInput)
				body, err := json.Marshal(offerMsg{
					Type:        "offer",
					AccountId:   offer.AccountId,
					AccountName: offer.AccountName,
					NetworkId:   offer.NetworkId,
					Sig:         sig,
					ThMac:       thMac[:],
				})
				if err != nil {
					failAbort(abortProtocolError, ErrProtocolError)
					return
				}
				if err := tr.writeFrame(body); err != nil {
					s.finishFailed(tr.peerCloseError(err))
					tr.abortNow()
					return
				}
				s.advanceState(HolderStateAwaitingAccept, "")
				resetStepTimer()

			case HolderStateAwaitingAccept:
				if msgType != "accept" {
					failAbort(abortProtocolError, ErrProtocolError)
					return
				}
				// Re-check cancellation and step deadline atomically before
				// sealing or transmitting the account seed.
				if grantErr := s.tryMarkGranted(); grantErr != nil {
					if errors.Is(grantErr, ErrExpired) {
						failAbort(abortExpired, ErrExpired)
					} else {
						failAbort(abortRejected, ErrRejected)
					}
					return
				}
				sealed, err := s.sealAccountSeed(keys.grantKey, offerInput)
				if err != nil {
					failAbort(abortProtocolError, ErrProtocolError)
					return
				}
				body, err := json.Marshal(grantMsg{Type: "grant", SealedSeed: sealed})
				if err != nil {
					failAbort(abortProtocolError, ErrProtocolError)
					return
				}
				resetStepTimer()
				if err := tr.writeFrame(body); err != nil {
					s.finishFailed(ErrGrantUnconfirmed)
					tr.abortNow()
					return
				}

			case HolderStateGranted:
				if msgType != "done" {
					failAbort(abortProtocolError, ErrGrantUnconfirmed)
					return
				}
				var msg doneMsg
				if err := json.Unmarshal(ev.frame, &msg); err != nil || msg.PeerId == "" {
					failAbort(abortProtocolError, ErrGrantUnconfirmed)
					return
				}
				if err := ValidatePlainText(msg.PeerId, MaxPeerIDRunes); err != nil {
					failAbort(abortProtocolError, ErrGrantUnconfirmed)
					return
				}
				s.finishCompleted(msg.PeerId)
				tr.closeAsReceiver("done")
				return

			default:
				failAbort(abortProtocolError, ErrProtocolError)
				return
			}

		case cmd := <-s.approveCh:
			if stopErr, reason, stopped := s.checkStopped(stepTimer); stopped {
				cmd.reply <- holderApproveReply{err: ErrInvalidState}
				failAbort(reason, stopErr)
				return
			}
			if s.getState() != HolderStateAwaitingApproval {
				cmd.reply <- holderApproveReply{err: ErrInvalidState}
				continue
			}
			code, err := drawCode()
			if err != nil {
				cmd.reply <- holderApproveReply{err: err}
				continue
			}
			ch, err := newCPaceHolder(th, code)
			if err != nil {
				cmd.reply <- holderApproveReply{err: err}
				continue
			}
			body, err := json.Marshal(codeReadyMsg{Type: "code_ready", Yh: ch.yh})
			if err != nil {
				ch.zero()
				cmd.reply <- holderApproveReply{err: ErrProtocolError}
				continue
			}
			if err := tr.writeFrame(body); err != nil {
				ch.zero()
				mapped := tr.peerCloseError(err)
				s.finishFailed(mapped)
				cmd.reply <- holderApproveReply{err: mapped}
				tr.abortNow()
				return
			}
			cpace = ch
			s.advanceState(HolderStateAwaitingCode, code)
			resetStepTimer()
			cmd.reply <- holderApproveReply{code: code}

		case <-s.cancelCh:
			failAbort(abortRejected, ErrRejected)
			return

		case <-stepTimer.C:
			failAbort(abortExpired, ErrExpired)
			return
		}
	}
}

func (s *HolderSession) checkStopped(stepTimer *time.Timer) (err error, reason abortReason, stopped bool) {
	select {
	case <-s.cancelCh:
		return ErrRejected, abortRejected, true
	default:
	}
	if s.getState().Terminal() {
		return ErrRejected, abortRejected, true
	}
	select {
	case <-stepTimer.C:
		return ErrExpired, abortExpired, true
	default:
	}
	if !time.Now().Before(s.getExpiresAt()) {
		return ErrExpired, abortExpired, true
	}
	return nil, "", false
}

func (s *HolderSession) tryMarkGranted() error {
	s.mu.Lock()
	if s.state.Terminal() || s.keySent || s.state != HolderStateAwaitingAccept {
		s.mu.Unlock()
		return ErrRejected
	}
	select {
	case <-s.cancelCh:
		s.mu.Unlock()
		return ErrRejected
	default:
	}
	now := time.Now()
	if !now.Before(s.expiresAt) {
		s.mu.Unlock()
		return ErrExpired
	}
	s.state = HolderStateGranted
	s.code = ""
	s.keySent = true
	s.expiresAt = nextStepExpiry(now, s.maxDead, s.stepTTL)
	s.mu.Unlock()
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
	if s.state.Terminal() {
		s.mu.Unlock()
		return
	}
	cp := peer
	s.peer = &cp
	s.state = HolderStateAwaitingApproval
	s.expiresAt = nextStepExpiry(time.Now(), s.maxDead, s.stepTTL)
	s.mu.Unlock()
	s.notifier.signal()
}

func (s *HolderSession) advanceState(next HolderState, code string) {
	s.mu.Lock()
	if s.state.Terminal() {
		s.mu.Unlock()
		return
	}
	changed := s.state != next || s.code != code
	s.state = next
	s.code = code
	s.expiresAt = nextStepExpiry(time.Now(), s.maxDead, s.stepTTL)
	s.mu.Unlock()
	if changed {
		s.notifier.signal()
	}
}

func (s *HolderSession) finishCompleted(peerId string) {
	s.mu.Lock()
	s.code = ""
	s.payloadStr = ""
	if !s.state.Terminal() {
		s.peerId = peerId
		s.state = HolderStateCompleted
	}
	s.mu.Unlock()
	s.notifier.signal()
}

func (s *HolderSession) finishFailed(err error) {
	s.mu.Lock()
	s.code = ""
	s.payloadStr = ""
	if s.state.Terminal() {
		s.mu.Unlock()
		return
	}
	s.state = HolderStateFailed
	if s.keySent {
		s.err = ErrGrantUnconfirmed
	} else {
		s.err = err
	}
	s.mu.Unlock()
	s.notifier.signal()
}

// StartJoiner starts a new joiner pairing session in display or scan mode.
func StartJoiner(ctx context.Context, cfg JoinerConfig) (*JoinerSession, error) {
	if err := validateJoinerConfig(cfg); err != nil {
		return nil, err
	}
	stepTTL, maxLife := cfg.Timeouts.resolve()
	maxDead := time.Now().Add(maxLife)

	switch cfg.Mode {
	case ModeDisplay:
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
		go s.runConnected(dialed.tr, p, dialed.scannerID)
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
	maxDead := time.Now().Add(maxLife)

	switch cfg.Mode {
	case ModeDisplay:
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
		go s.runConnected(dialed.tr, p, dialed.scannerID)
		return s, nil

	default:
		return nil, fmt.Errorf("%w: unsupported mode %q", ErrBadPayload, cfg.Mode)
	}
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
	exp := now.Add(stepTTL)
	if exp.After(maxDead) {
		return maxDead
	}
	return exp
}

func resetTimer(t *time.Timer, d time.Duration) {
	if d < 0 {
		d = 0
	}
	t.Reset(d)
}
