package pairing

import (
	"context"
	"crypto/ed25519"
	"crypto/hmac"
	"encoding/json"
	"errors"
	"fmt"
	"net"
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
	StepTTL     time.Duration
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
	JoinerStateWaiting      JoinerState = "waiting"
	JoinerStateConnected    JoinerState = "connected"
	JoinerStateAwaitingCode JoinerState = "awaiting_code"
	JoinerStateOffered      JoinerState = "offered"
	JoinerStateGranted      JoinerState = "granted"
	JoinerStateCompleted    JoinerState = "completed"
	JoinerStateFailed       JoinerState = "failed"
)

// Terminal reports whether s is a terminal joiner state.
func (s JoinerState) Terminal() bool {
	return s == JoinerStateCompleted || s == JoinerStateFailed
}

// JoinerConfig configures StartJoiner.
type JoinerConfig struct {
	OnChange      func()
	CheckOffer    func(Offer) error
	RelayURLs     []string
	Payload       string
	NetworkId     string
	Mode          Mode
	Peer          PeerInfo
	Timeouts      Timeouts
	AllowInsecure bool
}

// JoinerSnapshot is an immutable view of a JoinerSession. It never exposes
// the account seed.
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

// JoinerSession runs the joining device side of a pairing exchange.
type JoinerSession struct {
	cfg      JoinerConfig
	stepTTL  time.Duration
	maxDead  time.Time
	cmdCh    chan joinerCmd
	cancelCh chan struct{}
	doneCh   chan struct{}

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

// StartJoiner starts a new joiner pairing session in display or scan mode.
func StartJoiner(ctx context.Context, cfg JoinerConfig) (*JoinerSession, error) {
	if err := cfg.Peer.Validate(); err != nil {
		return nil, err
	}
	stepTTL, maxLife := cfg.Timeouts.resolve()
	now := time.Now()
	maxDead := now.Add(maxLife)

	switch cfg.Mode {
	case ModeDisplay:
		db, err := bindDisplayer(ctx, RoleJoiner, cfg.RelayURLs, cfg.AllowInsecure)
		if err != nil {
			return nil, err
		}
		s := newJoinerSession(cfg, stepTTL, maxDead, JoinerStateWaiting)
		s.payloadStr = db.encoded
		s.relayURL = db.payload.RelayURL
		go s.runDisplay(db)
		return s, nil

	case ModeScan:
		p, err := ParsePayload(cfg.Payload, ParseOptions{
			CallerRole:    RoleJoiner,
			AllowedRelays: cfg.RelayURLs,
			AllowInsecure: cfg.AllowInsecure,
		})
		if err != nil {
			return nil, err
		}
		dialed, err := dialDisplayer(ctx, p, cfg.AllowInsecure)
		if err != nil {
			return nil, err
		}
		s := newJoinerSession(cfg, stepTTL, maxDead, JoinerStateConnected)
		s.relayURL = p.RelayURL
		go s.runConnected(dialed.tr, p, dialed.scannerID, nil)
		return s, nil

	default:
		return nil, fmt.Errorf("%w: unsupported mode %q", ErrBadPayload, cfg.Mode)
	}
}

func startJoinerOnPipe(cfg JoinerConfig, conn net.Conn, p Payload, scannerID [32]byte) (*JoinerSession, error) {
	if err := cfg.Peer.Validate(); err != nil {
		return nil, err
	}
	stepTTL, maxLife := cfg.Timeouts.resolve()
	maxDead := time.Now().Add(maxLife)
	s := newJoinerSession(cfg, stepTTL, maxDead, JoinerStateConnected)
	s.relayURL = p.RelayURL
	go s.runConnected(&pipeTransport{conn: conn}, p, scannerID, nil)
	return s, nil
}

func newJoinerSession(cfg JoinerConfig, stepTTL time.Duration, maxDead time.Time, initial JoinerState) *JoinerSession {
	return &JoinerSession{
		cfg:       cfg,
		stepTTL:   stepTTL,
		maxDead:   maxDead,
		cmdCh:     make(chan joinerCmd),
		cancelCh:  make(chan struct{}),
		doneCh:    make(chan struct{}),
		state:     initial,
		expiresAt: nextStepExpiry(time.Now(), maxDead, stepTTL),
	}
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
	return s.sendCmd(joinerCmdKind(joinerCmdSubmitCode), code)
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
	seed = slices.Clone(s.seed)
	clear(s.seed)
	s.seed = nil
	s.seedClaimed = true
	return s.offer.AccountId, seed, nil
}

// Complete notifies the holder of the new device's peer id and finishes the
// pairing session cleanly.
func (s *JoinerSession) Complete(peerId string) error {
	if peerId == "" {
		return fmt.Errorf("%w: empty peerId", ErrProtocolError)
	}
	if err := ValidatePlainText(peerId, MaxPeerIDRunes); err != nil {
		return fmt.Errorf("%w: peerId: %v", ErrProtocolError, err)
	}
	return s.sendCmd(joinerCmdComplete, peerId)
}

// Cancel aborts the session, notifies the peer when connected, zeroes any
// unconsumed seed, and shuts down the transport.
func (s *JoinerSession) Cancel() {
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
	defer close(s.doneCh)
	stepTimer := time.NewTimer(time.Until(s.getExpiresAt()))
	defer stepTimer.Stop()

	for {
		select {
		case winner := <-db.winnerCh:
			s.runConnectedCore(winner.tr, db.payload, winner.scannerID, db.stopAccept)
			<-db.acceptDone
			return
		case cmd := <-s.cmdCh:
			cmd.reply <- ErrInvalidState
		case <-s.cancelCh:
			s.finishFailed(ErrRejected)
			db.shutdownUnused()
			return
		case <-stepTimer.C:
			s.finishFailed(ErrExpired)
			db.shutdownUnused()
			return
		}
	}
}

func (s *JoinerSession) runConnected(tr pairTransport, p Payload, scannerID [32]byte, stopAccept func()) {
	defer close(s.doneCh)
	s.runConnectedCore(tr, p, scannerID, stopAccept)
}

func (s *JoinerSession) runConnectedCore(tr pairTransport, p Payload, scannerID [32]byte, stopAccept func()) {
	defer func() {
		if stopAccept != nil {
			stopAccept()
		}
		s.zeroSeed()
	}()

	stopReader := make(chan struct{})
	framesCh := startFrameReader(tr, stopReader)
	defer close(stopReader)

	helloBody, err := json.Marshal(helloMsg{
		Type:    "hello",
		Name:    s.cfg.Peer.Name,
		OS:      s.cfg.Peer.OS,
		Version: s.cfg.Peer.Version,
	})
	if err != nil {
		tr.abortNow()
		s.finishFailed(ErrProtocolError)
		return
	}
	th := TranscriptHash(p.Raw, scannerID, helloBody)

	if err := tr.writeFrame(helloBody); err != nil {
		// Check whether the displayer sent an immediate abort (e.g. busy) before closing.
		err := s.drainAbortOr(framesCh, ErrPeerDisconnected)
		tr.abortNow()
		s.finishFailed(err)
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
			if ev.err != nil {
				tr.abortNow()
				if errors.Is(ev.err, ErrProtocolError) {
					s.finishFailed(ErrProtocolError)
				} else {
					s.finishFailed(ErrPeerDisconnected)
				}
				return
			}
			msgType, err := parseEnvelope(ev.frame)
			if err != nil {
				sendAbortAndClose(tr, abortProtocolError)
				s.finishFailed(ErrProtocolError)
				return
			}
			if msgType == "abort" {
				err := parseAbortError(ev.frame)
				tr.closeAsReceiver("abort")
				s.finishFailed(err)
				return
			}

			switch s.getState() {
			case JoinerStateConnected:
				if msgType != "code_ready" {
					sendAbortAndClose(tr, abortProtocolError)
					s.finishFailed(ErrProtocolError)
					return
				}
				var msg codeReadyMsg
				if err := json.Unmarshal(ev.frame, &msg); err != nil {
					sendAbortAndClose(tr, abortProtocolError)
					s.finishFailed(ErrProtocolError)
					return
				}
				if _, err := decodeNonIdentityElement(msg.Yh); err != nil {
					sendAbortAndClose(tr, abortProtocolError)
					s.finishFailed(ErrProtocolError)
					return
				}
				yh = slices.Clone(msg.Yh)
				s.advanceState(JoinerStateAwaitingCode)
				resetStepTimer()

			case JoinerStateAwaitingCode:
				if !codeProofSent || msgType != "offer" {
					sendAbortAndClose(tr, abortProtocolError)
					s.finishFailed(ErrProtocolError)
					return
				}
				var msg offerMsg
				if err := json.Unmarshal(ev.frame, &msg); err != nil {
					sendAbortAndClose(tr, abortProtocolError)
					s.finishFailed(ErrProtocolError)
					return
				}
				offer := Offer{
					AccountId:   msg.AccountId,
					AccountName: msg.AccountName,
					NetworkId:   msg.NetworkId,
				}
				if err := offer.Validate(); err != nil {
					sendAbortAndClose(tr, abortProtocolError)
					s.finishFailed(ErrBadOffer)
					return
				}
				offerInput = OfferInput(th, yh, yj, offer)
				wantThMac := computeHolderOfferMAC(keys.hConfirm, offerInput)
				if !hmac.Equal(msg.ThMac, wantThMac[:]) {
					sendAbortAndClose(tr, abortWrongCode)
					s.finishFailed(ErrWrongCode)
					return
				}
				if s.cfg.NetworkId != "" && offer.NetworkId != s.cfg.NetworkId {
					sendAbortAndClose(tr, abortRejected)
					s.finishFailed(ErrNetworkMismatch)
					return
				}
				if s.cfg.CheckOffer != nil {
					if err := s.cfg.CheckOffer(offer); err != nil {
						sendAbortAndClose(tr, abortRejected)
						s.finishFailed(err)
						return
					}
				}
				if err := VerifyOfferSig(offer.AccountId, offerInput, msg.Sig); err != nil {
					sendAbortAndClose(tr, abortProtocolError)
					s.finishFailed(ErrBadOffer)
					return
				}
				s.setOfferAndAdvance(offer)
				resetStepTimer()

			case JoinerStateOffered:
				if !acceptSent || msgType != "grant" {
					sendAbortAndClose(tr, abortProtocolError)
					s.finishFailed(ErrProtocolError)
					return
				}
				var msg grantMsg
				if err := json.Unmarshal(ev.frame, &msg); err != nil {
					sendAbortAndClose(tr, abortProtocolError)
					s.finishFailed(ErrProtocolError)
					return
				}
				seed, err := OpenSeed(keys.grantKey, msg.SealedSeed, offerInput)
				if err != nil {
					sendAbortAndClose(tr, abortProtocolError)
					s.finishFailed(ErrBadOffer)
					return
				}
				derivedId, rawKey, err := auth.AccountFromSeed(seed)
				clear(rawKey)
				if err != nil || derivedId != s.getOfferAccountId() {
					clear(seed)
					sendAbortAndClose(tr, abortProtocolError)
					s.finishFailed(ErrBadOffer)
					return
				}
				s.setSeedAndAdvance(seed)
				resetStepTimer()

			default:
				sendAbortAndClose(tr, abortProtocolError)
				s.finishFailed(ErrProtocolError)
				return
			}

		case cmd := <-s.cmdCh:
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
				body, err := json.Marshal(codeProofMsg{Type: "code_proof", Yj: yj, Tj: res.tj[:]})
				if err != nil {
					cmd.reply <- ErrProtocolError
					continue
				}
				if err := tr.writeFrame(body); err != nil {
					cmd.reply <- ErrPeerDisconnected
					tr.abortNow()
					s.finishFailed(ErrPeerDisconnected)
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
					cmd.reply <- ErrPeerDisconnected
					tr.abortNow()
					s.finishFailed(ErrPeerDisconnected)
					return
				}
				acceptSent = true
				cmd.reply <- nil

			case joinerCmdComplete:
				if s.getState() != JoinerStateGranted {
					cmd.reply <- ErrInvalidState
					continue
				}
				body, _ := json.Marshal(doneMsg{Type: "done", PeerId: cmd.value})
				if err := tr.writeFrame(body); err != nil {
					cmd.reply <- ErrPeerDisconnected
					tr.abortNow()
					s.finishFailed(ErrPeerDisconnected)
					return
				}
				s.finishCompleted(cmd.value)
				tr.closeAsSender("done")
				cmd.reply <- nil
				return
			}

		case <-s.cancelCh:
			sendAbortAndClose(tr, abortRejected)
			s.finishFailed(ErrRejected)
			return

		case <-stepTimer.C:
			sendAbortAndClose(tr, abortExpired)
			s.finishFailed(ErrExpired)
			return
		}
	}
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

func (s *JoinerSession) zeroSeed() {
	s.mu.Lock()
	clear(s.seed)
	s.seed = nil
	s.mu.Unlock()
}

func (s *JoinerSession) advanceState(next JoinerState) {
	s.mu.Lock()
	s.state = next
	s.expiresAt = nextStepExpiry(time.Now(), s.maxDead, s.stepTTL)
	s.mu.Unlock()
	s.notifyChange()
}

func (s *JoinerSession) setOfferAndAdvance(offer Offer) {
	s.mu.Lock()
	cp := offer
	s.offer = &cp
	s.state = JoinerStateOffered
	s.expiresAt = nextStepExpiry(time.Now(), s.maxDead, s.stepTTL)
	s.mu.Unlock()
	s.notifyChange()
}

func (s *JoinerSession) setSeedAndAdvance(seed []byte) {
	s.mu.Lock()
	s.seed = seed
	s.state = JoinerStateGranted
	s.expiresAt = nextStepExpiry(time.Now(), s.maxDead, s.stepTTL)
	s.mu.Unlock()
	s.notifyChange()
}

func (s *JoinerSession) finishCompleted(peerId string) {
	s.mu.Lock()
	clear(s.seed)
	s.seed = nil
	s.peerId = peerId
	s.state = JoinerStateCompleted
	s.mu.Unlock()
	s.notifyChange()
}

func (s *JoinerSession) finishFailed(err error) {
	s.mu.Lock()
	clear(s.seed)
	s.seed = nil
	if !s.state.Terminal() {
		s.state = JoinerStateFailed
		s.err = err
	}
	s.mu.Unlock()
	s.notifyChange()
}

func (s *JoinerSession) notifyChange() {
	if s.cfg.OnChange != nil {
		s.cfg.OnChange()
	}
}

// HolderState describes the lifecycle state of a HolderSession.
type HolderState string

const (
	HolderStateWaiting          HolderState = "waiting"
	HolderStateAwaitingApproval HolderState = "awaiting_approval"
	HolderStateAwaitingCode     HolderState = "awaiting_code"
	HolderStateAwaitingAccept   HolderState = "awaiting_accept"
	HolderStateGranted          HolderState = "granted"
	HolderStateCompleted        HolderState = "completed"
	HolderStateFailed           HolderState = "failed"
)

// Terminal reports whether s is a terminal holder state.
func (s HolderState) Terminal() bool {
	return s == HolderStateCompleted || s == HolderStateFailed
}

// HolderConfig configures StartHolder.
type HolderConfig struct {
	SignKey       crypto.PrivKey
	OnWrongCode   func()
	OnChange      func()
	RelayURLs     []string
	Payload       string
	AccountId     string
	AccountName   string
	NetworkId     string
	Mode          Mode
	Timeouts      Timeouts
	AllowInsecure bool
}

// HolderSnapshot is an immutable view of a HolderSession.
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

// StartHolder starts a new holder pairing session in display or scan mode.
func StartHolder(ctx context.Context, cfg HolderConfig) (*HolderSession, error) {
	if err := validateHolderConfig(cfg); err != nil {
		return nil, err
	}
	stepTTL, maxLife := cfg.Timeouts.resolve()
	maxDead := time.Now().Add(maxLife)

	switch cfg.Mode {
	case ModeDisplay:
		db, err := bindDisplayer(ctx, RoleHolder, cfg.RelayURLs, cfg.AllowInsecure)
		if err != nil {
			return nil, err
		}
		s := newHolderSession(cfg, stepTTL, maxDead)
		s.payloadStr = db.encoded
		s.relayURL = db.payload.RelayURL
		go s.runDisplay(db)
		return s, nil

	case ModeScan:
		p, err := ParsePayload(cfg.Payload, ParseOptions{
			CallerRole:    RoleHolder,
			AllowedRelays: cfg.RelayURLs,
			AllowInsecure: cfg.AllowInsecure,
		})
		if err != nil {
			return nil, err
		}
		dialed, err := dialDisplayer(ctx, p, cfg.AllowInsecure)
		if err != nil {
			return nil, err
		}
		s := newHolderSession(cfg, stepTTL, maxDead)
		s.relayURL = p.RelayURL
		go s.runConnected(dialed.tr, p, dialed.scannerID, nil)
		return s, nil

	default:
		return nil, fmt.Errorf("%w: unsupported mode %q", ErrBadPayload, cfg.Mode)
	}
}

func startHolderOnPipe(cfg HolderConfig, conn net.Conn, p Payload, scannerID [32]byte) (*HolderSession, error) {
	if err := validateHolderConfig(cfg); err != nil {
		return nil, err
	}
	stepTTL, maxLife := cfg.Timeouts.resolve()
	maxDead := time.Now().Add(maxLife)
	s := newHolderSession(cfg, stepTTL, maxDead)
	s.relayURL = p.RelayURL
	go s.runConnected(&pipeTransport{conn: conn}, p, scannerID, nil)
	return s, nil
}

func validateHolderConfig(cfg HolderConfig) error {
	if cfg.SignKey == nil {
		return errors.New("pairing: sign key is required")
	}
	offer := Offer{
		AccountId:   cfg.AccountId,
		AccountName: cfg.AccountName,
		NetworkId:   cfg.NetworkId,
	}
	if err := offer.Validate(); err != nil {
		return err
	}
	if cfg.SignKey.GetPublic().Account() != cfg.AccountId {
		return fmt.Errorf("%w: sign key does not match accountId", ErrBadOffer)
	}
	raw, err := cfg.SignKey.Raw()
	if err != nil {
		return fmt.Errorf("pairing: read sign key: %w", err)
	}
	defer clear(raw)
	if len(raw) < ed25519.SeedSize {
		return fmt.Errorf("pairing: sign key too short (%d bytes)", len(raw))
	}
	return nil
}

func newHolderSession(cfg HolderConfig, stepTTL time.Duration, maxDead time.Time) *HolderSession {
	return &HolderSession{
		cfg:       cfg,
		stepTTL:   stepTTL,
		maxDead:   maxDead,
		approveCh: make(chan holderApproveCmd),
		cancelCh:  make(chan struct{}),
		doneCh:    make(chan struct{}),
		state:     HolderStateWaiting,
		expiresAt: nextStepExpiry(time.Now(), maxDead, stepTTL),
	}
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

// Cancel aborts the session, notifies the peer when connected, and shuts down
// the transport. If the grant was already transmitted, the session ends in
// HolderStateFailed with KeySent true and ErrGrantUnconfirmed.
func (s *HolderSession) Cancel() {
	s.cancelOnce.Do(func() { close(s.cancelCh) })
	<-s.doneCh
}

func (s *HolderSession) runDisplay(db *displayerBind) {
	defer close(s.doneCh)
	stepTimer := time.NewTimer(time.Until(s.getExpiresAt()))
	defer stepTimer.Stop()

	for {
		select {
		case winner := <-db.winnerCh:
			s.runConnectedCore(winner.tr, db.payload, winner.scannerID, db.stopAccept)
			<-db.acceptDone
			return
		case cmd := <-s.approveCh:
			cmd.reply <- holderApproveReply{err: ErrInvalidState}
		case <-s.cancelCh:
			s.finishFailed(ErrRejected)
			db.shutdownUnused()
			return
		case <-stepTimer.C:
			s.finishFailed(ErrExpired)
			db.shutdownUnused()
			return
		}
	}
}

func (s *HolderSession) runConnected(tr pairTransport, p Payload, scannerID [32]byte, stopAccept func()) {
	defer close(s.doneCh)
	s.runConnectedCore(tr, p, scannerID, stopAccept)
}

func (s *HolderSession) runConnectedCore(tr pairTransport, p Payload, scannerID [32]byte, stopAccept func()) {
	defer func() {
		if stopAccept != nil {
			stopAccept()
		}
	}()

	stopReader := make(chan struct{})
	framesCh := startFrameReader(tr, stopReader)
	defer close(stopReader)

	stepTimer := time.NewTimer(time.Until(s.getExpiresAt()))
	defer stepTimer.Stop()

	var (
		th         [32]byte
		cpace      *cpaceHolder
		keys       cpaceKeys
		offerInput []byte
		grantSent  bool
	)
	defer keys.zero()

	resetStepTimer := func() {
		resetTimer(stepTimer, time.Until(s.getExpiresAt()))
	}

	for {
		select {
		case ev := <-framesCh:
			if ev.err != nil {
				tr.abortNow()
				if errors.Is(ev.err, ErrProtocolError) {
					s.finishFailed(ErrProtocolError)
				} else {
					s.finishFailed(ErrPeerDisconnected)
				}
				return
			}
			msgType, err := parseEnvelope(ev.frame)
			if err != nil {
				sendAbortAndClose(tr, abortProtocolError)
				s.finishFailed(ErrProtocolError)
				return
			}
			if msgType == "abort" {
				err := parseAbortError(ev.frame)
				tr.closeAsReceiver("abort")
				s.finishFailed(err)
				return
			}

			switch s.getState() {
			case HolderStateWaiting:
				if msgType != "hello" {
					sendAbortAndClose(tr, abortProtocolError)
					s.finishFailed(ErrProtocolError)
					return
				}
				var msg helloMsg
				if err := json.Unmarshal(ev.frame, &msg); err != nil {
					sendAbortAndClose(tr, abortProtocolError)
					s.finishFailed(ErrProtocolError)
					return
				}
				peer := PeerInfo{Name: msg.Name, OS: msg.OS, Version: msg.Version}
				if err := peer.Validate(); err != nil {
					sendAbortAndClose(tr, abortProtocolError)
					s.finishFailed(ErrProtocolError)
					return
				}
				th = TranscriptHash(p.Raw, scannerID, ev.frame)
				s.setPeerAndAdvance(peer)
				resetStepTimer()

			case HolderStateAwaitingCode:
				if msgType != "code_proof" || cpace == nil {
					sendAbortAndClose(tr, abortProtocolError)
					s.finishFailed(ErrProtocolError)
					return
				}
				var msg codeProofMsg
				if err := json.Unmarshal(ev.frame, &msg); err != nil || len(msg.Tj) != 32 {
					sendAbortAndClose(tr, abortProtocolError)
					s.finishFailed(ErrProtocolError)
					return
				}
				derived, err := cpace.finish(msg.Yj)
				if err != nil {
					sendAbortAndClose(tr, abortProtocolError)
					s.finishFailed(ErrProtocolError)
					return
				}
				wantTj := computeJoinerConfirm(derived.jConfirm)
				if !hmac.Equal(msg.Tj, wantTj[:]) {
					derived.zero()
					if s.cfg.OnWrongCode != nil {
						s.cfg.OnWrongCode()
					}
					sendAbortAndClose(tr, abortWrongCode)
					s.finishFailed(ErrWrongCode)
					return
				}
				keys = derived

				offer := Offer{
					AccountId:   s.cfg.AccountId,
					AccountName: s.cfg.AccountName,
					NetworkId:   s.cfg.NetworkId,
				}
				offerInput = OfferInput(th, cpace.yh, msg.Yj, offer)
				sig, err := SignOffer(s.cfg.SignKey, offerInput)
				if err != nil {
					sendAbortAndClose(tr, abortProtocolError)
					s.finishFailed(ErrProtocolError)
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
					sendAbortAndClose(tr, abortProtocolError)
					s.finishFailed(ErrProtocolError)
					return
				}
				if err := tr.writeFrame(body); err != nil {
					tr.abortNow()
					s.finishFailed(ErrPeerDisconnected)
					return
				}
				s.advanceState(HolderStateAwaitingAccept, "")
				resetStepTimer()

			case HolderStateAwaitingAccept:
				if msgType != "accept" || grantSent {
					sendAbortAndClose(tr, abortProtocolError)
					s.finishFailed(ErrProtocolError)
					return
				}
				sealed, err := s.sealAccountSeed(keys.grantKey, offerInput)
				if err != nil {
					sendAbortAndClose(tr, abortProtocolError)
					s.finishFailed(ErrProtocolError)
					return
				}
				body, err := json.Marshal(grantMsg{Type: "grant", SealedSeed: sealed})
				if err != nil {
					sendAbortAndClose(tr, abortProtocolError)
					s.finishFailed(ErrProtocolError)
					return
				}
				// Mark granted/keySent before transmitting the sealed seed so any
				// subsequent transport failure surfaces ErrGrantUnconfirmed.
				grantSent = true
				s.markGranted()
				resetStepTimer()
				if err := tr.writeFrame(body); err != nil {
					tr.abortNow()
					s.finishFailed(ErrGrantUnconfirmed)
					return
				}

			case HolderStateGranted:
				if msgType != "done" {
					sendAbortAndClose(tr, abortProtocolError)
					s.finishFailed(ErrGrantUnconfirmed)
					return
				}
				var msg doneMsg
				if err := json.Unmarshal(ev.frame, &msg); err != nil || msg.PeerId == "" {
					sendAbortAndClose(tr, abortProtocolError)
					s.finishFailed(ErrGrantUnconfirmed)
					return
				}
				if err := ValidatePlainText(msg.PeerId, MaxPeerIDRunes); err != nil {
					sendAbortAndClose(tr, abortProtocolError)
					s.finishFailed(ErrGrantUnconfirmed)
					return
				}
				s.finishCompleted(msg.PeerId)
				tr.closeAsReceiver("done")
				return

			default:
				sendAbortAndClose(tr, abortProtocolError)
				s.finishFailed(ErrProtocolError)
				return
			}

		case cmd := <-s.approveCh:
			if s.getState() != HolderStateAwaitingApproval {
				cmd.reply <- holderApproveReply{err: ErrInvalidState}
				continue
			}
			code, err := DrawCode()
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
				cmd.reply <- holderApproveReply{err: ErrProtocolError}
				continue
			}
			if err := tr.writeFrame(body); err != nil {
				cmd.reply <- holderApproveReply{err: ErrPeerDisconnected}
				tr.abortNow()
				s.finishFailed(ErrPeerDisconnected)
				return
			}
			cpace = ch
			s.advanceState(HolderStateAwaitingCode, code)
			resetStepTimer()
			cmd.reply <- holderApproveReply{code: code}

		case <-s.cancelCh:
			sendAbortAndClose(tr, abortRejected)
			s.finishFailed(ErrRejected)
			return

		case <-stepTimer.C:
			sendAbortAndClose(tr, abortExpired)
			s.finishFailed(ErrExpired)
			return
		}
	}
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
	return SealSeed(grantKey, raw[:ed25519.SeedSize], offerInput)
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
	cp := peer
	s.peer = &cp
	s.state = HolderStateAwaitingApproval
	s.expiresAt = nextStepExpiry(time.Now(), s.maxDead, s.stepTTL)
	s.mu.Unlock()
	s.notifyChange()
}

func (s *HolderSession) advanceState(next HolderState, code string) {
	s.mu.Lock()
	s.state = next
	s.code = code
	s.expiresAt = nextStepExpiry(time.Now(), s.maxDead, s.stepTTL)
	s.mu.Unlock()
	s.notifyChange()
}

func (s *HolderSession) markGranted() {
	s.mu.Lock()
	s.state = HolderStateGranted
	s.code = ""
	s.keySent = true
	s.expiresAt = nextStepExpiry(time.Now(), s.maxDead, s.stepTTL)
	s.mu.Unlock()
	s.notifyChange()
}

func (s *HolderSession) finishCompleted(peerId string) {
	s.mu.Lock()
	s.code = ""
	s.peerId = peerId
	s.state = HolderStateCompleted
	s.mu.Unlock()
	s.notifyChange()
}

func (s *HolderSession) finishFailed(err error) {
	s.mu.Lock()
	s.code = ""
	if !s.state.Terminal() {
		s.state = HolderStateFailed
		if s.keySent {
			s.err = ErrGrantUnconfirmed
		} else {
			s.err = err
		}
	}
	s.mu.Unlock()
	s.notifyChange()
}

func (s *HolderSession) notifyChange() {
	if s.cfg.OnChange != nil {
		s.cfg.OnChange()
	}
}

func startFrameReader(tr pairTransport, stop <-chan struct{}) <-chan readEvent {
	ch := make(chan readEvent, 1)
	go func() {
		for {
			frame, err := tr.readFrame(maxFrame)
			select {
			case ch <- readEvent{frame: frame, err: err}:
			case <-stop:
				return
			}
			if err != nil {
				return
			}
		}
	}()
	return ch
}

func nextStepExpiry(now, maxDead time.Time, stepTTL time.Duration) time.Time {
	exp := now.Add(stepTTL)
	if exp.After(maxDead) {
		return maxDead
	}
	return exp
}

func resetTimer(t *time.Timer, d time.Duration) {
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
	if d < 0 {
		d = 0
	}
	t.Reset(d)
}
