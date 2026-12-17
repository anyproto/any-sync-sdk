// Package grantsync lets a device of the account learn that another device got
// a new sync receipt, so a device the nodes still refuse asks the coordinator
// at once instead of at its next scheduled fetch, which for an empty receipt is
// hours away.
//
// Each device keeps one row in the tech space's key-value store under rowKey:
// the digest of its receipt's rights and the coordinator time it was signed
// at, rewritten with every new receipt. The store keeps one row per key and
// device, so devices never overwrite each other's.
//
// A sibling's row is pending while its rights differ and this device's
// receipt is not signed Margin after it; while one is, the device asks for a
// receipt at most once per Pause, a pause that doubles up to MaxPause while
// the asks bring no new receipt. A device whose rights change asks once more
// CacheAge later: a coordinator replica whose clock runs ahead can answer from
// a cache older than a grant change and sign it after the fresh receipt.
//
// tla/GrantHint.tla models these rules.
package grantsync

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/anyproto/any-sync/app/logger"
	"github.com/anyproto/any-sync/auth/authclient"
	"github.com/anyproto/any-sync/commonspace/object/keyvalue/keyvaluestorage"
	"github.com/anyproto/any-sync/commonspace/object/keyvalue/keyvaluestorage/innerstorage"
	"github.com/cheggaaa/mb/v3"
	"go.uber.org/zap"
)

var log = logger.NewNamed("sdk.grantsync")

const (
	defaultPause    = 10 * time.Second
	defaultMaxPause = 15 * time.Minute
	defaultCacheAge = time.Minute
	defaultMargin   = time.Minute
)

// Auth is the receipt client of the account.
type Auth interface {
	AuthState() authclient.State
	AuthRefresh()
	AuthObserve(fn func(authclient.State)) (cancel func())
}

// KeyValueHandler takes a batch of applied key-value writes.
type KeyValueHandler = func(decryptor keyvaluestorage.Decryptor, kvs []innerstorage.KeyValue)

// Deps is what the service uses of the SDK.
type Deps struct {
	Auth Auth
	// KVStore opens the tech space's default key-value store.
	KVStore func(ctx context.Context) (keyvaluestorage.Storage, error)
	// OnKeyValues registers the handler of the tech space's applied key-value writes.
	OnKeyValues func(h KeyValueHandler) (cancel func())
	// SelfPeerId identifies this device's row.
	SelfPeerId string
}

// Config tunes the service; a zero field takes its default.
type Config struct {
	// Pause is the least time between two refreshes that siblings' rows ask for.
	Pause time.Duration
	// MaxPause caps the pause, which doubles while the refreshes bring no new
	// receipt, as when the coordinator is out of reach.
	MaxPause time.Duration
	// CacheAge is how long after a change of rights the device asks once more:
	// the longest a coordinator replica serves a cached receipt.
	CacheAge time.Duration
	// Margin is how much later a receipt must be signed than a sibling's to
	// settle it. It exceeds the clock difference of the coordinator replicas.
	Margin time.Duration
}

func (c Config) withDefaults() Config {
	if c.Pause <= 0 {
		c.Pause = defaultPause
	}
	if c.MaxPause < c.Pause {
		c.MaxPause = max(defaultMaxPause, c.Pause)
	}
	if c.CacheAge <= 0 {
		c.CacheAge = defaultCacheAge
	}
	if c.Margin <= 0 {
		c.Margin = defaultMargin
	}
	return c
}

// event is a sibling's row, or a change of this device's receipt when peerId is empty.
type event struct {
	peerId string
	row    Row
}

// Service publishes this device's row and refreshes its receipt for its siblings' rows.
type Service struct {
	ctx         context.Context
	events      *mb.MB[event]
	now         func() time.Time
	cancel      context.CancelFunc
	done        chan struct{}
	unobserve   func()
	unsubscribe func()
	// the worker's own
	rows        map[string]Row
	deps        Deps
	lastRefresh time.Time
	followAt    time.Time
	mine        Row
	published   Row
	cfg         Config
	pause       time.Duration
	margin      uint64
	closeOnce   sync.Once
	hasMine     bool
	// answered tells whether a new receipt or a new pending row came since the last ask
	answered bool
	loaded   bool
}

// New starts the service. It registers its handlers before it reads the
// store, so no row applied in between is missed.
func New(deps Deps, cfg Config) *Service {
	s := &Service{
		deps: deps,
		// wall time, as the auth client keeps: a pause spans a sleep of the device
		now:    func() time.Time { return time.Now().Round(0) },
		events: mb.New[event](0),
		done:   make(chan struct{}),
		cfg:    cfg.withDefaults(),
		rows:   map[string]Row{},
	}
	s.pause = s.cfg.Pause
	s.margin = uint64((s.cfg.Margin + time.Second - 1) / time.Second)
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.unsubscribe = deps.OnKeyValues(s.onKeyValues)
	s.unobserve = deps.Auth.AuthObserve(func(authclient.State) {
		_ = s.events.TryAdd(event{})
	})
	go s.run()
	return s
}

// onKeyValues runs on any-sync's apply path and only enqueues.
func (s *Service) onKeyValues(decryptor keyvaluestorage.Decryptor, kvs []innerstorage.KeyValue) {
	for _, kv := range kvs {
		if kv.Key != rowKey || kv.PeerId == s.deps.SelfPeerId {
			continue
		}
		raw, err := decryptor(kv)
		if err != nil {
			log.Warn("decrypt grants row", zap.String("peerId", kv.PeerId), zap.Error(err))
			continue
		}
		row, ok := decodeRow(raw)
		if !ok {
			continue
		}
		_ = s.events.TryAdd(event{peerId: kv.PeerId, row: row})
	}
}

// Close stops the service and waits for its worker. Idempotent.
func (s *Service) Close() {
	s.closeOnce.Do(func() {
		s.unsubscribe()
		s.unobserve()
		s.cancel()
		_ = s.events.Close()
		<-s.done
	})
}

func (s *Service) run() {
	defer close(s.done)
	s.step()
	for {
		ctx, cancel := s.ctx, context.CancelFunc(func() {})
		if due := s.nextDue(); !due.IsZero() {
			ctx, cancel = context.WithDeadline(s.ctx, due)
		}
		evs, err := s.events.Wait(ctx)
		cancel()
		if s.ctx.Err() != nil || (err != nil && !errors.Is(err, context.DeadlineExceeded)) {
			return
		}
		for _, ev := range evs {
			if ev.peerId != "" {
				s.takeRow(ev.peerId, ev.row)
			}
		}
		s.step()
	}
}

// takeRow keeps a sibling's row. A new pending row restarts the pause.
func (s *Service) takeRow(peerId string, row Row) {
	if s.rows[peerId] == row {
		return
	}
	s.rows[peerId] = row
	if s.hasMine && row.pendingFor(s.mine, s.margin) {
		s.pause, s.answered = s.cfg.Pause, true
	}
}

// load reads the rows already in the store: the siblings' and the one this
// device wrote last. It reports false when the store cannot be read.
func (s *Service) load() bool {
	store, err := s.deps.KVStore(s.ctx)
	if err != nil {
		log.Warn("open the tech space's key-value store", zap.Error(err))
		return false
	}
	err = store.GetAll(s.ctx, rowKey, func(decryptor keyvaluestorage.Decryptor, values []innerstorage.KeyValue) error {
		for _, kv := range values {
			// the read is by prefix
			if kv.Key != rowKey {
				continue
			}
			raw, err := decryptor(kv)
			if err != nil {
				continue
			}
			row, ok := decodeRow(raw)
			switch {
			case !ok:
			case kv.PeerId == s.deps.SelfPeerId:
				s.published = row
			default:
				s.rows[kv.PeerId] = row
			}
		}
		return nil
	})
	if err != nil {
		log.Warn("read grants rows", zap.Error(err))
		return false
	}
	return true
}

// step publishes this device's receipt when it is new and refreshes the
// receipt when a sibling's row or a change of rights asks for it.
func (s *Service) step() {
	if s.ctx.Err() != nil {
		return
	}
	// the published row is what a change of rights after a restart is told by
	if !s.loaded {
		if s.loaded = s.load(); !s.loaded {
			return
		}
	}
	s.noteMine()
	if !s.hasMine {
		return
	}
	if s.mine != s.published {
		s.publish()
	}
	now := s.now()
	followDue := !s.followAt.IsZero() && !now.Before(s.followAt)
	peerId, pending := s.pendingPeer()
	hintDue := pending && !now.Before(s.lastRefresh.Add(s.pause))
	if !followDue && !hintDue {
		return
	}
	if followDue {
		s.followAt = time.Time{}
	} else if !s.lastRefresh.IsZero() && !s.answered {
		s.pause = min(2*s.pause, s.cfg.MaxPause)
	}
	s.lastRefresh, s.answered = now, false
	log.Info("ask for a new sync receipt",
		zap.Bool("rightsChanged", followDue), zap.String("siblingPeerId", peerId),
		zap.String("digest", s.mine.Digest), zap.Uint64("issuedAt", s.mine.IssuedAt))
	s.deps.Auth.AuthRefresh()
}

// noteMine takes the receipt the auth client holds once the coordinator has
// answered. A change of rights since the last one, or since the row published
// before a restart, arms the follow-up.
func (s *Service) noteMine() {
	st := s.deps.Auth.AuthState()
	if !st.Fetched {
		return
	}
	row, ok := rowOf(st.Receipt)
	if !ok || (s.hasMine && row == s.mine) {
		return
	}
	prev := s.mine
	if !s.hasMine {
		prev = s.published
	}
	if prev.Digest != "" && row.Digest != prev.Digest {
		s.followAt = s.now().Add(s.cfg.CacheAge)
	}
	s.mine, s.hasMine = row, true
	s.answered, s.pause = true, s.cfg.Pause
}

// pendingPeer returns a sibling whose row asks for a refresh.
func (s *Service) pendingPeer() (peerId string, ok bool) {
	for id, row := range s.rows {
		if row.pendingFor(s.mine, s.margin) {
			return id, true
		}
	}
	return "", false
}

func (s *Service) publish() {
	raw, err := encodeRow(s.mine)
	if err != nil {
		return
	}
	store, err := s.deps.KVStore(s.ctx)
	if err == nil {
		err = store.Set(s.ctx, rowKey, raw)
	}
	if err != nil {
		log.Warn("publish grants row", zap.Error(err))
		return
	}
	s.published = s.mine
}

// nextDue returns when the worker steps without an event, zero for never.
func (s *Service) nextDue() (due time.Time) {
	earliest := func(at time.Time) {
		if due.IsZero() || at.Before(due) {
			due = at
		}
	}
	if !s.followAt.IsZero() {
		earliest(s.followAt)
	}
	if !s.loaded {
		earliest(s.now().Add(s.cfg.Pause))
	}
	if !s.hasMine {
		return due
	}
	if _, pending := s.pendingPeer(); pending {
		earliest(s.lastRefresh.Add(s.pause))
	}
	if s.mine != s.published {
		// a failed write is tried again
		earliest(s.now().Add(s.cfg.Pause))
	}
	return due
}
