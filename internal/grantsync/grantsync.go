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
// receipt at most once per Pause. A device whose rights change asks once more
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
	defaultCacheAge = time.Minute
	defaultMargin   = time.Minute
)

// Auth is the receipt client of the account.
type Auth interface {
	AuthState() authclient.State
	AuthRefresh()
	AuthObserve(fn func(authclient.State)) (cancel func())
}

// KVStore returns the tech space's default key-value store.
type KVStore func(ctx context.Context) (keyvaluestorage.Storage, error)

// Config tunes the service; a zero field takes its default.
type Config struct {
	// Pause is the least time between two refreshes that siblings' rows ask for.
	Pause time.Duration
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
	auth       Auth
	kvStore    KVStore
	now        func() time.Time
	events     *mb.MB[event]
	ctx        context.Context
	cancel     context.CancelFunc
	done       chan struct{}
	unobserve  func()
	selfPeerId string
	cfg        Config
	closeOnce  sync.Once

	// the worker's own
	rows        map[string]Row
	lastRefresh time.Time
	followAt    time.Time
	mine        Row
	published   Row
	hasMine     bool
}

// New starts the service. selfPeerId identifies this device's row.
func New(auth Auth, kvStore KVStore, selfPeerId string, cfg Config) *Service {
	s := &Service{
		auth:       auth,
		kvStore:    kvStore,
		now:        time.Now,
		events:     mb.New[event](0),
		done:       make(chan struct{}),
		selfPeerId: selfPeerId,
		cfg:        cfg.withDefaults(),
		rows:       map[string]Row{},
	}
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.unobserve = auth.AuthObserve(func(authclient.State) {
		_ = s.events.TryAdd(event{})
	})
	go s.run()
	return s
}

// OnKeyValues takes the tech space's applied key-value writes (wire via
// App.OnKeyValues). It runs on any-sync's apply path and only enqueues.
func (s *Service) OnKeyValues(decryptor keyvaluestorage.Decryptor, kvs []innerstorage.KeyValue) {
	for _, kv := range kvs {
		if kv.Key != rowKey || kv.PeerId == s.selfPeerId {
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
		s.unobserve()
		s.cancel()
		_ = s.events.Close()
		<-s.done
	})
}

func (s *Service) run() {
	defer close(s.done)
	s.load()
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
				s.rows[ev.peerId] = ev.row
			}
		}
		s.step()
	}
}

// load reads the rows already in the store: the siblings' and the one this
// device wrote last.
func (s *Service) load() {
	store, err := s.kvStore(s.ctx)
	if err != nil {
		log.Warn("open the tech space's key-value store", zap.Error(err))
		return
	}
	err = store.GetAll(s.ctx, rowKey, func(decryptor keyvaluestorage.Decryptor, values []innerstorage.KeyValue) error {
		for _, kv := range values {
			raw, err := decryptor(kv)
			if err != nil {
				continue
			}
			row, ok := decodeRow(raw)
			switch {
			case !ok:
			case kv.PeerId == s.selfPeerId:
				s.published = row
			default:
				s.rows[kv.PeerId] = row
			}
		}
		return nil
	})
	if err != nil {
		log.Warn("read grants rows", zap.Error(err))
	}
}

// step publishes this device's receipt when it is new and refreshes the
// receipt when a sibling's row or a change of rights asks for it.
func (s *Service) step() {
	now := s.now()
	if st := s.auth.AuthState(); st.Fetched {
		if row, ok := rowOf(st.Receipt); ok {
			if s.hasMine && row.Digest != s.mine.Digest {
				s.followAt = now.Add(s.cfg.CacheAge)
			}
			s.mine, s.hasMine = row, true
		}
	}
	if !s.hasMine {
		return
	}
	if s.mine != s.published {
		s.publish()
	}
	followDue := !s.followAt.IsZero() && !now.Before(s.followAt)
	peerId, pending := s.pendingPeer()
	hintDue := pending && !now.Before(s.lastRefresh.Add(s.cfg.Pause))
	if !followDue && !hintDue {
		return
	}
	if followDue {
		s.followAt = time.Time{}
	}
	s.lastRefresh = now
	log.Info("ask for a new sync receipt",
		zap.Bool("rightsChanged", followDue), zap.String("siblingPeerId", peerId),
		zap.String("digest", s.mine.Digest), zap.Uint64("issuedAt", s.mine.IssuedAt))
	s.auth.AuthRefresh()
}

// pendingPeer returns a sibling whose row asks for a refresh.
func (s *Service) pendingPeer() (peerId string, ok bool) {
	margin := uint64(s.cfg.Margin / time.Second)
	for id, row := range s.rows {
		if row.pendingFor(s.mine, margin) {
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
	store, err := s.kvStore(s.ctx)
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
	if !s.hasMine {
		return due
	}
	if _, pending := s.pendingPeer(); pending {
		earliest(s.lastRefresh.Add(s.cfg.Pause))
	}
	if s.mine != s.published {
		// a failed write is tried again
		earliest(s.now().Add(s.cfg.Pause))
	}
	return due
}
