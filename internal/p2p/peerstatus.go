package p2p

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/anyproto/any-sync-sdk/config"
)

// Tier is a peer's liveness class, derived from how long ago it was
// last seen. It sets how eagerly the connector dials the peer and
// whether the peer is offered to sync at all.
type Tier uint8

const (
	// TierActive — seen recently; kept connected with a short backoff.
	TierActive Tier = iota
	// TierStale — probed on a slow cadence, after active peers.
	TierStale
	// TierDormant — probed at startup and every few hours.
	TierDormant
	// TierDisabled — never dialed, dropped from the addr book and the
	// inbound allowlist until fresh evidence arrives.
	TierDisabled
)

// String returns a stable lowercase token for logging / status.
func (t Tier) String() string {
	switch t {
	case TierActive:
		return "active"
	case TierStale:
		return "stale"
	case TierDormant:
		return "dormant"
	default:
		return "disabled"
	}
}

// Thresholds are the tier boundaries on the age of a peer's LastSeen.
type Thresholds struct {
	Stale, Dormant, Disable time.Duration
}

// ThresholdsFrom reads the tier boundaries from the global config
// (defaults already applied by WithDefaults).
func ThresholdsFrom(g config.GlobalP2P) Thresholds {
	return Thresholds{Stale: g.StaleAfter, Dormant: g.DormantAfter, Disable: g.DisableAfter}
}

// TierFor classifies a LastSeen age.
func TierFor(age time.Duration, th Thresholds) Tier {
	switch {
	case age >= th.Disable:
		return TierDisabled
	case age >= th.Dormant:
		return TierDormant
	case age >= th.Stale:
		return TierStale
	default:
		return TierActive
	}
}

// tierOf classifies rec at now; a peer never seen is disabled.
func tierOf(rec PeerRecord, now time.Time, th Thresholds) Tier {
	if rec.LastSeen.IsZero() {
		return TierDisabled
	}
	return TierFor(now.Sub(rec.LastSeen), th)
}

// PeerRecord is the persisted liveness record of one peer.
type PeerRecord struct {
	// LastSeen is the newest evidence the peer is alive: a key-value
	// heartbeat (publisher clock, clamped to now) or a local
	// connection.
	LastSeen time.Time `json:"lastSeen"`
	// LastAttempt is the last global dial attempt.
	LastAttempt time.Time `json:"lastAttempt,omitempty"`
	// Failures counts consecutive failed global dials; a success or
	// fresh evidence resets it.
	Failures int `json:"failures,omitempty"`
}

// statusFile is the on-disk shape of the status book.
type statusFile struct {
	Version int                   `json:"v"`
	Peers   map[string]PeerRecord `json:"peers"`
}

// statusFileVersion is the current on-disk format.
const statusFileVersion = 1

const statusSaveDelay = 2 * time.Second

// StatusBook keeps every known peer's liveness record, persisted as
// one JSON file under DataDir (same low-ceremony persistence as the
// p2p port file), written debounced. Records outlive restarts so a
// device that was offline for weeks resumes with the right tiers
// instead of dialing every stale peer at boot.
type StatusBook struct {
	path string
	th   Thresholds
	now  func() time.Time

	mu        sync.Mutex
	peers     map[string]PeerRecord
	dirty     bool
	saveTimer *time.Timer
	closed    bool
	// onAdvance fires (outside the lock) when a peer's LastSeen moved
	// forward — the connector's reactivation wake-up.
	onAdvance func(peerId string)
	// onEnable fires (outside the lock) when Seen or Attempt takes a
	// peer out of the disabled tier, which the peer store hides.
	onEnable func(peerId string)
}

// NewStatusBook creates a book persisted at path; empty path keeps it
// in memory only.
func NewStatusBook(path string, th Thresholds) *StatusBook {
	return &StatusBook{
		path:  path,
		th:    th,
		now:   time.Now,
		peers: map[string]PeerRecord{},
	}
}

// SetOnAdvance installs the LastSeen-advanced hook. Set at wiring time.
func (b *StatusBook) SetOnAdvance(fn func(peerId string)) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.onAdvance = fn
}

// SetOnEnable installs the left-the-disabled-tier hook. Set at wiring
// time. Ageing into the disabled tier fires nothing: a live peer's
// records refresh LastSeen long before that.
func (b *StatusBook) SetOnEnable(fn func(peerId string)) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.onEnable = fn
}

// Load reads the persisted records; a missing file is an empty book.
// Records past the disable threshold are dropped: the peer is disabled
// anyway and a fresh row re-creates its record.
func (b *StatusBook) Load() error {
	if b.path == "" {
		return nil
	}
	raw, err := os.ReadFile(b.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var f statusFile
	if err = json.Unmarshal(raw, &f); err != nil {
		return err
	}
	if f.Version > statusFileVersion {
		return fmt.Errorf("peer status file version %d is newer than %d", f.Version, statusFileVersion)
	}
	now := b.now()
	b.mu.Lock()
	defer b.mu.Unlock()
	pruned := false
	for id, rec := range f.Peers {
		if b.th.Disable > 0 && !rec.LastSeen.IsZero() && now.Sub(rec.LastSeen) >= b.th.Disable {
			pruned = true
			continue
		}
		b.peers[id] = rec
	}
	if pruned {
		b.markDirtyLocked()
	}
	return nil
}

// Seen records liveness evidence at time at. Publisher clocks are
// untrusted: at is clamped to now. Reports whether LastSeen advanced.
func (b *StatusBook) Seen(peerId string, at time.Time) bool {
	now := b.now()
	if at.After(now) {
		at = now
	}
	b.mu.Lock()
	rec := b.peers[peerId]
	if !at.After(rec.LastSeen) {
		b.mu.Unlock()
		return false
	}
	was := tierOf(rec, now, b.th)
	rec.LastSeen = at
	rec.Failures = 0
	b.peers[peerId] = rec
	b.markDirtyLocked()
	fn := b.onAdvance
	enabled := b.enabledHookLocked(was, rec, now)
	b.mu.Unlock()
	if fn != nil {
		fn(peerId)
	}
	if enabled != nil {
		enabled(peerId)
	}
	return true
}

// Attempt records the outcome of a global dial: success is liveness
// evidence and clears the failure streak; failure extends it.
func (b *StatusBook) Attempt(peerId string, ok bool) {
	now := b.now()
	b.mu.Lock()
	rec := b.peers[peerId]
	was := tierOf(rec, now, b.th)
	rec.LastAttempt = now
	if ok {
		rec.Failures = 0
		if now.After(rec.LastSeen) {
			rec.LastSeen = now
		}
	} else {
		rec.Failures++
	}
	b.peers[peerId] = rec
	b.markDirtyLocked()
	enabled := b.enabledHookLocked(was, rec, now)
	b.mu.Unlock()
	if enabled != nil {
		enabled(peerId)
	}
}

// enabledHookLocked returns onEnable when rec left the disabled tier
// from was, else nil. Callers hold b.mu.
func (b *StatusBook) enabledHookLocked(was Tier, rec PeerRecord, now time.Time) func(string) {
	if was != TierDisabled || tierOf(rec, now, b.th) == TierDisabled {
		return nil
	}
	return b.onEnable
}

// Get returns a peer's record.
func (b *StatusBook) Get(peerId string) (PeerRecord, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	rec, ok := b.peers[peerId]
	return rec, ok
}

// LastSeen returns a peer's LastSeen, zero when unknown.
func (b *StatusBook) LastSeen(peerId string) time.Time {
	rec, _ := b.Get(peerId)
	return rec.LastSeen
}

// Tier classifies a peer now. Unknown peers are disabled: every global
// peer gets a Seen call from its key-value record before it is used.
func (b *StatusBook) Tier(peerId string) Tier {
	rec, _ := b.Get(peerId)
	return tierOf(rec, b.now(), b.th)
}

// Thresholds returns the configured tier boundaries.
func (b *StatusBook) Thresholds() Thresholds { return b.th }

// Forget drops a peer's record.
func (b *StatusBook) Forget(peerId string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.peers[peerId]; !ok {
		return
	}
	delete(b.peers, peerId)
	b.markDirtyLocked()
}

// markDirtyLocked schedules a debounced save. Callers hold b.mu.
func (b *StatusBook) markDirtyLocked() {
	b.dirty = true
	if b.path == "" || b.closed || b.saveTimer != nil {
		return
	}
	b.saveTimer = time.AfterFunc(statusSaveDelay, func() {
		if err := b.Flush(); err != nil {
			log.Warn("persist peer status", zap.Error(err))
		}
	})
}

// Flush writes the book now (fsync, atomic replace). No-op when clean.
// The book stays dirty until the replace succeeded, so a failed write
// is retried by the next change.
func (b *StatusBook) Flush() error {
	b.mu.Lock()
	if b.saveTimer != nil {
		b.saveTimer.Stop()
		b.saveTimer = nil
	}
	if !b.dirty || b.path == "" {
		b.mu.Unlock()
		return nil
	}
	snapshot := statusFile{Version: statusFileVersion, Peers: make(map[string]PeerRecord, len(b.peers))}
	for id, rec := range b.peers {
		snapshot.Peers[id] = rec
	}
	b.mu.Unlock()

	err := writeFileSync(b.path, snapshot)
	b.mu.Lock()
	if err == nil {
		b.dirty = false
	} else if !b.closed {
		b.markDirtyLocked()
	}
	b.mu.Unlock()
	return err
}

// writeFileSync writes v as JSON to a temp file, fsyncs it and renames
// it over path.
func writeFileSync(path string, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err = f.Write(raw); err != nil {
		_ = f.Close()
		return err
	}
	if err = f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// Close flushes pending changes, then refuses further saves.
func (b *StatusBook) Close() error {
	err := b.Flush()
	b.mu.Lock()
	b.closed = true
	if b.saveTimer != nil {
		b.saveTimer.Stop()
		b.saveTimer = nil
	}
	b.mu.Unlock()
	return err
}
