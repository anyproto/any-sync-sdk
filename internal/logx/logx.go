// Package logx holds the SDK's lifecycle-step and rate-limited log helpers.
package logx

import (
	"cmp"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/anyproto/any-sync/app/logger"
	"go.uber.org/zap"
)

// Steps logs the steps of one lifecycle phase, each with its duration.
type Steps struct {
	start time.Time
	last  time.Time
	msg   string
	log   logger.CtxLogger
}

// NewSteps starts a phase; msg is the message of each of its lines.
func NewSteps(log logger.CtxLogger, msg string) *Steps {
	now := time.Now()
	return &Steps{start: now, last: now, msg: msg, log: log}
}

// Step logs the step that ran since the previous one: Info, or Warn
// with err when it failed.
func (s *Steps) Step(name string, err error, fields ...zap.Field) {
	now := time.Now()
	all := append([]zap.Field{zap.String("step", name), zap.Duration("dur", now.Sub(s.last))}, fields...)
	s.last = now
	if err != nil {
		s.log.Warn(s.msg, append(all, zap.Error(err))...)
		return
	}
	s.log.Info(s.msg, all...)
}

// Done logs the phase total.
func (s *Steps) Done(fields ...zap.Field) {
	s.log.Info(s.msg, append([]zap.Field{zap.String("step", "done"), zap.Duration("dur", time.Since(s.start))}, fields...)...)
}

// Interval is the least time between two lines of one Every.
const Interval = time.Minute

// now is the clock of Every; tests replace it.
var now = time.Now

// Every lets one call through per Interval and counts the calls it holds
// back. The zero value is ready to use.
type Every struct {
	last time.Time
	held int
	mu   sync.Mutex
}

// Allow reports whether the caller logs now, and how many calls were held
// back since the last one that did.
func (e *Every) Allow() (held int, ok bool) {
	t := now()
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.last.IsZero() && t.Sub(e.last) < Interval {
		e.held++
		return 0, false
	}
	held, e.held, e.last = e.held, 0, t
	return held, true
}

// maxIdleKeys bounds the keys EveryKey keeps before it drops idle ones.
const maxIdleKeys = 256

// EveryKey is Every kept per key. The zero value is ready to use.
type EveryKey struct {
	keys map[string]*Every
	mu   sync.Mutex
}

// Allow is Every.Allow for key.
func (e *EveryKey) Allow(key string) (held int, ok bool) {
	e.mu.Lock()
	if e.keys == nil {
		e.keys = make(map[string]*Every)
	}
	ev := e.keys[key]
	if ev == nil {
		if len(e.keys) >= maxIdleKeys {
			e.dropIdle()
		}
		ev = &Every{}
		e.keys[key] = ev
	}
	e.mu.Unlock()
	return ev.Allow()
}

// dropIdle forgets the keys with nothing held back that last logged an
// interval ago or more; a key not yet used is kept. Called with mu held.
func (e *EveryKey) dropIdle() {
	t := now()
	for k, ev := range e.keys {
		ev.mu.Lock()
		idle := ev.held == 0 && !ev.last.IsZero() && t.Sub(ev.last) >= Interval
		ev.mu.Unlock()
		if idle {
			delete(e.keys, k)
		}
	}
}

// Held is the field that carries the count Allow returns.
func Held(n int) zap.Field { return zap.Int("held", n) }

// Slowest renders the n largest durations of byName as "name=dur,…",
// leaving out the ones under a millisecond.
func Slowest[M ~map[string]time.Duration](byName M, n int) string {
	names := slices.DeleteFunc(slices.Collect(maps.Keys(byName)), func(name string) bool {
		return byName[name] < time.Millisecond
	})
	slices.SortFunc(names, func(a, b string) int {
		return cmp.Or(cmp.Compare(byName[b], byName[a]), strings.Compare(a, b))
	})
	var sb strings.Builder
	for i, name := range names[:min(n, len(names))] {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(name)
		sb.WriteByte('=')
		sb.WriteString(byName[name].Round(time.Millisecond).String())
	}
	return sb.String()
}

// Millis converts a per-name millisecond map, as any-sync's app.Stat
// carries, into durations.
func Millis(ms map[string]int64) map[string]time.Duration {
	out := make(map[string]time.Duration, len(ms))
	for k, v := range ms {
		out[k] = time.Duration(v) * time.Millisecond
	}
	return out
}
