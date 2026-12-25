package logx

import (
	"errors"
	"testing"
	"time"

	"github.com/anyproto/any-sync/app/logger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

// fakeClock replaces the Every clock for one test.
func fakeClock(t *testing.T) *time.Time {
	t.Helper()
	clock := time.Unix(1_000_000, 0)
	prev := now
	now = func() time.Time { return clock }
	t.Cleanup(func() { now = prev })
	return &clock
}

func TestEvery(t *testing.T) {
	clock := fakeClock(t)
	var e Every

	held, ok := e.Allow()
	require.True(t, ok, "the first call logs")
	assert.Zero(t, held)

	for range 3 {
		*clock = clock.Add(10 * time.Second)
		_, ok = e.Allow()
		assert.False(t, ok, "calls within the interval are held back")
	}

	*clock = clock.Add(Interval)
	held, ok = e.Allow()
	require.True(t, ok, "the first call after the interval logs")
	assert.Equal(t, 3, held)

	*clock = clock.Add(Interval)
	held, ok = e.Allow()
	require.True(t, ok)
	assert.Zero(t, held, "the count restarts after each line")
}

func TestEveryKey(t *testing.T) {
	clock := fakeClock(t)
	var e EveryKey

	_, ok := e.Allow("a")
	require.True(t, ok)
	_, ok = e.Allow("b")
	require.True(t, ok, "each key has its own interval")
	_, ok = e.Allow("a")
	assert.False(t, ok)

	*clock = clock.Add(Interval)
	held, ok := e.Allow("a")
	require.True(t, ok)
	assert.Equal(t, 1, held)
}

func TestEveryKeyDropsIdleKeys(t *testing.T) {
	clock := fakeClock(t)
	var e EveryKey
	_, _ = e.Allow("busy")
	_, _ = e.Allow("busy") // held back: kept while its count is pending
	for i := range maxIdleKeys - 1 {
		_, _ = e.Allow(string(rune('A' + i)))
	}
	require.Len(t, e.keys, maxIdleKeys)

	*clock = clock.Add(Interval)
	_, ok := e.Allow("new")
	require.True(t, ok)
	assert.Len(t, e.keys, 2, "idle keys go, the key with a held call stays")

	held, ok := e.Allow("busy")
	require.True(t, ok)
	assert.Equal(t, 1, held)
}

func TestSteps(t *testing.T) {
	core, logs := observer.New(zapcore.DebugLevel)
	steps := NewSteps(logger.CtxLogger{Logger: zap.New(core)}, "phase")

	steps.Step("one", nil, zap.Int("n", 2))
	steps.Step("two", errors.New("boom"))
	steps.Done()

	entries := logs.All()
	require.Len(t, entries, 3)
	for i, want := range []struct {
		step  string
		level zapcore.Level
	}{{"one", zapcore.InfoLevel}, {"two", zapcore.WarnLevel}, {"done", zapcore.InfoLevel}} {
		fields := entries[i].ContextMap()
		assert.Equal(t, "phase", entries[i].Message)
		assert.Equal(t, want.level, entries[i].Level)
		assert.Equal(t, want.step, fields["step"])
		assert.Contains(t, fields, "dur")
	}
	assert.Equal(t, int64(2), entries[0].ContextMap()["n"])
	assert.Equal(t, "boom", entries[1].ContextMap()["error"])
}

func TestSlowest(t *testing.T) {
	byName := map[string]time.Duration{
		"pool":     10 * time.Second,
		"headsync": 1200 * time.Millisecond,
		"b":        time.Millisecond,
		"a":        time.Millisecond,
		"quick":    time.Microsecond,
	}
	assert.Equal(t, "pool=10s,headsync=1.2s,a=1ms", Slowest(byName, 3))
	assert.Equal(t, "pool=10s,headsync=1.2s,a=1ms,b=1ms", Slowest(byName, 10), "under a millisecond is left out")
	assert.Equal(t, "pool=10s", Slowest(byName, 1))
	assert.Empty(t, Slowest(map[string]time.Duration{"quick": 0}, 3))
	assert.Equal(t, map[string]time.Duration{"x": 1500 * time.Millisecond}, Millis(map[string]int64{"x": 1500}))
}
