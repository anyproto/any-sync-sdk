package spaceobjects

import (
	"testing"
	"time"

	"github.com/anyproto/any-sync/app/logger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

func TestLoadObject_SlowLogEmitsPhaseDurations(t *testing.T) {
	env := newLoadEnv(t, "slowlog")
	w := env.open(t, "writer", 1)
	objectId, _ := w.createWithHistory(25)
	w.close()

	core, recorded := observer.New(zapcore.InfoLevel)
	prevLog := storeLog
	prevThreshold := slowLoadThreshold
	storeLog = logger.CtxLogger{Logger: zap.New(core)}
	slowLoadThreshold = 0
	t.Cleanup(func() {
		storeLog = prevLog
		slowLoadThreshold = prevThreshold
	})

	r := env.open(t, "reader", 1)
	r.get(objectId)

	entries := recorded.FilterMessage("loadObject slow").All()
	require.NotEmpty(t, entries)

	var found bool
	for _, entry := range entries {
		ctxMap := entry.ContextMap()
		if ctxMap["objectId"] != objectId {
			continue
		}
		found = true
		assert.Equal(t, env.spaceId, ctxMap["spaceId"])
		assert.Equal(t, true, ctxMap["firstRestore"])
		assert.Equal(t, false, ctxMap["rebuilding"])

		dGet, ok := ctxMap["getSpace"].(time.Duration)
		require.True(t, ok)
		dCtrl, ok := ctxMap["ctrl"].(time.Duration)
		require.True(t, ok)
		dOpen, ok := ctxMap["openTree"].(time.Duration)
		require.True(t, ok)
		dCold, ok := ctxMap["coldRestore"].(time.Duration)
		require.True(t, ok)
		dTotal, ok := ctxMap["total"].(time.Duration)
		require.True(t, ok)

		assert.GreaterOrEqual(t, dGet, time.Duration(0))
		assert.GreaterOrEqual(t, dCtrl, time.Duration(0))
		assert.Greater(t, dOpen, time.Duration(0))
		assert.Greater(t, dCold, time.Duration(0))
		assert.Greater(t, dTotal, time.Duration(0))
		assert.LessOrEqual(t, dGet+dCtrl+dOpen+dCold, dTotal)
		assert.NotContains(t, ctxMap, "error")
	}
	assert.True(t, found, "expected loadObject slow log entry for %s", objectId)

	// Slow failed loads must also emit loadObject slow with the error recorded.
	const missingId = "missing-object-id"
	_, err := r.st.Get(env.ctx, missingId)
	require.Error(t, err)

	var foundErr bool
	for _, entry := range recorded.FilterMessage("loadObject slow").All() {
		ctxMap := entry.ContextMap()
		if ctxMap["objectId"] != missingId {
			continue
		}
		foundErr = true
		assert.Equal(t, env.spaceId, ctxMap["spaceId"])
		assert.NotEmpty(t, ctxMap["error"])
	}
	assert.True(t, foundErr, "expected loadObject slow log entry for failed load %s", missingId)

	// Below-threshold loads must stay silent.
	slowLoadThreshold = time.Hour
	r2 := env.open(t, "reader2", 1)
	beforeCount := recorded.FilterMessage("loadObject slow").Len()
	r2.get(objectId)
	assert.Equal(t, beforeCount, recorded.FilterMessage("loadObject slow").Len())
}
