package spaceimpl

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A sharing call publishes without the caller's deadline. Each request
// that publishes has publishTimeout of its own, and one that runs out
// of it ends the call: it is not taken for a log that is not ready.
func TestCallWaitingForLog_EachRequestHasItsOwnLimit(t *testing.T) {
	ctx := afterFirstPush(context.Background())
	_, bounded := ctx.Deadline()
	require.False(t, bounded, "the steps after the wait carry no deadline of the caller")

	var limits []time.Duration
	err := callWaitingForLog(ctx, func(ctx context.Context) error {
		deadline, ok := ctx.Deadline()
		require.True(t, ok, "a request that publishes has a deadline")
		limits = append(limits, time.Until(deadline))
		return context.DeadlineExceeded
	})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Len(t, limits, 1, "a request that ran out of its time is not repeated")
	assert.LessOrEqual(t, limits[0], publishTimeout)
	assert.Greater(t, limits[0], publishTimeout-5*time.Second)

	// The caller's context ended: the steps go on all the same.
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	calls := 0
	err = callWaitingForLog(afterFirstPush(ended), func(ctx context.Context) error {
		calls++
		return ctx.Err()
	})
	require.NoError(t, err)
	assert.Equal(t, 1, calls)

	// An answer of the network is returned as it is.
	refused := errors.New("refused")
	require.ErrorIs(t, callWaitingForLog(ctx, func(context.Context) error { return refused }), refused)
}
