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
	a := sharingAPI()
	ctx, done := a.afterFirstPush(context.Background())
	defer done()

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
	after, doneAfter := a.afterFirstPush(ended)
	defer doneAfter()
	calls := 0
	err = callWaitingForLog(after, func(ctx context.Context) error {
		calls++
		return ctx.Err()
	})
	require.NoError(t, err)
	assert.Equal(t, 1, calls)

	// An answer of the network is returned as it is.
	refused := errors.New("refused")
	require.ErrorIs(t, callWaitingForLog(ctx, func(context.Context) error { return refused }), refused)
}

// The steps of a sharing call after the first push have sharingTimeout
// together, whatever the caller's deadline, and a request in flight
// ends when the service closes.
func TestAfterFirstPush_EndsWithTheService(t *testing.T) {
	a := sharingAPI()
	caller, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()
	ctx, done := a.afterFirstPush(caller)
	defer done()
	deadline, ok := ctx.Deadline()
	require.True(t, ok)
	assert.LessOrEqual(t, time.Until(deadline), time.Minute)
	assert.Greater(t, time.Until(deadline), time.Minute-5*time.Second)

	a.s.parent.seedCancel()
	err := callWaitingForLog(ctx, func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})
	require.ErrorIs(t, err, context.Canceled)
}

// sharingAPI returns the ACL API of a space whose service owns the
// context of its sharing calls and nothing else.
func sharingAPI() *aclAPI {
	s := &Service{}
	s.seedCtx, s.seedCancel = context.WithCancel(context.Background())
	return &aclAPI{s: &spaceImpl{parent: s}}
}
