package anysyncx

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// WithSpaceOpen leaves a space that is not loaded alone: fn does not run
// and the space does not load.
func TestWithSpaceOpen_NotLoaded(t *testing.T) {
	ctx := context.Background()
	a := newOfflineApp(t)
	stored := deriveTestSpace(t, a, "test.sections.open.stored", true)
	stored.store(t, a)
	absent := deriveTestSpace(t, a, "test.sections.open.absent", true)

	for _, id := range []string{stored.id, absent.id} {
		ran := false
		held, err := a.WithSpaceOpen(ctx, id, func() error {
			ran = true
			return nil
		})
		require.NoError(t, err)
		assert.False(t, held)
		assert.False(t, ran)
		_, ok := a.PeekSpace(id)
		assert.False(t, ok, "the space loaded")
	}
}

// WithSpaceOpen holds a loaded space's runtime open for fn: an evict
// started during fn closes the runtime only after fn returns, and fn's
// error is WithSpaceOpen's.
func TestWithSpaceOpen_EvictWaitsForFn(t *testing.T) {
	ctx := context.Background()
	errFn := errors.New("test: fn failed")
	a := newOfflineApp(t)
	sp := deriveTestSpace(t, a, "test.sections.open.held", true)
	_, err := sp.load(ctx, a)
	require.NoError(t, err)
	rt := a.sync.runtime(sp.id)
	require.NotNil(t, rt)

	var evicted <-chan error
	held, err := a.WithSpaceOpen(ctx, sp.id, func() error {
		evicted = goErr(func() error { return a.EvictSpace(ctx, sp.id) })
		require.Eventually(t, rt.closing.Load, waitTimeout, stillBlocked/10, "the evict closing the runtime")
		requireBlocked(t, evicted, "an evict during fn")
		return errFn
	})
	assert.True(t, held)
	require.ErrorIs(t, err, errFn)
	require.NoError(t, recv(t, evicted, "the evict"))
	requireGone(t, a, sp.id)
}

// WithSpaceOpen leaves a closing runtime alone: fn does not run.
func TestWithSpaceOpen_ClosingRuntime(t *testing.T) {
	ctx := context.Background()
	a := newOfflineApp(t)
	sp := deriveTestSpace(t, a, "test.sections.open.closing", true)
	inClose, released := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(released) })
	defer release()
	newTestHooks(a, firstAttachment(func(att *testAttachment) error {
		att.onClose = func() {
			close(inClose)
			<-released
		}
		return nil
	}))
	_, err := sp.load(ctx, a)
	require.NoError(t, err)

	evicted := goErr(func() error { return a.EvictSpace(ctx, sp.id) })
	recv(t, inClose, "the close")
	ran := false
	held, err := a.WithSpaceOpen(ctx, sp.id, func() error {
		ran = true
		return nil
	})
	require.NoError(t, err)
	assert.False(t, held)
	assert.False(t, ran)

	release()
	require.NoError(t, recv(t, evicted, "the evict"))
	requireGone(t, a, sp.id)
}
