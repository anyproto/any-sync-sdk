package anysyncx

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/anyproto/any-sync/app/ocache2"
	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var errTestClose = errors.New("test: attachment close failed")

// A load that panics in Attach or in Start closes what it built: no
// runtime stays in the table, the storage is released and can be
// deleted, and the next GetSpace loads one runtime.
func TestLoad_PanicClosesWhatItBuilt(t *testing.T) {
	for _, tc := range []struct {
		name   string
		script func(att *testAttachment) error
	}{
		{"attach", func(*testAttachment) error { panic("test: attach panics") }},
		{"start", func(att *testAttachment) error {
			att.start = func(context.Context, context.Context) error { panic("test: start panics") }
			return nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			a := newOfflineApp(t)
			sp := deriveTestSpace(t, a, "test.sections.panic."+tc.name, true)
			sp.store(t, a)
			hooks := newTestHooks(a, firstAttachment(tc.script))

			_, err := a.GetSpace(ctx, sp.id)
			require.ErrorIs(t, err, ocache2.ErrLoadPanic)
			requireGone(t, a, sp.id)
			alive, _ := hooks.aliveCounts(sp.id)
			assert.Zero(t, alive, "an attachment of the panicked load is open")

			h, err := a.GetSpace(ctx, sp.id)
			require.NoError(t, err)
			assert.Same(t, a.sync.runtime(sp.id), h)
			refs, _ := storeRefs(a, sp.id)
			assert.Equal(t, 2, refs, "the references of one runtime")
			alive, _ = hooks.aliveCounts(sp.id)
			assert.Equal(t, 1, alive)

			require.NoError(t, a.EvictSpace(ctx, sp.id))
			err = a.WithSpaceClosed(ctx, sp.id, func(ctx context.Context) error { return a.DeleteSpaceStorage(ctx, sp.id) })
			require.NoError(t, err)
			assert.False(t, a.SpaceExists(sp.id))
		})
	}
}

// A load whose last caller left closes what it built. A GetSpace that
// comes meanwhile waits for it and loads the space, also when the load
// ignored its cancel.
func TestGetSpace_LoadsAgainAfterAnAbandonedLoad(t *testing.T) {
	for _, tc := range []struct {
		name string
		end  func(ctx context.Context) error
	}{
		{"cancelled", func(ctx context.Context) error { return ctx.Err() }},
		{"ignores the cancel", func(context.Context) error { return nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			a := newOfflineApp(t)
			sp := deriveTestSpace(t, a, "test.sections.abandoned", true)
			sp.store(t, a)
			started, inClose, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
			releaseClose := sync.OnceFunc(func() { close(release) })
			t.Cleanup(releaseClose)
			newTestHooks(a, firstAttachment(func(att *testAttachment) error {
				att.start = func(ctx, _ context.Context) error {
					close(started)
					<-ctx.Done()
					return tc.end(ctx)
				}
				att.onClose = func() {
					close(inClose)
					<-release
				}
				return nil
			}))

			leaving, leave := context.WithCancel(ctx)
			defer leave()
			left := goGet(leaving, a, sp.id)
			recv(t, started, "the load")
			leave()
			require.ErrorIs(t, recv(t, left, "the caller that left").err, context.Canceled)
			recv(t, inClose, "the load closing what it built")

			waiting := newJoinCtx(ctx)
			got := goGet(waiting, a, sp.id)
			select {
			case r := <-got:
				require.NoError(t, r.err, "GetSpace did not wait")
			case <-waiting.joined:
			}
			releaseClose()
			r := recv(t, got, "GetSpace")
			require.NoError(t, r.err)
			assert.Same(t, a.sync.runtime(sp.id), r.h)
		})
	}
}

// readStorage of a space whose runtime is closing waits for the close,
// then reads the file without loading the space.
func TestReadStorage_ClosingRuntimeWaitsForTheClose(t *testing.T) {
	ctx := context.Background()
	a := newOfflineApp(t)
	sp := deriveTestSpace(t, a, "test.sections.read.closing", true)
	inClose, release := make(chan struct{}), make(chan struct{})
	newTestHooks(a, firstAttachment(func(att *testAttachment) error {
		att.onClose = func() {
			close(inClose)
			<-release
		}
		return nil
	}))
	h, err := sp.load(ctx, a)
	require.NoError(t, err)

	evicted := goErr(func() error { return a.EvictSpace(ctx, sp.id) })
	recv(t, inClose, "the close")
	var (
		read    spacestorage.SpaceStorage
		stateId string
	)
	done := goErr(func() error {
		return a.readStorage(ctx, sp.id, func(st spacestorage.SpaceStorage) error {
			read = st
			state, err := st.StateStorage().GetState(ctx)
			stateId = state.SpaceId
			return err
		})
	})
	requireBlocked(t, done, "a read of a closing space")

	close(release)
	require.NoError(t, recv(t, evicted, "the evict"))
	require.NoError(t, recv(t, done, "the read"))
	assert.Equal(t, sp.id, stateId)
	assert.NotSame(t, h.Inner().Storage(), read, "the read goes through the closed runtime")
	requireGone(t, a, sp.id)
}

// A section whose fn succeeds returns no error when the close of the
// runtime it took fails; one whose fn fails returns fn's error only.
func TestSection_RuntimeCloseErrorIsNotReturned(t *testing.T) {
	ctx := context.Background()
	errFn := errors.New("test: fn failed")
	a := newOfflineApp(t)
	hooks := &testHooks{alive: map[string]int{}}
	a.SetSpaceHooks(closeErrHooks{hooks})
	sp := deriveTestSpace(t, a, "test.sections.close.error", true)
	load := func() {
		t.Helper()
		_, err := sp.load(ctx, a)
		require.NoError(t, err)
	}

	load()
	require.NoError(t, a.EvictSpace(ctx, sp.id))
	load()
	require.NoError(t, a.WithSpaceClosed(ctx, sp.id, func(context.Context) error { return nil }))
	load()
	err := a.WithSpaceClosed(ctx, sp.id, func(context.Context) error { return errFn })
	require.ErrorIs(t, err, errFn)
	assert.NotErrorIs(t, err, errTestClose)

	atts := hooks.attachments(sp.id)
	require.Len(t, atts, 3)
	for _, att := range atts {
		assert.Equal(t, 1, att.closeCount())
	}
}

// closeErrHooks is testHooks whose attachments fail their Close.
type closeErrHooks struct{ *testHooks }

func (h closeErrHooks) Attach(ctx context.Context, sp commonspace.Space) (SpaceAttachment, error) {
	att, err := h.testHooks.Attach(ctx, sp)
	if err != nil {
		return nil, err
	}
	return closeErrAttachment{att.(*testAttachment)}, nil
}

// closeErrAttachment closes its testAttachment and fails.
type closeErrAttachment struct{ *testAttachment }

func (a closeErrAttachment) Close(drained bool) error {
	_ = a.testAttachment.Close(drained)
	return errTestClose
}
