package spaceimpl

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/techspace"
)

func TestSpaceIndexLookupErrorsPropagated(t *testing.T) {
	const validSpaceId = "bafyreia756bc7zleehqtrlusiluqayvwobzhj5qzvuy4gbfkfzbezm6wsy.1"
	// Unopened techspace.Service makes Lookup return "techspace: service not open",
	// whereas Get swallowed that error as !ok.
	s := &Service{tsp: techspace.New(nil, nil)}
	ctx := context.Background()

	t.Run("flipJoinActive_returns_lookup_error", func(t *testing.T) {
		err := s.flipJoinActive(ctx, validSpaceId)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "service not open")
	})

	t.Run("childTarget_returns_lookup_error", func(t *testing.T) {
		_, held, err := s.childTarget(ctx, "DeleteChild", validSpaceId)
		require.Error(t, err)
		assert.False(t, held)
		assert.Contains(t, err.Error(), "read row")
	})

	t.Run("loadAcceptedInvite_retries_until_ctx_cancelled", func(t *testing.T) {
		lctx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		s.joinWG.Add(1)
		go func() {
			s.loadAcceptedInvite(lctx, validSpaceId)
			close(done)
		}()
		select {
		case <-done:
			cancel()
			require.FailNow(t, "loadAcceptedInvite exited immediately instead of retrying on Lookup error")
		case <-time.After(30 * time.Millisecond):
		}
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			require.FailNow(t, "loadAcceptedInvite did not exit after context cancellation")
		}
	})
}
