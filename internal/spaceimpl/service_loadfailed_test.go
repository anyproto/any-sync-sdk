package spaceimpl

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/anyproto/any-sync-sdk/space"
)

func TestLoadFailed(t *testing.T) {
	cause := errors.New("storage broken")
	err := loadFailed(context.Background(), cause)
	assert.ErrorIs(t, err, space.ErrSpaceNotAvailable)
	assert.ErrorIs(t, err, cause)

	newer := &space.CRDTVersionNewerError{Stored: 4, Supported: 3}
	assert.NotErrorIs(t, loadFailed(context.Background(), newer), space.ErrSpaceNotAvailable)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err = loadFailed(ctx, context.Canceled)
	assert.NotErrorIs(t, err, space.ErrSpaceNotAvailable)
	assert.ErrorIs(t, err, context.Canceled)

	// A load the row refused keeps the row's sentinel.
	for _, refusal := range []error{space.ErrSpaceDeleted, space.ErrSpaceUnknown, space.ErrSpaceNotAccepted} {
		err := loadFailed(context.Background(), fmt.Errorf("spaceimpl: load space %q: %w", "s", refusal))
		assert.ErrorIs(t, err, refusal)
		assert.NotErrorIs(t, err, space.ErrSpaceNotAvailable, "%v", refusal)
	}
}
