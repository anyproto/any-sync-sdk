package spaceimpl

import (
	"context"
	"errors"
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
}
