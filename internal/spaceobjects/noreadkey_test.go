package spaceobjects

import (
	"errors"
	"fmt"
	"testing"

	"github.com/anyproto/any-sync/commonspace/object/acl/list"
	"github.com/stretchr/testify/assert"

	"github.com/anyproto/any-sync-sdk/space"
)

func TestNoReadKey(t *testing.T) {
	assert.NoError(t, noReadKey(nil))

	other := errors.New("disk")
	assert.Same(t, other, noReadKey(other))

	err := noReadKey(fmt.Errorf("cold restore: %w", list.ErrNoReadKey))
	assert.ErrorIs(t, err, space.ErrNoReadKey)
	assert.ErrorIs(t, err, list.ErrNoReadKey)
	assert.Same(t, err, noReadKey(err), "a wrapped error is not wrapped again")
}
