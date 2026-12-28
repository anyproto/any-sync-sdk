package spaceimpl

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/anyproto/any-sync/commonspace/object/acl/list"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/stretchr/testify/assert"

	"github.com/anyproto/any-sync-sdk/space"
)

// versionTree is the tree of "object" loaded from root, with one change in
// memory, "loaded".
type versionTree struct {
	objecttree.ObjectTree
	root   string
	stored versionStorage
}

func (t versionTree) Lock()                         {}
func (t versionTree) Unlock()                       {}
func (t versionTree) Id() string                    { return "object" }
func (t versionTree) Root() *objecttree.Change      { return &objecttree.Change{Id: t.root, OrderId: "b1"} }
func (t versionTree) HasChanges(ids ...string) bool { return ids[0] == "loaded" }
func (t versionTree) Storage() objecttree.Storage   { return t.stored }

// versionStorage maps the stored changes to their order ids.
type versionStorage struct {
	objecttree.Storage
	orders map[string]string
	err    error // fails the read of a change
}

func (s versionStorage) Has(_ context.Context, id string) (bool, error) {
	_, ok := s.orders[id]
	return ok, nil
}

func (s versionStorage) Get(_ context.Context, id string) (objecttree.StorageChange, error) {
	return objecttree.StorageChange{Id: id, OrderId: s.orders[id]}, s.err
}

func TestRequireVersion(t *testing.T) {
	ctx := context.Background()
	stored := versionStorage{orders: map[string]string{"old": "a1", "unattached": "", "unattached later": "c1"}}
	fromSnapshot := versionTree{root: "snapshot", stored: stored}
	assert.NoError(t, requireVersion(ctx, fromSnapshot, "loaded"))
	assert.NoError(t, requireVersion(ctx, fromSnapshot, "old"))
	assert.ErrorIs(t, requireVersion(ctx, fromSnapshot, "unattached"), space.ErrVersionNotFound)
	assert.ErrorIs(t, requireVersion(ctx, fromSnapshot, "unattached later"), space.ErrVersionNotFound)
	assert.ErrorIs(t, requireVersion(ctx, fromSnapshot, "absent"), space.ErrVersionNotFound)
	assert.ErrorIs(t, requireVersion(ctx, versionTree{root: "object", stored: stored}, "unattached"), space.ErrVersionNotFound)

	failed := errors.New("read failed")
	fromSnapshot.stored.err = failed
	err := requireVersion(ctx, fromSnapshot, "old")
	assert.ErrorIs(t, err, failed)
	assert.NotErrorIs(t, err, space.ErrVersionNotFound)
}

func TestMapHistoryErr_ChangeOutsideTheTree(t *testing.T) {
	err := mapHistoryErr(fmt.Errorf("build: %w", objecttree.ErrNoChangeInTree))
	assert.ErrorIs(t, err, space.ErrVersionNotFound)
}

func TestMapHistoryErr_NoReadKey(t *testing.T) {
	err := mapHistoryErr(fmt.Errorf("build: %w", list.ErrNoReadKey))
	assert.ErrorIs(t, err, space.ErrNoReadKey)
	assert.ErrorIs(t, err, list.ErrNoReadKey)
}
