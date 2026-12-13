package techspace_test

import (
	"context"
	"testing"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/techspace"
)

// The row carries the account's use of the space under its settings
// from its create, and a later write replaces it: the handler pins
// nothing.
func TestSpaceIndexRecord_AnySpaceType(t *testing.T) {
	ctx := context.Background()
	arena := &anyenc.Arena{}
	with := techspace.SpaceIndexRecord{Id: "s1", Type: "any.space", AnySpaceType: "bao"}.EncodeCreate(arena)
	assert.Equal(t, "bao", with.GetString(techspace.FieldSettings, techspace.SettingsKeyAnySpaceType))
	without := techspace.SpaceIndexRecord{Id: "s2", Type: "any.space"}.EncodeCreate(arena)
	assert.Nil(t, without.Get(techspace.FieldSettings), "an empty value is omitted")

	ctrl := newSpaceIndexController(t)
	res, err := ctrl.ApplyChangeWithResult(ctx, makeChange("v1", "s1", true, crdt.Op{Type: crdt.OpSet, Payload: with}))
	require.NoError(t, err)
	assert.Empty(t, res.Rejections)
	rec := techspace.DecodeSpaceIndexRecord(ctrl.Get(ctx, techspace.SpaceIndexDataset, "s1"))
	assert.Equal(t, "bao", rec.AnySpaceType)
	assert.Nil(t, rec.Settings, "the key is not a client setting")

	res, err = ctrl.ApplyChangeWithResult(ctx, makeChange("v2", "s1", false, crdt.Op{
		Type:    crdt.OpSet,
		Path:    []string{techspace.FieldSettings, techspace.SettingsKeyAnySpaceType},
		Payload: arena.NewString("notes"),
	}))
	require.NoError(t, err)
	assert.Empty(t, res.Rejections)
	rec = techspace.DecodeSpaceIndexRecord(ctrl.Get(ctx, techspace.SpaceIndexDataset, "s1"))
	assert.Equal(t, "notes", rec.AnySpaceType)
}

// The account's use of the space and the client's settings share the
// settings object: a patch of a client key leaves the use in place, on
// a row created with it and on one that got it later.
func TestSpaceIndexRecord_AnySpaceTypeBesideClientSettings(t *testing.T) {
	ctx := context.Background()
	arena := &anyenc.Arena{}
	ctrl := newSpaceIndexController(t)
	create := techspace.SpaceIndexRecord{Id: "s1", Type: "any.space", AnySpaceType: "bao"}.EncodeCreate(arena)
	require.NoError(t, ctrl.ApplyChange(ctx, makeChange("v1", "s1", true, crdt.Op{Type: crdt.OpSet, Payload: create})))

	ops, err := techspace.SettingsOps(arena, map[string]any{"pinned": true}, nil)
	require.NoError(t, err)
	require.NoError(t, ctrl.ApplyChange(ctx, makeChange("v2", "s1", false, ops...)))
	rec := techspace.DecodeSpaceIndexRecord(ctrl.Get(ctx, techspace.SpaceIndexDataset, "s1"))
	assert.Equal(t, "bao", rec.AnySpaceType)
	assert.Equal(t, map[string]any{"pinned": true}, rec.Settings)

	ops, err = techspace.SettingsOps(arena, nil, []string{"pinned"})
	require.NoError(t, err)
	require.NoError(t, ctrl.ApplyChange(ctx, makeChange("v3", "s1", false, ops...)))
	rec = techspace.DecodeSpaceIndexRecord(ctrl.Get(ctx, techspace.SpaceIndexDataset, "s1"))
	assert.Equal(t, "bao", rec.AnySpaceType)
	assert.Nil(t, rec.Settings)

	plain := techspace.SpaceIndexRecord{Id: "s2", Type: "any.space"}.EncodeCreate(arena)
	require.NoError(t, ctrl.ApplyChange(ctx, makeChange("v4", "s2", true, crdt.Op{Type: crdt.OpSet, Payload: plain})))
	ops, err = techspace.SettingsOps(arena, map[string]any{"pinned": true}, nil)
	require.NoError(t, err)
	require.NoError(t, ctrl.ApplyChange(ctx, makeChange("v5", "s2", false, ops...)))
	require.NoError(t, ctrl.ApplyChange(ctx, makeChange("v6", "s2", false, crdt.Op{
		Type:    crdt.OpSet,
		Path:    []string{techspace.FieldSettings, techspace.SettingsKeyAnySpaceType},
		Payload: arena.NewString("notes"),
	})))
	rec = techspace.DecodeSpaceIndexRecord(ctrl.Get(ctx, techspace.SpaceIndexDataset, "s2"))
	assert.Equal(t, "notes", rec.AnySpaceType)
	assert.Equal(t, map[string]any{"pinned": true}, rec.Settings)

	ops, err = techspace.SettingsOps(arena, nil, []string{"pinned"})
	require.NoError(t, err)
	require.NoError(t, ctrl.ApplyChange(ctx, makeChange("v7", "s2", false, ops...)))
	rec = techspace.DecodeSpaceIndexRecord(ctrl.Get(ctx, techspace.SpaceIndexDataset, "s2"))
	assert.Equal(t, "notes", rec.AnySpaceType)
	assert.Nil(t, rec.Settings)
}

// A value under the key that is not a string reads as none, and is no
// client setting either.
func TestSpaceIndexRecord_AnySpaceTypeNotAString(t *testing.T) {
	ctx := context.Background()
	arena := &anyenc.Arena{}
	ctrl := newSpaceIndexController(t)
	create := techspace.SpaceIndexRecord{Id: "s1", Type: "any.space"}.EncodeCreate(arena)
	require.NoError(t, ctrl.ApplyChange(ctx, makeChange("v1", "s1", true, crdt.Op{Type: crdt.OpSet, Payload: create})))
	require.NoError(t, ctrl.ApplyChange(ctx, makeChange("v2", "s1", false, crdt.Op{
		Type:    crdt.OpSet,
		Path:    []string{techspace.FieldSettings, techspace.SettingsKeyAnySpaceType},
		Payload: arena.NewTrue(),
	})))
	rec := techspace.DecodeSpaceIndexRecord(ctrl.Get(ctx, techspace.SpaceIndexDataset, "s1"))
	assert.Empty(t, rec.AnySpaceType)
	assert.Nil(t, rec.Settings)
}
