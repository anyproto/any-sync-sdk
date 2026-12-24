package spaceimpl

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/payloads"
	"github.com/anyproto/any-sync-sdk/internal/spaceobjects"
	"github.com/anyproto/any-sync-sdk/internal/techspace"
)

// TestPayloadsDeriveOpts_SignedOwnerUnchanged pins the signed-owner
// derivation byte-for-byte to what it was before the derived-owner branch
// existed: ParentId=ownerId, seed=WellKnownDeriveSeed. This is the
// no-migration guarantee — existing signed-owner payloads objects keep
// their ids.
func TestPayloadsDeriveOpts_SignedOwnerUnchanged(t *testing.T) {
	const owner = "bafyownersigned"
	got := payloadsDeriveOpts(owner, false)
	assert.Equal(t, spaceobjects.DeriveOpts{
		ChangeType:    payloads.ChangeType,
		ChangePayload: []byte(payloads.WellKnownDeriveSeed),
		ParentId:      owner,
		Unencrypted:   true,
	}, got)
}

// TestPayloadsDeriveOpts_DerivedOwnerUnparented pins the derived-owner
// derivation: unparented (any-sync rejects a derived parent) with the
// ownerId folded into the seed. The ParentId-clear and seed-swap are
// coupled — both must be present together.
func TestPayloadsDeriveOpts_DerivedOwnerUnparented(t *testing.T) {
	const owner = "bafyownerderived"
	got := payloadsDeriveOpts(owner, true)
	assert.Equal(t, spaceobjects.DeriveOpts{
		ChangeType:    payloads.ChangeType,
		ChangePayload: []byte(payloads.DerivedOwnerSeed(owner)),
		ParentId:      "",
		Unencrypted:   true,
	}, got)
	// Coupling: the derived branch must clear ParentId AND change the seed.
	assert.Empty(t, got.ParentId, "derived-owner payloads must be unparented")
	assert.NotEqual(t, []byte(payloads.WellKnownDeriveSeed), got.ChangePayload,
		"derived-owner payloads must fold ownerId into the seed")
	// The plaintext class flag is identical on both branches — only
	// ParentId + seed change — so both remain node-readable payloads trees.
	assert.True(t, got.Unencrypted)
	assert.Equal(t, payloads.ChangeType, got.ChangeType)
}

// TestPayloadsDeriveOpts_PerOwnerDistinct verifies that distinct derived
// owners produce distinct opts (no collision) and that a derived owner's
// opts never match the signed shape of the SAME owner — the two classes
// resolve to different payloads objects.
func TestPayloadsDeriveOpts_PerOwnerDistinct(t *testing.T) {
	a := payloadsDeriveOpts("bafyownerA", true)
	b := payloadsDeriveOpts("bafyownerB", true)
	assert.NotEqual(t, a.ChangePayload, b.ChangePayload, "distinct derived owners must not collide")

	signed := payloadsDeriveOpts("bafyownerA", false)
	derived := payloadsDeriveOpts("bafyownerA", true)
	assert.NotEqual(t, signed.ParentId, derived.ParentId)
	assert.NotEqual(t, signed.ChangePayload, derived.ChangePayload)
}

// Reading the rows of a loaded payloads object with an unapplied change
// applies it and settles the space: the reader does not wait for the
// object to leave the cache.
func TestPayloadsListRows_ClosesTheApplyGapOfALoadedObject(t *testing.T) {
	e := newLifecycleEnv(t, "payloads-gap")
	sp, a := e.load(t, e.addSpace(t, techspace.SpaceIndexRecord{}))
	_, ownerId := seedObject(t, e.ctx, sp)
	api := &PayloadsAPI{s: sp, keys: &aclKeyProvider{s: sp}}
	register := func() (string, string, error) {
		return api.RegisterFile(e.ctx, ownerId, RegisterFileOpts{Size: 1, Enc: payloads.EncPayload{Inline: []byte("x")}})
	}
	first, objId, err := register()
	require.NoError(t, err)

	obj, err := a.store.Get(e.ctx, objId)
	require.NoError(t, err)
	failed := false
	obj.Controller().SetApplyHook(func(context.Context, *crdt.Change, []string, *crdt.ApplyResult) error {
		if !failed {
			failed = true
			return errors.New("disk")
		}
		return nil
	})
	_, _, err = register()
	require.ErrorContains(t, err, "disk")
	require.Equal(t, 1, sp.LocalSyncState().ApplyGaps)

	rows, err := sp.Payloads().ListRows(e.ctx, objId)
	require.NoError(t, err)
	require.Len(t, rows, 2, "the stored change is applied")
	assert.Contains(t, []string{rows[0].FileId, rows[1].FileId}, first)
	assert.Zero(t, sp.LocalSyncState().ApplyGaps)
	same, err := a.store.Get(e.ctx, objId)
	require.NoError(t, err)
	assert.Same(t, obj, same, "the object stayed loaded")
}
