package anysyncsdk

import (
	"bytes"
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/config"
	"github.com/anyproto/any-sync-sdk/internal/techspace"
	"github.com/anyproto/any-sync-sdk/space"
)

// offlineConfig is wmConfig with every node address moved to a closed
// port and no LAN peer to find.
func offlineConfig(t *testing.T, dataDir string) config.Config {
	t.Helper()
	cfg := wmConfig(t, dataDir)
	cfg.Network.NodeConfYAML = bytes.ReplaceAll(cfg.Network.NodeConfYAML, []byte("127.0.0.1:"), []byte("127.0.0.1:1"))
	p2pOff := false
	cfg.P2P.Enabled = &p2pOff
	return cfg
}

// The index of a space is on the device that created the space at
// once, and not on a device that holds only another device's row.
func TestSDK_IndexSeededOffline(t *testing.T) {
	dataDir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	sdk, err := Open(ctx, offlineConfig(t, dataDir), wmProvider(t, dataDir))
	require.NoError(t, err)
	defer func() { _ = sdk.Close() }()

	created, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "Created"})
	require.NoError(t, err)
	assert.True(t, created.IndexSeeded(ctx), "a created space has its index at once")

	tech, err := sdk.Spaces().Get(ctx, sdk.TechSpaceId())
	require.NoError(t, err)
	assert.True(t, tech.IndexSeeded(ctx))
	assert.NoError(t, tech.SeedIndex(ctx), "nothing to repair")

	// A derived space as another device of the account left it: a row,
	// and storage this device builds from the seed.
	req := space.DeriveRequest{Seed: []byte("test/space/derived/v1")}
	spaceId, err := sdk.Spaces().DeriveId(ctx, req)
	require.NoError(t, err)
	_, err = sdk.tsp.Add(ctx, techspace.SpaceIndexRecord{
		Id:           spaceId,
		Type:         space.SpaceTypeAny,
		SpaceType:    space.SpaceTypeAny,
		RemoteStatus: techspace.StatusActive,
		Derived:      true,
	})
	require.NoError(t, err)
	getCtx, cancelGet := context.WithTimeout(ctx, 10*time.Second)
	defer cancelGet()
	downloaded, err := sdk.Spaces().Get(getCtx, spaceId)
	require.NoError(t, err)
	assert.False(t, downloaded.IndexSeeded(ctx), "nothing of the space's index is here")
}

// indexHeads returns the heads of the space's index tree, nil when this
// device has no such tree.
func indexHeads(t *testing.T, ctx context.Context, sp space.Space) []string {
	t.Helper()
	all, err := sp.TreeHeads(ctx)
	require.NoError(t, err)
	indexId := sp.SpaceIndexObjectId()
	i := slices.IndexFunc(all, func(th space.TreeHeads) bool { return th.TreeId == indexId })
	if i < 0 {
		return nil
	}
	return all[i].Heads
}

// Derive with no row creates the space: with no node reachable its index
// is seeded, and a second Derive writes nothing.
func TestSDK_DeriveSeedsIndexOffline(t *testing.T) {
	dataDir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	sdk, err := Open(ctx, offlineConfig(t, dataDir), wmProvider(t, dataDir))
	require.NoError(t, err)
	defer func() { _ = sdk.Close() }()

	req := space.DeriveRequest{Seed: []byte("test/space/derived/v1"), Name: "Derived"}
	sp, err := sdk.Spaces().Derive(ctx, req)
	require.NoError(t, err)
	assert.True(t, sp.IndexSeeded(ctx))
	info := sp.Info()
	assert.Equal(t, "Derived", info.Name)
	assert.True(t, info.Derived)

	before := indexHeads(t, ctx, sp)
	require.NotEmpty(t, before)
	again, err := sdk.Spaces().Derive(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, sp.Id(), again.Id())
	assert.Equal(t, before, indexHeads(t, ctx, again))
}

// Derive on a row another device wrote seeds nothing, until SeedIndex
// repairs the space from that row, and from the header for a row without
// a type.
func TestSDK_DeriveOnExistingRowSeedsNothingOffline(t *testing.T) {
	dataDir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	sdk, err := Open(ctx, offlineConfig(t, dataDir), wmProvider(t, dataDir))
	require.NoError(t, err)
	defer func() { _ = sdk.Close() }()

	req := space.DeriveRequest{Seed: []byte("test/space/derived/v1"), SpaceType: "test.agent", Name: "Local name"}
	spaceId, err := sdk.Spaces().DeriveId(ctx, req)
	require.NoError(t, err)
	_, err = sdk.tsp.Add(ctx, techspace.SpaceIndexRecord{
		Id:           spaceId,
		Name:         "Their name",
		RemoteStatus: techspace.StatusActive,
		Derived:      true,
	})
	require.NoError(t, err)

	sp, err := sdk.Spaces().Derive(ctx, req)
	require.NoError(t, err)
	assert.False(t, sp.IndexSeeded(ctx))
	assert.Empty(t, indexHeads(t, ctx, sp))

	require.NoError(t, sp.SeedIndex(ctx))
	assert.True(t, sp.IndexSeeded(ctx))
	rec, err := sp.Properties().Get(ctx, sp.SpaceIndexObjectId())
	require.NoError(t, err)
	assert.Equal(t, "Their name", rec.GetString("spaceIndex", "name"))
	assert.Equal(t, "test.agent", rec.GetString("spaceIndex", "spaceType"))
}
