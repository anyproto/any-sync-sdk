package e2e

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	anysyncsdk "github.com/anyproto/any-sync-sdk"
	"github.com/anyproto/any-sync-sdk/config"
	"github.com/anyproto/any-sync-sdk/space"
)

// TestE2E_DeriveCreatesHereDownloadsThere: the device that derives a
// space first seeds its index at once. A second device of the account
// has the row from its space list, so its Derive writes no index and
// gets the creator's by sync.
func TestE2E_DeriveCreatesHereDownloadsThere(t *testing.T) {
	t.Parallel()
	yaml, confPath, err := loadAnySyncNetwork()
	if err != nil {
		t.Skipf("no any-sync network config available: %v", err)
	}
	t.Logf("using any-sync network config from %s", confPath)
	if testing.Short() {
		t.Skip("derive seed e2e is slow; rerun without -short")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	// One account, a device key each: two live SDKs on one device key
	// are one peer to the nodes.
	_, accountKey, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	newDevice := func(label string) *anysyncsdk.SDK {
		_, deviceKey, err := ed25519.GenerateKey(rand.Reader)
		require.NoError(t, err)
		cfg := config.Config{
			Storage: config.Storage{DataDir: t.TempDir(), Topology: config.StorageShared},
			Network: config.Network{NodeConfYAML: yaml},
		}
		sdk, err := anysyncsdk.Open(ctx, cfg, &fixedSeedProvider{account: accountKey, device: deviceKey})
		require.NoError(t, err, "%s: Open", label)
		t.Cleanup(func() { _ = sdk.Close() })
		return sdk
	}

	seed := []byte("e2e/derive-seed/v1")

	// --- Device A creates. ---
	sdkA := newDevice("device A")
	spA, err := sdkA.Spaces().Derive(ctx, space.DeriveRequest{Seed: seed, Name: "From A"})
	if err != nil {
		if isNoNetworkErr(err) {
			t.Skipf("network unreachable on derive: %v", err)
		}
		t.Fatalf("device A: Derive: %v", err)
	}
	require.True(t, spA.IndexSeeded(ctx), "device A: the creating device has the index at once")
	indexId := spA.SpaceIndexObjectId()
	seededLen := treeLen(t, ctx, spA, indexId)

	// A's row and space reach a node before B logs in.
	require.True(t, waitFor(ctx, 90*time.Second, 500*time.Millisecond, func() bool {
		_ = sdkA.Spaces().SyncSpaceList(ctx)
		_ = spA.SyncHeads(ctx)
		return sdkA.Spaces().Status(sdkA.TechSpaceId()).State == space.SyncStateSynced &&
			sdkA.Spaces().Status(spA.Id()).State == space.SyncStateSynced
	}), "device A: the tech space and the derived space never reached synced")

	// --- Device B downloads. ---
	sdkB := newDevice("device B")
	require.Equal(t, sdkA.Account().Id(), sdkB.Account().Id())

	waitCtx, waitCancel := context.WithTimeout(ctx, 90*time.Second)
	require.NoError(t, sdkB.Spaces().WaitListSynced(waitCtx), "device B: WaitListSynced")
	waitCancel()
	require.True(t, waitFor(ctx, 30*time.Second, 250*time.Millisecond, func() bool {
		list, lerr := sdkB.Spaces().List(ctx)
		return lerr == nil && findSpace(list, spA.Id()) != nil
	}), "device B: the derived row never arrived")

	spB, err := sdkB.Spaces().Derive(ctx, space.DeriveRequest{Seed: seed, Name: "From B"})
	require.NoError(t, err, "device B: Derive")
	require.Equal(t, spA.Id(), spB.Id())

	waitCtx, waitCancel = context.WithTimeout(ctx, 90*time.Second)
	require.NoError(t, spB.WaitIndexSynced(waitCtx), "device B: WaitIndexSynced")
	waitCancel()
	require.True(t, waitFor(ctx, 60*time.Second, 500*time.Millisecond, func() bool {
		_ = spB.SyncHeads(ctx)
		return spB.IndexSeeded(ctx)
	}), "device B: the index never arrived")

	assert.Equal(t, "From A", spB.Info().Name, "device B keeps the creator's name")
	assert.Equal(t, seededLen, treeLen(t, ctx, spB, indexId), "device B writes no seed of its own")

	// B's request name never reaches A.
	_ = spA.SyncHeads(ctx)
	assert.Equal(t, "From A", spA.Info().Name)
	assert.Equal(t, seededLen, treeLen(t, ctx, spA, indexId))
}
