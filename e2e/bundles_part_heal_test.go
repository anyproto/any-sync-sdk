package e2e

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	anysyncsdk "github.com/anyproto/any-sync-sdk"
	"github.com/anyproto/any-sync-sdk/config"
	"github.com/anyproto/any-sync-sdk/space"
)

func commentsPart() space.PartDraft {
	return space.PartDraft{
		Key: "comments", Name: "Comments",
		Datasets: []space.DatasetDraft{{
			Key: "comments", IdRule: space.IdUser,
			Fields: []space.DatasetFieldDraft{
				{Key: "text", Kind: space.PropertyKindString, Required: true},
				{Key: "rank", Kind: space.PropertyKindString, MutableBy: space.MutableByAnyone},
			},
			Indexes: []space.IndexDraft{{Key: "by_rank", Fields: []string{"rank"}}},
		}},
	}
}

func partByKey(ctx context.Context, t *testing.T, sp space.Space, root, key string) space.PartDef {
	t.Helper()
	parts, err := sp.Types().Parts(ctx, root)
	require.NoError(t, err)
	i := slices.IndexFunc(parts, func(p space.PartDef) bool { return p.Key == key })
	require.GreaterOrEqual(t, i, 0, "part %q", key)
	return parts[i]
}

// TestE2E_BundlesPartHeal: two devices of an account adopt an install
// and declare, at the same time, a part the request gained. Both end
// with one part under one id and one valid dataset, and a hide made on
// one device reaches the other.
func TestE2E_BundlesPartHeal(t *testing.T) {
	t.Parallel()
	yaml, confPath, err := loadAnySyncNetwork()
	if err != nil {
		t.Skipf("no any-sync network config available: %v", err)
	}
	t.Logf("using any-sync network config from %s", confPath)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	provider := newFixedSeedProvider(t)
	open := func() *anysyncsdk.SDK {
		sdk, err := anysyncsdk.Open(ctx, config.Config{
			Storage: config.Storage{DataDir: t.TempDir(), Topology: config.StorageShared},
			Network: config.Network{NodeConfYAML: yaml},
		}, provider)
		require.NoError(t, err)
		t.Cleanup(func() { _ = sdk.Close() })
		return sdk
	}
	sdk := open()
	sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "PartHeal"})
	if err != nil {
		if isNoNetworkErr(err) {
			t.Skipf("network unreachable on space create: %v", err)
		}
		require.NoError(t, err)
	}
	request := func(parts ...space.PartDraft) space.EnsureBundleRequest {
		return space.EnsureBundleRequest{Id: "notes/v1", Name: "Notes", XKey: "notes", Parts: parts}
	}
	inst, installed, err := sp.Bundles().Ensure(ctx, request(articlesPart()))
	require.NoError(t, err)
	require.True(t, installed)
	root := inst.RootId

	_ = sdk.Spaces().SyncSpaceList(ctx)
	_ = sp.SyncHeads(ctx)
	sdkB := open()
	waitCtx, waitCancel := context.WithTimeout(ctx, 90*time.Second)
	require.NoError(t, sdkB.Spaces().WaitListSynced(waitCtx))
	waitCancel()
	var spB space.Space
	require.True(t, waitFor(ctx, 30*time.Second, 250*time.Millisecond, func() bool {
		spB, err = sdkB.Spaces().Get(ctx, sp.Id())
		return err == nil
	}), "device B: Spaces().Get: %v", err)
	require.True(t, waitFor(ctx, 60*time.Second, 250*time.Millisecond, func() bool {
		if _, err := spB.Bundles().Get(ctx, "notes/v1"); err != nil {
			return false
		}
		parts, err := spB.Types().Parts(ctx, root)
		return err == nil && len(parts) == 1
	}), "device B never received the install")

	var wg sync.WaitGroup
	for _, s := range []space.Space{sp, spB} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, err := s.Bundles().Ensure(ctx, request(articlesPart(), commentsPart()))
			assert.NoError(t, err)
		}()
	}
	wg.Wait()
	idA := partByKey(ctx, t, sp, root, "comments").Id
	assert.Equal(t, idA, partByKey(ctx, t, spB, root, "comments").Id, "one part id on both devices")
	require.NoError(t, sp.Types().PatchPart(ctx, root, idA, space.DatasetDefPatch{Set: map[string]any{"hidden": true}}))

	// Both devices hold every definition change: the install, each
	// declaration that was written and the hide.
	changes := func(s space.Space) int {
		list, err := s.History().ListChanges(ctx, root, space.HistoryFilter{}, 0, "")
		require.NoError(t, err)
		return len(list.Changes)
	}
	require.True(t, waitFor(ctx, 60*time.Second, 250*time.Millisecond, func() bool {
		return changes(sp) == changes(spB) && partByKey(ctx, t, spB, root, "comments").Hidden
	}), "the devices never converged: %d and %d changes", changes(sp), changes(spB))

	for name, s := range map[string]space.Space{"A": sp, "B": spB} {
		assert.True(t, partByKey(ctx, t, s, root, "comments").Hidden, "device %s: the hide holds", name)
		parts, err := s.Types().Parts(ctx, root)
		require.NoError(t, err)
		require.Len(t, parts, 2, "device %s", name)
		part := partByKey(ctx, t, s, root, "comments")
		assert.Equal(t, idA, part.Id, "device %s", name)
		require.Len(t, part.Datasets, 1, "device %s", name)
		assert.False(t, part.Datasets[0].Invalid, "device %s", name)
		assert.Len(t, part.Datasets[0].Fields, 2, "device %s", name)
		for _, f := range part.Datasets[0].Fields {
			assert.False(t, f.Additive, "device %s: field %q is declared with the dataset", name, f.Key)
		}
		assert.Len(t, part.Datasets[0].Indexes, 1, "device %s", name)
	}
}
