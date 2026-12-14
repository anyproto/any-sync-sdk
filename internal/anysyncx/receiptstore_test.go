package anysyncx

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/anyproto/any-sync/auth/authclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReceiptStore_AtomicSaveLoadAndIsolation(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	st := newReceiptStore(filepath.Join(dataDir, receiptsDirName))

	assert.Equal(t, authclient.CNameStore, st.Name())
	require.NoError(t, st.Init(nil))

	got, err := st.LoadReceipt(ctx, "net-1", "acc-1")
	require.NoError(t, err)
	assert.Equal(t, authclient.Saved{}, got)

	s1 := authclient.Saved{Receipt: []byte("receipt-one"), Enforced: true}
	require.NoError(t, st.SaveReceipt(ctx, "net-1", "acc-1", s1))

	got, err = st.LoadReceipt(ctx, "net-1", "acc-1")
	require.NoError(t, err)
	assert.Equal(t, s1, got)

	// Isolation across (networkId, account) pairs, including boundary characters.
	s2 := authclient.Saved{Receipt: []byte("receipt-two"), Enforced: false}
	require.NoError(t, st.SaveReceipt(ctx, "net-1", "acc-2", s2))
	s3 := authclient.Saved{Receipt: []byte("receipt-three"), Enforced: true}
	require.NoError(t, st.SaveReceipt(ctx, "net-2", "acc-1", s3))

	got1, err := st.LoadReceipt(ctx, "net-1", "acc-1")
	require.NoError(t, err)
	assert.Equal(t, s1, got1)
	got2, err := st.LoadReceipt(ctx, "net-1", "acc-2")
	require.NoError(t, err)
	assert.Equal(t, s2, got2)
	got3, err := st.LoadReceipt(ctx, "net-2", "acc-1")
	require.NoError(t, err)
	assert.Equal(t, s3, got3)

	// Overwrite replaces atomically and leaves no temporary files behind.
	s1Updated := authclient.Saved{Receipt: []byte("receipt-updated"), Enforced: false}
	require.NoError(t, st.SaveReceipt(ctx, "net-1", "acc-1", s1Updated))
	got1, err = st.LoadReceipt(ctx, "net-1", "acc-1")
	require.NoError(t, err)
	assert.Equal(t, s1Updated, got1)

	entries, err := os.ReadDir(filepath.Join(dataDir, receiptsDirName))
	require.NoError(t, err)
	assert.Len(t, entries, 3)
	for _, e := range entries {
		assert.False(t, strings.HasSuffix(e.Name(), ".tmp"), "temp file leaked: %s", e.Name())
		assert.True(t, strings.HasSuffix(e.Name(), ".json"))
	}
}

func TestReceiptStore_CorruptFileAndSpaceStorageNonInterference(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	st := newReceiptStore(filepath.Join(dataDir, receiptsDirName))
	sp := newStorageProvider(dataDir)
	require.NoError(t, sp.Init(nil))

	require.NoError(t, st.SaveReceipt(ctx, "net-1", "acc-1", authclient.Saved{Receipt: []byte("ok"), Enforced: true}))
	assert.Empty(t, sp.AllSpaceIds(), "receipts subdir must never appear in AllSpaceIds")

	// Corrupt the saved JSON file and verify LoadReceipt degrades gracefully.
	require.NoError(t, os.WriteFile(st.path("net-1", "acc-1"), []byte("{not-json"), 0o600))
	got, err := st.LoadReceipt(ctx, "net-1", "acc-1")
	require.NoError(t, err)
	assert.Equal(t, authclient.Saved{}, got)
}
