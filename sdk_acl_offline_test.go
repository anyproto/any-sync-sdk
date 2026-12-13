package anysyncsdk

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/space"
)

// Accepting or declining a join request this device's ACL does not hold
// answers ErrAclRecordNotFound, before any node is asked.
func TestSDK_AclRequestNotFoundOffline(t *testing.T) {
	dataDir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cfg := wmConfig(t, dataDir)
	// Node addresses moved to closed ports, so every dial is refused,
	// and no LAN peer to find.
	cfg.Network.NodeConfYAML = bytes.ReplaceAll(cfg.Network.NodeConfYAML, []byte("127.0.0.1:"), []byte("127.0.0.1:1"))
	p2pOff := false
	cfg.P2P.Enabled = &p2pOff

	sdk, err := Open(ctx, cfg, wmProvider(t, dataDir))
	require.NoError(t, err)
	defer func() { _ = sdk.Close() }()
	sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "Offline"})
	require.NoError(t, err)

	err = sp.ACL().AcceptRequest(ctx, "no-such-request", space.PermissionReader)
	require.ErrorIs(t, err, space.ErrAclRecordNotFound)

	// any-sync reads an identity with no request as ErrNoSuchRecord, the
	// same sentinel; this pins the contract, not the mapping.
	_, stranger, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	err = sp.ACL().DeclineRequest(ctx, stranger.Account())
	require.ErrorIs(t, err, space.ErrAclRecordNotFound)
}
