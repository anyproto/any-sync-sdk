package e2e

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/anyproto/any-sync/commonfile/fileproto/fileprotov2"
	"github.com/anyproto/any-sync/commonfile/fileproto/fileprotov2/fileprotov2err"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	anysyncsdk "github.com/anyproto/any-sync-sdk"
	"github.com/anyproto/any-sync-sdk/config"
	"github.com/anyproto/any-sync-sdk/space"
)

// trySpaceInfoOne calls SpaceInfo for one space against the responsible
// fileV2 broker peer, returning errors instead of failing the test so
// waitFor loops tolerate transient dial/stream blips.
func trySpaceInfoOne(ctx context.Context, sdk *anysyncsdk.SDK, peers []string, spaceId string) (*fileprotov2.SpaceInfoResult, error) {
	var resp *fileprotov2.SpaceInfoResponse
	err := doFileV2(ctx, sdk, peers, func(cl fileprotov2.DRPCFileV2Client) error {
		var cErr error
		resp, cErr = cl.SpaceInfo(ctx, &fileprotov2.SpaceInfoRequest{SpaceIds: []string{spaceId}})
		if cErr == nil && len(resp.Results) == 1 && resp.Results[0].Code == fileprotov2.ErrCode_ErrNotResponsible {
			return fileprotov2err.ErrNotResponsible
		}
		return cErr
	})
	if err != nil {
		return nil, err
	}
	if len(resp.Results) != 1 {
		return nil, fmt.Errorf("unexpected results len %d", len(resp.Results))
	}
	return resp.Results[0], nil
}

// TestE2E_FilesV2_SharedSpaceOwnerAndOneToOneLimits verifies the files-v2
// charging and SpaceInfo privacy rules against a live local network:
//
//  1. Shared space: a participant attaches a durable file; the owner sees
//     limitBytes and accountLimitBytes on SpaceInfo, non-owner participants
//     see physical space usage with all owner limit/pool fields hidden (0),
//     and non-members receive ErrForbidden.
//  2. Ownership transfer: transferring ownership flips SpaceInfo limit/pool
//     visibility to the new owner and hides it from the former owner.
//  3. 1:1 space: attaching a durable file pushes the 1:1 ACL to consensus
//     (stranger receives ErrForbidden), while both members upload/query under
//     their own accountLimitBytes on SpaceInfo.
func TestE2E_FilesV2_SharedSpaceOwnerAndOneToOneLimits(t *testing.T) {
	t.Parallel()
	netYaml, fileV2Peers, _ := loadLocalFilesV2Network(t)
	if testing.Short() {
		t.Skip("files-v2 e2e is slow; rerun without -short")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()

	p2pOff := false
	openSDK := func(name string) *anysyncsdk.SDK {
		t.Helper()
		sdk, err := anysyncsdk.Open(ctx, config.Config{
			Storage: config.Storage{DataDir: t.TempDir(), Topology: config.StorageShared},
			Network: config.Network{NodeConfYAML: netYaml},
			P2P:     config.P2P{Enabled: &p2pOff},
		}, newFixedSeedProvider(t))
		require.NoError(t, err, "%s: Open", name)
		t.Cleanup(func() { _ = sdk.Close() })
		return sdk
	}

	alice := openSDK("alice")
	bob := openSDK("bob")
	stranger := openSDK("stranger")

	// 1. Alice creates a shared space and invites Bob as Writer.
	aliceSp, err := alice.Spaces().Create(ctx, space.CreateRequest{Name: "SharedLimits"})
	if err != nil {
		if isNoNetworkErr(err) {
			t.Skipf("network unreachable on space create: %v", err)
		}
		t.Fatalf("Create: %v", err)
	}
	typeId, _ := setupMovieType(t, ctx, aliceSp)
	ownerObjId, err := aliceSp.Objects().Create(ctx, space.CreateObjectOpts{Type: typeId})
	require.NoError(t, err)
	_ = alice.Spaces().SyncSpaceList(ctx)
	_ = aliceSp.SyncHeads(ctx)

	inv, err := aliceSp.ACL().CreateInvite(ctx)
	require.NoError(t, err)
	token, err := space.EncodeInvite(inv)
	require.NoError(t, err)

	joinErr := joinAnswer(ctx, bob, token)
	require.True(t, joinErr == nil || errors.Is(joinErr, space.ErrJoinPending), "bob join: %v", joinErr)

	var reqId string
	require.True(t, waitFor(ctx, 60*time.Second, 500*time.Millisecond, func() bool {
		reqs, err := aliceSp.Members().JoinRequests(ctx)
		if err != nil || len(reqs) == 0 {
			return false
		}
		reqId = reqs[0].RecordId
		return true
	}), "alice never observed bob's join request")
	require.NoError(t, aliceSp.ACL().AcceptRequest(ctx, reqId, space.PermissionWriter))

	var bobSp space.Space
	require.True(t, waitFor(ctx, 60*time.Second, 500*time.Millisecond, func() bool {
		var gErr error
		bobSp, gErr = bob.Spaces().Get(ctx, aliceSp.Id())
		return gErr == nil
	}), "bob never loaded joined space")

	require.True(t, waitFor(ctx, 60*time.Second, 500*time.Millisecond, func() bool {
		_, gErr := bobSp.Objects().Get(ctx, ownerObjId)
		return gErr == nil
	}), "bob never synced ownerObjId")

	payload := bytes.Repeat([]byte("participant-upload-charged-to-owner."), 512) // ~18 KiB (> inline threshold)
	fInfo, err := bobSp.Files().Attach(ctx, ownerObjId, bytes.NewReader(payload),
		space.AttachOpts{Name: "from-bob.bin", Mime: "application/octet-stream"})
	require.NoError(t, err)
	waitFileDurable(t, ctx, bobSp, fInfo.FileId)
	_ = bobSp.SyncHeads(ctx)

	// Wait for broker SpaceInfo to report durable bytes to owner Alice.
	var aliceQuota *fileprotov2.SpaceQuota
	require.True(t, waitFor(ctx, 90*time.Second, time.Second, func() bool {
		res, qErr := trySpaceInfoOne(ctx, alice, fileV2Peers, aliceSp.Id())
		if qErr != nil || res.Code != fileprotov2.ErrCode_Ok || res.Quota == nil {
			return false
		}
		aliceQuota = res.Quota
		return aliceQuota.DurableUsageBytes > 0 && aliceQuota.AccountLimitBytes > 0
	}), "owner SpaceInfo never reported durable usage + account pool")
	assert.Positive(t, aliceQuota.LimitBytes, "space owner sees limitBytes")
	assert.Positive(t, aliceQuota.AccountLimitBytes, "space owner sees accountLimitBytes")

	// Participant Bob sees physical space usage, with ALL owner limit/pool fields hidden (0).
	var bobQuota *fileprotov2.SpaceQuota
	require.True(t, waitFor(ctx, 30*time.Second, 500*time.Millisecond, func() bool {
		res, qErr := trySpaceInfoOne(ctx, bob, fileV2Peers, aliceSp.Id())
		if qErr != nil || res.Code != fileprotov2.ErrCode_Ok || res.Quota == nil {
			return false
		}
		bobQuota = res.Quota
		return bobQuota.DurableUsageBytes > 0
	}), "participant SpaceInfo never answered durable usage")
	assert.Zero(t, bobQuota.LimitBytes, "owner limitBytes hidden from participant")
	assert.Zero(t, bobQuota.AccountLimitBytes, "owner accountLimitBytes hidden from participant")
	assert.Zero(t, bobQuota.AccountUsageBytes, "owner accountUsageBytes hidden from participant")

	// Non-member receives ErrForbidden.
	require.True(t, waitFor(ctx, 30*time.Second, 500*time.Millisecond, func() bool {
		res, qErr := trySpaceInfoOne(ctx, stranger, fileV2Peers, aliceSp.Id())
		return qErr == nil && res.Code == fileprotov2.ErrCode_ErrForbidden && res.Quota == nil
	}), "stranger never received ErrForbidden on shared space")

	// 2. Ownership transfer: Alice transfers ownership to Bob; visibility flips.
	require.NoError(t, aliceSp.ACL().OwnershipChange(ctx, bob.Account().Id(), space.PermissionWriter))

	require.True(t, waitFor(ctx, 45*time.Second, 500*time.Millisecond, func() bool {
		res, qErr := trySpaceInfoOne(ctx, bob, fileV2Peers, aliceSp.Id())
		return qErr == nil && res.Code == fileprotov2.ErrCode_Ok && res.Quota != nil && res.Quota.AccountLimitBytes > 0 && res.Quota.LimitBytes > 0
	}), "new owner bob never observed account pool on SpaceInfo")

	require.True(t, waitFor(ctx, 45*time.Second, 500*time.Millisecond, func() bool {
		res, qErr := trySpaceInfoOne(ctx, alice, fileV2Peers, aliceSp.Id())
		return qErr == nil && res.Code == fileprotov2.ErrCode_Ok && res.Quota != nil && res.Quota.LimitBytes == 0 && res.Quota.AccountLimitBytes == 0
	}), "former owner alice still saw new owner's limit/pool fields")

	// 3. 1:1 space: attach a real durable file so the 1:1 ACL is pushed to
	// consensus (stranger gets ErrForbidden, ruling out ErrLogNotFound fallback)
	// and both members see their own accountLimitBytes on SpaceInfo.
	dmAlice, err := alice.Spaces().OneToOne(ctx, bob.Account().Id())
	require.NoError(t, err)
	dmBob, err := bob.Spaces().OneToOne(ctx, alice.Account().Id())
	require.NoError(t, err)
	require.Equal(t, dmAlice.Id(), dmBob.Id())

	dmTypeId, _ := setupMovieType(t, ctx, dmAlice)
	dmObjId, err := dmAlice.Objects().Create(ctx, space.CreateObjectOpts{Type: dmTypeId})
	require.NoError(t, err)
	_ = dmAlice.SyncHeads(ctx)
	_ = dmBob.SyncHeads(ctx)

	dmPayload := bytes.Repeat([]byte("onetoone-member-own-pool-upload."), 512) // ~16 KiB
	dmFile, err := dmAlice.Files().Attach(ctx, dmObjId, bytes.NewReader(dmPayload),
		space.AttachOpts{Name: "dm.bin", Mime: "application/octet-stream"})
	require.NoError(t, err)
	waitFileDurable(t, ctx, dmAlice, dmFile.FileId)
	_ = dmAlice.SyncHeads(ctx)

	require.True(t, waitFor(ctx, 45*time.Second, 500*time.Millisecond, func() bool {
		res, qErr := trySpaceInfoOne(ctx, stranger, fileV2Peers, dmAlice.Id())
		return qErr == nil && res.Code == fileprotov2.ErrCode_ErrForbidden && res.Quota == nil
	}), "stranger must get ErrForbidden on consensus-pushed 1:1 space")

	for _, member := range []*anysyncsdk.SDK{alice, bob} {
		require.True(t, waitFor(ctx, 60*time.Second, 500*time.Millisecond, func() bool {
			res, qErr := trySpaceInfoOne(ctx, member, fileV2Peers, dmAlice.Id())
			return qErr == nil && res.Code == fileprotov2.ErrCode_Ok && res.Quota != nil &&
				res.Quota.DurableUsageBytes > 0 && res.Quota.AccountLimitBytes > 0 && res.Quota.LimitBytes > 0
		}), "1:1 member %s never saw durable usage + own accountLimitBytes", member.Account().Id())
	}
}
