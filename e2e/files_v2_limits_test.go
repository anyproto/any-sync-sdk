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

// waitAccountStorageUsage polls Account().Limits until Storage is reported and
// matches wantUsage (with LimitBytes > 0), accounting for both the broker's
// usagereport/limits-cache schedule and the SDK's 10s limitsFresh window.
func waitAccountStorageUsage(t *testing.T, ctx context.Context, sdk *anysyncsdk.SDK, wantUsage uint64, label string) {
	t.Helper()
	var last space.AccountLimits
	require.True(t, waitFor(ctx, 90*time.Second, time.Second, func() bool {
		lim, err := sdk.Account().Limits(ctx)
		if err != nil {
			return false
		}
		last = lim
		return lim.Storage != nil && lim.Storage.LimitBytes > 0 && lim.Storage.UsageBytes == wantUsage
	}), "%s: Account().Limits().Storage.UsageBytes never reached %d (last=%+v)", label, wantUsage, last.Storage)
}

// TestE2E_FilesV2_SharedSpaceOwnerAndOneToOneLimits verifies the files-v2
// charging and SpaceInfo privacy rules against a live local network:
//
//  1. Shared space: participant Bob attaches a durable file into Alice's
//     shared space; Alice's AccountUsageBytes and Account().Limits() equal
//     the space's DurableUsageBytes, Bob's Account().Limits() stays 0, Bob's
//     SpaceInfo hides all owner limit/pool fields (0), and stranger gets
//     ErrForbidden.
//  2. Ownership transfer: transferring ownership from Alice to Bob moves the
//     counted usage to Bob (SpaceInfo.AccountUsageBytes & Account().Limits()),
//     drops Alice's Account().Limits() back to 0, and flips SpaceInfo pool
//     visibility so Alice sees 0 for all owner fields.
//  3. 1:1 space: fresh members dmAlice and dmBob both upload distinct durable
//     files; stranger receives ErrForbidden, space-wide DurableUsageBytes
//     equals the sum of both uploads, and each member's SpaceInfo
//     AccountUsageBytes and Account().Limits() reflect only their own upload.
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

	// Wait for broker usagereport -> coordinator -> SpaceInfo to charge owner Alice.
	var aliceQuota *fileprotov2.SpaceQuota
	require.True(t, waitFor(ctx, 90*time.Second, time.Second, func() bool {
		res, qErr := trySpaceInfoOne(ctx, alice, fileV2Peers, aliceSp.Id())
		if qErr != nil || res.Code != fileprotov2.ErrCode_Ok || res.Quota == nil {
			return false
		}
		aliceQuota = res.Quota
		return aliceQuota.DurableUsageBytes > 0 &&
			aliceQuota.AccountLimitBytes > 0 &&
			aliceQuota.AccountUsageBytes == aliceQuota.DurableUsageBytes
	}), "owner SpaceInfo never reported AccountUsageBytes == DurableUsageBytes")
	sharedBytes := aliceQuota.DurableUsageBytes
	assert.Positive(t, aliceQuota.LimitBytes, "space owner sees limitBytes")
	assert.Positive(t, aliceQuota.AccountLimitBytes, "space owner sees accountLimitBytes")
	assert.Equal(t, sharedBytes, aliceQuota.AccountUsageBytes, "owner pool charged for participant upload")

	// Verify via SDK Account().Limits(): Alice is charged sharedBytes; Bob stays at 0.
	waitAccountStorageUsage(t, ctx, alice, sharedBytes, "alice before transfer")
	waitAccountStorageUsage(t, ctx, bob, 0, "bob before transfer (participant not charged)")

	// Participant Bob sees physical space usage, with ALL owner limit/pool fields hidden (0).
	var bobQuota *fileprotov2.SpaceQuota
	require.True(t, waitFor(ctx, 30*time.Second, 500*time.Millisecond, func() bool {
		res, qErr := trySpaceInfoOne(ctx, bob, fileV2Peers, aliceSp.Id())
		if qErr != nil || res.Code != fileprotov2.ErrCode_Ok || res.Quota == nil {
			return false
		}
		bobQuota = res.Quota
		return bobQuota.DurableUsageBytes == sharedBytes
	}), "participant SpaceInfo never answered durable usage")
	assert.Zero(t, bobQuota.LimitBytes, "owner limitBytes hidden from participant")
	assert.Zero(t, bobQuota.AccountLimitBytes, "owner accountLimitBytes hidden from participant")
	assert.Zero(t, bobQuota.AccountUsageBytes, "owner accountUsageBytes hidden from participant")

	// Non-member receives ErrForbidden.
	require.True(t, waitFor(ctx, 30*time.Second, 500*time.Millisecond, func() bool {
		res, qErr := trySpaceInfoOne(ctx, stranger, fileV2Peers, aliceSp.Id())
		return qErr == nil && res.Code == fileprotov2.ErrCode_ErrForbidden && res.Quota == nil
	}), "stranger never received ErrForbidden on shared space")

	// 2. Ownership transfer: Alice transfers ownership to Bob; both charging and visibility flip.
	require.NoError(t, aliceSp.ACL().OwnershipChange(ctx, bob.Account().Id(), space.PermissionWriter))

	require.True(t, waitFor(ctx, 90*time.Second, time.Second, func() bool {
		res, qErr := trySpaceInfoOne(ctx, bob, fileV2Peers, aliceSp.Id())
		return qErr == nil && res.Code == fileprotov2.ErrCode_Ok && res.Quota != nil &&
			res.Quota.AccountLimitBytes > 0 && res.Quota.LimitBytes > 0 &&
			res.Quota.AccountUsageBytes == sharedBytes
	}), "new owner bob never observed AccountUsageBytes == %d on SpaceInfo", sharedBytes)

	require.True(t, waitFor(ctx, 45*time.Second, 500*time.Millisecond, func() bool {
		res, qErr := trySpaceInfoOne(ctx, alice, fileV2Peers, aliceSp.Id())
		return qErr == nil && res.Code == fileprotov2.ErrCode_Ok && res.Quota != nil &&
			res.Quota.DurableUsageBytes == sharedBytes &&
			res.Quota.LimitBytes == 0 && res.Quota.AccountLimitBytes == 0 && res.Quota.AccountUsageBytes == 0
	}), "former owner alice still saw new owner's limit/pool fields")

	waitAccountStorageUsage(t, ctx, bob, sharedBytes, "bob after transfer")
	waitAccountStorageUsage(t, ctx, alice, 0, "alice after transfer (freed)")

	// 3. 1:1 space: use two fresh accounts so each member starts at 0 and
	// uploads a distinct file size; assert per-member charging and isolation.
	dmAliceSDK := openSDK("dm-alice")
	dmBobSDK := openSDK("dm-bob")

	dmAlice, err := dmAliceSDK.Spaces().OneToOne(ctx, dmBobSDK.Account().Id())
	require.NoError(t, err)
	dmBob, err := dmBobSDK.Spaces().OneToOne(ctx, dmAliceSDK.Account().Id())
	require.NoError(t, err)
	require.Equal(t, dmAlice.Id(), dmBob.Id())

	dmTypeId, _ := setupMovieType(t, ctx, dmAlice)
	dmObjId, err := dmAlice.Objects().Create(ctx, space.CreateObjectOpts{Type: dmTypeId})
	require.NoError(t, err)
	_ = dmAlice.SyncHeads(ctx)
	require.True(t, waitFor(ctx, 60*time.Second, 500*time.Millisecond, func() bool {
		_ = dmBob.SyncHeads(ctx)
		_, gErr := dmBob.Objects().Get(ctx, dmObjId)
		return gErr == nil
	}), "dmBob never synced dmObjId")

	dmAlicePayload := bytes.Repeat([]byte("onetoone-alice-own-pool-upload!!"), 512) // ~16 KiB
	dmAliceFile, err := dmAlice.Files().Attach(ctx, dmObjId, bytes.NewReader(dmAlicePayload),
		space.AttachOpts{Name: "dm-alice.bin", Mime: "application/octet-stream"})
	require.NoError(t, err)
	waitFileDurable(t, ctx, dmAlice, dmAliceFile.FileId)
	_ = dmAlice.SyncHeads(ctx)

	var dmAliceBytes uint64
	require.True(t, waitFor(ctx, 60*time.Second, 500*time.Millisecond, func() bool {
		res, qErr := trySpaceInfoOne(ctx, dmAliceSDK, fileV2Peers, dmAlice.Id())
		if qErr != nil || res.Code != fileprotov2.ErrCode_Ok || res.Quota == nil || res.Quota.DurableUsageBytes == 0 {
			return false
		}
		dmAliceBytes = res.Quota.DurableUsageBytes
		return true
	}), "1:1 SpaceInfo never reported dmAlice durable bytes")

	// dmBob uploads a distinct, larger file into the same 1:1 space.
	dmBobPayload := bytes.Repeat([]byte("onetoone-bob-separate-pool-data!"), 896) // ~28 KiB
	dmBobFile, err := dmBob.Files().Attach(ctx, dmObjId, bytes.NewReader(dmBobPayload),
		space.AttachOpts{Name: "dm-bob.bin", Mime: "application/octet-stream"})
	require.NoError(t, err)
	waitFileDurable(t, ctx, dmBob, dmBobFile.FileId)
	_ = dmBob.SyncHeads(ctx)

	var dmTotalBytes uint64
	require.True(t, waitFor(ctx, 60*time.Second, 500*time.Millisecond, func() bool {
		res, qErr := trySpaceInfoOne(ctx, dmBobSDK, fileV2Peers, dmAlice.Id())
		if qErr != nil || res.Code != fileprotov2.ErrCode_Ok || res.Quota == nil || res.Quota.DurableUsageBytes <= dmAliceBytes {
			return false
		}
		dmTotalBytes = res.Quota.DurableUsageBytes
		return true
	}), "1:1 SpaceInfo never reported dmBob durable bytes on top of dmAlice")
	dmBobBytes := dmTotalBytes - dmAliceBytes
	require.NotEqual(t, dmAliceBytes, dmBobBytes, "distinct sizes prove each member is charged their own slice")

	// Stranger receives ErrForbidden on the consensus-pushed 1:1 space.
	require.True(t, waitFor(ctx, 45*time.Second, 500*time.Millisecond, func() bool {
		res, qErr := trySpaceInfoOne(ctx, stranger, fileV2Peers, dmAlice.Id())
		return qErr == nil && res.Code == fileprotov2.ErrCode_ErrForbidden && res.Quota == nil
	}), "stranger must get ErrForbidden on consensus-pushed 1:1 space")

	// Each 1:1 member sees only their own upload charged on both SpaceInfo and Account().Limits().
	require.True(t, waitFor(ctx, 90*time.Second, time.Second, func() bool {
		res, qErr := trySpaceInfoOne(ctx, dmAliceSDK, fileV2Peers, dmAlice.Id())
		return qErr == nil && res.Code == fileprotov2.ErrCode_Ok && res.Quota != nil &&
			res.Quota.DurableUsageBytes == dmTotalBytes &&
			res.Quota.AccountLimitBytes > 0 && res.Quota.LimitBytes > 0 &&
			res.Quota.AccountUsageBytes == dmAliceBytes
	}), "dmAlice SpaceInfo never showed AccountUsageBytes == %d (space total %d)", dmAliceBytes, dmTotalBytes)

	require.True(t, waitFor(ctx, 90*time.Second, time.Second, func() bool {
		res, qErr := trySpaceInfoOne(ctx, dmBobSDK, fileV2Peers, dmAlice.Id())
		return qErr == nil && res.Code == fileprotov2.ErrCode_Ok && res.Quota != nil &&
			res.Quota.DurableUsageBytes == dmTotalBytes &&
			res.Quota.AccountLimitBytes > 0 && res.Quota.LimitBytes > 0 &&
			res.Quota.AccountUsageBytes == dmBobBytes
	}), "dmBob SpaceInfo never showed AccountUsageBytes == %d (space total %d)", dmBobBytes, dmTotalBytes)

	waitAccountStorageUsage(t, ctx, dmAliceSDK, dmAliceBytes, "dmAlice 1:1 own pool")
	waitAccountStorageUsage(t, ctx, dmBobSDK, dmBobBytes, "dmBob 1:1 own pool")
}
