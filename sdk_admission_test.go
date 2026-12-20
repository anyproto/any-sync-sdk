package anysyncsdk

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	anystorev1 "github.com/anyproto/any-store"
	"github.com/anyproto/any-sync/commonspace/object/accountdata"
	"github.com/anyproto/any-sync/commonspace/object/acl/list"
	"github.com/anyproto/any-sync/commonspace/spacepayloads"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/anysyncx"
	"github.com/anyproto/any-sync-sdk/internal/files/status"
	"github.com/anyproto/any-sync-sdk/internal/spaceimpl"
	"github.com/anyproto/any-sync-sdk/internal/techspace"
	"github.com/anyproto/any-sync-sdk/space"
)

// admissionCallTimeout bounds a call that must answer from local state:
// a refused load that pulled instead would run into it.
const admissionCallTimeout = 10 * time.Second

// admissionSDK opens an offline SDK on dir once its boot pass is over.
// The test's cleanup closes it.
func admissionSDK(t *testing.T, dir string) (*SDK, context.Context) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	sdk := openOffline(t, ctx, dir)
	t.Cleanup(func() { _ = sdk.Close() })
	waitBoot(t, ctx, sdk)
	return sdk, ctx
}

// openOffline opens an offline SDK on dir and fails the test when Open
// does not return in time.
func openOffline(t *testing.T, ctx context.Context, dir string) *SDK {
	t.Helper()
	type opened struct {
		sdk *SDK
		err error
	}
	done := make(chan opened, 1)
	cfg, provider := offlineConfig(t, dir), wmProvider(t, dir)
	go func() {
		sdk, err := Open(ctx, cfg, provider)
		done <- opened{sdk, err}
	}()
	select {
	case o := <-done:
		require.NoError(t, o.err)
		return o.sdk
	case <-time.After(time.Minute):
		t.Fatal("Open does not return")
		return nil
	}
}

func waitBoot(t *testing.T, ctx context.Context, sdk *SDK) {
	t.Helper()
	select {
	case <-sdk.BootstrapDone():
	case <-ctx.Done():
		t.Fatal("boot pass did not finish")
	}
}

// storedSpace builds the storage of a new space the account owns, as a
// pull leaves it: on disk, not loaded, no row.
func storedSpace(t *testing.T, ctx context.Context, sdk *SDK) string {
	t.Helper()
	keys := sdk.app.AccountKeys()
	readKey, err := crypto.NewRandomAES()
	require.NoError(t, err)
	metadataKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	id, err := sdk.app.SpaceService().CreateSpace(ctx, spacepayloads.SpaceCreatePayload{
		SigningKey:       keys.SignKey,
		MasterKey:        keys.SignKey,
		ReadKey:          readKey,
		MetadataKey:      metadataKey,
		SpaceType:        space.SpaceTypeAny,
		FileProtoVersion: spacesyncproto.SpaceFileProtoVersion_SpaceFileProtoVersionV2,
	})
	require.NoError(t, err)
	return id
}

// addRow writes rec, then its device-local status, which a synced
// create cannot carry.
func addRow(t *testing.T, ctx context.Context, sdk *SDK, rec techspace.SpaceIndexRecord) {
	t.Helper()
	_, err := sdk.tsp.Add(ctx, rec)
	require.NoError(t, err)
	if rec.LocalStatus != "" {
		_, err = sdk.tsp.SetLocalStatus(ctx, rec.Id, rec.LocalStatus)
		require.NoError(t, err)
	}
}

// oneToOneId is the id of the 1-1 space of the account with peer.
func oneToOneId(t *testing.T, sdk *SDK, peer *accountdata.AccountKeys) string {
	t.Helper()
	p, err := spacepayloads.StoragePayloadForOneToOneSpaceWithType(sdk.app.AccountKeys().SignKey, peer.SignKey.GetPublic(), space.SpaceTypeOneToOne)
	require.NoError(t, err)
	return p.SpaceHeaderWithId.Id
}

// spaceDBPath is where the storage of spaceId lives under an SDK data dir.
func spaceDBPath(dataDir, spaceId string) string {
	return filepath.Join(dataDir, "anysync", spaceId+".db")
}

// writeHusk replaces path with what a create killed before its commit
// leaves: an any-store file with content and no collection.
func writeHusk(t *testing.T, ctx context.Context, path string) {
	t.Helper()
	for _, suffix := range []string{"", "-wal", "-shm", ".lock"} {
		_ = os.Remove(path + suffix)
	}
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
	db, err := anystorev1.Open(ctx, path, nil)
	require.NoError(t, err)
	names, err := db.GetCollectionNames(ctx)
	require.NoError(t, err)
	require.Empty(t, names)
	require.NoError(t, db.Close())
	for _, suffix := range []string{"-wal", "-shm"} {
		_ = os.Remove(path + suffix)
	}
	fi, err := os.Stat(path)
	require.NoError(t, err)
	require.NotZero(t, fi.Size(), "a husk has content")
}

func encodedGuestKey(t *testing.T) string {
	t.Helper()
	key, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	encoded, err := crypto.EncodeKeyToString(key)
	require.NoError(t, err)
	return encoded
}

// resident reports a loaded space.
func resident(sdk *SDK, spaceId string) bool {
	_, ok := sdk.app.PeekSpace(spaceId)
	return ok
}

// Each row state against every loader of a stored, unloaded space: the
// refusal carries the row's sentinel, never ErrSpaceNotAvailable, and
// leaves the space unloaded.
func TestSDK_Admission_RowStates(t *testing.T) {
	sdk, ctx := admissionSDK(t, t.TempDir())
	guestKey := encodedGuestKey(t)

	active := storedSpace(t, ctx, sdk)
	addRow(t, ctx, sdk, techspace.SpaceIndexRecord{Id: active, RemoteStatus: techspace.StatusActive, LocalStatus: techspace.StatusActive})
	_, err := sdk.app.GetSpace(ctx, active)
	require.NoError(t, err, "an active row loads")
	require.True(t, resident(sdk, active), "an active row loads")

	for _, tc := range []struct {
		name   string
		absent bool
		rec    techspace.SpaceIndexRecord
		want   error
		// deleted rows are offloaded by the deletion reconciler meanwhile
		deleted bool
	}{
		{name: "absent", absent: true, want: space.ErrSpaceUnknown},
		{name: "deleted", rec: techspace.SpaceIndexRecord{RemoteStatus: techspace.StatusDeleted},
			want: space.ErrSpaceDeleted, deleted: true},
		{name: "1-1 deleted", rec: techspace.SpaceIndexRecord{Type: space.SpaceTypeOneToOne, RemoteStatus: techspace.OneToOneDeletedStatus},
			want: space.ErrSpaceDeleted, deleted: true},
		{name: "guest deleted", rec: techspace.SpaceIndexRecord{GuestKey: guestKey, RemoteStatus: techspace.GuestDeletedRemoteStatus},
			want: space.ErrSpaceDeleted, deleted: true},
		{name: "join ended", rec: techspace.SpaceIndexRecord{RemoteStatus: techspace.JoinEndedRemoteStatus},
			want: space.ErrSpaceDeleted, deleted: true},
		{name: "joining", rec: techspace.SpaceIndexRecord{RemoteStatus: techspace.JoiningRemoteStatus},
			want: space.ErrSpaceNotAccepted},
		{name: "invite pending", rec: techspace.SpaceIndexRecord{RemoteStatus: techspace.InvitePendingRemoteStatus},
			want: space.ErrSpaceNotAccepted},
		{name: "invite declined", rec: techspace.SpaceIndexRecord{RemoteStatus: techspace.InviteDeclinedRemoteStatus},
			want: space.ErrSpaceNotAccepted},
		{name: "1-1 pending", rec: techspace.SpaceIndexRecord{Type: space.SpaceTypeOneToOne, LocalStatus: "oneToOnePending"},
			want: space.ErrSpaceNotAccepted},
		{name: "1-1 declined", rec: techspace.SpaceIndexRecord{Type: space.SpaceTypeOneToOne, RemoteStatus: "oneToOneDeclined"},
			want: space.ErrSpaceNotAccepted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := storedSpace(t, ctx, sdk)
			if !tc.absent {
				rec := tc.rec
				rec.Id = id
				addRow(t, ctx, sdk, rec)
			}
			handle := sdk.spaces.HandleForTest(id)
			for _, call := range []struct {
				name string
				fn   func(ctx context.Context) error
			}{
				{"cache load", func(ctx context.Context) error { _, err := sdk.app.GetSpace(ctx, id); return err }},
				{"Spaces().Get", func(ctx context.Context) error { _, err := sdk.Spaces().Get(ctx, id); return err }},
				{"PushKeys", func(ctx context.Context) error { _, _, err := sdk.spaces.PushKeys(ctx, id); return err }},
				{"SyncHeads", handle.SyncHeads},
				{"Members().List", func(ctx context.Context) error { _, err := handle.Members().List(ctx); return err }},
			} {
				callCtx, cancel := context.WithTimeout(ctx, admissionCallTimeout)
				err := call.fn(callCtx)
				cancel()
				require.ErrorIs(t, err, tc.want, call.name)
				assert.NotErrorIs(t, err, space.ErrSpaceNotAvailable, call.name)
				require.False(t, resident(sdk, id), call.name)
			}
			if !tc.deleted {
				assert.True(t, sdk.app.SpaceExists(id), "a refused load keeps the storage")
			}
		})
	}
}

// After a delete and for an unknown id, every loader refuses: nothing
// loads and no storage is created. The handle was minted before the
// delete; the space was evicted first.
func TestSDK_Admission_EntryPointsRefuseDeletedAndUnknown(t *testing.T) {
	sdk, ctx := admissionSDK(t, t.TempDir())
	sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "Deleted"})
	require.NoError(t, err)
	wmWrite(t, ctx, sp, 1)
	deleted := sp.Id()
	require.NoError(t, sdk.Spaces().Evict(ctx, deleted))
	require.NoError(t, sdk.Spaces().Delete(ctx, deleted))
	require.Eventually(t, func() bool { return !sdk.app.SpaceExists(deleted) }, 20*time.Second, 50*time.Millisecond,
		"the delete offloads the storage")

	const unknown = "bafybeigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi.2a5s8kx60jkm"
	for _, tc := range []struct {
		name, id string
		handle   space.Space
		want     error
	}{
		{"deleted", deleted, sp, space.ErrSpaceDeleted},
		{"unknown", unknown, sdk.spaces.HandleForTest(unknown), space.ErrSpaceUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id, handle := tc.id, tc.handle
			for _, call := range []struct {
				name string
				fn   func(ctx context.Context) error
			}{
				{"Spaces().Get", func(ctx context.Context) error { _, err := sdk.Spaces().Get(ctx, id); return err }},
				{"cache load", func(ctx context.Context) error { _, err := sdk.app.GetSpace(ctx, id); return err }},
				{"PushKeys", func(ctx context.Context) error { _, _, err := sdk.spaces.PushKeys(ctx, id); return err }},
				{"SyncHeads", handle.SyncHeads},
				{"TreeHeads", func(ctx context.Context) error { _, err := handle.TreeHeads(ctx); return err }},
				{"Members().Me", func(ctx context.Context) error { _, err := handle.Members().Me(ctx); return err }},
			} {
				callCtx, cancel := context.WithTimeout(ctx, admissionCallTimeout)
				err := call.fn(callCtx)
				cancel()
				require.ErrorIs(t, err, tc.want, call.name)
				require.False(t, resident(sdk, id), call.name)
				require.False(t, sdk.app.SpaceExists(id), "%s creates no storage", call.name)
			}

			writeCtx, cancel := context.WithTimeout(ctx, admissionCallTimeout)
			defer cancel()
			_, err := handle.Objects().Create(writeCtx, space.CreateObjectOpts{Type: "wm-blocks-type"})
			require.ErrorIs(t, err, tc.want, "object write")
			require.False(t, resident(sdk, id), "object write")
			require.False(t, sdk.app.SpaceExists(id), "the object write creates no storage")
		})
	}
}

// Admission gates loads, not cache hits: a resident space keeps serving
// after its row turns pending, and refuses to load again once evicted.
func TestSDK_Admission_ResidentSpaceServesUntilEvicted(t *testing.T) {
	sdk, ctx := admissionSDK(t, t.TempDir())
	sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "Resident"})
	require.NoError(t, err)
	id := sp.Id()
	_, err = sdk.tsp.SetRemoteStatus(ctx, id, techspace.InvitePendingRemoteStatus)
	require.NoError(t, err)

	_, err = sdk.app.GetSpace(ctx, id)
	require.NoError(t, err, "a cache hit passes no admission")
	_, err = sp.Members().List(ctx)
	require.NoError(t, err)
	wmWrite(t, ctx, sp, 1)
	_, err = sdk.Spaces().Get(ctx, id)
	require.ErrorIs(t, err, space.ErrSpaceNotAccepted, "Get reads the row")

	require.NoError(t, sdk.Spaces().Evict(ctx, id))
	_, err = sdk.app.GetSpace(ctx, id)
	require.ErrorIs(t, err, space.ErrSpaceNotAccepted)
	require.False(t, resident(sdk, id), "refused after the evict")
	assert.True(t, sdk.app.SpaceExists(id))
}

// Derive and 1-1 vouch for the space they create offline before its
// row says so: a new seed, a reload after evict, a 1-1 with no row, a
// re-add over a 1-1 delete and the accept of an incoming 1-1.
func TestSDK_Admission_VouchedCreatesOffline(t *testing.T) {
	sdk, ctx := admissionSDK(t, t.TempDir())
	rowOf := func(id string) techspace.SpaceIndexRecord {
		t.Helper()
		rec, ok, err := sdk.tsp.Lookup(ctx, id)
		require.NoError(t, err)
		require.True(t, ok, "row of %s", id)
		return rec
	}
	quick := func() context.Context {
		c, cancel := context.WithTimeout(ctx, admissionCallTimeout)
		t.Cleanup(cancel)
		return c
	}

	req := space.DeriveRequest{Seed: []byte("test/admission/derived")}
	derived, err := sdk.Spaces().Derive(quick(), req)
	require.NoError(t, err)
	wmWrite(t, ctx, derived, 1)
	rec := rowOf(derived.Id())
	assert.True(t, rec.Derived)
	assert.Equal(t, techspace.StatusActive, rec.RemoteStatus)
	require.NoError(t, sdk.Spaces().Evict(ctx, derived.Id()))
	again, err := sdk.Spaces().Derive(quick(), req)
	require.NoError(t, err)
	assert.Equal(t, derived.Id(), again.Id())
	wmWrite(t, ctx, again, 1)

	peer, err := accountdata.NewRandom()
	require.NoError(t, err)
	peerId := peer.SignKey.GetPublic().Account()
	one, err := sdk.Spaces().OneToOne(quick(), peerId)
	require.NoError(t, err)
	assert.Equal(t, oneToOneId(t, sdk, peer), one.Id())
	assert.Equal(t, techspace.StatusActive, rowOf(one.Id()).RemoteStatus)
	wmWrite(t, ctx, one, 1)

	require.NoError(t, sdk.Spaces().Delete(ctx, one.Id()))
	assert.Equal(t, techspace.OneToOneDeletedStatus, rowOf(one.Id()).RemoteStatus)
	readded, err := sdk.Spaces().OneToOne(quick(), peerId)
	require.NoError(t, err, "a 1-1 is added again over its delete")
	assert.Equal(t, techspace.StatusActive, rowOf(readded.Id()).RemoteStatus)
	require.True(t, resident(sdk, readded.Id()), "the re-added 1-1 is loaded")
	wmWrite(t, ctx, readded, 1)

	incoming, err := accountdata.NewRandom()
	require.NoError(t, err)
	require.NoError(t, sdk.Spaces().RegisterIncoming(ctx, incoming.SignKey.GetPublic().Account(), space.AccountMetadata{}))
	pending := oneToOneId(t, sdk, incoming)
	_, err = sdk.app.GetSpace(quick(), pending)
	require.ErrorIs(t, err, space.ErrSpaceNotAccepted, "nobody vouches for a pending 1-1")
	require.False(t, sdk.app.SpaceExists(pending))
	accepted, err := sdk.Spaces().AcceptOneToOne(quick(), pending)
	require.NoError(t, err)
	rec = rowOf(pending)
	assert.Equal(t, techspace.StatusActive, rec.RemoteStatus)
	assert.Equal(t, techspace.StatusActive, rec.LocalStatus)
	wmWrite(t, ctx, accepted, 1)
}

// A vouch does not lift the account-wide tombstone: Derive over a
// tracked derived id deleted on the account, and OneToOne over a 1-1 row
// holding the tombstone, refuse and create no storage.
func TestSDK_Admission_VouchedCreateRefusesTombstone(t *testing.T) {
	sdk, ctx := admissionSDK(t, t.TempDir())
	quick := func() context.Context {
		c, cancel := context.WithTimeout(ctx, admissionCallTimeout)
		t.Cleanup(cancel)
		return c
	}

	req := space.DeriveRequest{Seed: []byte("test/admission/tombstoned")}
	derivedId, err := sdk.Spaces().DeriveId(ctx, req)
	require.NoError(t, err)
	require.NoError(t, sdk.Spaces().Track(ctx, derivedId))
	_, err = sdk.tsp.SetRemoteStatus(ctx, derivedId, techspace.StatusDeleted)
	require.NoError(t, err)
	_, err = sdk.Spaces().Derive(quick(), req)
	require.ErrorIs(t, err, space.ErrSpaceDeleted)
	require.False(t, resident(sdk, derivedId), "derive over a tombstone")
	assert.False(t, sdk.app.SpaceExists(derivedId))

	peer, err := accountdata.NewRandom()
	require.NoError(t, err)
	peerId := peer.SignKey.GetPublic().Account()
	oneId := oneToOneId(t, sdk, peer)
	addRow(t, ctx, sdk, techspace.SpaceIndexRecord{
		Id: oneId, Type: space.SpaceTypeOneToOne, RemoteStatus: techspace.StatusDeleted, OneToOnePeer: peerId,
	})
	_, err = sdk.Spaces().OneToOne(quick(), peerId)
	require.ErrorIs(t, err, space.ErrSpaceDeleted)
	require.False(t, resident(sdk, oneId), "1-1 over a tombstone")
	assert.False(t, sdk.app.SpaceExists(oneId))
	rec, ok := sdk.tsp.Get(ctx, oneId)
	require.True(t, ok)
	assert.Equal(t, techspace.StatusDeleted, rec.RemoteStatus)
}

// The join loaders vouch for their load: a joining row and an ended
// join the ACL grants load and turn active, while a plain load of the
// same rows is refused as long as no loader runs.
func TestSDK_Admission_JoinLoadersVouch(t *testing.T) {
	defer spaceimpl.SetJoinReconcileIntervalForTest(100 * time.Millisecond)()
	joiner := installFakeJoiner(t)
	joiner.failReads(errors.New("no node reachable"))
	sdk, ctx := admissionSDK(t, t.TempDir())
	own, err := list.NewInMemoryDerivedAcl("granted", sdk.app.AccountKeys())
	require.NoError(t, err)

	joining := storedSpace(t, ctx, sdk)
	addRow(t, ctx, sdk, techspace.SpaceIndexRecord{Id: joining, RemoteStatus: techspace.JoiningRemoteStatus})
	ended := storedSpace(t, ctx, sdk)
	addRow(t, ctx, sdk, techspace.SpaceIndexRecord{Id: ended, RemoteStatus: techspace.JoinEndedRemoteStatus})

	quick, cancel := context.WithTimeout(ctx, admissionCallTimeout)
	defer cancel()
	_, err = sdk.app.GetSpace(quick, joining)
	require.ErrorIs(t, err, space.ErrSpaceNotAccepted)
	_, err = sdk.app.GetSpace(quick, ended)
	require.ErrorIs(t, err, space.ErrSpaceDeleted)
	require.Never(t, func() bool { return resident(sdk, joining) || resident(sdk, ended) },
		time.Second, 50*time.Millisecond, "nothing loads while the ACL cannot be read")

	joiner.set(nil, own)
	joiner.failReads(nil)
	for _, id := range []string{joining, ended} {
		require.Eventually(t, func() bool {
			rec, ok := sdk.tsp.Get(ctx, id)
			return ok && resident(sdk, id) && rec.RemoteStatus == techspace.StatusActive && rec.LocalStatus == techspace.StatusActive
		}, 30*time.Second, 50*time.Millisecond, "the loader loads %s and turns it active", id)
	}
}

// From the moment Close begins, a load is refused as closing, and Close
// ends within its bound.
func TestSDK_Admission_CloseRefusesLoads(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	sdk := openOffline(t, ctx, dir)
	waitBoot(t, ctx, sdk)
	held := storedSpace(t, ctx, sdk)
	addRow(t, ctx, sdk, techspace.SpaceIndexRecord{Id: held, RemoteStatus: techspace.StatusActive, LocalStatus: techspace.StatusActive})
	loaded, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "Loaded"})
	require.NoError(t, err)
	wmWrite(t, ctx, loaded, 1)
	require.NoError(t, sdk.spaces.Admit(ctx, held))

	refused := make(chan error, 1)
	go func() {
		for {
			if err := sdk.spaces.Admit(ctx, held); err != nil {
				refused <- err
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()
	start := time.Now()
	require.NoError(t, sdk.Close())
	elapsed := time.Since(start)
	t.Logf("Close took %v", elapsed)
	assert.Less(t, elapsed, 30*time.Second)

	select {
	case err := <-refused:
		require.ErrorIs(t, err, anysyncx.ErrSpaceClosing, "the first refusal is the closing one")
	case <-time.After(5 * time.Second):
		t.Fatal("Admit never refused")
	}
	_, err = sdk.app.GetSpace(ctx, held)
	require.Error(t, err)
	require.False(t, resident(sdk, held), "nothing loads after Close")
}

// A row read that fails is the error of every lifecycle call, never an
// unknown space, and nothing is written.
func TestSDK_Admission_CancelledRowRead(t *testing.T) {
	sdk, ctx := admissionSDK(t, t.TempDir())
	sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "Existing"})
	require.NoError(t, err)
	existing := sp.Id()

	cid, _, _ := strings.Cut(sdk.tsp.SpaceId(), ".")
	unknown, joinId, guestId := cid+".11", cid+".12", cid+".13"
	req := space.DeriveRequest{Seed: []byte("test/admission/cancelled")}
	derivedId, err := sdk.Spaces().DeriveId(ctx, req)
	require.NoError(t, err)
	peer, err := accountdata.NewRandom()
	require.NoError(t, err)
	peerId := peer.SignKey.GetPublic().Account()
	incoming, err := accountdata.NewRandom()
	require.NoError(t, err)
	inviteKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	joinToken, err := space.EncodeInvite(space.Invite{SpaceId: joinId, InviteKey: inviteKey})
	require.NoError(t, err)
	guestToken, err := space.EncodeInvite(space.Invite{SpaceId: guestId, InviteKey: inviteKey, Kind: space.InviteKindGuest})
	require.NoError(t, err)

	ended, cancel := context.WithCancel(ctx)
	cancel()
	spaces := sdk.Spaces()
	for _, call := range []struct {
		name string
		fn   func() error
	}{
		{"Get", func() error { _, err := spaces.Get(ended, existing); return err }},
		{"Get unknown", func() error { _, err := spaces.Get(ended, unknown); return err }},
		{"Delete", func() error { return spaces.Delete(ended, existing) }},
		{"Track", func() error { return spaces.Track(ended, unknown) }},
		{"Derive", func() error { _, err := spaces.Derive(ended, req); return err }},
		{"OneToOne", func() error { _, err := spaces.OneToOne(ended, peerId); return err }},
		{"AcceptOneToOne", func() error { _, err := spaces.AcceptOneToOne(ended, unknown); return err }},
		{"DeclineOneToOne", func() error { return spaces.DeclineOneToOne(ended, unknown) }},
		{"RegisterIncoming", func() error {
			return spaces.RegisterIncoming(ended, incoming.SignKey.GetPublic().Account(), space.AccountMetadata{})
		}},
		{"Join", func() error { _, err := spaces.Join(ended, space.JoinRequest{Invite: joinToken}); return err }},
		{"CancelJoin", func() error { return spaces.CancelJoin(ended, unknown) }},
		{"JoinGuest", func() error { _, err := spaces.JoinGuest(ended, guestToken); return err }},
		{"AcceptInvite", func() error { _, err := spaces.AcceptInvite(ended, unknown); return err }},
		{"DeclineInvite", func() error { return spaces.DeclineInvite(ended, unknown) }},
		{"SetSettings", func() error { return spaces.SetSettings(ended, unknown, map[string]any{"k": "v"}, nil) }},
		{"SetAnySpaceType", func() error { return spaces.SetAnySpaceType(ended, unknown, "test.kind") }},
		{"RunFileJob", func() error {
			return sdk.spaces.RunFileJob(ended, status.Job{Kind: status.KindDurable, SpaceId: existing, FileId: "file"})
		}},
	} {
		err := call.fn()
		require.ErrorIs(t, err, context.Canceled, call.name)
		assert.NotErrorIs(t, err, space.ErrSpaceUnknown, call.name)
	}

	rec, ok := sdk.tsp.Get(ctx, existing)
	require.True(t, ok)
	assert.Equal(t, techspace.StatusActive, rec.RemoteStatus, "Delete wrote nothing")
	for _, id := range []string{unknown, joinId, guestId, derivedId, oneToOneId(t, sdk, peer), oneToOneId(t, sdk, incoming)} {
		_, ok := sdk.tsp.Get(ctx, id)
		assert.False(t, ok, "no row for %s", id)
	}
	for _, id := range []string{derivedId, oneToOneId(t, sdk, peer)} {
		assert.False(t, sdk.app.SpaceExists(id), "no storage for %s", id)
		require.False(t, resident(sdk, id), "nothing loaded")
	}
}

// Info of a joining or ended row whose space is not loaded reads the row
// only: it neither loads nor pulls the space.
func TestSDK_Admission_InfoLoadsNothing(t *testing.T) {
	sdk, ctx := admissionSDK(t, t.TempDir())
	cid, _, _ := strings.Cut(sdk.tsp.SpaceId(), ".")
	for _, tc := range []struct {
		name, id, remote string
		want             space.Status
	}{
		{"joining", cid + ".21", techspace.JoiningRemoteStatus, space.StatusJoining},
		{"join ended", cid + ".22", techspace.JoinEndedRemoteStatus, space.StatusDeleted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addRow(t, ctx, sdk, techspace.SpaceIndexRecord{Id: tc.id, RemoteStatus: tc.remote})
			infos := make(chan space.SpaceInfo, 1)
			go func() { infos <- sdk.spaces.HandleForTest(tc.id).Info() }()
			select {
			case info := <-infos:
				assert.Equal(t, tc.want, info.Status)
			case <-time.After(admissionCallTimeout):
				t.Fatal("Info waits on a load")
			}
			require.False(t, resident(sdk, tc.id), "Info loads nothing")
			assert.False(t, sdk.app.SpaceExists(tc.id), "Info pulls nothing")
		})
	}
}

// A tech-space storage file left without content by a killed first boot
// is built again locally: after a session, and before the very first one.
func TestSDK_Admission_TechSpaceHusk(t *testing.T) {
	t.Run("after a session", func(t *testing.T) {
		dir := t.TempDir()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		sdk := openOffline(t, ctx, dir)
		_, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "Before"})
		require.NoError(t, err)
		techId := sdk.TechSpaceId()
		require.NoError(t, sdk.Close())
		require.FileExists(t, spaceDBPath(dir, techId))
		writeHusk(t, ctx, spaceDBPath(dir, techId))

		sdk, ctx = admissionSDK(t, dir)
		require.Equal(t, techId, sdk.TechSpaceId())
		after, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "After"})
		require.NoError(t, err)
		wmWrite(t, ctx, after, 1)
		_, err = sdk.Spaces().Get(ctx, after.Id())
		require.NoError(t, err)
	})

	t.Run("before the first session", func(t *testing.T) {
		minted := t.TempDir()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		sdk := openOffline(t, ctx, minted)
		techId := sdk.TechSpaceId()
		require.NoError(t, sdk.Close())

		dir := t.TempDir()
		wallet, err := os.ReadFile(filepath.Join(minted, "wallet.key"))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, "wallet.key"), wallet, 0o600))
		writeHusk(t, ctx, spaceDBPath(dir, techId))

		sdk, ctx = admissionSDK(t, dir)
		require.Equal(t, techId, sdk.TechSpaceId())
		sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "First"})
		require.NoError(t, err)
		wmWrite(t, ctx, sp, 1)
	})
}

// A storage file left without content by a killed create: Derive and
// OneToOne build over it offline; a plain load of a space with an active
// row removes it at once, without a pull.
func TestSDK_Admission_SpaceHusk(t *testing.T) {
	dir := t.TempDir()
	sdk, ctx := admissionSDK(t, dir)
	quick := func() context.Context {
		c, cancel := context.WithTimeout(ctx, admissionCallTimeout)
		t.Cleanup(cancel)
		return c
	}

	t.Run("derived", func(t *testing.T) {
		req := space.DeriveRequest{Seed: []byte("test/admission/husk")}
		id, err := sdk.Spaces().DeriveId(ctx, req)
		require.NoError(t, err)
		writeHusk(t, ctx, spaceDBPath(dir, id))
		require.True(t, sdk.app.SpaceExists(id))
		sp, err := sdk.Spaces().Derive(quick(), req)
		require.NoError(t, err)
		wmWrite(t, ctx, sp, 1)
		rec, ok := sdk.tsp.Get(ctx, id)
		require.True(t, ok)
		assert.True(t, rec.Derived)
	})

	t.Run("1-1", func(t *testing.T) {
		peer, err := accountdata.NewRandom()
		require.NoError(t, err)
		id := oneToOneId(t, sdk, peer)
		writeHusk(t, ctx, spaceDBPath(dir, id))
		sp, err := sdk.Spaces().OneToOne(quick(), peer.SignKey.GetPublic().Account())
		require.NoError(t, err)
		assert.Equal(t, id, sp.Id())
		wmWrite(t, ctx, sp, 1)
	})

	for _, tc := range []struct {
		name string
		load func(ctx context.Context, id string) error
	}{
		{"cache load", func(ctx context.Context, id string) error { _, err := sdk.app.GetSpace(ctx, id); return err }},
		{"Spaces().Get", func(ctx context.Context, id string) error { _, err := sdk.Spaces().Get(ctx, id); return err }},
	} {
		t.Run("active row, "+tc.name, func(t *testing.T) {
			sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "Husk"})
			require.NoError(t, err)
			id := sp.Id()
			require.NoError(t, sdk.Spaces().Evict(ctx, id))
			writeHusk(t, ctx, spaceDBPath(dir, id))

			err = tc.load(quick(), id)
			require.Error(t, err)
			assert.NotErrorIs(t, err, context.DeadlineExceeded, "no pull")
			assert.Contains(t, err.Error(), "unfinished space storage removed")
			assert.False(t, sdk.app.SpaceExists(id), "the husk is removed")
			require.False(t, resident(sdk, id), "nothing loads")
		})
	}
}

// A boot that finds a husk under an active row ends its pass, and the
// other spaces load.
func TestSDK_Admission_BootOverHusk(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	sdk := openOffline(t, ctx, dir)
	husk, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "Husk"})
	require.NoError(t, err)
	other, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "Other"})
	require.NoError(t, err)
	wmWrite(t, ctx, other, 1)
	huskId, otherId := husk.Id(), other.Id()
	require.NoError(t, sdk.Close())
	writeHusk(t, ctx, spaceDBPath(dir, huskId))

	bootCtx, cancelBoot := context.WithTimeout(ctx, 30*time.Second)
	defer cancelBoot()
	sdk, _ = admissionSDK(t, dir)
	waitBoot(t, bootCtx, sdk)
	require.True(t, resident(sdk, otherId), "the boot pass loads the other space")
	assert.False(t, sdk.app.SpaceExists(huskId), "the boot pass removes the husk")
	reopened, err := sdk.Spaces().Get(ctx, otherId)
	require.NoError(t, err)
	wmWrite(t, ctx, reopened, 1)
}
