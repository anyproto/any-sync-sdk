package spaceimpl

import (
	"context"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-sync/commonspace/spacepayloads"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/config"
	"github.com/anyproto/any-sync-sdk/internal/anysyncx"
	"github.com/anyproto/any-sync-sdk/internal/inbox"
	"github.com/anyproto/any-sync-sdk/internal/techspace"
	"github.com/anyproto/any-sync-sdk/space"
)

// admissionEnv is a Service over a real tech space, offline. No
// deletion reconciler or inbox runs.
type admissionEnv struct {
	ctx context.Context
	s   *Service
	tsp *techspace.Service
	// closeService closes the Service once; the test's cleanup closes
	// it, then the rest of the stack.
	closeService func() error
}

// newAdmissionEnv builds the stack with the tech space not open yet.
func newAdmissionEnv(t *testing.T, label string) admissionEnv {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	dir := t.TempDir()
	off := false
	app, err := anysyncx.New(ctx, config.Config{
		Storage: config.Storage{DataDir: filepath.Join(dir, "anysync"), Topology: config.StorageShared},
		Network: config.Network{NodeConfYAML: []byte(wtOfflineNodeConf)},
		P2P:     config.P2P{Enabled: &off, LocalDiscovery: &off},
	}, wtKeys{account: wtKey(label + "/account"), device: wtKey(label + "/device")})
	require.NoError(t, err)
	db, err := anystore.Open(ctx, filepath.Join(dir, "sdk.db"), nil)
	require.NoError(t, err)
	tsp := techspace.New(app, db)
	s := New(app, tsp, tsp, db, nil, nil, nil)
	closeService := sync.OnceValue(func() error { return s.Close(context.Background()) })
	t.Cleanup(func() {
		bg := context.Background()
		_ = closeService()
		_ = tsp.Close(bg)
		_ = app.Close(bg)
		_ = db.Close()
	})
	return admissionEnv{ctx: ctx, s: s, tsp: tsp, closeService: closeService}
}

// newAdmissionService builds the stack and opens the tech space.
func newAdmissionService(t *testing.T, label string) (s *Service, ctx context.Context, closeService func() error) {
	t.Helper()
	env := newAdmissionEnv(t, label)
	require.NoError(t, env.tsp.Open(env.ctx))
	return env.s, env.ctx, env.closeService
}

// storedSpace builds the storage of a new space the account owns, as a
// pull leaves it: on disk, not loaded, no row.
func storedSpace(t *testing.T, ctx context.Context, app *anysyncx.App) string {
	t.Helper()
	keys := app.AccountKeys()
	readKey, err := crypto.NewRandomAES()
	require.NoError(t, err)
	metadataKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	id, err := app.SpaceService().CreateSpace(ctx, spacepayloads.SpaceCreatePayload{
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

// requireRefusal checks err against want: nil means admitted.
func requireRefusal(t *testing.T, want, err error, msg string) {
	t.Helper()
	if want == nil {
		require.NoError(t, err, msg)
		return
	}
	require.ErrorIs(t, err, want, msg)
}

// Every row state through Admit and through a real cache load, without
// and with a vouch: the tombstone is refused either way; absent, pending
// and undoable-deleted rows pass only under a vouch. A refused load
// leaves nothing resident.
func TestAdmit_RowStatesAndVouches(t *testing.T) {
	s, ctx, _ := newAdmissionService(t, "admit-matrix")
	_, guestKey, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	encodedGuest, err := crypto.EncodeKeyToString(guestKey)
	require.NoError(t, err)

	for _, tc := range []struct {
		name           string
		absent         bool
		rec            techspace.SpaceIndexRecord
		local          string
		plain, vouched error
	}{
		{name: "absent", absent: true, plain: space.ErrSpaceUnknown},
		{name: "active", rec: techspace.SpaceIndexRecord{RemoteStatus: techspace.StatusActive}, local: techspace.StatusActive},
		{name: "tracked, no statuses"},
		{name: "deleted", rec: techspace.SpaceIndexRecord{RemoteStatus: techspace.StatusDeleted},
			plain: space.ErrSpaceDeleted, vouched: space.ErrSpaceDeleted},
		{name: "1-1 deleted", rec: techspace.SpaceIndexRecord{Type: space.SpaceTypeOneToOne, RemoteStatus: techspace.OneToOneDeletedStatus},
			plain: space.ErrSpaceDeleted},
		{name: "guest deleted", rec: techspace.SpaceIndexRecord{GuestKey: encodedGuest, RemoteStatus: techspace.GuestDeletedRemoteStatus},
			plain: space.ErrSpaceDeleted},
		{name: "join ended", rec: techspace.SpaceIndexRecord{RemoteStatus: techspace.JoinEndedRemoteStatus},
			plain: space.ErrSpaceDeleted},
		{name: "legacy ended join", rec: techspace.SpaceIndexRecord{RemoteStatus: techspace.StatusActive}, local: techspace.StatusDeleted,
			plain: space.ErrSpaceDeleted},
		{name: "joining", rec: techspace.SpaceIndexRecord{RemoteStatus: techspace.JoiningRemoteStatus},
			plain: space.ErrSpaceNotAccepted},
		{name: "invite pending", rec: techspace.SpaceIndexRecord{RemoteStatus: techspace.InvitePendingRemoteStatus},
			plain: space.ErrSpaceNotAccepted},
		{name: "invite declined", rec: techspace.SpaceIndexRecord{RemoteStatus: techspace.InviteDeclinedRemoteStatus},
			plain: space.ErrSpaceNotAccepted},
		{name: "1-1 pending", rec: techspace.SpaceIndexRecord{Type: space.SpaceTypeOneToOne}, local: oneToOnePendingLocalStatus,
			plain: space.ErrSpaceNotAccepted},
		{name: "1-1 declined", rec: techspace.SpaceIndexRecord{Type: space.SpaceTypeOneToOne, RemoteStatus: oneToOneDeclinedRemoteStatus},
			plain: space.ErrSpaceNotAccepted},
		{name: "bare 1-1", rec: techspace.SpaceIndexRecord{Type: space.SpaceTypeOneToOne},
			plain: space.ErrSpaceNotAccepted},
		{name: "1-1 accepted on another device", rec: techspace.SpaceIndexRecord{Type: space.SpaceTypeOneToOne, RemoteStatus: techspace.StatusActive},
			local: oneToOnePendingLocalStatus},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := storedSpace(t, ctx, s.app)
			if !tc.absent {
				rec := tc.rec
				rec.Id = id
				_, err := s.tsp.Add(ctx, rec)
				require.NoError(t, err)
				if tc.local != "" {
					_, err = s.tsp.SetLocalStatus(ctx, id, tc.local)
					require.NoError(t, err)
				}
			}

			requireRefusal(t, tc.plain, s.Admit(ctx, id), "plain Admit")
			_, err := s.app.GetSpace(ctx, id)
			requireRefusal(t, tc.plain, err, "plain load")
			_, resident := s.app.PeekSpace(id)
			assert.Equal(t, tc.plain == nil, resident, "resident after the plain load")
			assert.True(t, s.app.SpaceExists(id), "a refused load keeps the storage")
			if tc.plain == nil {
				return
			}

			release := s.vouch(id)
			requireRefusal(t, tc.vouched, s.Admit(ctx, id), "vouched Admit")
			_, err = s.app.GetSpace(ctx, id)
			requireRefusal(t, tc.vouched, err, "vouched load")
			_, resident = s.app.PeekSpace(id)
			assert.Equal(t, tc.vouched == nil, resident, "resident after the vouched load")
			release()
			requireRefusal(t, tc.plain, s.Admit(ctx, id), "Admit after the release")
		})
	}

	require.NoError(t, s.Admit(ctx, s.tsp.SpaceId()), "the tech space has no row and loads")
}

// A vouch counts its holders; each release is idempotent.
func TestAdmit_VouchCounts(t *testing.T) {
	s, ctx, _ := newAdmissionService(t, "admit-vouch")
	const id = "bafyreivouchcounts.1"

	first, second := s.vouch(id), s.vouch(id)
	require.NoError(t, s.Admit(ctx, id))
	first()
	first()
	require.NoError(t, s.Admit(ctx, id), "the second holder still vouches")
	second()
	require.ErrorIs(t, s.Admit(ctx, id), space.ErrSpaceUnknown)
	assert.False(t, s.vouches.has(id))
}

// TestAdmitVouched_LeavesTheVouchSetUnchanged checks that a vouched
// admission in flight vouches for nothing else: a plain admission of the
// same space without a row is refused meanwhile.
func TestAdmitVouched_LeavesTheVouchSetUnchanged(t *testing.T) {
	s, ctx, _ := newAdmissionService(t, "admit-vouched-set")
	const id = "bafyreiadmitvouchedset.1"
	stall := newStallCtx(ctx, "techspace.(*Service).Lookup")
	defer stall.release()

	admitted := goErr(func() error { return s.admitVouched(stall, id) })
	recv(t, stall.stalled, "the vouched admission's row read")
	assert.False(t, s.vouches.has(id), "the vouched admission is in the vouch set")
	assert.ErrorIs(t, s.Admit(ctx, id), space.ErrSpaceUnknown, "a plain admission meanwhile")
	stall.release()
	require.NoError(t, recv(t, admitted, "the vouched admission"))
}

// TestAdmit_EmptyIdBeforeTechSpaceOpen checks that an empty space id is
// not taken for the tech space before it opens.
func TestAdmit_EmptyIdBeforeTechSpaceOpen(t *testing.T) {
	env := newAdmissionEnv(t, "admit-empty-id")
	require.Empty(t, env.tsp.SpaceId())
	require.Error(t, env.s.Admit(env.ctx, ""))
	require.NoError(t, env.tsp.Open(env.ctx))
	require.NoError(t, env.s.Admit(env.ctx, env.tsp.SpaceId()), "the open tech space loads")
}

// A row read that fails is returned as it is, never as an unknown space.
func TestAdmit_LookupError(t *testing.T) {
	s, ctx, _ := newAdmissionService(t, "admit-lookup")
	ended, cancel := context.WithCancel(ctx)
	cancel()
	for i := range 20 {
		err := s.Admit(ended, "bafyreilookuperror."+strconv.Itoa(i))
		require.ErrorIs(t, err, context.Canceled)
		assert.NotErrorIs(t, err, space.ErrSpaceUnknown)
	}
	const vouched = "bafyreilookuperror.vouched"
	defer s.vouch(vouched)()
	require.ErrorIs(t, s.Admit(ended, vouched), context.Canceled, "a vouch does not cover a failed read")
}

// Admit runs while the tech space opens, as an inbound push during boot
// does: run with -race, the tech-space id it reads races nothing.
func TestAdmit_DuringTechSpaceOpen(t *testing.T) {
	env := newAdmissionEnv(t, "admit-open")
	const id = "bafyreiadmitduringopen.1"
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
				_ = env.s.Admit(env.ctx, id)
			}
		}
	}()
	require.NoError(t, env.tsp.Open(env.ctx))
	close(stop)
	<-done

	require.NoError(t, env.s.Admit(env.ctx, env.tsp.SpaceId()), "the tech space loads")
	require.ErrorIs(t, env.s.Admit(env.ctx, id), space.ErrSpaceUnknown)
}

// A direct-add invite whose row read fails is retried with that failure
// instead of registering the space.
func TestAdmit_RegularInviteRowReadFails(t *testing.T) {
	env := newAdmissionEnv(t, "admit-invite")
	require.NoError(t, env.tsp.Open(env.ctx))
	body, err := encodeRegularInviteBody(regularInviteBody{SpaceId: "bafyreiregularinvite.1", Name: "Invited"})
	require.NoError(t, err)
	require.NoError(t, env.tsp.Close(env.ctx))

	err = env.s.handleRegularInvite(env.ctx, inbox.Message{SenderIdentity: "sender", Body: body})
	require.ErrorIs(t, err, inbox.ErrRetry)
	require.ErrorContains(t, err, "read row: techspace: service not open")
}

// A closed service refuses every load, vouched or not, and the refused
// load opens nothing.
func TestAdmit_Closing(t *testing.T) {
	s, ctx, closeService := newAdmissionService(t, "admit-closing")
	id := storedSpace(t, ctx, s.app)
	_, err := s.tsp.Add(ctx, techspace.SpaceIndexRecord{Id: id, RemoteStatus: techspace.StatusActive})
	require.NoError(t, err)
	defer s.vouch(id)()

	require.NoError(t, closeService())
	err = s.Admit(ctx, id)
	require.ErrorIs(t, err, anysyncx.ErrSpaceClosing)
	_, err = s.app.GetSpace(ctx, id)
	require.ErrorIs(t, err, anysyncx.ErrSpaceClosing)
	_, resident := s.app.PeekSpace(id)
	assert.False(t, resident)
	assert.Contains(t, err.Error(), id, "the refusal names the space")
}
