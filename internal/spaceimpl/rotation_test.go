package spaceimpl

import (
	"context"
	"errors"
	"testing"
	"time"

	anyauth "github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/commonspace/object/accountdata"
	"github.com/anyproto/any-sync/commonspace/object/acl/list"
	"github.com/anyproto/any-sync/commonspace/object/acl/list/listtest"
	"github.com/anyproto/any-sync/commonspace/object/acl/recordverifier"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/consensus/consensusproto"
	"github.com/anyproto/any-sync/consensus/consensusproto/consensuserr"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	anynet "github.com/anyproto/any-sync/net"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/net/rpc/rpcerr"
	"github.com/anyproto/any-sync/net/rpc/rpctest"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"storj.io/drpc"

	"github.com/anyproto/any-sync-sdk/internal/techspace"
	"github.com/anyproto/any-sync-sdk/space"
)

var errStaleHead = errors.New("record is not built on the head")

// aclLog is the ACL of one space as the network holds it: a linear log
// that takes a record only when it is built on the head.
type aclLog struct {
	t       *testing.T
	records []*consensusproto.RawRecordWithId
}

func (l *aclLog) head() string { return l.records[len(l.records)-1].Id }

func (l *aclLog) accept(rec *consensusproto.RawRecord) (*consensusproto.RawRecordWithId, error) {
	var payload consensusproto.Record
	require.NoError(l.t, payload.UnmarshalVT(rec.Payload))
	if payload.PrevId != l.head() {
		return nil, errStaleHead
	}
	accepted := listtest.WrapAclRecord(rec)
	l.records = append(l.records, accepted)
	return accepted, nil
}

// device builds the ACL as a device of keys holds it: a reader of the
// log the network accepted.
func (l *aclLog) device(keys *accountdata.AccountKeys) list.AclList {
	st, err := list.NewInMemoryStorage(l.records[0].Id, l.records)
	require.NoError(l.t, err)
	acl, err := list.BuildAclListWithIdentity(keys, st, recordverifier.NewValidateAcceptedLog())
	require.NoError(l.t, err)
	return acl
}

// sync applies the records the device has not seen.
func (l *aclLog) sync(acl list.AclList) {
	acl.Lock()
	defer acl.Unlock()
	require.NoError(l.t, acl.AddRawRecords(l.records))
}

// publish posts a record of the device and applies it there, as the
// space's ACL client does. published counts the accepted ones.
func (l *aclLog) publish(acl list.AclList, published *int) func(context.Context, *consensusproto.RawRecord) error {
	return func(_ context.Context, rec *consensusproto.RawRecord) error {
		accepted, err := l.accept(rec)
		if err != nil {
			return err
		}
		*published++
		acl.Lock()
		defer acl.Unlock()
		return acl.AddRawRecord(accepted)
	}
}

// rotationFixture is a child space with an Owner, an Admin, a Writer
// and one more member, whom an Admin of the parent space removes
// without the read key.
type rotationFixture struct {
	log                           *aclLog
	owner, admin, writer, removed *accountdata.AccountKeys
}

// removeWithoutKey is the removal an Admin of the parent space writes:
// an account that is not a member of the child.
func (f *rotationFixture) removeWithoutKey(t *testing.T) {
	t.Helper()
	parentAdmin, err := accountdata.NewRandom()
	require.NoError(t, err)
	rec, err := f.log.device(parentAdmin).RecordBuilder().BuildAccountRemoveNoRotate(
		[]crypto.PubKey{f.removed.SignKey.GetPublic()})
	require.NoError(t, err)
	_, err = f.log.accept(rec)
	require.NoError(t, err)
}

func newRotationFixture(t *testing.T) *rotationFixture {
	t.Helper()
	newKeys := func() *accountdata.AccountKeys {
		keys, err := accountdata.NewRandom()
		require.NoError(t, err)
		return keys
	}
	f := &rotationFixture{owner: newKeys(), admin: newKeys(), writer: newKeys(), removed: newKeys()}

	metadataKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	masterKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	builder := list.NewAclRecordBuilder("", crypto.NewKeyStorage(), f.owner, recordverifier.NewValidateFull())
	root, err := builder.BuildRoot(list.RootContent{
		PrivKey:   f.owner.SignKey,
		MasterKey: masterKey,
		SpaceId:   "child",
		Change:    list.ReadKeyChangePayload{MetadataKey: metadataKey, ReadKey: crypto.NewAES()},
	})
	require.NoError(t, err)
	f.log = &aclLog{t: t, records: []*consensusproto.RawRecordWithId{root}}

	ownerAcl := f.log.device(f.owner)
	add, err := ownerAcl.RecordBuilder().BuildAccountsAdd(list.AccountsAddPayload{Additions: []list.AccountAdd{
		{Identity: f.admin.SignKey.GetPublic(), Permissions: list.AclPermissionsAdmin},
		{Identity: f.writer.SignKey.GetPublic(), Permissions: list.AclPermissionsWriter},
		{Identity: f.removed.SignKey.GetPublic(), Permissions: list.AclPermissionsWriter},
	}})
	require.NoError(t, err)
	_, err = f.log.accept(add)
	require.NoError(t, err)
	return f
}

func rotationPending(acl list.AclList) bool {
	acl.RLock()
	defer acl.RUnlock()
	return acl.AclState().RotationPending()
}

// A device of the Owner or of an Admin that holds the read key ends a
// pending rotation with one read key change.
func TestRotateIfPending_OwnerAndAdminRotate(t *testing.T) {
	ctx := context.Background()
	for _, role := range []string{"owner", "admin"} {
		t.Run(role, func(t *testing.T) {
			f := newRotationFixture(t)
			keys := map[string]*accountdata.AccountKeys{"owner": f.owner, "admin": f.admin}[role]
			acl := f.log.device(keys)
			published := 0
			publish := f.log.publish(acl, &published)

			// Nothing pending: nothing written.
			require.NoError(t, rotateIfPending(ctx, acl, publish))
			assert.Zero(t, published)

			f.removeWithoutKey(t)
			f.log.sync(acl)
			require.True(t, rotationPending(acl))
			keyBefore := acl.AclState().CurrentReadKeyId()

			require.NoError(t, rotateIfPending(ctx, acl, publish))
			assert.Equal(t, 1, published)
			assert.False(t, rotationPending(acl))
			assert.NotEqual(t, keyBefore, acl.AclState().CurrentReadKeyId())

			// A later pass finds it done.
			require.NoError(t, rotateIfPending(ctx, acl, publish))
			assert.Equal(t, 1, published)

			// The new key is not for the removed member.
			newKey, _ := f.log.device(f.removed).AclState().CurrentReadKey()
			assert.Nil(t, newKey)
			memberKey, err := f.log.device(f.writer).AclState().CurrentReadKey()
			require.NoError(t, err)
			assert.NotNil(t, memberKey)
		})
	}
}

// A Writer holds the read key and may not change it: its devices write
// nothing and wait for an Admin or the Owner.
func TestRotateIfPending_WriterDoesNotRotate(t *testing.T) {
	ctx := context.Background()
	f := newRotationFixture(t)
	f.removeWithoutKey(t)
	acl := f.log.device(f.writer)
	require.True(t, rotationPending(acl))

	published := 0
	require.NoError(t, rotateIfPending(ctx, acl, f.log.publish(acl, &published)))
	assert.Zero(t, published)
	assert.True(t, rotationPending(acl))
}

// Two devices that see the pending rotation at once both build the
// change on the same head. The network takes one; the other fails to
// publish, and its next pass finds the rotation done.
func TestRotateIfPending_TwoDevicesRotateOnce(t *testing.T) {
	ctx := context.Background()
	f := newRotationFixture(t)
	f.removeWithoutKey(t)
	first, second := f.log.device(f.owner), f.log.device(f.admin)
	published := 0

	// The second device builds before the first one's record reaches
	// it: its publish runs when the first has been accepted.
	var raced bool
	err := rotateIfPending(ctx, second, func(ctx context.Context, rec *consensusproto.RawRecord) error {
		require.NoError(t, rotateIfPending(ctx, first, f.log.publish(first, &published)))
		raced = true
		return f.log.publish(second, &published)(ctx, rec)
	})
	require.True(t, raced)
	require.ErrorIs(t, err, errStaleHead, "the loser's record is refused")
	assert.Equal(t, 1, published)
	assert.True(t, rotationPending(second), "until the winner's record arrives")

	f.log.sync(second)
	require.NoError(t, rotateIfPending(ctx, second, f.log.publish(second, &published)))
	assert.Equal(t, 1, published, "one rotation for one removal")
	assert.False(t, rotationPending(first))
	assert.False(t, rotationPending(second))
	assert.Equal(t, first.AclState().CurrentReadKeyId(), second.AclState().CurrentReadKeyId())
}

// A publish that fails leaves the rotation pending for the next pass.
func TestRotateIfPending_FailedPublishIsRetried(t *testing.T) {
	ctx := context.Background()
	f := newRotationFixture(t)
	f.removeWithoutKey(t)
	acl := f.log.device(f.owner)

	offline := errors.New("unable to connect")
	require.ErrorIs(t, rotateIfPending(ctx, acl, func(context.Context, *consensusproto.RawRecord) error { return offline }), offline)
	assert.True(t, rotationPending(acl))

	published := 0
	require.NoError(t, rotateIfPending(ctx, acl, f.log.publish(acl, &published)))
	assert.Equal(t, 1, published)
	assert.False(t, rotationPending(acl))
}

// Past its retry budget the watcher goes on retrying only for a
// rotation it could not publish.
func TestAclMirrorWatcher_RotationRetriesPastTheBudget(t *testing.T) {
	w := &aclMirrorWatcher{kickCh: make(chan struct{}, 1), stopCh: make(chan struct{})}
	w.ctx, w.cancel = context.WithCancel(context.Background())
	defer w.stop()
	// armed reports whether a retry was scheduled, and takes it back.
	armed := func() bool {
		w.retryMu.Lock()
		defer w.retryMu.Unlock()
		timer := w.retryTimer
		if timer != nil {
			timer.Stop()
			w.retryTimer = nil
		}
		return timer != nil
	}

	for range aclMirrorRetryMax {
		w.scheduleRetry(false)
		require.True(t, armed())
	}
	w.scheduleRetry(false)
	assert.False(t, armed(), "the budget is spent")
	w.scheduleRetry(true)
	assert.True(t, armed(), "a rotation is still owed")

	// An applied ACL record gives the budget back.
	w.UpdateAcl(nil)
	w.scheduleRetry(false)
	assert.True(t, armed())
}

// A rotation that found no network is tried again when a tree node
// answers a head-sync round of the space, once. A round of a space that
// is not loaded kicks nothing and loads nothing.
func TestService_NodeRoundKicksARotationThatAwaitsTheNetwork(t *testing.T) {
	e := newLifecycleEnv(t, "node-round")
	id := e.addSpace(t, techspace.SpaceIndexRecord{})
	_, a := e.load(t, id)
	stored := e.addSpace(t, techspace.SpaceIndexRecord{})
	w := standInAclMirror(a)

	e.s.nodeRound(id)
	assert.False(t, kicked(w), "nothing awaits the network")

	w.awaitsNetwork.Store(true)
	e.s.nodeRound(stored)
	assert.False(t, kicked(w), "a round of another space")
	e.requireNotLoaded(t, stored)
	e.s.nodeRound(id)
	assert.True(t, kicked(w))
	e.s.nodeRound(id)
	assert.False(t, kicked(w), "one kick for one failure")
}

// recordNode answers AclAddRecord with answer. With taken set it holds
// the request, tells on taken that it has it, and answers when the
// call ends.
type recordNode struct {
	spacesyncproto.DRPCSpaceSyncUnimplementedServer
	answer error
	taken  chan struct{}
}

func (n *recordNode) AclAddRecord(ctx context.Context, _ *spacesyncproto.AclAddRecordRequest) (*spacesyncproto.AclAddRecordResponse, error) {
	if n.taken == nil {
		return nil, n.answer
	}
	n.taken <- struct{}{}
	<-ctx.Done()
	return nil, ctx.Err()
}

// dial connects to the node over a drpc connection.
func (n *recordNode) dial(t *testing.T) peer.Peer {
	t.Helper()
	server := rpctest.NewTestServer()
	require.NoError(t, spacesyncproto.DRPCRegisterSpaceSync(server, n))
	p, err := server.Dial("node")
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })
	return p
}

// publishTo posts a record to the node of p the way the node client
// does.
func publishTo(ctx context.Context, p peer.Peer) error {
	return p.DoDrpc(ctx, func(conn drpc.Conn) error {
		_, err := spacesyncproto.NewDRPCSpaceSyncClient(conn).AclAddRecord(ctx, &spacesyncproto.AclAddRecordRequest{})
		return rpcerr.Unwrap(err)
	})
}

// The errors a publish ends with over a connection: one that got no
// answer is sent again on a round of the space, a refusal is not.
func TestUnanswered_ErrorsOfAPublish(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	t.Run("no node in reach", func(t *testing.T) {
		assert.True(t, unanswered(anynet.ErrUnableToConnect))
	})
	t.Run("the node takes the request and stalls", func(t *testing.T) {
		pass, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
		node := &recordNode{taken: make(chan struct{}, 1)}
		err := publishTo(pass, node.dial(t))
		require.Error(t, err)
		assert.True(t, unanswered(err), err)
	})
	t.Run("the connection closes under the call", func(t *testing.T) {
		node := &recordNode{taken: make(chan struct{}, 1)}
		p := node.dial(t)
		go func() {
			<-node.taken
			_ = p.Close()
		}()
		err := publishTo(ctx, p)
		require.Error(t, err)
		assert.True(t, unanswered(err), err)
	})
	t.Run("the connection is closed before the call", func(t *testing.T) {
		p := (&recordNode{}).dial(t)
		require.NoError(t, p.Close())
		err := publishTo(ctx, p)
		require.Error(t, err)
		assert.True(t, unanswered(err), err)
	})
	for name, refusal := range map[string]error{
		"a record built on a stale head":       list.ErrIncorrectRecordSequence,
		"a record of an account with no right": list.ErrInsufficientPermissions,
		"an error of the coordinator":          coordinatorproto.ErrForbidden,
		"an error of the consensus node":       consensuserr.ErrConflict,
	} {
		t.Run("the node refuses: "+name, func(t *testing.T) {
			err := publishTo(ctx, (&recordNode{answer: refusal}).dial(t))
			require.Error(t, err)
			assert.False(t, unanswered(err), err)
		})
	}
	t.Run("the watcher stops", func(t *testing.T) {
		assert.False(t, unanswered(context.Canceled))
	})
}

func TestIsPlanRequiredRotationErr(t *testing.T) {
	assert.True(t, isPlanRequiredRotationErr(space.ErrPlanRequired))
	assert.True(t, isPlanRequiredRotationErr(anyauth.ErrGrantRequired))
	assert.False(t, isPlanRequiredRotationErr(anynet.ErrUnableToConnect))
	assert.False(t, isPlanRequiredRotationErr(list.ErrInsufficientPermissions))
	assert.False(t, isPlanRequiredRotationErr(nil))
}

func TestService_WakePlanRequiredRotations(t *testing.T) {
	e := newLifecycleEnv(t, "wake-plan")
	_, a1 := e.load(t, e.addSpace(t, techspace.SpaceIndexRecord{}))
	_, a2 := e.load(t, e.addSpace(t, techspace.SpaceIndexRecord{}))
	stored := e.addSpace(t, techspace.SpaceIndexRecord{})
	w1, w2 := standInAclMirror(a1), standInAclMirror(a2)
	w1.attempts = aclMirrorRetryMax
	w1.scheduleRetry(true)
	t.Cleanup(func() {
		w1.retryMu.Lock()
		if w1.retryTimer != nil {
			w1.retryTimer.Stop()
		}
		w1.retryMu.Unlock()
	})

	e.s.WakePlanRequiredRotations()
	assert.False(t, kicked(w1))
	assert.False(t, kicked(w2))

	w1.awaitsPlan.Store(true)
	e.s.WakePlanRequiredRotations()
	assert.True(t, kicked(w1), "watcher awaiting plan wakes immediately")
	assert.False(t, kicked(w2), "watcher not awaiting plan is untouched")

	w1.retryMu.Lock()
	assert.Zero(t, w1.attempts, "retry budget resets on grant wake")
	assert.Nil(t, w1.retryTimer, "5-minute retry timer is cancelled on grant wake")
	w1.retryMu.Unlock()

	e.s.WakePlanRequiredRotations()
	assert.False(t, kicked(w1), "one wake per deferred failure")
	assert.Equal(t, uint64(3), w1.planWakeSeq.Load())
	e.requireNotLoaded(t, stored)
}

// standInAclMirror makes an idle watcher a's ACL mirror, so a test reads
// the kicks that reach the mirror.
func standInAclMirror(a *spaceAttachment) *aclMirrorWatcher {
	w := &aclMirrorWatcher{s: a.s, id: a.id, a: a, kickCh: make(chan struct{}, 1), stopCh: make(chan struct{})}
	a.mu.Lock()
	a.aclMirror = w
	a.mu.Unlock()
	return w
}

// kicked takes a pending kick of w.
func kicked(w *aclMirrorWatcher) bool {
	select {
	case <-w.kickCh:
		return true
	default:
		return false
	}
}
