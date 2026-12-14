package spaceimpl

import (
	"errors"
	"strings"
	"testing"

	"github.com/anyproto/any-sync/consensus/consensusproto"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/net/rpc/rpcerr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"storj.io/drpc/drpcerr"

	"github.com/anyproto/any-sync-sdk/space"
)

// The internal pending vars wrap the public sentinels, so callers on
// either side of the package boundary classify with errors.Is.
func TestPendingVarsWrapPublicSentinels(t *testing.T) {
	if !errors.Is(ErrJoinPending, space.ErrJoinPending) {
		t.Error("ErrJoinPending does not wrap space.ErrJoinPending")
	}
	if !errors.Is(ErrInviteAcceptPending, space.ErrInviteAcceptPending) {
		t.Error("ErrInviteAcceptPending does not wrap space.ErrInviteAcceptPending")
	}
	// Message phrases stay intact for consumers still string-matching.
	if !strings.Contains(ErrJoinPending.Error(), "join pending owner approval") {
		t.Errorf("ErrJoinPending message changed: %v", ErrJoinPending)
	}
	if !strings.Contains(ErrInviteAcceptPending.Error(), "invite accepted; space load pending") {
		t.Errorf("ErrInviteAcceptPending message changed: %v", ErrInviteAcceptPending)
	}
}

func TestDecodeIdentityBadIdentity(t *testing.T) {
	if _, err := decodeIdentity(""); !errors.Is(err, space.ErrBadIdentity) {
		t.Errorf("empty identity: want ErrBadIdentity, got %v", err)
	}
	_, err := decodeIdentity("definitely-not-an-account-address")
	if !errors.Is(err, space.ErrBadIdentity) {
		t.Errorf("garbage identity: want ErrBadIdentity, got %v", err)
	}
	if !strings.Contains(err.Error(), "decode identity") {
		t.Errorf("message lost %q phrase: %v", "decode identity", err)
	}
}

// The coordinator finds no log of an ACL when no node holds the space,
// and the nodes pass its answer on as an rpc code. What the node client
// makes of that code reads as an unknown space.
func TestNetworkErrAclNotOnTheNetwork(t *testing.T) {
	code := uint64(consensusproto.ErrCodes_ErrorOffset) + uint64(consensusproto.ErrCodes_LogNotFound)
	answer := rpcerr.Unwrap(drpcerr.WithCode(errors.New("log not found"), code))
	require.ErrorIs(t, networkErr("ChildMembers", answer), space.ErrSpaceUnknown)
}

// The coordinator's code for a deleted parent reads as
// space.ErrParentSpaceDeleted on a call of the parent side, and not as
// a parent that is not on the network yet. The refusal a row holds for
// it reads as the same error.
func TestNetworkErrParentSpaceDeleted(t *testing.T) {
	code := uint64(coordinatorproto.ErrorCodes_ErrorOffset) + uint64(coordinatorproto.ErrorCodes_ParentSpaceDeleted)
	answer := rpcerr.Unwrap(drpcerr.WithCode(errors.New("parent space is deleted"), code))
	err := networkErr("DeleteChild", answer)
	require.ErrorIs(t, err, space.ErrParentSpaceDeleted)
	assert.NotErrorIs(t, err, space.ErrParentSpaceNotAvailable)
	assert.NotErrorIs(t, err, space.ErrOffline)
	assert.Equal(t, space.ErrParentSpaceDeleted, refusalErr(space.RefusalParentDeleted))
	assert.Equal(t, space.ErrParentSpaceNotAvailable, refusalErr(space.RefusalParentNotAvailable))
}
