package anysyncx

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/net/peerobserver"
	"github.com/anyproto/any-sync/nodeconf"
	"github.com/stretchr/testify/assert"

	"github.com/anyproto/any-sync-sdk/internal/syncstatus"
	"github.com/anyproto/any-sync-sdk/space"
)

// Only a refused handshake is an error for the rollup: a network that
// needs an update still accepts this client's version.
func TestNetworkRefusesClient(t *testing.T) {
	for st, want := range map[nodeconf.NetworkCompatibilityStatus]bool{
		nodeconf.NetworkCompatibilityStatusUnknown:      false,
		nodeconf.NetworkCompatibilityStatusOk:           false,
		nodeconf.NetworkCompatibilityStatusError:        false,
		nodeconf.NetworkCompatibilityStatusIncompatible: true,
		nodeconf.NetworkCompatibilityStatusNeedsUpdate:  false,
	} {
		assert.Equal(t, want, networkRefusesClient(st), "status %d", st)
	}
}

// pickFn is a Picker over a function.
type pickFn func(ctx context.Context, id string) (peer.Peer, error)

func (f pickFn) Pick(ctx context.Context, id string) (peer.Peer, error) { return f(ctx, id) }

// A live peer answers true; a peer that would make the pick wait, as
// one still being dialed does, answers false at once.
func TestPickNow(t *testing.T) {
	live := pickFn(func(context.Context, string) (peer.Peer, error) { return fakePeer{id: "up"}, nil })
	assert.True(t, pickNow(live, "up"))

	absent := pickFn(func(context.Context, string) (peer.Peer, error) { return nil, errors.New("not found") })
	assert.False(t, pickNow(absent, "gone"))

	dialing := pickFn(func(ctx context.Context, _ string) (peer.Peer, error) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Second):
			return fakePeer{id: "dialing"}, nil
		}
	})
	start := time.Now()
	assert.False(t, pickNow(dialing, "dialing"))
	assert.Less(t, time.Since(start), 200*time.Millisecond, "a dial in flight is not waited on")
}

// A connection opening or closing has sync status re-read presence on
// the next tick; a dial starting or failing does not.
func TestPresenceObserver(t *testing.T) {
	svc := syncstatus.NewService()
	defer svc.Close()
	var reads atomic.Int32
	svc.SetPeerCountsFn(func(string) (int, int, int) {
		reads.Add(1)
		return 0, 0, 0
	})
	svc.SubscribeStatus(func(space.SpaceSyncStatus) {})
	svc.For("space-1")
	svc.Tick()
	svc.Tick() // spends the re-reads the first rollup armed
	svc.Tick()

	obs := &presenceObserver{status: svc}
	for kind, rereads := range map[peerobserver.Kind]bool{
		peerobserver.KindDialStarted: false,
		peerobserver.KindConnected:   true,
		peerobserver.KindDialFailed:  false,
		peerobserver.KindClosed:      true,
	} {
		before := reads.Load()
		obs.ObservePeerEvent(peerobserver.Event{Kind: kind, PeerId: "node"})
		svc.Tick()
		assert.Equal(t, rereads, reads.Load() > before, "%s", kind)
		svc.Tick() // spends the rest of the re-reads
	}

	// a network node other than a tree node counts for no space; a
	// peer nodeconf does not know is a direct peer and counts
	obs.nodeTypes = func(id string) []nodeconf.NodeType {
		switch id {
		case "coordinator":
			return []nodeconf.NodeType{nodeconf.NodeTypeCoordinator}
		case "tree":
			return []nodeconf.NodeType{nodeconf.NodeTypeTree, nodeconf.NodeTypeFile}
		}
		return nil
	}
	for peerId, rereads := range map[string]bool{"coordinator": false, "tree": true, "device": true} {
		before := reads.Load()
		obs.ObservePeerEvent(peerobserver.Event{Kind: peerobserver.KindClosed, PeerId: peerId})
		svc.Tick()
		assert.Equal(t, rereads, reads.Load() > before, "%s", peerId)
		svc.Tick()
	}
}
