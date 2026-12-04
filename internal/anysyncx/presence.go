package anysyncx

import (
	"context"
	"slices"

	"github.com/anyproto/any-sync/net/peerobserver"
	"github.com/anyproto/any-sync/nodeconf"

	"github.com/anyproto/any-sync-sdk/internal/p2p"
	"github.com/anyproto/any-sync-sdk/internal/syncstatus"
)

// networkRefusesClient reports whether the nodeconf compatibility
// status means the network turned this client's protocol version
// away at the handshake. NeedsUpdate is a newer network that still
// accepts this version and syncs; Error and Unknown are a check that
// did not run.
func networkRefusesClient(st nodeconf.NetworkCompatibilityStatus) bool {
	return st == nodeconf.NetworkCompatibilityStatusIncompatible
}

// pickNow reports whether a live pool connection to id exists right
// now. It never dials and never waits: a peer still being dialed is
// not connected, and a spent context makes pool.Pick answer at once
// instead of waiting on the dial. Sync status reads all presence
// through it.
func pickNow(p p2p.Picker, id string) bool {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	pr, err := p.Pick(ctx, id)
	return err == nil && pr != nil
}

// presenceObserver feeds pool connections opening and closing to sync
// status. A failed dial moves nothing pool.Pick reads, and a network
// node that is not a tree node counts for no space.
type presenceObserver struct {
	status *syncstatus.Service
	// nodeTypes is nodeconf's NodeTypes, set before the app starts; nil
	// counts every peer.
	nodeTypes func(peerId string) []nodeconf.NodeType
}

func (o *presenceObserver) ObservePeerEvent(ev peerobserver.Event) {
	if ev.Kind != peerobserver.KindConnected && ev.Kind != peerobserver.KindClosed {
		return
	}
	if o.nodeTypes != nil {
		if types := o.nodeTypes(ev.PeerId); len(types) > 0 && !slices.Contains(types, nodeconf.NodeTypeTree) {
			return
		}
	}
	o.status.PresenceChanged()
}
