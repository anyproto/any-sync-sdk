package anysyncx

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/anyproto/any-sync/net/peer"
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

// pickPeerNow returns a live pooled connection to id without dialing or
// waiting, or nil when none is open right now.
func pickPeerNow(p p2p.Picker, id string) peer.Peer {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	pr, err := p.Pick(ctx, id)
	if err != nil {
		return nil
	}
	return pr
}

// pickNow reports whether a live pool connection to id exists right
// now. It never dials and never waits: a peer still being dialed is
// not connected, and a spent context makes pool.Pick answer at once
// instead of waiting on the dial. Sync status reads all presence
// through it.
func pickNow(p p2p.Picker, id string) bool {
	return pickPeerNow(p, id) != nil
}

// presenceObserver feeds pool connections opening and closing to sync
// status. A failed dial moves nothing pool.Pick reads, and a network
// node that is not a tree node counts for no space.
type presenceObserver struct {
	status *syncstatus.Service
	// skip holds the network nodes that are not tree nodes; nil counts
	// every peer. Atomic: the dial path must not take nodeconf's lock.
	skip atomic.Pointer[map[string]struct{}]
	// refreshMu orders refreshNodes, so an older set never replaces a
	// newer one.
	refreshMu sync.Mutex
}

// refreshNodes re-reads which nodes count for no space from nc's
// current configuration.
func (o *presenceObserver) refreshNodes(nc nodeconf.NodeConf) {
	o.refreshMu.Lock()
	defer o.refreshMu.Unlock()
	o.setNodes(nc.Configuration())
}

// setNodes records which nodes of c count for no space.
func (o *presenceObserver) setNodes(c nodeconf.Configuration) {
	skip := map[string]struct{}{}
	for _, n := range c.Nodes {
		if !n.HasType(nodeconf.NodeTypeTree) {
			skip[n.PeerId] = struct{}{}
		}
	}
	o.skip.Store(&skip)
}

func (o *presenceObserver) ObservePeerEvent(ev peerobserver.Event) {
	if ev.Kind != peerobserver.KindConnected && ev.Kind != peerobserver.KindClosed {
		return
	}
	if skip := o.skip.Load(); skip != nil {
		if _, ok := (*skip)[ev.PeerId]; ok {
			return
		}
	}
	o.status.PresenceChanged()
}
