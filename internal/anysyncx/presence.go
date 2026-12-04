package anysyncx

import (
	"context"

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
// instead of waiting on the dial. Sync status asks this for every
// tracked space's nodes after each peer event.
func pickNow(p p2p.Picker, id string) bool {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	pr, err := p.Pick(ctx, id)
	return err == nil && pr != nil
}

// presenceObserver feeds pool connection events to sync status, which
// has no other hook for presence. A failed dial counts too: the network
// refusing this client follows a failed handshake.
type presenceObserver struct {
	status *syncstatus.Service
}

func (o presenceObserver) ObservePeerEvent(ev peerobserver.Event) {
	switch ev.Kind {
	case peerobserver.KindConnected, peerobserver.KindClosed, peerobserver.KindDialFailed:
		o.status.PresenceChanged()
	}
}
