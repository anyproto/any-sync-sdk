// Per-space ACL-update fan-out. any-sync's syncacl exposes a SINGLE
// AclUpdater slot (SetAclUpdater — last writer wins), but two SDK
// watchers want the kick: the members watcher and the push-key
// watcher. The mux owns the slot and fans UpdateAcl out to every
// registered subscriber.

package spaceimpl

import (
	"slices"
	"sync"

	"github.com/anyproto/any-sync/commonspace/object/acl/list"
	"github.com/anyproto/any-sync/commonspace/object/acl/syncacl/headupdater"
)

// aclKickMux fans one syncacl AclUpdater slot out to N subscribers.
// Subscribers' UpdateAcl implementations must be non-blocking —
// syncacl calls the slot synchronously on the ACL write path (both
// watchers coalesce into a buffered-1 kick channel).
type aclKickMux struct {
	mu   sync.Mutex
	subs []headupdater.AclUpdater
}

func (m *aclKickMux) UpdateAcl(a list.AclList) {
	m.mu.Lock()
	subs := slices.Clone(m.subs)
	m.mu.Unlock()
	for _, s := range subs {
		s.UpdateAcl(a)
	}
}

func (m *aclKickMux) add(u headupdater.AclUpdater) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.subs = append(m.subs, u)
}

// remove detaches u. Required for watchers that lose a construction
// race after subscribing — without it a stopped watcher stays a
// subscriber (and is retained) for the space's whole loaded lifetime.
func (m *aclKickMux) remove(u headupdater.AclUpdater) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if i := slices.Index(m.subs, u); i >= 0 {
		m.subs = slices.Delete(m.subs, i, i+1)
	}
}

// keyRetryKick ends the retry backoff of a space's parked trees and
// delayed rebuilds when an ACL record applies: the record may carry a
// read key the account lacked.
type keyRetryKick struct {
	a *spaceAttachment
}

func (k keyRetryKick) UpdateAcl(list.AclList) {
	k.a.s.app.RetryParked(k.a.id)
	k.a.store.RetrySweepNow()
}
