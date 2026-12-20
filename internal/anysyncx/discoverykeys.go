package anysyncx

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"sync"
	"time"

	"github.com/anyproto/any-sync/app/logger"
	"github.com/anyproto/any-sync/commonspace/clientspaceproto"
	"github.com/anyproto/any-sync/commonspace/object/accountdata"
	"github.com/anyproto/any-sync/commonspace/object/acl/list"
	"github.com/anyproto/any-sync/commonspace/object/acl/recordverifier"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"go.uber.org/zap"
	"golang.org/x/crypto/hkdf"
)

var dkLog = logger.NewNamed("anysyncx.discoverykeys")

// negativeRetryAfter is how long a failed derivation (no ACL yet, no
// read key for us yet) is remembered before retrying. It shields the
// periodic discovery resweep from rebuilding a space's ACL every pass;
// event-driven re-handshakes (space set or tech-space index changed)
// call ResetNegative first, so a key that just became derivable — a
// fresh join's ACL synced in — is picked up immediately instead of
// after the cache expires. Successful derivations are cached forever
// (the first read key never rotates).
const negativeRetryAfter = time.Minute

// storageRead runs fn on a space's storage without loading the space.
type storageRead func(ctx context.Context, spaceId string, fn func(spacestorage.SpaceStorage) error) error

// discoveryKeySource derives and caches the per-space LAN discovery
// keys the SpaceExchangeV2 tokens are built from. The key is
// HKDF(firstAclReadKey, spaceId) — see clientspaceproto.DeriveDiscoveryKey —
// so deriving requires the space's ACL state: spaces whose ACL we can't
// read yet (pull in progress, join not accepted) are skipped and the
// exchange simply doesn't cover them until the key becomes available.
type discoveryKeySource struct {
	storage *storageProvider
	keys    *accountdata.AccountKeys
	// read fails with errSpaceBusy for a space it sees loading, closing
	// or held. Unset, the storage is opened directly.
	read storageRead

	mu       sync.Mutex
	derived  map[string][]byte    // spaceId → discovery key, stable for the space's lifetime
	failedAt map[string]time.Time // spaceId → last failed attempt
	skipped  map[string]struct{}  // spaces asked for while busy
}

func newDiscoveryKeySource(storage *storageProvider, keys *accountdata.AccountKeys) *discoveryKeySource {
	return &discoveryKeySource{
		storage:  storage,
		keys:     keys,
		derived:  map[string][]byte{},
		failedAt: map[string]time.Time{},
		skipped:  map[string]struct{}{},
	}
}

// DiscoveryKeys returns the discovery keys for the given spaces, keyed
// by spaceId. Spaces without a derivable key are absent from the result.
func (d *discoveryKeySource) DiscoveryKeys(ctx context.Context, spaceIds []string) map[string][]byte {
	out := make(map[string][]byte, len(spaceIds))
	for _, id := range spaceIds {
		if key := d.get(ctx, id); key != nil {
			out[id] = key
		}
	}
	return out
}

// get returns spaceId's key, deriving it on a cache miss. A failure is
// remembered for negativeRetryAfter, unless the caller ran out of time.
// A space seen busy is not waited for: it stays marked as skipped.
func (d *discoveryKeySource) get(ctx context.Context, spaceId string) []byte {
	d.mu.Lock()
	if key, ok := d.derived[spaceId]; ok {
		d.mu.Unlock()
		return key
	}
	if at, ok := d.failedAt[spaceId]; ok && time.Since(at) < negativeRetryAfter {
		d.mu.Unlock()
		return nil
	}
	// Marked before the read: a load that ends during it is not missed.
	d.skipped[spaceId] = struct{}{}
	d.mu.Unlock()

	key, err := d.derive(ctx, spaceId)

	d.mu.Lock()
	defer d.mu.Unlock()
	if err == nil {
		delete(d.failedAt, spaceId)
		delete(d.skipped, spaceId)
		d.derived[spaceId] = key
		return key
	}
	if !errors.Is(err, errSpaceBusy) {
		delete(d.skipped, spaceId)
		if ctx.Err() == nil {
			d.failedAt[spaceId] = time.Now()
		}
	}
	dkLog.Debug("discovery key unavailable", zap.String("spaceId", spaceId), zap.Error(err))
	return nil
}

// takeSkipped reports whether spaceId's key was asked for while the
// space was busy, and forgets it.
func (d *discoveryKeySource) takeSkipped(spaceId string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	_, ok := d.skipped[spaceId]
	delete(d.skipped, spaceId)
	return ok
}

// ResetNegative drops every negative-cache entry so the next
// DiscoveryKeys call re-attempts derivation. Called before an
// event-driven re-handshake: the event (space pulled, index row
// changed) is exactly the signal that a previously underivable key may
// now exist, and honoring the negative cache there is what delayed a
// fresh join's LAN advertisement by up to negativeRetryAfter plus a
// discovery resweep.
func (d *discoveryKeySource) ResetNegative() {
	d.mu.Lock()
	defer d.mu.Unlock()
	clear(d.failedAt)
}

// accountDiscoveryInfo domain-separates the account-derived discovery
// key from every other HKDF use of the account signing key.
var accountDiscoveryInfo = []byte("anysync-sdk:p2p:account-discovery:v1")

// AccountDiscoveryKeys derives the ACCOUNT-scoped discovery keys used
// by the exchange's probe tokens: HKDF(accountSignKey, spaceId). Every
// device of the account can derive it for any spaceId WITHOUT the
// space's ACL — that's the whole point (LAN cold restore: the fresh
// device knows the id from the tech-space index but hasn't pulled the
// space yet). Deterministic and cheap; derivation failures skip the
// space (the exchange simply doesn't probe it).
func (d *discoveryKeySource) AccountDiscoveryKeys(_ context.Context, spaceIds []string) map[string][]byte {
	raw, err := d.keys.SignKey.Raw()
	if err != nil {
		dkLog.Error("account discovery key: sign key raw", zap.Error(err))
		return nil
	}
	out := make(map[string][]byte, len(spaceIds))
	for _, spaceId := range spaceIds {
		key := make([]byte, 32)
		if _, err = io.ReadFull(hkdf.New(sha256.New, raw, []byte(spaceId), accountDiscoveryInfo), key); err != nil {
			dkLog.Error("account discovery key: hkdf", zap.String("spaceId", spaceId), zap.Error(err))
			continue
		}
		out[spaceId] = key
	}
	return out
}

// derive reads the space's ACL from storage and extracts the first read
// key (the one created at space creation — st.keys[aclRootId] in
// any-sync's AclState, available to every member and never rotated).
func (d *discoveryKeySource) derive(ctx context.Context, spaceId string) (key []byte, err error) {
	read := d.read
	if read == nil {
		read = d.storage.read
	}
	err = read(ctx, spaceId, func(st spacestorage.SpaceStorage) error {
		aclStorage, err := st.AclStorage()
		if err != nil {
			return err
		}
		aclList, err := list.BuildAclListWithIdentity(d.keys, aclStorage, recordverifier.NewValidateFull())
		if err != nil {
			return err
		}
		firstKeys, ok := aclList.AclState().Keys()[aclList.Id()]
		if !ok || firstKeys.ReadKey == nil {
			return list.ErrNoReadKey
		}
		key, err = clientspaceproto.DeriveDiscoveryKey(firstKeys.ReadKey, spaceId)
		return err
	})
	return key, err
}
