package spaceimpl

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-sync/commonspace/object/acl/list"
	"github.com/anyproto/any-sync/commonspace/object/tree/treestorage"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/properties"
	"github.com/anyproto/any-sync-sdk/internal/spaceobjects"
	anytype "github.com/anyproto/any-sync-sdk/internal/types/any"
	"github.com/anyproto/any-sync-sdk/internal/types/spaceindex"
	"github.com/anyproto/any-sync-sdk/space"
)

// spaceIndexTypeKey is the dotted `any.type` key the spaceIndex object
// writes its built-in type under. Declared on seed so the write-time
// pre-flight admits the spaceIndex.* namespace.
const spaceIndexTypeKey = anytype.TypeId + "." + anytype.FieldType

// seedSpaceIndex is the owner-side initial write of the in-space
// spaceIndex object: Create and Derive run it on the space they made,
// SeedIndex on demand. Opening a space never does: a missing index does
// not prove that no device holds one. Materialises the spaceIndex tree
// (deterministic derive) and stamps the four properties in one multi-
// field $set; metadata that is already here stays. The watcher's
// apply-time mirror then idempotently overwrites the tech-space row —
// that round-trip is cheap (same DB) and keeps the two sides eventually
// identical.
func (s *Service) seedSpaceIndex(ctx context.Context, store *spaceobjects.Store, req space.CreateRequest, normalizedSpaceType string) error {
	s.seedMu.Lock()
	defer s.seedMu.Unlock()
	// Derive the spaceIndex object — idempotent on the any-sync side
	// (a second Create with the same seed returns the existing tree).
	// ChangeType intentionally left empty: the derived root hashes the
	// full payload (including ChangeType) into the tree id, so it must
	// match what spaceIndexTreeId derives with.
	obj, err := store.Derive(ctx, spaceobjects.DeriveOpts{
		ChangePayload: []byte(spaceindex.WellKnownDeriveSeed),
	})
	if err != nil {
		return fmt.Errorf("derive spaceIndex tree: %w", err)
	}
	seeded, err := spaceIndexSeeded(ctx, store, obj.Id())
	if err != nil {
		return fmt.Errorf("read spaceIndex row: %w", err)
	}
	if seeded {
		return nil
	}

	arena := &anyenc.Arena{}
	payload := arena.NewObject()
	// Always set all four keys, even when empty — keeps the row's
	// `spaceIndex.*` namespace present on disk so subsequent reads
	// distinguish "seeded with blanks" from "never seeded".
	// Declare the type this object has so the write-time schema
	// pre-flight admits the spaceIndex.* namespace. Same change as the
	// values — the membership scan picks it up.
	payload.Set(spaceIndexTypeKey, arena.NewString(spaceindex.TypeId))
	payload.Set(spaceindex.TypeId+"."+spaceindex.FieldName, arena.NewString(req.Name))
	payload.Set(spaceindex.TypeId+"."+spaceindex.FieldDescription, arena.NewString(req.Description))
	payload.Set(spaceindex.TypeId+"."+spaceindex.FieldIcon, arena.NewString(req.IconCID))
	payload.Set(spaceindex.TypeId+"."+spaceindex.FieldSpaceType, arena.NewString(normalizedSpaceType))

	dataVersion, err := store.DataVersion(properties.Dataset)
	if err != nil {
		return fmt.Errorf("dataVersion: %w", err)
	}
	_, err = obj.LocalWrite(ctx, crdt.Change{
		Dataset:     properties.Dataset,
		DataVersion: dataVersion,
		Records: []crdt.RecordChange{{
			Id:     obj.Id(),
			Upsert: true,
			Ops:    []crdt.Op{{Type: crdt.OpSet, Payload: payload}},
		}},
	})
	if err != nil {
		return fmt.Errorf("write initial properties: %w", err)
	}
	return nil
}

// SeedIndex writes the space's index metadata from this device's
// tech-space row when the device holds none. Owner only.
func (s *spaceImpl) SeedIndex(ctx context.Context) error {
	// A handle kept across an evict must not load the space again.
	if s.store.Closed() {
		return fmt.Errorf("spaceimpl: SeedIndex %s: %w", s.id, spaceobjects.ErrStoreClosed)
	}
	owner, err := s.localOwnership(ctx)
	if err != nil {
		return fmt.Errorf("spaceimpl: SeedIndex: %w", err)
	}
	if !owner {
		return fmt.Errorf("spaceimpl: SeedIndex: owner only: %w", space.ErrInsufficientPermissions)
	}
	rec, ok, err := s.tsp.Lookup(ctx, s.id)
	if err != nil {
		return fmt.Errorf("spaceimpl: SeedIndex: read row: %w", err)
	}
	if !ok {
		return fmt.Errorf("spaceimpl: SeedIndex: %w %q", space.ErrSpaceUnknown, s.id)
	}
	if rec.IsDeleted() {
		return fmt.Errorf("spaceimpl: SeedIndex: space %q: %w", s.id, space.ErrSpaceDeleted)
	}
	// Before the seed creates the tree.
	if err := s.store.CheckWrite(); err != nil {
		return fmt.Errorf("spaceimpl: SeedIndex: %w", err)
	}
	// The info resolves the type of a row without one from the header.
	info := s.parent.recordToInfo(ctx, rec)
	req := space.CreateRequest{Name: info.Name, Description: info.Description, IconCID: info.IconCID}
	if err := s.parent.seedSpaceIndex(ctx, s.store, req, cmp.Or(info.SpaceType, info.Type)); err != nil {
		return fmt.Errorf("spaceimpl: SeedIndex: %w", err)
	}
	return nil
}

// SetMetadata writes the spaceIndex object's properties for the
// caller-supplied fields. Non-nil pointers are written (including
// empty strings); nil pointers leave the existing value alone. The
// resulting LocalWrite carries one multi-field $set so all three
// columns land under one VersionId.
//
// No local permission gate: peers reject non-writers against the
// any-sync ACL on the apply path.
func (s *spaceImpl) SetMetadata(ctx context.Context, req space.SetMetadataRequest) error {
	if req.Name == nil && req.Description == nil && req.IconCID == nil {
		return errors.New("spaceimpl: SetMetadata: at least one field required")
	}
	objectId, err := s.indexObjectId(ctx)
	if err != nil {
		return err
	}
	obj, err := s.store.Get(ctx, objectId)
	if err != nil {
		return fmt.Errorf("spaceimpl: SetMetadata: load spaceIndex object: %w", err)
	}
	arena := &anyenc.Arena{}
	payload := arena.NewObject()
	if req.Name != nil {
		payload.Set(spaceindex.TypeId+"."+spaceindex.FieldName, arena.NewString(*req.Name))
	}
	if req.Description != nil {
		payload.Set(spaceindex.TypeId+"."+spaceindex.FieldDescription, arena.NewString(*req.Description))
	}
	if req.IconCID != nil {
		payload.Set(spaceindex.TypeId+"."+spaceindex.FieldIcon, arena.NewString(*req.IconCID))
	}
	dataVersion, err := s.store.DataVersion(properties.Dataset)
	if err != nil {
		return err
	}
	_, err = obj.LocalWrite(ctx, crdt.Change{
		Dataset:     properties.Dataset,
		DataVersion: dataVersion,
		Records: []crdt.RecordChange{{
			Id:     objectId,
			Upsert: true,
			Ops:    []crdt.Op{{Type: crdt.OpSet, Payload: payload}},
		}},
	})
	if err != nil {
		return fmt.Errorf("spaceimpl: SetMetadata: write: %w", err)
	}
	return nil
}

// SetP2PAdvertise writes the per-space p2p advertising switch onto the
// space's tech-space row and, when switched on, republishes this
// device's global p2p record into the space at once. A write that would
// not change the row is skipped.
func (s *spaceImpl) SetP2PAdvertise(ctx context.Context, on bool) error {
	if rec, ok := s.tsp.Get(ctx, s.id); ok && rec.P2PAdvertise == on {
		return nil
	}
	if _, err := s.tsp.SetP2PAdvertise(ctx, s.id, on); err != nil {
		return fmt.Errorf("spaceimpl: SetP2PAdvertise: %w", err)
	}
	if on {
		s.app.RepublishGlobalRecord(s.id)
	}
	return nil
}

// SpaceIndexObjectId returns the deterministic spaceIndex object id
// for this space. Returns "" only when the underlying derive failed
// to compute (rare — usually a programming error if hit).
func (s *spaceImpl) SpaceIndexObjectId() string {
	// Prefer the cached value; fall back to an on-demand derive.
	id, err := s.indexObjectId(context.Background())
	if err != nil {
		return ""
	}
	return id
}

// WaitIndexSynced blocks until the local view of the spaceIndex is
// trustworthy, via either exit:
//
//   - Fast path (offline-capable): the seeded metadata row is already
//     projected locally — regular spaces get it at Create or Derive.
//   - Converged path: a clean head-sync round with the sync-status
//     rollup at Synced. Covers spaces that never seed metadata (such as a
//     1-1): after a converged round the network's
//     current index state is local — including "the index tree exists
//     nowhere yet", a valid converged answer (callers then read an
//     empty registry), NOT a wait-forever.
//
// Read-only: the tree is loaded (Store.Get runs ColdRestore, so
// pre-boot head-synced state projects too), never derived — a wait
// primitive must not create trees, least of all on read-only/guest
// spaces where the write gate would refuse the same effect.
func (s *spaceImpl) WaitIndexSynced(ctx context.Context) error {
	objectId, err := s.indexObjectId(ctx)
	if err != nil {
		return err
	}
	var lastErr error
	seeded := func(ctx context.Context) bool {
		if _, gerr := s.store.Get(ctx, objectId); gerr != nil {
			lastErr = gerr // tree not arrived yet, or a real failure — keep waiting, report on timeout
			return false
		}
		return spaceIndexHasNamespace(ctx, s.store, objectId)
	}
	if seeded(ctx) {
		return nil
	}
	backoff := time.Second
	for {
		// A handle kept across an evict never sees the tree arrive.
		if s.store.Closed() {
			return fmt.Errorf("spaceimpl: WaitIndexSynced %s: %w", s.id, spaceobjects.ErrStoreClosed)
		}
		roundStart := time.Now()
		serr := s.app.SyncHeads(ctx, s.id)
		if serr != nil {
			lastErr = serr // offline round — keep waiting; the caller's ctx is the only deadline
		}
		if seeded(ctx) {
			return nil
		}
		// Converged exit: a clean round + Synced rollup means the local
		// index state IS the network's (a nil round alone is not proof —
		// any-sync swallows per-peer failures; the rollup flips Synced
		// only on HeadsApply from a responsible peer). Absent tree after
		// convergence = index exists nowhere = done.
		if serr == nil && s.app.ReadConvergedOrMissing(ctx, s.id, roundStart) {
			_, gerr := s.store.Get(ctx, objectId)
			if gerr == nil || errors.Is(gerr, treestorage.ErrUnknownTreeId) {
				return nil
			}
			lastErr = gerr
		}
		if s.store.Closed() {
			continue
		}
		select {
		case <-ctx.Done():
			if lastErr != nil {
				return fmt.Errorf("%w (last attempt: %v)", ctx.Err(), lastErr)
			}
			return ctx.Err()
		case <-time.After(backoff):
		}
		if backoff < 5*time.Second {
			backoff *= 2
		}
	}
}

// IndexSeeded reports whether the spaceIndex metadata is projected on
// this device: seeded here when the space was created, or arrived by
// sync. A local read: it runs no sync round and loads no tree that is
// not stored here. A handle kept past Evict or Delete answers false.
func (s *spaceImpl) IndexSeeded(ctx context.Context) bool {
	objectId, err := spaceIndexTreeId(s.id)
	if err != nil || !s.store.HoldsTree(ctx, objectId) {
		return false
	}
	// Get runs ColdRestore, so state head-synced before this boot
	// projects too.
	if _, err := s.store.Get(ctx, objectId); err != nil {
		return false
	}
	return spaceIndexHasNamespace(ctx, s.store, objectId)
}

// spaceIndexHasNamespace returns true when the per-space `objects`
// collection holds a row at spaceIndexObjectId carrying a
// `record.spaceIndex` namespace (i.e. at least one prior LocalWrite
// has applied — empty fields still count). Absent row / tombstone /
// no namespace / a failed read returns false.
func spaceIndexHasNamespace(ctx context.Context, store *spaceobjects.Store, spaceIndexObjectId string) bool {
	seeded, err := spaceIndexSeeded(ctx, store, spaceIndexObjectId)
	return err == nil && seeded
}

// spaceIndexSeeded is spaceIndexHasNamespace for a caller that must not
// take a failed read for an absent row.
func spaceIndexSeeded(ctx context.Context, store *spaceobjects.Store, spaceIndexObjectId string) (bool, error) {
	coll, err := store.SharedObjects(ctx)
	if err != nil {
		return false, err
	}
	doc, err := coll.FindId(ctx, spaceIndexObjectId)
	if errors.Is(err, anystore.ErrDocNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	v := doc.Value()
	if v == nil || v.Get(crdt.DeletedAtField) != nil {
		return false, nil
	}
	return v.Get(spaceindex.TypeId) != nil, nil
}

// localIdentityIsOwner reports whether the local account holds the
// Owner permission on this space's ACL. Best-effort: any failure to
// load the space / read the ACL returns false (caller falls back to
// the safer no-op path).
//
// Parallel to localIdentityActive in space.go — kept here so the
// spaceIndex code is grouped on disk.
func (s *spaceImpl) localIdentityIsOwner(ctx context.Context) bool {
	owner, err := s.localOwnership(ctx)
	return err == nil && owner
}

// localOwnership reports whether the local account holds the Owner
// permission on this space's ACL, or why the ACL could not be read.
func (s *spaceImpl) localOwnership(ctx context.Context) (bool, error) {
	handle, err := s.app.GetSpace(ctx, s.id)
	if err != nil {
		return false, fmt.Errorf("load space: %w", err)
	}
	acl := handle.Inner().Acl()
	if acl == nil {
		return false, errors.New("space has no ACL")
	}
	acl.RLock()
	defer acl.RUnlock()
	state := acl.AclState()
	me := state.Identity()
	for _, acc := range state.CurrentAccounts() {
		if acc.PubKey.Equals(me) {
			return acc.Permissions == list.AclPermissionsOwner, nil
		}
	}
	return false, nil
}
