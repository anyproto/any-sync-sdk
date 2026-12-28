package techspace

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-sync/app/logger"
	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/treechangeproto"
	"github.com/anyproto/any-sync/commonspace/object/tree/treestorage"
	"github.com/anyproto/any-sync/commonspace/spacepayloads"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/cheggaaa/mb/v3"
	"go.uber.org/zap"

	"github.com/anyproto/any-sync-sdk/internal/accountvalues"
	"github.com/anyproto/any-sync-sdk/internal/anysyncx"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/spaceobjects"
	"github.com/anyproto/any-sync-sdk/internal/subscribe"
	"github.com/anyproto/any-sync-sdk/internal/types"
	"github.com/anyproto/any-sync-sdk/space"
)

var techLog = logger.NewNamed("sdk.techspace")

// Service runs the account-private tech space — derived from the
// account key, owner-only ACL — and exposes typed access to the
// space-index dataset.
//
// Open loads the space through anysyncx's space cache, whose load
// attaches the tech store (Attach); the space stays loaded until Close.
type Service struct {
	app *anysyncx.App
	db  anystore.DB

	// open is read lock-free from many methods (incl. background
	// goroutines like the spaceIndex lazy-seed) and flipped to false by
	// Close — atomic to keep those concurrent accesses race-free.
	open atomic.Bool
	// spaceId is read by space loads while Open runs.
	spaceId atomic.Pointer[string]
	indexId string

	// avIds caches targetSpaceId → derived account-values carrier
	// object id (see accountvalues.go). Guarded by avMu.
	avMu  sync.Mutex
	avIds map[string]string

	// claimSem (one slot) serializes ClaimActive's
	// read-registry-then-write, so overlapping claims from this device
	// mint increasing seqs; a waiter leaves when its ctx is done.
	claimSem chan struct{}

	// store is a regular spaceobjects Store (type/properties model,
	// runtime dataset catalog, schema gate) with the tech datasets
	// registered as system built-ins — see SystemDatasets. The index
	// object and the account-values carriers carry no `objects` row;
	// their datasets live at <indexId>_spaces, <indexId>_profile, …
	// History indexing is off: the tech space has no history surface.
	store           *spaceobjects.Store
	datasetVersions map[string]int
	sweeper         *spaceobjects.ReindexSweeper

	// crdtVersionSeen is the highest CRDT version mark this replica has
	// applied (crdtversion.go); above space.CRDTVersion the account is
	// read-only.
	crdtVersionSeen   atomic.Int64
	crdtVersionMB     *mb.MB[crdt.VersionId]
	crdtVersionCtx    context.Context
	crdtVersionCancel context.CancelFunc
	crdtVersionDone   chan struct{}
}

// TechSpaceType is the on-the-wire SpaceType stamped into the
// tech-space's space header. The `any` product's own value — distinct
// from anytype-heart's "anytype.techspace", so an SDK account never
// shares a tech space with a heart client, whatever its derivation
// index. Headers carrying it declare fileproto v2 (coordinator-
// enforced; see spacestatus/changeverifier.go there).
const TechSpaceType = "any.techspace"

// deriveCfg builds the tech-space derive payload. The type and
// fileproto version feed the derived space id (pinned by
// TestDeriveCfg_Stable). The library default
// spacepayloads.SpaceReserved ("any-sync.space") is rejected by the
// coordinator.
func deriveCfg(signKey crypto.PrivKey) spacepayloads.SpaceDerivePayload {
	return spacepayloads.SpaceDerivePayload{
		SigningKey:       signKey,
		MasterKey:        signKey,
		SpaceType:        TechSpaceType,
		FileProtoVersion: spacesyncproto.SpaceFileProtoVersion_SpaceFileProtoVersionV2,
	}
}

// New returns a Service ready for Open.
func New(app *anysyncx.App, db anystore.DB) *Service {
	return &Service{app: app, db: db, claimSem: make(chan struct{}, 1)}
}

// SetDatasetVersions configures runtime dataset version overrides before Open.
func (s *Service) SetDatasetVersions(v map[string]int) {
	if len(v) == 0 {
		s.datasetVersions = nil
		return
	}
	s.datasetVersions = maps.Clone(v)
}

// SetSweeper shares an external ReindexSweeper with the tech-space store before Open.
func (s *Service) SetSweeper(w *spaceobjects.ReindexSweeper) {
	s.sweeper = w
}

// SyncHeads forces an immediate head-sync round on the tech space, so
// remotely-added or -removed spaces land in the local index without
// waiting for the periodic headsync timer. No-op before Open.
func (s *Service) SyncHeads(ctx context.Context) error {
	spaceId := s.SpaceId()
	if !s.open.Load() || spaceId == "" {
		return nil
	}
	return s.app.SyncHeads(ctx, spaceId)
}

// Open derives the tech-space id, ensures storage exists, and
// computes the space-index object id. The space itself is loaded via
// the cache as needed (and on the first call to do an initial cold
// restore so subscribed callers see persisted state immediately).
func (s *Service) Open(ctx context.Context) error {
	if s.open.Load() {
		return nil
	}

	keys := s.app.AccountKeys()
	if keys == nil {
		return errors.New("techspace: anysyncx app has no account keys")
	}

	spaceCfg := deriveCfg(keys.SignKey)
	storageCreate, err := spacepayloads.StoragePayloadForSpaceDeriveV1(spaceCfg)
	if err != nil {
		return fmt.Errorf("techspace: derive id: %w", err)
	}
	spaceId := storageCreate.SpaceHeaderWithId.Id
	s.spaceId.Store(&spaceId)

	// Headless: the tech space is a private registry of tracked foreign
	// spaces, strictly local to this device — never announced to sync
	// nodes, never pushed, never coordinator-signed. Marked BEFORE the
	// first load below (the peer manager is chosen at NewSpace time).
	if s.app.Headless() {
		s.app.MarkSpaceLocalOnly(spaceId)
	}

	// The space loads through the cache: the load attaches the store
	// (Attach) and derives the index object (Start). Its storage is
	// built first when the space has none, also in place of a file a
	// killed first boot left without content.
	h, _, err := s.app.LoadSeeded(ctx, anysyncx.SpaceSeed{Payload: storageCreate})
	if err != nil {
		return fmt.Errorf("techspace: load: %w", err)
	}
	if att, ok := h.Attachment().(*attachment); !ok || att.s != s {
		// the runtime carries another attachment: unload it so a later Open loads its own
		return errors.Join(errors.New("techspace: space hooks do not attach the tech space"), s.app.EvictSpace(ctx, spaceId))
	}
	s.open.Store(true)
	return nil
}

// Admit lets the tech space load and refuses every other space: the
// hooks of an App that runs the tech space alone.
func (s *Service) Admit(_ context.Context, spaceId string) error {
	if id := s.SpaceId(); id == "" || spaceId != id {
		return fmt.Errorf("techspace: %w", ErrSpaceRegistryUnknown)
	}
	return nil
}

// Attach builds the tech store over the opened tech space. The space
// layer's hooks route the tech space id here.
func (s *Service) Attach(ctx context.Context, sp commonspace.Space) (anysyncx.SpaceAttachment, error) {
	spaceId := s.SpaceId()
	if sp.Id() != spaceId {
		return nil, ErrSpaceRegistryUnknown
	}
	keys := s.app.AccountKeys()
	if keys == nil {
		return nil, errors.New("techspace: anysyncx app has no account keys")
	}
	var bundleIndexId string
	if idxRoot, derr := objecttree.DeriveObjectTreeRoot(objecttree.ObjectTreeDerivePayload{
		ChangePayload: []byte(SpaceIndexDeriveSeed),
		SpaceId:       spaceId,
		IsEncrypted:   true,
	}, nil); derr == nil {
		bundleIndexId = idxRoot.Id
	}
	s.crdtVersionMB = mb.New[crdt.VersionId](64)
	s.crdtVersionCtx, s.crdtVersionCancel = context.WithCancel(context.Background())
	s.crdtVersionDone = make(chan struct{})
	s.store = spaceobjects.NewStore(spaceobjects.StoreConfig{
		Space:                sp,
		DB:                   s.db,
		SignKey:              keys.SignKey,
		SpaceId:              spaceId,
		Alloc:                object.NewVersionAllocator(""),
		SystemDatasets:       s.systemDatasets(),
		DisableHistory:       true,
		AccountScopedUpgrade: true,
		DatasetVersions:      s.datasetVersions,
		BundleIndexId:        bundleIndexId,
		Sweeper:              s.sweeper,
	})
	att := &attachment{s: s}
	// The CRDT version mark gates every user-authored synced write on
	// this store too — the same account-wide gate spaceimpl installs
	// on the regular spaces (WriteGate).
	s.store.SetGlobalGate(s.WriteGate)
	if err := s.store.InitUpgradeGate(ctx); err != nil {
		_ = att.Close(true)
		return nil, fmt.Errorf("techspace: init upgrade gate: %w", err)
	}
	// The applySeq backfill and seed run before any apply: taken lazily
	// they invert against the store's write lock. Best effort: the error
	// resurfaces on the first apply.
	if err := s.store.EnsureApplySeq(context.Background()); err != nil {
		techLog.Warn("eager applySeq seed failed", zap.String("spaceId", spaceId), zap.Error(err))
	}
	// A definition rebuild cut by a restart finishes before the
	// background work reads the definitions.
	s.store.ResumePendingDefinitions(ctx)
	s.store.StartReindexSweep()
	// Gate is on: rows parked for a dataset that registers later (a
	// bundle root's declarations) drain on first touch after restart.
	s.store.NotifyDrainer(types.DataVersionPair{})
	s.store.StartIndexSync()
	return att, nil
}

// SystemDatasets lists the tech-space datasets registered on every
// controller of the tech Store as ungated built-ins, with the
// DataVersion stamp their typed writers use. Also the set the public
// write surface of the tech-space handle refuses. The CRDT version
// handler here carries no service hook; a live service registers its
// own through systemDatasets.
func SystemDatasets() []spaceobjects.SystemDataset {
	return systemDatasetsWith(CRDTVersionHandler{})
}

// systemDatasets is SystemDatasets with this service's CRDT version
// hook wired in.
func (s *Service) systemDatasets() []spaceobjects.SystemDataset {
	return systemDatasetsWith(s.crdtVersionHandler())
}

func systemDatasetsWith(crdtVersion CRDTVersionHandler) []spaceobjects.SystemDataset {
	return []spaceobjects.SystemDataset{
		// The CRDT version mark — see crdtversion.go.
		{Reg: crdt.HandlerReg{Name: CRDTVersionDataset, Handler: crdtVersion, Schema: CRDTVersionSchema(), PreserveDataVersion: true}, DataVersion: CRDTVersionHandlerVersion},
		{Reg: crdt.HandlerReg{Name: SpaceIndexDataset, Handler: SpaceIndexHandler{}, Schema: SpaceIndexSchema(), Version: SpaceIndexLocalVersion}, DataVersion: HandlerVersion},
		{Reg: crdt.HandlerReg{Name: ProfileDataset, Handler: ProfileHandler{}, Schema: ProfileSchema()}, DataVersion: ProfileHandlerVersion},
		{Reg: crdt.HandlerReg{Name: InboxCursorDataset, Handler: InboxCursorHandler{}, Schema: InboxCursorSchema()}, DataVersion: InboxCursorHandlerVersion},
		{Reg: crdt.HandlerReg{Name: IdentitiesDataset, Handler: IdentitiesHandler{}, Schema: IdentitiesSchema(), Indexes: IdentitiesIndexes()}, DataVersion: IdentitiesHandlerVersion},
		{Reg: crdt.HandlerReg{Name: DevicesDataset, Handler: DevicesHandler{}, Schema: DevicesSchema()}, DataVersion: DevicesHandlerVersion},
		// Account-values carrier (one derived object per target
		// space) — see accountvalues.go. Dynamic: carrier records
		// carry free-form typeId heads at the target rows' paths.
		{Reg: crdt.HandlerReg{Name: accountvalues.Dataset, Handler: crdt.DefaultHandler{}, Schema: accountvalues.Schema()}, DataVersion: accountvalues.HandlerVersion},
	}
}

// indexObj returns the resident index *object.Object via the Store's
// ocache. Cheap on a cache hit; on a TTL-evicted miss the Store
// rebuilds the tree with its listener + ColdRestore atomically. The
// MaxAddSeq watermark is guarded by the single resident object's
// tree.Lock and ocache's per-id load lock — no caller-side mutex.
func (s *Service) indexObj(ctx context.Context) (*object.Object, error) {
	return s.store.Get(ctx, s.indexId)
}

// SpaceId returns the tech-space id once Open has run.
func (s *Service) SpaceId() string {
	if id := s.spaceId.Load(); id != nil {
		return *id
	}
	return ""
}

// IndexObjectId returns the space-index object id once Open has run.
func (s *Service) IndexObjectId() string { return s.indexId }

// SubEngine exposes the index object's live-query engine so the space
// layer can back space.Service.Subscribe over the spaces dataset.
func (s *Service) SubEngine() *subscribe.Engine { return s.store.SubEngine() }

// Store exposes the tech-space object Store so the space layer can build
// generic Query/Subscribe over the system datasets (spaces, profile,
// future system objects) by object id.
func (s *Service) Store() *spaceobjects.Store { return s.store }

// Add writes a new space-index record.
func (s *Service) Add(ctx context.Context, rec SpaceIndexRecord) (object.WriteResult, error) {
	if !s.open.Load() {
		return object.WriteResult{}, errors.New("techspace: service not open")
	}
	if rec.Id == "" {
		return object.WriteResult{}, errors.New("techspace: SpaceIndexRecord.Id required")
	}

	obj, err := s.indexObj(ctx)
	if err != nil {
		return object.WriteResult{}, err
	}

	arena := &anyenc.Arena{}
	payload := rec.EncodeCreate(arena)

	change := crdt.Change{
		Dataset:     SpaceIndexDataset,
		DataVersion: HandlerVersion,
		Records: []crdt.RecordChange{
			{
				Id:     rec.Id,
				Upsert: true,
				Ops:    []crdt.Op{{Type: crdt.OpSet, Payload: payload}},
			},
		},
	}
	return obj.LocalWrite(ctx, change)
}

// SetSpaceMetadata is the idempotent overwrite of the row's
// name / description / icon fields — driven by the per-space
// spaceIndex watcher whenever the in-space spaceIndex object's
// converged state changes. `type` is intentionally left untouched
// (pinned on first write by SpaceIndexHandler.BeforeModify); status
// fields stay under their own setters.
//
// The write is a single multi-field $set so all three columns land
// under one VersionId. No-op when every field equals the empty
// string (rare — the spaceIndex object can carry an empty mirror
// state right after Create, before the initial property write has
// applied).
func (s *Service) SetSpaceMetadata(ctx context.Context, spaceId, name, description, iconCID, spaceType string) (object.WriteResult, error) {
	if !s.open.Load() {
		return object.WriteResult{}, errors.New("techspace: service not open")
	}
	obj, err := s.indexObj(ctx)
	if err != nil {
		return object.WriteResult{}, err
	}
	arena := &anyenc.Arena{}
	payload := arena.NewObject()
	payload.Set(FieldName, arena.NewString(name))
	payload.Set(FieldDescription, arena.NewString(description))
	payload.Set(FieldIcon, arena.NewString(iconCID))
	payload.Set(FieldSpaceType, arena.NewString(spaceType))
	change := crdt.Change{
		Dataset:     SpaceIndexDataset,
		DataVersion: HandlerVersion,
		Records: []crdt.RecordChange{{
			Id:  spaceId,
			Ops: []crdt.Op{{Type: crdt.OpSet, Payload: payload}},
		}},
	}
	return obj.LocalWrite(ctx, change)
}

// setRowField is the shared scaffold behind the per-field setters:
// one OpSet at [field] on spaceId's row, payload built on a fresh
// arena. local selects LocalSet (device-local, never enters the DAG)
// vs LocalWrite (synced, account-wide).
func (s *Service) setRowField(ctx context.Context, spaceId, field string, local bool, payload func(a *anyenc.Arena) *anyenc.Value) (object.WriteResult, error) {
	return s.setRowPath(ctx, spaceId, []string{field}, local, payload)
}

// setRowPath is setRowField for any path of the row.
func (s *Service) setRowPath(ctx context.Context, spaceId string, path []string, local bool, payload func(a *anyenc.Arena) *anyenc.Value) (object.WriteResult, error) {
	if !s.open.Load() {
		return object.WriteResult{}, errors.New("techspace: service not open")
	}
	obj, err := s.indexObj(ctx)
	if err != nil {
		return object.WriteResult{}, err
	}
	arena := &anyenc.Arena{}
	change := crdt.Change{
		Dataset:     SpaceIndexDataset,
		DataVersion: HandlerVersion,
		Records: []crdt.RecordChange{{
			Id: spaceId,
			Ops: []crdt.Op{{
				Type:    crdt.OpSet,
				Path:    path,
				Payload: payload(arena),
			}},
		}},
	}
	if local {
		return obj.LocalSet(ctx, change)
	}
	return obj.LocalWrite(ctx, change)
}

// SetLocalStatus updates the device-local localStatus field via the
// local-set path: it does NOT enter the DAG and never syncs to other
// devices (each device owns its own value). Use for per-device
// lifecycle — active / joining / offloaded.
func (s *Service) SetLocalStatus(ctx context.Context, spaceId, status string) (object.WriteResult, error) {
	return s.setRowField(ctx, spaceId, FieldLocalStatus, true, func(a *anyenc.Arena) *anyenc.Value {
		return a.NewString(status)
	})
}

// SetType backfills the on-wire header type onto a row created with an
// unknown type (join/track register rows before the space's header is
// readable). Synced write; the handler's set-once rule makes it a no-op
// race loser everywhere the value is already non-empty.
func (s *Service) SetType(ctx context.Context, spaceId, typ string) (object.WriteResult, error) {
	return s.setRowField(ctx, spaceId, FieldType, false, func(a *anyenc.Arena) *anyenc.Value {
		return a.NewString(typ)
	})
}

// SetParentSpaceId fills the parent of a child space onto a row created
// before the space's header was readable (FieldParentSpaceId, synced).
// Set-once, like SetType.
func (s *Service) SetParentSpaceId(ctx context.Context, spaceId, parentSpaceId string) (object.WriteResult, error) {
	return s.setRowField(ctx, spaceId, FieldParentSpaceId, false, func(a *anyenc.Arena) *anyenc.Value {
		return a.NewString(parentSpaceId)
	})
}

// SetDerived flags a row as seed-derived (FieldDerived, synced) — the
// heal path for rows that predate the flag (Derive stamps it at row
// create otherwise). Set-once: the handler pins it after the first
// true write.
func (s *Service) SetDerived(ctx context.Context, spaceId string) (object.WriteResult, error) {
	return s.setRowField(ctx, spaceId, FieldDerived, false, func(a *anyenc.Arena) *anyenc.Value {
		return a.NewTrue()
	})
}

// SetAnySpaceType writes what the account uses the space for
// (SettingsKeyAnySpaceType under FieldSettings, synced account-wide).
func (s *Service) SetAnySpaceType(ctx context.Context, spaceId, anySpaceType string) (object.WriteResult, error) {
	return s.setRowPath(ctx, spaceId, []string{FieldSettings, SettingsKeyAnySpaceType}, false, func(a *anyenc.Arena) *anyenc.Value {
		return a.NewString(anySpaceType)
	})
}

// SetP2PAdvertise writes the per-space p2p advertising switch
// (FieldP2PAdvertise, synced account-wide).
func (s *Service) SetP2PAdvertise(ctx context.Context, spaceId string, on bool) (object.WriteResult, error) {
	return s.setRowField(ctx, spaceId, FieldP2PAdvertise, false, func(a *anyenc.Arena) *anyenc.Value {
		if on {
			return a.NewTrue()
		}
		return a.NewFalse()
	})
}

// SetPushKeys mirrors the space's derived push-notification key
// material onto its row via the local-set path (FieldPushKeys,
// device-local; never enters the DAG — every device derives the same
// values from the same converged ACL). The whole `push` object is
// replaced in one op: encKey/encKeyId always rotate together and
// spaceKey never changes, so per-subfield merging buys nothing.
// Caller (the ACL mirror watcher) is responsible for the row-exists
// check and for skipping no-op writes.
func (s *Service) SetPushKeys(ctx context.Context, spaceId string, keys space.PushKeys) (object.WriteResult, error) {
	return s.setRowField(ctx, spaceId, FieldPushKeys, true, func(a *anyenc.Arena) *anyenc.Value {
		payload := a.NewObject()
		payload.Set(PushKeySpaceKey, a.NewString(keys.SpaceKey))
		payload.Set(PushKeyEncKey, a.NewString(keys.EncKey))
		payload.Set(PushKeyEncKeyId, a.NewString(keys.EncKeyId))
		return payload
	})
}

// SetOwnRole mirrors this account's own ACL permission onto the
// space's row via the local-set path (FieldOwnRole, device-local;
// never enters the DAG — every device derives the same role from the
// same converged ACL). Stored as the canonical wire label
// (space.Permission.String). Caller (the ACL mirror watcher) is
// responsible for the row-exists check and for skipping no-op writes.
func (s *Service) SetOwnRole(ctx context.Context, spaceId string, role space.Permission) (object.WriteResult, error) {
	return s.setRowField(ctx, spaceId, FieldOwnRole, true, func(a *anyenc.Arena) *anyenc.Value {
		return a.NewString(role.String())
	})
}

// SetOwner mirrors the ACL owner's account identity onto the space's
// row (FieldOwner, device-local). The caller skips no-op writes.
func (s *Service) SetOwner(ctx context.Context, spaceId, owner string) (object.WriteResult, error) {
	return s.setRowField(ctx, spaceId, FieldOwner, true, func(a *anyenc.Arena) *anyenc.Value {
		return a.NewString(owner)
	})
}

// SetRefusal records on the space's row what the coordinator last
// refused for it (FieldRefusal, synced account-wide), RefusalNone once
// that is over. The caller skips no-op writes.
func (s *Service) SetRefusal(ctx context.Context, spaceId string, refusal space.Refusal) (object.WriteResult, error) {
	return s.setRowField(ctx, spaceId, FieldRefusal, false, func(a *anyenc.Arena) *anyenc.Value {
		return a.NewString(refusal.String())
	})
}

// SetUpgradeRequired mirrors per-space CRDT upgrade-required state onto the device-local tech-space row, unsetting the field when false.
func (s *Service) SetUpgradeRequired(ctx context.Context, spaceId string, required bool) (object.WriteResult, error) {
	if required {
		return s.setRowField(ctx, spaceId, FieldUpgradeRequired, true, func(a *anyenc.Arena) *anyenc.Value {
			return a.NewTrue()
		})
	}
	if !s.open.Load() {
		return object.WriteResult{}, errors.New("techspace: service not open")
	}
	obj, err := s.indexObj(ctx)
	if err != nil {
		return object.WriteResult{}, err
	}
	return obj.LocalSet(ctx, crdt.Change{
		Dataset:     SpaceIndexDataset,
		DataVersion: HandlerVersion,
		Records: []crdt.RecordChange{{
			Id:  spaceId,
			Ops: []crdt.Op{{Type: crdt.OpUnset, Path: []string{FieldUpgradeRequired}}},
		}},
	})
}

// SetAclHeadId records the ACL head id from RequestJoin on the joining
// row via the local-set path (device-local; never enters the DAG). Read
// back by the joiner-side post-acceptance waiter to detect a decline.
func (s *Service) SetAclHeadId(ctx context.Context, spaceId, aclHeadId string) (object.WriteResult, error) {
	return s.setRowField(ctx, spaceId, FieldAclHeadId, true, func(a *anyenc.Arena) *anyenc.Value {
		return a.NewString(aclHeadId)
	})
}

// SetOneToOneInviteState writes the device-local 1-1 invite-send marker
// (FieldOneToOneInviteState) via the local-set path — never enters the
// DAG. Pass "toSend" to flag a pending notification, "" to clear it once
// the coordinator confirms delivery.
func (s *Service) SetOneToOneInviteState(ctx context.Context, spaceId, state string) (object.WriteResult, error) {
	return s.setRowField(ctx, spaceId, FieldOneToOneInviteState, true, func(a *anyenc.Arena) *anyenc.Value {
		return a.NewString(state)
	})
}

// AddInviteNotify queues identity into the device-local direct-add send
// outbox on spaceId's row ($addToSet on FieldInviteNotifyPending; no-op
// when already queued). Local-set path — never enters the DAG.
func (s *Service) AddInviteNotify(ctx context.Context, spaceId, identity string) error {
	if spaceId == "" || identity == "" {
		return nil
	}
	if rec, ok := s.Get(ctx, spaceId); ok {
		for _, id := range rec.InviteNotifyPending {
			if id == identity {
				return nil
			}
		}
	}
	return s.inviteNotifyOp(ctx, spaceId, identity, crdt.OpAddToSet)
}

// ClearInviteNotify removes identity from spaceId's send outbox ($pull)
// once the coordinator confirms delivery — or when the entry is
// permanently undeliverable. Local-set path.
func (s *Service) ClearInviteNotify(ctx context.Context, spaceId, identity string) error {
	if spaceId == "" || identity == "" {
		return nil
	}
	return s.inviteNotifyOp(ctx, spaceId, identity, crdt.OpPull)
}

func (s *Service) inviteNotifyOp(ctx context.Context, spaceId, identity string, op crdt.OpType) error {
	if !s.open.Load() {
		return errors.New("techspace: service not open")
	}
	obj, err := s.indexObj(ctx)
	if err != nil {
		return err
	}
	arena := &anyenc.Arena{}
	change := crdt.Change{
		Dataset:     SpaceIndexDataset,
		DataVersion: HandlerVersion,
		Records: []crdt.RecordChange{
			{Id: spaceId, Ops: []crdt.Op{{Type: op, Path: []string{FieldInviteNotifyPending}, Payload: arena.NewString(identity)}}},
		},
	}
	_, err = obj.LocalSet(ctx, change)
	return err
}

// SetRemoteStatus updates the SYNCED remoteStatus field — account-wide
// state that propagates to every device. Used for account-wide delete
// (status=StatusDeleted); only a re-join leaves it.
func (s *Service) SetRemoteStatus(ctx context.Context, spaceId, status string) (object.WriteResult, error) {
	return s.setRowField(ctx, spaceId, FieldRemoteStatus, false, func(a *anyenc.Arena) *anyenc.Value {
		return a.NewString(status)
	})
}

// SetIssuedInviteKey writes (or clears, with "") the SYNCED custody of
// one issued invite key kind (IssuedKeyMember / IssuedKeyGuest) at
// [issuedInviteKeys, kind] — every device of the issuing account can
// then re-show or revoke the same invite. Per-path so kinds written on
// different devices merge instead of clobbering. Written / cleared by
// the ACL invite mint and revoke paths.
func (s *Service) SetIssuedInviteKey(ctx context.Context, spaceId, kind, encodedKey string) (object.WriteResult, error) {
	if kind != IssuedKeyMember && kind != IssuedKeyGuest {
		return object.WriteResult{}, fmt.Errorf("techspace: unknown issued-key kind %q", kind)
	}
	if !s.open.Load() {
		return object.WriteResult{}, errors.New("techspace: service not open")
	}
	obj, err := s.indexObj(ctx)
	if err != nil {
		return object.WriteResult{}, err
	}
	arena := &anyenc.Arena{}
	op := crdt.Op{Type: crdt.OpUnset, Path: []string{FieldIssuedInviteKeys, kind}}
	if encodedKey != "" {
		op = crdt.Op{Type: crdt.OpSet, Path: op.Path, Payload: arena.NewString(encodedKey)}
	}
	change := crdt.Change{
		Dataset:     SpaceIndexDataset,
		DataVersion: HandlerVersion,
		Records:     []crdt.RecordChange{{Id: spaceId, Ops: []crdt.Op{op}}},
	}
	return obj.LocalWrite(ctx, change)
}

// SetGuestKey updates the SYNCED guest-mode key on an existing row —
// the re-join path after the owner rotated the guest key (JoinGuest
// with a fresh invite). Row creation writes the field via EncodeCreate.
func (s *Service) SetGuestKey(ctx context.Context, spaceId, encodedKey string) (object.WriteResult, error) {
	return s.setRowField(ctx, spaceId, FieldGuestKey, false, func(a *anyenc.Arena) *anyenc.Value {
		return a.NewString(encodedKey)
	})
}

// Get returns the current state of one space-index record. Reads off
// the resident index object's controller; inbound changes are kept
// current by the object's deferred-updater listener (no drain needed).
func (s *Service) Get(ctx context.Context, spaceId string) (SpaceIndexRecord, bool) {
	rec, ok, _ := s.Lookup(ctx, spaceId)
	return rec, ok
}

// Lookup returns one space-index record and distinguishes an absent row
// from an unavailable tech-space store, I/O failure, or cancelled context.
func (s *Service) Lookup(ctx context.Context, spaceId string) (rec SpaceIndexRecord, ok bool, err error) {
	if !s.open.Load() {
		return SpaceIndexRecord{}, false, errors.New("techspace: service not open")
	}
	obj, err := s.indexObj(ctx)
	if err != nil {
		return SpaceIndexRecord{}, false, err
	}
	v, err := obj.Controller().Lookup(ctx, SpaceIndexDataset, spaceId)
	if err != nil || v == nil {
		return SpaceIndexRecord{}, false, err
	}
	return DecodeSpaceIndexRecord(v), true, nil
}

// List returns every live space-index record. Inbound head-sync
// changes are projected live by the resident index object's
// deferred-updater listener, so a plain controller read is current.
// Unavailability (service not open, index object not loadable, a scan
// the context ended) is an error, never an empty list.
func (s *Service) List(ctx context.Context) ([]SpaceIndexRecord, error) {
	if !s.open.Load() {
		return nil, errors.New("techspace: service not open")
	}
	obj, err := s.indexObj(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := obj.Controller().ListRecords(ctx, SpaceIndexDataset)
	if err != nil {
		return nil, err
	}
	out := make([]SpaceIndexRecord, 0, len(rows))
	for _, v := range rows {
		out = append(out, DecodeSpaceIndexRecord(v))
	}
	return out, nil
}

// GetProfile returns the locally-stored profile (the source-of-truth
// the SDK pushes to identityRepo on boot). The second return is true
// when a profile has ever been written; false on a fresh device that
// hasn't seen UpdateMetadata yet.
func (s *Service) GetProfile(ctx context.Context) (ProfileRecord, bool) {
	rec, present, err := s.GetProfileState(ctx)
	return rec, err == nil && present
}

// GetProfileState is GetProfile for callers that must tell a row that
// is absent from a read that failed (a closed service, an index object
// that could not be loaded): the former is final, the latter is
// retried.
func (s *Service) GetProfileState(ctx context.Context) (rec ProfileRecord, present bool, err error) {
	if !s.open.Load() {
		return ProfileRecord{}, false, errors.New("techspace: service not open")
	}
	obj, err := s.indexObj(ctx)
	if err != nil {
		return ProfileRecord{}, false, err
	}
	v, err := obj.Controller().Lookup(ctx, ProfileDataset, ProfileSelfId)
	if err != nil {
		return ProfileRecord{}, false, err
	}
	if v == nil {
		return ProfileRecord{}, false, nil
	}
	return DecodeProfileRecord(v), true, nil
}

// SetProfileMetadata writes the name and description of the profile
// row, leaving the avatar fields to SetProfileIcon: each writer owns
// its fields, so devices editing different parts of the profile
// converge per field instead of the last full-row write winning.
func (s *Service) SetProfileMetadata(ctx context.Context, name, description string) error {
	return s.setProfileFields(ctx, [][2]string{
		{FieldProfileName, name},
		{FieldProfileDescription, description},
	})
}

// SetProfileIcon writes the avatar fields of the profile row: the
// content address and the tech-space file row behind it, both empty
// to clear. The published mark is cleared with them: it names a file,
// and a new avatar has not been pushed yet.
func (s *Service) SetProfileIcon(ctx context.Context, iconCID, iconFileId string) error {
	return s.setProfileFields(ctx, [][2]string{
		{FieldProfileIcon, iconCID},
		{FieldProfileIconFileId, iconFileId},
		{FieldProfileIconPublished, ""},
	})
}

// SetProfileIconPublished records that the reference of the avatar
// file fileId reached identityRepo. Tied to the file: a mark written
// for one avatar never vouches for the next.
func (s *Service) SetProfileIconPublished(ctx context.Context, fileId string) error {
	return s.setProfileFields(ctx, [][2]string{{FieldProfileIconPublished, fileId}})
}

// setProfileFields upserts the profile row with one $set per field.
func (s *Service) setProfileFields(ctx context.Context, fields [][2]string) error {
	if !s.open.Load() {
		return errors.New("techspace: service not open")
	}
	obj, err := s.indexObj(ctx)
	if err != nil {
		return err
	}
	arena := &anyenc.Arena{}
	ops := make([]crdt.Op, 0, len(fields))
	for _, f := range fields {
		ops = append(ops, crdt.Op{Type: crdt.OpSet, Path: []string{f[0]}, Payload: arena.NewString(f[1])})
	}
	change := crdt.Change{
		Dataset:     ProfileDataset,
		DataVersion: ProfileHandlerVersion,
		Records: []crdt.RecordChange{
			{Id: ProfileSelfId, Upsert: true, Ops: ops},
		},
	}
	_, err = obj.LocalWrite(ctx, change)
	return err
}

// GetIdentity returns the full identities-directory record for an
// account identity, or (zero, false) when we've never encountered it.
func (s *Service) GetIdentity(ctx context.Context, identity string) (IdentityRecord, bool) {
	if !s.open.Load() || identity == "" {
		return IdentityRecord{}, false
	}
	obj, err := s.indexObj(ctx)
	if err != nil {
		return IdentityRecord{}, false
	}
	v := obj.Controller().Get(ctx, IdentitiesDataset, identity)
	if v == nil {
		return IdentityRecord{}, false
	}
	return DecodeIdentityRecord(v), true
}

// ListIdentities returns every identities-directory row. Unavailability
// is an error, never an empty list, as for List.
func (s *Service) ListIdentities(ctx context.Context) ([]IdentityRecord, error) {
	if !s.open.Load() {
		return nil, errors.New("techspace: service not open")
	}
	obj, err := s.indexObj(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := obj.Controller().ListRecords(ctx, IdentitiesDataset)
	if err != nil {
		return nil, err
	}
	out := make([]IdentityRecord, 0, len(rows))
	for _, v := range rows {
		out = append(out, DecodeIdentityRecord(v))
	}
	return out, nil
}

// GetIdentityMetaKey returns the cached metadata symkey (string form, per
// space.MarshalSymKey) for a contact identity, or "" + false when this
// account has never received it. Account-scoped and SYNCED, so a key
// learned on any device or in any space is available here.
func (s *Service) GetIdentityMetaKey(ctx context.Context, identity string) (string, bool) {
	rec, ok := s.GetIdentity(ctx, identity)
	if !ok || rec.SymKey == "" {
		return "", false
	}
	return rec.SymKey, true
}

// SetIdentityMetaKey caches a contact's metadata symkey (string form).
// SYNCED (LocalWrite → DAG) so the account's other devices can decrypt
// that contact's profile too. Write-once in practice (the contact's
// deterministic key never changes); a no-op when already stored.
func (s *Service) SetIdentityMetaKey(ctx context.Context, identity, symKey string) error {
	if !s.open.Load() {
		return errors.New("techspace: service not open")
	}
	if identity == "" || symKey == "" {
		return nil
	}
	if cur, ok := s.GetIdentityMetaKey(ctx, identity); ok && cur == symKey {
		return nil
	}
	obj, err := s.indexObj(ctx)
	if err != nil {
		return err
	}
	arena := &anyenc.Arena{}
	change := crdt.Change{
		Dataset:     IdentitiesDataset,
		DataVersion: IdentitiesHandlerVersion,
		Records: []crdt.RecordChange{
			{
				Id:     identity,
				Upsert: true,
				Ops:    []crdt.Op{{Type: crdt.OpSet, Path: []string{FieldIdentitySymKey}, Payload: arena.NewString(symKey)}},
			},
		},
	}
	_, err = obj.LocalWrite(ctx, change)
	return err
}

// SetIdentityProfile caches a contact's resolved identityRepo profile.
// DEVICE-LOCAL (LocalSet → never synced): each device re-resolves from
// the synced symkey + identityRepo. No-op when unchanged.
func (s *Service) SetIdentityProfile(ctx context.Context, identity string, p IdentityProfile) error {
	if !s.open.Load() {
		return errors.New("techspace: service not open")
	}
	if identity == "" {
		return nil
	}
	if rec, ok := s.GetIdentity(ctx, identity); ok && rec.IdentityProfile == p {
		return nil
	}
	obj, err := s.indexObj(ctx)
	if err != nil {
		return err
	}
	arena := &anyenc.Arena{}
	payload := arena.NewObject()
	payload.Set(FieldIdentityName, arena.NewString(p.Name))
	payload.Set(FieldIdentityDescription, arena.NewString(p.Description))
	payload.Set(FieldIdentityIcon, arena.NewString(p.IconCID))
	payload.Set(FieldIdentityIconSpaceId, arena.NewString(p.IconSpaceId))
	payload.Set(FieldIdentityIconKey, arena.NewString(p.IconKey))
	change := crdt.Change{
		Dataset:     IdentitiesDataset,
		DataVersion: IdentitiesHandlerVersion,
		Records: []crdt.RecordChange{
			{Id: identity, Upsert: true, Ops: []crdt.Op{{Type: crdt.OpSet, Payload: payload}}},
		},
	}
	_, err = obj.LocalSet(ctx, change)
	return err
}

// AddIdentitySpace records that we've seen identity in spaceId.
// DEVICE-LOCAL ($addToSet on the spaceIds set). No-op if already present.
func (s *Service) AddIdentitySpace(ctx context.Context, identity, spaceId string) error {
	if identity == "" || spaceId == "" {
		return nil
	}
	if rec, ok := s.GetIdentity(ctx, identity); ok {
		for _, id := range rec.SpaceIds {
			if id == spaceId {
				return nil
			}
		}
	}
	return s.identitySpaceOp(ctx, identity, spaceId, crdt.OpAddToSet)
}

// RemoveIdentitySpace drops spaceId from identity's sightings ($pull).
// DEVICE-LOCAL. Used when a single member leaves a space.
func (s *Service) RemoveIdentitySpace(ctx context.Context, identity, spaceId string) error {
	if identity == "" || spaceId == "" {
		return nil
	}
	return s.identitySpaceOp(ctx, identity, spaceId, crdt.OpPull)
}

func (s *Service) identitySpaceOp(ctx context.Context, identity, spaceId string, op crdt.OpType) error {
	if !s.open.Load() {
		return errors.New("techspace: service not open")
	}
	obj, err := s.indexObj(ctx)
	if err != nil {
		return err
	}
	arena := &anyenc.Arena{}
	change := crdt.Change{
		Dataset:     IdentitiesDataset,
		DataVersion: IdentitiesHandlerVersion,
		Records: []crdt.RecordChange{
			{Id: identity, Upsert: true, Ops: []crdt.Op{{Type: op, Path: []string{FieldIdentitySpaceIds}, Payload: arena.NewString(spaceId)}}},
		},
	}
	_, err = obj.LocalSet(ctx, change)
	return err
}

// RemoveSpaceFromIdentities drops spaceId from every identity's sightings
// — used when the account leaves/offloads a space so spaceIds keeps
// reflecting live memberships. DEVICE-LOCAL.
func (s *Service) RemoveSpaceFromIdentities(ctx context.Context, spaceId string) error {
	if spaceId == "" {
		return nil
	}
	recs, err := s.ListIdentities(ctx)
	if err != nil {
		return err
	}
	var errs error
	for _, rec := range recs {
		if slices.Contains(rec.SpaceIds, spaceId) {
			if rerr := s.RemoveIdentitySpace(ctx, rec.Identity, spaceId); rerr != nil {
				errs = errors.Join(errs, rerr)
			}
		}
	}
	return errs
}

// GetInboxCursor returns the SYNCED account-wide coordinator-inbox read
// position (ObjectID-hex offset), or "" when nothing has been processed
// yet (or the value hasn't synced to this device). Account-scoped: the
// inbox notifier seeds from it so a fresh device skips already-processed
// history.
func (s *Service) GetInboxCursor(ctx context.Context) string {
	if !s.open.Load() {
		return ""
	}
	obj, err := s.indexObj(ctx)
	if err != nil {
		return ""
	}
	return inboxCursorOffset(obj.Controller().Get(ctx, InboxCursorDataset, InboxCursorSelfId))
}

// SetInboxCursor advances the synced inbox read position to offset.
// SYNCED (LocalWrite → enters the DAG, propagates to the account's other
// devices). Monotonic-forward: a no-op when offset is not lexically
// greater than the current value (ObjectID-hex compares in coordinator
// order), so a stale write from a lagging device can't rewind the
// account-wide cursor. Best-effort against the rare concurrent-write race
// — a regression only costs a harmless, deduplicated re-fetch.
func (s *Service) SetInboxCursor(ctx context.Context, offset string) error {
	if !s.open.Load() {
		return errors.New("techspace: service not open")
	}
	if offset == "" || offset <= s.GetInboxCursor(ctx) {
		return nil
	}
	obj, err := s.indexObj(ctx)
	if err != nil {
		return err
	}
	arena := &anyenc.Arena{}
	change := crdt.Change{
		Dataset:     InboxCursorDataset,
		DataVersion: InboxCursorHandlerVersion,
		Records: []crdt.RecordChange{
			{
				Id:     InboxCursorSelfId,
				Upsert: true,
				Ops:    []crdt.Op{{Type: crdt.OpSet, Path: []string{FieldInboxCursorOffset}, Payload: arena.NewString(offset)}},
			},
		},
	}
	_, err = obj.LocalWrite(ctx, change)
	return err
}

// OnSpaceCreated satisfies space.Indexer. Adds a fresh record to the
// space-index dataset with the supplied metadata. The existing
// spaceimpl.Service.Create still calls Add() directly for the eager
// caller-round-trip seed; this method exists for future callers that
// route everything through the Indexer seam.
func (s *Service) OnSpaceCreated(ctx context.Context, spaceId string, meta space.SpaceInfo) error {
	if !s.open.Load() {
		return errors.New("techspace: service not open")
	}
	if spaceId == "" {
		return errors.New("techspace: OnSpaceCreated: empty spaceId")
	}
	if _, ok := s.Get(ctx, spaceId); ok {
		return nil // idempotent — row already exists
	}
	_, err := s.Add(ctx, SpaceIndexRecord{
		Id:           spaceId,
		Type:         meta.Type,
		SpaceType:    meta.SpaceType,
		Name:         meta.Name,
		Description:  meta.Description,
		IconCID:      meta.IconCID,
		LocalStatus:  StatusActive,
		RemoteStatus: StatusActive,
	})
	return err
}

// OnSpaceDeleted satisfies space.Indexer. Flips the row to the synced
// remoteStatus=deleted (account-wide — propagates to every device); the
// record is never physically removed.
func (s *Service) OnSpaceDeleted(ctx context.Context, spaceId string) error {
	if !s.open.Load() {
		return errors.New("techspace: service not open")
	}
	_, err := s.SetRemoteStatus(ctx, spaceId, StatusDeleted)
	return err
}

// OnSpaceMetadataUpdated satisfies space.Indexer. Idempotent
// overwrite of the row's name / description / icon — the mirror
// from the in-space spaceIndex derived object into this device's
// tech-space row. Skipped when:
//
//   - The row is absent (joiner without a tech-space record yet, or
//     a peer that hasn't completed Join).
//   - All three fields already equal what we would write. This is
//     the common case for the initial seed (Service.Create's
//     tsp.Add wrote the row first; the in-space spaceIndex apply
//     then triggers the watcher to re-write the SAME values).
//     Dedup avoids a pointless second CRDT change on the tech-space
//     tree, which would otherwise race with caller-initiated writes
//     like SetLocalStatus on the apply lock.
func (s *Service) OnSpaceMetadataUpdated(ctx context.Context, spaceId string, meta space.SpaceInfo) error {
	if !s.open.Load() {
		return errors.New("techspace: service not open")
	}
	rec, ok := s.Get(ctx, spaceId)
	if !ok {
		return nil
	}
	if rec.Name == meta.Name && rec.Description == meta.Description && rec.IconCID == meta.IconCID && rec.SpaceType == meta.SpaceType {
		return nil
	}
	_, err := s.SetSpaceMetadata(ctx, spaceId, meta.Name, meta.Description, meta.IconCID, meta.SpaceType)
	return err
}

// Compile-time check that the Service satisfies space.Indexer.
var _ space.Indexer = (*Service)(nil)

// Close marks the service inactive and closes the tech space's runtime:
// the commonspace first, then the store (attachment.Close).
func (s *Service) Close(ctx context.Context) error {
	s.open.Store(false)
	if spaceId := s.SpaceId(); spaceId != "" {
		return s.app.EvictSpace(ctx, spaceId)
	}
	return nil
}

var ErrSpaceRegistryUnknown = errors.New("techspace: unknown (spaceId, treeId)")

// attachment is the tech space's part of its runtime: the tech store,
// the resident index object and the CRDT-version loop. It hosts the
// index object, one account-values carrier object per target space and
// the bundle roots; every tech-space tree routes through the store so
// the listener-bound, deferred-updater, cold-restored object is what
// the tree syncer touches.
type attachment struct {
	s *Service
	// reasserting is set once the CRDT-version loop runs.
	reasserting bool
}

// Start derives the single index object through the store and starts
// the CRDT-version loop. Store.Derive computes the deterministic id,
// then runs PutTree (first boot) / BuildTree (subsequent) +
// SetDeferredUpdater + ColdRestore atomically, and keeps the object
// resident so inbound head-sync changes project live via its listener.
func (a *attachment) Start(ctx, _ context.Context) error {
	s := a.s
	obj, err := s.store.Derive(ctx, spaceobjects.DeriveOpts{ChangePayload: []byte(SpaceIndexDeriveSeed)})
	if err != nil {
		return fmt.Errorf("techspace: derive index object: %w", err)
	}
	s.indexId = obj.Id()
	a.reasserting = true
	go s.runCRDTVersionReassert()
	return nil
}

// Close stops the CRDT-version loop and closes the store (the resident
// object and the subscribe engine with it).
func (a *attachment) Close(bool) error {
	s := a.s
	s.open.Store(false)
	s.crdtVersionCancel()
	_ = s.crdtVersionMB.Close()
	if a.reasserting {
		<-s.crdtVersionDone
	}
	return s.store.Close()
}

// GetTree resolves any tech-space tree via the Store. The Store
// returns the listener-bound, deferred-updater, cold-restored object
// (reloading it if ocache evicted), so the synctree's
// AddRawChangesFromPeer path fires Update → replayLocked and inbound
// changes project live — for the index object AND the account-values
// carriers: restricting this to the index id would silently skip
// carrier trees in every headsync round.
//
// Accepting arbitrary tree ids is safe: the tech space is owner-only —
// every tree in it is this account's, and the Store registers the
// full handler set (built-ins + system datasets) on every controller.
// An id any-sync can't resolve fails inside Store.Get and
// the syncer skips it.
func (a *attachment) GetTree(ctx context.Context, treeId string) (objecttree.ObjectTree, error) {
	obj, err := a.s.store.Get(ctx, treeId)
	if err != nil {
		return nil, err
	}
	tree := obj.Tree()
	if tree == nil {
		return nil, fmt.Errorf("techspace: tree %s not bound", treeId)
	}
	return tree, nil
}

// HasTree reports whether the tech space already stores treeId.
func (a *attachment) HasTree(ctx context.Context, treeId string) (bool, error) {
	return a.s.store.HasTree(ctx, treeId)
}

// PutTree binds a remote-delivered tech-space tree payload — a carrier
// created by another of the account's devices that this device hasn't
// derived yet. (The index object is always derived locally at Start, so
// it never arrives this way, but accepting it is harmless: Derive and
// PutTree converge on the same deterministic tree.)
func (a *attachment) PutTree(ctx context.Context, payload treestorage.TreeStorageCreatePayload) error {
	_, err := a.s.store.PutTreeFromPayload(ctx, payload)
	return err
}

// MarkTreeDeleted is the soft-delete hook fired when the settings tree
// announces a deletion — for the tech space that means a carrier
// object dropped by another of the account's devices: drop the cached
// object so reads/mirrors stop touching it; the storage delete follows
// via DeleteTree. Dropping the index object would merely force a
// reload on next use.
func (a *attachment) MarkTreeDeleted(_ context.Context, treeId string) error {
	a.s.store.Drop(treeId)
	return nil
}

// DeleteTree handles the deletion-manager's per-tree cleanup — fired
// for carrier objects dropped on space leave/delete. The index tree is
// refused: it is the account's space list — storage-deleting it is
// unrecoverable locally (the deterministic re-derive hits the
// deleted-storage mark) and no SDK path ever legitimately requests it.
func (a *attachment) DeleteTree(ctx context.Context, treeId string) error {
	if treeId == a.s.indexId {
		return fmt.Errorf("techspace: refusing to delete the index tree")
	}
	return a.s.store.DeleteTree(ctx, treeId)
}

// ShouldPullTree pulls every tech-space tree: selective sync does not
// apply to it.
func (a *attachment) ShouldPullTree(context.Context, string, *treechangeproto.RawTreeChangeWithId, []string) bool {
	return true
}

// PullFirst names no tree: the tech space syncs in diff order.
func (a *attachment) PullFirst(context.Context) []string { return nil }

// PullFirstTypes is nil: the tech space syncs one tree at a time.
func (a *attachment) PullFirstTypes() []string { return nil }

// ReleaseTree keeps tech trees cached until their TTL.
func (a *attachment) ReleaseTree(string) {}
