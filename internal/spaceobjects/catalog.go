package spaceobjects

// Runtime dataset catalog: the store-level snapshot of every dataset a
// type declares inside its parts, compiled from type objects'
// `datasets` records.
//
// Built once at store open (one indexed pass over the shared objects
// collection's `__type__` rows + one compile per type object) and
// refreshed by refreshType and refreshBundleCatalog — never on
// controller construction, which happens on every object load and must
// stay free of storage scans. Readers take
// the copy-on-write snapshot through one atomic load.
//
// Two kinds of entry come out of a compile. A NAMESPACED dataset
// (`<typeId>_<key>`) gets its own registration — the generic schema
// handler for `records`, the module's factory for anything else — and
// is owned by exactly one type. A CANONICAL dataset is keyed by its
// module's canonical collection, which every controller registers
// statically; the catalog only records which types own it.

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
	"github.com/anyproto/any-store/v2/query"
	"go.uber.org/zap"

	"github.com/anyproto/any-sync-sdk/handler"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/schema"
	"github.com/anyproto/any-sync-sdk/internal/types"
	anytype "github.com/anyproto/any-sync-sdk/internal/types/any"
	collectiontype "github.com/anyproto/any-sync-sdk/internal/types/collection"
	"github.com/anyproto/any-sync-sdk/internal/types/spaceindex"
	typetype "github.com/anyproto/any-sync-sdk/internal/types/type"
)

// LiveTypeRowsFilter selects live type objects (`any.type ==
// "__type__"`) from the per-space objects collection;
// LiveCollectionRowsFilter the live collection objects. Built once
// with the typed query package; shared with the API listings so the
// marker/tombstone condition has a single definition.
var (
	LiveTypeRowsFilter       = liveMarkerRowsFilter(typetype.MetaTypeMarker)
	LiveCollectionRowsFilter = liveMarkerRowsFilter(collectiontype.MetaMarker)
)

func liveMarkerRowsFilter(marker string) query.Filter {
	a := &anyenc.Arena{}
	return query.And{
		query.Key{Path: []string{anytype.TypeId, anytype.FieldType}, Filter: query.NewCompValue(query.CompOpEq, a.NewString(marker))},
		query.Key{Path: []string{"_deletedAt"}, Filter: query.Not{Filter: query.Exists{}}},
	}
}

// catalogSnapshot is the immutable resolved catalog.
type catalogSnapshot struct {
	// byName holds the namespaced datasets by collection name. Invalid
	// definitions never enter; namespaced names cannot collide across
	// types by construction.
	byName map[string]types.CompiledDataset
	// byType holds every compiled type, invalid entries included, for
	// the management reads and the purge paths.
	byType map[string]*types.CompiledType
	// regs holds one pre-built registration per byName entry — the
	// generic schema handler for records, a module instance otherwise.
	// Handlers are read-only after construction, so sharing them across
	// controllers is safe.
	regs map[string]crdt.HandlerReg
	// canonicalOwners maps a module's canonical collection to the types
	// declaring it; moduleOwners maps a module name to the types
	// declaring any dataset of it (canonical or namespaced).
	canonicalOwners map[string]map[string]struct{}
	moduleOwners    map[string]map[string]struct{}
	// moduleOf maps a namespaced collection to its module.
	moduleOf map[string]string
	// xkeyByType and bundleByType cache type handles for runtime version overrides.
	xkeyByType   map[string]string
	bundleByType map[string]string
}

var emptyCatalogSnapshot = &catalogSnapshot{}

// runtimeCatalog holds the snapshot pointer; mu serializes rebuilders
// (refreshType reads, clones + swaps under it), readers are lock-free.
type runtimeCatalog struct {
	snap atomic.Pointer[catalogSnapshot]
	// replayed holds what the rebuild of a frozen type has compiled so
	// far. Only the type's own changes are gated by it.
	replayed map[string]*types.CompiledType
	mu       sync.Mutex
}

func newRuntimeCatalog() *runtimeCatalog {
	c := &runtimeCatalog{}
	c.snap.Store(emptyCatalogSnapshot)
	return c
}

// snapshot returns the current catalog — one atomic load, hot-path safe.
func (c *runtimeCatalog) snapshot() *catalogSnapshot {
	if c == nil {
		return emptyCatalogSnapshot
	}
	return c.snap.Load()
}

// lookup resolves a namespaced runtime dataset by collection name.
func (c *runtimeCatalog) lookup(name string) (types.CompiledDataset, bool) {
	ds, ok := c.snapshot().byName[name]
	return ds, ok
}

func (c *runtimeCatalog) setReplayed(typeId string, compiled *types.CompiledType) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.setReplayedLocked(typeId, compiled)
}

func (c *runtimeCatalog) setReplayedLocked(typeId string, compiled *types.CompiledType) {
	if compiled == nil {
		delete(c.replayed, typeId)
		return
	}
	if c.replayed == nil {
		c.replayed = make(map[string]*types.CompiledType)
	}
	c.replayed[typeId] = compiled
}

func (c *runtimeCatalog) replayedDataset(typeId, name string) (ds types.CompiledDataset, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ct := c.replayed[typeId]
	if ct == nil {
		return ds, false
	}
	i := slices.IndexFunc(ct.Datasets, func(d types.CompiledDataset) bool { return d.Name == name })
	if i < 0 || ct.Datasets[i].Invalid {
		return ds, false
	}
	return ct.Datasets[i], true
}

// initCatalog builds the full snapshot at store open. Failures degrade
// to an empty catalog (the drainer/refresh path repairs it as defs
// apply) — a store must open even when the objects collection doesn't
// exist yet (fresh space).
func (s *Store) initCatalog(ctx context.Context) {
	if s.catalog == nil {
		return
	}
	// Registered types' static declarations are constants: they own
	// their collections before — and whether or not — the type scan
	// below succeeds.
	s.catalog.mu.Lock()
	s.catalog.snap.Store(s.resolveCatalog(map[string]*types.CompiledType{}))
	s.catalog.mu.Unlock()
	if s.db == nil {
		return
	}
	typeIds, xkeys, err := s.catalogTypes(ctx)
	if err != nil {
		storeLog.Warn("catalog: initial type scan failed", zap.Error(err))
		return
	}
	byType := make(map[string]*types.CompiledType, len(typeIds))
	for _, typeId := range typeIds {
		compiled, cerr := types.CompileTypeParts(ctx, s.db, typeId, s.moduleInfos)
		if cerr != nil {
			storeLog.Warn("catalog: compile failed", zap.String("typeId", typeId), zap.Error(cerr))
			continue
		}
		if compiled != nil && len(compiled.Datasets) > 0 {
			byType[typeId] = compiled
		}
	}
	bundles := s.readBundleTypes(ctx)
	s.catalog.mu.Lock()
	defer s.catalog.mu.Unlock()
	s.catalog.snap.Store(s.resolveCatalogWithMeta(byType, xkeys, bundles))
}

// catalogHasType reports whether the runtime catalog currently carries
// datasets for typeId — one lock-free snapshot load. The purge paths
// use it to skip per-object catalog rebuilds for ordinary objects.
func (s *Store) catalogHasType(typeId string) bool {
	if s.catalog == nil || typeId == "" {
		return false
	}
	snap := s.catalog.snap.Load()
	if snap == nil {
		return false
	}
	_, ok := snap.byType[typeId]
	return ok
}

// refreshType recompiles one type object's defs and swaps the snapshot;
// it reports false when the compile failed or ctx ended. Reads
// committed collections via the DB directly — never through the object
// cache (deadlock: afterApply may run inside a LoadFunc, see
// postValueFor). The read and the swap are one section of the catalog
// lock: the apply path and the drain may refresh one type at once, and
// the snapshot must keep the compile that read last. A type that is
// being rebuilt keeps its entry: its collections hold a replay in
// progress, which gates only the type's own changes.
func (s *Store) refreshType(ctx context.Context, typeId string) (ok bool) {
	if s.catalog == nil || typeId == "" {
		return true
	}
	s.catalog.mu.Lock()
	compiled, err := types.CompileTypeParts(ctx, s.db, typeId, s.moduleInfos)
	if err != nil {
		s.catalog.mu.Unlock()
		storeLog.Warn("catalog: refresh compile failed", zap.String("typeId", typeId), zap.Error(err))
		return false
	}
	xkey := s.readTypeXKey(ctx, typeId)
	bundles := s.readBundleTypes(ctx)
	// Checked after every read: a freeze that follows them wipes nothing they saw.
	if s.reg.IsFrozen(typeId) {
		if compiled == nil {
			compiled = &types.CompiledType{}
		}
		s.catalog.setReplayedLocked(typeId, compiled)
		s.catalog.mu.Unlock()
		return true
	}
	// Both reads answer an ended ctx with nothing.
	if ctx.Err() != nil {
		s.catalog.mu.Unlock()
		return false
	}
	prev := s.catalog.snap.Load()
	byType := make(map[string]*types.CompiledType, len(prev.byType)+1)
	maps.Copy(byType, prev.byType)
	xkeys := make(map[string]string, len(prev.xkeyByType)+1)
	maps.Copy(xkeys, prev.xkeyByType)
	if compiled == nil || len(compiled.Datasets) == 0 {
		delete(byType, typeId)
		delete(xkeys, typeId)
	} else {
		byType[typeId] = compiled
		if xkey != "" {
			xkeys[typeId] = xkey
		} else {
			delete(xkeys, typeId)
		}
	}
	s.catalog.snap.Store(s.resolveCatalogWithMeta(byType, xkeys, bundles))
	s.catalog.mu.Unlock()
	// A shared dataset's declared indexes follow the catalog. A no-op
	// for a type whose replay holds the worker (holdIndexSync).
	s.kickIndexSync()
	return true
}

// resolveCatalog folds per-type compiles into the resolved snapshot:
// invalid definitions never register; a canonical dataset only adds
// its type to that collection's owner set; a namespaced dataset
// gets its registration built from the module (or the generic schema
// handler for records).
func (s *Store) resolveCatalog(byType map[string]*types.CompiledType) *catalogSnapshot {
	return s.resolveCatalogWithMeta(byType, nil, nil)
}

func (s *Store) resolveCatalogWithMeta(byType map[string]*types.CompiledType, xkeyByType, bundleByType map[string]string) *catalogSnapshot {
	snap := &catalogSnapshot{
		byName:          map[string]types.CompiledDataset{},
		byType:          byType,
		regs:            map[string]crdt.HandlerReg{},
		canonicalOwners: map[string]map[string]struct{}{},
		moduleOwners:    map[string]map[string]struct{}{},
		moduleOf:        map[string]string{},
		xkeyByType:      xkeyByType,
		bundleByType:    bundleByType,
	}
	own := func(set map[string]map[string]struct{}, key, typeId string) {
		m := set[key]
		if m == nil {
			m = map[string]struct{}{}
			set[key] = m
		}
		m[typeId] = struct{}{}
	}
	// Registered types' static module declarations are owners on every
	// snapshot. Copied in, never aliased: a runtime fold mutates the
	// per-key sets.
	for coll, set := range s.staticCanonicalOwners {
		for typeId := range set {
			own(snap.canonicalOwners, coll, typeId)
		}
	}
	for module, set := range s.staticModuleOwners {
		for typeId := range set {
			own(snap.moduleOwners, module, typeId)
		}
	}
	for _, ct := range byType {
		for _, ds := range ct.Datasets {
			if ds.Invalid {
				continue
			}
			if ds.Canonical {
				if _, static := s.dataVersions[ds.Name]; !static {
					// A canonical the store does not register is a module
					// the config lacks.
					storeLog.Warn("catalog: canonical dataset of an unregistered module",
						zap.String("collection", ds.Name), zap.String("typeId", ds.TypeId))
					continue
				}
				own(snap.canonicalOwners, ds.Name, ds.TypeId)
				own(snap.moduleOwners, ds.Module, ds.TypeId)
				continue
			}
			if _, static := s.dataVersions[ds.Name]; static {
				storeLog.Warn("catalog: dataset name shadowed by static catalog",
					zap.String("name", ds.Name), zap.String("typeId", ds.TypeId))
				continue
			}
			reg, err := s.instanceRegWithMeta(ds, typeVersionMeta{
				xkey:     xkeyByType[ds.TypeId],
				bundleId: bundleByType[ds.TypeId],
			})
			if err != nil {
				// A compiled (valid) declaration is also constructible;
				// failure means catalog-layer drift — drop the dataset
				// rather than wedge every object load.
				storeLog.Warn("catalog: registration construction failed",
					zap.String("dataset", ds.Name), zap.Error(err))
				continue
			}
			snap.byName[ds.Name] = ds
			snap.regs[ds.Name] = reg
			snap.moduleOf[ds.Name] = ds.Module
			own(snap.moduleOwners, ds.Module, ds.TypeId)
		}
	}
	return snap
}

type typeVersionMeta struct {
	xkey     string
	bundleId string
}

// instanceReg builds the registration for one namespaced dataset: the
// generic schema handler over the compiled declaration for records, the
// module's factory output for a module instance.
func (s *Store) instanceReg(ds types.CompiledDataset) (crdt.HandlerReg, error) {
	return s.instanceRegWithMeta(ds, typeVersionMeta{})
}

func (s *Store) instanceRegWithMeta(ds types.CompiledDataset, meta typeVersionMeta) (reg crdt.HandlerReg, err error) {
	if ds.Module == types.RecordsModule {
		sh, shErr := crdt.NewSchemaHandler(ds.Schema)
		if shErr != nil {
			return crdt.HandlerReg{}, shErr
		}
		reg = crdt.HandlerReg{
			Name:        ds.Name,
			Handler:     sh,
			Schema:      ds.Schema,
			SchemaRev:   ds.SchemaRev,
			SkipHistory: ds.SkipHistory,
			Version:     crdt.SchemaHandlerVersion,
			Keyed:       ds.Shared,
		}
		layout := 0
		if ds.Shared {
			layout |= sharedLayoutVersion
		}
		if ds.Schema.Dynamic {
			layout |= dynamicAdditiveVersion
		}
		consumer := layout
		if override := s.runtimeDatasetVersion(ds, meta); override >= 2 {
			consumer |= (override - 1) << runtimeConsumerShift
		}
		if consumer != 0 {
			reg.Version = crdt.ComposeVersion(crdt.SchemaHandlerVersion, consumer)
		}
		if !ds.Shared {
			reg.Indexes = ds.StoreIndexes()
			reg.PruneIndexPrefix = schema.IndexStorePrefix
		}
		return reg, nil
	}
	m, ok := s.modules[ds.Module]
	if !ok {
		return crdt.HandlerReg{}, errors.New("module not registered: " + ds.Module)
	}
	reg, err = moduleReg(m, handler.ModuleInstance{
		TypeId: ds.TypeId, Key: ds.Key, Collection: ds.Name,
	})
	if err != nil {
		return crdt.HandlerReg{}, err
	}
	if override := s.runtimeDatasetVersion(ds, meta); override >= 2 {
		base := crdt.NormalizedVersion(m.HandlerVersion)
		if _, schemaBacked := reg.Handler.(*crdt.SchemaHandler); schemaBacked {
			consumer := (override-1)*runtimeModuleSpan + base
			reg.Version = crdt.ComposeVersion(crdt.SchemaHandlerVersion, consumer)
		} else {
			reg.Version = crdt.ComposeVersion(base, (override-1)<<runtimeConsumerShift)
		}
	}
	reg.SchemaRev = ds.SchemaRev
	return reg, nil
}

const (
	// sharedLayoutVersion marks a runtime dataset stored in a per-space keyed collection.
	sharedLayoutVersion = 1
	// dynamicAdditiveVersion marks a runtime dataset whose additive fields pass through free keyspace.
	dynamicAdditiveVersion = 2
	// runtimeConsumerShift shifts Config.DatasetVersions overrides above the 4-bit layout mask.
	runtimeConsumerShift = 4
	// runtimeModuleSpan packs a module's HandlerVersion (1..999) below DatasetVersions overrides in decimal.
	runtimeModuleSpan = 1_000
)

// runtimeDatasetVersion resolves the highest-precedence Config.DatasetVersions override for ds.
func (s *Store) runtimeDatasetVersion(ds types.CompiledDataset, meta typeVersionMeta) int {
	if len(s.datasetVersions) == 0 {
		return 0
	}
	if v, ok := s.datasetVersions[ds.Name]; ok {
		return v
	}
	for _, handle := range [2]string{meta.bundleId, meta.xkey} {
		if handle == "" {
			continue
		}
		if v, ok := s.datasetVersions[handle+":"+ds.Key]; ok {
			return v
		}
		if v, ok := s.datasetVersions[handle]; ok {
			return v
		}
	}
	return s.datasetVersions[ds.Key]
}

// moduleReg instantiates a module for one collection and turns the
// returned dataset into a controller registration. A nil Handler gets
// the generic schema handler over the module's schema.
func moduleReg(m handler.Module, inst handler.ModuleInstance) (crdt.HandlerReg, error) {
	d := m.New(inst)
	if d.FormatVersion < 0 {
		return crdt.HandlerReg{}, fmt.Errorf("negative FormatVersion %d", d.FormatVersion)
	}
	h := d.Handler
	version := crdt.NormalizedVersion(m.HandlerVersion)
	if h == nil {
		sh, err := crdt.NewSchemaHandler(datasetSchema(d))
		if err != nil {
			return crdt.HandlerReg{}, err
		}
		h = sh
		version = crdt.ComposeVersion(crdt.SchemaHandlerVersion, version)
	}
	formatVer := m.FormatVersion
	if d.FormatVersion > formatVer {
		formatVer = d.FormatVersion
	}
	return crdt.HandlerReg{
		Name:                  inst.Collection,
		Handler:               h,
		Indexes:               d.Indexes,
		Schema:                datasetSchema(d),
		Version:               version,
		FormatVersion:         formatVer,
		NormalizeChange:       d.NormalizeChange,
		FinalizeRecord:        d.FinalizeRecord,
		ReadTracking:          d.ReadTracking,
		SkipHistory:           d.SkipHistory,
		DisableFilteredReplay: d.DisableFilteredReplay,
	}, nil
}

// sortedCatalogNames returns the snapshot's namespaced collection
// names in stable order so controller reg sets are deterministic across
// loads.
func sortedCatalogNames(snap *catalogSnapshot) []string {
	return slices.Sorted(maps.Keys(snap.byName))
}

// sortedOwners returns an owner set as a sorted slice.
func sortedOwners(set map[string]struct{}) []string {
	return slices.Sorted(maps.Keys(set))
}

// catalogTypeIds scans the shared objects collection for live type
// objects. Missing collection (fresh space) → no types.
func (s *Store) catalogTypeIds(ctx context.Context) ([]string, error) {
	ids, _, err := s.catalogTypes(ctx)
	return ids, err
}

func (s *Store) catalogTypes(ctx context.Context) (ids []string, xkeys map[string]string, err error) {
	coll, err := s.db.OpenCollection(ctx, s.spaceId+"_"+SpaceObjectsCollection)
	if err != nil {
		if errors.Is(err, anystore.ErrCollectionNotFound) {
			return nil, nil, nil
		}
		return nil, nil, err
	}
	iter, err := coll.Find(LiveTypeRowsFilter).Iter(ctx)
	if err != nil {
		return nil, nil, err
	}
	defer iter.Close()
	xkeys = make(map[string]string)
	for iter.Next() {
		doc, derr := iter.Doc()
		if derr != nil {
			return nil, nil, derr
		}
		if v := doc.Value(); v != nil {
			if id := v.GetString("id"); id != "" {
				ids = append(ids, id)
				if xk := v.GetString(typetype.TypeId, typetype.FieldXKeyProp); xk != "" {
					xkeys[id] = xk
				}
			}
		}
	}
	return ids, xkeys, iter.Err()
}

func (s *Store) readTypeXKey(ctx context.Context, typeId string) string {
	if s.db == nil || typeId == "" {
		return ""
	}
	coll, err := s.db.OpenCollection(ctx, s.spaceId+"_"+SpaceObjectsCollection)
	if err != nil {
		return ""
	}
	doc, err := coll.FindId(ctx, typeId)
	if err != nil {
		return ""
	}
	return doc.Value().GetString(typetype.TypeId, typetype.FieldXKeyProp)
}

func (s *Store) readBundleTypes(ctx context.Context) map[string]string {
	if len(s.datasetVersions) == 0 || s.db == nil || s.bundleIndexId == "" {
		return nil
	}
	var out map[string]string
	_, err := s.ReadObjectCollection(ctx, s.bundleIndexId, spaceindex.BundlesDataset, func(coll anystore.Collection) error {
		out = make(map[string]string)
		iter, err := coll.Find(nil).Iter(ctx)
		if err != nil {
			return err
		}
		defer iter.Close()
		for iter.Next() {
			doc, err := iter.Doc()
			if err != nil {
				return err
			}
			v := doc.Value()
			bundleId := v.GetString(crdt.IdField)
			if bundleId == "" {
				continue
			}
			if rootId := v.GetString(spaceindex.FieldBundleRootId); rootId != "" {
				out[rootId] = bundleId
			}
			for _, r := range v.GetArray(spaceindex.FieldBundleRoots) {
				if rid := r.GetString(); rid != "" {
					if _, exists := out[rid]; !exists {
						out[rid] = bundleId
					}
				}
			}
		}
		return iter.Err()
	})
	if err != nil {
		storeLog.Warn("bundle types: read", zap.String("spaceId", s.spaceId), zap.Error(err))
	}
	return out
}

func (s *Store) refreshBundleCatalog(ctx context.Context) {
	if s.catalog == nil || len(s.datasetVersions) == 0 {
		return
	}
	bundles := s.readBundleTypes(ctx)
	s.catalog.mu.Lock()
	prev := s.catalog.snap.Load()
	s.catalog.snap.Store(s.resolveCatalogWithMeta(prev.byType, prev.xkeyByType, bundles))
	s.catalog.mu.Unlock()
}
