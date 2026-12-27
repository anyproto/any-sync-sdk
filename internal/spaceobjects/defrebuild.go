package spaceobjects

// A definition object is rebuilt like any other. Other objects read its
// collections on every apply, so until the rebuild ends the registry
// serves the definitions captured before the wipe and the catalog keeps
// the type's compiled datasets. The space row lists the rebuilds in
// flight: one cut by a restart has no captured view.

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	anystore "github.com/anyproto/any-store/v2"
	"go.uber.org/zap"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/types"
	typetype "github.com/anyproto/any-sync-sdk/internal/types/type"
)

var definitionDatasets = [...]string{typetype.DatasetPropertyDefs, typetype.ShortIdsDataset, typetype.DatasetDefs}

// definitionRebuild says what a rebuild of one object owes its readers.
type definitionRebuild struct {
	// holdsDefs: the object has definition collections or catalog
	// datasets, which the registry freezes.
	holdsDefs bool
	// listed: the rebuild is recorded on the space row.
	listed bool
}

func (s *Store) definitionRebuildOf(ctx context.Context, objectId string) (d definitionRebuild, err error) {
	d.holdsDefs = s.catalogHasType(objectId)
	for i := 0; i < len(definitionDatasets) && !d.holdsDefs && s.db != nil; i++ {
		d.holdsDefs, err = crdt.ReadCollection(ctx, s.db, objectId+"_"+definitionDatasets[i], func(anystore.Collection) error { return nil })
		if err != nil {
			return d, err
		}
	}
	d.listed = d.holdsDefs || s.CollectionParent(objectId) != "" || (objectId != "" && objectId == s.bundleIndexId)
	return d, nil
}

// rewindInTx returns what a rebuild's rewind transaction does next to the
// rewind itself: it drops the object's parked changes and lists a
// definition object as rebuilding.
func (s *Store) rewindInTx(ctx context.Context, objectId string, d definitionRebuild) (rw crdt.ReindexRewind, err error) {
	baseline := s.readState != nil
	rw.Baseline = baseline
	parked, err := s.hasDetachedForObject(ctx, objectId)
	if err != nil {
		return rw, err
	}
	if parked {
		detColl, derr := s.detachedIfExists(ctx)
		if derr != nil {
			return rw, derr
		}
		rw.Unpark = func(txCtx context.Context) ([]string, error) {
			if !baseline {
				return nil, s.unparkObjectInColl(txCtx, detColl, objectId)
			}
			return s.unparkForBaseline(txCtx, detColl, objectId)
		}
	} else {
		// An entry with no stored row is of a park that did not commit.
		s.parkedAhead.removed(objectId)
	}
	if d.listed && !s.definitionRebuilding(objectId) {
		metaColl, merr := s.metaCollection(ctx)
		if merr != nil {
			return rw, merr
		}
		rw.InTx = func(txCtx context.Context) error {
			return crdt.AddRebuildingDefinition(txCtx, metaColl, s.spaceId, objectId)
		}
	}
	return rw, nil
}

func (s *Store) definitionRebuilding(objectId string) bool {
	if s.defRebuildCount.Load() == 0 {
		return false
	}
	s.defRebuildMu.Lock()
	defer s.defRebuildMu.Unlock()
	_, ok := s.defRebuilds[objectId]
	return ok
}

// cutDefinition reports a rebuild of objectId running now with no frozen
// view: its collections hold a replay in progress, and its definitions
// wake no drain pass until it finishes.
func (s *Store) cutDefinition(objectId string) bool {
	return s.Rebuilding(objectId) && s.definitionRebuilding(objectId) && !s.reg.IsFrozen(objectId)
}

func (s *Store) setDefinitionRebuilding(objectId string) {
	s.defRebuildMu.Lock()
	if s.defRebuilds == nil {
		s.defRebuilds = make(map[string]struct{})
	}
	if _, listed := s.defRebuilds[objectId]; !listed {
		s.defRebuilds[objectId] = struct{}{}
		s.defRebuildCount.Add(1)
	}
	s.defRebuildMu.Unlock()
}

func (s *Store) rebuildingDefinitions() []string {
	if s.defRebuildCount.Load() == 0 {
		return nil
	}
	s.defRebuildMu.Lock()
	defer s.defRebuildMu.Unlock()
	return slices.Sorted(maps.Keys(s.defRebuilds))
}

// freezeDefinition captures what objectId's collections define, before a
// rebuild wipes them. An object already frozen keeps the view it has.
func (s *Store) freezeDefinition(ctx context.Context, objectId string) error {
	if s.reg.IsFrozen(objectId) {
		return nil
	}
	parts, err := types.CompileTypeParts(ctx, s.db, objectId, s.moduleInfos)
	if err != nil {
		return err
	}
	// The catalog entry the freeze keeps matches the definitions the registry captures.
	if !s.refreshType(ctx, objectId) {
		return fmt.Errorf("spaceobjects: catalog refresh of %s failed", objectId)
	}
	if err = s.reg.Freeze(ctx, objectId); err != nil {
		return err
	}
	s.defRebuildMu.Lock()
	if s.frozenParts == nil {
		s.frozenParts = make(map[string]*types.CompiledType)
	}
	s.frozenParts[objectId] = parts
	s.defRebuildMu.Unlock()
	return nil
}

func (s *Store) frozenPartsOf(objectId string) (parts *types.CompiledType, frozen bool) {
	if !s.reg.IsFrozen(objectId) {
		return nil, false
	}
	s.defRebuildMu.Lock()
	defer s.defRebuildMu.Unlock()
	parts, frozen = s.frozenParts[objectId]
	return parts, frozen
}

func (s *Store) unfreezeDefinition(objectId string) bool {
	s.defRebuildMu.Lock()
	delete(s.frozenParts, objectId)
	s.defRebuildMu.Unlock()
	if s.catalog != nil {
		s.catalog.setReplayed(objectId, nil)
	}
	return s.reg.Unfreeze(objectId)
}

// forgetDefinitionRebuild ends objectId's frozen view and its listing in
// memory, and reports whether it had either.
func (s *Store) forgetDefinitionRebuild(objectId string) bool {
	s.defRebuildMu.Lock()
	_, listed := s.defRebuilds[objectId]
	if listed {
		delete(s.defRebuilds, objectId)
		s.defRebuildCount.Add(-1)
	}
	s.defRebuildMu.Unlock()
	return s.unfreezeDefinition(objectId) || listed
}

// finishDefinitionRebuild lets readers back onto the rebuilt collections:
// the catalog recompiles the type before the drainer replays what parked
// for it.
func (s *Store) finishDefinitionRebuild(ctx context.Context, objectId string) {
	if !s.forgetDefinitionRebuild(objectId) {
		return
	}
	// The versions are stamped: no later load repeats this refresh.
	s.refreshType(context.WithoutCancel(ctx), objectId)
	s.releaseIndexSync(objectId)
	s.drainer.Notify(types.DataVersionPair{TypeId: objectId})
}

// gateStaleFor is controllerStaleFor for the apply gate. The catalog keeps
// a frozen type's old datasets, so the type's change to one of its own
// is held against the definitions its rebuild has replayed.
func (s *Store) gateStaleFor(ctrl *crdt.Controller, dataset string) bool {
	if ctrl == nil {
		return false
	}
	objectId := ctrl.ObjectId()
	if len(dataset) <= len(objectId) || dataset[len(objectId)] != '_' ||
		!strings.HasPrefix(dataset, objectId) || !s.reg.IsFrozen(objectId) {
		return s.controllerStaleFor(ctrl, dataset)
	}
	ds, ok := s.catalog.replayedDataset(objectId, dataset)
	return !ok || !ctrl.HasDataset(dataset) || ctrl.DatasetSchemaRev(dataset) != ds.SchemaRev
}

// finishCutDefinition finishes the rebuild of typeId that an earlier run
// cut off, before objectId reads its definitions: they are wiped and have
// no frozen view. A listed definition object never waits for another one.
func (s *Store) finishCutDefinition(ctx context.Context, objectId, typeId string) error {
	if objectId == typeId || s.defRebuildCount.Load() == 0 {
		return nil
	}
	s.defRebuildMu.Lock()
	_, cut := s.defRebuilds[typeId]
	_, listed := s.defRebuilds[objectId]
	s.defRebuildMu.Unlock()
	if !cut || listed || s.reg.IsFrozen(typeId) {
		return nil
	}
	if _, err := s.Get(ctx, typeId); err != nil && !treeDeleted(err) {
		return fmt.Errorf("spaceobjects: definitions of %s: %w", typeId, err)
	}
	return nil
}

// loadDefinitionRebuilds reads the rebuilds a previous run left in flight
// and keeps the index worker off them until they finish.
func (s *Store) loadDefinitionRebuilds(ctx context.Context) {
	if s.db == nil {
		return
	}
	var ids []string
	_, err := crdt.ReadCollection(ctx, s.db, crdt.MetaCollectionName, func(coll anystore.Collection) (rerr error) {
		ids, rerr = crdt.LoadRebuildingDefinitions(ctx, coll, s.spaceId)
		return rerr
	})
	if err != nil {
		storeLog.Warn("definitions: read rebuilds in flight", zap.String("spaceId", s.spaceId), zap.Error(err))
		return
	}
	for _, id := range ids {
		s.setDefinitionRebuilding(id)
		s.holdIndexSync(id)
	}
}

// ResumePendingDefinitions finishes the definition rebuilds a previous run
// left in flight, before anything else loads an object. One that cannot
// finish stays listed: the sweep takes it first.
func (s *Store) ResumePendingDefinitions(ctx context.Context) {
	if s == nil {
		return
	}
	for _, id := range s.rebuildingDefinitions() {
		obj, err := s.Get(ctx, id)
		settled := err == nil && !obj.Controller().ReindexPending()
		if err != nil {
			if deleted, _ := s.TreeDeleted(ctx, id); deleted || treeDeleted(err) {
				settled = true
			} else {
				storeLog.Warn("definitions: resume rebuild", zap.String("objectId", id), zap.Error(err))
			}
		}
		if settled {
			s.settleDefinitionRebuild(ctx, id)
		}
	}
}

// settleDefinitionRebuild unlists a rebuild that needs no further replay
// here: another run finished it, or the object is deleted.
func (s *Store) settleDefinitionRebuild(ctx context.Context, objectId string) {
	if !s.definitionRebuilding(objectId) {
		return
	}
	metaColl, err := s.metaCollection(ctx)
	if err == nil {
		err = crdt.RemoveRebuildingDefinition(ctx, metaColl, s.spaceId, objectId)
	}
	if err != nil {
		storeLog.Warn("definitions: unlist rebuild", zap.String("objectId", objectId), zap.Error(err))
		return
	}
	s.syncCollectionParentFromRow(ctx, objectId)
	s.finishDefinitionRebuild(ctx, objectId)
}
