package spaceobjects

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/anyproto/any-sync/app/ocache2"
	"github.com/anyproto/any-sync/commonspace/headsync/headstorage"
	"go.uber.org/zap"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
)

// Reads without the tree.
//
// A read needs an object's materialized rows, not its tree, and loading a
// tree with a long history takes minutes. While the rows hold every change
// stored here, reads go through a controller that has no tree: the one an
// object load has built and is opening the tree for, or a rowReader when
// the object is neither loaded nor loading.

var (
	// errObjectBusy: the object is loaded, loading or closing, so no
	// rowReader may open its collections.
	errObjectBusy = errors.New("spaceobjects: object is in the cache")
	// errRowsIncomplete: only a load can bring the object's rows up to date.
	errRowsIncomplete = errors.New("spaceobjects: rows need a load")
)

// cachePollInterval paces the wait for another holder of an object's cache key.
const cachePollInterval = time.Millisecond

type readerCache = ocache2.Cache[string, struct{}, *rowReader]

// rowReader reads the rows of an object that is not loaded. any-store shares
// one handle per collection name, so a rowReader and a loaded object never
// exist together: closing one would close the other's handles.
type rowReader struct {
	ctrl *crdt.Controller
	// maxAddSeq is the last stored change the rows hold.
	maxAddSeq uint64
}

// Close releases the collection handles the reads opened.
func (r *rowReader) Close() error { return r.ctrl.CloseOwnedCollections() }

// ReadController returns a controller to read objectId's rows of dataset
// through, without loading the object when its stored rows are current. It
// serves reads only. A handle it returned may close under the caller, as an
// evicted object's does: retry through Controller.ReopenCollection.
func (s *Store) ReadController(ctx context.Context, objectId, dataset string) (*crdt.Controller, error) {
	if ctrl := s.treelessController(ctx, objectId, dataset); ctrl != nil {
		return ctrl, nil
	}
	s.EnsureDatasetRegistered(ctx, objectId, dataset)
	obj, err := s.Get(ctx, objectId)
	if err != nil {
		return nil, err
	}
	return obj.Controller(), nil
}

// RowsCurrent reports whether objectId's stored rows can be trusted without
// a load: they hold every change stored here. False for a loaded object,
// which answers for itself.
func (s *Store) RowsCurrent(ctx context.Context, objectId string) bool {
	return s.treelessController(ctx, objectId, "") != nil
}

// treelessController returns a controller over objectId's current rows, or
// nil when the read has to go through the loaded object. An empty dataset
// asks for the rows alone.
func (s *Store) treelessController(ctx context.Context, objectId, dataset string) *crdt.Controller {
	if s.cache == nil || s.readers == nil {
		return nil
	}
	for ctx.Err() == nil {
		switch _, state := s.cache.Peek(objectId, false); state {
		case ocache2.Loading, ocache2.Held:
			ctrl, wait := s.loadingController(ctx, objectId, dataset)
			if !wait {
				return ctrl
			}
		case ocache2.Miss:
			ctrl, retry := s.readerController(ctx, objectId, dataset)
			if !retry {
				return ctrl
			}
		default:
			return nil
		}
	}
	return nil
}

// loadingController returns the controller of the load that holds objectId's
// cache key, nil when that load has to finish first. A load whose callers all
// left still serves reads. wait asks to look at the cache again: there is no
// loadState, because the load is about to set it or has dropped it, or because
// the holder is an eviction, which may leave the object in the cache.
//
// The wait polls. Queueing for the key would hold it as well, so concurrent
// reads would wait on each other and keep loads out.
func (s *Store) loadingController(ctx context.Context, objectId, dataset string) (ctrl *crdt.Controller, wait bool) {
	v, ok := s.loads.Load(objectId)
	if !ok {
		pollCache(ctx)
		return nil, true
	}
	ls := v.(*loadState)
	select {
	case <-ls.decided:
	case <-ctx.Done():
		return nil, false
	}
	r := ls.reader.Load()
	if r == nil || !s.registrationCurrent(r.ctrl, dataset) {
		return nil, false
	}
	// The load can outlive the state it was judged on: the object may be
	// deleted meanwhile.
	if last, ok := s.storedHead(ctx, objectId); !ok || last > r.maxAddSeq {
		return nil, false
	}
	return r.ctrl, false
}

// readerController returns the controller of objectId's rowReader, nil when
// the rows need a load. retry reports that the object entered the cache. A
// reader built before the dataset's current definition is rebuilt, once.
func (s *Store) readerController(ctx context.Context, objectId, dataset string) (ctrl *crdt.Controller, retry bool) {
	// The head entry is read before the rows: a change stored in between
	// can only make them newer.
	last, ok := s.storedHead(ctx, objectId)
	if !ok {
		return nil, false
	}
	for range 2 {
		r, err := s.readers.Get(ctx, objectId, struct{}{})
		if err != nil {
			return nil, errors.Is(err, errObjectBusy)
		}
		if last > r.maxAddSeq {
			return nil, false
		}
		if s.registrationCurrent(r.ctrl, dataset) {
			return r.ctrl, false
		}
		if err = s.dropReader(ctx, objectId); err != nil {
			return nil, false
		}
	}
	return nil, false
}

// openReader is the readers cache's loader. It checks the object cache
// itself: loadObject takes the object out of the readers cache once its load
// owns the id there, so a reader is either refused here or closed there.
func (s *Store) openReader(ctx context.Context, objectId string, _ struct{}) (*rowReader, error) {
	if _, state := s.cache.Peek(objectId, false); state != ocache2.Miss {
		return nil, errObjectBusy
	}
	ctrl, err := s.newController(ctx, objectId)
	if err != nil {
		return nil, err
	}
	if !s.rowsComplete(ctx, ctrl) {
		return nil, errRowsIncomplete
	}
	return &rowReader{ctrl: ctrl, maxAddSeq: ctrl.MaxAddSeq()}, nil
}

// dropReader closes objectId's rowReader, if any, and waits for one that is
// being built.
func (s *Store) dropReader(ctx context.Context, objectId string) error {
	if s.readers == nil {
		return nil
	}
	if _, _, err := s.readers.Section(ctx, objectId, ocache2.Exclusive, nil); err != nil {
		return fmt.Errorf("spaceobjects: close reader of %s: %w", objectId, err)
	}
	return nil
}

func (s *Store) closeReaders() {
	if s.readers == nil {
		return
	}
	if err := s.readers.Close(context.Background()); err != nil {
		storeLog.Warn("close: readers failed to close", zap.String("spaceId", s.spaceId), zap.Error(err))
	}
}

// storedHead returns the sequence of the last change stored for objectId. ok
// is false when its rows can't be read without a load: the tree is absent,
// deleted, a selective-sync stub, being rebuilt, or has a change that failed
// to apply.
func (s *Store) storedHead(ctx context.Context, objectId string) (lastAddSeq uint64, ok bool) {
	if s.RowsBroken(objectId) {
		return 0, false
	}
	st, resident := s.peekStorage()
	if !resident || st == nil {
		return 0, false
	}
	e, err := st.HeadStorage().GetEntry(ctx, objectId)
	if err != nil || e.DeletedStatus != headstorage.DeletedStatusNotDeleted {
		return 0, false
	}
	if skipped, err := s.IsTreeSkipped(ctx, objectId); err != nil || skipped {
		return 0, false
	}
	return e.LastAddSeq, true
}

// RowsBroken reports whether objectId has a change that failed to apply, or
// a rebuild that did not finish: its stored rows may lack records.
func (s *Store) RowsBroken(objectId string) bool {
	return s.gaps.Has(objectId) || s.Rebuilding(objectId)
}

// rowsComplete reports whether ctrl's rows are there and need nothing a load
// does besides applying newer changes: a first restore, the rest of an interrupted
// replay, a rebuild, deferred local values, or the first read-state seed.
func (s *Store) rowsComplete(ctx context.Context, ctrl *crdt.Controller) bool {
	if ctrl.RowsPurged() || ctrl.MaxAddSeq() == 0 || ctrl.ReplayWindow() != nil || ctrl.ReindexPending() || len(ctrl.StaleDatasets()) > 0 {
		return false
	}
	if deferred, err := crdt.HasReindexLocalLeaves(ctx, s.db, ctrl.ObjectId()); err != nil || deferred {
		return false
	}
	if !s.readSeedable() {
		return true
	}
	seeded, err := s.readState.Seeded(ctx, ctrl.ObjectId())
	return err == nil && seeded
}

// runtimeDataset reports whether dataset is defined by a type object, so its
// registration can change while the store is open.
func (s *Store) runtimeDataset(dataset string) bool {
	if _, static := s.dataVersions[dataset]; static {
		return false
	}
	_, known := s.catalog.lookup(dataset)
	return known
}

// registrationCurrent reports whether ctrl carries the dataset's current
// registration. Only a runtime dataset can have a newer one.
func (s *Store) registrationCurrent(ctrl *crdt.Controller, dataset string) bool {
	if _, static := s.dataVersions[dataset]; static {
		return true
	}
	ds, known := s.catalog.lookup(dataset)
	return !known || (ctrl.HasDataset(dataset) && ctrl.DatasetSchemaRev(dataset) == ds.SchemaRev)
}

// pollCache waits before the next look at the object cache.
func pollCache(ctx context.Context) {
	select {
	case <-ctx.Done():
	case <-time.After(cachePollInterval):
	}
}
