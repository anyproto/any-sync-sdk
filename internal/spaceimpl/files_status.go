package spaceimpl

import (
	"context"
	"errors"
	"fmt"
	mrand "math/rand"
	"sync"
	"time"

	anyauth "github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/auth/authproto"
	"github.com/ipfs/go-cid"

	"github.com/anyproto/any-sync-sdk/internal/fanout"
	"github.com/anyproto/any-sync-sdk/internal/files/broker"
	"github.com/anyproto/any-sync-sdk/internal/files/gc"
	"github.com/anyproto/any-sync-sdk/internal/files/status"
	filestore "github.com/anyproto/any-sync-sdk/internal/files/store"
	"github.com/anyproto/any-sync-sdk/internal/files/upload"
	"github.com/anyproto/any-sync-sdk/internal/payloads"
	"github.com/anyproto/any-sync-sdk/space"
)

// Durability-takeover stagger: a device that completed its copy of a
// non-durable file (a read or a pin) waits this long (base + jitter)
// before uploading it, so an online creator or another downloader
// usually makes it durable first and the delayed job no-ops. The jitter
// also spreads multiple downloaders apart. See scheduleTakeover.
const (
	takeoverBaseDelay = 45 * time.Second
	takeoverJitter    = 45 * time.Second
)

func takeoverDelay() time.Duration {
	return takeoverBaseDelay + time.Duration(mrand.Int63n(int64(takeoverJitter)))
}

// RunFileJob executes one queue job (the status.Runner wired by
// sdk.Open). A job whose space or row disappeared (deleted) succeeds
// vacuously so the queue drops it — it must never resurrect a deleted
// space's storage by loading it. An ended join whose storage still
// exists (the accept-vs-cancel race) is not a delete: its jobs wait for
// the join controller's reload, Get refusing the row meanwhile.
func (s *Service) RunFileJob(ctx context.Context, job status.Job) error {
	if job.SpaceId != s.tsp.SpaceId() {
		// The tech space has no registry row: it is the registry.
		rec, ok, err := s.tsp.Lookup(ctx, job.SpaceId)
		if err != nil {
			return fmt.Errorf("spaceimpl: file job: read row: %w", err)
		}
		if !ok || (rec.IsDeleted() && !rec.JoinEnded()) {
			return nil
		}
	}
	impl, err := s.implFor(ctx, job.SpaceId)
	if err != nil {
		return err
	}
	pa := impl.PayloadsInternal()
	row, err := pa.FindRow(ctx, job.FileId)
	if errors.Is(err, space.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	switch job.Kind {
	case status.KindDurable:
		if row.NetworkSign != "" || row.Inline() {
			return nil
		}
		if row.ObjectId == "" {
			return fmt.Errorf("files: row %s has no objectId; cannot resolve its payloads object", job.FileId)
		}
		err = s.files.DriveDurable(ctx, payloadsRegistrar{p: pa}, job.SpaceId, row.ObjectId, job.FileId)
		if errors.Is(err, upload.ErrPlanRequired) || anyauth.IsGrantDenied(err) {
			return fmt.Errorf("%w: %s", status.ErrPlanRequired, job.FileId)
		}
		if errors.Is(err, upload.ErrLimited) {
			return fmt.Errorf("%w: %s", status.ErrLimited, job.FileId)
		}
		if errors.Is(err, broker.ErrNoFileNodes) {
			return status.ErrNoFileNodes
		}
		return err
	case status.KindPin:
		if row.Inline() {
			return nil
		}
		root, err := cid.Decode(row.RootCid)
		if err != nil {
			return err
		}
		if err := s.fetch.Fetch(ctx, fetchObject(job.SpaceId, root, row), job.FileId); err != nil {
			return err
		}
		// We now hold the complete file: back it up if nobody has.
		impl.scheduleTakeover(ctx, row)
		return nil
	default:
		return fmt.Errorf("files: unknown job kind %q", job.Kind)
	}
}

// fileSubs is the SDK-wide registry of per-space file-status
// subscribers, fed by queue transitions and local attach events. One
// fanout registry per space, created lazily and kept for the process
// lifetime (subscriber sets are tiny).
type fileSubs struct {
	mu sync.Mutex
	m  map[string]*fanout.Registry[space.FileStatus] // spaceId → registry
}

// reg returns spaceId's registry, creating it when create is set;
// nil when absent and create is false.
func (r *fileSubs) reg(spaceId string, create bool) *fanout.Registry[space.FileStatus] {
	r.mu.Lock()
	defer r.mu.Unlock()
	fr := r.m[spaceId]
	if fr == nil && create {
		if r.m == nil {
			r.m = map[string]*fanout.Registry[space.FileStatus]{}
		}
		fr = fanout.New[space.FileStatus]()
		r.m[spaceId] = fr
	}
	return fr
}

func (r *fileSubs) add(spaceId string, cb func(space.FileStatus)) (unsub func()) {
	return r.reg(spaceId, true).Add(cb)
}

func (r *fileSubs) dispatch(spaceId string, st space.FileStatus) {
	if fr := r.reg(spaceId, false); fr != nil {
		fr.Dispatch(st)
	}
}

func (r *fileSubs) hasSubs(spaceId string) bool {
	fr := r.reg(spaceId, false)
	return fr != nil && fr.HasSubscribers()
}

// OnFileJobChange is the queue's OnChange hook: re-derive the file's
// status and push it to this space's subscribers. Best-effort — a
// derivation failure drops the event; Status reads stay the truth.
func (s *Service) OnFileJobChange(job status.Job, _ bool) {
	if s.isClosing() || !s.fileStatusSubs.hasSubs(job.SpaceId) {
		return
	}
	// Only a loaded space: the queue reports from inside Store passes,
	// and a load here would wait on the close that waits for the pass.
	a := s.attached(job.SpaceId)
	if a == nil {
		return
	}
	ctx := context.Background()
	impl := a.sp
	st, err := impl.fileStatus(ctx, job.FileId)
	if err != nil {
		return
	}
	s.fileStatusSubs.dispatch(job.SpaceId, st)
}

// SpaceFiles is the gc.RowResolver bulk surface: live file rows of the
// space grouped by rootCid, one pass over its payloads objects. An
// unloadable space, unresolved tree, read failure, or active apply gap
// is an error so GC retains cached files conservatively; a space the
// account neither lists nor stores is gc.ErrForeignSpace.
func (s *Service) SpaceFiles(ctx context.Context, spaceId string) (map[string]gc.RootRows, error) {
	impl, err := s.localImplFor(ctx, spaceId)
	if err != nil {
		return nil, err
	}
	return spaceFilesFromImpl(ctx, impl)
}

func (s *Service) localImplFor(ctx context.Context, spaceId string) (*spaceImpl, error) {
	isTech := s.tsp != nil && spaceId == s.tsp.SpaceId()
	if s.app != nil && !isTech && !s.app.SpaceExists(spaceId) {
		if s.tsp != nil {
			_, listed, err := s.tsp.Lookup(ctx, spaceId)
			if err != nil {
				return nil, fmt.Errorf("files: space %s: read row: %w", spaceId, err)
			}
			if !listed {
				return nil, fmt.Errorf("files: space %s: %w", spaceId, gc.ErrForeignSpace)
			}
		}
		return nil, fmt.Errorf("files: space %s is not stored on this device", spaceId)
	}
	return s.implFor(ctx, spaceId)
}

// ResolveIntent is the gc.RowResolver heal hook: the live rows of
// ownerId whose rootCid is root (the attach crash window left them
// without their CAR ref).
func (s *Service) ResolveIntent(ctx context.Context, spaceId, ownerId string, root cid.Cid) ([]string, error) {
	impl, err := s.localImplFor(ctx, spaceId)
	if err != nil {
		return nil, err
	}
	rows, err := impl.PayloadsInternal().ListRows(ctx, ownerId)
	if err != nil {
		return nil, err
	}
	rootStr := root.String()
	var fileIds []string
	for _, row := range rows {
		if row.RootCid == rootStr {
			fileIds = append(fileIds, row.Id)
		}
	}
	return fileIds, nil
}

// fileStatus derives one file's FileStatus on read: the row decides
// durable; a pending queue job refines in-flight vs limited or
// plan_required and carries attempt diagnostics.
func (s *spaceImpl) fileStatus(ctx context.Context, fileId string) (space.FileStatus, error) {
	row, err := s.PayloadsInternal().FindRow(ctx, fileId)
	if err != nil {
		return space.FileStatus{}, err
	}
	st := space.FileStatus{
		FileId:   row.Id,
		ObjectId: row.ObjectId,
		Cached:   row.Inline(),
	}
	if !row.Inline() {
		if root, err := cid.Decode(row.RootCid); err == nil {
			if info, err := s.parent.filesStore().Info(ctx, s.id, root); err == nil {
				st.Cached = info.State == filestore.StateComplete
			}
		}
	}
	if row.Inline() || row.NetworkSign != "" {
		st.State = space.FileStateDurable
		return st, nil
	}
	st.State = space.FileStateInFlight
	canWriteSpace := s.canWrite(ctx)
	if q := s.parent.fqueue; q != nil {
		if job, ok, err := q.Get(ctx, status.KindDurable, s.id, fileId); err == nil && ok {
			switch {
			case job.Limited:
				st.Attempts = job.Attempts
				st.LastErr = job.LastErr
				st.State = space.FileStateLimited
			case canWriteSpace:
				st.Attempts = job.Attempts
				st.LastErr = job.LastErr
				if job.PlanRequired || !s.app.CanWrite(authproto.Permission_FileWrite, s.id) {
					st.State = space.FileStatePlanRequired
				}
			}
		}
	}
	return st, nil
}

func spaceFilesFromImpl(ctx context.Context, impl *spaceImpl) (map[string]gc.RootRows, error) {
	pa := impl.PayloadsInternal()
	insp, err := impl.store.InspectTreeIdsByChangeType(ctx, payloads.ChangeType)
	if err != nil {
		return nil, err
	}
	if len(insp.Unresolved) > 0 {
		return nil, fmt.Errorf("files: space %s has %d unresolved trees", impl.id, len(insp.Unresolved))
	}
	out := make(map[string]gc.RootRows)
	for _, t := range insp.Materialized {
		rows, err := pa.listRowsIn(ctx, t.TreeId)
		if err != nil {
			return nil, err
		}
		hasGap, err := impl.store.HasObjectApplyGap(ctx, t.TreeId)
		if err != nil {
			return nil, err
		}
		if hasGap {
			return nil, fmt.Errorf("files: space %s payloads tree %s has an unapplied change gap", impl.id, t.TreeId)
		}
		for _, row := range rows {
			if row.Inline() || row.RootCid == "" {
				continue
			}
			r, ok := out[row.RootCid]
			r.FileIds = append(r.FileIds, row.Id)
			r.Durable = (r.Durable || !ok) && row.NetworkSign != ""
			out[row.RootCid] = r
		}
	}
	return out, nil
}
