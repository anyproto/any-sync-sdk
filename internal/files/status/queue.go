// Package status is the files background-work engine (SYN-29): one
// persistent queue with two job kinds — drive-toward-durable (every
// registered row whose backup hasn't succeeded yet) and pin (full
// background fetches). Jobs survive restarts, retry with backoff, and
// report every transition so the status surface can push events.
package status

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"sync/atomic"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"
	"github.com/anyproto/any-sync/app/logger"
	"go.uber.org/zap"
)

var log = logger.NewNamed("sdk.files.status")

// QueueCollection persists the pending jobs:
// {id: "<kind>/<spaceId>/<fileId>", kind, sp, fid, att, next, lastErr, lim, plan}.
const QueueCollection = "files_queue"

// Job kinds.
const (
	KindDurable = "durable" // drive an unsigned row to a verified receipt
	KindPin     = "pin"     // fetch every block of a file into the local store
)

// Job is one unit of pending background work.
type Job struct {
	Kind    string
	SpaceId string
	FileId  string

	Attempts int
	NextAt   time.Time
	LastErr  string
	// Limited: the last attempt was refused for storage limit. Retried
	// on the slow cadence (headroom appears by quota raise / deletes),
	// or immediately via Kick.
	Limited bool
	// PlanRequired: the last attempt was parked for lack of a file-write
	// sync grant. Woken immediately when a grant arrives.
	PlanRequired bool
}

func (j Job) id() string { return j.Kind + "/" + j.SpaceId + "/" + j.FileId }

// ErrLimited is returned by a Runner to mark a limit refusal (mapped
// from the broker's per-item outcome).
var ErrLimited = errors.New("filestatus: storage limit exceeded")

// ErrPlanRequired is returned by a Runner when a file backup cannot
// proceed for lack of a file-write sync grant.
var ErrPlanRequired = errors.New("filestatus: sync plan required")

// ErrNoFileNodes is returned by a Runner when the network lists no file
// nodes (a local-only network): nothing was attempted, so the job waits
// for nodes to appear without counting a failure.
var ErrNoFileNodes = errors.New("filestatus: no file nodes in the network")

// ErrSpaceBlocked reports that the target space is currently offloading and
// refusing new or dispatched file jobs.
var ErrSpaceBlocked = errors.New("filestatus: space is offloading")

// ErrWriteTxContext refuses queue mutations called inside an open any-store
// WriteTx so q.mu and the DB writer lock maintain a strict q.mu -> WriteTx
// order. Note that q.mu is held across sdk.db writes, so BlockSpace and
// short-deadline queue calls wait while the DB writer is busy.
var ErrWriteTxContext = errors.New("filestatus: context carries an open write transaction")

// ErrReadTxContext refuses queue mutations called inside an open any-store
// ReadTx so callers fail before doing work that cannot commit.
var ErrReadTxContext = errors.New("filestatus: context carries an open read transaction")

var removeSpaceDrainTimeout = 5 * time.Second

// Runner executes one job. Success removes the job; ErrLimited parks
// it on the slow cadence; ErrNoFileNodes parks it uncounted; any other
// error backs off exponentially.
type Runner func(ctx context.Context, job Job) error

// OnChange observes job transitions (enqueue, attempt failure, done).
// done=true means the job left the queue (succeeded or was removed).
type OnChange func(job Job, done bool)

// Retry cadences.
const (
	scanInterval   = 15 * time.Second
	baseBackoff    = 30 * time.Second
	maxBackoff     = 10 * time.Minute
	limitedBackoff = 10 * time.Minute
	planReqBackoff = time.Minute
	noNodesBackoff = time.Minute
	// pinTimeout bounds one pin attempt; fetched blocks persist, so the
	// next attempt resumes.
	pinTimeout = 5 * time.Minute
	// durableTimeout bounds one backup attempt. An upload cannot
	// resume, so the cap is generous; a stalled transfer is the
	// uploader's to detect.
	durableTimeout = 6 * time.Hour
	// workers is how many jobs run at once.
	workers = 4
	// dueBatch is how many due jobs one scan looks at.
	dueBatch = 64
)

// triedJobs matches every job that ran and did not succeed (failed,
// limited or parked): those carry a lastErr.
var triedJobs = query.Key{Path: []string{fieldLastErr}, Filter: query.NewComp(query.CompOpGt, "")}

type claimedJob struct {
	ctx     context.Context
	cancel  context.CancelFunc
	done    chan struct{}
	job     Job
	wakeSeq uint64
}

type runningJob struct {
	spaceId string
	cancel  context.CancelFunc
	done    chan struct{}
}

type jobTrack struct {
	gen             uint64
	hasEmitted      bool
	emittedWritable bool
	needsWake       bool
	forceNotify     bool
}

type notifiedJob struct {
	job Job
	gen uint64
}

// Queue is the persistent work queue. One per SDK.
type Queue struct {
	coll     anystore.Collection
	runner   Runner
	onChange OnChange

	kick   chan struct{}
	slots  chan struct{}
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	wakeMu          sync.Mutex
	mu              sync.Mutex
	running         map[string]*runningJob // job id → active attempt
	blocked         map[string]int
	canWrite        func(spaceId string) bool
	spaceWritable   map[string]bool
	spaceGen        map[string]uint64
	spaceWakeSeq    map[string]uint64
	spaceClaims     map[string]int
	jobTracks       map[string]jobTrack
	nextJobGen      uint64
	nextSpaceGen    uint64
	lastKind        string
	hasDefault      bool
	defaultWritable bool
}

// SetCanWriteFn wires the per-space file-write grant check used to track
// effective PlanRequired visibility transitions across pending durable jobs.
func (q *Queue) SetCanWriteFn(fn func(spaceId string) bool) {
	if q == nil {
		return
	}
	q.mu.Lock()
	q.canWrite = fn
	if fn != nil {
		q.hasDefault = true
		q.defaultWritable = fn("")
	} else {
		q.hasDefault = false
		q.defaultWritable = true
	}
	q.mu.Unlock()
}

// Run starts the worker loop. Persisted jobs from a previous session
// pick up on the first scan, and a backoff earned in that session does
// not carry over: the network may be back, so every job that ran
// before is due now and its backoff starts over from the base step. A
// job that never ran keeps its schedule (takeover stagger).
func (q *Queue) Run() {
	mod := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		v.Set(fieldNext, a.NewNumberFloat64(0))
		v.Del(fieldAtt)
		v.Del(fieldPlanReq)
		return v, true, nil
	})
	q.mu.Lock()
	if _, err := q.coll.Find(triedJobs).Update(q.ctx, mod); err != nil {
		log.Warn("reset backoff failed", zap.Error(err))
	}
	q.seedPersistedDurableTracksLocked()
	q.mu.Unlock()
	q.wg.Add(1)
	go q.loop()
	q.Kick()
}

func (q *Queue) seedPersistedDurableTracksLocked() {
	filter := query.Key{Path: []string{fieldKind}, Filter: query.NewComp(query.CompOpEq, KindDurable)}
	iter, err := q.coll.Find(filter).Iter(q.ctx)
	if err != nil {
		return
	}
	defer iter.Close()
	for iter.Next() {
		doc, err := iter.Doc()
		if err != nil {
			break
		}
		job := jobFromValue(doc.Value())
		if job.Kind != KindDurable {
			continue
		}
		id := job.id()
		if q.jobTracks[id].hasEmitted {
			continue
		}
		w := q.canWrite == nil || q.canWrite(job.SpaceId)
		q.setSpaceWritableLocked(job.SpaceId, w)
		isDue := job.NextAt.Unix() <= 0
		q.setJobTrackLocked(id, !job.PlanRequired && w, !isDue && !job.Limited && (!w || job.PlanRequired))
	}
}

// Close stops the workers and waits for the in-flight jobs.
func (q *Queue) Close() {
	q.cancel()
	q.wg.Wait()
}

// Kick wakes the worker immediately (app events, manual retry).
func (q *Queue) Kick() {
	select {
	case q.kick <- struct{}{}:
	default:
	}
}

// BlockSpace fences spaceId against new Enqueue/EnqueueDelayed/KickJob calls
// and worker dispatch until the returned release function runs.
func (q *Queue) BlockSpace(spaceId string) func() {
	if q == nil || spaceId == "" {
		return func() {}
	}
	q.mu.Lock()
	if q.blocked == nil {
		q.blocked = make(map[string]int)
	}
	q.blocked[spaceId]++
	q.mu.Unlock()

	var released atomic.Bool
	return func() {
		if !released.CompareAndSwap(false, true) {
			return
		}
		q.mu.Lock()
		if n := q.blocked[spaceId] - 1; n > 0 {
			q.blocked[spaceId] = n
		} else {
			delete(q.blocked, spaceId)
		}
		q.mu.Unlock()
		q.Kick()
	}
}

// Enqueue adds (or refreshes) a job due immediately. Re-enqueueing an
// existing job resets its schedule but keeps its attempt count.
func (q *Queue) Enqueue(ctx context.Context, kind, spaceId, fileId string) error {
	job := Job{Kind: kind, SpaceId: spaceId, FileId: fileId}
	mod := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		v.Set(fieldKind, a.NewString(kind))
		v.Set(fieldSpace, a.NewString(spaceId))
		v.Set(fieldFile, a.NewString(fileId))
		v.Set(fieldNext, a.NewNumberFloat64(0)) // due now
		v.Del(fieldLimited)
		v.Del(fieldPlanReq)
		v.Del(fieldLastErr)
		job = jobFromValue(v)
		return v, true, nil
	})
	if err := q.upsert(ctx, &job, mod); err != nil {
		return err
	}
	q.Kick()
	return nil
}

// EnqueueDelayed schedules a job to first run no sooner than `delay`
// from now (via the same NextAt the backoff uses). Used to stagger
// durability takeover: a device that DOWNLOADED a non-durable file
// waits before uploading it, so the creator (which enqueues durability
// immediately) usually wins and the delayed job then no-ops on its
// NetworkSign re-check — avoiding two devices uploading the same file
// at once. The worker's periodic scan picks it up when due, so no Kick.
func (q *Queue) EnqueueDelayed(ctx context.Context, kind, spaceId, fileId string, delay time.Duration) error {
	if delay < 0 {
		delay = 0
	}
	nextAt := time.Now().Add(delay)
	next := float64(nextAt.Unix())
	job := Job{Kind: kind, SpaceId: spaceId, FileId: fileId, NextAt: nextAt}
	mod := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		// Don't pull an already-due job forward or push it later: only
		// set NextAt when creating the job. An existing durable job
		// (e.g. the creator's) keeps its own schedule.
		if v.Get(fieldKind) != nil {
			job = jobFromValue(v)
			return v, false, nil
		}
		v.Set(fieldKind, a.NewString(kind))
		v.Set(fieldSpace, a.NewString(spaceId))
		v.Set(fieldFile, a.NewString(fileId))
		v.Set(fieldNext, a.NewNumberFloat64(next))
		job = jobFromValue(v)
		return v, true, nil
	})
	return q.upsert(ctx, &job, mod)
}

// upsert validates the job identity, applies mod, and notifies. Shared
// by Enqueue / EnqueueDelayed.
func (q *Queue) upsert(ctx context.Context, job *Job, mod query.ModifyFunc) error {
	if err := RejectOpenTx(ctx); err != nil {
		return err
	}
	if job.Kind != KindDurable && job.Kind != KindPin {
		return fmt.Errorf("filestatus: unknown job kind %q", job.Kind)
	}
	if job.SpaceId == "" || job.FileId == "" {
		return errors.New("filestatus: spaceId and fileId required")
	}
	id := job.id()
	q.mu.Lock()
	if q.blocked[job.SpaceId] > 0 {
		q.mu.Unlock()
		return ErrSpaceBlocked
	}
	_, err := q.coll.UpsertId(ctx, id, mod)
	if err == nil && job.Kind == KindDurable {
		writable := q.canWrite == nil || q.canWrite(job.SpaceId)
		q.setSpaceWritableLocked(job.SpaceId, writable)
		prevNeed := q.jobTracks[id].needsWake
		isDue := job.NextAt.Unix() <= 0
		q.setJobTrackLocked(id, !job.PlanRequired && writable, !isDue && !job.Limited && (!writable || prevNeed))
	}
	notifyJob := *job
	q.mu.Unlock()
	if err != nil {
		return err
	}
	q.notify(notifyJob, false)
	return nil
}

// Remove drops a job (its work became unnecessary — e.g. the file was
// deleted) and cancels its attempt when one is running.
func (q *Queue) Remove(ctx context.Context, kind, spaceId, fileId string) error {
	if err := RejectOpenTx(ctx); err != nil {
		return err
	}
	job := Job{Kind: kind, SpaceId: spaceId, FileId: fileId}
	id := job.id()
	q.mu.Lock()
	if rj := q.running[id]; rj != nil {
		rj.cancel()
	}
	err := q.coll.DeleteId(ctx, id)
	delete(q.jobTracks, id)
	q.nextJobGen++
	q.mu.Unlock()
	if err != nil && !errors.Is(err, anystore.ErrDocNotFound) {
		return err
	}
	if err == nil {
		q.notify(job, true)
	}
	return nil
}

// Get reads one pending job.
func (q *Queue) Get(ctx context.Context, kind, spaceId, fileId string) (Job, bool, error) {
	doc, err := q.coll.FindId(ctx, Job{Kind: kind, SpaceId: spaceId, FileId: fileId}.id())
	if err != nil {
		if errors.Is(err, anystore.ErrDocNotFound) {
			return Job{}, false, nil
		}
		return Job{}, false, err
	}
	return jobFromValue(doc.Value()), true, nil
}

// KickJob makes one job due immediately (manual retry) and wakes the
// worker. False when no such job is pending.
func (q *Queue) KickJob(ctx context.Context, kind, spaceId, fileId string) (bool, error) {
	if err := RejectOpenTx(ctx); err != nil {
		return false, err
	}
	id := Job{Kind: kind, SpaceId: spaceId, FileId: fileId}.id()
	var updated Job
	mod := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		v.Set(fieldNext, a.NewNumberFloat64(0))
		v.Del(fieldLimited)
		v.Del(fieldPlanReq)
		updated = jobFromValue(v)
		return v, true, nil
	})
	q.mu.Lock()
	if q.blocked[spaceId] > 0 {
		q.mu.Unlock()
		return false, ErrSpaceBlocked
	}
	_, err := q.coll.UpdateId(ctx, id, mod)
	if err == nil && kind == KindDurable {
		writable := q.canWrite == nil || q.canWrite(spaceId)
		q.setSpaceWritableLocked(spaceId, writable)
		q.setJobTrackLocked(id, writable, false)
	}
	q.mu.Unlock()
	if err != nil {
		if errors.Is(err, anystore.ErrDocNotFound) {
			return false, nil
		}
		return false, err
	}
	q.notify(updated, false)
	q.Kick()
	return true, nil
}

// WakePlanRequired reconciles pending KindDurable jobs after a grant state
// change: waking jobs whose space gained writability and notifying status
// listeners whenever a queued or backed-off job enters or leaves PlanRequired.
func (q *Queue) WakePlanRequired(canWrite func(spaceId string) bool) {
	if q == nil || q.ctx.Err() != nil {
		return
	}
	q.wakeMu.Lock()
	defer q.wakeMu.Unlock()

	q.mu.Lock()
	for sp := range q.spaceWakeSeq {
		if canWrite == nil || canWrite(sp) {
			q.spaceWakeSeq[sp]++
		}
	}
	prevGen := maps.Clone(q.spaceGen)
	defaultWasWritable := !q.hasDefault || q.defaultWritable
	q.mu.Unlock()

	filter := query.Key{Path: []string{fieldKind}, Filter: query.NewComp(query.CompOpEq, KindDurable)}
	iter, err := q.coll.Find(filter).Iter(q.ctx)
	if err != nil {
		return
	}
	var durable []Job
	for iter.Next() {
		doc, err := iter.Doc()
		if err != nil {
			break
		}
		job := jobFromValue(doc.Value())
		if job.Kind == KindDurable {
			durable = append(durable, job)
		}
	}
	_ = iter.Close()

	nowDefault := canWrite == nil || canWrite("")
	if len(durable) == 0 {
		q.mu.Lock()
		q.hasDefault = true
		q.defaultWritable = nowDefault
		for sp := range q.spaceWritable {
			if q.spaceGen[sp] == prevGen[sp] {
				delete(q.spaceWritable, sp)
			} else {
				q.spaceWritable[sp] = canWrite == nil || canWrite(sp)
			}
		}
		q.pruneSpaceWakeLocked()
		q.mu.Unlock()
		return
	}

	settleCtx := context.WithoutCancel(q.ctx)
	nextWritable := make(map[string]bool, len(durable))
	var notified []notifiedJob
	kicked := false
	for _, job := range durable {
		id := job.id()
		for {
			q.mu.Lock()
			tr := q.jobTracks[id]
			rowGen := tr.gen
			wasWritable := defaultWasWritable
			if tr.hasEmitted {
				wasWritable = tr.emittedWritable
			}
			needsWake := tr.needsWake
			forceNotify := tr.forceNotify
			q.mu.Unlock()

			writable := canWrite == nil || canWrite(job.SpaceId)

			q.mu.Lock()
			if q.jobTracks[id].gen != rowGen {
				q.mu.Unlock()
				continue
			}
			nextWritable[job.SpaceId] = writable
			if q.blocked[job.SpaceId] > 0 {
				q.mu.Unlock()
				break
			}
			curDoc, ferr := q.coll.FindId(settleCtx, id)
			if ferr != nil {
				if errors.Is(ferr, anystore.ErrDocNotFound) {
					delete(q.jobTracks, id)
				}
				q.mu.Unlock()
				break
			}
			cur := jobFromValue(curDoc.Value())
			switch {
			case writable && !cur.Limited && (cur.PlanRequired || needsWake || !wasWritable || forceNotify):
				var updated Job
				mod := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
					changed := v.GetFloat64(fieldNext) != 0
					if changed {
						v.Set(fieldNext, a.NewNumberFloat64(0))
					}
					if v.GetBool(fieldPlanReq) {
						v.Del(fieldPlanReq)
						changed = true
					}
					updated = jobFromValue(v)
					return v, changed, nil
				})
				if _, uerr := q.coll.UpdateId(settleCtx, id, mod); uerr == nil {
					if q.jobTracks == nil {
						q.jobTracks = make(map[string]jobTrack)
					}
					q.nextJobGen++
					tr.gen = q.nextJobGen
					tr.needsWake = false
					tr.forceNotify = false
					q.jobTracks[id] = tr
					notified = append(notified, notifiedJob{job: updated, gen: tr.gen})
					kicked = true
				}
			case !writable:
				if q.jobTracks == nil {
					q.jobTracks = make(map[string]jobTrack)
				}
				tr.needsWake = !cur.Limited && cur.NextAt.Unix() > 0
				if !cur.Limited && ((!cur.PlanRequired && wasWritable) || forceNotify) {
					q.nextJobGen++
					tr.gen = q.nextJobGen
					tr.forceNotify = false
					q.jobTracks[id] = tr
					notified = append(notified, notifiedJob{job: cur, gen: tr.gen})
				} else {
					if !tr.hasEmitted {
						tr.hasEmitted = true
						tr.emittedWritable = false
					}
					q.jobTracks[id] = tr
				}
			default:
				if !tr.hasEmitted {
					if q.jobTracks == nil {
						q.jobTracks = make(map[string]jobTrack)
					}
					tr.hasEmitted = true
					tr.emittedWritable = true
					q.jobTracks[id] = tr
				}
			}
			q.mu.Unlock()
			break
		}
	}

	q.mu.Lock()
	q.hasDefault = true
	q.defaultWritable = nowDefault
	if q.spaceWritable == nil {
		q.spaceWritable = make(map[string]bool, len(nextWritable))
	}
	maps.Copy(q.spaceWritable, nextWritable)
	for sp := range q.spaceWritable {
		if _, seen := nextWritable[sp]; seen {
			continue
		}
		if q.spaceGen[sp] == prevGen[sp] {
			delete(q.spaceWritable, sp)
		} else {
			q.spaceWritable[sp] = canWrite == nil || canWrite(sp)
		}
	}
	q.pruneSpaceWakeLocked()
	q.mu.Unlock()

	for _, item := range notified {
		wBefore := canWrite == nil || canWrite(item.job.SpaceId)
		q.notify(item.job, false)
		wAfter := canWrite == nil || canWrite(item.job.SpaceId)
		id := item.job.id()
		q.mu.Lock()
		if tr := q.jobTracks[id]; tr.gen == item.gen {
			if curDoc, ferr := q.coll.FindId(settleCtx, id); ferr == nil {
				if wBefore != wAfter {
					tr.hasEmitted = false
					tr.forceNotify = true
				} else {
					cur := jobFromValue(curDoc.Value())
					tr.hasEmitted = true
					tr.emittedWritable = !cur.PlanRequired && wBefore
					tr.forceNotify = false
				}
				q.jobTracks[id] = tr
			} else if errors.Is(ferr, anystore.ErrDocNotFound) {
				delete(q.jobTracks, id)
			}
		}
		q.mu.Unlock()
	}
	if kicked {
		q.Kick()
	}
}

// RemoveSpace drops every pending job of a space, cancels every running
// attempt for it (including jobs already removed from the queue), and waits
// for those workers to exit up to a bounded timeout.
func (q *Queue) RemoveSpace(ctx context.Context, spaceId string) error {
	if err := RejectOpenTx(ctx); err != nil {
		return err
	}
	jobs, err := q.ListSpace(ctx, spaceId)
	if err != nil {
		return err
	}
	for _, job := range jobs {
		if err := q.Remove(ctx, job.Kind, job.SpaceId, job.FileId); err != nil {
			return err
		}
	}
	var wait []chan struct{}
	q.mu.Lock()
	for _, rj := range q.running {
		if rj.spaceId == spaceId {
			rj.cancel()
			wait = append(wait, rj.done)
		}
	}
	delete(q.spaceWritable, spaceId)
	if q.spaceClaims[spaceId] == 0 {
		delete(q.spaceWakeSeq, spaceId)
		delete(q.spaceGen, spaceId)
	}
	q.mu.Unlock()
	if len(wait) == 0 {
		return nil
	}
	waitCtx, cancel := context.WithTimeout(ctx, removeSpaceDrainTimeout)
	defer cancel()
	for _, done := range wait {
		select {
		case <-done:
		case <-waitCtx.Done():
			return waitCtx.Err()
		}
	}
	return nil
}

// ListSpace returns the pending jobs of one space (aggregate counts).
func (q *Queue) ListSpace(ctx context.Context, spaceId string) ([]Job, error) {
	filter := query.Key{Path: []string{fieldSpace}, Filter: query.NewComp(query.CompOpEq, spaceId)}
	iter, err := q.coll.Find(filter).Iter(ctx)
	if err != nil {
		return nil, err
	}
	defer iter.Close()
	var out []Job
	for iter.Next() {
		doc, err := iter.Doc()
		if err != nil {
			return nil, err
		}
		out = append(out, jobFromValue(doc.Value()))
	}
	if err := iter.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// loop is the dispatcher: hand every due job to a worker, then sleep
// until the next deadline (bounded by scanInterval) or a kick.
func (q *Queue) loop() {
	defer q.wg.Done()
	for {
		q.dispatchDue()
		select {
		case <-q.ctx.Done():
			return
		case <-q.kick:
		case <-time.After(scanInterval):
		}
	}
}

// dispatchDue starts due jobs until none is left, waiting for a free
// worker when all are busy. Claiming the job and registering its cancel
// share one q.mu critical section after acquiring a worker slot so a job
// removed while all workers were busy can never launch.
func (q *Queue) dispatchDue() {
	for {
		if !q.hasDue() {
			return
		}
		select {
		case q.slots <- struct{}{}:
		case <-q.ctx.Done():
			return
		}
		claimed, ok := q.claimNextDue()
		if !ok {
			<-q.slots
			return
		}
		q.wg.Add(1)
		go func() {
			defer q.wg.Done()
			q.runOne(claimed)
			claimed.cancel()
			q.mu.Lock()
			delete(q.running, claimed.job.id())
			if claimed.job.Kind == KindDurable {
				sp := claimed.job.SpaceId
				if q.spaceClaims[sp] <= 1 {
					delete(q.spaceClaims, sp)
				} else {
					q.spaceClaims[sp]--
				}
				if _, ok := q.spaceWritable[sp]; !ok && q.spaceClaims[sp] == 0 {
					delete(q.spaceWakeSeq, sp)
					delete(q.spaceGen, sp)
				}
			}
			q.mu.Unlock()
			close(claimed.done)
			<-q.slots
			q.Kick()
		}()
	}
}

func (q *Queue) hasDue() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	_, ok := q.pickDueLocked()
	return ok
}

// claimNextDue picks a due job that is neither running nor blocked and
// registers its cancel function under the same q.mu hold. Kinds alternate
// when both are due, so a backlog of one never starves the other.
func (q *Queue) claimNextDue() (claimedJob, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	job, ok := q.pickDueLocked()
	if !ok {
		return claimedJob{}, false
	}
	ctx, cancel := context.WithTimeout(q.ctx, jobTimeout(job.Kind))
	done := make(chan struct{})
	q.running[job.id()] = &runningJob{spaceId: job.SpaceId, cancel: cancel, done: done}
	q.lastKind = job.Kind
	var wakeSeq uint64
	if job.Kind == KindDurable {
		if q.spaceClaims == nil {
			q.spaceClaims = make(map[string]int)
		}
		q.spaceClaims[job.SpaceId]++
		if q.spaceWakeSeq == nil {
			q.spaceWakeSeq = make(map[string]uint64)
		}
		wakeSeq = q.spaceWakeSeq[job.SpaceId]
		q.spaceWakeSeq[job.SpaceId] = wakeSeq
	}
	return claimedJob{ctx: ctx, cancel: cancel, done: done, job: job, wakeSeq: wakeSeq}, true
}

func (q *Queue) pickDueLocked() (Job, bool) {
	now := float64(time.Now().Unix())
	filter := query.Key{Path: []string{fieldNext}, Filter: query.NewComp(query.CompOpLte, now)}
	iter, err := q.coll.Find(filter).Iter(q.ctx)
	if err != nil {
		return Job{}, false
	}
	var due []Job
	for len(due) < dueBatch && iter.Next() {
		doc, err := iter.Doc()
		if err != nil {
			break
		}
		job := jobFromValue(doc.Value())
		if q.blocked[job.SpaceId] > 0 {
			continue
		}
		due = append(due, job)
	}
	_ = iter.Close()

	var pick *Job
	for i := range due {
		if _, busy := q.running[due[i].id()]; busy {
			continue
		}
		if due[i].Kind != q.lastKind {
			return due[i], true
		}
		if pick == nil {
			pick = &due[i]
		}
	}
	if pick == nil {
		return Job{}, false
	}
	return *pick, true
}

func (q *Queue) runOne(claimed claimedJob) {
	ctx, job := claimed.ctx, claimed.job
	err := q.runner(ctx, job)
	if err == nil && ctx.Err() != nil {
		// A nil from a runner whose context ended is not a verdict: a
		// registry read on an ended context reads as "space gone".
		err = ctx.Err()
	}
	if q.ctx.Err() != nil {
		// Closing: the attempt is not settled, the job is due again at
		// the next start.
		return
	}
	// The settlement lands even if Close starts now: a write on a
	// context that has ended writes nothing, and the job would run
	// again.
	settleCtx := context.WithoutCancel(q.ctx)
	if err == nil {
		job.Limited = false
		job.PlanRequired = false
		q.mu.Lock()
		derr := q.coll.DeleteId(settleCtx, job.id())
		if derr == nil || errors.Is(derr, anystore.ErrDocNotFound) {
			delete(q.jobTracks, job.id())
			q.nextJobGen++
		}
		q.mu.Unlock()
		if derr != nil {
			if !errors.Is(derr, anystore.ErrDocNotFound) {
				log.Warn("dequeue failed", zap.String("job", job.id()), zap.Error(derr))
			}
			return
		}
		q.notify(job, true)
		return
	}
	job.LastErr = err.Error()
	job.PlanRequired = errors.Is(err, ErrPlanRequired)
	job.Limited = !job.PlanRequired && errors.Is(err, ErrLimited)
	var delay time.Duration
	switch {
	case job.PlanRequired:
		delay = planReqBackoff
		log.Debug("job parked: sync plan required", zap.String("job", job.id()))
	case errors.Is(err, ErrNoFileNodes):
		delay = noNodesBackoff
		log.Debug("job parked: no file nodes", zap.String("job", job.id()))
	default:
		job.Attempts++
		delay = baseBackoff << min(job.Attempts-1, 5)
		if delay > maxBackoff {
			delay = maxBackoff
		}
		if job.Limited {
			delay = limitedBackoff
		}
		log.Info("job attempt failed", zap.String("job", job.id()),
			zap.Int("attempts", job.Attempts), zap.Bool("limited", job.Limited), zap.Error(err))
	}
	job.NextAt = time.Now().Add(delay)
	q.mu.Lock()
	writable := q.canWrite == nil || q.canWrite(job.SpaceId)
	wokeRace := false
	if job.PlanRequired &&
		job.Kind == KindDurable &&
		q.spaceWakeSeq[job.SpaceId] != claimed.wakeSeq &&
		writable {
		wokeRace = true
		job.PlanRequired = false
		job.NextAt = time.Unix(0, 0)
	}
	mod := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		v.Set(fieldAtt, a.NewNumberInt(job.Attempts))
		v.Set(fieldNext, a.NewNumberFloat64(float64(job.NextAt.Unix())))
		v.Set(fieldLastErr, a.NewString(job.LastErr))
		if job.Limited {
			v.Set(fieldLimited, a.NewTrue())
		} else {
			v.Del(fieldLimited)
		}
		if job.PlanRequired {
			v.Set(fieldPlanReq, a.NewTrue())
		} else {
			v.Del(fieldPlanReq)
		}
		return v, true, nil
	})
	_, uerr := q.coll.UpdateId(settleCtx, job.id(), mod)
	if uerr == nil && job.Kind == KindDurable {
		q.setSpaceWritableLocked(job.SpaceId, writable)
		needsWake := !wokeRace && (job.PlanRequired || (!job.Limited && !writable))
		q.setJobTrackLocked(job.id(), !job.PlanRequired && writable, needsWake)
	}
	q.mu.Unlock()
	if uerr != nil {
		if !errors.Is(uerr, anystore.ErrDocNotFound) {
			log.Warn("job update failed", zap.String("job", job.id()), zap.Error(uerr))
		}
		return
	}
	q.notify(job, false)
}

func (q *Queue) setJobTrackLocked(id string, emittedWritable, needsWake bool) {
	if q.jobTracks == nil {
		q.jobTracks = make(map[string]jobTrack)
	}
	q.nextJobGen++
	q.jobTracks[id] = jobTrack{
		gen:             q.nextJobGen,
		hasEmitted:      true,
		emittedWritable: emittedWritable,
		needsWake:       needsWake,
	}
}

func (q *Queue) setSpaceWritableLocked(spaceId string, writable bool) {
	if q.spaceWritable == nil {
		q.spaceWritable = make(map[string]bool)
	}
	if q.spaceGen == nil {
		q.spaceGen = make(map[string]uint64)
	}
	q.nextSpaceGen++
	q.spaceGen[spaceId] = q.nextSpaceGen
	q.spaceWritable[spaceId] = writable
}

func (q *Queue) pruneSpaceWakeLocked() {
	for sp := range q.spaceWakeSeq {
		if _, ok := q.spaceWritable[sp]; !ok && q.spaceClaims[sp] == 0 {
			delete(q.spaceWakeSeq, sp)
			delete(q.spaceGen, sp)
		}
	}
	for sp := range q.spaceGen {
		if _, ok := q.spaceWritable[sp]; !ok && q.spaceClaims[sp] == 0 {
			delete(q.spaceGen, sp)
		}
	}
}

func (q *Queue) notify(job Job, done bool) {
	if q.onChange != nil {
		q.onChange(job, done)
	}
}

// NewQueue opens the queue over the shared files DB. Call Run to start
// the worker; runner and onChange must be set before Run.
func NewQueue(ctx context.Context, db anystore.DB, runner Runner, onChange OnChange) (*Queue, error) {
	coll, err := db.Collection(ctx, QueueCollection)
	if err != nil {
		return nil, fmt.Errorf("filestatus: open %s: %w", QueueCollection, err)
	}
	qctx, cancel := context.WithCancel(context.Background())
	return &Queue{
		coll:          coll,
		runner:        runner,
		onChange:      onChange,
		kick:          make(chan struct{}, 1),
		slots:         make(chan struct{}, workers),
		running:       map[string]*runningJob{},
		blocked:       map[string]int{},
		spaceWritable: map[string]bool{},
		spaceGen:      map[string]uint64{},
		spaceWakeSeq:  map[string]uint64{},
		spaceClaims:   map[string]int{},
		jobTracks:     map[string]jobTrack{},
		ctx:           qctx,
		cancel:        cancel,
	}, nil
}

// Row field keys.
const (
	fieldKind    = "kind"
	fieldSpace   = "sp"
	fieldFile    = "fid"
	fieldAtt     = "att"
	fieldNext    = "next"
	fieldLastErr = "lastErr"
	fieldLimited = "lim"
	fieldPlanReq = "plan"
)

func jobFromValue(v *anyenc.Value) Job {
	return Job{
		Kind:         string(v.GetStringBytes(fieldKind)),
		SpaceId:      string(v.GetStringBytes(fieldSpace)),
		FileId:       string(v.GetStringBytes(fieldFile)),
		Attempts:     v.GetInt(fieldAtt),
		NextAt:       time.Unix(int64(v.GetFloat64(fieldNext)), 0),
		LastErr:      string(v.GetStringBytes(fieldLastErr)),
		Limited:      v.GetBool(fieldLimited),
		PlanRequired: v.GetBool(fieldPlanReq),
	}
}

func jobTimeout(kind string) time.Duration {
	if kind == KindDurable {
		return durableTimeout
	}
	return pinTimeout
}

// RejectOpenTx returns ErrWriteTxContext or ErrReadTxContext when ctx carries
// an open any-store transaction.
func RejectOpenTx(ctx context.Context) error {
	if tx, ok := anystore.TxFromContext(ctx); ok && !tx.Done() {
		if _, isWrite := tx.(anystore.WriteTx); isWrite {
			return ErrWriteTxContext
		}
		return ErrReadTxContext
	}
	return nil
}
